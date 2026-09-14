//! A metadata catalogue, separate from download tasks and payload persistence.
pub mod options;
pub mod store;
mod tracker;
pub mod worker;

use crate::metainfo::{MetainfoDocument, MetainfoFile};
use sha1::{Digest, Sha1};
use sha2::{Digest as Sha256Digest, Sha256};
use store::{DiscoveredFile, MAX_METADATA};

pub struct VerifiedMetadata {
    pub id: String,
    pub version: &'static str,
    pub v1_hash: Option<String>,
    pub v2_hash: Option<String>,
    pub name: String,
    pub total: u64,
    pub files: Vec<DiscoveredFile>,
    pub private: bool,
}

/// Wrap the original bytes without decoding/re-encoding the hashed info dictionary.
pub fn torrent_bytes(raw: &[u8]) -> Vec<u8> {
    let mut encoded = b"d4:info".to_vec();
    encoded.extend_from_slice(raw);
    encoded.extend_from_slice(b"5:nodeslee");
    encoded
}
pub fn validate_metadata(id: &str, raw: &[u8]) -> Result<VerifiedMetadata, String> {
    validate_metadata_with_limit(id, raw, MAX_METADATA)
}

pub fn validate_metadata_with_limit(
    id: &str,
    raw: &[u8],
    limit: usize,
) -> Result<VerifiedMetadata, String> {
    if raw.is_empty() || raw.len() > limit {
        return Err("metadata size is outside the supported range".into());
    }
    let v1 = hex::encode(Sha1::digest(raw));
    let v2 = hex::encode(Sha256::digest(raw));
    let decoded = crate::bencode::BencodeValue::decode(raw).map_err(|e| e.to_string())?;
    let crate::bencode::BencodeValue::Dict(ref info) = decoded else {
        return Err("info must be a dictionary".into());
    };
    if info.contains_key(b"meta version".as_slice()) {
        let skeleton =
            crate::metainfo::MetainfoV2::skeleton_from_raw_info(raw).map_err(|e| e.to_string())?;
        let hybrid = info.contains_key(b"pieces".as_slice());
        if id != v2 && id != &v2[..40] && !(hybrid && id == v1) {
            return Err("metadata hash mismatch".into());
        }
        if hybrid {
            let encoded = crate::bencode::BencodeValue::decode(&torrent_bytes(raw))
                .map_err(|e| e.to_string())?;
            let v1_view =
                crate::metainfo::parse_hybrid_v1_view(encoded).map_err(|e| e.to_string())?;
            let v2_view = crate::metainfo::MetainfoV2 {
                announce: String::new(),
                announce_list: None,
                nodes: None,
                private: skeleton.private,
                info: skeleton.info.clone(),
                piece_layers: Default::default(),
            };
            crate::metainfo::validate_hybrid_file_alignment(&v1_view, &v2_view)
                .map_err(|e| e.to_string())?;
        }
        let files: Vec<_> = skeleton
            .info
            .files
            .iter()
            .map(|file| DiscoveredFile {
                path: format!("{}/{}", skeleton.info.name, file.path.join("/")),
                length: file.length,
            })
            .collect();
        let total = files
            .iter()
            .try_fold(0u64, |n, file| n.checked_add(file.length))
            .ok_or("metadata size overflow")?;
        return Ok(VerifiedMetadata {
            id: if hybrid { v1.clone() } else { v2.clone() },
            version: if hybrid { "hybrid" } else { "v2" },
            v1_hash: hybrid.then_some(v1),
            v2_hash: Some(v2),
            name: skeleton.info.name,
            total,
            files,
            private: skeleton.private,
        });
    }
    if v1 != id {
        return Err("metadata hash mismatch".into());
    }
    let doc = MetainfoDocument::parse(&torrent_bytes(raw)).map_err(|e| e.to_string())?;
    let MetainfoDocument::V1 { metainfo, .. } = doc else {
        return Err("unexpected metadata version".into());
    };
    let files: Vec<DiscoveredFile> = match &metainfo.info.file_info {
        MetainfoFile::File(file) => vec![DiscoveredFile {
            path: metainfo.info.name.clone(),
            length: file.length,
        }],
        MetainfoFile::Directory(directory) => directory
            .files
            .iter()
            .filter(|file| !file.attributes.padding)
            .map(|file| DiscoveredFile {
                path: format!("{}/{}", metainfo.info.name, file.path.join("/")),
                length: file.length,
            })
            .collect(),
    };
    let total = files
        .iter()
        .try_fold(0u64, |total, file| total.checked_add(file.length))
        .ok_or("metadata size overflow")?;
    Ok(VerifiedMetadata {
        id: v1.clone(),
        version: "v1",
        v1_hash: Some(v1),
        v2_hash: None,
        name: metainfo.info.name,
        total,
        files,
        private: metainfo.private,
    })
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::dht::observation::DhtObservation;
    pub fn fixture(private: bool) -> Vec<u8> {
        let mut raw = b"d6:lengthi1e4:name4:test12:piece lengthi1e6:pieces20:".to_vec();
        raw.extend_from_slice(&Sha1::digest(b"x"));
        if private {
            raw.extend_from_slice(b"7:privatei1e");
        }
        raw.push(b'e');
        raw
    }
    pub fn v2_fixture(hybrid: bool, private: bool) -> Vec<u8> {
        use crate::bencode::BencodeValue as B;
        let raw = b"d9:file treed4:testd0:d6:lengthi0eeee12:meta versioni2e4:name4:demo12:piece lengthi16384ee";
        let B::Dict(mut info) = B::decode(raw).unwrap() else {
            unreachable!()
        };
        if hybrid {
            info.insert(b"pieces".to_vec(), B::String(vec![]));
            info.insert(
                b"files".to_vec(),
                B::List(vec![B::Dict(std::collections::BTreeMap::from([
                    (b"length".to_vec(), B::Integer(0)),
                    (b"path".to_vec(), B::List(vec![B::String(b"test".to_vec())])),
                ]))]),
            );
        }
        if private {
            info.insert(b"private".to_vec(), B::Integer(1));
        }
        B::Dict(info).encode()
    }

    #[test]
    fn v2_file_listing_does_not_require_piece_layers_but_hybrid_layout_must_match() {
        use crate::bencode::BencodeValue as B;
        for hybrid in [false, true] {
            let B::Dict(mut info) = B::decode(&v2_fixture(hybrid, false)).unwrap() else {
                unreachable!()
            };
            info.insert(
                b"file tree".to_vec(),
                B::Dict(std::collections::BTreeMap::from([(
                    b"test".to_vec(),
                    B::Dict(std::collections::BTreeMap::from([(
                        vec![],
                        B::Dict(std::collections::BTreeMap::from([
                            (b"length".to_vec(), B::Integer(32768)),
                            (b"pieces root".to_vec(), B::String(vec![7; 32])),
                        ])),
                    )])),
                )])),
            );
            let raw = B::Dict(info).encode();
            let id = hex::encode(Sha256::digest(&raw));
            let result = validate_metadata(&id, &raw);
            assert_eq!(result.is_ok(), !hybrid);
            if let Ok(metadata) = result {
                assert_eq!(metadata.total, 32768);
            }
        }
    }

    #[test]
    fn v2_and_hybrid_metadata_accept_only_their_valid_identities() {
        for hybrid in [false, true] {
            let raw = v2_fixture(hybrid, false);
            let v1 = hex::encode(Sha1::digest(&raw));
            let v2 = hex::encode(Sha256::digest(&raw));
            for id in [&v2, &v2[..40]] {
                let metadata = validate_metadata(id, &raw).unwrap();
                assert_eq!(metadata.v2_hash.as_deref(), Some(v2.as_str()));
                assert_eq!(metadata.v1_hash.is_some(), hybrid);
                assert_eq!(metadata.files[0].path, "demo/test");
            }
            assert_eq!(validate_metadata(&v1, &raw).is_ok(), hybrid);
            assert!(validate_metadata(&"f".repeat(40), &raw).is_err());
            assert!(validate_metadata_with_limit(&v2, &raw, raw.len() - 1).is_err());
        }
    }

    #[tokio::test]
    async fn v2_aliases_and_hybrid_views_merge_and_survive_reopen() {
        for hybrid in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let db = store::DiscoveryStore::open(root.path()).await.unwrap();
            let raw = v2_fixture(hybrid, false);
            let v1: [u8; 20] = Sha1::digest(&raw).into();
            let v2 = hex::encode(Sha256::digest(&raw));
            let wire: [u8; 20] = hex::decode(&v2[..40]).unwrap().try_into().unwrap();
            for key in if hybrid { vec![v1, wire] } else { vec![wire] } {
                db.observe(DhtObservation {
                    key,
                    peer: None,
                    seen_at: 10,
                })
                .await
                .unwrap();
            }
            db.save_metadata(hex::encode(wire), raw.clone())
                .await
                .unwrap();
            if hybrid {
                db.save_metadata(hex::encode(v1), raw.clone())
                    .await
                    .unwrap();
            }
            db.observe(DhtObservation {
                key: wire,
                peer: None,
                seen_at: 11,
            })
            .await
            .unwrap();
            let page = db.list("".into(), 0, 50).await.unwrap();
            assert_eq!(page.total, 1);
            assert_eq!(page.items[0].observations, if hybrid { 3 } else { 2 });
            assert_eq!(
                page.items[0].id,
                if hybrid { hex::encode(v1) } else { v2.clone() }
            );
            drop(db);
            let db = store::DiscoveryStore::open(root.path()).await.unwrap();
            assert_eq!(db.raw_info(hex::encode(wire)).await.unwrap(), Some(raw));
            assert_eq!(db.list(v2, 0, 50).await.unwrap().total, 1);
            assert!(db.claim(100).await.unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn private_v2_and_hybrid_aliases_are_excluded() {
        for hybrid in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let db = store::DiscoveryStore::open(root.path()).await.unwrap();
            let raw = v2_fixture(hybrid, true);
            let v2 = hex::encode(Sha256::digest(&raw));
            let key = hex::decode(&v2[..40]).unwrap().try_into().unwrap();
            db.observe(DhtObservation {
                key,
                peer: None,
                seen_at: 1,
            })
            .await
            .unwrap();
            db.save_metadata(hex::encode(key), raw).await.unwrap();
            db.observe(DhtObservation {
                key,
                peer: None,
                seen_at: 2,
            })
            .await
            .unwrap();
            assert_eq!(db.list("".into(), 0, 50).await.unwrap().total, 0);
            assert!(db.claim(100).await.unwrap().is_none());
            assert!(db.raw_info(v2).await.unwrap().is_none());
        }
    }
    #[tokio::test]
    async fn catalogue_roundtrip_dedup_search_retry_and_private_exclusion() {
        let root = tempfile::tempdir().unwrap();
        let db = store::DiscoveryStore::open(root.path()).await.unwrap();
        let raw = fixture(false);
        let key = Sha1::digest(&raw).into();
        let id = hex::encode(key);
        let event = DhtObservation {
            key,
            peer: None,
            seen_at: 10,
        };
        db.observe(event.clone()).await.unwrap();
        db.observe(event).await.unwrap();
        assert_eq!(db.list("".into(), 0, 20).await.unwrap().total, 0);
        assert_eq!(db.claim(10).await.unwrap(), Some(id.clone()));
        db.failed(id.clone(), 10).await.unwrap();
        assert_eq!(db.list("".into(), 0, 20).await.unwrap().total, 0);
        assert!(db.claim(10).await.unwrap().is_none());
        assert!(
            db.save_metadata(id.clone(), b"corrupt".to_vec())
                .await
                .is_err()
        );
        db.save_metadata(id.clone(), raw.clone()).await.unwrap();
        assert_eq!(
            db.list("".into(), 0, 20).await.unwrap().items[0].observations,
            2
        );
        let detail = db.detail(id.clone(), 0).await.unwrap().unwrap();
        assert_eq!(detail.files[0].length, 1);
        assert_eq!(db.list("TEST".into(), 0, 20).await.unwrap().total, 1);
        assert_eq!(db.raw_info(id).await.unwrap(), Some(raw));
        let raw = fixture(true);
        let key = Sha1::digest(&raw).into();
        let id = hex::encode(key);
        db.observe(DhtObservation {
            key,
            peer: None,
            seen_at: 20,
        })
        .await
        .unwrap();
        db.save_metadata(id.clone(), raw).await.unwrap();
        assert!(db.detail(id, 0).await.unwrap().is_none());
        db.set_enabled(false).await.unwrap();
        drop(db);
        let db = store::DiscoveryStore::open(root.path()).await.unwrap();
        assert!(!db.enabled().await.unwrap());
        assert_eq!(db.list("".into(), 0, 20).await.unwrap().total, 1);
    }
    #[tokio::test]
    async fn interrupted_fetch_is_requeued_and_corrupt_database_is_not_replaced() {
        let root = tempfile::tempdir().unwrap();
        let db = store::DiscoveryStore::open(root.path()).await.unwrap();
        db.observe(DhtObservation {
            key: [1; 20],
            peer: None,
            seen_at: 1,
        })
        .await
        .unwrap();
        assert!(db.claim(1).await.unwrap().is_some());
        drop(db);
        let db = store::DiscoveryStore::open(root.path()).await.unwrap();
        assert!(db.claim(1).await.unwrap().is_some());
        drop(db);
        let path = root.path().join(".rbittorrent/discovery.sqlite");
        std::fs::write(&path, b"broken").unwrap();
        assert!(store::DiscoveryStore::open(root.path()).await.is_err());
        assert_eq!(std::fs::read(path).unwrap(), b"broken");
    }
}
