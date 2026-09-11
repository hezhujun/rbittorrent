//! A metadata catalogue, separate from download tasks and payload persistence.
pub mod store;
pub mod worker;

use crate::metainfo::{MetainfoDocument, MetainfoFile};
use sha1::{Digest, Sha1};
use store::{DiscoveredFile, MAX_METADATA};

pub struct VerifiedMetadata {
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
    if raw.is_empty() || raw.len() > MAX_METADATA {
        return Err("metadata size is outside the supported range".into());
    }
    if hex::encode(Sha1::digest(raw)) != id {
        return Err("metadata hash mismatch".into());
    }
    let doc = MetainfoDocument::parse(&torrent_bytes(raw)).map_err(|e| e.to_string())?;
    let MetainfoDocument::V1 { metainfo, .. } = doc else {
        return Err("discovery metadata collection currently supports v1 only".into());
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
        name: metainfo.info.name,
        total,
        files,
        private: metainfo.private,
    })
}

#[cfg(test)]
mod tests {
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
        assert_eq!(
            db.list("".into(), 0, 20).await.unwrap().items[0].observations,
            2
        );
        assert_eq!(db.claim(10).await.unwrap(), Some(id.clone()));
        db.failed(id.clone(), 10).await.unwrap();
        assert!(db.claim(10).await.unwrap().is_none());
        assert!(
            db.save_metadata(id.clone(), b"corrupt".to_vec())
                .await
                .is_err()
        );
        db.save_metadata(id.clone(), raw.clone()).await.unwrap();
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
