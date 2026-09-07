use rbittorrent::magnet::{MagnetDocument, V2MagnetLink};
use rbittorrent::metainfo::MetainfoDocument;

#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) enum CliSource {
    V1Compatible,
    V2Torrent,
    V2Magnet(V2MagnetLink),
}

pub(crate) async fn classify(source: &str) -> Result<CliSource, Box<dyn std::error::Error>> {
    if source.starts_with("magnet:") {
        return Ok(match MagnetDocument::parse(source)? {
            MagnetDocument::V2(magnet) => CliSource::V2Magnet(magnet),
            MagnetDocument::V1(_) | MagnetDocument::Hybrid { .. } => CliSource::V1Compatible,
        });
    }

    let encoded = tokio::fs::read(source).await?;
    Ok(match MetainfoDocument::parse(&encoded)? {
        MetainfoDocument::V2 { .. } => CliSource::V2Torrent,
        MetainfoDocument::V1 { .. } | MetainfoDocument::Hybrid { .. } => CliSource::V1Compatible,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rbittorrent::bencode::BencodeValue;
    use rbittorrent::metainfo::calculate_v2_file_root;

    use super::*;

    #[tokio::test]
    async fn local_v2_torrent_is_classified_without_treating_magnet_as_a_file() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("v2.torrent");
        let root = calculate_v2_file_root(b"x").unwrap();
        let encoded = BencodeValue::Dict(BTreeMap::from([
            (
                b"info".to_vec(),
                BencodeValue::Dict(BTreeMap::from([
                    (
                        b"file tree".to_vec(),
                        BencodeValue::Dict(BTreeMap::from([(
                            b"x".to_vec(),
                            BencodeValue::Dict(BTreeMap::from([(
                                Vec::new(),
                                BencodeValue::Dict(BTreeMap::from([
                                    (b"length".to_vec(), BencodeValue::Integer(1)),
                                    (b"pieces root".to_vec(), BencodeValue::String(root.to_vec())),
                                ])),
                            )])),
                        )])),
                    ),
                    (b"meta version".to_vec(), BencodeValue::Integer(2)),
                    (b"name".to_vec(), BencodeValue::String(b"x".to_vec())),
                    (b"piece length".to_vec(), BencodeValue::Integer(16 * 1024)),
                ])),
            ),
            (
                b"piece layers".to_vec(),
                BencodeValue::Dict(BTreeMap::new()),
            ),
        ]))
        .encode();
        tokio::fs::write(&path, encoded).await.unwrap();

        assert_eq!(
            classify(path.to_str().unwrap()).await.unwrap(),
            CliSource::V2Torrent
        );
    }

    #[tokio::test]
    async fn magnet_document_kind_selects_only_pure_v2_for_v2_lifecycle() {
        let v1 = "01".repeat(20);
        let v2 = "02".repeat(32);
        let pure_v1 = format!("magnet:?xt=urn:btih:{v1}");
        let pure_v2 = format!("magnet:?xt=urn:btmh:1220{v2}");
        let hybrid = format!("{pure_v1}&xt=urn:btmh:1220{v2}");

        assert_eq!(classify(&pure_v1).await.unwrap(), CliSource::V1Compatible);
        assert!(matches!(
            classify(&pure_v2).await.unwrap(),
            CliSource::V2Magnet(_)
        ));
        assert_eq!(classify(&hybrid).await.unwrap(), CliSource::V1Compatible);
    }
}
