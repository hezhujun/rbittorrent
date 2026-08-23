use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::bencode::BencodeValue;

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
pub enum BittorrentValue {
    String(String),
    Bytes(Vec<u8>),
    Integer(i64),
    List(Vec<BittorrentValue>),
    Dict(BTreeMap<String, BittorrentValue>),
}

impl From<BencodeValue> for BittorrentValue {
    fn from(value: BencodeValue) -> Self {
        match value {
            BencodeValue::String(value) => Self::Bytes(value),
            BencodeValue::Integer(value) => Self::Integer(value),
            BencodeValue::List(value) => Self::List(value.into_iter().map(|v| v.into()).collect()),
            BencodeValue::Dict(value) => Self::Dict(
                value
                    .into_iter()
                    .map(|(k, v)| (String::from_utf8_lossy(&k).to_string(), v.into()))
                    .collect(),
            ),
        }
    }
}

impl From<BittorrentValue> for BencodeValue {
    fn from(value: BittorrentValue) -> Self {
        match value {
            BittorrentValue::String(value) => BencodeValue::String(value.as_bytes().to_vec()),
            BittorrentValue::Bytes(value) => BencodeValue::String(value),
            BittorrentValue::Integer(value) => BencodeValue::Integer(value),
            BittorrentValue::List(value) => {
                BencodeValue::List(value.into_iter().map(|v| v.into()).collect())
            }
            BittorrentValue::Dict(value) => BencodeValue::Dict(
                value
                    .into_iter()
                    .map(|(k, v)| (k.as_bytes().to_vec(), v.into()))
                    .collect(),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bencode_to_bittorrent_string() {
        let bencode = BencodeValue::String(b"hello".to_vec());
        let bittorrent: BittorrentValue = bencode.into();
        assert_eq!(bittorrent, BittorrentValue::Bytes(b"hello".to_vec()));
    }

    #[test]
    fn test_bencode_to_bittorrent_integer() {
        let bencode = BencodeValue::Integer(42);
        let bittorrent: BittorrentValue = bencode.into();
        assert_eq!(bittorrent, BittorrentValue::Integer(42));
    }

    #[test]
    fn test_bencode_to_bittorrent_list() {
        let bencode = BencodeValue::List(vec![
            BencodeValue::Integer(1),
            BencodeValue::String(b"test".to_vec()),
        ]);
        let bittorrent: BittorrentValue = bencode.into();
        assert_eq!(
            bittorrent,
            BittorrentValue::List(vec![
                BittorrentValue::Integer(1),
                BittorrentValue::Bytes(b"test".to_vec()),
            ])
        );
    }

    #[test]
    fn test_bencode_to_bittorrent_dict() {
        let mut dict = BTreeMap::new();
        dict.insert(b"key".to_vec(), BencodeValue::Integer(100));
        let bencode = BencodeValue::Dict(dict);
        let bittorrent: BittorrentValue = bencode.into();

        let mut expected_dict = BTreeMap::new();
        expected_dict.insert("key".to_string(), BittorrentValue::Integer(100));
        assert_eq!(bittorrent, BittorrentValue::Dict(expected_dict));
    }

    #[test]
    fn test_bittorrent_to_bencode_string() {
        let bittorrent = BittorrentValue::String("hello".to_string());
        let bencode: BencodeValue = bittorrent.into();
        assert_eq!(bencode, BencodeValue::String(b"hello".to_vec()));
    }

    #[test]
    fn test_bittorrent_to_bencode_bytes() {
        let bittorrent = BittorrentValue::Bytes(b"world".to_vec());
        let bencode: BencodeValue = bittorrent.into();
        assert_eq!(bencode, BencodeValue::String(b"world".to_vec()));
    }

    #[test]
    fn test_bittorrent_to_bencode_integer() {
        let bittorrent = BittorrentValue::Integer(-123);
        let bencode: BencodeValue = bittorrent.into();
        assert_eq!(bencode, BencodeValue::Integer(-123));
    }

    #[test]
    fn test_bittorrent_to_bencode_list() {
        let bittorrent = BittorrentValue::List(vec![
            BittorrentValue::String("a".to_string()),
            BittorrentValue::Bytes(b"b".to_vec()),
            BittorrentValue::Integer(5),
        ]);
        let bencode: BencodeValue = bittorrent.into();
        assert_eq!(
            bencode,
            BencodeValue::List(vec![
                BencodeValue::String(b"a".to_vec()),
                BencodeValue::String(b"b".to_vec()),
                BencodeValue::Integer(5),
            ])
        );
    }

    #[test]
    fn test_bittorrent_to_bencode_dict() {
        let mut dict = BTreeMap::new();
        dict.insert(
            "name".to_string(),
            BittorrentValue::String("test".to_string()),
        );
        dict.insert("count".to_string(), BittorrentValue::Integer(10));
        let bittorrent = BittorrentValue::Dict(dict);
        let bencode: BencodeValue = bittorrent.into();

        let mut expected_dict = BTreeMap::new();
        expected_dict.insert(b"count".to_vec(), BencodeValue::Integer(10));
        expected_dict.insert(b"name".to_vec(), BencodeValue::String(b"test".to_vec()));
        assert_eq!(bencode, BencodeValue::Dict(expected_dict));
    }

    #[test]
    fn test_roundtrip_string() {
        let original = BencodeValue::String(b"roundtrip".to_vec());
        let bittorrent: BittorrentValue = original.clone().into();
        let back: BencodeValue = bittorrent.into();
        assert_eq!(original, back);
    }

    #[test]
    fn test_roundtrip_integer() {
        let original = BencodeValue::Integer(999);
        let bittorrent: BittorrentValue = original.clone().into();
        let back: BencodeValue = bittorrent.into();
        assert_eq!(original, back);
    }

    #[test]
    fn test_roundtrip_complex_structure() {
        let mut inner_dict = BTreeMap::new();
        inner_dict.insert(b"inner_key".to_vec(), BencodeValue::Integer(777));

        let original = BencodeValue::Dict(BTreeMap::from([
            (b"string".to_vec(), BencodeValue::String(b"value".to_vec())),
            (b"integer".to_vec(), BencodeValue::Integer(42)),
            (
                b"list".to_vec(),
                BencodeValue::List(vec![BencodeValue::Integer(1), BencodeValue::Integer(2)]),
            ),
            (b"dict".to_vec(), BencodeValue::Dict(inner_dict)),
        ]));

        let bittorrent: BittorrentValue = original.clone().into();
        let back: BencodeValue = bittorrent.into();
        assert_eq!(original, back);
    }

    #[test]
    fn test_nested_conversions() {
        // 测试嵌套结构的转换
        let bencode = BencodeValue::List(vec![
            BencodeValue::Dict(BTreeMap::from([(
                b"key".to_vec(),
                BencodeValue::String(b"value".to_vec()),
            )])),
            BencodeValue::List(vec![BencodeValue::Integer(1), BencodeValue::Integer(2)]),
        ]);

        let bittorrent: BittorrentValue = bencode.clone().into();

        match &bittorrent {
            BittorrentValue::List(items) => {
                assert_eq!(items.len(), 2);
                match &items[0] {
                    BittorrentValue::Dict(dict) => {
                        assert!(dict.contains_key("key"));
                    }
                    _ => panic!("Expected dict"),
                }
                match &items[1] {
                    BittorrentValue::List(list) => {
                        assert_eq!(list.len(), 2);
                    }
                    _ => panic!("Expected list"),
                }
            }
            _ => panic!("Expected list"),
        }

        let back: BencodeValue = bittorrent.into();
        assert_eq!(bencode, back);
    }
}
