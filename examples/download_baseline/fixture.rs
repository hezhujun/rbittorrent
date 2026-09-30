use std::{collections::BTreeMap, error::Error};

use rbittorrent::{
    bencode::BencodeValue,
    metainfo::{calculate_v2_file_root, calculate_v2_piece_hash},
};
use sha1::{Digest, Sha1};

pub fn payload(length: usize) -> Vec<u8> {
    // Fixed xorshift state; reproducible non-zero bytes without RNG/system entropy.
    let mut state = 0x95e4_5a39_b70c_12d3_u64;
    (0..length)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect()
}

pub fn metainfo(
    kind: &str,
    name: &str,
    payload_name: &str,
    tracker: &str,
    data: &[u8],
    piece_length: usize,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let string = |value: &[u8]| BencodeValue::String(value.to_vec());
    let mut info = BTreeMap::from([
        (b"name".to_vec(), string(name.as_bytes())),
        (
            b"piece length".to_vec(),
            BencodeValue::Integer(piece_length as i64),
        ),
        (b"private".to_vec(), BencodeValue::Integer(1)),
    ]);
    if kind != "v2" {
        let pieces = data
            .chunks(piece_length)
            .flat_map(|p| Sha1::digest(p).to_vec())
            .collect();
        info.insert(b"pieces".to_vec(), BencodeValue::String(pieces));
        info.insert(
            b"files".to_vec(),
            BencodeValue::List(vec![BencodeValue::Dict(BTreeMap::from([
                (b"length".to_vec(), BencodeValue::Integer(data.len() as i64)),
                (
                    b"path".to_vec(),
                    BencodeValue::List(vec![string(payload_name.as_bytes())]),
                ),
            ]))]),
        );
    }
    let mut torrent = BTreeMap::from([(b"announce".to_vec(), string(tracker.as_bytes()))]);
    if kind != "v1" {
        let root = calculate_v2_file_root(data).ok_or("empty fixture")?;
        info.insert(b"meta version".to_vec(), BencodeValue::Integer(2));
        info.insert(
            b"file tree".to_vec(),
            BencodeValue::Dict(BTreeMap::from([(
                payload_name.as_bytes().to_vec(),
                BencodeValue::Dict(BTreeMap::from([(
                    Vec::new(),
                    BencodeValue::Dict(BTreeMap::from([
                        (b"length".to_vec(), BencodeValue::Integer(data.len() as i64)),
                        (b"pieces root".to_vec(), string(&root)),
                    ])),
                )])),
            )])),
        );
        // The BEP 52 document always carries this dictionary, even when the
        // one file fits in a piece and no separate hash layer is required.
        torrent.insert(
            b"piece layers".to_vec(),
            BencodeValue::Dict(BTreeMap::new()),
        );
        if data.len() > piece_length {
            let mut layer = Vec::new();
            for piece in data.chunks(piece_length) {
                layer.extend(calculate_v2_piece_hash(piece, piece_length as u64)?);
            }
            torrent.insert(
                b"piece layers".to_vec(),
                BencodeValue::Dict(BTreeMap::from([(
                    root.to_vec(),
                    BencodeValue::String(layer),
                )])),
            );
        }
    }
    torrent.insert(b"info".to_vec(), BencodeValue::Dict(info));
    Ok(BencodeValue::Dict(torrent).encode())
}
