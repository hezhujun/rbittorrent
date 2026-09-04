use std::collections::BTreeMap;

use rbittorrent::bencode::BencodeValue;
use rbittorrent::torrent_runner::prepare_torrent;
use sha1::{Digest, Sha1};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[tokio::test]
async fn torrent_prepare_downloads_verified_piece_from_http_seed() {
    let piece = b"BEP 17 production HTTP seed";
    let server = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let address = server.local_addr().unwrap();
    let seed = tokio::spawn(async move {
        let (mut stream, _) = server.accept().await.unwrap();
        let mut request = vec![0; 4096];
        let length = stream.read(&mut request).await.unwrap();
        let request = String::from_utf8_lossy(&request[..length]);
        assert!(request.starts_with("GET /seed?info_hash="));
        assert!(request.contains("&piece=0 HTTP/1.1"));
        stream
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    piece.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        stream.write_all(piece).await.unwrap();
    });
    let info = BencodeValue::Dict(BTreeMap::from([
        (
            b"length".to_vec(),
            BencodeValue::Integer(piece.len() as i64),
        ),
        (
            b"name".to_vec(),
            BencodeValue::String(b"bep17.bin".to_vec()),
        ),
        (
            b"piece length".to_vec(),
            BencodeValue::Integer(piece.len() as i64),
        ),
        (
            b"pieces".to_vec(),
            BencodeValue::String(Sha1::digest(piece).to_vec()),
        ),
    ]));
    let torrent = BencodeValue::Dict(BTreeMap::from([
        (
            b"announce".to_vec(),
            BencodeValue::String(b"http://127.0.0.1:1/announce".to_vec()),
        ),
        (
            b"httpseeds".to_vec(),
            BencodeValue::List(vec![BencodeValue::String(
                format!("http://{address}/seed").into_bytes(),
            )]),
        ),
        (b"info".to_vec(), info),
    ]));
    let temp_dir = tempfile::tempdir().unwrap();
    let torrent_path = temp_dir.path().join("bep17.torrent");
    tokio::fs::write(&torrent_path, torrent.encode())
        .await
        .unwrap();
    let output = temp_dir.path().join("downloads");

    let prepared = prepare_torrent(torrent_path.to_string_lossy().into_owned(), output.clone())
        .await
        .unwrap();
    seed.await.unwrap();

    let shared = prepared.input.shared_state.lock().await;
    assert_eq!(shared.file_manager.left, 0);
    assert_eq!(shared.file_manager.verified_pieces, vec![true]);
    assert_eq!(
        tokio::fs::read(output.join("bep17.bin")).await.unwrap(),
        piece
    );
}
