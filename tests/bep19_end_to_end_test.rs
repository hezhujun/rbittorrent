use std::collections::{BTreeMap, HashSet};

use once_cell::sync::OnceCell;
use rbittorrent::bencode::BencodeValue;
use rbittorrent::file_manager::{FileDownloadStatus, FileItem};
use rbittorrent::metainfo::{
    Metainfo, MetainfoContent, MetainfoDirectoryFileInfo, MetainfoDirectoryInfo, MetainfoFile,
    MetainfoFileAttributes,
};
use rbittorrent::torrent_runner::prepare_torrent;
use rbittorrent::web_seed::download_from_web_seeds;
use sha1::{Digest, Sha1};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[tokio::test]
async fn web_seed_downloads_a_piece_spanning_multiple_files() {
    let piece = b"abcdefgh";
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let mut seen = HashSet::new();
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = vec![0; 4096];
            let length = stream.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..length]);
            let request_lower = request.to_ascii_lowercase();
            let (path, body) = if request.starts_with("GET /root/bundle/a.bin ") {
                assert!(request_lower.contains("range: bytes=0-2\r\n"));
                ("a.bin", &piece[..3])
            } else if request.starts_with("GET /root/bundle/sub/b.bin ") {
                assert!(request_lower.contains("range: bytes=0-4\r\n"));
                ("b.bin", &piece[3..])
            } else {
                panic!("unexpected web seed request: {request}");
            };
            assert!(seen.insert(path));
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-{}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len() - 1,
                        body.len(),
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            stream.write_all(body).await.unwrap();
        }
    });

    let temp_dir = tempfile::tempdir().unwrap();
    let metainfo = Metainfo {
        announce: String::new(),
        announce_list: None,
        nodes: None,
        private: false,
        info: MetainfoContent {
            name: "bundle".to_owned(),
            piece_length: piece.len() as i64,
            pieces: vec![Sha1::digest(piece).into()],
            file_info: MetainfoFile::Directory(MetainfoDirectoryInfo {
                files: vec![
                    MetainfoDirectoryFileInfo {
                        length: 3,
                        path: vec!["a.bin".to_owned()],
                        attributes: MetainfoFileAttributes::default(),
                        sha1: None,
                        symlink_path: None,
                    },
                    MetainfoDirectoryFileInfo {
                        length: 5,
                        path: vec!["sub".to_owned(), "b.bin".to_owned()],
                        attributes: MetainfoFileAttributes::default(),
                        sha1: None,
                        symlink_path: None,
                    },
                ],
            }),
        },
    };
    let mut file = FileItem {
        id: "bep19".to_owned(),
        metainfo,
        metainfo_file_path: None,
        dir_path: Some(temp_dir.path().to_string_lossy().into_owned()),
        status: FileDownloadStatus::Init,
        total_size: piece.len() as u64,
        downloaded: 0,
        uploaded: 0,
        left: piece.len() as u64,
        selected_pieces: vec![true],
        finished_pieces: vec![false],
        verified_pieces: vec![false],
        download_speed: 0,
        upload_speed: 0,
        piece_to_files_map: OnceCell::new(),
    };
    let client = reqwest::Client::builder().no_proxy().build().unwrap();

    assert_eq!(
        download_from_web_seeds(
            &client,
            &[format!("http://{address}/root/")],
            &mut file,
            None,
        )
        .await
        .unwrap(),
        1
    );
    server.await.unwrap();

    assert_eq!(file.left, 0);
    assert_eq!(file.downloaded, piece.len() as u64);
    assert_eq!(file.verified_pieces, vec![true]);
    assert_eq!(
        tokio::fs::read(temp_dir.path().join("bundle/a.bin"))
            .await
            .unwrap(),
        b"abc"
    );
    assert_eq!(
        tokio::fs::read(temp_dir.path().join("bundle/sub/b.bin"))
            .await
            .unwrap(),
        b"defgh"
    );
}

#[tokio::test]
async fn torrent_prepare_downloads_from_top_level_url_list() {
    let piece = b"BEP 19 production range";
    let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
        .await
        .unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = vec![0; 4096];
        let length = stream.read(&mut request).await.unwrap();
        let request = String::from_utf8_lossy(&request[..length]);
        assert!(request.starts_with("GET /mirror/bep19.bin "));
        assert!(
            request
                .to_ascii_lowercase()
                .contains(&format!("range: bytes=0-{}\r\n", piece.len() - 1))
        );
        stream
            .write_all(
                format!(
                    "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-{}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    piece.len() - 1,
                    piece.len(),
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
            BencodeValue::String(b"bep19.bin".to_vec()),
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
        (b"info".to_vec(), info),
        (
            b"url-list".to_vec(),
            BencodeValue::String(format!("http://{address}/mirror/").into_bytes()),
        ),
    ]));
    let temp_dir = tempfile::tempdir().unwrap();
    let torrent_path = temp_dir.path().join("bep19.torrent");
    tokio::fs::write(&torrent_path, torrent.encode())
        .await
        .unwrap();
    let output = temp_dir.path().join("downloads");

    let prepared = prepare_torrent(torrent_path.to_string_lossy().into_owned(), output.clone())
        .await
        .unwrap();
    server.await.unwrap();

    let shared = prepared.input.shared_state.lock().await;
    assert_eq!(shared.file_manager.left, 0);
    assert_eq!(shared.file_manager.verified_pieces, vec![true]);
    assert_eq!(
        tokio::fs::read(output.join("bep19.bin")).await.unwrap(),
        piece
    );
}
