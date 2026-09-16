use std::collections::BTreeMap;
use std::time::Duration;

use rbittorrent::bencode::BencodeValue;
use rbittorrent::file_manager::RuntimeDataManager;
use rbittorrent::peer::extension::ExtendedHandshake;
use rbittorrent::peer::handshake::Handshake;
use rbittorrent::peer::message::PeerMessage;
use rbittorrent::peer::metadata::{MetadataMessage, UT_METADATA_EXTENSION_ID};
use rbittorrent::task_manager::{TorrentTaskManager, TorrentTaskStatus};
use sha1::{Digest, Sha1};
use tokio::net::TcpListener;

const REMOTE_PEER_ID: [u8; 20] = *b"-RB0001-REMOTE-PEER1";

fn raw_info(name: &str, piece: &[u8]) -> Vec<u8> {
    BencodeValue::Dict(BTreeMap::from([
        (
            b"length".to_vec(),
            BencodeValue::Integer(piece.len() as i64),
        ),
        (
            b"name".to_vec(),
            BencodeValue::String(name.as_bytes().to_vec()),
        ),
        (
            b"piece length".to_vec(),
            BencodeValue::Integer(piece.len() as i64),
        ),
        (
            b"pieces".to_vec(),
            BencodeValue::String(Sha1::digest(piece).to_vec()),
        ),
    ]))
    .encode()
}

async fn spawn_magnet_peer(
    name: &str,
    piece: &'static [u8],
) -> (String, tokio::task::JoinHandle<()>) {
    let raw_info = raw_info(name, piece);
    let info_hash: [u8; 20] = Sha1::digest(&raw_info).into();
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let (mut metadata_stream, _) = listener.accept().await.unwrap();
        Handshake::read_from(&mut metadata_stream).await.unwrap();
        let mut handshake = Handshake {
            reserved: [0; 8],
            info_hash,
            peer_id: REMOTE_PEER_ID,
        };
        handshake.enable_extension_protocol();
        handshake.write_to(&mut metadata_stream).await.unwrap();
        PeerMessage::read_from(&mut metadata_stream, 1024 * 1024)
            .await
            .unwrap();
        ExtendedHandshake {
            extensions: BTreeMap::from([(b"ut_metadata".to_vec(), 7)]),
            metadata_size: Some(raw_info.len() as u64),
        }
        .encode_message()
        .unwrap()
        .write_to(&mut metadata_stream)
        .await
        .unwrap();
        assert_eq!(
            PeerMessage::read_from(&mut metadata_stream, 1024 * 1024)
                .await
                .unwrap(),
            MetadataMessage::Request { piece: 0 }.encode(7)
        );
        MetadataMessage::Data {
            piece: 0,
            total_size: raw_info.len() as u64,
            block: raw_info,
        }
        .encode(UT_METADATA_EXTENSION_ID)
        .write_to(&mut metadata_stream)
        .await
        .unwrap();

        let (mut file_stream, _) = listener.accept().await.unwrap();
        Handshake::read_from(&mut file_stream).await.unwrap();
        Handshake {
            reserved: [0; 8],
            info_hash,
            peer_id: REMOTE_PEER_ID,
        }
        .write_to(&mut file_stream)
        .await
        .unwrap();
        PeerMessage::Bitfield { bytes: vec![0x80] }
            .write_to(&mut file_stream)
            .await
            .unwrap();
        assert_eq!(
            PeerMessage::read_from(&mut file_stream, 1024 * 1024)
                .await
                .unwrap(),
            PeerMessage::Interested
        );
        PeerMessage::Unchoke
            .write_to(&mut file_stream)
            .await
            .unwrap();
        assert_eq!(
            PeerMessage::read_from(&mut file_stream, 1024 * 1024)
                .await
                .unwrap(),
            PeerMessage::Request {
                piece_index: 0,
                begin: 0,
                length: piece.len() as u32,
            }
        );
        PeerMessage::Piece {
            piece_index: 0,
            begin: 0,
            block: piece.to_vec(),
        }
        .write_to(&mut file_stream)
        .await
        .unwrap();
    });
    (
        format!(
            "magnet:?xt=urn:btih:{}&x.pe={}:{}",
            hex::encode(info_hash),
            address.ip(),
            address.port()
        ),
        task,
    )
}

async fn wait_for_file(path: &std::path::Path, expected: &[u8]) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if tokio::fs::read(path).await.ok().as_deref() == Some(expected) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("torrent download timed out");
}

async fn wait_for_stopped(manager: &TorrentTaskManager, id: &str) {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if manager.get(id).await.map(|task| task.status) == Some(TorrentTaskStatus::Stopped) {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("torrent task did not stop");
}

#[tokio::test]
async fn manager_downloads_two_torrents_concurrently_and_preserves_both_states() {
    let first_piece = b"first torrent";
    let second_piece = b"second torrent";
    let (first_magnet, first_peer) = spawn_magnet_peer("first.bin", first_piece).await;
    let (second_magnet, second_peer) = spawn_magnet_peer("second.bin", second_piece).await;
    let download_directory = tempfile::tempdir().unwrap();
    let manager = TorrentTaskManager::new();

    let first_id = manager
        .start_torrent(first_magnet, download_directory.path().to_path_buf())
        .await
        .unwrap();
    let second_id = manager
        .start_torrent(second_magnet, download_directory.path().to_path_buf())
        .await
        .unwrap();

    wait_for_file(&download_directory.path().join("first.bin"), first_piece).await;
    wait_for_file(&download_directory.path().join("second.bin"), second_piece).await;
    first_peer.await.unwrap();
    second_peer.await.unwrap();

    assert_eq!(manager.list().await.len(), 2);
    for id in [&first_id, &second_id] {
        let shared = manager.shared_state(id).await.unwrap();
        // Payload becomes readable before the durable commit publishes verified state.
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if shared.lock().await.file_manager.left == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("verified state was not published");
        let state = shared.lock().await;
        assert_eq!(state.file_manager.left, 0);
        assert_eq!(state.file_manager.verified_pieces, vec![true]);
    }

    manager.stop(&first_id).await.unwrap();
    manager.stop(&second_id).await.unwrap();
    wait_for_stopped(&manager, &first_id).await;
    wait_for_stopped(&manager, &second_id).await;

    let mut restored = RuntimeDataManager::new(
        download_directory
            .path()
            .join(".rbittorrent/files.json")
            .to_string_lossy()
            .into_owned(),
    );
    restored.load_data().await.unwrap();
    let manifest = restored.files;
    assert_eq!(manifest.len(), 2);
    assert!(manifest[&first_id].verified_pieces[0]);
    assert!(manifest[&second_id].verified_pieces[0]);
}
