#[path = "support/pipeline_capture.rs"]
mod pipeline_capture;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::{Router, routing::get};
use rbittorrent::bencode::BencodeValue;
use rbittorrent::peer::{handshake::Handshake, message::PeerMessage, session::SharedPeerListener};
use rbittorrent::torrent_runner::{
    prepare_torrent_with_dht_handle_and_services, run_prepared_torrent,
};
use sha1::{Digest, Sha1};
use tokio::{net::TcpListener, sync::watch, task::JoinHandle};

struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

// Exercise the real runner entry, HTTP trackers, TCP handshake, piece hash, payload and orderly shutdown.
// The slow response is held behind a gate, not a timing assumption about tracker ordering.
#[tokio::test]
async fn public_runner_verifies_payload_before_slow_tracker_round_finishes() {
    let capture = pipeline_capture::PipelineCapture::install();
    let root = tempfile::tempdir().unwrap();
    let payload = b"public tracker pipeline";
    let seed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let seed_port = seed.local_addr().unwrap().port();
    let (handshaken, handshake_seen) = watch::channel(false);
    let _seed = AbortOnDrop(tokio::spawn(async move {
        let (mut stream, _) = seed.accept().await.unwrap();
        let request = Handshake::read_from(&mut stream).await.unwrap();
        Handshake {
            reserved: [0; 8],
            info_hash: request.info_hash,
            peer_id: *b"-RB0001-PIPELINESEED",
        }
        .write_to(&mut stream)
        .await
        .unwrap();
        handshaken.send_replace(true);
        PeerMessage::Bitfield { bytes: vec![0x80] }
            .write_to(&mut stream)
            .await
            .unwrap();
        PeerMessage::Unchoke.write_to(&mut stream).await.unwrap();
        while let Ok(message) = PeerMessage::read_from(&mut stream, 1024 * 1024)
            .await
            .map_err(|error| error.to_string())
        {
            if let PeerMessage::Request {
                piece_index,
                begin,
                length,
            } = message
            {
                assert_eq!((piece_index, begin, length), (0, 0, payload.len() as u32));
                PeerMessage::Piece {
                    piece_index,
                    begin,
                    block: payload.to_vec(),
                }
                .write_to(&mut stream)
                .await
                .unwrap();
            }
        }
    }));
    let peers = [vec![127, 0, 0, 1], seed_port.to_be_bytes().to_vec()].concat();
    let response = BencodeValue::Dict(BTreeMap::from([
        (b"interval".to_vec(), BencodeValue::Integer(1800)),
        (b"peers".to_vec(), BencodeValue::String(peers)),
    ]))
    .encode();
    let (slow_started, mut slow_seen) = watch::channel(false);
    let (release_slow, slow_release) = watch::channel(false);
    let fast_response = response.clone();
    let app = Router::new()
        .route(
            "/fast",
            get(move || {
                let response = fast_response.clone();
                async move { response }
            }),
        )
        .route(
            "/slow",
            get(move || {
                let response = response.clone();
                let mut released = slow_release.clone();
                slow_started.send_replace(true);
                async move {
                    released.wait_for(|released| *released).await.unwrap();
                    response
                }
            }),
        );
    let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = http.local_addr().unwrap();
    let _http = AbortOnDrop(tokio::spawn(async move {
        axum::serve(http, app).await.unwrap();
    }));
    let fast = format!("http://{address}/fast");
    let slow = format!("http://{address}/slow");
    let info = BencodeValue::Dict(BTreeMap::from([
        (
            b"length".to_vec(),
            BencodeValue::Integer(payload.len() as i64),
        ),
        (
            b"name".to_vec(),
            BencodeValue::String(b"payload.bin".to_vec()),
        ),
        (
            b"piece length".to_vec(),
            BencodeValue::Integer(payload.len() as i64),
        ),
        (
            b"pieces".to_vec(),
            BencodeValue::String(Sha1::digest(payload).to_vec()),
        ),
    ]));
    let metainfo = BencodeValue::Dict(BTreeMap::from([
        (
            b"announce".to_vec(),
            BencodeValue::String(fast.as_bytes().to_vec()),
        ),
        (
            b"announce-list".to_vec(),
            BencodeValue::List(vec![BencodeValue::List(vec![
                BencodeValue::String(fast.into_bytes()),
                BencodeValue::String(slow.into_bytes()),
            ])]),
        ),
        (b"info".to_vec(), info),
    ]));
    let source = root.path().join("pipeline.torrent");
    tokio::fs::write(&source, metainfo.encode()).await.unwrap();
    let listener =
        SharedPeerListener::bind("127.0.0.1".parse().unwrap(), &[0], Duration::from_secs(1))
            .await
            .unwrap();
    let mut prepared = Box::pin(prepare_torrent_with_dht_handle_and_services(
        source.to_string_lossy().into_owned(),
        root.path().join("download"),
        None,
        listener,
        None,
        None,
    ))
    .await
    .unwrap();
    prepared.input.public_tracker_discovery = true;
    // Only the HTTP trackers may supply candidates in this regression.
    prepared.input.lsd_peers = None;
    assert!(prepared.input.static_peers.is_empty());
    assert!(prepared.input.bootstrap_response.is_none());
    let info_hash = prepared.input.info_hash;
    let manifest = prepared.input.runtime_data_manager.data_path.clone();
    let state = Arc::clone(&prepared.input.shared_state);
    let (shutdown, _) = watch::channel(false);
    let run = Box::pin(run_prepared_torrent(prepared, shutdown.clone()));
    let verify = async {
        let started = Instant::now();
        let early = tokio::time::timeout(Duration::from_secs(2), async {
            slow_seen.wait_for(|seen| *seen).await.unwrap();
            loop {
                if state.lock().await.file_manager.file().verified_pieces == [true] {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert!(*handshake_seen.borrow());
            assert!(!*release_slow.borrow());
            assert_eq!(
                tokio::fs::read(root.path().join("download/payload.bin"))
                    .await
                    .unwrap(),
                payload
            );
        })
        .await;
        let elapsed = started.elapsed();
        // Always release fixtures and stop the runner, including the expected pre-fix failure.
        release_slow.send_replace(true);
        shutdown.send_replace(true);
        (early, elapsed)
    };
    let (run, (early, elapsed)) =
        tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(run, verify) })
            .await
            .expect("runner must drain its owned workers on shutdown");
    capture.retain();
    run.unwrap();
    early.expect("verified payload must arrive while the slow tracker is still gated");
    let mut restored = rbittorrent::file_manager::RuntimeDataManager::new(manifest);
    restored.load_data().await.unwrap();
    let persisted = restored
        .files
        .values()
        .find(|file| file.id == hex::encode(info_hash))
        .unwrap();
    assert_eq!(persisted.left, 0);
    assert_eq!(persisted.verified_pieces, [true]);
    let sidecar = restored
        .read_file_state(&root.path().join("download/payload.bin.rbittorrent"))
        .await
        .unwrap();
    assert_eq!(sidecar.left, 0);
    assert_eq!(sidecar.verified_pieces, [true]);
    pipeline_capture::assert_download_pipeline(&capture.text(), &hex::encode(info_hash));
    eprintln!("verified payload before tracker gate release: {elapsed:?}");
}
