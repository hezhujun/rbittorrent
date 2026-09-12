use crate::tracker::response::PeerInfo;
use crate::tracker::{
    request_param::TrackerRequestParam, response::TrackerResponse, tracker_manager::TrackerManager,
};
use futures_util::{StreamExt, stream};
use std::time::Duration;

/// Called only for hashes whose metainfo has already established public status.
pub(super) async fn discover(key: [u8; 20], total: u64, trackers: Vec<String>) -> Vec<PeerInfo> {
    let Ok(listener) = tokio::net::TcpListener::bind("0.0.0.0:0").await else {
        return vec![];
    };
    let Ok(address) = listener.local_addr() else {
        return vec![];
    };
    let manager = TrackerManager::new();
    let request = TrackerRequestParam {
        info_hash: key,
        peer_id: rand::random(),
        ip: None,
        port: address.port(),
        uploaded: 0,
        downloaded: 0,
        left: total,
        event: None,
    };
    let manager = &manager;
    let request = &request;
    let mut attempts = stream::iter(trackers.into_iter().take(16))
        .map(|tracker| async move {
            tokio::time::timeout(Duration::from_secs(3), async {
                match manager.request(&tracker, request).await {
                    Ok(TrackerResponse::Success(response)) => response.peers,
                    _ => vec![],
                }
            })
            .await
            .unwrap_or_default()
        })
        .buffer_unordered(4);
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(peers) = attempts.next().await {
            let peers: Vec<_> = peers
                .into_iter()
                .filter(crate::magnet::is_usable_magnet_peer)
                .take(32)
                .collect();
            if !peers.is_empty() {
                return peers;
            }
        }
        vec![]
    })
    .await
    .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn local_tracker_returns_filtered_candidates() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = vec![0; 4096];
            let count = socket.read(&mut request).await.unwrap();
            assert!(
                std::str::from_utf8(&request[..count])
                    .unwrap()
                    .contains("info_hash=")
            );
            let mut body = b"d8:intervali30e5:peers12:".to_vec();
            body.extend_from_slice(&[0, 0, 0, 0, 0, 1, 127, 0, 0, 1, 0x1a, 0xe1]);
            body.push(b'e');
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            socket.write_all(&body).await.unwrap();
        });
        let peers = discover([1; 20], 1, vec![format!("http://{address}/announce")]).await;
        assert_eq!(
            peers,
            vec![PeerInfo {
                peer_id: None,
                ip: "127.0.0.1".into(),
                port: 6881
            }]
        );
        server.await.unwrap();
    }
}
