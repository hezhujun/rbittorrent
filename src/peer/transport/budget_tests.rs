use super::{OutboundPeerConnector, PeerTransportKind};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct AbortOnDrop(tokio::task::AbortHandle);
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[tokio::test]
async fn budget_admission_preserves_plaintext_fallback_after_silent_mse_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut encrypted, _) = listener.accept().await.unwrap();
        let mut first_byte = [0; 1];
        encrypted.read_exact(&mut first_byte).await.unwrap();
        // Keep the encrypted connection open and silent until the client opens
        // its fallback connection. Only its MSE deadline can advance this flow.
        let (mut plaintext, _) = listener.accept().await.unwrap();
        let mut request = [0; 5];
        plaintext.read_exact(&mut request).await.unwrap();
        assert_eq!(&request, b"plain");
        plaintext.write_all(b"ready").await.unwrap();
        drop(encrypted);
    });
    let _abort = AbortOnDrop(server.abort_handle());
    tokio::time::timeout(Duration::from_secs(4), async {
        let connector = OutboundPeerConnector::tcp_only().with_mse(true);
        let mut stream = connector
            .connect_for_torrent(address, Duration::from_millis(500), [0xa6; 20])
            .await
            .expect("MSE timeout must retain the existing plaintext fallback budget");
        assert_eq!(stream.kind(), PeerTransportKind::Tcp);
        stream.write_all(b"plain").await.unwrap();
        let mut response = [0; 5];
        stream.read_exact(&mut response).await.unwrap();
        assert_eq!(&response, b"ready");
        server.await.unwrap();
    })
    .await
    .expect("both the failed encrypted attempt and plaintext fallback must finish");
}
