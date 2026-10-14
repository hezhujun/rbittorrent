//! Bounded, display-only telemetry for one live peer connection.
use super::{state::PeerState, transfer_rate::TransferRateSampler};
use serde::Serialize;
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
};

#[derive(Debug, Clone, Default, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerConnectionSnapshot {
    pub address: String,
    pub peer_id: String,
    pub session_id: u64,
    pub client: Option<String>,
    pub transport: Option<String>,
    pub direction: String,
    pub connected_seconds: u64,
    pub available_pieces: Option<usize>,
    pub total_pieces: Option<usize>,
    pub downloaded_bytes: u64,
    pub uploaded_bytes: u64,
    pub download_bytes_per_second: u64,
    pub upload_bytes_per_second: u64,
    pub am_choking: bool,
    pub am_interested: bool,
    pub peer_choking: bool,
    pub peer_interested: bool,
    pub pending_requests: usize,
}

pub(crate) struct PeerTelemetry {
    started: tokio::time::Instant,
    pub client: Option<String>,
    pub transport: Option<String>,
    pub outbound: bool,
    pub state: PeerState,
    pub inventory: Option<(usize, usize)>,
    pub pending_requests: usize,
    downloaded: u64,
    uploaded: u64,
    rates: TransferRateSampler,
}
impl PeerTelemetry {
    pub fn new(state: PeerState) -> Self {
        Self {
            started: tokio::time::Instant::now(),
            client: None,
            transport: None,
            outbound: false,
            state,
            inventory: None,
            pending_requests: 0,
            downloaded: 0,
            uploaded: 0,
            rates: TransferRateSampler::new(0, 0, 0, 0),
        }
    }
    pub fn record(&mut self, downloaded: u64, uploaded: u64) {
        self.downloaded = self.downloaded.saturating_add(downloaded);
        self.uploaded = self.uploaded.saturating_add(uploaded);
        self.rates.record_payload(downloaded, uploaded);
    }
    pub(super) fn uploaded_bytes(&self) -> u64 {
        self.uploaded
    }

    fn snapshot(
        &mut self,
        session_id: u64,
        address: SocketAddr,
        peer_id: [u8; 20],
    ) -> PeerConnectionSnapshot {
        let (down, up) = self.rates.sample(self.downloaded, self.uploaded);
        PeerConnectionSnapshot {
            address: address.to_string(),
            peer_id: hex::encode(peer_id),
            session_id,
            client: self.client.clone(),
            transport: self.transport.clone(),
            direction: if self.outbound { "outbound" } else { "inbound" }.into(),
            connected_seconds: self.started.elapsed().as_secs(),
            available_pieces: self.inventory.map(|v| v.0),
            total_pieces: self.inventory.map(|v| v.1),
            downloaded_bytes: self.downloaded,
            uploaded_bytes: self.uploaded,
            download_bytes_per_second: down,
            upload_bytes_per_second: up,
            am_choking: self.state.am_choking,
            am_interested: self.state.am_interested,
            peer_choking: self.state.peer_choking,
            peer_interested: self.state.peer_interested,
            pending_requests: self.pending_requests,
        }
    }
}

pub(crate) struct ActivePeer {
    pub address: SocketAddr,
    pub peer_id: [u8; 20],
    pub telemetry: Arc<Mutex<PeerTelemetry>>,
}
impl ActivePeer {
    pub fn snapshot(&self, id: u64) -> PeerConnectionSnapshot {
        self.telemetry
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .snapshot(id, self.address, self.peer_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test(start_paused = true)]
    async fn peer_rates_are_payload_only_poll_independent_and_expire() {
        let mut t = PeerTelemetry::new(PeerState::default());
        let addr = "127.0.0.1:6881".parse().unwrap();
        assert_eq!(t.snapshot(1, addr, [0; 20]).available_pieces, None);
        t.record(300, 150);
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        let first = t.snapshot(1, addr, [0; 20]);
        assert_eq!(
            (
                first.download_bytes_per_second,
                first.upload_bytes_per_second
            ),
            (100, 50)
        );
        assert_eq!(t.snapshot(1, addr, [0; 20]), first);
        tokio::time::advance(std::time::Duration::from_secs(5)).await;
        let last = t.snapshot(1, addr, [0; 20]);
        assert_eq!(
            (last.download_bytes_per_second, last.upload_bytes_per_second),
            (0, 0)
        );
        assert_eq!((last.downloaded_bytes, last.uploaded_bytes), (300, 150));
        assert_eq!(last.connected_seconds, 6);
    }
}
