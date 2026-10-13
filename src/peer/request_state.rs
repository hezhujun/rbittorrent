//! Outgoing request ownership. Wire writes stay with PeerSession; callers commit
//! sent/resend/cancel bookkeeping only after the corresponding write succeeds.
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::error::Error;
use std::time::Duration;
use tokio::time::Instant;

use super::message::PeerMessage;
use super::request_window::DownloadRequestWindow;
use super::snub::PeerSnubTracker;

pub(super) type RequestKey = (u32, u32, u32);

pub(super) struct DownloadRequestState {
    queued: VecDeque<PeerMessage>,
    sent: BTreeMap<RequestKey, Instant>,
    fast_outstanding: HashSet<RequestKey>,
    remote_limit: usize,
    window: DownloadRequestWindow,
    snub: PeerSnubTracker,
    retry_at: Option<Instant>,
    resends: VecDeque<RequestKey>,
}

impl DownloadRequestState {
    pub(super) fn new(snub_timeout: Duration) -> Self {
        Self {
            queued: VecDeque::new(),
            sent: BTreeMap::new(),
            fast_outstanding: HashSet::new(),
            remote_limit: 128,
            window: DownloadRequestWindow::default(),
            snub: PeerSnubTracker::new(snub_timeout),
            retry_at: None,
            resends: VecDeque::new(),
        }
    }

    pub(super) fn replace_queued(&mut self, requests: Vec<PeerMessage>) {
        self.queued = requests.into();
    }

    pub(super) fn extend_queued(&mut self, requests: Vec<PeerMessage>) {
        self.queued.extend(requests);
    }

    pub(super) fn set_remote_limit(&mut self, limit: usize) {
        self.remote_limit = limit;
    }

    pub(super) fn retry_at(&self) -> Option<Instant> {
        self.retry_at
    }

    pub(super) fn retry_ready(&mut self) -> bool {
        if let Some(retry_at) = self.retry_at {
            if Instant::now() < retry_at {
                return false;
            }
            self.retry_at = None;
        }
        true
    }

    pub(super) fn target(&mut self, now: Instant) -> usize {
        self.window.target(now).min(self.remote_limit)
    }

    pub(super) fn sent_count(&self) -> usize {
        self.sent.len()
    }

    pub(super) fn peek_next(
        &self,
        choking: bool,
        allowed_fast: &HashSet<u32>,
    ) -> Option<PeerMessage> {
        self.queued.iter().find(|request| {
            !choking || matches!(request, PeerMessage::Request { piece_index, .. } if allowed_fast.contains(piece_index))
        }).cloned()
    }

    pub(super) fn queue_resends(&mut self) {
        self.resends = self.sent_keys().into();
    }

    pub(super) fn next_resend(&mut self) -> Option<RequestKey> {
        while self
            .resends
            .front()
            .is_some_and(|key| !self.sent.contains_key(key))
        {
            self.resends.pop_front();
        }
        self.resends.front().copied()
    }

    pub(super) fn has_network_requests(&self) -> bool {
        self.sent.keys().any(|key| !self.resends.contains(key))
    }

    pub(super) fn take_next(
        &mut self,
        choking: bool,
        allowed_fast: &HashSet<u32>,
    ) -> Option<PeerMessage> {
        let position = self.queued.iter().position(|request| {
            !choking || matches!(request, PeerMessage::Request { piece_index, .. } if allowed_fast.contains(piece_index))
        });
        position.and_then(|index| self.queued.remove(index))
    }

    pub(super) fn check_fast_capacity(&self) -> Result<(), Box<dyn Error>> {
        if self.fast_outstanding.len() >= 4096 {
            return Err("fast response ledger capacity exhausted".into());
        }
        Ok(())
    }

    pub(super) fn request_written(
        &mut self,
        key: RequestKey,
        fast: bool,
        now: Instant,
    ) -> Result<(), Box<dyn Error>> {
        // Preserve partial bookkeeping if the snub clock/count check fails.
        self.window.request_sent(now);
        self.sent.insert(key, now);
        self.snub.request_sent_at(now)?;
        if fast {
            self.fast_outstanding.insert(key);
        }
        Ok(())
    }

    pub(super) fn accept_response(
        &mut self,
        message: &PeerMessage,
        fast: bool,
    ) -> Result<bool, Box<dyn Error>> {
        let fast_piece_response = if fast {
            match message {
                PeerMessage::Piece {
                    piece_index,
                    begin,
                    block,
                } => Some((
                    *piece_index,
                    *begin,
                    u32::try_from(block.len()).map_err(|_| "piece block length exceeds u32")?,
                )),
                PeerMessage::RejectRequest {
                    piece_index,
                    begin,
                    length,
                } => Some((*piece_index, *begin, *length)),
                _ => None,
            }
        } else {
            None
        };
        if let Some(request) = fast_piece_response
            && !self.fast_outstanding.remove(&request)
        {
            return Err("fast peer responded to a request that was not outstanding".into());
        }
        let response_request = match message {
            PeerMessage::Piece {
                piece_index,
                begin,
                block,
            } => Some((*piece_index, *begin, block.len() as u32)),
            PeerMessage::RejectRequest {
                piece_index,
                begin,
                length,
            } => Some((*piece_index, *begin, *length)),
            _ => None,
        };
        let was_requested =
            response_request.is_some_and(|request| self.sent.remove(&request).is_some());
        if was_requested {
            if matches!(message, PeerMessage::RejectRequest { .. }) {
                self.snub.cancelled_request()?;
            } else {
                self.snub.block_received_at(tokio::time::Instant::now())?;
            }
        }
        Ok(was_requested)
    }

    pub(super) fn accepted_block(&mut self, bytes: u64, now: Instant) {
        self.window.accepted_block(bytes, now);
    }

    pub(super) fn requeue_rejected(&mut self, key: RequestKey, now: Instant) {
        self.queued.push_back(PeerMessage::Request {
            piece_index: key.0,
            begin: key.1,
            length: key.2,
        });
        self.retry_at = Some(now + Duration::from_secs(1));
    }

    pub(super) fn sent_keys(&self) -> Vec<RequestKey> {
        self.sent.keys().copied().collect()
    }

    pub(super) fn resend_written(&mut self, key: RequestKey, now: Instant) {
        self.sent.insert(key, now);
        self.resends.retain(|pending| *pending != key);
    }

    pub(super) fn restart_resend_wait(&mut self) -> Result<(), Box<dyn Error>> {
        if self.snub.outstanding_requests() > 0 {
            self.snub.restart_wait_at(Instant::now())?;
        }
        Ok(())
    }

    pub(super) fn cancel_piece(&mut self, index: u32) -> Vec<RequestKey> {
        self.queued.retain(|request| !matches!(request, PeerMessage::Request { piece_index, .. } if *piece_index == index));
        self.sent
            .keys()
            .filter(|key| key.0 == index)
            .copied()
            .collect()
    }

    pub(super) fn cancel_written(&mut self, key: RequestKey) -> Result<(), Box<dyn Error>> {
        self.sent.remove(&key);
        // Fast peers still owe a Piece or Reject response to the cancelled request.
        self.snub.cancelled_request()
    }

    pub(super) fn is_snubbed_at(&self, now: Instant) -> bool {
        self.has_network_requests() && self.snub.is_snubbed_at(now)
    }

    pub(super) fn has_expired_request(&self, now: Instant) -> bool {
        self.sent.iter().any(|(key, sent)| {
            !self.resends.contains(key)
                && now.saturating_duration_since(*sent) >= Duration::from_secs(60)
        })
    }

    #[cfg(test)]
    pub(super) fn sent(&self) -> &BTreeMap<RequestKey, Instant> {
        &self.sent
    }

    #[cfg(test)]
    pub(super) fn fast_outstanding_count(&self) -> usize {
        self.fast_outstanding.len()
    }

    #[cfg(test)]
    pub(super) fn outstanding_count(&self) -> u32 {
        self.snub.outstanding_requests()
    }
}

#[cfg(test)]
mod tests;
