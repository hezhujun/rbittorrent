//! Payload admission waits have independent owners, so control reads can cancel
//! a select waiter without losing its FIFO position or a partially received frame.
use super::*;
use crate::transfer_limits::{RateLimiter, RatePermit, Reservation};
use std::sync::Arc;
use tokio::sync::Mutex;

type Key = (u32, u32, u32);
type Wait = Arc<Mutex<Option<Reservation>>>;
pub(super) struct TransferWait {
    key: Key,
    pending: Wait,
    permit: Option<RatePermit>,
}

pub(super) fn waiter(slot: &Option<TransferWait>) -> Option<Wait> {
    slot.as_ref()
        .filter(|slot| slot.permit.is_none())
        .map(|slot| Arc::clone(&slot.pending))
}

pub(super) async fn ready(wait: Option<Wait>) -> RatePermit {
    let Some(wait) = wait else {
        return std::future::pending().await;
    };
    let mut owned = wait.lock().await;
    let permit = owned.as_mut().expect("pending rate reservation").await;
    // A completed Reservation must never be polled again if control processing
    // subsequently invalidates its request. Only the grant escapes this owner.
    owned.take();
    permit
}

fn key(message: &PeerMessage) -> Option<Key> {
    match *message {
        PeerMessage::Request {
            piece_index,
            begin,
            length,
        } => Some((piece_index, begin, length)),
        _ => None,
    }
}

fn permit_for(
    slot: &mut Option<TransferWait>,
    limiter: &RateLimiter,
    key: Key,
) -> Result<Option<RatePermit>, Box<dyn Error>> {
    if slot.as_ref().is_some_and(|slot| slot.key != key) {
        *slot = None;
    }
    if let Some(wait) = slot {
        if wait.permit.is_some() {
            return Ok(slot.take().and_then(|wait| wait.permit));
        }
        return Ok(None);
    }
    if let Some(permit) = limiter.try_acquire(u64::from(key.2))? {
        return Ok(Some(permit));
    }
    *slot = Some(TransferWait {
        key,
        pending: Arc::new(Mutex::new(Some(limiter.reserve(u64::from(key.2))?))),
        permit: None,
    });
    Ok(None)
}

impl<S: AsyncRead + AsyncWrite + Unpin> PeerSession<S> {
    pub(super) fn download_permit(
        &mut self,
        key: Key,
    ) -> Result<Option<RatePermit>, Box<dyn Error>> {
        let was_waiting = self.download_credit.is_some();
        let permit = permit_for(
            &mut self.download_credit,
            self.transfer_limits.download(),
            key,
        )?;
        if was_waiting && permit.is_some() && !self.requests.has_network_requests() {
            // Local throttling must not spend the generic no-progress budget.
            self.last_download_progress_at = tokio::time::Instant::now();
        }
        Ok(permit)
    }
    pub(super) fn upload_permit(
        &mut self,
        request: &PeerMessage,
    ) -> Result<Option<RatePermit>, Box<dyn Error>> {
        permit_for(
            &mut self.upload_credit,
            self.transfer_limits.upload(),
            key(request).expect("validated upload request"),
        )
    }
    pub(super) fn queue_next_upload_wait(&mut self) -> Result<(), Box<dyn Error>> {
        self.reconcile_transfer_waits();
        if self.upload_credit.is_none()
            && let Some(request) = self.pending_uploads.requests.front()
            && upload_admission(
                request,
                self.state.am_choking,
                self.fast_extension_enabled,
                &self.local_allowed_fast,
                self.super_seed_enabled,
                self.super_seed_piece,
            ) == UploadAdmission::Serve
        {
            let key = key(request).expect("queued upload");
            self.upload_credit = Some(TransferWait {
                key,
                pending: Arc::new(Mutex::new(Some(
                    self.transfer_limits.upload().reserve(u64::from(key.2))?,
                ))),
                permit: None,
            });
        }
        Ok(())
    }
    pub(super) fn grant_download_credit(&mut self, permit: RatePermit) {
        if let Some(slot) = &mut self.download_credit {
            slot.permit = Some(permit);
        }
    }
    pub(super) fn grant_upload_credit(&mut self, permit: RatePermit) {
        if let Some(slot) = &mut self.upload_credit {
            slot.permit = Some(permit);
        }
    }
    pub(super) fn locally_throttled_without_network_request(&self) -> bool {
        (self.download_credit.is_some() || self.upload_credit.is_some())
            && !self.requests.has_network_requests()
    }
    pub(super) fn reconcile_transfer_waits(&mut self) {
        let download = if !self.state.peer_choking {
            self.requests.next_resend().or_else(|| {
                self.requests
                    .peek_next(false, &self.remote_allowed_fast)
                    .as_ref()
                    .and_then(key)
            })
        } else {
            self.requests
                .peek_next(true, &self.remote_allowed_fast)
                .as_ref()
                .and_then(key)
        };
        if self
            .download_credit
            .as_ref()
            .is_some_and(|slot| Some(slot.key) != download)
        {
            self.download_credit = None;
        }
        let upload = self
            .pending_uploads
            .requests
            .front()
            .filter(|request| {
                upload_admission(
                    request,
                    self.state.am_choking,
                    self.fast_extension_enabled,
                    &self.local_allowed_fast,
                    self.super_seed_enabled,
                    self.super_seed_piece,
                ) == UploadAdmission::Serve
            })
            .and_then(key);
        if self
            .upload_credit
            .as_ref()
            .is_some_and(|slot| Some(slot.key) != upload)
        {
            self.upload_credit = None;
        }
    }
    pub(super) async fn receive_with_uploads(
        &mut self,
        file: &mut FileItem,
    ) -> Result<PeerMessage, Box<dyn Error>> {
        enum Ready {
            Read(Option<PeerMessage>),
            Download(RatePermit),
            Upload(RatePermit),
            Retry,
        }
        loop {
            let upload = waiter(&self.upload_credit);
            let download = waiter(&self.download_credit);
            let retry_at = self.requests.retry_at();
            // Reject a read error before entering another await. This preserves
            // its concrete type without carrying a non-Send error over a yield.
            let ready = {
                let selected = tokio::select! {
                    biased;
                    event = self.read_next_event() => event.map(Ready::Read),
                    permit = ready(download) => Ok(Ready::Download(permit)),
                    permit = ready(upload) => Ok(Ready::Upload(permit)),
                    _ = tokio::time::sleep_until(retry_at.unwrap_or_else(tokio::time::Instant::now)), if retry_at.is_some() => Ok(Ready::Retry),
                };
                selected?
            };
            match ready {
                Ready::Read(event) => {
                    if let Some(message) = self.finish_read_event(event).await? {
                        return Ok(message);
                    }
                }
                Ready::Download(permit) => {
                    self.grant_download_credit(permit);
                    self.fill_download_request_window().await?;
                }
                Ready::Upload(permit) => {
                    self.grant_upload_credit(permit);
                    self.send_next_upload(file).await?;
                }
                Ready::Retry => self.fill_download_request_window().await?,
            }
        }
    }
    pub(super) async fn receive_with_downloads(&mut self) -> Result<PeerMessage, Box<dyn Error>> {
        enum Ready {
            Read(Option<PeerMessage>),
            Download(RatePermit),
            Retry,
        }
        loop {
            let download = waiter(&self.download_credit);
            let retry_at = self.requests.retry_at();
            let ready = {
                let selected = tokio::select! {
                    biased;
                    event = self.read_next_event() => event.map(Ready::Read),
                    permit = ready(download) => Ok(Ready::Download(permit)),
                    _ = tokio::time::sleep_until(retry_at.unwrap_or_else(tokio::time::Instant::now)), if retry_at.is_some() => Ok(Ready::Retry),
                };
                selected?
            };
            match ready {
                Ready::Read(event) => {
                    if let Some(message) = self.finish_read_event(event).await? {
                        return Ok(message);
                    }
                }
                Ready::Download(permit) => {
                    self.grant_download_credit(permit);
                    self.fill_download_request_window().await?;
                }
                Ready::Retry => self.fill_download_request_window().await?,
            }
        }
    }
    pub(super) async fn send_shared_upload(
        &mut self,
        shared: &tokio::sync::Mutex<SharedDownloadState>,
    ) -> Result<bool, Box<dyn Error>> {
        if self.pending_uploads.requests.is_empty() {
            return Ok(false);
        }
        let mut file = shared.lock().await.file_manager.file().clone();
        let before = file.uploaded;
        let sent = self.send_next_upload(&mut file).await?;
        if sent {
            let mut state = shared.lock().await;
            state
                .transfer_rates
                .record_payload(0, file.uploaded - before);
            state.file_manager.uploaded = state
                .file_manager
                .uploaded
                .checked_add(file.uploaded - before)
                .ok_or("uploaded byte count overflow")?;
        }
        Ok(sent)
    }
    pub(super) async fn send_shared_v2_upload(
        &mut self,
        shared: &tokio::sync::Mutex<SharedV2DownloadState>,
    ) -> Result<bool, Box<dyn Error>> {
        if self.pending_uploads.requests.is_empty() {
            return Ok(false);
        }
        let mut file = shared.lock().await.file_manager.file().clone();
        let before = file.uploaded;
        let sent = self.send_next_v2_upload(&mut file).await?;
        if sent {
            let bytes = file.uploaded - before;
            let mut state = shared.lock().await;
            state.file_manager.uploaded = state
                .file_manager
                .uploaded
                .checked_add(bytes)
                .ok_or("uploaded byte count overflow")?;
            state.transfer_rates.record_payload(0, bytes);
        }
        Ok(sent)
    }
}

pub(super) async fn legacy_upload<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    file: &mut FileItem,
    state: &mut PeerState,
    max_message_length: usize,
    message_timeout: Duration,
    limiter: RateLimiter,
) -> Result<u64, Box<dyn Error>> {
    let mut wire = PeerWire::new(stream, max_message_length, message_timeout);
    let mut pending = PendingUploadRequests::default();
    let mut reservation: Option<(Key, Reservation)> = None;
    let mut sent = 0_u64;
    loop {
        let next = pending
            .requests
            .front()
            .filter(|_| !state.am_choking)
            .and_then(key);
        if reservation.as_ref().map(|(key, _)| *key) != next {
            reservation = next
                .map(|key| limiter.reserve(u64::from(key.2)).map(|wait| (key, wait)))
                .transpose()?;
        }
        let locally_waiting = reservation.is_some();
        let read = tokio::select! {
            biased;
            read = wire.read_frame() => read,
            permit = async {
                match &mut reservation {
                    Some((_, wait)) => wait.await,
                    None => std::future::pending().await,
                }
            } => {
                reservation = None;
                let request = pending.requests.front().expect("reserved upload");
                let response = piece_response_for_request(file, request).await?;
                let PeerMessage::Piece { block, .. } = &response else { unreachable!() };
                let uploaded = file.uploaded.checked_add(block.len() as u64).ok_or("uploaded byte count overflow")?;
                permit.commit();
                wire.write_message(&response).await?;
                file.uploaded = uploaded;
                crate::traffic::record(0, block.len() as u64);
                pending.pop_next();
                sent = sent.checked_add(1).ok_or("sent block count overflow")?;
                continue;
            }
        };
        let message = match read {
            Ok(message) => message,
            Err(error)
                if error.downcast_ref::<PeerMessageReadError>()
                    == Some(&PeerMessageReadError::ConnectionClosed) =>
            {
                return Ok(sent);
            }
            Err(error)
                if locally_waiting
                    && wire.receive_buffer_is_empty()
                    && error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|error| error.kind() == std::io::ErrorKind::TimedOut) =>
            {
                wire.restart_receive_timeout();
                continue;
            }
            Err(error) => return Err(error),
        };
        state.apply_received_message(&message);
        if matches!(
            message,
            PeerMessage::Request { .. } | PeerMessage::Cancel { .. }
        ) {
            pending.apply_message(state, &message)?;
        }
    }
}

pub(super) async fn legacy_download<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    plan: &mut PieceDownloadPlan,
    max_message_length: usize,
    message_timeout: Duration,
    limiter: RateLimiter,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut wire = PeerWire::new(stream, max_message_length, message_timeout);
    let mut queued: VecDeque<_> = plan.pending_requests().into();
    let mut reservation: Option<Reservation> = None;
    let mut inflight = HashSet::new();
    let mut choking = false;
    loop {
        if !choking
            && reservation.is_none()
            && let Some(request) = queued.front()
        {
            reservation = Some(limiter.reserve(u64::from(key(request).expect("piece request").2))?);
        }
        if queued.is_empty() && inflight.is_empty() {
            return Err("peer did not send a complete piece".into());
        }
        let locally_waiting = reservation.is_some() && inflight.is_empty();
        let read = tokio::select! {
            biased;
            read = wire.read_frame() => read,
            permit = async {
                match &mut reservation { Some(wait) => wait.await, None => std::future::pending().await }
            } => {
                reservation = None;
                let request = queued.front().expect("reserved download");
                permit.commit();
                wire.write_message(request).await?;
                inflight.insert(key(request).expect("piece request"));
                queued.pop_front();
                continue;
            }
        };
        let message = match read {
            Ok(message) => message,
            Err(error)
                if locally_waiting
                    && wire.receive_buffer_is_empty()
                    && error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|error| error.kind() == std::io::ErrorKind::TimedOut) =>
            {
                wire.restart_receive_timeout();
                continue;
            }
            Err(error) => return Err(error),
        };
        match &message {
            PeerMessage::KeepAlive => continue,
            PeerMessage::Choke => {
                choking = true;
                reservation = None;
                continue;
            }
            PeerMessage::Unchoke => {
                choking = false;
                continue;
            }
            PeerMessage::Piece {
                piece_index,
                begin,
                block,
            } if !inflight.remove(&(*piece_index, *begin, block.len() as u32)) => {
                return Err("peer sent an unrequested piece block".into());
            }
            _ => {}
        }
        if let Some(piece) = plan.apply_piece_message(&message)? {
            return Ok(piece);
        }
    }
}
