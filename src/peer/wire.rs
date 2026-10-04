//! Complete peer frames and their cancellation-safe receive state.
//! Protocol negotiation, KeepAlive policy and telemetry remain with PeerSession.
use std::error::Error;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};

use super::block::BLOCK_LENGTH;
use super::message::{PeerMessage, PeerMessageReadError};

pub(super) const STANDARD_PIECE_FRAME_LENGTH: usize = 4 + 9 + BLOCK_LENGTH as usize;

pub(super) struct PeerWire<S> {
    stream: S,
    receive_buffer: Vec<u8>,
    receive_deadline: Option<tokio::time::Instant>,
    max_message_length: usize,
    message_timeout: Duration,
}

impl<S> PeerWire<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    pub(super) fn new(stream: S, max_message_length: usize, message_timeout: Duration) -> Self {
        Self {
            stream,
            receive_buffer: Vec::with_capacity(
                max_message_length
                    .saturating_add(4)
                    .min(STANDARD_PIECE_FRAME_LENGTH),
            ),
            receive_deadline: None,
            max_message_length,
            message_timeout,
        }
    }

    /// Read exactly one frame; a cancelled future leaves bytes and deadline here.
    pub(super) async fn read_frame(&mut self) -> Result<PeerMessage, Box<dyn Error>> {
        if self.receive_deadline.is_none() {
            self.restart_receive_timeout();
        }
        let frame_length = loop {
            if self.receive_buffer.len() >= 4 {
                let message_length =
                    usize::try_from(u32::from_be_bytes(self.receive_buffer[..4].try_into()?))?;
                if message_length > self.max_message_length {
                    return Err("peer message exceeds configured maximum length".into());
                }
                break 4 + message_length;
            }
            self.read_more_of_current_frame().await?;
        };
        while self.receive_buffer.len() < frame_length {
            self.read_more_of_current_frame().await?;
        }
        let message = PeerMessage::decode(&self.receive_buffer[..frame_length])?;
        self.receive_buffer.drain(..frame_length);
        self.receive_deadline = None;
        Ok(message)
    }

    pub(super) fn receive_buffer_is_empty(&self) -> bool {
        self.receive_buffer.is_empty()
    }

    /// Session policy grants a fresh read budget only after a successful idle probe.
    pub(super) fn restart_receive_timeout(&mut self) {
        self.receive_deadline = Some(tokio::time::Instant::now() + self.message_timeout);
    }

    pub(super) fn write_timeout(&self) -> Duration {
        self.message_timeout.min(Duration::from_secs(10))
    }

    pub(super) fn stream(&self) -> &S {
        &self.stream
    }

    pub(super) fn into_inner(self) -> S {
        self.stream
    }

    #[cfg(test)]
    pub(super) fn buffered_bytes(&self) -> &[u8] {
        &self.receive_buffer
    }

    #[cfg(test)]
    pub(super) fn receive_buffer_capacity(&self) -> usize {
        self.receive_buffer.capacity()
    }

    async fn read_more_of_current_frame(&mut self) -> Result<(), Box<dyn Error>> {
        let deadline = self
            .receive_deadline
            .ok_or("peer message read deadline is not initialized")?;
        let read =
            tokio::time::timeout_at(deadline, self.stream.read_buf(&mut self.receive_buffer))
                .await
                .map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::TimedOut, "peer message timed out")
                })??;
        if read == 0 {
            if !self.receive_buffer.is_empty() {
                let declared_length = self
                    .receive_buffer
                    .get(..4)
                    .map(|bytes| u32::from_be_bytes(bytes.try_into().expect("four-byte prefix")));
                let message_id = self.receive_buffer.get(4).copied();
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    format!(
                        "peer message frame ended before its declared length: buffered_bytes={} declared_length={declared_length:?} message_id={message_id:?}",
                        self.receive_buffer.len()
                    ),
                )
                .into());
            }
            return Err(PeerMessageReadError::ConnectionClosed.into());
        }
        Ok(())
    }

    pub(super) async fn write_message(
        &mut self,
        message: &PeerMessage,
    ) -> Result<(), Box<dyn Error>> {
        let frame = message.encode();
        let message_id = frame.get(4).copied();
        let frame_bytes = frame.len();
        let timeout = self.message_timeout.min(Duration::from_secs(10));
        tokio::time::timeout(timeout, async {
            // Drain the other direction while writing, but never decode/apply a
            // later frame before this send finishes. Bound read-ahead independently
            // of peer-provided lengths and preserve the original receive deadline.
            const MAX_WRITE_READ_AHEAD: usize = 4 * 1024 * 1024;
            let (mut reader, mut writer) = tokio::io::split(&mut self.stream);
            let write = tokio::io::AsyncWriteExt::write_all(&mut writer, &frame);
            tokio::pin!(write);
            let mut read_open = true;
            let mut buffer = [0_u8; 16 * 1024];
            loop {
                let available = MAX_WRITE_READ_AHEAD.saturating_sub(self.receive_buffer.len()).min(buffer.len());
                tokio::select! {
                    result = &mut write => return result,
                    result = reader.read(&mut buffer[..available]), if read_open && available > 0 => {
                        let read = result?;
                        if read == 0 { read_open = false; }
                        else { self.receive_buffer.extend_from_slice(&buffer[..read]); }
                    }
                }
            }
        })
            .await
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("peer wire write timed out: message_id={message_id:?} frame_bytes={frame_bytes} timeout_ms={}", timeout.as_millis()),
                )
            })??;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
