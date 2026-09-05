use serde::{Deserialize, Serialize};
use tokio::net::TcpListener;

#[derive(Debug, Eq, PartialEq, Serialize, Deserialize, Clone, Copy)]
pub enum TrackerAnnouncementEvent {
    Started,
    Stopped,
    Completed,
    Paused,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct TrackerTransferStats {
    pub downloaded: u64,
    pub uploaded: u64,
    pub left: u64,
}

impl TrackerAnnouncementEvent {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Started => "started",
            Self::Stopped => "stopped",
            Self::Completed => "completed",
            Self::Paused => "paused",
        }
    }
}

impl From<TrackerAnnouncementEvent> for &'static str {
    fn from(event: TrackerAnnouncementEvent) -> Self {
        event.as_str()
    }
}

#[derive(Debug, Eq, PartialEq)]
pub struct TrackerAnnounceLifecycle {
    was_complete_at_start: bool,
    completed_announced: bool,
}

impl TrackerAnnounceLifecycle {
    pub fn new(initial_left: u64) -> Self {
        Self {
            was_complete_at_start: initial_left == 0,
            completed_announced: false,
        }
    }

    pub fn started_event(&self) -> TrackerAnnouncementEvent {
        TrackerAnnouncementEvent::Started
    }

    pub fn completion_event(&mut self, left: u64) -> Option<TrackerAnnouncementEvent> {
        if self.was_complete_at_start || self.completed_announced || left != 0 {
            return None;
        }
        self.completed_announced = true;
        Some(TrackerAnnouncementEvent::Completed)
    }

    pub fn stopped_event(&self) -> TrackerAnnouncementEvent {
        TrackerAnnouncementEvent::Stopped
    }
}

#[derive(Clone)]
pub struct TrackerRequestParam {
    pub info_hash: [u8; 20],
    pub peer_id: [u8; 20],
    pub ip: Option<String>,
    pub port: u16,
    pub uploaded: u64,
    pub downloaded: u64,
    pub left: u64,
    pub event: Option<TrackerAnnouncementEvent>,
}

impl TrackerRequestParam {
    pub fn mark_partial_seed(&mut self, partial_seed: bool) {
        if partial_seed && self.event != Some(TrackerAnnouncementEvent::Stopped) {
            self.event = Some(TrackerAnnouncementEvent::Paused);
        }
    }

    pub fn set_port_from_listener(&mut self, listener: &TcpListener) -> std::io::Result<()> {
        self.port = listener.local_addr()?.port();
        Ok(())
    }

    pub fn update_transfer_stats(&mut self, stats: TrackerTransferStats) {
        self.downloaded = stats.downloaded;
        self.uploaded = stats.uploaded;
        self.left = stats.left;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifecycle_emits_started_one_completed_and_stopped() {
        let mut lifecycle = TrackerAnnounceLifecycle::new(10);

        assert_eq!(lifecycle.started_event(), TrackerAnnouncementEvent::Started);
        assert_eq!(lifecycle.completion_event(5), None);
        assert_eq!(
            lifecycle.completion_event(0),
            Some(TrackerAnnouncementEvent::Completed)
        );
        assert_eq!(lifecycle.completion_event(0), None);
        assert_eq!(lifecycle.stopped_event(), TrackerAnnouncementEvent::Stopped);
    }

    #[test]
    fn lifecycle_skips_completed_when_file_was_complete_at_start() {
        let mut lifecycle = TrackerAnnounceLifecycle::new(0);

        assert_eq!(lifecycle.completion_event(0), None);
        assert_eq!(lifecycle.completion_event(0), None);
    }

    #[test]
    fn bep21_paused_event_uses_the_http_tracker_value() {
        assert_eq!(TrackerAnnouncementEvent::Paused.as_str(), "paused");
    }
}
