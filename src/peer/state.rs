use crate::peer::message::PeerMessage;

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PeerState {
    pub am_choking: bool,
    pub am_interested: bool,
    pub peer_choking: bool,
    pub peer_interested: bool,
}

impl Default for PeerState {
    fn default() -> Self {
        Self {
            am_choking: true,
            am_interested: false,
            peer_choking: true,
            peer_interested: false,
        }
    }
}

impl PeerState {
    pub fn apply_received_message(&mut self, message: &PeerMessage) {
        match message {
            PeerMessage::Choke => self.peer_choking = true,
            PeerMessage::Unchoke => self.peer_choking = false,
            PeerMessage::Interested => self.peer_interested = true,
            PeerMessage::NotInterested => self.peer_interested = false,
            _ => {}
        }
    }

    pub fn apply_sent_message(&mut self, message: &PeerMessage) {
        match message {
            PeerMessage::Choke => self.am_choking = true,
            PeerMessage::Unchoke => self.am_choking = false,
            PeerMessage::Interested => self.am_interested = true,
            PeerMessage::NotInterested => self.am_interested = false,
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peer_state_starts_choked_and_not_interested_on_both_sides() {
        let state = PeerState::default();

        assert!(state.am_choking);
        assert!(!state.am_interested);
        assert!(state.peer_choking);
        assert!(!state.peer_interested);
    }

    #[test]
    fn received_state_messages_update_peer_side_only() {
        let mut state = PeerState::default();

        state.apply_received_message(&PeerMessage::Unchoke);
        assert!(!state.peer_choking);
        assert!(state.am_choking);

        state.apply_received_message(&PeerMessage::Interested);
        assert!(state.peer_interested);
        assert!(!state.am_interested);

        state.apply_received_message(&PeerMessage::Choke);
        state.apply_received_message(&PeerMessage::NotInterested);
        assert!(state.peer_choking);
        assert!(!state.peer_interested);
    }

    #[test]
    fn received_non_state_message_does_not_change_choke_or_interest() {
        let mut state = PeerState {
            am_choking: false,
            am_interested: true,
            peer_choking: false,
            peer_interested: true,
        };
        let expected = state.clone();

        state.apply_received_message(&PeerMessage::KeepAlive);

        assert_eq!(state, expected);
    }

    #[test]
    fn sent_state_messages_update_local_side_only() {
        let mut state = PeerState::default();

        state.apply_sent_message(&PeerMessage::Unchoke);
        assert!(!state.am_choking);
        assert!(state.peer_choking);

        state.apply_sent_message(&PeerMessage::Interested);
        assert!(state.am_interested);
        assert!(!state.peer_interested);

        state.apply_sent_message(&PeerMessage::Choke);
        state.apply_sent_message(&PeerMessage::NotInterested);
        assert!(state.am_choking);
        assert!(!state.am_interested);
    }

    #[test]
    fn sent_non_state_message_does_not_change_choke_or_interest() {
        let mut state = PeerState {
            am_choking: false,
            am_interested: true,
            peer_choking: false,
            peer_interested: true,
        };
        let expected = state.clone();

        state.apply_sent_message(&PeerMessage::KeepAlive);

        assert_eq!(state, expected);
    }
}
