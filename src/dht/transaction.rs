use std::collections::HashMap;
use std::net::SocketAddr;

use super::krpc::KrpcMessage;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum TransactionError {
    CapacityExhausted,
    NotResponse,
    Unknown,
    TimedOut,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PendingTransaction {
    pub remote: SocketAddr,
    pub transaction_id: Vec<u8>,
    pub deadline_seconds: u64,
}

#[derive(Debug, Clone, Default)]
pub struct TransactionManager {
    next_id: u16,
    pending: HashMap<(SocketAddr, Vec<u8>), PendingTransaction>,
}

impl TransactionManager {
    pub fn begin<A: Into<SocketAddr>>(
        &mut self,
        remote: A,
        now_seconds: u64,
        timeout_seconds: u64,
    ) -> Result<Vec<u8>, TransactionError> {
        let remote = remote.into();
        for _ in 0..=u16::MAX {
            let transaction_id = self.next_id.to_be_bytes().to_vec();
            self.next_id = self.next_id.wrapping_add(1);
            let key = (remote, transaction_id.clone());
            if self.pending.contains_key(&key) {
                continue;
            }
            self.pending.insert(
                key,
                PendingTransaction {
                    remote,
                    transaction_id: transaction_id.clone(),
                    deadline_seconds: now_seconds.saturating_add(timeout_seconds),
                },
            );
            return Ok(transaction_id);
        }
        Err(TransactionError::CapacityExhausted)
    }

    pub fn complete<A: Into<SocketAddr>>(
        &mut self,
        remote: A,
        message: &KrpcMessage,
        now_seconds: u64,
    ) -> Result<PendingTransaction, TransactionError> {
        if !is_response(message) {
            return Err(TransactionError::NotResponse);
        }
        let key = (remote.into(), message.transaction_id().to_vec());
        let Some(pending) = self.pending.remove(&key) else {
            return Err(TransactionError::Unknown);
        };
        if now_seconds > pending.deadline_seconds {
            return Err(TransactionError::TimedOut);
        }
        Ok(pending)
    }

    pub fn expire(&mut self, now_seconds: u64) -> usize {
        let before = self.pending.len();
        self.pending
            .retain(|_, pending| now_seconds <= pending.deadline_seconds);
        before - self.pending.len()
    }

    pub fn cancel<A: Into<SocketAddr>>(&mut self, remote: A, transaction_id: &[u8]) -> bool {
        self.pending
            .remove(&(remote.into(), transaction_id.to_vec()))
            .is_some()
    }

    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }
}

fn is_response(message: &KrpcMessage) -> bool {
    matches!(
        message,
        KrpcMessage::Error { .. }
            | KrpcMessage::PingResponse { .. }
            | KrpcMessage::FindNodeResponse { .. }
            | KrpcMessage::GetPeersResponseNodes { .. }
            | KrpcMessage::GetPeersResponseValues { .. }
    )
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};

    use super::*;

    const LOCAL_ID: [u8; 20] = [9; 20];

    fn remote(last_octet: u8) -> SocketAddrV4 {
        SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, last_octet), 6881)
    }

    fn response(transaction_id: Vec<u8>) -> KrpcMessage {
        KrpcMessage::PingResponse {
            transaction_id,
            node_id: LOCAL_ID,
        }
    }

    #[test]
    fn transaction_ids_are_two_byte_big_endian_values() {
        let mut manager = TransactionManager::default();

        assert_eq!(manager.begin(remote(1), 10, 5).unwrap(), [0, 0]);
        assert_eq!(manager.begin(remote(1), 10, 5).unwrap(), [0, 1]);
        assert_eq!(manager.pending_len(), 2);
    }

    #[test]
    fn response_requires_matching_remote_and_transaction_id() {
        let mut manager = TransactionManager::default();
        let transaction_id = manager.begin(remote(1), 10, 5).unwrap();
        let message = response(transaction_id);

        assert_eq!(
            manager.complete(remote(2), &message, 11),
            Err(TransactionError::Unknown)
        );
        assert_eq!(manager.pending_len(), 1);
        assert_eq!(
            manager.complete(remote(1), &message, 11).unwrap().remote,
            SocketAddr::V4(remote(1))
        );
        assert_eq!(manager.pending_len(), 0);
    }

    #[test]
    fn ipv6_response_requires_matching_remote_and_transaction_id() {
        let mut manager = TransactionManager::default();
        let remote = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0);
        let wrong_remote = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6882, 0, 0);
        let transaction_id = manager.begin(remote, 10, 5).unwrap();
        let message = response(transaction_id);

        assert_eq!(
            manager.complete(wrong_remote, &message, 11),
            Err(TransactionError::Unknown)
        );
        assert_eq!(manager.pending_len(), 1);
        assert_eq!(
            manager.complete(remote, &message, 11).unwrap().remote,
            SocketAddr::V6(remote)
        );
        assert_eq!(manager.pending_len(), 0);
    }

    #[test]
    fn late_response_times_out_and_removes_transaction() {
        let mut manager = TransactionManager::default();
        let transaction_id = manager.begin(remote(1), 10, 5).unwrap();

        assert_eq!(
            manager.complete(remote(1), &response(transaction_id), 16),
            Err(TransactionError::TimedOut)
        );
        assert_eq!(manager.pending_len(), 0);
    }

    #[test]
    fn expire_removes_deadlines_before_now_but_keeps_current_second() {
        let mut manager = TransactionManager::default();
        manager.begin(remote(1), 10, 5).unwrap();
        manager.begin(remote(2), 10, 6).unwrap();

        assert_eq!(manager.expire(15), 0);
        assert_eq!(manager.expire(16), 1);
        assert_eq!(manager.pending_len(), 1);
    }

    #[test]
    fn query_cannot_complete_outbound_transaction() {
        let mut manager = TransactionManager::default();
        let transaction_id = manager.begin(remote(1), 10, 5).unwrap();
        let query = KrpcMessage::PingQuery {
            transaction_id,
            node_id: LOCAL_ID,
        };

        assert_eq!(
            manager.complete(remote(1), &query, 11),
            Err(TransactionError::NotResponse)
        );
        assert_eq!(manager.pending_len(), 1);
    }
}
