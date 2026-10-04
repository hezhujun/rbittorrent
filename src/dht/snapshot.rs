//! Serializable routing hints shared by the runtime and its persistent cache.
use super::krpc::NodeId;
use serde::{Deserialize, Serialize};
use std::net::SocketAddrV4;

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct RoutingNodeSnapshot {
    pub id: NodeId,
    pub address: SocketAddrV4,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub struct RoutingNodeSnapshot6 {
    pub id: NodeId,
    pub address: std::net::SocketAddrV6,
}
