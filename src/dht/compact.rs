use std::error::Error;
use std::io;
use std::net::{Ipv6Addr, SocketAddrV4, SocketAddrV6};

use super::krpc::NodeId;
use crate::compact::{COMPACT_IPV4_LEN, decode_ipv4, encode_ipv4};

pub const COMPACT_PEER_LEN: usize = COMPACT_IPV4_LEN;
pub const COMPACT_NODE_LEN: usize = 26;
pub const COMPACT_NODE6_LEN: usize = 38;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct CompactNode {
    pub id: NodeId,
    pub address: SocketAddrV4,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct CompactNode6 {
    pub id: NodeId,
    pub address: SocketAddrV6,
}

pub fn encode_peer(address: SocketAddrV4) -> Result<[u8; COMPACT_PEER_LEN], Box<dyn Error>> {
    encode_ipv4(address)
}

pub fn decode_peer(encoded: &[u8]) -> Result<SocketAddrV4, Box<dyn Error>> {
    decode_ipv4(encoded)
}

pub fn encode_node(node: CompactNode) -> Result<[u8; COMPACT_NODE_LEN], Box<dyn Error>> {
    let mut encoded = [0; COMPACT_NODE_LEN];
    encoded[..20].copy_from_slice(&node.id);
    encoded[20..].copy_from_slice(&encode_peer(node.address)?);
    Ok(encoded)
}

pub fn decode_node(encoded: &[u8]) -> Result<CompactNode, Box<dyn Error>> {
    if encoded.len() != COMPACT_NODE_LEN {
        return Err(invalid_data("compact node must contain exactly 26 bytes").into());
    }
    let id = encoded[..20]
        .try_into()
        .map_err(|_| invalid_data("compact node id must contain exactly 20 bytes"))?;
    let address = decode_peer(&encoded[20..])?;
    Ok(CompactNode { id, address })
}

pub fn encode_nodes(nodes: &[CompactNode]) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut encoded = Vec::with_capacity(nodes.len() * COMPACT_NODE_LEN);
    for node in nodes {
        encoded.extend_from_slice(&encode_node(*node)?);
    }
    Ok(encoded)
}

pub fn decode_nodes(encoded: &[u8]) -> Result<Vec<CompactNode>, Box<dyn Error>> {
    if !encoded.len().is_multiple_of(COMPACT_NODE_LEN) {
        return Err(invalid_data("compact node list length must be a multiple of 26").into());
    }
    encoded.chunks(COMPACT_NODE_LEN).map(decode_node).collect()
}

pub fn encode_node6(node: CompactNode6) -> Result<[u8; COMPACT_NODE6_LEN], Box<dyn Error>> {
    if node.address.port() == 0 {
        return Err(invalid_data("compact IPv6 node port must be positive").into());
    }
    let mut encoded = [0; COMPACT_NODE6_LEN];
    encoded[..20].copy_from_slice(&node.id);
    encoded[20..36].copy_from_slice(&node.address.ip().octets());
    encoded[36..].copy_from_slice(&node.address.port().to_be_bytes());
    Ok(encoded)
}

pub fn decode_node6(encoded: &[u8]) -> Result<CompactNode6, Box<dyn Error>> {
    if encoded.len() != COMPACT_NODE6_LEN {
        return Err(invalid_data("compact IPv6 node must contain exactly 38 bytes").into());
    }
    let id = encoded[..20]
        .try_into()
        .map_err(|_| invalid_data("compact IPv6 node id must contain exactly 20 bytes"))?;
    let ip =
        Ipv6Addr::from(<[u8; 16]>::try_from(&encoded[20..36]).map_err(|_| {
            invalid_data("compact IPv6 node address must contain exactly 16 bytes")
        })?);
    let port = u16::from_be_bytes([encoded[36], encoded[37]]);
    if port == 0 {
        return Err(invalid_data("compact IPv6 node port must be positive").into());
    }
    Ok(CompactNode6 {
        id,
        address: SocketAddrV6::new(ip, port, 0, 0),
    })
}

pub fn encode_nodes6(nodes: &[CompactNode6]) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut encoded = Vec::with_capacity(nodes.len() * COMPACT_NODE6_LEN);
    for node in nodes {
        encoded.extend_from_slice(&encode_node6(*node)?);
    }
    Ok(encoded)
}

pub fn decode_nodes6(encoded: &[u8]) -> Result<Vec<CompactNode6>, Box<dyn Error>> {
    if !encoded.len().is_multiple_of(COMPACT_NODE6_LEN) {
        return Err(invalid_data("compact IPv6 node list length must be a multiple of 38").into());
    }
    encoded
        .chunks(COMPACT_NODE6_LEN)
        .map(decode_node6)
        .collect()
}

fn invalid_data(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV6};

    use super::*;

    #[test]
    fn compact_peer_uses_ipv4_octets_and_network_byte_order_port() {
        let address = SocketAddrV4::new(Ipv4Addr::new(127, 0, 0, 1), 6881);

        assert_eq!(encode_peer(address).unwrap(), [127, 0, 0, 1, 0x1a, 0xe1]);
        assert_eq!(decode_peer(&[127, 0, 0, 1, 0x1a, 0xe1]).unwrap(), address);
    }

    #[test]
    fn compact_node_is_node_id_followed_by_compact_peer() {
        let node = CompactNode {
            id: *b"abcdefghij0123456789",
            address: SocketAddrV4::new(Ipv4Addr::new(10, 20, 30, 40), 0x1234),
        };
        let encoded = encode_node(node).unwrap();

        assert_eq!(&encoded[..20], b"abcdefghij0123456789");
        assert_eq!(&encoded[20..], &[10, 20, 30, 40, 0x12, 0x34]);
        assert_eq!(decode_node(&encoded).unwrap(), node);
    }

    #[test]
    fn compact_node_list_concatenates_and_decodes_multiple_records() {
        let nodes = [
            CompactNode {
                id: [1; 20],
                address: SocketAddrV4::new(Ipv4Addr::new(1, 2, 3, 4), 1),
            },
            CompactNode {
                id: [2; 20],
                address: SocketAddrV4::new(Ipv4Addr::new(5, 6, 7, 8), 65535),
            },
        ];

        let encoded = encode_nodes(&nodes).unwrap();
        assert_eq!(encoded.len(), 52);
        assert_eq!(decode_nodes(&encoded).unwrap(), nodes);
        assert!(decode_nodes(&[]).unwrap().is_empty());
    }

    #[test]
    fn compact_contacts_reject_truncated_records_and_zero_port() {
        assert_eq!(
            decode_peer(&[127, 0, 0, 1, 1]).unwrap_err().to_string(),
            "compact IPv4 contact must contain exactly 6 bytes"
        );
        assert_eq!(
            decode_node(&[0; 25]).unwrap_err().to_string(),
            "compact node must contain exactly 26 bytes"
        );
        assert_eq!(
            decode_nodes(&[0; 27]).unwrap_err().to_string(),
            "compact node list length must be a multiple of 26"
        );
        assert_eq!(
            decode_peer(&[127, 0, 0, 1, 0, 0]).unwrap_err().to_string(),
            "compact IPv4 contact port must be positive"
        );
    }

    #[test]
    fn compact_ipv6_node_is_id_address_octets_and_network_byte_order_port() {
        let node = CompactNode6 {
            id: *b"abcdefghij0123456789",
            address: SocketAddrV6::new(
                "2001:db8:1:2:3:4:5:6".parse::<Ipv6Addr>().unwrap(),
                0x1234,
                0,
                0,
            ),
        };

        let encoded = encode_node6(node).unwrap();
        assert_eq!(encoded.len(), 38);
        assert_eq!(&encoded[..20], b"abcdefghij0123456789");
        assert_eq!(&encoded[20..36], &node.address.ip().octets());
        assert_eq!(&encoded[36..], &[0x12, 0x34]);
        assert_eq!(decode_node6(&encoded).unwrap(), node);
    }

    #[test]
    fn compact_ipv6_node_list_round_trips_and_rejects_invalid_records() {
        let nodes = [
            CompactNode6 {
                id: [1; 20],
                address: SocketAddrV6::new(Ipv6Addr::LOCALHOST, 1, 0, 0),
            },
            CompactNode6 {
                id: [2; 20],
                address: SocketAddrV6::new(Ipv6Addr::UNSPECIFIED, 65535, 0, 0),
            },
        ];

        let encoded = encode_nodes6(&nodes).unwrap();
        assert_eq!(encoded.len(), 76);
        assert_eq!(decode_nodes6(&encoded).unwrap(), nodes);
        assert!(decode_nodes6(&[]).unwrap().is_empty());
        assert_eq!(
            decode_node6(&[0; 37]).unwrap_err().to_string(),
            "compact IPv6 node must contain exactly 38 bytes"
        );
        assert_eq!(
            decode_nodes6(&[0; 39]).unwrap_err().to_string(),
            "compact IPv6 node list length must be a multiple of 38"
        );
        assert_eq!(
            decode_node6(&[0; 38]).unwrap_err().to_string(),
            "compact IPv6 node port must be positive"
        );
    }
}
