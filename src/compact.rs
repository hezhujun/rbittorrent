use std::error::Error;
use std::io;
use std::net::{Ipv4Addr, SocketAddrV4};

pub const COMPACT_IPV4_LEN: usize = 6;

pub fn encode_ipv4(address: SocketAddrV4) -> Result<[u8; COMPACT_IPV4_LEN], Box<dyn Error>> {
    if address.port() == 0 {
        return Err(invalid_data("compact IPv4 contact port must be positive").into());
    }
    let mut encoded = [0; COMPACT_IPV4_LEN];
    encoded[..4].copy_from_slice(&address.ip().octets());
    encoded[4..].copy_from_slice(&address.port().to_be_bytes());
    Ok(encoded)
}

pub fn decode_ipv4(encoded: &[u8]) -> Result<SocketAddrV4, Box<dyn Error>> {
    if encoded.len() != COMPACT_IPV4_LEN {
        return Err(invalid_data("compact IPv4 contact must contain exactly 6 bytes").into());
    }
    let port = u16::from_be_bytes([encoded[4], encoded[5]]);
    if port == 0 {
        return Err(invalid_data("compact IPv4 contact port must be positive").into());
    }
    Ok(SocketAddrV4::new(
        Ipv4Addr::new(encoded[0], encoded[1], encoded[2], encoded[3]),
        port,
    ))
}

pub fn encode_ipv4_list(contacts: &[SocketAddrV4]) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut encoded = Vec::with_capacity(contacts.len() * COMPACT_IPV4_LEN);
    for contact in contacts {
        encoded.extend_from_slice(&encode_ipv4(*contact)?);
    }
    Ok(encoded)
}

pub fn decode_ipv4_list(encoded: &[u8]) -> Result<Vec<SocketAddrV4>, Box<dyn Error>> {
    if encoded.len() % COMPACT_IPV4_LEN != 0 {
        return Err(
            invalid_data("compact IPv4 contact list length must be a multiple of 6").into(),
        );
    }
    encoded
        .chunks_exact(COMPACT_IPV4_LEN)
        .map(decode_ipv4)
        .collect()
}

fn invalid_data(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddrV4};

    use super::*;

    #[test]
    fn compact_ipv4_round_trips_network_byte_order() {
        let contact = SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 6881);
        assert_eq!(encode_ipv4(contact).unwrap(), [192, 0, 2, 1, 0x1a, 0xe1]);
        assert_eq!(decode_ipv4(&[192, 0, 2, 1, 0x1a, 0xe1]).unwrap(), contact);
    }

    #[test]
    fn compact_ipv4_list_rejects_truncated_or_zero_port_contacts() {
        assert!(decode_ipv4_list(&[127, 0, 0, 1, 1]).is_err());
        assert!(decode_ipv4(&[127, 0, 0, 1, 0, 0]).is_err());
    }
}
