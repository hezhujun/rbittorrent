use std::error::Error;
use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};

pub const COMPACT_IPV4_LEN: usize = 6;
pub const COMPACT_IPV6_LEN: usize = 18;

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

pub fn encode_ipv6(address: SocketAddrV6) -> Result<[u8; COMPACT_IPV6_LEN], Box<dyn Error>> {
    if address.port() == 0 {
        return Err(invalid_data("compact IPv6 contact port must be positive").into());
    }
    let mut encoded = [0; COMPACT_IPV6_LEN];
    encoded[..16].copy_from_slice(&address.ip().octets());
    encoded[16..].copy_from_slice(&address.port().to_be_bytes());
    Ok(encoded)
}

pub fn decode_ipv6(encoded: &[u8]) -> Result<SocketAddrV6, Box<dyn Error>> {
    if encoded.len() != COMPACT_IPV6_LEN {
        return Err(invalid_data("compact IPv6 contact must contain exactly 18 bytes").into());
    }
    let ip = Ipv6Addr::from(
        <[u8; 16]>::try_from(&encoded[..16])
            .map_err(|_| invalid_data("compact IPv6 contact address must contain 16 bytes"))?,
    );
    let port = u16::from_be_bytes([encoded[16], encoded[17]]);
    if port == 0 {
        return Err(invalid_data("compact IPv6 contact port must be positive").into());
    }
    Ok(SocketAddrV6::new(ip, port, 0, 0))
}

pub fn encode_ipv4_list(contacts: &[SocketAddrV4]) -> Result<Vec<u8>, Box<dyn Error>> {
    let mut encoded = Vec::with_capacity(contacts.len() * COMPACT_IPV4_LEN);
    for contact in contacts {
        encoded.extend_from_slice(&encode_ipv4(*contact)?);
    }
    Ok(encoded)
}

pub fn decode_ipv4_list(encoded: &[u8]) -> Result<Vec<SocketAddrV4>, Box<dyn Error>> {
    if !encoded.len().is_multiple_of(COMPACT_IPV4_LEN) {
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
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6};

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

    #[test]
    fn compact_ipv6_round_trips_octets_and_network_byte_order_port() {
        let contact = SocketAddrV6::new(
            "2001:db8:1:2:3:4:5:6".parse::<Ipv6Addr>().unwrap(),
            0x1234,
            0,
            0,
        );
        let encoded = encode_ipv6(contact).unwrap();

        assert_eq!(encoded.len(), 18);
        assert_eq!(&encoded[..16], &contact.ip().octets());
        assert_eq!(&encoded[16..], &[0x12, 0x34]);
        assert_eq!(decode_ipv6(&encoded).unwrap(), contact);
    }

    #[test]
    fn compact_ipv6_rejects_wrong_length_and_zero_port() {
        assert_eq!(
            decode_ipv6(&[0; 17]).unwrap_err().to_string(),
            "compact IPv6 contact must contain exactly 18 bytes"
        );
        assert_eq!(
            decode_ipv6(&[0; 18]).unwrap_err().to_string(),
            "compact IPv6 contact port must be positive"
        );
        assert_eq!(
            encode_ipv6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 0, 0, 0))
                .unwrap_err()
                .to_string(),
            "compact IPv6 contact port must be positive"
        );
    }
}
