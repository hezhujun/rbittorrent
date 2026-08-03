use std::error::Error;
use std::io;

pub const LSD_MAX_PACKET_LENGTH: usize = 1400;
pub const LSD_IPV4_HOST: &[u8] = b"239.192.152.143:6771";
pub const LSD_IPV6_HOST: &[u8] = b"[ff15::efc0:988f]:6771";

const REQUEST_LINE: &[u8] = b"BT-SEARCH * HTTP/1.1";

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum LsdMulticastGroup {
    Ipv4,
    Ipv6,
}

impl LsdMulticastGroup {
    fn host(self) -> &'static [u8] {
        match self {
            Self::Ipv4 => LSD_IPV4_HOST,
            Self::Ipv6 => LSD_IPV6_HOST,
        }
    }

    fn from_host(host: &[u8]) -> Result<Self, Box<dyn Error>> {
        match host {
            LSD_IPV4_HOST => Ok(Self::Ipv4),
            LSD_IPV6_HOST => Ok(Self::Ipv6),
            _ => Err(invalid_data("LSD Host must name a BEP 14 multicast group").into()),
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct LsdAnnounce {
    pub group: LsdMulticastGroup,
    pub port: u16,
    pub info_hashes: Vec<[u8; 20]>,
    pub cookie: Option<Vec<u8>>,
}

impl LsdAnnounce {
    pub fn encode(&self) -> Result<Vec<u8>, Box<dyn Error>> {
        if self.port == 0 {
            return Err(invalid_data("LSD Port must be positive").into());
        }
        if self.info_hashes.is_empty() {
            return Err(invalid_data("LSD announce must contain an Infohash").into());
        }
        if self
            .cookie
            .as_deref()
            .is_some_and(|cookie| cookie.contains(&b'\r') || cookie.contains(&b'\n'))
        {
            return Err(invalid_data("LSD cookie must not contain CR or LF").into());
        }

        let mut encoded = Vec::new();
        encoded.extend_from_slice(REQUEST_LINE);
        encoded.extend_from_slice(b"\r\nHost: ");
        encoded.extend_from_slice(self.group.host());
        encoded.extend_from_slice(b"\r\nPort: ");
        encoded.extend_from_slice(self.port.to_string().as_bytes());
        encoded.extend_from_slice(b"\r\n");
        for info_hash in &self.info_hashes {
            encoded.extend_from_slice(b"Infohash: ");
            encoded.extend_from_slice(hex::encode(info_hash).as_bytes());
            encoded.extend_from_slice(b"\r\n");
        }
        if let Some(cookie) = &self.cookie {
            encoded.extend_from_slice(b"cookie: ");
            encoded.extend_from_slice(cookie);
            encoded.extend_from_slice(b"\r\n");
        }
        encoded.extend_from_slice(b"\r\n");

        if encoded.len() > LSD_MAX_PACKET_LENGTH {
            return Err(invalid_data("LSD announce exceeds 1400-byte packet budget").into());
        }
        Ok(encoded)
    }

    pub fn decode(encoded: &[u8]) -> Result<Self, Box<dyn Error>> {
        if encoded.len() > LSD_MAX_PACKET_LENGTH {
            return Err(invalid_data("LSD announce exceeds 1400-byte packet budget").into());
        }
        let lines = crlf_lines(encoded)?;
        if lines.first().copied() != Some(REQUEST_LINE) {
            return Err(invalid_data("LSD request line must be BT-SEARCH * HTTP/1.1").into());
        }

        let mut group = None;
        let mut port = None;
        let mut info_hashes = Vec::new();
        let mut cookie = None;
        for line in &lines[1..] {
            if line.is_empty() {
                continue;
            }
            let Some(colon) = line.iter().position(|byte| *byte == b':') else {
                return Err(invalid_data("LSD header must contain a colon").into());
            };
            let name = &line[..colon];
            let value = trim_ascii_whitespace(&line[colon + 1..]);
            if name.eq_ignore_ascii_case(b"host") {
                set_once(&mut group, LsdMulticastGroup::from_host(value)?, "Host")?;
            } else if name.eq_ignore_ascii_case(b"port") {
                let text = std::str::from_utf8(value)?;
                let parsed = text.parse::<u16>()?;
                if parsed == 0 {
                    return Err(invalid_data("LSD Port must be positive").into());
                }
                set_once(&mut port, parsed, "Port")?;
            } else if name.eq_ignore_ascii_case(b"infohash") {
                let decoded = hex::decode(value)?;
                let info_hash = <[u8; 20]>::try_from(decoded)
                    .map_err(|_| invalid_data("LSD Infohash must contain 40 hex characters"))?;
                info_hashes.push(info_hash);
            } else if name.eq_ignore_ascii_case(b"cookie") {
                set_once(&mut cookie, value.to_vec(), "cookie")?;
            }
        }

        if info_hashes.is_empty() {
            return Err(invalid_data("LSD announce must contain an Infohash").into());
        }
        Ok(Self {
            group: group.ok_or_else(|| invalid_data("LSD Host header is missing"))?,
            port: port.ok_or_else(|| invalid_data("LSD Port header is missing"))?,
            info_hashes,
            cookie,
        })
    }
}

fn crlf_lines(encoded: &[u8]) -> Result<Vec<&[u8]>, Box<dyn Error>> {
    if !encoded.ends_with(b"\r\n\r\n") {
        return Err(invalid_data("LSD announce must end with an empty CRLF line").into());
    }
    let mut lines = Vec::new();
    let mut start = 0;
    while let Some(offset) = encoded[start..]
        .windows(2)
        .position(|window| window == b"\r\n")
    {
        let end = start + offset;
        lines.push(&encoded[start..end]);
        start = end + 2;
        if start == encoded.len() {
            break;
        }
    }
    Ok(lines)
}

fn trim_ascii_whitespace(mut value: &[u8]) -> &[u8] {
    while value.first().is_some_and(u8::is_ascii_whitespace) {
        value = &value[1..];
    }
    while value.last().is_some_and(u8::is_ascii_whitespace) {
        value = &value[..value.len() - 1];
    }
    value
}

fn set_once<T>(slot: &mut Option<T>, value: T, name: &str) -> Result<(), Box<dyn Error>> {
    if slot.replace(value).is_some() {
        return Err(invalid_data(format!("LSD {name} header must not be repeated")).into());
    }
    Ok(())
}

fn invalid_data(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn announce_round_trips_multiple_raw_info_hashes() {
        let announce = LsdAnnounce {
            group: LsdMulticastGroup::Ipv4,
            port: 6881,
            info_hashes: vec![[0x01; 20], [0xab; 20]],
            cookie: Some(b"local-client-1".to_vec()),
        };

        let encoded = announce.encode().unwrap();

        assert!(encoded.starts_with(b"BT-SEARCH * HTTP/1.1\r\n"));
        assert!(
            encoded
                .windows(b"Host: 239.192.152.143:6771".len())
                .any(|window| window == b"Host: 239.192.152.143:6771")
        );
        assert_eq!(LsdAnnounce::decode(&encoded).unwrap(), announce);
    }

    #[test]
    fn announce_parser_ignores_unknown_headers_and_header_name_case() {
        let packet = concat!(
            "BT-SEARCH * HTTP/1.1\r\n",
            "hOsT: [ff15::efc0:988f]:6771\r\n",
            "PORT: 51413\r\n",
            "X-Future: ignored\r\n",
            "INFOHASH: 000102030405060708090a0b0c0d0e0f10111213\r\n",
            "\r\n"
        );

        assert_eq!(
            LsdAnnounce::decode(packet.as_bytes()).unwrap(),
            LsdAnnounce {
                group: LsdMulticastGroup::Ipv6,
                port: 51413,
                info_hashes: vec![[
                    0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c,
                    0x0d, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13,
                ]],
                cookie: None,
            }
        );
    }

    #[test]
    fn announce_rejects_invalid_required_headers() {
        let valid = concat!(
            "BT-SEARCH * HTTP/1.1\r\n",
            "Host: 239.192.152.143:6771\r\n",
            "Port: 6881\r\n",
            "Infohash: 000102030405060708090a0b0c0d0e0f10111213\r\n",
            "\r\n"
        );

        assert!(LsdAnnounce::decode(valid.replace("Port: 6881", "Port: 0").as_bytes()).is_err());
        assert!(
            LsdAnnounce::decode(valid.replace("Infohash: 0001", "Infohash: zz01").as_bytes())
                .is_err()
        );
        assert!(
            LsdAnnounce::decode(valid.replace("239.192.152.143", "239.1.1.1").as_bytes()).is_err()
        );
        assert!(LsdAnnounce::decode(valid.replace("BT-SEARCH", "GET").as_bytes()).is_err());
    }

    #[test]
    fn announce_rejects_header_injection_and_packets_above_mtu_budget() {
        let injected = LsdAnnounce {
            group: LsdMulticastGroup::Ipv4,
            port: 6881,
            info_hashes: vec![[0; 20]],
            cookie: Some(b"self\r\nPort: 1".to_vec()),
        };
        assert!(injected.encode().is_err());

        let oversized = LsdAnnounce {
            group: LsdMulticastGroup::Ipv4,
            port: 6881,
            info_hashes: vec![[0; 20]; 30],
            cookie: None,
        };
        assert!(oversized.encode().is_err());
    }
}
