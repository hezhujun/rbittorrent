#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AzureusStylePeerId {
    pub client_code: [u8; 2],
    pub version: [u8; 4],
}

pub fn parse_azureus_style(peer_id: &[u8; 20]) -> Option<AzureusStylePeerId> {
    if peer_id[0] != b'-'
        || peer_id[7] != b'-'
        || !peer_id[1..3].iter().all(u8::is_ascii_graphic)
        || !peer_id[3..7].iter().all(u8::is_ascii_digit)
    {
        return None;
    }

    Some(AzureusStylePeerId {
        client_code: peer_id[1..3].try_into().ok()?,
        version: peer_id[3..7].try_into().ok()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_azureus_style_client_code_and_version() {
        let peer_id = *b"-AZ2060-abcdefghijkl";

        let parsed = parse_azureus_style(&peer_id).unwrap();

        assert_eq!(parsed.client_code, *b"AZ");
        assert_eq!(parsed.version, *b"2060");
    }

    #[test]
    fn accepts_lowercase_and_tilde_client_codes_from_bep20() {
        let lowercase = *b"-qB4510-abcdefghijkl";
        let tilde = *b"-A~1234-abcdefghijkl";

        assert_eq!(parse_azureus_style(&lowercase).unwrap().client_code, *b"qB");
        assert_eq!(parse_azureus_style(&tilde).unwrap().client_code, *b"A~");
    }

    #[test]
    fn rejects_invalid_delimiters_or_non_digit_version() {
        let wrong_prefix = *b"_AZ2060-abcdefghijkl";
        let wrong_suffix = *b"-AZ2060_abcdefghijkl";
        let non_digit_version = *b"-AZ2x60-abcdefghijkl";

        assert_eq!(parse_azureus_style(&wrong_prefix), None);
        assert_eq!(parse_azureus_style(&wrong_suffix), None);
        assert_eq!(parse_azureus_style(&non_digit_version), None);
    }
}
