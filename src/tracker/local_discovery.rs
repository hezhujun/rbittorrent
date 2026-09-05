use std::net::IpAddr;

const SERVICE_PREFIX: &str = "_bittorrent-tracker._tcp.";

/// Builds the BEP 22 SRV lookup sequence from a reverse-DNS hostname.
///
/// The most specific name is tried first. Each miss removes one label, while
/// ordinary top-level domains are never queried. Two-letter country-code
/// domains remain eligible, as explicitly allowed by BEP 22.
pub fn srv_query_names(reverse_name: &str) -> Result<Vec<String>, &'static str> {
    let normalized = reverse_name
        .trim()
        .trim_end_matches('.')
        .to_ascii_lowercase();
    validate_reverse_name(&normalized)?;

    let labels = normalized.split('.').collect::<Vec<_>>();
    let mut queries = Vec::new();
    for start in 0..labels.len() {
        let remaining = &labels[start..];
        if remaining.len() == 1 && remaining[0].len() != 2 {
            break;
        }
        queries.push(format!("{SERVICE_PREFIX}{}.", remaining.join(".")));
    }
    Ok(queries)
}

fn validate_reverse_name(name: &str) -> Result<(), &'static str> {
    if name.is_empty() || name.len() > 253 || name.parse::<IpAddr>().is_ok() {
        return Err("reverse DNS result must be a hostname");
    }
    if name.split('.').count() < 2 {
        return Err("reverse DNS result must contain at least two labels");
    }
    for label in name.split('.') {
        if label.is_empty()
            || label.len() > 63
            || label.starts_with('-')
            || label.ends_with('-')
            || !label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        {
            return Err("reverse DNS result contains an invalid label");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bep22_queries_each_parent_until_a_generic_top_level_domain() {
        assert_eq!(
            srv_query_names("adsl-69-107-0-14.dsl.pltn13.PACBELL.net.").unwrap(),
            vec![
                "_bittorrent-tracker._tcp.adsl-69-107-0-14.dsl.pltn13.pacbell.net.",
                "_bittorrent-tracker._tcp.dsl.pltn13.pacbell.net.",
                "_bittorrent-tracker._tcp.pltn13.pacbell.net.",
                "_bittorrent-tracker._tcp.pacbell.net.",
            ]
        );
    }

    #[test]
    fn bep22_allows_a_country_code_domain_but_rejects_untrusted_ptr_shapes() {
        assert_eq!(
            srv_query_names("host.access.example.co.uk").unwrap(),
            vec![
                "_bittorrent-tracker._tcp.host.access.example.co.uk.",
                "_bittorrent-tracker._tcp.access.example.co.uk.",
                "_bittorrent-tracker._tcp.example.co.uk.",
                "_bittorrent-tracker._tcp.co.uk.",
                "_bittorrent-tracker._tcp.uk.",
            ]
        );
        for invalid in ["", "localhost", "192.0.2.1", "bad..example", "-bad.example"] {
            assert!(srv_query_names(invalid).is_err(), "accepted {invalid:?}");
        }
    }
}
