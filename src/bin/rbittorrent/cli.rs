use std::net::IpAddr;
use std::path::PathBuf;

use rbittorrent::dht::bootstrap::DhtBootstrapHost;
use rbittorrent::dht::compact::CompactNode6;

pub(crate) const USAGE: &str = "usage: rbittorrent <torrent-file|magnet-uri> <download-directory> [--public-tracker-list <HTTPS-URL>] [--local-tracker-discovery] [--dht-bootstrap <host:port>]... [--no-dht-bootstrap] [--dht-seed6 <40-hex-node-id>@[IPv6]:port]... [--tracker-source <IP>]... [--mse] [--super-seed] [--upload-limit-kib <KiB/s>] [--download-limit-kib <KiB/s>] [--pcp] [--nat-pmp] [--upnp]\n       rbittorrent --version | -V | --version-json";

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct CliArguments {
    pub(crate) source: String,
    pub(crate) download_directory: PathBuf,
    pub(crate) dht_seeds6: Vec<CompactNode6>,
    pub(crate) dht_bootstrap_hosts: Vec<DhtBootstrapHost>,
    pub(crate) dht_bootstrap_enabled: bool,
    pub(crate) tracker_source_ips: Vec<IpAddr>,
    pub(crate) public_tracker_list: Option<String>,
    pub(crate) local_tracker_discovery: bool,
    pub(crate) upnp_enabled: bool,
    pub(crate) nat_pmp_enabled: bool,
    pub(crate) pcp_enabled: bool,
    pub(crate) mse_enabled: bool,
    pub(crate) super_seed_enabled: bool,
    pub(crate) upload_limit_bytes: u64,
    pub(crate) download_limit_bytes: u64,
}

pub(crate) fn parse_arguments(
    mut arguments: impl Iterator<Item = String>,
) -> Result<CliArguments, String> {
    let source = arguments.next().ok_or(USAGE)?;
    let download_directory = arguments.next().ok_or(USAGE)?;
    let mut dht_seeds6 = Vec::new();
    let mut dht_bootstrap_hosts = Vec::new();
    let mut dht_bootstrap_enabled = true;
    let mut tracker_source_ips = Vec::new();
    let mut public_tracker_list = None;
    let mut local_tracker_discovery = false;
    let mut upnp_enabled = false;
    let mut nat_pmp_enabled = false;
    let mut pcp_enabled = false;
    let mut mse_enabled = false;
    let mut super_seed_enabled = false;
    let mut upload_limit_bytes = None;
    let mut download_limit_bytes = None;
    while let Some(flag) = arguments.next() {
        match flag.as_str() {
            "--upload-limit-kib" | "--download-limit-kib" => {
                let encoded = arguments
                    .next()
                    .ok_or_else(|| format!("{flag} requires a KiB/s value (0 is unlimited)"))?;
                let limit = parse_transfer_limit_kib(&flag, &encoded)?;
                let target = if flag == "--upload-limit-kib" {
                    &mut upload_limit_bytes
                } else {
                    &mut download_limit_bytes
                };
                if target.replace(limit).is_some() {
                    return Err(format!("{flag} may only be specified once"));
                }
            }
            "--no-dht-bootstrap" => dht_bootstrap_enabled = false,
            "--upnp" => upnp_enabled = true,
            "--nat-pmp" => nat_pmp_enabled = true,
            "--pcp" => pcp_enabled = true,
            "--mse" => mse_enabled = true,
            "--super-seed" => super_seed_enabled = true,
            "--local-tracker-discovery" => local_tracker_discovery = true,
            "--dht-bootstrap" => {
                dht_bootstrap_hosts.push(parse_dht_bootstrap_host(&arguments.next().ok_or(USAGE)?)?)
            }
            "--dht-seed6" => dht_seeds6.push(parse_dht_seed6(&arguments.next().ok_or(USAGE)?)?),
            "--tracker-source" => {
                tracker_source_ips.push(parse_tracker_source(&arguments.next().ok_or(USAGE)?)?)
            }
            "--public-tracker-list" => {
                let source = arguments.next().ok_or(USAGE)?;
                rbittorrent::tracker::public_list::parse_public_tracker_list_source(&source)
                    .map_err(|error| error.to_string())?;
                if public_tracker_list.replace(source).is_some() {
                    return Err("--public-tracker-list may only be specified once".to_owned());
                }
            }
            _ => return Err(USAGE.to_owned()),
        }
    }
    if !dht_bootstrap_enabled && !dht_bootstrap_hosts.is_empty() {
        return Err("--no-dht-bootstrap cannot be combined with --dht-bootstrap".to_owned());
    }
    Ok(CliArguments {
        source,
        download_directory: download_directory.into(),
        dht_seeds6,
        dht_bootstrap_hosts,
        dht_bootstrap_enabled,
        tracker_source_ips,
        public_tracker_list,
        local_tracker_discovery,
        upnp_enabled,
        nat_pmp_enabled,
        pcp_enabled,
        mse_enabled,
        super_seed_enabled,
        upload_limit_bytes: upload_limit_bytes.unwrap_or(0),
        download_limit_bytes: download_limit_bytes.unwrap_or(0),
    })
}

fn parse_transfer_limit_kib(flag: &str, encoded: &str) -> Result<u64, String> {
    let maximum = rbittorrent::transfer_limits::MAX_RATE_BYTES_PER_SECOND;
    let invalid = || {
        format!(
            "{flag} must be an integer from 0 to {} KiB/s (0 is unlimited)",
            maximum / 1024
        )
    };
    if encoded.is_empty() || !encoded.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid());
    }
    encoded
        .parse::<u64>()
        .ok()
        .and_then(|value| value.checked_mul(1024))
        .filter(|value| *value <= maximum)
        .ok_or_else(invalid)
}

pub(crate) fn parse_dht_bootstrap_host(encoded: &str) -> Result<DhtBootstrapHost, String> {
    let (host, port) = encoded
        .rsplit_once(':')
        .ok_or_else(|| "DHT bootstrap endpoint must be host:port".to_owned())?;
    if host.contains(':') || host.starts_with('[') || host.ends_with(']') {
        return Err("DHT bootstrap endpoint currently supports only hostnames or IPv4".to_owned());
    }
    let port = port
        .parse::<u16>()
        .map_err(|_| "DHT bootstrap port must be a non-zero u16".to_owned())?;
    DhtBootstrapHost::new(host, port).map_err(str::to_owned)
}

pub(crate) fn parse_tracker_source(encoded: &str) -> Result<IpAddr, String> {
    let ip = encoded
        .parse::<IpAddr>()
        .map_err(|_| "tracker source must be an IPv4 or IPv6 address without a port".to_owned())?;
    let is_broadcast = matches!(ip, IpAddr::V4(ip) if ip.is_broadcast());
    if ip.is_unspecified() || ip.is_multicast() || is_broadcast {
        return Err("tracker source must be a specified unicast IP address".to_owned());
    }
    Ok(ip)
}

pub(crate) fn parse_dht_seed6(encoded: &str) -> Result<CompactNode6, String> {
    let (node_id, address) = encoded
        .split_once('@')
        .ok_or_else(|| "IPv6 DHT seed must be <40-hex-node-id>@[IPv6]:port".to_owned())?;
    let node_id = hex::decode(node_id)
        .map_err(|_| "IPv6 DHT seed node ID must be 40 hexadecimal digits".to_owned())?;
    let id: [u8; 20] = node_id
        .try_into()
        .map_err(|_| "IPv6 DHT seed node ID must be exactly 20 bytes".to_owned())?;
    let address = address
        .parse::<std::net::SocketAddrV6>()
        .map_err(|_| "IPv6 DHT seed address must be [IPv6]:port".to_owned())?;
    if address.port() == 0 {
        return Err("IPv6 DHT seed port must be non-zero".to_owned());
    }
    Ok(CompactNode6 { id, address })
}
#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use rbittorrent::dht::bootstrap::DhtBootstrapHost;

    #[test]
    fn command_requires_source_and_download_directory() {
        assert!(parse_arguments(["test.torrent".to_string()].into_iter()).is_err());
        assert!(
            parse_arguments(
                ["test.torrent", "downloads", "extra"]
                    .map(str::to_string)
                    .into_iter()
            )
            .is_err()
        );
        assert_eq!(
            parse_arguments(
                ["test.torrent", "downloads"]
                    .map(str::to_string)
                    .into_iter()
            )
            .unwrap(),
            CliArguments {
                source: "test.torrent".to_string(),
                download_directory: PathBuf::from("downloads"),
                dht_seeds6: Vec::new(),
                dht_bootstrap_hosts: Vec::new(),
                dht_bootstrap_enabled: true,
                tracker_source_ips: Vec::new(),
                public_tracker_list: None,
                local_tracker_discovery: false,
                upnp_enabled: false,
                nat_pmp_enabled: false,
                pcp_enabled: false,
                mse_enabled: false,
                super_seed_enabled: false,
                upload_limit_bytes: 0,
                download_limit_bytes: 0,
            }
        );
        assert_eq!(
            parse_arguments(
                ["magnet:?xt=urn:btih:hash", "downloads"]
                    .map(str::to_string)
                    .into_iter()
            )
            .unwrap(),
            CliArguments {
                source: "magnet:?xt=urn:btih:hash".to_string(),
                download_directory: PathBuf::from("downloads"),
                dht_seeds6: Vec::new(),
                dht_bootstrap_hosts: Vec::new(),
                dht_bootstrap_enabled: true,
                tracker_source_ips: Vec::new(),
                public_tracker_list: None,
                local_tracker_discovery: false,
                upnp_enabled: false,
                nat_pmp_enabled: false,
                pcp_enabled: false,
                mse_enabled: false,
                super_seed_enabled: false,
                upload_limit_bytes: 0,
                download_limit_bytes: 0,
            }
        );
    }

    #[test]
    fn command_enables_upnp_only_when_requested() {
        let parsed = parse_arguments(
            ["test.torrent", "downloads", "--upnp"]
                .map(str::to_string)
                .into_iter(),
        )
        .unwrap();
        assert!(parsed.upnp_enabled);
        assert!(!parsed.nat_pmp_enabled);
        assert!(!parsed.pcp_enabled);
        assert!(!parsed.mse_enabled);
    }

    #[test]
    fn command_enables_nat_pmp_and_upnp_fallback_together() {
        let parsed = parse_arguments(
            ["test.torrent", "downloads", "--nat-pmp", "--upnp"]
                .map(str::to_string)
                .into_iter(),
        )
        .unwrap();
        assert!(parsed.nat_pmp_enabled);
        assert!(parsed.upnp_enabled);
    }

    #[test]
    fn command_enables_pcp_nat_pmp_and_upnp_fallback_together() {
        let parsed = parse_arguments(
            ["test.torrent", "downloads", "--pcp", "--nat-pmp", "--upnp"]
                .map(str::to_string)
                .into_iter(),
        )
        .unwrap();
        assert!(parsed.pcp_enabled);
        assert!(parsed.nat_pmp_enabled);
        assert!(parsed.upnp_enabled);
    }

    #[test]
    fn command_enables_mse_only_when_requested() {
        let parsed = parse_arguments(
            ["test.torrent", "downloads", "--mse"]
                .map(str::to_string)
                .into_iter(),
        )
        .unwrap();
        assert!(parsed.mse_enabled);
        assert!(!parsed.pcp_enabled);
        assert!(!parsed.nat_pmp_enabled);
        assert!(!parsed.upnp_enabled);
    }

    #[test]
    fn command_enables_super_seed_only_when_requested() {
        let parsed = parse_arguments(
            ["test.torrent", "downloads", "--super-seed"]
                .map(str::to_string)
                .into_iter(),
        )
        .unwrap();

        assert!(parsed.super_seed_enabled);
        assert!(!parsed.mse_enabled);
    }

    #[test]
    fn command_parses_repeated_explicit_ipv6_dht_seeds() {
        let first = format!("{}@[::1]:6881", "01".repeat(20));
        let second = format!("{}@[2001:db8::2]:6882", "02".repeat(20));

        let parsed = parse_arguments(
            [
                "magnet:?xt=urn:btih:hash".to_owned(),
                "downloads".to_owned(),
                "--dht-seed6".to_owned(),
                first,
                "--dht-seed6".to_owned(),
                second,
            ]
            .into_iter(),
        )
        .unwrap();

        assert_eq!(parsed.dht_seeds6.len(), 2);
        assert_eq!(parsed.dht_seeds6[0].id, [1; 20]);
        assert_eq!(parsed.dht_seeds6[0].address.port(), 6881);
        assert_eq!(parsed.dht_seeds6[1].id, [2; 20]);
        assert_eq!(parsed.dht_seeds6[1].address.port(), 6882);
    }

    #[test]
    fn command_rejects_malformed_ipv6_dht_seeds() {
        for seed in [
            "missing-at-sign",
            "01@[::1]:6881",
            "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz@[::1]:6881",
            "0101010101010101010101010101010101010101@127.0.0.1:6881",
            "0101010101010101010101010101010101010101@[::1]:0",
        ] {
            assert!(parse_dht_seed6(seed).is_err(), "accepted {seed}");
        }
    }

    #[test]
    fn command_parses_bootstrap_overrides_and_explicit_disable() {
        let parsed = parse_arguments(
            [
                "magnet:?xt=urn:btih:hash",
                "downloads",
                "--dht-bootstrap",
                "router.example:6881",
                "--dht-bootstrap",
                "192.0.2.1:6882",
            ]
            .map(str::to_owned)
            .into_iter(),
        )
        .unwrap();
        assert!(parsed.dht_bootstrap_enabled);
        assert_eq!(
            parsed.dht_bootstrap_hosts,
            [
                DhtBootstrapHost::new("router.example", 6881).unwrap(),
                DhtBootstrapHost::new("192.0.2.1", 6882).unwrap(),
            ]
        );

        let disabled = parse_arguments(
            ["test.torrent", "downloads", "--no-dht-bootstrap"]
                .map(str::to_owned)
                .into_iter(),
        )
        .unwrap();
        assert!(!disabled.dht_bootstrap_enabled);
        assert!(disabled.dht_bootstrap_hosts.is_empty());
    }

    #[test]
    fn command_rejects_invalid_or_conflicting_bootstrap_options() {
        for endpoint in [
            "missing-port",
            ":6881",
            "router.example:0",
            "router.example:65536",
            "[2001:db8::1]:6881",
        ] {
            assert!(
                parse_dht_bootstrap_host(endpoint).is_err(),
                "accepted {endpoint}"
            );
        }
        assert!(
            parse_arguments(
                [
                    "test.torrent",
                    "downloads",
                    "--no-dht-bootstrap",
                    "--dht-bootstrap",
                    "router.example:6881",
                ]
                .map(str::to_owned)
                .into_iter(),
            )
            .is_err()
        );
    }

    #[test]
    fn command_parses_repeated_tracker_sources_alongside_dht_seed() {
        let seed = format!("{}@[::1]:6881", "01".repeat(20));
        let parsed = parse_arguments(
            [
                "magnet:?xt=urn:btih:hash".to_owned(),
                "downloads".to_owned(),
                "--tracker-source".to_owned(),
                "192.0.2.10".to_owned(),
                "--dht-seed6".to_owned(),
                seed,
                "--tracker-source".to_owned(),
                "2001:db8::10".to_owned(),
            ]
            .into_iter(),
        )
        .unwrap();

        assert_eq!(parsed.dht_seeds6.len(), 1);
        assert_eq!(
            parsed.tracker_source_ips,
            vec![
                "192.0.2.10".parse::<std::net::IpAddr>().unwrap(),
                "2001:db8::10".parse::<std::net::IpAddr>().unwrap(),
            ]
        );
    }

    #[test]
    fn command_rejects_invalid_tracker_sources() {
        for source in [
            "tracker.example",
            "127.0.0.1:6881",
            "0.0.0.0",
            "::",
            "224.0.0.1",
            "ff02::1",
            "255.255.255.255",
        ] {
            assert!(parse_tracker_source(source).is_err(), "accepted {source}");
        }
    }

    #[test]
    fn command_parses_one_https_public_tracker_list() {
        let parsed = parse_arguments(
            [
                "test.torrent",
                "downloads",
                "--public-tracker-list",
                "https://lists.example/best.txt",
            ]
            .map(str::to_owned)
            .into_iter(),
        )
        .unwrap();
        assert_eq!(
            parsed.public_tracker_list.as_deref(),
            Some("https://lists.example/best.txt")
        );

        for arguments in [
            vec![
                "test.torrent",
                "downloads",
                "--public-tracker-list",
                "http://lists.example/list",
            ],
            vec![
                "test.torrent",
                "downloads",
                "--public-tracker-list",
                "not-a-url",
            ],
            vec![
                "test.torrent",
                "downloads",
                "--public-tracker-list",
                "https://one.example/list",
                "--public-tracker-list",
                "https://two.example/list",
            ],
        ] {
            assert!(parse_arguments(arguments.into_iter().map(str::to_owned)).is_err());
        }
    }

    #[test]
    fn bep22_local_tracker_discovery_is_explicitly_opt_in() {
        let default =
            parse_arguments(["test.torrent", "downloads"].map(str::to_owned).into_iter()).unwrap();
        assert!(!default.local_tracker_discovery);

        let enabled = parse_arguments(
            ["test.torrent", "downloads", "--local-tracker-discovery"]
                .map(str::to_owned)
                .into_iter(),
        )
        .unwrap();
        assert!(enabled.local_tracker_discovery);
    }

    #[test]
    fn transfer_limit_flags_convert_kib_and_accept_zero_and_maximum() {
        let maximum = rbittorrent::transfer_limits::MAX_RATE_BYTES_PER_SECOND;
        for (upload, download, expected) in [
            ("0".to_owned(), "0".to_owned(), (0, 0)),
            ("64".to_owned(), "256".to_owned(), (65_536, 262_144)),
            (
                (maximum / 1024).to_string(),
                "1".to_owned(),
                (maximum, 1024),
            ),
        ] {
            let parsed = parse_arguments(
                [
                    "test.torrent".to_owned(),
                    "downloads".to_owned(),
                    "--upload-limit-kib".to_owned(),
                    upload,
                    "--download-limit-kib".to_owned(),
                    download,
                ]
                .into_iter(),
            )
            .unwrap();
            assert_eq!(
                (parsed.upload_limit_bytes, parsed.download_limit_bytes),
                expected
            );
        }
    }

    #[test]
    fn transfer_limit_flags_reject_invalid_overflow_missing_and_duplicate_values() {
        for flag in ["--upload-limit-kib", "--download-limit-kib"] {
            for value in [
                "-1",
                "1.5",
                "+1",
                "",
                "NaN",
                "1048577",
                "18446744073709551615",
                "18446744073709551616",
            ] {
                assert!(
                    parse_arguments(
                        ["test.torrent", "downloads", flag, value]
                            .map(str::to_owned)
                            .into_iter()
                    )
                    .is_err(),
                    "{flag}={value}"
                );
            }
            assert!(
                parse_arguments(
                    ["test.torrent", "downloads", flag]
                        .map(str::to_owned)
                        .into_iter()
                )
                .is_err()
            );
            assert!(
                parse_arguments(
                    ["test.torrent", "downloads", flag, "1", flag, "2"]
                        .map(str::to_owned)
                        .into_iter()
                )
                .is_err()
            );
        }
    }
}
