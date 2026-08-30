mod app;
mod cli;
mod dht_options;
mod peer_network;
mod port_mapping;
mod source;
mod v1_cli;
mod v2_cli;

use cli::parse_arguments;
#[cfg(test)]
use cli::{CliArguments, parse_dht_bootstrap_host, parse_dht_seed6, parse_tracker_source};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = parse_arguments(std::env::args().skip(1))?;
    app::run(arguments).await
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
                upnp_enabled: false,
                nat_pmp_enabled: false,
                pcp_enabled: false,
                mse_enabled: false,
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
                upnp_enabled: false,
                nat_pmp_enabled: false,
                pcp_enabled: false,
                mse_enabled: false,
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
}
