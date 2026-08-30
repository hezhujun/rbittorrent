use std::future::Future;
use std::path::PathBuf;
use std::time::Duration;

use rbittorrent::dht::bootstrap::{DhtBootstrapHost, default_dht_bootstrap_hosts};
use rbittorrent::dht::compact::CompactNode6;
use rbittorrent::logging;
use rbittorrent::magnet::MagnetDocument;
use rbittorrent::metainfo::{MetainfoDocument, MetainfoVersion};
use rbittorrent::nat::{
    NatPmpMappingLease, PcpMappingLease, UpnpMappingLease, open_bittorrent_nat_pmp_mapping,
    open_bittorrent_pcp_mapping, open_bittorrent_upnp_mapping,
};
use rbittorrent::peer::session::SharedPeerListener;
use rbittorrent::peer::transport::{OutboundPeerConnector, SharedUtpService};
use rbittorrent::torrent_runner::{
    DhtRuntimeConfig, create_peer_id, prepare_torrent_with_dht_and_tracker_sources,
    prepare_v2_magnet, prepare_v2_torrent_file, run_prepared_torrent, run_prepared_v2_torrent,
    spawn_v2_dht_runtime,
};
use rbittorrent::tracker::tracker_manager::TrackerManager;
use tokio::net::UdpSocket;

#[derive(Debug, Eq, PartialEq)]
struct CliArguments {
    source: String,
    download_directory: PathBuf,
    dht_seeds6: Vec<CompactNode6>,
    dht_bootstrap_hosts: Vec<DhtBootstrapHost>,
    dht_bootstrap_enabled: bool,
    tracker_source_ips: Vec<std::net::IpAddr>,
    upnp_enabled: bool,
    nat_pmp_enabled: bool,
    pcp_enabled: bool,
    mse_enabled: bool,
}

struct CliPeerNetworkOptions<'a> {
    tracker_source_ips: &'a [std::net::IpAddr],
    port_mapping: CliPortMappingOptions,
    mse_enabled: bool,
}

#[derive(Clone, Copy)]
struct CliPortMappingOptions {
    upnp_enabled: bool,
    nat_pmp_enabled: bool,
    pcp_enabled: bool,
}

const USAGE: &str = "usage: rbittorrent <torrent-file|magnet-uri> <download-directory> [--dht-bootstrap <host:port>]... [--no-dht-bootstrap] [--dht-seed6 <40-hex-node-id>@[IPv6]:port]... [--tracker-source <IP>]... [--mse] [--pcp] [--nat-pmp] [--upnp]";

fn parse_arguments(mut arguments: impl Iterator<Item = String>) -> Result<CliArguments, String> {
    let source = arguments.next().ok_or(USAGE)?;
    let download_directory = arguments.next().ok_or(USAGE)?;
    let mut dht_seeds6 = Vec::new();
    let mut dht_bootstrap_hosts = Vec::new();
    let mut dht_bootstrap_enabled = true;
    let mut tracker_source_ips = Vec::new();
    let mut upnp_enabled = false;
    let mut nat_pmp_enabled = false;
    let mut pcp_enabled = false;
    let mut mse_enabled = false;
    while let Some(flag) = arguments.next() {
        match flag.as_str() {
            "--no-dht-bootstrap" => dht_bootstrap_enabled = false,
            "--upnp" => upnp_enabled = true,
            "--nat-pmp" => nat_pmp_enabled = true,
            "--pcp" => pcp_enabled = true,
            "--mse" => mse_enabled = true,
            "--dht-bootstrap" => {
                dht_bootstrap_hosts.push(parse_dht_bootstrap_host(&arguments.next().ok_or(USAGE)?)?)
            }
            "--dht-seed6" => dht_seeds6.push(parse_dht_seed6(&arguments.next().ok_or(USAGE)?)?),
            "--tracker-source" => {
                tracker_source_ips.push(parse_tracker_source(&arguments.next().ok_or(USAGE)?)?)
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
        upnp_enabled,
        nat_pmp_enabled,
        pcp_enabled,
        mse_enabled,
    })
}

fn parse_dht_bootstrap_host(encoded: &str) -> Result<DhtBootstrapHost, String> {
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

fn parse_tracker_source(encoded: &str) -> Result<std::net::IpAddr, String> {
    let ip = encoded
        .parse::<std::net::IpAddr>()
        .map_err(|_| "tracker source must be an IPv4 or IPv6 address without a port".to_owned())?;
    let is_broadcast = matches!(ip, std::net::IpAddr::V4(ip) if ip.is_broadcast());
    if ip.is_unspecified() || ip.is_multicast() || is_broadcast {
        return Err("tracker source must be a specified unicast IP address".to_owned());
    }
    Ok(ip)
}

fn parse_dht_seed6(encoded: &str) -> Result<CompactNode6, String> {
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = parse_arguments(std::env::args().skip(1))?;
    let source = arguments.source;
    let download_directory = arguments.download_directory;
    let tracker_source_ips = arguments.tracker_source_ips;
    let dht_bootstrap_hosts = if !arguments.dht_bootstrap_enabled {
        Vec::new()
    } else if arguments.dht_bootstrap_hosts.is_empty() {
        default_dht_bootstrap_hosts()
    } else {
        arguments.dht_bootstrap_hosts
    };
    tokio::fs::create_dir_all(&download_directory).await?;
    let _log_guard = logging::init(&download_directory)?;
    if let Err(error) = run(
        source,
        download_directory,
        arguments.dht_seeds6,
        dht_bootstrap_hosts,
        tracker_source_ips,
        CliPortMappingOptions {
            upnp_enabled: arguments.upnp_enabled,
            nat_pmp_enabled: arguments.nat_pmp_enabled,
            pcp_enabled: arguments.pcp_enabled,
        },
        arguments.mse_enabled,
    )
    .await
    {
        tracing::error!(%error, "download stopped with fatal error");
        return Err(error);
    }
    Ok(())
}

async fn run(
    source: String,
    download_directory: PathBuf,
    dht_seeds6: Vec<CompactNode6>,
    dht_bootstrap_hosts: Vec<DhtBootstrapHost>,
    tracker_source_ips: Vec<std::net::IpAddr>,
    port_mapping: CliPortMappingOptions,
    mse_enabled: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    println!("source: {source}");
    println!("download directory: {}", download_directory.display());

    let (shutdown, _) = tokio::sync::watch::channel(false);
    let ctrl_c_shutdown = shutdown.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            let _ = ctrl_c_shutdown.send(true);
        }
    });

    println!("download started; press Ctrl-C to stop");
    let v2_magnet = if source.starts_with("magnet:") {
        match MagnetDocument::parse(&source)? {
            MagnetDocument::V2(magnet) => Some(magnet),
            MagnetDocument::V1(_) | MagnetDocument::Hybrid { .. } => None,
        }
    } else {
        None
    };
    if v2_magnet.is_some() || local_torrent_version(&source).await? == Some(MetainfoVersion::V2) {
        return run_v2_cli(
            &source,
            v2_magnet.as_ref(),
            &download_directory,
            dht_seeds6,
            dht_bootstrap_hosts,
            CliPeerNetworkOptions {
                tracker_source_ips: &tracker_source_ips,
                port_mapping,
                mse_enabled,
            },
            shutdown,
        )
        .await;
    }
    let mut prepared = if dht_seeds6.is_empty() && dht_bootstrap_hosts.is_empty() {
        rbittorrent::torrent_runner::prepare_torrent_with_tracker_sources(
            source,
            download_directory,
            tracker_source_ips,
        )
        .await?
    } else {
        let socket = UdpSocket::bind("0.0.0.0:0").await?;
        prepare_torrent_with_dht_and_tracker_sources(
            source,
            download_directory,
            Some(DhtRuntimeConfig {
                socket,
                seeds: Vec::new(),
                seeds6: dht_seeds6,
                bootstrap_hosts: dht_bootstrap_hosts,
                query_timeout: Duration::from_secs(5),
            }),
            tracker_source_ips,
        )
        .await?
    };
    prepared.input.outbound_connector = prepared.input.outbound_connector.with_mse(mse_enabled);
    let mapping =
        open_port_mapping_if_enabled(port_mapping, prepared.listener_address.port()).await;
    let result = run_with_port_mapping(mapping, run_prepared_torrent(prepared, shutdown)).await;
    let result = result?;
    println!("info hash: {}", hex::encode(result.info_hash));
    println!("peer listener: {}", result.listener_address);
    let peer_service = result.peer_service;
    let outbound_failures = result.outbound_failures;

    let file = &peer_service.shared.lock().await.file_manager;
    println!(
        "stopped: downloaded {}/{} bytes, verified {}/{} pieces",
        file.downloaded,
        file.total_size,
        file.verified_pieces
            .iter()
            .filter(|verified| **verified)
            .count(),
        file.verified_pieces.len()
    );
    tracing::info!(
        downloaded = file.downloaded,
        total_size = file.total_size,
        verified_pieces = file
            .verified_pieces
            .iter()
            .filter(|verified| **verified)
            .count(),
        total_pieces = file.verified_pieces.len(),
        "download stopped"
    );
    for failure in outbound_failures {
        eprintln!(
            "peer {}:{} failed: {}",
            failure.peer.ip, failure.peer.port, failure.error
        );
    }
    Ok(())
}

async fn local_torrent_version(
    source: &str,
) -> Result<Option<MetainfoVersion>, Box<dyn std::error::Error>> {
    if source.starts_with("magnet:") {
        return Ok(None);
    }
    let encoded = tokio::fs::read(source).await?;
    Ok(Some(match MetainfoDocument::parse(&encoded)? {
        MetainfoDocument::V1 { .. } => MetainfoVersion::V1,
        MetainfoDocument::V2 { .. } => MetainfoVersion::V2,
        MetainfoDocument::Hybrid { .. } => MetainfoVersion::V1,
    }))
}

async fn run_v2_cli(
    source: &str,
    magnet: Option<&rbittorrent::magnet::V2MagnetLink>,
    download_directory: &std::path::Path,
    dht_seeds6: Vec<CompactNode6>,
    dht_bootstrap_hosts: Vec<DhtBootstrapHost>,
    network: CliPeerNetworkOptions<'_>,
    shutdown: tokio::sync::watch::Sender<bool>,
) -> Result<(), Box<dyn std::error::Error>> {
    let listener = SharedPeerListener::bind(
        "0.0.0.0".parse()?,
        &[6881, 6882, 6883, 0],
        Duration::from_secs(15),
    )
    .await?;
    let listener_address = listener.local_addr()?;
    let mapping = open_port_mapping_if_enabled(network.port_mapping, listener_address.port()).await;
    let utp = SharedUtpService::bind_with_inbound_router(
        listener_address,
        listener.router(),
        listener.handshake_timeout(),
        1024 * 1024,
    )
    .await?;
    let connector =
        OutboundPeerConnector::utp_then_tcp(utp, 1024 * 1024).with_mse(network.mse_enabled);
    let tracker = TrackerManager::new();
    let local_peer_id = create_peer_id();
    let (dht_handle, dht_task) = if dht_seeds6.is_empty() && dht_bootstrap_hosts.is_empty() {
        (None, None)
    } else {
        let socket = UdpSocket::bind("0.0.0.0:0").await?;
        let (handle, task) = spawn_v2_dht_runtime(
            DhtRuntimeConfig {
                socket,
                seeds: Vec::new(),
                seeds6: dht_seeds6,
                bootstrap_hosts: dht_bootstrap_hosts,
                query_timeout: Duration::from_secs(5),
            },
            local_peer_id,
        )
        .await?;
        (Some(handle), Some(task))
    };
    let prepared = match magnet {
        Some(magnet) => {
            prepare_v2_magnet(
                magnet,
                download_directory,
                &tracker,
                dht_handle.as_ref(),
                local_peer_id,
                listener_address.port(),
                network.tracker_source_ips,
                Duration::from_secs(15),
                Duration::from_secs(10),
                Duration::from_secs(60),
                1024 * 1024,
            )
            .await?
        }
        None => prepare_v2_torrent_file(source, download_directory).await?,
    };
    let wire_info_hash = prepared.identity.wire_info_hash();
    let mut routed_inbound = listener.register(wire_info_hash, 20).await?;
    let mut shutdown_receiver = shutdown.subscribe();
    let download = async {
        let download = run_prepared_v2_torrent(
            prepared,
            &tracker,
            dht_handle.as_ref(),
            Some(&mut routed_inbound),
            &connector,
            local_peer_id,
            listener_address.port(),
            network.tracker_source_ips,
            Duration::from_secs(15),
            Duration::from_secs(10),
            Duration::from_secs(60),
            1024 * 1024,
        );
        tokio::pin!(download);
        tokio::select! {
            result = &mut download => result,
            changed = shutdown_receiver.changed() => {
                let _ = changed;
                Err("v2 download interrupted".into())
            }
        }
    };
    let result = run_with_port_mapping(mapping, download).await;
    listener.unregister(&wire_info_hash).await;
    drop(dht_handle);
    if let Some(task) = dht_task {
        task.await?;
    }
    let result = result?;
    println!("info hash: {}", result.identity.persistent_id());
    println!("peer listener: {listener_address}");
    println!("selected tracker: {}", result.selected_tracker);
    println!(
        "completed: downloaded {}/{} bytes, verified {}/{} pieces",
        result.file_manager.downloaded,
        result.file_manager.total_size,
        result
            .file_manager
            .verified_pieces
            .iter()
            .filter(|verified| **verified)
            .count(),
        result.file_manager.verified_pieces.len()
    );
    for failure in result.outbound_failures {
        eprintln!(
            "peer {}:{} failed: {}",
            failure.peer.ip, failure.peer.port, failure.error
        );
    }
    Ok(())
}

enum CliPortMapping {
    Pcp(PcpMappingLease),
    NatPmp(NatPmpMappingLease),
    Upnp(UpnpMappingLease),
}

async fn open_port_mapping_if_enabled(
    options: CliPortMappingOptions,
    port: u16,
) -> Option<CliPortMapping> {
    if options.pcp_enabled {
        match open_bittorrent_pcp_mapping(port).await {
            Ok(lease) => {
                println!(
                    "PCP mapped TCP/UDP {}:{}",
                    lease.external_address(),
                    lease.external_port()
                );
                return Some(CliPortMapping::Pcp(lease));
            }
            Err(error) => eprintln!("PCP mapping unavailable: {error}"),
        }
    }
    if options.nat_pmp_enabled {
        match open_bittorrent_nat_pmp_mapping(port).await {
            Ok(lease) => {
                println!(
                    "NAT-PMP mapped TCP/UDP {}:{}",
                    lease.external_address,
                    lease.external_port()
                );
                return Some(CliPortMapping::NatPmp(lease));
            }
            Err(error) => eprintln!("NAT-PMP mapping unavailable: {error}"),
        }
    }
    if options.upnp_enabled {
        match open_bittorrent_upnp_mapping(port, Duration::from_secs(4)).await {
            Ok((external_ip, lease)) => {
                println!("UPnP mapped TCP/UDP {external_ip}:{port}");
                return Some(CliPortMapping::Upnp(lease));
            }
            Err(error) => eprintln!("UPnP mapping unavailable: {error}"),
        }
    }
    None
}

async fn run_with_port_mapping<F, T>(mapping: Option<CliPortMapping>, future: F) -> T
where
    F: Future<Output = T>,
{
    match mapping {
        Some(CliPortMapping::Pcp(mut lease)) => {
            tokio::pin!(future);
            let result = loop {
                tokio::select! {
                    result = &mut future => break result,
                    () = tokio::time::sleep(lease.renewal_interval()) => {
                        if let Err(error) = lease.renew().await {
                            tracing::warn!(%error, "failed to renew PCP port mappings");
                        }
                    }
                }
            };
            if let Err(error) = lease.close().await {
                tracing::warn!(%error, "failed to delete PCP port mappings");
            }
            result
        }
        Some(CliPortMapping::NatPmp(mut lease)) => {
            tokio::pin!(future);
            let result = loop {
                tokio::select! {
                    result = &mut future => break result,
                    () = tokio::time::sleep(lease.renewal_interval()) => {
                        if let Err(error) = lease.renew().await {
                            tracing::warn!(%error, "failed to renew NAT-PMP port mappings");
                        }
                    }
                }
            };
            if let Err(error) = lease.close().await {
                tracing::warn!(%error, "failed to delete NAT-PMP port mappings");
            }
            result
        }
        Some(CliPortMapping::Upnp(lease)) => {
            let result = future.await;
            if let Err(error) = lease.close().await {
                tracing::warn!(%error, "failed to delete UPnP port mappings");
            }
            result
        }
        None => future.await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rbittorrent::bencode::BencodeValue;
    use rbittorrent::metainfo::calculate_v2_file_root;
    use std::collections::BTreeMap;

    #[tokio::test]
    async fn local_torrent_version_routes_v2_without_treating_magnet_as_a_file() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("v2.torrent");
        let data = b"x";
        let root = calculate_v2_file_root(data).unwrap();
        let encoded = BencodeValue::Dict(BTreeMap::from([
            (
                b"info".to_vec(),
                BencodeValue::Dict(BTreeMap::from([
                    (
                        b"file tree".to_vec(),
                        BencodeValue::Dict(BTreeMap::from([(
                            b"x".to_vec(),
                            BencodeValue::Dict(BTreeMap::from([(
                                Vec::new(),
                                BencodeValue::Dict(BTreeMap::from([
                                    (b"length".to_vec(), BencodeValue::Integer(1)),
                                    (b"pieces root".to_vec(), BencodeValue::String(root.to_vec())),
                                ])),
                            )])),
                        )])),
                    ),
                    (b"meta version".to_vec(), BencodeValue::Integer(2)),
                    (b"name".to_vec(), BencodeValue::String(b"x".to_vec())),
                    (b"piece length".to_vec(), BencodeValue::Integer(16 * 1024)),
                ])),
            ),
            (
                b"piece layers".to_vec(),
                BencodeValue::Dict(BTreeMap::new()),
            ),
        ]))
        .encode();
        tokio::fs::write(&path, encoded).await.unwrap();

        assert_eq!(
            local_torrent_version(path.to_str().unwrap()).await.unwrap(),
            Some(MetainfoVersion::V2)
        );
        assert_eq!(
            local_torrent_version("magnet:?xt=urn:btih:hash")
                .await
                .unwrap(),
            None
        );
    }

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
