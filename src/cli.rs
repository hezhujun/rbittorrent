use std::net::IpAddr;
use std::path::PathBuf;

use rbittorrent::dht::bootstrap::DhtBootstrapHost;
use rbittorrent::dht::compact::CompactNode6;

pub(crate) const USAGE: &str = "usage: rbittorrent <torrent-file|magnet-uri> <download-directory> [--dht-bootstrap <host:port>]... [--no-dht-bootstrap] [--dht-seed6 <40-hex-node-id>@[IPv6]:port]... [--tracker-source <IP>]... [--mse] [--pcp] [--nat-pmp] [--upnp]";

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct CliArguments {
    pub(crate) source: String,
    pub(crate) download_directory: PathBuf,
    pub(crate) dht_seeds6: Vec<CompactNode6>,
    pub(crate) dht_bootstrap_hosts: Vec<DhtBootstrapHost>,
    pub(crate) dht_bootstrap_enabled: bool,
    pub(crate) tracker_source_ips: Vec<IpAddr>,
    pub(crate) upnp_enabled: bool,
    pub(crate) nat_pmp_enabled: bool,
    pub(crate) pcp_enabled: bool,
    pub(crate) mse_enabled: bool,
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
