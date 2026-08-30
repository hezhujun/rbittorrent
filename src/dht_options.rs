use std::time::Duration;

use rbittorrent::dht::bootstrap::DhtBootstrapHost;
use rbittorrent::dht::compact::CompactNode6;
use rbittorrent::torrent_runner::DhtRuntimeConfig;
use tokio::net::UdpSocket;

pub(crate) struct DhtOptions {
    pub(crate) seeds6: Vec<CompactNode6>,
    pub(crate) bootstrap_hosts: Vec<DhtBootstrapHost>,
}

impl DhtOptions {
    pub(crate) async fn into_runtime_config(
        self,
    ) -> Result<Option<DhtRuntimeConfig>, std::io::Error> {
        if self.seeds6.is_empty() && self.bootstrap_hosts.is_empty() {
            return Ok(None);
        }

        Ok(Some(DhtRuntimeConfig {
            socket: UdpSocket::bind("0.0.0.0:0").await?,
            seeds: Vec::new(),
            seeds6: self.seeds6,
            bootstrap_hosts: self.bootstrap_hosts,
            query_timeout: Duration::from_secs(5),
        }))
    }
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv6Addr, SocketAddrV6};

    use super::*;

    #[tokio::test]
    async fn empty_options_disable_dht_runtime() {
        let config = DhtOptions {
            seeds6: Vec::new(),
            bootstrap_hosts: Vec::new(),
        }
        .into_runtime_config()
        .await
        .unwrap();

        assert!(config.is_none());
    }

    #[tokio::test]
    async fn configured_options_bind_ipv4_socket_and_preserve_values() {
        let seed = CompactNode6 {
            id: [0x31; 20],
            address: SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6881, 0, 0),
        };
        let bootstrap = DhtBootstrapHost::new("router.example", 6882).unwrap();
        let config = DhtOptions {
            seeds6: vec![seed],
            bootstrap_hosts: vec![bootstrap.clone()],
        }
        .into_runtime_config()
        .await
        .unwrap()
        .unwrap();

        assert!(config.socket.local_addr().unwrap().is_ipv4());
        assert_eq!(config.seeds6, vec![seed]);
        assert_eq!(config.bootstrap_hosts, vec![bootstrap]);
        assert_eq!(config.query_timeout, Duration::from_secs(5));
        assert!(config.seeds.is_empty());
    }
}
