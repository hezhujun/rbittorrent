use std::future::Future;
use std::time::Duration;

use rbittorrent::nat::{
    NatPmpMappingLease, PcpMappingLease, UpnpMappingLease, open_bittorrent_nat_pmp_mapping,
    open_bittorrent_pcp_mapping, open_bittorrent_upnp_mapping,
};

#[derive(Clone, Copy)]
pub(crate) struct PortMappingOptions {
    pub(crate) upnp_enabled: bool,
    pub(crate) nat_pmp_enabled: bool,
    pub(crate) pcp_enabled: bool,
}

pub(crate) enum PortMapping {
    Pcp(PcpMappingLease),
    NatPmp(NatPmpMappingLease),
    Upnp(UpnpMappingLease),
}

pub(crate) async fn open_if_enabled(options: PortMappingOptions, port: u16) -> Option<PortMapping> {
    if options.pcp_enabled {
        match open_bittorrent_pcp_mapping(port).await {
            Ok(lease) => {
                println!(
                    "PCP mapped TCP/UDP {}:{}",
                    lease.external_address(),
                    lease.external_port()
                );
                return Some(PortMapping::Pcp(lease));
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
                return Some(PortMapping::NatPmp(lease));
            }
            Err(error) => eprintln!("NAT-PMP mapping unavailable: {error}"),
        }
    }
    if options.upnp_enabled {
        match open_bittorrent_upnp_mapping(port, Duration::from_secs(4)).await {
            Ok((external_ip, lease)) => {
                println!("UPnP mapped TCP/UDP {external_ip}:{port}");
                return Some(PortMapping::Upnp(lease));
            }
            Err(error) => eprintln!("UPnP mapping unavailable: {error}"),
        }
    }
    None
}

pub(crate) async fn run_with_mapping<F, T>(mapping: Option<PortMapping>, future: F) -> T
where
    F: Future<Output = T>,
{
    match mapping {
        Some(PortMapping::Pcp(mut lease)) => {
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
        Some(PortMapping::NatPmp(mut lease)) => {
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
        Some(PortMapping::Upnp(lease)) => {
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

    #[tokio::test]
    async fn disabled_options_do_not_attempt_a_mapping() {
        let mapping = open_if_enabled(
            PortMappingOptions {
                upnp_enabled: false,
                nat_pmp_enabled: false,
                pcp_enabled: false,
            },
            6881,
        )
        .await;

        assert!(mapping.is_none());
    }

    #[tokio::test]
    async fn missing_mapping_runs_the_wrapped_future_unchanged() {
        assert_eq!(run_with_mapping(None, async { 42 }).await, 42);
    }
}
