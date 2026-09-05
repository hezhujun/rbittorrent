use crate::port_mapping::PortMappingOptions;

pub(crate) struct PeerNetworkOptions {
    pub(crate) tracker_source_ips: Vec<std::net::IpAddr>,
    pub(crate) public_trackers: Vec<String>,
    pub(crate) port_mapping: PortMappingOptions,
    pub(crate) mse_enabled: bool,
    pub(crate) super_seed_enabled: bool,
}
