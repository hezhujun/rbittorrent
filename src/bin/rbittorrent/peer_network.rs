use crate::port_mapping::PortMappingOptions;
use std::sync::Arc;

use rbittorrent::tracker::registry::TrackerRegistry;

pub(crate) struct PeerNetworkOptions {
    pub(crate) tracker_source_ips: Vec<std::net::IpAddr>,
    pub(crate) public_trackers: Vec<String>,
    pub(crate) tracker_registry: Arc<TrackerRegistry>,
    pub(crate) local_tracker_discovery: bool,
    pub(crate) port_mapping: PortMappingOptions,
    pub(crate) mse_enabled: bool,
    pub(crate) super_seed_enabled: bool,
}
