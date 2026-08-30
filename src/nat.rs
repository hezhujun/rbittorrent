use std::collections::HashSet;
use std::error::Error;
use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
#[cfg(target_os = "macos")]
use std::process::Command;
use std::time::Duration;

use tokio::net::UdpSocket;
use tokio::time::{Instant, sleep_until, timeout_at};

use quick_xml::Reader;
use quick_xml::events::Event;
use socket2::{Domain, Protocol, Socket, Type};

pub const SSDP_IPV4_ENDPOINT: &str = "239.255.255.250:1900";
pub const IGD_DEVICE_TYPE_V1: &str = "urn:schemas-upnp-org:device:InternetGatewayDevice:1";
const SSDP_MAX_RESPONSE_LENGTH: usize = 64 * 1024;
const SSDP_USER_AGENT: &str = "rbittorrent/0.1 UPnP/1.1 rbittorrent/0.1";
const WAN_IP_CONNECTION_V2: &str = "urn:schemas-upnp-org:service:WANIPConnection:2";
const WAN_IP_CONNECTION_V1: &str = "urn:schemas-upnp-org:service:WANIPConnection:1";
const WAN_PPP_CONNECTION_V1: &str = "urn:schemas-upnp-org:service:WANPPPConnection:1";
const MAX_DEVICE_DESCRIPTION_LENGTH: usize = 1024 * 1024;
pub const NAT_PMP_PORT: u16 = 5351;
pub const NAT_PMP_RECOMMENDED_LIFETIME: Duration = Duration::from_secs(7200);
pub const PCP_PORT: u16 = 5351;
pub const PCP_RECOMMENDED_LIFETIME: Duration = Duration::from_secs(7200);

type NatResult<T> = Result<T, Box<dyn Error + Send + Sync>>;

/// Builds the UPnP IGD discovery datagram sent to the SSDP multicast endpoint.
pub fn encode_igd_search(mx_seconds: u8) -> Result<Vec<u8>, io::Error> {
    if !(1..=5).contains(&mx_seconds) {
        return Err(invalid_data("SSDP MX must be between 1 and 5 seconds"));
    }

    Ok(format!(
        "M-SEARCH * HTTP/1.1\r\nHOST: {SSDP_IPV4_ENDPOINT}\r\nMAN: \"ssdp:discover\"\r\nMX: {mx_seconds}\r\nST: {IGD_DEVICE_TYPE_V1}\r\nUSER-AGENT: {SSDP_USER_AGENT}\r\n\r\n"
    )
    .into_bytes())
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct DiscoveredIgd {
    pub source: SocketAddr,
    pub response: SsdpSearchResponse,
}

/// Sends the SSDP search twice and collects unique, valid responses until one deadline.
pub async fn discover_igd_on(
    socket: &UdpSocket,
    target: SocketAddr,
    mx_seconds: u8,
    wait: Duration,
) -> Result<Vec<DiscoveredIgd>, io::Error> {
    if wait.is_zero() {
        return Err(invalid_data("SSDP discovery wait must be positive"));
    }
    let request = encode_igd_search(mx_seconds)?;
    socket.send_to(&request, target).await?;

    let deadline = Instant::now() + wait;
    let resend_at = Instant::now() + wait / 2;
    let mut resent = false;
    let mut seen_locations = HashSet::new();
    let mut devices = Vec::new();
    let mut buffer = vec![0_u8; SSDP_MAX_RESPONSE_LENGTH + 1];

    loop {
        tokio::select! {
            receive = timeout_at(deadline, socket.recv_from(&mut buffer)) => {
                let Ok(receive) = receive else { break };
                let (length, source) = receive?;
                if let Ok(response) = SsdpSearchResponse::decode(&buffer[..length])
                    && seen_locations.insert(response.location.clone())
                {
                    devices.push(DiscoveredIgd { source, response });
                }
            }
            () = sleep_until(resend_at), if !resent => {
                socket.send_to(&request, target).await?;
                resent = true;
            }
        }
    }
    Ok(devices)
}

pub async fn discover_igd(
    interface: Ipv4Addr,
    mx_seconds: u8,
    wait: Duration,
) -> Result<Vec<DiscoveredIgd>, io::Error> {
    if interface.is_unspecified() || interface.is_multicast() {
        return Err(invalid_data(
            "SSDP interface must be a unicast IPv4 address",
        ));
    }
    let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    socket.set_nonblocking(true)?;
    socket.set_multicast_if_v4(&interface)?;
    socket.set_multicast_ttl_v4(2)?;
    socket.bind(&SocketAddr::V4(SocketAddrV4::new(interface, 0)).into())?;
    let socket = UdpSocket::from_std(socket.into())?;
    let target = SSDP_IPV4_ENDPOINT
        .parse::<SocketAddr>()
        .map_err(|_| invalid_data("invalid built-in SSDP endpoint"))?;
    discover_igd_on(&socket, target, mx_seconds, wait).await
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct UpnpService {
    pub service_type: String,
    pub control_url: url::Url,
}

pub fn parse_igd_description(location: &str, xml: &[u8]) -> Result<UpnpService, io::Error> {
    if xml.len() > MAX_DEVICE_DESCRIPTION_LENGTH {
        return Err(invalid_data("UPnP device description exceeds 1 MiB"));
    }
    let location = url::Url::parse(location)
        .map_err(|_| invalid_data("UPnP description location must be an absolute URL"))?;
    let mut reader = Reader::from_reader(xml);
    reader.config_mut().trim_text(true);
    let mut buffer = Vec::new();
    let mut current_element = String::new();
    let mut url_base = None;
    let mut in_service = false;
    let mut service_type = None;
    let mut control_url = None;
    let mut services = Vec::new();

    loop {
        match reader.read_event_into(&mut buffer) {
            Ok(Event::Start(start)) => {
                current_element = start.local_name().as_ref().to_owned();
                if current_element == "service" {
                    in_service = true;
                    service_type = None;
                    control_url = None;
                }
            }
            Ok(Event::Text(text)) => {
                let decoded = text.xml10_content();
                let value = quick_xml::escape::unescape(&decoded)
                    .map_err(|_| invalid_data("UPnP description contains invalid XML escape"))?
                    .into_owned();
                if current_element == "URLBase" {
                    set_once(&mut url_base, value, "URLBase")?;
                } else if in_service && current_element == "serviceType" {
                    set_once(&mut service_type, value, "serviceType")?;
                } else if in_service && current_element == "controlURL" {
                    set_once(&mut control_url, value, "controlURL")?;
                }
            }
            Ok(Event::End(end)) => {
                if end.local_name().as_ref() == "service" {
                    if let (Some(kind), Some(control)) = (service_type.take(), control_url.take()) {
                        services.push((kind, control));
                    }
                    in_service = false;
                }
                current_element.clear();
            }
            Ok(Event::Eof) => break,
            Ok(_) => {}
            Err(_) => return Err(invalid_data("invalid UPnP device description XML")),
        }
        buffer.clear();
    }

    let base = match url_base {
        Some(base) => url::Url::parse(&base)
            .map_err(|_| invalid_data("UPnP URLBase must be an absolute URL"))?,
        None => location,
    };
    let priorities = [
        WAN_IP_CONNECTION_V2,
        WAN_IP_CONNECTION_V1,
        WAN_PPP_CONNECTION_V1,
    ];
    for wanted in priorities {
        if let Some((service_type, control)) = services.iter().find(|(kind, _)| kind == wanted) {
            let control_url = base
                .join(control)
                .map_err(|_| invalid_data("UPnP controlURL cannot be resolved"))?;
            return Ok(UpnpService {
                service_type: service_type.clone(),
                control_url,
            });
        }
    }
    Err(invalid_data(
        "UPnP description has no supported WAN connection service",
    ))
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum PortMappingProtocol {
    Tcp,
    Udp,
}

impl PortMappingProtocol {
    fn nat_pmp_opcode(self) -> u8 {
        match self {
            Self::Udp => 1,
            Self::Tcp => 2,
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum NatPmpRequest {
    ExternalAddress,
    Map {
        protocol: PortMappingProtocol,
        internal_port: u16,
        suggested_external_port: u16,
        lifetime_seconds: u32,
    },
}

impl NatPmpRequest {
    pub fn encode(&self) -> Result<Vec<u8>, io::Error> {
        match self {
            Self::ExternalAddress => Ok(vec![0, 0]),
            Self::Map {
                protocol,
                internal_port,
                suggested_external_port,
                lifetime_seconds,
            } => {
                if *internal_port == 0 {
                    return Err(invalid_data("NAT-PMP internal port must be positive"));
                }
                let mut encoded = Vec::with_capacity(12);
                encoded.extend_from_slice(&[0, protocol.nat_pmp_opcode(), 0, 0]);
                encoded.extend_from_slice(&internal_port.to_be_bytes());
                encoded.extend_from_slice(&suggested_external_port.to_be_bytes());
                encoded.extend_from_slice(&lifetime_seconds.to_be_bytes());
                Ok(encoded)
            }
        }
    }

    fn response_opcode(&self) -> u8 {
        match self {
            Self::ExternalAddress => 128,
            Self::Map { protocol, .. } => 128 + protocol.nat_pmp_opcode(),
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum NatPmpResponse {
    ExternalAddress {
        result_code: u16,
        epoch_seconds: u32,
        external_address: Ipv4Addr,
    },
    Map {
        protocol: PortMappingProtocol,
        result_code: u16,
        epoch_seconds: u32,
        internal_port: u16,
        external_port: u16,
        lifetime_seconds: u32,
    },
}

impl NatPmpResponse {
    pub fn decode(encoded: &[u8]) -> Result<Self, io::Error> {
        if encoded.len() < 8 {
            return Err(invalid_data("NAT-PMP response is shorter than 8 bytes"));
        }
        if encoded[0] != 0 {
            return Err(invalid_data("NAT-PMP response version must be zero"));
        }
        let result_code = u16::from_be_bytes([encoded[2], encoded[3]]);
        let epoch_seconds = u32::from_be_bytes(encoded[4..8].try_into().unwrap());
        match encoded[1] {
            128 => {
                if encoded.len() != 12 {
                    return Err(invalid_data(
                        "NAT-PMP external-address response must be 12 bytes",
                    ));
                }
                Ok(Self::ExternalAddress {
                    result_code,
                    epoch_seconds,
                    external_address: Ipv4Addr::new(
                        encoded[8],
                        encoded[9],
                        encoded[10],
                        encoded[11],
                    ),
                })
            }
            opcode @ (129 | 130) => {
                if encoded.len() != 16 {
                    return Err(invalid_data("NAT-PMP mapping response must be 16 bytes"));
                }
                Ok(Self::Map {
                    protocol: if opcode == 129 {
                        PortMappingProtocol::Udp
                    } else {
                        PortMappingProtocol::Tcp
                    },
                    result_code,
                    epoch_seconds,
                    internal_port: u16::from_be_bytes([encoded[8], encoded[9]]),
                    external_port: u16::from_be_bytes([encoded[10], encoded[11]]),
                    lifetime_seconds: u32::from_be_bytes(encoded[12..16].try_into().unwrap()),
                })
            }
            _ => Err(invalid_data("unsupported NAT-PMP response opcode")),
        }
    }

    fn result_code(&self) -> u16 {
        match self {
            Self::ExternalAddress { result_code, .. } | Self::Map { result_code, .. } => {
                *result_code
            }
        }
    }

    fn opcode(&self) -> u8 {
        match self {
            Self::ExternalAddress { .. } => 128,
            Self::Map { protocol, .. } => 128 + protocol.nat_pmp_opcode(),
        }
    }
}

fn nat_pmp_result_description(code: u16) -> &'static str {
    match code {
        0 => "success",
        1 => "unsupported version",
        2 => "not authorized or refused",
        3 => "network failure",
        4 => "out of resources",
        5 => "unsupported opcode",
        _ => "unknown result code",
    }
}

pub struct NatPmpClient {
    socket: UdpSocket,
    initial_retry: Duration,
    attempts: u8,
}

impl NatPmpClient {
    pub async fn connect(interface: Ipv4Addr, gateway: Ipv4Addr) -> Result<Self, io::Error> {
        Self::connect_to(
            interface,
            SocketAddrV4::new(gateway, NAT_PMP_PORT),
            Duration::from_millis(250),
            9,
        )
        .await
    }

    async fn connect_to(
        interface: Ipv4Addr,
        gateway: SocketAddrV4,
        initial_retry: Duration,
        attempts: u8,
    ) -> Result<Self, io::Error> {
        if !interface.is_private() && !interface.is_loopback() {
            return Err(invalid_data(
                "NAT-PMP interface must be an RFC 1918 private IPv4 address",
            ));
        }
        if gateway.ip().is_unspecified()
            || gateway.ip().is_multicast()
            || gateway.ip().is_broadcast()
            || gateway.port() == 0
        {
            return Err(invalid_data(
                "NAT-PMP gateway must be a unicast IPv4 address",
            ));
        }
        if initial_retry.is_zero() || attempts == 0 {
            return Err(invalid_data("NAT-PMP retry policy must be positive"));
        }
        let socket = UdpSocket::bind(SocketAddrV4::new(interface, 0)).await?;
        socket.connect(gateway).await?;
        Ok(Self {
            socket,
            initial_retry,
            attempts,
        })
    }

    pub async fn external_address(&self) -> Result<(Ipv4Addr, u32), io::Error> {
        let response = self.exchange(&NatPmpRequest::ExternalAddress).await?;
        match response {
            NatPmpResponse::ExternalAddress {
                external_address,
                epoch_seconds,
                ..
            } if !external_address.is_unspecified() => Ok((external_address, epoch_seconds)),
            NatPmpResponse::ExternalAddress { .. } => Err(invalid_data(
                "NAT-PMP returned an unspecified external address",
            )),
            NatPmpResponse::Map { .. } => unreachable!("exchange matched the request opcode"),
        }
    }

    pub async fn map(
        &self,
        protocol: PortMappingProtocol,
        internal_port: u16,
        suggested_external_port: u16,
        lifetime: Duration,
    ) -> Result<NatPmpMappedPort, io::Error> {
        let lifetime_seconds = u32::try_from(lifetime.as_secs())
            .map_err(|_| invalid_data("NAT-PMP lifetime exceeds u32 seconds"))?;
        let request = NatPmpRequest::Map {
            protocol,
            internal_port,
            suggested_external_port,
            lifetime_seconds,
        };
        let response = self.exchange(&request).await?;
        match response {
            NatPmpResponse::Map {
                protocol,
                epoch_seconds,
                internal_port,
                external_port,
                lifetime_seconds,
                ..
            } => {
                if lifetime.is_zero() && (lifetime_seconds != 0 || external_port != 0) {
                    return Err(invalid_data(
                        "NAT-PMP deletion response must return zero port and lifetime",
                    ));
                }
                if lifetime_seconds > 0 && external_port == 0 {
                    return Err(invalid_data(
                        "NAT-PMP successful mapping returned external port zero",
                    ));
                }
                Ok(NatPmpMappedPort {
                    protocol,
                    internal_port,
                    external_port,
                    lifetime: Duration::from_secs(u64::from(lifetime_seconds)),
                    epoch_seconds,
                })
            }
            NatPmpResponse::ExternalAddress { .. } => {
                unreachable!("exchange matched the request opcode")
            }
        }
    }

    async fn exchange(&self, request: &NatPmpRequest) -> Result<NatPmpResponse, io::Error> {
        let encoded = request.encode()?;
        let expected_opcode = request.response_opcode();
        let expected_internal_port = match request {
            NatPmpRequest::ExternalAddress => None,
            NatPmpRequest::Map { internal_port, .. } => Some(*internal_port),
        };
        let mut retry = self.initial_retry;
        let mut buffer = [0_u8; 32];
        for _ in 0..self.attempts {
            self.socket.send(&encoded).await?;
            let deadline = Instant::now() + retry;
            loop {
                let received = timeout_at(deadline, self.socket.recv(&mut buffer)).await;
                let Ok(received) = received else { break };
                let length = received?;
                let Ok(response) = NatPmpResponse::decode(&buffer[..length]) else {
                    continue;
                };
                let matches_port = match (&response, expected_internal_port) {
                    (NatPmpResponse::Map { internal_port, .. }, Some(expected)) => {
                        *internal_port == expected
                    }
                    (NatPmpResponse::ExternalAddress { .. }, None) => true,
                    _ => false,
                };
                if response.opcode() != expected_opcode || !matches_port {
                    continue;
                }
                if response.result_code() != 0 {
                    return Err(invalid_data(format!(
                        "NAT-PMP request failed with result {} ({})",
                        response.result_code(),
                        nat_pmp_result_description(response.result_code())
                    )));
                }
                return Ok(response);
            }
            retry = retry.saturating_mul(2).min(Duration::from_secs(64));
        }
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "NAT-PMP gateway did not respond",
        ))
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct NatPmpMappedPort {
    pub protocol: PortMappingProtocol,
    pub internal_port: u16,
    pub external_port: u16,
    pub lifetime: Duration,
    pub epoch_seconds: u32,
}

pub struct NatPmpMappingLease {
    client: NatPmpClient,
    pub external_address: Ipv4Addr,
    mappings: [NatPmpMappedPort; 2],
}

impl NatPmpMappingLease {
    pub async fn open(client: NatPmpClient, internal_port: u16) -> Result<Self, io::Error> {
        let (external_address, _) = client.external_address().await?;
        let tcp = client
            .map(
                PortMappingProtocol::Tcp,
                internal_port,
                internal_port,
                NAT_PMP_RECOMMENDED_LIFETIME,
            )
            .await?;
        let udp = match client
            .map(
                PortMappingProtocol::Udp,
                internal_port,
                tcp.external_port,
                NAT_PMP_RECOMMENDED_LIFETIME,
            )
            .await
        {
            Ok(mapping) if mapping.external_port == tcp.external_port => mapping,
            Ok(mapping) => {
                let _ = client
                    .map(PortMappingProtocol::Udp, internal_port, 0, Duration::ZERO)
                    .await;
                let _ = client
                    .map(PortMappingProtocol::Tcp, internal_port, 0, Duration::ZERO)
                    .await;
                return Err(invalid_data(format!(
                    "NAT-PMP assigned different TCP ({}) and UDP ({}) external ports",
                    tcp.external_port, mapping.external_port
                )));
            }
            Err(error) => {
                let _ = client
                    .map(PortMappingProtocol::Tcp, internal_port, 0, Duration::ZERO)
                    .await;
                return Err(error);
            }
        };
        Ok(Self {
            client,
            external_address,
            mappings: [tcp, udp],
        })
    }

    pub fn external_port(&self) -> u16 {
        self.mappings[0].external_port
    }

    pub fn renewal_interval(&self) -> Duration {
        self.mappings
            .iter()
            .map(|mapping| mapping.lifetime)
            .min()
            .unwrap_or(NAT_PMP_RECOMMENDED_LIFETIME)
            / 2
    }

    pub async fn renew(&mut self) -> Result<(), io::Error> {
        let expected_external_port = self.mappings[0].external_port;
        for mapping in &mut self.mappings {
            let renewed = self
                .client
                .map(
                    mapping.protocol,
                    mapping.internal_port,
                    mapping.external_port,
                    NAT_PMP_RECOMMENDED_LIFETIME,
                )
                .await?;
            if renewed.external_port != expected_external_port {
                return Err(invalid_data("NAT-PMP renewal changed the external port"));
            }
            *mapping = renewed;
        }
        Ok(())
    }

    pub async fn close(&self) -> Result<(), io::Error> {
        let mut first_error = None;
        for mapping in &self.mappings {
            if let Err(error) = self
                .client
                .map(mapping.protocol, mapping.internal_port, 0, Duration::ZERO)
                .await
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

const PCP_VERSION: u8 = 2;
const PCP_MAP_OPCODE: u8 = 1;
const PCP_MAP_RESPONSE_OPCODE: u8 = 0x80 | PCP_MAP_OPCODE;
const PCP_MAP_LENGTH: usize = 60;

impl PortMappingProtocol {
    fn ip_protocol(self) -> u8 {
        match self {
            Self::Tcp => 6,
            Self::Udp => 17,
        }
    }

    fn from_ip_protocol(value: u8) -> Result<Self, io::Error> {
        match value {
            6 => Ok(Self::Tcp),
            17 => Ok(Self::Udp),
            _ => Err(invalid_data("unsupported PCP transport protocol")),
        }
    }
}

fn pcp_ipv4_address(address: Ipv4Addr) -> [u8; 16] {
    let mut encoded = [0; 16];
    encoded[10..12].copy_from_slice(&[0xff, 0xff]);
    encoded[12..].copy_from_slice(&address.octets());
    encoded
}

fn decode_pcp_ipv4_address(encoded: &[u8]) -> Result<Ipv4Addr, io::Error> {
    if encoded == [0; 16] {
        return Ok(Ipv4Addr::UNSPECIFIED);
    }
    if encoded.len() != 16 || encoded[..12] != [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff] {
        return Err(invalid_data(
            "PCP address is not an IPv4-mapped IPv6 address",
        ));
    }
    Ok(Ipv4Addr::new(
        encoded[12],
        encoded[13],
        encoded[14],
        encoded[15],
    ))
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PcpMapRequest {
    pub lifetime_seconds: u32,
    pub client_address: Ipv4Addr,
    pub nonce: [u8; 12],
    pub protocol: PortMappingProtocol,
    pub internal_port: u16,
    pub suggested_external_port: u16,
    pub suggested_external_address: Ipv4Addr,
}

impl PcpMapRequest {
    pub fn encode(&self) -> Result<[u8; PCP_MAP_LENGTH], io::Error> {
        if self.client_address.is_unspecified() || self.internal_port == 0 {
            return Err(invalid_data(
                "PCP client address and internal port must be specified",
            ));
        }
        let mut encoded = [0; PCP_MAP_LENGTH];
        encoded[0] = PCP_VERSION;
        encoded[1] = PCP_MAP_OPCODE;
        encoded[4..8].copy_from_slice(&self.lifetime_seconds.to_be_bytes());
        encoded[8..24].copy_from_slice(&pcp_ipv4_address(self.client_address));
        encoded[24..36].copy_from_slice(&self.nonce);
        encoded[36] = self.protocol.ip_protocol();
        encoded[40..42].copy_from_slice(&self.internal_port.to_be_bytes());
        encoded[42..44].copy_from_slice(&self.suggested_external_port.to_be_bytes());
        if !self.suggested_external_address.is_unspecified() {
            encoded[44..60].copy_from_slice(&pcp_ipv4_address(self.suggested_external_address));
        }
        Ok(encoded)
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PcpMapResponse {
    pub result_code: u8,
    pub lifetime_seconds: u32,
    pub epoch_seconds: u32,
    pub nonce: Option<[u8; 12]>,
    pub protocol: Option<PortMappingProtocol>,
    pub internal_port: Option<u16>,
    pub external_port: Option<u16>,
    pub external_address: Option<Ipv4Addr>,
}

impl PcpMapResponse {
    pub fn decode(encoded: &[u8]) -> Result<Self, io::Error> {
        if encoded.len() < PCP_MAP_LENGTH
            || encoded.len() > 1100
            || !encoded.len().is_multiple_of(4)
        {
            return Err(invalid_data(
                "PCP MAP response length must be 60..=1100 and divisible by four",
            ));
        }
        if encoded[0] != PCP_VERSION || encoded[1] != PCP_MAP_RESPONSE_OPCODE {
            return Err(invalid_data("PCP response has the wrong version or opcode"));
        }
        let result_code = encoded[3];
        let lifetime_seconds = u32::from_be_bytes(encoded[4..8].try_into().unwrap());
        let epoch_seconds = u32::from_be_bytes(encoded[8..12].try_into().unwrap());
        Ok(Self {
            result_code,
            lifetime_seconds,
            epoch_seconds,
            nonce: Some(encoded[24..36].try_into().unwrap()),
            protocol: Some(PortMappingProtocol::from_ip_protocol(encoded[36])?),
            internal_port: Some(u16::from_be_bytes(encoded[40..42].try_into().unwrap())),
            external_port: Some(u16::from_be_bytes(encoded[42..44].try_into().unwrap())),
            external_address: Some(decode_pcp_ipv4_address(&encoded[44..60])?),
        })
    }
}

fn pcp_result_description(code: u8) -> &'static str {
    match code {
        0 => "success",
        1 => "unsupported version",
        2 => "not authorized",
        3 => "malformed request",
        4 => "unsupported opcode",
        5 => "unsupported option",
        6 => "malformed option",
        7 => "network failure",
        8 => "no resources",
        9 => "unsupported protocol",
        10 => "user quota exceeded",
        11 => "cannot provide external address",
        12 => "address mismatch",
        13 => "excessive remote peers",
        _ => "unknown result code",
    }
}

pub struct PcpClient {
    socket: UdpSocket,
    client_address: Ipv4Addr,
    initial_retry: Duration,
    attempts: u8,
}

impl PcpClient {
    pub async fn connect(interface: Ipv4Addr, gateway: Ipv4Addr) -> Result<Self, io::Error> {
        Self::connect_to(
            interface,
            SocketAddrV4::new(gateway, PCP_PORT),
            Duration::from_secs(3),
            4,
        )
        .await
    }

    async fn connect_to(
        interface: Ipv4Addr,
        gateway: SocketAddrV4,
        initial_retry: Duration,
        attempts: u8,
    ) -> Result<Self, io::Error> {
        if interface.is_unspecified() || interface.is_multicast() || interface.is_broadcast() {
            return Err(invalid_data("PCP interface must be a unicast IPv4 address"));
        }
        if gateway.ip().is_unspecified()
            || gateway.ip().is_multicast()
            || gateway.ip().is_broadcast()
            || gateway.port() == 0
        {
            return Err(invalid_data("PCP gateway must be a unicast IPv4 address"));
        }
        if initial_retry.is_zero() || attempts == 0 {
            return Err(invalid_data("PCP retry policy must be positive"));
        }
        let socket = UdpSocket::bind(SocketAddrV4::new(interface, 0)).await?;
        socket.connect(gateway).await?;
        Ok(Self {
            socket,
            client_address: interface,
            initial_retry,
            attempts,
        })
    }

    async fn map(
        &self,
        protocol: PortMappingProtocol,
        internal_port: u16,
        suggested_external_port: u16,
        suggested_external_address: Ipv4Addr,
        nonce: [u8; 12],
        lifetime: Duration,
    ) -> Result<PcpMappedPort, io::Error> {
        let lifetime_seconds = u32::try_from(lifetime.as_secs())
            .map_err(|_| invalid_data("PCP lifetime exceeds u32 seconds"))?;
        let request = PcpMapRequest {
            lifetime_seconds,
            client_address: self.client_address,
            nonce,
            protocol,
            internal_port,
            suggested_external_port,
            suggested_external_address,
        };
        let response = self.exchange(&request).await?;
        let external_port = response.external_port.unwrap();
        let external_address = response.external_address.unwrap();
        if lifetime.is_zero()
            && (response.lifetime_seconds != 0
                || external_port != 0
                || !external_address.is_unspecified())
        {
            return Err(invalid_data(
                "PCP deletion response must return zero lifetime and endpoint",
            ));
        }
        if !lifetime.is_zero()
            && (response.lifetime_seconds == 0
                || external_port == 0
                || external_address.is_unspecified())
        {
            return Err(invalid_data(
                "PCP successful mapping returned an unusable endpoint",
            ));
        }
        Ok(PcpMappedPort {
            nonce,
            protocol,
            internal_port,
            external_port,
            external_address,
            lifetime: Duration::from_secs(u64::from(response.lifetime_seconds)),
            epoch_seconds: response.epoch_seconds,
        })
    }

    async fn exchange(&self, request: &PcpMapRequest) -> Result<PcpMapResponse, io::Error> {
        let encoded = request.encode()?;
        let mut retry = self.initial_retry;
        let mut buffer = [0_u8; 1100];
        for _ in 0..self.attempts {
            self.socket.send(&encoded).await?;
            let deadline = Instant::now()
                + Duration::from_secs_f64(
                    retry.as_secs_f64() * rand::random_range(0.9_f64..=1.1_f64),
                );
            loop {
                let Ok(received) = timeout_at(deadline, self.socket.recv(&mut buffer)).await else {
                    break;
                };
                let length = received?;
                let Ok(response) = PcpMapResponse::decode(&buffer[..length]) else {
                    continue;
                };
                if response.nonce != Some(request.nonce)
                    || response.protocol != Some(request.protocol)
                    || response.internal_port != Some(request.internal_port)
                {
                    continue;
                }
                if response.result_code != 0 {
                    return Err(invalid_data(format!(
                        "PCP MAP failed with result {} ({})",
                        response.result_code,
                        pcp_result_description(response.result_code)
                    )));
                }
                return Ok(response);
            }
            retry = retry.saturating_mul(2).min(Duration::from_secs(1024));
        }
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "PCP gateway did not respond",
        ))
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PcpMappedPort {
    pub nonce: [u8; 12],
    pub protocol: PortMappingProtocol,
    pub internal_port: u16,
    pub external_port: u16,
    pub external_address: Ipv4Addr,
    pub lifetime: Duration,
    pub epoch_seconds: u32,
}

pub struct PcpMappingLease {
    client: PcpClient,
    mappings: [PcpMappedPort; 2],
}

impl PcpMappingLease {
    pub async fn open(client: PcpClient, internal_port: u16) -> Result<Self, io::Error> {
        let tcp = client
            .map(
                PortMappingProtocol::Tcp,
                internal_port,
                internal_port,
                Ipv4Addr::UNSPECIFIED,
                rand::random(),
                PCP_RECOMMENDED_LIFETIME,
            )
            .await?;
        if tcp.external_port != internal_port {
            let _ = client
                .map(
                    tcp.protocol,
                    tcp.internal_port,
                    0,
                    Ipv4Addr::UNSPECIFIED,
                    tcp.nonce,
                    Duration::ZERO,
                )
                .await;
            return Err(invalid_data(format!(
                "PCP assigned external port {}, but rbittorrent currently announces local port {internal_port}",
                tcp.external_port
            )));
        }
        let udp = match client
            .map(
                PortMappingProtocol::Udp,
                internal_port,
                tcp.external_port,
                tcp.external_address,
                rand::random(),
                PCP_RECOMMENDED_LIFETIME,
            )
            .await
        {
            Ok(mapping)
                if mapping.external_port == tcp.external_port
                    && mapping.external_address == tcp.external_address =>
            {
                mapping
            }
            Ok(mapping) => {
                let _ = client
                    .map(
                        mapping.protocol,
                        mapping.internal_port,
                        mapping.external_port,
                        mapping.external_address,
                        mapping.nonce,
                        Duration::ZERO,
                    )
                    .await;
                let _ = client
                    .map(
                        tcp.protocol,
                        tcp.internal_port,
                        tcp.external_port,
                        tcp.external_address,
                        tcp.nonce,
                        Duration::ZERO,
                    )
                    .await;
                return Err(invalid_data(
                    "PCP assigned different TCP and UDP external endpoints",
                ));
            }
            Err(error) => {
                let _ = client
                    .map(
                        tcp.protocol,
                        tcp.internal_port,
                        tcp.external_port,
                        tcp.external_address,
                        tcp.nonce,
                        Duration::ZERO,
                    )
                    .await;
                return Err(error);
            }
        };
        Ok(Self {
            client,
            mappings: [tcp, udp],
        })
    }

    pub fn external_address(&self) -> Ipv4Addr {
        self.mappings[0].external_address
    }
    pub fn external_port(&self) -> u16 {
        self.mappings[0].external_port
    }
    pub fn renewal_interval(&self) -> Duration {
        let lifetime = self
            .mappings
            .iter()
            .map(|mapping| mapping.lifetime)
            .min()
            .unwrap_or(PCP_RECOMMENDED_LIFETIME);
        let half = lifetime / 2;
        let jitter_window = lifetime / 8;
        half + Duration::from_secs_f64(
            jitter_window.as_secs_f64() * rand::random_range(0.0_f64..=1.0_f64),
        )
    }

    pub async fn renew(&mut self) -> Result<(), io::Error> {
        let expected = (self.external_address(), self.external_port());
        for mapping in &mut self.mappings {
            let renewed = self
                .client
                .map(
                    mapping.protocol,
                    mapping.internal_port,
                    mapping.external_port,
                    mapping.external_address,
                    mapping.nonce,
                    PCP_RECOMMENDED_LIFETIME,
                )
                .await?;
            if (renewed.external_address, renewed.external_port) != expected {
                return Err(invalid_data("PCP renewal changed the external endpoint"));
            }
            *mapping = renewed;
        }
        Ok(())
    }

    pub async fn close(&self) -> Result<(), io::Error> {
        let mut first_error = None;
        for mapping in &self.mappings {
            if let Err(error) = self
                .client
                .map(
                    mapping.protocol,
                    mapping.internal_port,
                    0,
                    Ipv4Addr::UNSPECIFIED,
                    mapping.nonce,
                    Duration::ZERO,
                )
                .await
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

impl PortMappingProtocol {
    fn as_str(self) -> &'static str {
        match self {
            Self::Tcp => "TCP",
            Self::Udp => "UDP",
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct PortMapping {
    pub external_port: u16,
    pub internal_port: u16,
    pub internal_client: Ipv4Addr,
    pub protocol: PortMappingProtocol,
    pub lease_duration: Duration,
    pub description: String,
}

impl PortMapping {
    fn validate(&self) -> Result<(), io::Error> {
        if self.external_port == 0 || self.internal_port == 0 {
            return Err(invalid_data("UPnP mapping ports must be positive"));
        }
        if self.internal_client.is_unspecified() || self.internal_client.is_multicast() {
            return Err(invalid_data(
                "UPnP internal client must be a unicast IPv4 address",
            ));
        }
        if self.lease_duration.as_secs() > u64::from(u32::MAX) {
            return Err(invalid_data("UPnP lease duration exceeds u32 seconds"));
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct UpnpIgdClient {
    http: reqwest::Client,
    pub service: UpnpService,
}

impl UpnpIgdClient {
    pub async fn from_discovery(
        http: reqwest::Client,
        discovered: &DiscoveredIgd,
    ) -> NatResult<Self> {
        let response = http.get(&discovered.response.location).send().await?;
        if !response.status().is_success() {
            return Err(invalid_data(format!(
                "UPnP description returned HTTP {}",
                response.status()
            ))
            .into());
        }
        if response
            .content_length()
            .is_some_and(|length| length > u64::try_from(MAX_DEVICE_DESCRIPTION_LENGTH).unwrap())
        {
            return Err(invalid_data("UPnP device description exceeds 1 MiB").into());
        }
        let body = response.bytes().await?;
        let service = parse_igd_description(&discovered.response.location, &body)?;
        Ok(Self { http, service })
    }

    pub async fn external_ip_address(&self) -> NatResult<Ipv4Addr> {
        let response = self.soap_action("GetExternalIPAddress", &[]).await?;
        let address = xml_element_text(&response, b"NewExternalIPAddress")?
            .parse::<Ipv4Addr>()
            .map_err(|_| invalid_data("UPnP returned an invalid external IPv4 address"))?;
        Ok(address)
    }

    pub async fn add_port_mapping(&self, mapping: &PortMapping) -> NatResult<()> {
        mapping.validate()?;
        let external_port = mapping.external_port.to_string();
        let internal_port = mapping.internal_port.to_string();
        let internal_client = mapping.internal_client.to_string();
        let lease_duration = mapping.lease_duration.as_secs().to_string();
        self.soap_action(
            "AddPortMapping",
            &[
                ("NewRemoteHost", ""),
                ("NewExternalPort", &external_port),
                ("NewProtocol", mapping.protocol.as_str()),
                ("NewInternalPort", &internal_port),
                ("NewInternalClient", &internal_client),
                ("NewEnabled", "1"),
                ("NewPortMappingDescription", &mapping.description),
                ("NewLeaseDuration", &lease_duration),
            ],
        )
        .await?;
        Ok(())
    }

    pub async fn delete_port_mapping(
        &self,
        external_port: u16,
        protocol: PortMappingProtocol,
    ) -> NatResult<()> {
        if external_port == 0 {
            return Err(invalid_data("UPnP external port must be positive").into());
        }
        let external_port = external_port.to_string();
        self.soap_action(
            "DeletePortMapping",
            &[
                ("NewRemoteHost", ""),
                ("NewExternalPort", &external_port),
                ("NewProtocol", protocol.as_str()),
            ],
        )
        .await?;
        Ok(())
    }

    async fn soap_action(&self, action: &str, arguments: &[(&str, &str)]) -> NatResult<Vec<u8>> {
        let body = soap_envelope(&self.service.service_type, action, arguments);
        let response = self
            .http
            .post(self.service.control_url.clone())
            .header(
                "SOAPACTION",
                format!("\"{}#{action}\"", self.service.service_type),
            )
            .header("CONTENT-TYPE", "text/xml; charset=\"utf-8\"")
            .body(body)
            .send()
            .await?;
        let status = response.status();
        let body = response.bytes().await?;
        if !status.is_success() {
            let detail = xml_element_text(&body, b"errorDescription")
                .unwrap_or_else(|_| format!("HTTP {status}"));
            return Err(invalid_data(format!("UPnP SOAP action {action} failed: {detail}")).into());
        }
        Ok(body.to_vec())
    }
}

pub async fn connect_first_igd(
    http: reqwest::Client,
    devices: &[DiscoveredIgd],
) -> NatResult<UpnpIgdClient> {
    let mut last_error = None;
    for device in devices {
        match UpnpIgdClient::from_discovery(http.clone(), device).await {
            Ok(client) => return Ok(client),
            Err(error) => last_error = Some(error),
        }
    }
    Err(last_error.unwrap_or_else(|| invalid_data("SSDP found no UPnP IGD devices").into()))
}

pub async fn default_ssdp_interface() -> Result<Ipv4Addr, io::Error> {
    let socket = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).await?;
    socket.connect(SSDP_IPV4_ENDPOINT).await?;
    match socket.local_addr()?.ip() {
        std::net::IpAddr::V4(address) if !address.is_unspecified() => Ok(address),
        _ => Err(invalid_data(
            "default SSDP route has no usable IPv4 address",
        )),
    }
}

pub async fn open_bittorrent_upnp_mapping(
    port: u16,
    discovery_wait: Duration,
) -> NatResult<(Ipv4Addr, UpnpMappingLease)> {
    let interface = default_ssdp_interface().await?;
    let devices = discover_igd(interface, 2, discovery_wait).await?;
    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(10))
        .build()?;
    let client = connect_first_igd(http, &devices).await?;
    let external_ip = client.external_ip_address().await?;
    let lease = UpnpMappingLease::open(client, port, interface, Duration::ZERO).await?;
    Ok((external_ip, lease))
}

pub fn default_gateway_ipv4() -> Result<Ipv4Addr, io::Error> {
    #[cfg(target_os = "macos")]
    {
        let output = Command::new("route")
            .args(["-n", "get", "default"])
            .output()?;
        if !output.status.success() {
            return Err(io::Error::other(
                "route failed to report the default gateway",
            ));
        }
        return parse_macos_default_gateway(&String::from_utf8_lossy(&output.stdout));
    }
    #[cfg(target_os = "linux")]
    {
        let routes = std::fs::read_to_string("/proc/net/route")?;
        return parse_linux_default_gateway(&routes);
    }
    #[allow(unreachable_code)]
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "automatic NAT-PMP gateway discovery is unsupported on this OS",
    ))
}

#[cfg(any(target_os = "macos", test))]
fn parse_macos_default_gateway(output: &str) -> Result<Ipv4Addr, io::Error> {
    output
        .lines()
        .find_map(|line| line.trim().strip_prefix("gateway:"))
        .map(str::trim)
        .ok_or_else(|| invalid_data("default route has no IPv4 gateway"))?
        .parse::<Ipv4Addr>()
        .map_err(|_| invalid_data("default route gateway is not IPv4"))
}

#[cfg(any(target_os = "linux", test))]
fn parse_linux_default_gateway(routes: &str) -> Result<Ipv4Addr, io::Error> {
    for line in routes.lines().skip(1) {
        let fields = line.split_whitespace().collect::<Vec<_>>();
        if fields.len() < 4 || fields[1] != "00000000" {
            continue;
        }
        let flags = u16::from_str_radix(fields[3], 16)
            .map_err(|_| invalid_data("Linux route flags are invalid"))?;
        if flags & 0x3 != 0x3 {
            continue;
        }
        let gateway = u32::from_str_radix(fields[2], 16)
            .map_err(|_| invalid_data("Linux route gateway is invalid"))?;
        return Ok(Ipv4Addr::from(gateway.to_le_bytes()));
    }
    Err(invalid_data(
        "Linux route table has no IPv4 default gateway",
    ))
}

pub async fn open_bittorrent_nat_pmp_mapping(port: u16) -> Result<NatPmpMappingLease, io::Error> {
    let interface = default_ssdp_interface().await?;
    let gateway = tokio::task::spawn_blocking(default_gateway_ipv4)
        .await
        .map_err(|error| io::Error::other(format!("default gateway task failed: {error}")))??;
    let client = NatPmpClient::connect_to(
        interface,
        SocketAddrV4::new(gateway, NAT_PMP_PORT),
        Duration::from_millis(250),
        4,
    )
    .await?;
    NatPmpMappingLease::open(client, port).await
}

pub async fn open_bittorrent_pcp_mapping(port: u16) -> Result<PcpMappingLease, io::Error> {
    let interface = default_ssdp_interface().await?;
    let gateway = tokio::task::spawn_blocking(default_gateway_ipv4)
        .await
        .map_err(|error| io::Error::other(format!("default gateway task failed: {error}")))??;
    let client = PcpClient::connect_to(
        interface,
        SocketAddrV4::new(gateway, PCP_PORT),
        Duration::from_millis(500),
        3,
    )
    .await?;
    PcpMappingLease::open(client, port).await
}

pub struct UpnpMappingLease {
    client: UpnpIgdClient,
    mappings: [PortMapping; 2],
}

impl UpnpMappingLease {
    pub async fn open(
        client: UpnpIgdClient,
        port: u16,
        internal_client: Ipv4Addr,
        lease_duration: Duration,
    ) -> NatResult<Self> {
        let mapping = |protocol| PortMapping {
            external_port: port,
            internal_port: port,
            internal_client,
            protocol,
            lease_duration,
            description: "rbittorrent".to_owned(),
        };
        let mappings = [
            mapping(PortMappingProtocol::Tcp),
            mapping(PortMappingProtocol::Udp),
        ];
        client.add_port_mapping(&mappings[0]).await?;
        if let Err(error) = client.add_port_mapping(&mappings[1]).await {
            let _ = client
                .delete_port_mapping(port, PortMappingProtocol::Tcp)
                .await;
            return Err(error);
        }
        Ok(Self { client, mappings })
    }

    pub fn mappings(&self) -> &[PortMapping; 2] {
        &self.mappings
    }

    pub async fn renew(&self) -> NatResult<()> {
        for mapping in &self.mappings {
            self.client.add_port_mapping(mapping).await?;
        }
        Ok(())
    }

    pub async fn close(self) -> NatResult<()> {
        let mut first_error = None;
        for mapping in &self.mappings {
            if let Err(error) = self
                .client
                .delete_port_mapping(mapping.external_port, mapping.protocol)
                .await
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

fn soap_envelope(service_type: &str, action: &str, arguments: &[(&str, &str)]) -> String {
    let mut body = format!(
        "<?xml version=\"1.0\"?>\r\n<s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\" s:encodingStyle=\"http://schemas.xmlsoap.org/soap/encoding/\"><s:Body><u:{action} xmlns:u=\"{service_type}\">"
    );
    for (name, value) in arguments {
        body.push('<');
        body.push_str(name);
        body.push('>');
        body.push_str(&quick_xml::escape::escape(*value));
        body.push_str("</");
        body.push_str(name);
        body.push('>');
    }
    body.push_str(&format!("</u:{action}></s:Body></s:Envelope>"));
    body
}

fn xml_element_text(xml: &[u8], wanted: &[u8]) -> Result<String, io::Error> {
    let wanted = std::str::from_utf8(wanted)
        .map_err(|_| invalid_data("UPnP XML element name must be UTF-8"))?;
    let mut reader = Reader::from_reader(xml);
    reader.config_mut().trim_text(true);
    let mut buffer = Vec::new();
    let mut matches = false;
    loop {
        match reader.read_event_into(&mut buffer) {
            Ok(Event::Start(start)) => matches = start.local_name().as_ref() == wanted,
            Ok(Event::Text(text)) if matches => {
                let decoded = text.xml10_content();
                return quick_xml::escape::unescape(&decoded)
                    .map(|value| value.into_owned())
                    .map_err(|_| invalid_data("UPnP SOAP response contains invalid XML escape"));
            }
            Ok(Event::Eof) => break,
            Ok(_) => {}
            Err(_) => return Err(invalid_data("invalid UPnP SOAP response XML")),
        }
        buffer.clear();
    }
    Err(invalid_data(format!(
        "UPnP SOAP response is missing {}",
        wanted
    )))
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct SsdpSearchResponse {
    pub location: String,
    pub search_target: Option<Vec<u8>>,
    pub unique_service_name: Option<Vec<u8>>,
}

impl SsdpSearchResponse {
    pub fn decode(encoded: &[u8]) -> Result<Self, io::Error> {
        if encoded.len() > SSDP_MAX_RESPONSE_LENGTH {
            return Err(invalid_data("SSDP response exceeds 64 KiB"));
        }
        let lines = crlf_lines(encoded)?;
        let Some(status_line) = lines.first() else {
            return Err(invalid_data("SSDP response is empty"));
        };
        if !status_line.eq_ignore_ascii_case(b"HTTP/1.1 200 OK") {
            return Err(invalid_data("SSDP response status must be HTTP/1.1 200 OK"));
        }

        let mut location = None;
        let mut search_target = None;
        let mut unique_service_name = None;
        for line in &lines[1..] {
            if line.is_empty() {
                continue;
            }
            let Some(colon) = line.iter().position(|byte| *byte == b':') else {
                return Err(invalid_data("SSDP header must contain a colon"));
            };
            let name = &line[..colon];
            let value = trim_ascii_whitespace(&line[colon + 1..]);
            if name.eq_ignore_ascii_case(b"location") {
                let text = std::str::from_utf8(value)
                    .map_err(|_| invalid_data("SSDP LOCATION must be UTF-8"))?;
                let parsed = url::Url::parse(text)
                    .map_err(|_| invalid_data("SSDP LOCATION must be an absolute URL"))?;
                if parsed.scheme() != "http" && parsed.scheme() != "https" {
                    return Err(invalid_data("SSDP LOCATION must use HTTP or HTTPS"));
                }
                set_once(&mut location, text.to_owned(), "LOCATION")?;
            } else if name.eq_ignore_ascii_case(b"st") {
                set_once(&mut search_target, value.to_vec(), "ST")?;
            } else if name.eq_ignore_ascii_case(b"usn") {
                set_once(&mut unique_service_name, value.to_vec(), "USN")?;
            }
        }

        Ok(Self {
            location: location.ok_or_else(|| invalid_data("SSDP LOCATION header is missing"))?,
            search_target,
            unique_service_name,
        })
    }
}

fn crlf_lines(encoded: &[u8]) -> Result<Vec<&[u8]>, io::Error> {
    let Some(header_end) = encoded.windows(4).position(|bytes| bytes == b"\r\n\r\n") else {
        return Err(invalid_data("SSDP headers must end with CRLF CRLF"));
    };
    Ok(encoded[..header_end + 2]
        .split(|byte| *byte == b'\n')
        .map(|line| line.strip_suffix(b"\r").unwrap_or(line))
        .collect())
}

fn trim_ascii_whitespace(mut value: &[u8]) -> &[u8] {
    while value.first().is_some_and(u8::is_ascii_whitespace) {
        value = &value[1..];
    }
    while value.last().is_some_and(u8::is_ascii_whitespace) {
        value = &value[..value.len() - 1];
    }
    value
}

fn set_once<T>(slot: &mut Option<T>, value: T, name: &str) -> Result<(), io::Error> {
    if slot.replace(value).is_some() {
        return Err(invalid_data(format!("duplicate SSDP {name} header")));
    }
    Ok(())
}

fn invalid_data(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn igd_search_has_required_ssdp_fields() {
        let encoded = encode_igd_search(2).unwrap();
        assert_eq!(
            encoded,
            b"M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: \"ssdp:discover\"\r\nMX: 2\r\nST: urn:schemas-upnp-org:device:InternetGatewayDevice:1\r\nUSER-AGENT: rbittorrent/0.1 UPnP/1.1 rbittorrent/0.1\r\n\r\n"
        );
    }

    #[test]
    fn igd_search_rejects_out_of_range_mx() {
        let error = encode_igd_search(0).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn response_decodes_case_insensitive_headers_and_preserves_raw_identity() {
        let decoded = SsdpSearchResponse::decode(
            b"HTTP/1.1 200 OK\r\nLocation: http://192.0.2.1:5000/root.xml\r\nst: urn:schemas-upnp-org:device:InternetGatewayDevice:1\r\nUSN: uuid:\xffgateway\r\nCACHE-CONTROL: max-age=120\r\n\r\n",
        )
        .unwrap();

        assert_eq!(decoded.location, "http://192.0.2.1:5000/root.xml");
        assert_eq!(
            decoded.search_target.as_deref(),
            Some(IGD_DEVICE_TYPE_V1.as_bytes())
        );
        assert_eq!(
            decoded.unique_service_name.as_deref(),
            Some(&b"uuid:\xffgateway"[..])
        );
    }

    #[test]
    fn response_rejects_missing_location() {
        let error = SsdpSearchResponse::decode(
            b"HTTP/1.1 200 OK\r\nST: urn:schemas-upnp-org:device:InternetGatewayDevice:1\r\n\r\n",
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("LOCATION"));
    }

    #[test]
    fn response_rejects_non_success_status() {
        let error = SsdpSearchResponse::decode(
            b"HTTP/1.1 404 Not Found\r\nLOCATION: http://192.0.2.1/root.xml\r\n\r\n",
        )
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn response_ignores_optional_body_after_header_terminator() {
        let decoded = SsdpSearchResponse::decode(
            b"HTTP/1.1 200 OK\r\nLOCATION: http://192.0.2.1/root.xml\r\n\r\nignored body",
        )
        .unwrap();
        assert_eq!(decoded.location, "http://192.0.2.1/root.xml");
    }

    #[tokio::test]
    async fn discovery_resends_ignores_malformed_and_deduplicates_location() {
        let server = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let client = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let server_address = server.local_addr().unwrap();
        let responder = tokio::spawn(async move {
            let mut request = [0; 1024];
            let (_, client_address) = server.recv_from(&mut request).await.unwrap();
            server.send_to(b"malformed", client_address).await.unwrap();
            let response = b"HTTP/1.1 200 OK\r\nLOCATION: http://127.0.0.1/root.xml\r\n\r\n";
            server.send_to(response, client_address).await.unwrap();
            server.send_to(response, client_address).await.unwrap();
            let (_, resent_from) = server.recv_from(&mut request).await.unwrap();
            assert_eq!(resent_from, client_address);
        });

        let devices = discover_igd_on(&client, server_address, 1, Duration::from_millis(100))
            .await
            .unwrap();
        responder.await.unwrap();
        assert_eq!(devices.len(), 1);
        assert_eq!(devices[0].source, server_address);
        assert_eq!(devices[0].response.location, "http://127.0.0.1/root.xml");
    }

    #[test]
    fn description_prefers_wan_ip_v2_and_resolves_relative_control_url() {
        let xml = br#"<?xml version="1.0"?>
            <root xmlns="urn:schemas-upnp-org:device-1-0">
              <URLBase>http://192.0.2.1:5431/base/</URLBase>
              <device><serviceList>
                <service><serviceType>urn:schemas-upnp-org:service:WANPPPConnection:1</serviceType><controlURL>/ppp</controlURL></service>
                <service><serviceType>urn:schemas-upnp-org:service:WANIPConnection:2</serviceType><controlURL>ip/control</controlURL></service>
              </serviceList></device>
            </root>"#;
        let service = parse_igd_description("http://192.0.2.1/root.xml", xml).unwrap();
        assert_eq!(service.service_type, WAN_IP_CONNECTION_V2);
        assert_eq!(
            service.control_url.as_str(),
            "http://192.0.2.1:5431/base/ip/control"
        );
    }

    #[test]
    fn description_rejects_missing_supported_wan_service() {
        let error = parse_igd_description(
            "http://192.0.2.1/root.xml",
            br#"<root><service><serviceType>urn:vendor:Other:1</serviceType><controlURL>/control</controlURL></service></root>"#,
        )
        .unwrap_err();
        assert!(error.to_string().contains("no supported WAN"));
    }

    #[test]
    fn soap_envelope_escapes_mapping_description() {
        let body = soap_envelope(
            WAN_IP_CONNECTION_V1,
            "AddPortMapping",
            &[("NewPortMappingDescription", "rbittorrent <tcp>&udp")],
        );
        assert!(body.contains("rbittorrent &lt;tcp&gt;&amp;udp"));
        assert!(body.contains("<u:AddPortMapping"));
    }

    #[test]
    fn mapping_rejects_zero_port() {
        let mapping = PortMapping {
            external_port: 0,
            internal_port: 6881,
            internal_client: Ipv4Addr::LOCALHOST,
            protocol: PortMappingProtocol::Tcp,
            lease_duration: Duration::from_secs(3600),
            description: "rbittorrent".to_owned(),
        };
        assert_eq!(
            mapping.validate().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn nat_pmp_requests_encode_exact_network_byte_order_layout() {
        assert_eq!(NatPmpRequest::ExternalAddress.encode().unwrap(), [0, 0]);
        assert_eq!(
            NatPmpRequest::Map {
                protocol: PortMappingProtocol::Tcp,
                internal_port: 0x1234,
                suggested_external_port: 0xabcd,
                lifetime_seconds: 0x0102_0304,
            }
            .encode()
            .unwrap(),
            [0, 2, 0, 0, 0x12, 0x34, 0xab, 0xcd, 1, 2, 3, 4]
        );
    }

    #[test]
    fn nat_pmp_mapping_request_rejects_zero_internal_port() {
        let error = NatPmpRequest::Map {
            protocol: PortMappingProtocol::Udp,
            internal_port: 0,
            suggested_external_port: 0,
            lifetime_seconds: 7200,
        }
        .encode()
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn nat_pmp_responses_decode_address_mapping_and_result_code() {
        assert_eq!(
            NatPmpResponse::decode(&[0, 128, 0, 0, 0, 0, 0, 9, 198, 51, 100, 8]).unwrap(),
            NatPmpResponse::ExternalAddress {
                result_code: 0,
                epoch_seconds: 9,
                external_address: Ipv4Addr::new(198, 51, 100, 8),
            }
        );
        assert_eq!(
            NatPmpResponse::decode(&[
                0, 129, 0, 2, 0, 0, 0, 10, 0x1a, 0xe1, 0x9c, 0x40, 0, 0, 0x1c, 0x20,
            ])
            .unwrap(),
            NatPmpResponse::Map {
                protocol: PortMappingProtocol::Udp,
                result_code: 2,
                epoch_seconds: 10,
                internal_port: 6881,
                external_port: 40000,
                lifetime_seconds: 7200,
            }
        );
    }

    #[test]
    fn nat_pmp_response_rejects_wrong_version_opcode_and_length() {
        assert!(NatPmpResponse::decode(&[1, 128, 0, 0, 0, 0, 0, 0, 1, 2, 3, 4]).is_err());
        assert!(NatPmpResponse::decode(&[0, 131, 0, 0, 0, 0, 0, 0]).is_err());
        assert!(NatPmpResponse::decode(&[0, 130, 0, 0, 0, 0, 0, 0]).is_err());
    }

    fn nat_pmp_success_response(request: &[u8], epoch: u32) -> Vec<u8> {
        match request[1] {
            0 => {
                let mut response = vec![0, 128, 0, 0];
                response.extend_from_slice(&epoch.to_be_bytes());
                response.extend_from_slice(&[198, 51, 100, 9]);
                response
            }
            opcode @ (1 | 2) => {
                let internal_port = &request[4..6];
                let suggested = u16::from_be_bytes([request[6], request[7]]);
                let lifetime = u32::from_be_bytes(request[8..12].try_into().unwrap());
                let external_port = if lifetime == 0 { 0 } else { suggested };
                let mut response = vec![0, 128 + opcode, 0, 0];
                response.extend_from_slice(&epoch.to_be_bytes());
                response.extend_from_slice(internal_port);
                response.extend_from_slice(&external_port.to_be_bytes());
                response.extend_from_slice(&lifetime.to_be_bytes());
                response
            }
            _ => unreachable!(),
        }
    }

    #[tokio::test]
    async fn nat_pmp_udp_lifecycle_retries_maps_renews_and_deletes() {
        let gateway = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let gateway_address = match gateway.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let server = tokio::spawn(async move {
            let mut packet = [0_u8; 32];
            let mut requests = Vec::new();
            for request_index in 0..8 {
                let (length, source) = gateway.recv_from(&mut packet).await.unwrap();
                requests.push(packet[..length].to_vec());
                if request_index == 0 {
                    continue;
                }
                let response = nat_pmp_success_response(&packet[..length], request_index);
                gateway.send_to(&response, source).await.unwrap();
            }
            requests
        });

        let client = NatPmpClient::connect_to(
            Ipv4Addr::LOCALHOST,
            gateway_address,
            Duration::from_millis(10),
            3,
        )
        .await
        .unwrap();
        let mut lease = NatPmpMappingLease::open(client, 6881).await.unwrap();
        assert_eq!(lease.external_address, Ipv4Addr::new(198, 51, 100, 9));
        assert_eq!(lease.external_port(), 6881);
        assert_eq!(lease.renewal_interval(), Duration::from_secs(3600));
        lease.renew().await.unwrap();
        lease.close().await.unwrap();

        let requests = server.await.unwrap();
        assert_eq!(&requests[0], &[0, 0]);
        assert_eq!(&requests[1], &[0, 0]);
        assert_eq!(requests[2][1], 2);
        assert_eq!(requests[3][1], 1);
        assert_eq!(
            u32::from_be_bytes(requests[6][8..12].try_into().unwrap()),
            0
        );
        assert_eq!(
            u32::from_be_bytes(requests[7][8..12].try_into().unwrap()),
            0
        );
    }

    #[tokio::test]
    async fn nat_pmp_result_code_is_reported_without_retrying() {
        let gateway = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let gateway_address = match gateway.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let server = tokio::spawn(async move {
            let mut request = [0; 16];
            let (_, source) = gateway.recv_from(&mut request).await.unwrap();
            gateway
                .send_to(&[0, 128, 0, 2, 0, 0, 0, 1, 0, 0, 0, 0], source)
                .await
                .unwrap();
        });
        let client = NatPmpClient::connect_to(
            Ipv4Addr::LOCALHOST,
            gateway_address,
            Duration::from_millis(10),
            3,
        )
        .await
        .unwrap();
        let error = client.external_address().await.unwrap_err();
        assert!(error.to_string().contains("not authorized"));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn nat_pmp_deletion_rejects_nonzero_port_or_lifetime_response() {
        let gateway = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let gateway_address = match gateway.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let server = tokio::spawn(async move {
            let mut request = [0; 16];
            let (_, source) = gateway.recv_from(&mut request).await.unwrap();
            let response = [0, 130, 0, 0, 0, 0, 0, 1, 0x1a, 0xe1, 0x1a, 0xe1, 0, 0, 0, 1];
            gateway.send_to(&response, source).await.unwrap();
        });
        let client = NatPmpClient::connect_to(
            Ipv4Addr::LOCALHOST,
            gateway_address,
            Duration::from_millis(10),
            1,
        )
        .await
        .unwrap();
        let error = client
            .map(PortMappingProtocol::Tcp, 6881, 0, Duration::ZERO)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("deletion response"));
        server.await.unwrap();
    }

    #[test]
    fn pcp_map_request_encodes_exact_rfc_layout() {
        let request = PcpMapRequest {
            lifetime_seconds: 0x0102_0304,
            client_address: Ipv4Addr::new(192, 0, 2, 7),
            nonce: [0x11; 12],
            protocol: PortMappingProtocol::Tcp,
            internal_port: 0x1ae1,
            suggested_external_port: 0x9c40,
            suggested_external_address: Ipv4Addr::new(198, 51, 100, 9),
        }
        .encode()
        .unwrap();
        assert_eq!(&request[..8], &[2, 1, 0, 0, 1, 2, 3, 4]);
        assert_eq!(
            &request[8..24],
            &pcp_ipv4_address(Ipv4Addr::new(192, 0, 2, 7))
        );
        assert_eq!(&request[24..36], &[0x11; 12]);
        assert_eq!(&request[36..44], &[6, 0, 0, 0, 0x1a, 0xe1, 0x9c, 0x40]);
        assert_eq!(
            &request[44..],
            &pcp_ipv4_address(Ipv4Addr::new(198, 51, 100, 9))
        );
    }

    fn pcp_success_response(request: &[u8], epoch: u32) -> Vec<u8> {
        let lifetime = u32::from_be_bytes(request[4..8].try_into().unwrap());
        let mut response = vec![2, 0x81, 0, 0];
        response.extend_from_slice(&lifetime.to_be_bytes());
        response.extend_from_slice(&epoch.to_be_bytes());
        response.extend_from_slice(&[0; 12]);
        response.extend_from_slice(&request[24..42]);
        let suggested_port = u16::from_be_bytes(request[42..44].try_into().unwrap());
        response.extend_from_slice(&suggested_port.to_be_bytes());
        let address = if lifetime == 0 {
            [0; 16]
        } else if request[44..60].iter().all(|byte| *byte == 0) {
            pcp_ipv4_address(Ipv4Addr::new(198, 51, 100, 10))
        } else {
            request[44..60].try_into().unwrap()
        };
        response.extend_from_slice(&address);
        response
    }

    #[test]
    fn pcp_map_response_decodes_success_and_full_map_error() {
        let request = PcpMapRequest {
            lifetime_seconds: 7200,
            client_address: Ipv4Addr::LOCALHOST,
            nonce: [7; 12],
            protocol: PortMappingProtocol::Udp,
            internal_port: 6881,
            suggested_external_port: 40000,
            suggested_external_address: Ipv4Addr::new(198, 51, 100, 10),
        }
        .encode()
        .unwrap();
        let response = PcpMapResponse::decode(&pcp_success_response(&request, 55)).unwrap();
        assert_eq!(response.nonce, Some([7; 12]));
        assert_eq!(response.protocol, Some(PortMappingProtocol::Udp));
        assert_eq!(response.external_port, Some(40000));
        assert_eq!(
            response.external_address,
            Some(Ipv4Addr::new(198, 51, 100, 10))
        );

        let mut error = pcp_success_response(&request, 9);
        error[3] = 2;
        let response = PcpMapResponse::decode(&error).unwrap();
        assert_eq!(response.result_code, 2);
        assert_eq!(response.nonce, Some([7; 12]));
    }

    #[test]
    fn pcp_response_ignores_reserved_fields_and_rejects_native_ipv4_and_short_map() {
        let mut reserved = vec![2, 0x81, 1, 2];
        reserved.extend_from_slice(&[0; 56]);
        reserved[36] = 6;
        assert!(PcpMapResponse::decode(&reserved).is_ok());

        let mut short_success = vec![2, 0x81, 0, 0];
        short_success.extend_from_slice(&[0; 20]);
        assert!(PcpMapResponse::decode(&short_success).is_err());

        assert!(
            decode_pcp_ipv4_address(&[198, 51, 100, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0])
                .is_err()
        );
    }

    #[tokio::test]
    async fn pcp_udp_lifecycle_retries_maps_renews_and_deletes_with_same_nonces() {
        let gateway = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let gateway_address = match gateway.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let server = tokio::spawn(async move {
            let mut packet = [0_u8; PCP_MAP_LENGTH];
            let mut requests = Vec::new();
            for index in 0..7 {
                let (length, source) = gateway.recv_from(&mut packet).await.unwrap();
                requests.push(packet[..length].to_vec());
                if index == 0 {
                    continue;
                }
                let response = pcp_success_response(&packet[..length], index);
                gateway.send_to(&response, source).await.unwrap();
            }
            requests
        });
        let client = PcpClient::connect_to(
            Ipv4Addr::LOCALHOST,
            gateway_address,
            Duration::from_millis(10),
            3,
        )
        .await
        .unwrap();
        let mut lease = PcpMappingLease::open(client, 6881).await.unwrap();
        assert_eq!(lease.external_address(), Ipv4Addr::new(198, 51, 100, 10));
        assert_eq!(lease.external_port(), 6881);
        assert!(
            (Duration::from_secs(3600)..=Duration::from_secs(4500))
                .contains(&lease.renewal_interval())
        );
        lease.renew().await.unwrap();
        lease.close().await.unwrap();

        let requests = server.await.unwrap();
        assert_eq!(
            requests.iter().map(Vec::len).collect::<Vec<_>>(),
            vec![60; 7]
        );
        assert_eq!(&requests[1][24..36], &requests[3][24..36]);
        assert_eq!(&requests[1][24..36], &requests[5][24..36]);
        assert_eq!(&requests[2][24..36], &requests[4][24..36]);
        assert_eq!(&requests[2][24..36], &requests[6][24..36]);
        assert_eq!(u32::from_be_bytes(requests[5][4..8].try_into().unwrap()), 0);
        assert_eq!(u32::from_be_bytes(requests[6][4..8].try_into().unwrap()), 0);
    }

    #[tokio::test]
    async fn pcp_result_code_is_reported_without_retrying() {
        let gateway = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let gateway_address = match gateway.local_addr().unwrap() {
            SocketAddr::V4(address) => address,
            SocketAddr::V6(_) => unreachable!(),
        };
        let server = tokio::spawn(async move {
            let mut request = [0; PCP_MAP_LENGTH];
            let (_, source) = gateway.recv_from(&mut request).await.unwrap();
            let mut response = pcp_success_response(&request, 1);
            response[3] = 12;
            gateway.send_to(&response, source).await.unwrap();
        });
        let client = PcpClient::connect_to(
            Ipv4Addr::LOCALHOST,
            gateway_address,
            Duration::from_millis(10),
            3,
        )
        .await
        .unwrap();
        let error = client
            .map(
                PortMappingProtocol::Tcp,
                6881,
                6881,
                Ipv4Addr::UNSPECIFIED,
                [1; 12],
                Duration::from_secs(60),
            )
            .await
            .unwrap_err();
        assert!(error.to_string().contains("address mismatch"));
        server.await.unwrap();
    }

    #[test]
    fn nat_pmp_default_gateway_parsers_handle_macos_and_linux_layouts() {
        assert_eq!(
            parse_macos_default_gateway(
                "   route to: default\ndestination: default\n    gateway: 192.0.2.1\n  interface: en0\n",
            )
            .unwrap(),
            Ipv4Addr::new(192, 0, 2, 1)
        );
        assert_eq!(
            parse_linux_default_gateway(
                "Iface Destination Gateway Flags RefCnt Use Metric Mask MTU Window IRTT\neth0 00000000 010200C0 0003 0 0 100 00000000 0 0 0\n",
            )
            .unwrap(),
            Ipv4Addr::new(192, 0, 2, 1)
        );
        assert!(parse_macos_default_gateway("gateway: fe80::1").is_err());
        assert!(parse_linux_default_gateway("Iface Destination Gateway Flags\n").is_err());
    }

    async fn read_http_request(stream: &mut tokio::net::TcpStream) -> Vec<u8> {
        let mut request = Vec::new();
        let mut buffer = [0; 2048];
        let header_end = loop {
            let length = stream.read(&mut buffer).await.unwrap();
            assert_ne!(length, 0, "HTTP request ended before headers");
            request.extend_from_slice(&buffer[..length]);
            if let Some(position) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                break position + 4;
            }
        };
        let headers = String::from_utf8_lossy(&request[..header_end]);
        let content_length = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().unwrap())
            })
            .unwrap_or(0);
        while request.len() < header_end + content_length {
            let length = stream.read(&mut buffer).await.unwrap();
            assert_ne!(length, 0, "HTTP request ended before body");
            request.extend_from_slice(&buffer[..length]);
        }
        request
    }

    async fn write_http_response(stream: &mut tokio::net::TcpStream, body: &str) {
        write_http_status(stream, "200 OK", body).await;
    }

    async fn write_http_status(stream: &mut tokio::net::TcpStream, status: &str, body: &str) {
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\nContent-Type: text/xml\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
    }

    #[tokio::test]
    async fn real_http_soap_mapping_lifecycle_covers_tcp_and_udp() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut actions = Vec::new();
            for request_index in 0..8 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let request = read_http_request(&mut stream).await;
                let request_text = String::from_utf8_lossy(&request);
                if request_index == 0 {
                    assert!(request_text.starts_with("GET /root.xml HTTP/1.1"));
                    let description = format!(
                        "<root><device><serviceList><service><serviceType>{WAN_IP_CONNECTION_V1}</serviceType><controlURL>/control</controlURL></service></serviceList></device></root>"
                    );
                    write_http_response(&mut stream, &description).await;
                    continue;
                }
                assert!(request_text.starts_with("POST /control HTTP/1.1"));
                let action = [
                    "GetExternalIPAddress",
                    "AddPortMapping",
                    "AddPortMapping",
                    "AddPortMapping",
                    "AddPortMapping",
                    "DeletePortMapping",
                    "DeletePortMapping",
                ][request_index - 1];
                assert!(request_text.contains(&format!("#{action}")));
                actions.push(request_text.into_owned());
                let body = if action == "GetExternalIPAddress" {
                    "<s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\"><s:Body><u:GetExternalIPAddressResponse xmlns:u=\"urn:test\"><NewExternalIPAddress>198.51.100.7</NewExternalIPAddress></u:GetExternalIPAddressResponse></s:Body></s:Envelope>"
                } else {
                    "<s:Envelope xmlns:s=\"http://schemas.xmlsoap.org/soap/envelope/\"><s:Body/></s:Envelope>"
                };
                write_http_response(&mut stream, body).await;
            }
            actions
        });

        let discovered = DiscoveredIgd {
            source: address,
            response: SsdpSearchResponse {
                location: format!("http://{address}/root.xml"),
                search_target: None,
                unique_service_name: None,
            },
        };
        let client = UpnpIgdClient::from_discovery(reqwest::Client::new(), &discovered)
            .await
            .unwrap();
        assert_eq!(
            client.external_ip_address().await.unwrap(),
            Ipv4Addr::new(198, 51, 100, 7)
        );
        let lease =
            UpnpMappingLease::open(client, 6881, Ipv4Addr::LOCALHOST, Duration::from_secs(3600))
                .await
                .unwrap();
        lease.renew().await.unwrap();
        lease.close().await.unwrap();

        let actions = server.await.unwrap();
        assert!(actions[1].contains("<NewProtocol>TCP</NewProtocol>"));
        assert!(actions[2].contains("<NewProtocol>UDP</NewProtocol>"));
        assert!(actions[1].contains("<NewInternalPort>6881</NewInternalPort>"));
        assert!(actions[1].contains("<NewLeaseDuration>3600</NewLeaseDuration>"));
        assert!(actions[5].contains("<NewProtocol>TCP</NewProtocol>"));
        assert!(actions[6].contains("<NewProtocol>UDP</NewProtocol>"));
    }

    #[tokio::test]
    async fn udp_mapping_failure_rolls_back_tcp_mapping() {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            for request_index in 0..4 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let request = read_http_request(&mut stream).await;
                let text = String::from_utf8_lossy(&request).into_owned();
                requests.push(text);
                match request_index {
                    0 => {
                        let description = format!(
                            "<root><service><serviceType>{WAN_IP_CONNECTION_V1}</serviceType><controlURL>/control</controlURL></service></root>"
                        );
                        write_http_response(&mut stream, &description).await;
                    }
                    2 => {
                        write_http_status(
                            &mut stream,
                            "500 Internal Server Error",
                            "<s:Fault><detail><UPnPError><errorDescription>ConflictInMappingEntry</errorDescription></UPnPError></detail></s:Fault>",
                        )
                        .await;
                    }
                    _ => write_http_response(&mut stream, "<s:Envelope/>").await,
                }
            }
            requests
        });
        let discovered = DiscoveredIgd {
            source: address,
            response: SsdpSearchResponse {
                location: format!("http://{address}/root.xml"),
                search_target: None,
                unique_service_name: None,
            },
        };
        let client = UpnpIgdClient::from_discovery(reqwest::Client::new(), &discovered)
            .await
            .unwrap();
        let error =
            UpnpMappingLease::open(client, 6881, Ipv4Addr::LOCALHOST, Duration::from_secs(3600))
                .await
                .err()
                .unwrap();
        assert!(error.to_string().contains("ConflictInMappingEntry"));

        let requests = server.await.unwrap();
        assert!(requests[1].contains("<NewProtocol>TCP</NewProtocol>"));
        assert!(requests[2].contains("<NewProtocol>UDP</NewProtocol>"));
        assert!(requests[3].contains("#DeletePortMapping"));
        assert!(requests[3].contains("<NewProtocol>TCP</NewProtocol>"));
    }

    #[tokio::test]
    #[ignore = "requires a UPnP IGD router on the local network"]
    async fn real_router_discovers_maps_tcp_udp_and_deletes_both() {
        let interface = std::env::var("RBITTORRENT_UPNP_INTERFACE")
            .expect("set RBITTORRENT_UPNP_INTERFACE to the LAN IPv4 address")
            .parse::<Ipv4Addr>()
            .expect("RBITTORRENT_UPNP_INTERFACE must be IPv4");
        let tcp = TcpListener::bind((interface, 0)).await.unwrap();
        let port = tcp.local_addr().unwrap().port();
        let _udp = UdpSocket::bind((interface, port)).await.unwrap();

        let devices = discover_igd(interface, 2, Duration::from_secs(4))
            .await
            .unwrap();
        assert!(!devices.is_empty(), "no SSDP IGD response received");
        let client = connect_first_igd(reqwest::Client::new(), &devices)
            .await
            .unwrap();
        let external_ip = client.external_ip_address().await.unwrap();
        assert!(!external_ip.is_unspecified());
        let lease = UpnpMappingLease::open(client, port, interface, Duration::from_secs(120))
            .await
            .unwrap();
        assert_eq!(lease.mappings()[0].external_port, port);
        lease.close().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires a NAT-PMP gateway on the local network"]
    async fn real_gateway_nat_pmp_maps_tcp_udp_and_deletes_both() {
        let interface = default_ssdp_interface().await.unwrap();
        let tcp = TcpListener::bind((interface, 0)).await.unwrap();
        let port = tcp.local_addr().unwrap().port();
        let _udp = UdpSocket::bind((interface, port)).await.unwrap();

        let lease = open_bittorrent_nat_pmp_mapping(port).await.unwrap();
        assert!(!lease.external_address.is_unspecified());
        assert_ne!(lease.external_port(), 0);
        lease.close().await.unwrap();
    }

    #[tokio::test]
    #[ignore = "requires a PCP gateway on the local network"]
    async fn real_gateway_pcp_maps_tcp_udp_and_deletes_both() {
        let interface = default_ssdp_interface().await.unwrap();
        let tcp = TcpListener::bind((interface, 0)).await.unwrap();
        let port = tcp.local_addr().unwrap().port();
        let _udp = UdpSocket::bind((interface, port)).await.unwrap();

        let lease = open_bittorrent_pcp_mapping(port).await.unwrap();
        assert!(!lease.external_address().is_unspecified());
        assert_ne!(lease.external_port(), 0);
        lease.close().await.unwrap();
    }
}
