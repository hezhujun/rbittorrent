use std::collections::{HashMap, HashSet, VecDeque};
use std::error::Error;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

pub type UtpError = Box<dyn Error + Send + Sync + 'static>;

pub const UTP_VERSION: u8 = 1;
pub const UTP_HEADER_LENGTH: usize = 20;
pub const UTP_MIN_PACKET_SIZE: usize = 150;
pub const UTP_BASE_DELAY_WINDOW_MICROSECONDS: u32 = 120_000_000;
pub const UTP_CCONTROL_TARGET_MICROSECONDS: u32 = 100_000;
pub const UTP_MAX_CWND_INCREASE_BYTES_PER_RTT: usize = 3000;
pub const UTP_SESSION_CHANNEL_CAPACITY: usize = 64;
pub const UTP_INCOMING_SYN_CHANNEL_CAPACITY: usize = 64;
pub const UTP_SYN_MAX_RETRANSMISSIONS: u32 = 3;
pub const UTP_DEFAULT_CLOSE_LINGER_MIN_MS: u64 = 500;
pub const UTP_DEFAULT_CLOSE_LINGER_MAX_MS: u64 = 5000;

static UTP_CLOCK_EPOCH: OnceLock<Instant> = OnceLock::new();

fn utp_now_microseconds() -> u32 {
    UTP_CLOCK_EPOCH
        .get_or_init(Instant::now)
        .elapsed()
        .as_micros() as u32
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub enum UtpPacketType {
    Data = 0,
    Fin = 1,
    State = 2,
    Reset = 3,
    Syn = 4,
}

impl TryFrom<u8> for UtpPacketType {
    type Error = UtpError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Data),
            1 => Ok(Self::Fin),
            2 => Ok(Self::State),
            3 => Ok(Self::Reset),
            4 => Ok(Self::Syn),
            _ => Err("unknown uTP packet type".into()),
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct UtpHeader {
    pub packet_type: UtpPacketType,
    pub connection_id: u16,
    pub timestamp_microseconds: u32,
    pub timestamp_difference_microseconds: u32,
    pub wnd_size: u32,
    pub seq_nr: u16,
    pub ack_nr: u16,
}

impl UtpHeader {
    pub fn encode(self) -> [u8; UTP_HEADER_LENGTH] {
        self.encode_with_extension(0)
    }

    fn encode_with_extension(self, extension: u8) -> [u8; UTP_HEADER_LENGTH] {
        let mut bytes = [0_u8; UTP_HEADER_LENGTH];
        bytes[0] = (self.packet_type as u8) << 4 | UTP_VERSION;
        bytes[1] = extension;
        bytes[2..4].copy_from_slice(&self.connection_id.to_be_bytes());
        bytes[4..8].copy_from_slice(&self.timestamp_microseconds.to_be_bytes());
        bytes[8..12].copy_from_slice(&self.timestamp_difference_microseconds.to_be_bytes());
        bytes[12..16].copy_from_slice(&self.wnd_size.to_be_bytes());
        bytes[16..18].copy_from_slice(&self.seq_nr.to_be_bytes());
        bytes[18..20].copy_from_slice(&self.ack_nr.to_be_bytes());
        bytes
    }

    pub fn decode_prefix(packet: &[u8]) -> Result<Self, UtpError> {
        if packet.len() < UTP_HEADER_LENGTH {
            return Err("uTP packet is shorter than the version 1 header".into());
        }
        let packet_type = UtpPacketType::try_from(packet[0] >> 4)?;
        if packet[0] & 0x0f != UTP_VERSION {
            return Err("unsupported uTP version".into());
        }
        Ok(Self {
            packet_type,
            connection_id: u16::from_be_bytes(packet[2..4].try_into()?),
            timestamp_microseconds: u32::from_be_bytes(packet[4..8].try_into()?),
            timestamp_difference_microseconds: u32::from_be_bytes(packet[8..12].try_into()?),
            wnd_size: u32::from_be_bytes(packet[12..16].try_into()?),
            seq_nr: u16::from_be_bytes(packet[16..18].try_into()?),
            ack_nr: u16::from_be_bytes(packet[18..20].try_into()?),
        })
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum UtpExtension {
    SelectiveAck(Vec<u8>),
    Unknown { extension_type: u8, data: Vec<u8> },
}

impl UtpExtension {
    pub fn selective_acknowledged_sequences(&self, ack_nr: u16) -> Result<Vec<u16>, UtpError> {
        let Self::SelectiveAck(bitmask) = self else {
            return Err("uTP extension is not a selective ACK".into());
        };
        self.validate()?;

        let mut sequences = Vec::new();
        for (byte_index, byte) in bitmask.iter().copied().enumerate() {
            for bit_index in 0..8_u8 {
                if byte & (1 << bit_index) != 0 {
                    let offset = u16::try_from(byte_index * 8 + usize::from(bit_index) + 2)?;
                    sequences.push(ack_nr.wrapping_add(offset));
                }
            }
        }
        Ok(sequences)
    }

    fn extension_type(&self) -> u8 {
        match self {
            Self::SelectiveAck(_) => 1,
            Self::Unknown { extension_type, .. } => *extension_type,
        }
    }

    fn data(&self) -> &[u8] {
        match self {
            Self::SelectiveAck(data) | Self::Unknown { data, .. } => data,
        }
    }

    fn validate(&self) -> Result<(), UtpError> {
        if self.extension_type() == 0 {
            return Err("uTP extension type zero terminates the extension chain".into());
        }
        if matches!(self, Self::SelectiveAck(data) if data.len() < 4 || !data.len().is_multiple_of(4))
        {
            return Err(
                "uTP selective ACK length must be a positive multiple of four bytes".into(),
            );
        }
        u8::try_from(self.data().len()).map_err(|_| "uTP extension payload is too long")?;
        Ok(())
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct UtpPacket {
    pub header: UtpHeader,
    pub extensions: Vec<UtpExtension>,
    pub payload: Vec<u8>,
}

impl UtpPacket {
    pub fn encode(&self) -> Result<Vec<u8>, UtpError> {
        for extension in &self.extensions {
            extension.validate()?;
        }
        let first_extension = self
            .extensions
            .first()
            .map(UtpExtension::extension_type)
            .unwrap_or(0);
        let mut packet = self.header.encode_with_extension(first_extension).to_vec();
        for (index, extension) in self.extensions.iter().enumerate() {
            let next_extension = self
                .extensions
                .get(index + 1)
                .map(UtpExtension::extension_type)
                .unwrap_or(0);
            packet.push(next_extension);
            packet.push(u8::try_from(extension.data().len())?);
            packet.extend_from_slice(extension.data());
        }
        packet.extend_from_slice(&self.payload);
        Ok(packet)
    }

    pub fn decode(packet: &[u8]) -> Result<Self, UtpError> {
        let header = UtpHeader::decode_prefix(packet)?;
        let mut extension_type = packet[1];
        let mut cursor = UTP_HEADER_LENGTH;
        let mut extensions = Vec::new();

        while extension_type != 0 {
            let extension_header = packet
                .get(cursor..cursor + 2)
                .ok_or("truncated uTP extension header")?;
            let next_extension = extension_header[0];
            let length = usize::from(extension_header[1]);
            cursor += 2;
            let data = packet
                .get(cursor..cursor + length)
                .ok_or("truncated uTP extension payload")?
                .to_vec();
            cursor += length;

            let extension = match extension_type {
                1 => UtpExtension::SelectiveAck(data),
                extension_type => UtpExtension::Unknown {
                    extension_type,
                    data,
                },
            };
            extension.validate()?;
            extensions.push(extension);
            extension_type = next_extension;
        }

        Ok(Self {
            header,
            extensions,
            payload: packet[cursor..].to_vec(),
        })
    }
}

#[derive(Debug, Clone, Copy, Eq, Hash, PartialEq)]
pub struct UtpRouteKey {
    pub remote: SocketAddr,
    pub connection_id: u16,
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum UtpDatagramRoute {
    Session {
        key: UtpRouteKey,
        packet: UtpPacket,
    },
    IncomingSyn {
        remote: SocketAddr,
        packet: UtpPacket,
    },
    Unmatched {
        remote: SocketAddr,
        packet: UtpPacket,
    },
}

#[derive(Debug, Default)]
pub struct UtpDemux {
    sessions: HashSet<UtpRouteKey>,
}

impl UtpDemux {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, key: UtpRouteKey) -> bool {
        self.sessions.insert(key)
    }

    pub fn unregister(&mut self, key: UtpRouteKey) -> bool {
        self.sessions.remove(&key)
    }

    pub fn route(&self, remote: SocketAddr, datagram: &[u8]) -> Result<UtpDatagramRoute, UtpError> {
        let packet = UtpPacket::decode(datagram)?;
        let key = UtpRouteKey {
            remote,
            connection_id: packet.header.connection_id,
        };
        if self.sessions.contains(&key) {
            return Ok(UtpDatagramRoute::Session { key, packet });
        }
        if packet.header.packet_type == UtpPacketType::Syn {
            return Ok(UtpDatagramRoute::IncomingSyn { remote, packet });
        }
        Ok(UtpDatagramRoute::Unmatched { remote, packet })
    }
}

fn build_unmatched_reset(packet: &UtpPacket, timestamp_microseconds: u32) -> Option<UtpPacket> {
    match packet.header.packet_type {
        UtpPacketType::Data | UtpPacketType::Fin | UtpPacketType::State => {}
        UtpPacketType::Reset | UtpPacketType::Syn => return None,
    }
    Some(UtpPacket {
        header: UtpHeader {
            packet_type: UtpPacketType::Reset,
            connection_id: packet.header.connection_id,
            timestamp_microseconds,
            timestamp_difference_microseconds: 0,
            wnd_size: 0,
            seq_nr: packet.header.ack_nr,
            ack_nr: packet.header.seq_nr,
        },
        extensions: Vec::new(),
        payload: Vec::new(),
    })
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum UtpConnectionPhase {
    SynSent,
    SynReceived,
    Connected,
    FinSent,
    FinReceived,
    Closing,
    Closed,
    Reset,
}

#[derive(Debug, Clone, Eq, PartialEq)]
#[must_use]
pub struct UtpSendBatch {
    packets: Vec<UtpPacket>,
    bytes_queued: usize,
}

impl UtpSendBatch {
    pub fn packets(&self) -> &[UtpPacket] {
        &self.packets
    }

    pub fn bytes_queued(&self) -> usize {
        self.bytes_queued
    }

    pub fn is_empty(&self) -> bool {
        self.packets.is_empty()
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct UtpConnection {
    send_connection_id: u16,
    receive_connection_id: u16,
    next_seq_nr: u16,
    ack_nr: u16,
    phase: UtpConnectionPhase,
    syn_seq_nr: u16,
    in_flight_fin: Option<UtpPacket>,
    eof_pkt: Option<u16>,
    in_flight_data: VecDeque<UtpPacket>,
    out_of_order_data: Vec<UtpPacket>,
    received_payloads: VecDeque<Vec<u8>>,
    last_duplicate_ack_nr: Option<u16>,
    duplicate_ack_count: u8,
    pending_retransmissions: VecDeque<u16>,
    transmission_counts: HashMap<u16, u32>,
    last_cumulative_data_ack_nr: u16,
    rtt_ms: u64,
    rtt_var_ms: u64,
    retransmission_timeout_ms: u64,
    last_activity_microseconds: u32,
    consecutive_timeouts: u32,
    packet_size: usize,
    maximum_packet_size: usize,
    max_window: usize,
    peer_wnd_size: usize,
    reply_microseconds: u32,
    delay_samples: VecDeque<(u32, u32)>,
    base_delay_microseconds: Option<u32>,
    our_delay_microseconds: Option<u32>,
}

impl UtpConnection {
    pub fn initiate(
        receive_connection_id: u16,
        timestamp_microseconds: u32,
        wnd_size: u32,
    ) -> (Self, UtpPacket) {
        let syn_seq_nr = 1;
        let connection = Self {
            send_connection_id: receive_connection_id.wrapping_add(1),
            receive_connection_id,
            next_seq_nr: syn_seq_nr + 1,
            ack_nr: 0,
            phase: UtpConnectionPhase::SynSent,
            syn_seq_nr,
            in_flight_fin: None,
            eof_pkt: None,
            in_flight_data: VecDeque::new(),
            out_of_order_data: Vec::new(),
            received_payloads: VecDeque::new(),
            last_duplicate_ack_nr: None,
            duplicate_ack_count: 0,
            pending_retransmissions: VecDeque::new(),
            transmission_counts: HashMap::new(),
            last_cumulative_data_ack_nr: syn_seq_nr,
            rtt_ms: 0,
            rtt_var_ms: 0,
            retransmission_timeout_ms: 1000,
            last_activity_microseconds: timestamp_microseconds,
            consecutive_timeouts: 0,
            packet_size: wnd_size as usize,
            maximum_packet_size: wnd_size as usize,
            max_window: wnd_size as usize,
            peer_wnd_size: usize::MAX,
            reply_microseconds: 0,
            delay_samples: VecDeque::new(),
            base_delay_microseconds: None,
            our_delay_microseconds: None,
        };
        let syn = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Syn,
                connection_id: receive_connection_id,
                timestamp_microseconds,
                timestamp_difference_microseconds: 0,
                wnd_size,
                seq_nr: syn_seq_nr,
                ack_nr: 0,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        (connection, syn)
    }

    pub fn accept_syn(
        syn: &UtpPacket,
        initial_seq_nr: u16,
        timestamp_microseconds: u32,
        timestamp_difference_microseconds: u32,
        wnd_size: u32,
    ) -> Result<(Self, UtpPacket), UtpError> {
        if syn.header.packet_type != UtpPacketType::Syn {
            return Err("uTP accept requires an ST_SYN packet".into());
        }
        if !syn.payload.is_empty() {
            return Err("uTP ST_SYN packet must not contain payload".into());
        }

        let connection = Self {
            send_connection_id: syn.header.connection_id,
            receive_connection_id: syn.header.connection_id.wrapping_add(1),
            next_seq_nr: initial_seq_nr.wrapping_add(1),
            ack_nr: syn.header.seq_nr,
            phase: UtpConnectionPhase::SynReceived,
            syn_seq_nr: syn.header.seq_nr,
            in_flight_fin: None,
            eof_pkt: None,
            in_flight_data: VecDeque::new(),
            out_of_order_data: Vec::new(),
            received_payloads: VecDeque::new(),
            last_duplicate_ack_nr: None,
            duplicate_ack_count: 0,
            pending_retransmissions: VecDeque::new(),
            transmission_counts: HashMap::new(),
            last_cumulative_data_ack_nr: initial_seq_nr,
            rtt_ms: 0,
            rtt_var_ms: 0,
            retransmission_timeout_ms: 1000,
            last_activity_microseconds: timestamp_microseconds,
            consecutive_timeouts: 0,
            packet_size: wnd_size as usize,
            maximum_packet_size: wnd_size as usize,
            max_window: wnd_size as usize,
            peer_wnd_size: syn.header.wnd_size as usize,
            reply_microseconds: 0,
            delay_samples: VecDeque::new(),
            base_delay_microseconds: None,
            our_delay_microseconds: None,
        };
        let state = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: connection.send_connection_id,
                timestamp_microseconds,
                timestamp_difference_microseconds,
                wnd_size,
                seq_nr: initial_seq_nr,
                ack_nr: syn.header.seq_nr,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        Ok((connection, state))
    }

    pub fn complete_initiator_handshake(&mut self, state: &UtpPacket) -> Result<(), UtpError> {
        if self.phase != UtpConnectionPhase::SynSent {
            return Err("uTP connection is not waiting for SYN acknowledgement".into());
        }
        if state.header.packet_type != UtpPacketType::State || !state.payload.is_empty() {
            return Err("uTP SYN acknowledgement must be an empty ST_STATE packet".into());
        }
        if state.header.connection_id != self.receive_connection_id {
            return Err("uTP SYN acknowledgement has wrong connection ID".into());
        }
        if state.header.ack_nr != self.syn_seq_nr {
            return Err("uTP SYN acknowledgement has wrong ACK number".into());
        }

        self.ack_nr = state.header.seq_nr;
        self.peer_wnd_size = state.header.wnd_size as usize;
        self.phase = UtpConnectionPhase::Connected;
        Ok(())
    }

    pub fn accept_first_data(&mut self, data: &UtpPacket) -> Result<(), UtpError> {
        if self.phase != UtpConnectionPhase::SynReceived {
            return Err("uTP connection is not waiting for the first DATA packet".into());
        }
        if data.header.packet_type != UtpPacketType::Data || data.payload.is_empty() {
            return Err("uTP first connected packet must be non-empty ST_DATA".into());
        }
        if data.header.connection_id != self.receive_connection_id {
            return Err("uTP first DATA packet has wrong connection ID".into());
        }
        if data.header.seq_nr != self.ack_nr.wrapping_add(1) {
            return Err("uTP first DATA packet has non-consecutive sequence number".into());
        }
        if data.header.ack_nr != self.next_seq_nr.wrapping_sub(1) {
            return Err("uTP first DATA packet has wrong ACK number".into());
        }

        self.ack_nr = data.header.seq_nr;
        self.peer_wnd_size = data.header.wnd_size as usize;
        self.received_payloads.push_back(data.payload.clone());
        self.phase = UtpConnectionPhase::Connected;
        Ok(())
    }

    pub fn queue_bytes(
        &mut self,
        bytes: &[u8],
        timestamp_microseconds: u32,
        timestamp_difference_microseconds: u32,
        wnd_size: u32,
    ) -> Result<UtpSendBatch, UtpError> {
        if self.phase != UtpConnectionPhase::Connected {
            return Err("uTP byte stream requires a connected socket".into());
        }

        let in_flight_bytes = self
            .in_flight_data
            .iter()
            .map(|packet| packet.payload.len())
            .sum::<usize>();
        let available_window = self
            .max_window
            .min(self.peer_wnd_size)
            .saturating_sub(in_flight_bytes);
        let bytes_to_queue = bytes.len().min(available_window);
        if bytes_to_queue == 0 || self.packet_size == 0 {
            return Ok(UtpSendBatch {
                packets: Vec::new(),
                bytes_queued: 0,
            });
        }

        let mut packets = Vec::new();
        let mut bytes_queued = 0;
        while bytes_queued < bytes_to_queue {
            let chunk_end = bytes_queued
                .saturating_add(self.packet_size)
                .min(bytes_to_queue);
            packets.push(self.send_data(
                bytes[bytes_queued..chunk_end].to_vec(),
                timestamp_microseconds,
                timestamp_difference_microseconds,
                wnd_size,
            )?);
            bytes_queued = chunk_end;
        }
        Ok(UtpSendBatch {
            packets,
            bytes_queued,
        })
    }

    pub fn send_data(
        &mut self,
        payload: Vec<u8>,
        timestamp_microseconds: u32,
        timestamp_difference_microseconds: u32,
        wnd_size: u32,
    ) -> Result<UtpPacket, UtpError> {
        if self.phase != UtpConnectionPhase::Connected {
            return Err("uTP DATA requires a connected socket".into());
        }
        if payload.is_empty() {
            return Err("uTP ST_DATA packet must contain payload".into());
        }
        if payload.len() > self.packet_size {
            return Err("uTP DATA payload exceeds current packet size".into());
        }
        let current_window = self
            .in_flight_data
            .iter()
            .map(|packet| packet.payload.len())
            .sum::<usize>();
        if current_window.saturating_add(payload.len()) > self.max_window {
            return Err("uTP DATA would exceed current maximum send window".into());
        }
        if current_window.saturating_add(payload.len()) > self.peer_wnd_size {
            return Err("uTP DATA would exceed peer advertised receive window".into());
        }
        let seq_nr = self.next_seq_nr;
        self.next_seq_nr = self.next_seq_nr.wrapping_add(1);
        let packet = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Data,
                connection_id: self.send_connection_id,
                timestamp_microseconds,
                timestamp_difference_microseconds,
                wnd_size,
                seq_nr,
                ack_nr: self.ack_nr,
            },
            extensions: Vec::new(),
            payload,
        };
        self.in_flight_data.push_back(packet.clone());
        self.transmission_counts.insert(seq_nr, 1);
        self.last_activity_microseconds = timestamp_microseconds;
        Ok(packet)
    }

    pub fn send_fin(
        &mut self,
        timestamp_microseconds: u32,
        timestamp_difference_microseconds: u32,
        wnd_size: u32,
    ) -> Result<UtpPacket, UtpError> {
        if self.phase != UtpConnectionPhase::Connected {
            return Err("uTP FIN requires a connected socket".into());
        }
        let seq_nr = self.next_seq_nr;
        self.next_seq_nr = self.next_seq_nr.wrapping_add(1);
        let fin = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Fin,
                connection_id: self.send_connection_id,
                timestamp_microseconds,
                timestamp_difference_microseconds,
                wnd_size,
                seq_nr,
                ack_nr: self.ack_nr,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        self.in_flight_fin = Some(fin.clone());
        self.transmission_counts.insert(seq_nr, 1);
        self.phase = UtpConnectionPhase::FinSent;
        self.last_activity_microseconds = timestamp_microseconds;
        Ok(fin)
    }

    pub fn accept_fin_and_build_ack(
        &mut self,
        fin: &UtpPacket,
        timestamp_microseconds: u32,
        timestamp_difference_microseconds: u32,
        wnd_size: u32,
    ) -> Result<UtpPacket, UtpError> {
        if fin.header.packet_type != UtpPacketType::Fin {
            return Err("uTP close requires an ST_FIN packet".into());
        }
        if !fin.payload.is_empty() {
            return Err("uTP ST_FIN packet must not contain payload".into());
        }
        if fin.header.connection_id != self.receive_connection_id {
            return Err("uTP FIN packet has wrong connection ID".into());
        }
        let ack_advance = fin
            .header
            .ack_nr
            .wrapping_sub(self.last_cumulative_data_ack_nr);
        let maximum_ack_advance = self
            .next_seq_nr
            .wrapping_sub(1)
            .wrapping_sub(self.last_cumulative_data_ack_nr);
        if ack_advance > maximum_ack_advance {
            return Err("uTP FIN packet has wrong ACK number".into());
        }
        let duplicate_fin = self.eof_pkt == Some(fin.header.seq_nr)
            && matches!(
                self.phase,
                UtpConnectionPhase::FinReceived
                    | UtpConnectionPhase::Closing
                    | UtpConnectionPhase::Closed
            );
        if !matches!(
            self.phase,
            UtpConnectionPhase::Connected | UtpConnectionPhase::FinSent
        ) && !duplicate_fin
        {
            return Err("uTP FIN requires a connected socket".into());
        }
        let local_fin_pending = self.phase == UtpConnectionPhase::FinSent;

        if !duplicate_fin {
            let forward_distance = fin.header.seq_nr.wrapping_sub(self.ack_nr);
            match forward_distance {
                1 => {
                    self.eof_pkt = Some(fin.header.seq_nr);
                    self.ack_nr = fin.header.seq_nr;
                    self.phase = if local_fin_pending {
                        UtpConnectionPhase::Closing
                    } else {
                        UtpConnectionPhase::Closed
                    };
                }
                2..=33 => {
                    if self.out_of_order_data.iter().any(|packet| {
                        packet.header.seq_nr.wrapping_sub(self.ack_nr) > forward_distance
                    }) {
                        return Err("uTP FIN packet precedes already received DATA".into());
                    }
                    self.eof_pkt = Some(fin.header.seq_nr);
                    self.phase = if local_fin_pending {
                        UtpConnectionPhase::Closing
                    } else {
                        UtpConnectionPhase::FinReceived
                    };
                }
                _ => return Err("uTP FIN packet is outside the 32-packet receive window".into()),
            }
        }

        self.peer_wnd_size = fin.header.wnd_size as usize;
        self.observe_packet_timing(fin, timestamp_microseconds);
        self.last_activity_microseconds = timestamp_microseconds;
        self.consecutive_timeouts = 0;
        Ok(UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: self.send_connection_id,
                timestamp_microseconds,
                timestamp_difference_microseconds,
                wnd_size,
                seq_nr: self.next_seq_nr.wrapping_sub(1),
                ack_nr: self.ack_nr,
            },
            extensions: self.selective_ack_extensions(),
            payload: Vec::new(),
        })
    }

    pub fn accept_fin_ack(&mut self, state: &UtpPacket) -> Result<(), UtpError> {
        if !matches!(
            self.phase,
            UtpConnectionPhase::FinSent | UtpConnectionPhase::Closing
        ) {
            return Err("uTP socket is not waiting for a FIN acknowledgement".into());
        }
        let peer_fin_pending = self.phase == UtpConnectionPhase::Closing;
        if state.header.packet_type != UtpPacketType::State || !state.payload.is_empty() {
            return Err("uTP FIN acknowledgement must be an empty ST_STATE packet".into());
        }
        if state.header.connection_id != self.receive_connection_id {
            return Err("uTP FIN acknowledgement has wrong connection ID".into());
        }
        let fin_seq_nr = self.in_flight_fin.as_ref().map(|fin| fin.header.seq_nr);
        if fin_seq_nr != Some(state.header.ack_nr) {
            return Err("uTP FIN acknowledgement has wrong ACK number".into());
        }

        self.ack_nr = state.header.seq_nr;
        self.peer_wnd_size = state.header.wnd_size as usize;
        self.in_flight_data.clear();
        self.pending_retransmissions.clear();
        self.transmission_counts.clear();
        self.last_cumulative_data_ack_nr = fin_seq_nr.expect("validated above").wrapping_sub(1);
        self.in_flight_fin = None;
        self.consecutive_timeouts = 0;
        self.phase = if peer_fin_pending && self.eof_pkt != Some(self.ack_nr) {
            UtpConnectionPhase::FinReceived
        } else {
            UtpConnectionPhase::Closed
        };
        Ok(())
    }

    pub fn send_reset(
        &mut self,
        timestamp_microseconds: u32,
        timestamp_difference_microseconds: u32,
        wnd_size: u32,
    ) -> Result<UtpPacket, UtpError> {
        if matches!(
            self.phase,
            UtpConnectionPhase::Closed | UtpConnectionPhase::Reset
        ) {
            return Err("uTP socket is already terminated".into());
        }
        let reset = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Reset,
                connection_id: self.send_connection_id,
                timestamp_microseconds,
                timestamp_difference_microseconds,
                wnd_size,
                seq_nr: self.next_seq_nr.wrapping_sub(1),
                ack_nr: self.ack_nr,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        self.discard_reliable_state();
        self.last_activity_microseconds = timestamp_microseconds;
        self.phase = UtpConnectionPhase::Reset;
        Ok(reset)
    }

    pub fn accept_reset(
        &mut self,
        reset: &UtpPacket,
        now_microseconds: u32,
    ) -> Result<(), UtpError> {
        if matches!(
            self.phase,
            UtpConnectionPhase::Closed | UtpConnectionPhase::Reset
        ) {
            return Err("uTP socket is already terminated".into());
        }
        if reset.header.packet_type != UtpPacketType::Reset {
            return Err("uTP reset requires an ST_RESET packet".into());
        }
        if !reset.payload.is_empty() {
            return Err("uTP ST_RESET packet must not contain payload".into());
        }
        if reset.header.connection_id != self.receive_connection_id {
            return Err("uTP RESET packet has wrong connection ID".into());
        }

        self.discard_reliable_state();
        self.last_activity_microseconds = now_microseconds;
        self.phase = UtpConnectionPhase::Reset;
        Ok(())
    }

    pub fn accept_data_and_build_ack(
        &mut self,
        data: &UtpPacket,
        timestamp_microseconds: u32,
        timestamp_difference_microseconds: u32,
        wnd_size: u32,
    ) -> Result<UtpPacket, UtpError> {
        if self.phase == UtpConnectionPhase::SynReceived {
            self.accept_first_data(data)?;
        } else {
            if !matches!(
                self.phase,
                UtpConnectionPhase::Connected
                    | UtpConnectionPhase::FinSent
                    | UtpConnectionPhase::FinReceived
                    | UtpConnectionPhase::Closing
            ) {
                return Err("uTP DATA requires a connected socket".into());
            }
            if data.header.packet_type != UtpPacketType::Data || data.payload.is_empty() {
                return Err("uTP connected packet must be non-empty ST_DATA".into());
            }
            if data.header.connection_id != self.receive_connection_id {
                return Err("uTP DATA packet has wrong connection ID".into());
            }
            let forward_distance = data.header.seq_nr.wrapping_sub(self.ack_nr);
            if let Some(eof_pkt) = self.eof_pkt {
                let eof_distance = eof_pkt.wrapping_sub(self.ack_nr);
                if forward_distance >= eof_distance {
                    return Err("uTP DATA packet is at or beyond the recorded FIN".into());
                }
            }
            match forward_distance {
                0 => {}
                1 => {
                    self.ack_nr = data.header.seq_nr;
                    self.received_payloads.push_back(data.payload.clone());
                    while let Some(position) = self
                        .out_of_order_data
                        .iter()
                        .position(|packet| packet.header.seq_nr == self.ack_nr.wrapping_add(1))
                    {
                        let packet = self.out_of_order_data.remove(position);
                        self.ack_nr = packet.header.seq_nr;
                        self.received_payloads.push_back(packet.payload);
                    }
                }
                2..=33 => {
                    if !self
                        .out_of_order_data
                        .iter()
                        .any(|packet| packet.header.seq_nr == data.header.seq_nr)
                    {
                        self.out_of_order_data.push(data.clone());
                    }
                }
                _ => return Err("uTP DATA packet is outside the 32-packet receive window".into()),
            }
            if matches!(
                self.phase,
                UtpConnectionPhase::FinReceived | UtpConnectionPhase::Closing
            ) && self.eof_pkt == Some(self.ack_nr.wrapping_add(1))
            {
                self.ack_nr = self.eof_pkt.expect("checked above");
                if self.in_flight_fin.is_none() {
                    self.phase = UtpConnectionPhase::Closed;
                }
            }
        }
        self.peer_wnd_size = data.header.wnd_size as usize;
        self.observe_packet_timing(data, timestamp_microseconds);

        let extensions = self.selective_ack_extensions();

        let acknowledgement = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: self.send_connection_id,
                timestamp_microseconds,
                timestamp_difference_microseconds,
                wnd_size,
                seq_nr: self.next_seq_nr.wrapping_sub(1),
                ack_nr: self.ack_nr,
            },
            extensions,
            payload: Vec::new(),
        };
        self.last_activity_microseconds = timestamp_microseconds;
        self.consecutive_timeouts = 0;
        Ok(acknowledgement)
    }

    pub fn accept_data_ack(&mut self, state: &UtpPacket) -> Result<(), UtpError> {
        self.accept_data_ack_at(state, None)
    }

    pub fn accept_data_ack_at(
        &mut self,
        state: &UtpPacket,
        now_microseconds: Option<u32>,
    ) -> Result<(), UtpError> {
        if !matches!(
            self.phase,
            UtpConnectionPhase::Connected
                | UtpConnectionPhase::FinSent
                | UtpConnectionPhase::Closing
        ) {
            return Err("uTP DATA acknowledgement requires a connected socket".into());
        }
        if state.header.packet_type != UtpPacketType::State || !state.payload.is_empty() {
            return Err("uTP DATA acknowledgement must be an empty ST_STATE packet".into());
        }
        if state.header.connection_id != self.receive_connection_id {
            return Err("uTP DATA acknowledgement has wrong connection ID".into());
        }
        if self.in_flight_data.is_empty() {
            return Err("uTP socket has no DATA packet waiting for an ACK".into());
        }
        let selectively_acknowledged = state
            .extensions
            .iter()
            .filter_map(|extension| match extension {
                UtpExtension::SelectiveAck(_) => {
                    Some(extension.selective_acknowledged_sequences(state.header.ack_nr))
                }
                UtpExtension::Unknown { .. } => None,
            })
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        let sack_loss = self
            .in_flight_data
            .iter()
            .enumerate()
            .find(|(position, _)| {
                self.in_flight_data
                    .iter()
                    .skip(position + 1)
                    .filter(|packet| selectively_acknowledged.contains(&packet.header.seq_nr))
                    .count()
                    >= 3
            })
            .map(|(_, packet)| packet.header.seq_nr);
        let cumulative_advance = state
            .header
            .ack_nr
            .wrapping_sub(self.last_cumulative_data_ack_nr);
        let maximum_advance = self
            .next_seq_nr
            .wrapping_sub(1)
            .wrapping_sub(self.last_cumulative_data_ack_nr);
        if cumulative_advance > maximum_advance {
            return Err("uTP DATA acknowledgement has wrong ACK number".into());
        }
        let acknowledged_bytes = self
            .in_flight_data
            .iter()
            .filter(|packet| {
                let distance = packet
                    .header
                    .seq_nr
                    .wrapping_sub(self.last_cumulative_data_ack_nr);
                (distance > 0 && distance <= cumulative_advance)
                    || selectively_acknowledged.contains(&packet.header.seq_nr)
            })
            .map(|packet| packet.payload.len())
            .sum::<usize>();
        if let Some(now_microseconds) = now_microseconds {
            let previous_ack_nr = self.last_cumulative_data_ack_nr;
            let samples = self
                .in_flight_data
                .iter()
                .filter(|packet| {
                    let distance = packet.header.seq_nr.wrapping_sub(previous_ack_nr);
                    let cumulatively_acknowledged = distance > 0 && distance <= cumulative_advance;
                    let selectively_acknowledged =
                        selectively_acknowledged.contains(&packet.header.seq_nr);
                    (cumulatively_acknowledged || selectively_acknowledged)
                        && self.transmission_counts.get(&packet.header.seq_nr) == Some(&1)
                })
                .map(|packet| {
                    u64::from(now_microseconds.wrapping_sub(packet.header.timestamp_microseconds))
                        / 1000
                })
                .collect::<Vec<_>>();
            for sample_ms in samples {
                self.update_rtt(sample_ms);
            }
            self.observe_packet_timing(state, now_microseconds);
            self.adjust_max_window(acknowledged_bytes);
        }
        if cumulative_advance > 0 {
            let previous_ack_nr = self.last_cumulative_data_ack_nr;
            self.in_flight_data.retain(|packet| {
                let distance = packet.header.seq_nr.wrapping_sub(previous_ack_nr);
                distance == 0 || distance > cumulative_advance
            });
            self.last_cumulative_data_ack_nr = state.header.ack_nr;
            self.last_duplicate_ack_nr = None;
            self.duplicate_ack_count = 0;
        } else if self.last_duplicate_ack_nr == Some(state.header.ack_nr) {
            self.duplicate_ack_count = self.duplicate_ack_count.saturating_add(1);
        } else {
            self.last_duplicate_ack_nr = Some(state.header.ack_nr);
            self.duplicate_ack_count = 1;
        }

        self.in_flight_data
            .retain(|packet| !selectively_acknowledged.contains(&packet.header.seq_nr));
        let duplicate_ack_loss =
            (self.duplicate_ack_count >= 3).then(|| state.header.ack_nr.wrapping_add(1));
        let mut new_loss_detected = false;
        for sequence in [sack_loss, duplicate_ack_loss].into_iter().flatten() {
            if self
                .in_flight_data
                .iter()
                .any(|packet| packet.header.seq_nr == sequence)
                && !self.pending_retransmissions.contains(&sequence)
            {
                self.pending_retransmissions.push_back(sequence);
                new_loss_detected = true;
            }
        }
        if new_loss_detected {
            self.max_window /= 2;
        }
        self.adjust_packet_size_to_window();
        self.transmission_counts.retain(|sequence, _| {
            self.in_flight_data
                .iter()
                .any(|packet| packet.header.seq_nr == *sequence)
        });

        self.ack_nr = state.header.seq_nr;
        self.peer_wnd_size = state.header.wnd_size as usize;
        if let Some(now_microseconds) = now_microseconds {
            self.last_activity_microseconds = now_microseconds;
            self.consecutive_timeouts = 0;
        }
        Ok(())
    }

    fn update_rtt(&mut self, packet_rtt_ms: u64) {
        let rtt = self.rtt_ms as i128;
        let rtt_var = self.rtt_var_ms as i128;
        let packet_rtt = packet_rtt_ms as i128;
        let delta = rtt - packet_rtt;
        self.rtt_var_ms = (rtt_var + (delta.abs() - rtt_var) / 4).max(0) as u64;
        self.rtt_ms = (rtt + (packet_rtt - rtt) / 8).max(0) as u64;
        self.retransmission_timeout_ms = self
            .rtt_ms
            .saturating_add(self.rtt_var_ms.saturating_mul(4))
            .max(500);
    }

    fn discard_reliable_state(&mut self) {
        self.in_flight_fin = None;
        self.eof_pkt = None;
        self.in_flight_data.clear();
        self.out_of_order_data.clear();
        self.received_payloads.clear();
        self.last_duplicate_ack_nr = None;
        self.duplicate_ack_count = 0;
        self.pending_retransmissions.clear();
        self.transmission_counts.clear();
        self.consecutive_timeouts = 0;
    }

    fn selective_ack_extensions(&self) -> Vec<UtpExtension> {
        let mut selective_ack = [0_u8; 4];
        for sequence in self
            .out_of_order_data
            .iter()
            .map(|packet| packet.header.seq_nr)
            .chain(self.eof_pkt)
        {
            let forward_distance = sequence.wrapping_sub(self.ack_nr);
            if (2..=33).contains(&forward_distance) {
                let bit_index = usize::from(forward_distance - 2);
                selective_ack[bit_index / 8] |= 1 << (bit_index % 8);
            }
        }
        if selective_ack.iter().any(|byte| *byte != 0) {
            vec![UtpExtension::SelectiveAck(selective_ack.to_vec())]
        } else {
            Vec::new()
        }
    }

    pub fn in_flight_data_packets(&self) -> usize {
        self.in_flight_data.len()
    }

    pub fn send_connection_id(&self) -> u16 {
        self.send_connection_id
    }

    pub fn receive_connection_id(&self) -> u16 {
        self.receive_connection_id
    }

    pub fn next_sequence_number(&self) -> u16 {
        self.next_seq_nr
    }

    pub fn acknowledgement_number(&self) -> u16 {
        self.ack_nr
    }

    pub fn phase(&self) -> UtpConnectionPhase {
        self.phase
    }

    pub fn eof_packet_sequence(&self) -> Option<u16> {
        self.eof_pkt
    }

    pub fn in_flight_data_sequences(&self) -> Vec<u16> {
        self.in_flight_data
            .iter()
            .map(|packet| packet.header.seq_nr)
            .collect()
    }

    pub fn take_received_payloads(&mut self) -> Vec<Vec<u8>> {
        self.received_payloads.drain(..).collect()
    }

    pub fn prepare_retransmission(
        &mut self,
        timestamp_microseconds: u32,
        timestamp_difference_microseconds: u32,
        wnd_size: u32,
    ) -> Option<UtpPacket> {
        while let Some(sequence) = self.pending_retransmissions.pop_front() {
            if let Some(packet) = self.prepare_sequence_retransmission(
                sequence,
                timestamp_microseconds,
                timestamp_difference_microseconds,
                wnd_size,
            ) {
                return Some(packet);
            }
        }
        None
    }

    pub fn handle_timeout(
        &mut self,
        now_microseconds: u32,
        timestamp_difference_microseconds: u32,
        wnd_size: u32,
    ) -> Option<UtpPacket> {
        let oldest_data_sequence = self
            .in_flight_data
            .front()
            .map(|packet| packet.header.seq_nr);
        if oldest_data_sequence.is_none() && self.in_flight_fin.is_none() {
            return None;
        }
        let elapsed_ms =
            u64::from(now_microseconds.wrapping_sub(self.last_activity_microseconds)) / 1000;
        if elapsed_ms < self.retransmission_timeout_ms {
            return None;
        }

        self.consecutive_timeouts = self.consecutive_timeouts.saturating_add(1);
        self.retransmission_timeout_ms = self.retransmission_timeout_ms.saturating_mul(2);
        self.packet_size = self.maximum_packet_size.min(UTP_MIN_PACKET_SIZE);
        self.max_window = UTP_MIN_PACKET_SIZE;
        if let Some(oldest_sequence) = oldest_data_sequence {
            self.prepare_sequence_retransmission(
                oldest_sequence,
                now_microseconds,
                timestamp_difference_microseconds,
                wnd_size,
            )
        } else {
            self.prepare_fin_retransmission(
                now_microseconds,
                timestamp_difference_microseconds,
                wnd_size,
            )
        }
    }

    pub fn build_zero_window_probe(
        &mut self,
        timestamp_microseconds: u32,
        timestamp_difference_microseconds: u32,
        wnd_size: u32,
    ) -> Result<UtpPacket, UtpError> {
        if self.phase != UtpConnectionPhase::Connected {
            return Err("uTP zero-window probe requires a connected socket".into());
        }
        if self.peer_wnd_size != 0 {
            return Err("uTP zero-window probe requires peer wnd_size=0".into());
        }
        if !self.in_flight_data.is_empty() {
            return Err("uTP zero-window probe requires no in-flight DATA".into());
        }
        self.last_activity_microseconds = timestamp_microseconds;
        Ok(UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: self.send_connection_id,
                timestamp_microseconds,
                timestamp_difference_microseconds,
                wnd_size,
                seq_nr: self.next_seq_nr.wrapping_sub(1),
                ack_nr: self.ack_nr,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        })
    }

    pub fn accept_zero_window_update(
        &mut self,
        state: &UtpPacket,
        now_microseconds: u32,
    ) -> Result<(), UtpError> {
        if self.phase != UtpConnectionPhase::Connected {
            return Err("uTP zero-window update requires a connected socket".into());
        }
        if state.header.packet_type != UtpPacketType::State || !state.payload.is_empty() {
            return Err("uTP zero-window update must be an empty ST_STATE packet".into());
        }
        if state.header.connection_id != self.receive_connection_id {
            return Err("uTP zero-window update has wrong connection ID".into());
        }
        if state.header.ack_nr != self.last_cumulative_data_ack_nr {
            return Err("uTP zero-window update has wrong ACK number".into());
        }

        self.ack_nr = state.header.seq_nr;
        self.peer_wnd_size = state.header.wnd_size as usize;
        self.observe_packet_timing(state, now_microseconds);
        self.last_activity_microseconds = now_microseconds;
        self.consecutive_timeouts = 0;
        Ok(())
    }

    fn prepare_sequence_retransmission(
        &mut self,
        sequence: u16,
        timestamp_microseconds: u32,
        timestamp_difference_microseconds: u32,
        wnd_size: u32,
    ) -> Option<UtpPacket> {
        let packet = self
            .in_flight_data
            .iter_mut()
            .find(|packet| packet.header.seq_nr == sequence)?;
        packet.header.timestamp_microseconds = timestamp_microseconds;
        packet.header.timestamp_difference_microseconds = timestamp_difference_microseconds;
        packet.header.wnd_size = wnd_size;
        packet.header.ack_nr = self.ack_nr;
        *self.transmission_counts.entry(sequence).or_insert(1) += 1;
        self.last_activity_microseconds = timestamp_microseconds;
        Some(packet.clone())
    }

    fn prepare_fin_retransmission(
        &mut self,
        timestamp_microseconds: u32,
        timestamp_difference_microseconds: u32,
        wnd_size: u32,
    ) -> Option<UtpPacket> {
        let fin = self.in_flight_fin.as_mut()?;
        fin.header.timestamp_microseconds = timestamp_microseconds;
        fin.header.timestamp_difference_microseconds = timestamp_difference_microseconds;
        fin.header.wnd_size = wnd_size;
        fin.header.ack_nr = self.ack_nr;
        *self
            .transmission_counts
            .entry(fin.header.seq_nr)
            .or_insert(1) += 1;
        self.last_activity_microseconds = timestamp_microseconds;
        Some(fin.clone())
    }

    pub fn transmission_count(&self, sequence: u16) -> Option<u32> {
        self.transmission_counts.get(&sequence).copied()
    }

    pub fn rtt_ms(&self) -> u64 {
        self.rtt_ms
    }

    pub fn rtt_var_ms(&self) -> u64 {
        self.rtt_var_ms
    }

    pub fn retransmission_timeout_ms(&self) -> u64 {
        self.retransmission_timeout_ms
    }

    pub fn consecutive_timeouts(&self) -> u32 {
        self.consecutive_timeouts
    }

    pub fn packet_size(&self) -> usize {
        self.packet_size
    }

    pub fn max_window(&self) -> usize {
        self.max_window
    }

    pub fn peer_wnd_size(&self) -> usize {
        self.peer_wnd_size
    }

    pub fn observe_packet_timing(&mut self, packet: &UtpPacket, now_microseconds: u32) {
        self.reply_microseconds =
            now_microseconds.wrapping_sub(packet.header.timestamp_microseconds);
        while self.delay_samples.front().is_some_and(|(observed_at, _)| {
            now_microseconds.wrapping_sub(*observed_at) > UTP_BASE_DELAY_WINDOW_MICROSECONDS
        }) {
            self.delay_samples.pop_front();
        }
        let delay = packet.header.timestamp_difference_microseconds;
        self.delay_samples.push_back((now_microseconds, delay));
        let base_delay = self
            .delay_samples
            .iter()
            .map(|(_, delay)| *delay)
            .min()
            .unwrap_or(delay);
        self.base_delay_microseconds = Some(base_delay);
        self.our_delay_microseconds = Some(delay.saturating_sub(base_delay));
    }

    fn adjust_max_window(&mut self, acknowledged_bytes: usize) {
        let Some(our_delay) = self.our_delay_microseconds else {
            return;
        };
        if acknowledged_bytes == 0 || self.max_window == 0 {
            return;
        }
        let off_target = f64::from(UTP_CCONTROL_TARGET_MICROSECONDS) - f64::from(our_delay);
        let delay_factor = off_target / f64::from(UTP_CCONTROL_TARGET_MICROSECONDS);
        let window_factor = acknowledged_bytes as f64 / self.max_window as f64;
        let scaled_gain = UTP_MAX_CWND_INCREASE_BYTES_PER_RTT as f64 * delay_factor * window_factor;
        self.max_window = (self.max_window as f64 + scaled_gain).max(0.0) as usize;
    }

    fn adjust_packet_size_to_window(&mut self) {
        let minimum_packet_size = self.maximum_packet_size.min(UTP_MIN_PACKET_SIZE);
        self.packet_size = self
            .max_window
            .clamp(minimum_packet_size, self.maximum_packet_size);
    }

    pub fn reply_microseconds(&self) -> u32 {
        self.reply_microseconds
    }

    pub fn base_delay_microseconds(&self) -> Option<u32> {
        self.base_delay_microseconds
    }

    pub fn our_delay_microseconds(&self) -> Option<u32> {
        self.our_delay_microseconds
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct UtpIncomingSyn {
    pub remote: SocketAddr,
    pub packet: UtpPacket,
}

enum UtpListenerCommand {
    Register {
        key: UtpRouteKey,
        registration_id: u64,
        packets: mpsc::Sender<UtpPacket>,
        response: oneshot::Sender<bool>,
    },
    Unregister {
        key: UtpRouteKey,
        response: oneshot::Sender<bool>,
    },
    UnregisterDetached {
        key: UtpRouteKey,
        registration_id: u64,
    },
    Shutdown {
        response: oneshot::Sender<()>,
    },
}

#[derive(Clone)]
pub struct UtpListenerHandle {
    commands: mpsc::Sender<UtpListenerCommand>,
    session_capacity: usize,
    next_registration_id: Arc<AtomicU64>,
}

impl UtpListenerHandle {
    pub async fn register_session(
        &self,
        key: UtpRouteKey,
    ) -> Result<mpsc::Receiver<UtpPacket>, UtpError> {
        self.register_session_with_id(key)
            .await
            .map(|(packets, _)| packets)
    }

    async fn register_session_with_id(
        &self,
        key: UtpRouteKey,
    ) -> Result<(mpsc::Receiver<UtpPacket>, u64), UtpError> {
        let (packets, receiver) = mpsc::channel(self.session_capacity);
        let (response, registered) = oneshot::channel();
        let registration_id = self.next_registration_id.fetch_add(1, Ordering::Relaxed);
        self.commands
            .send(UtpListenerCommand::Register {
                key,
                registration_id,
                packets,
                response,
            })
            .await
            .map_err(|_| "uTP listener has stopped")?;
        if !registered.await.map_err(|_| "uTP listener has stopped")? {
            return Err("uTP session route is already registered".into());
        }
        Ok((receiver, registration_id))
    }

    pub async fn unregister_session(&self, key: UtpRouteKey) -> Result<bool, UtpError> {
        let (response, unregistered) = oneshot::channel();
        self.commands
            .send(UtpListenerCommand::Unregister { key, response })
            .await
            .map_err(|_| "uTP listener has stopped")?;
        Ok(unregistered.await.map_err(|_| "uTP listener has stopped")?)
    }

    pub async fn shutdown(&self) -> Result<(), UtpError> {
        let (response, stopped) = oneshot::channel();
        self.commands
            .send(UtpListenerCommand::Shutdown { response })
            .await
            .map_err(|_| "uTP listener has stopped")?;
        stopped.await.map_err(|_| "uTP listener has stopped")?;
        Ok(())
    }
}

pub fn spawn_utp_listener(
    socket: Arc<UdpSocket>,
) -> (
    UtpListenerHandle,
    mpsc::Receiver<UtpIncomingSyn>,
    JoinHandle<()>,
) {
    spawn_utp_listener_with_capacity(
        socket,
        UTP_SESSION_CHANNEL_CAPACITY,
        UTP_INCOMING_SYN_CHANNEL_CAPACITY,
    )
}

fn spawn_utp_listener_with_capacity(
    socket: Arc<UdpSocket>,
    session_capacity: usize,
    incoming_syn_capacity: usize,
) -> (
    UtpListenerHandle,
    mpsc::Receiver<UtpIncomingSyn>,
    JoinHandle<()>,
) {
    let (commands, mut command_receiver) = mpsc::channel(64);
    let (incoming_syn, incoming_receiver) = mpsc::channel(incoming_syn_capacity);
    let handle = UtpListenerHandle {
        commands,
        session_capacity,
        next_registration_id: Arc::new(AtomicU64::new(0)),
    };
    let task = tokio::spawn(async move {
        let started = Instant::now();
        let mut demux = UtpDemux::new();
        let mut sessions = HashMap::<UtpRouteKey, (u64, mpsc::Sender<UtpPacket>)>::new();
        let mut buffer = [0_u8; u16::MAX as usize];
        loop {
            tokio::select! {
                command = command_receiver.recv() => match command {
                    Some(UtpListenerCommand::Register { key, registration_id, packets, response }) => {
                        let registered = demux.register(key);
                        if registered {
                            sessions.insert(key, (registration_id, packets));
                        }
                        let _ = response.send(registered);
                    }
                    Some(UtpListenerCommand::Unregister { key, response }) => {
                        let unregistered = demux.unregister(key);
                        sessions.remove(&key);
                        let _ = response.send(unregistered);
                    }
                    Some(UtpListenerCommand::UnregisterDetached { key, registration_id }) => {
                        if sessions
                            .get(&key)
                            .is_some_and(|(current_id, _)| *current_id == registration_id)
                        {
                            sessions.remove(&key);
                            demux.unregister(key);
                        }
                    }
                    Some(UtpListenerCommand::Shutdown { response }) => {
                        let _ = response.send(());
                        break;
                    }
                    None => break,
                },
                received = socket.recv_from(&mut buffer) => {
                    let Ok((length, remote)) = received else {
                        break;
                    };
                    let Ok(route) = demux.route(remote, &buffer[..length]) else {
                        continue;
                    };
                    match route {
                        UtpDatagramRoute::Session { key, packet } => {
                            let closed = sessions.get(&key).is_none_or(|(_, session)| {
                                matches!(
                                    session.try_send(packet),
                                    Err(mpsc::error::TrySendError::Closed(_))
                                )
                            });
                            if closed {
                                sessions.remove(&key);
                                demux.unregister(key);
                            }
                        }
                        UtpDatagramRoute::IncomingSyn { remote, packet } => {
                            let _ = incoming_syn.try_send(UtpIncomingSyn { remote, packet });
                        }
                        UtpDatagramRoute::Unmatched { remote, packet } => {
                            if let Some(reset) = build_unmatched_reset(
                                &packet,
                                started.elapsed().as_micros() as u32,
                            ) && let Ok(encoded) = reset.encode()
                            {
                                let _ = socket.try_send_to(&encoded, remote);
                            }
                        }
                    }
                }
            }
        }
    });
    (handle, incoming_receiver, task)
}

pub struct UtpRegisteredSession {
    pub connection: UtpConnection,
    remote: SocketAddr,
    key: UtpRouteKey,
    packets: mpsc::Receiver<UtpPacket>,
    pending_receives: VecDeque<UtpSessionReceive>,
    route_cleanup: Option<UtpSessionRouteCleanup>,
}

struct UtpSessionRouteCleanup {
    commands: mpsc::Sender<UtpListenerCommand>,
    key: UtpRouteKey,
    registration_id: u64,
}

impl Drop for UtpSessionRouteCleanup {
    fn drop(&mut self) {
        let _ = self
            .commands
            .try_send(UtpListenerCommand::UnregisterDetached {
                key: self.key,
                registration_id: self.registration_id,
            });
    }
}

impl UtpRegisteredSession {
    pub fn remote(&self) -> SocketAddr {
        self.remote
    }

    pub fn route_key(&self) -> UtpRouteKey {
        self.key
    }

    fn disarm_route_cleanup(&mut self) {
        self.route_cleanup = None;
    }
}

pub async fn connect_via_listener_at(
    socket: &UdpSocket,
    listener: &UtpListenerHandle,
    remote: SocketAddr,
    receive_connection_id: u16,
    timestamp_microseconds: u32,
    wnd_size: u32,
) -> Result<UtpRegisteredSession, UtpError> {
    let started = Instant::now();
    connect_via_listener_with_clock(
        socket,
        listener,
        remote,
        receive_connection_id,
        timestamp_microseconds,
        wnd_size,
        UTP_SYN_MAX_RETRANSMISSIONS,
        || timestamp_microseconds.wrapping_add(started.elapsed().as_micros() as u32),
        Duration::from_millis,
    )
    .await
}

pub async fn connect_via_listener(
    socket: &UdpSocket,
    listener: &UtpListenerHandle,
    remote: SocketAddr,
    wnd_size: u32,
) -> Result<UtpRegisteredSession, UtpError> {
    connect_via_listener_at(
        socket,
        listener,
        remote,
        rand::random(),
        utp_now_microseconds(),
        wnd_size,
    )
    .await
}

// The explicit clock, timeout mapper, and protocol fields keep deterministic
// retransmission tests possible without hiding wire behavior in a config type.
#[allow(clippy::too_many_arguments)]
pub async fn connect_via_listener_with_clock<F, T>(
    socket: &UdpSocket,
    listener: &UtpListenerHandle,
    remote: SocketAddr,
    receive_connection_id: u16,
    timestamp_microseconds: u32,
    wnd_size: u32,
    max_retransmissions: u32,
    mut now_microseconds: F,
    mut timeout_duration: T,
) -> Result<UtpRegisteredSession, UtpError>
where
    F: FnMut() -> u32,
    T: FnMut(u64) -> Duration,
{
    let key = UtpRouteKey {
        remote,
        connection_id: receive_connection_id,
    };
    let (mut packets, registration_id) = listener.register_session_with_id(key).await?;
    let (mut connection, mut syn) =
        UtpConnection::initiate(receive_connection_id, timestamp_microseconds, wnd_size);
    let handshake = async {
        let encoded_syn = syn.encode().map_err(|error| error.to_string())?;
        socket
            .send_to(&encoded_syn, remote)
            .await
            .map_err(|error| error.to_string())?;
        let mut retransmissions = 0;

        loop {
            let wait = timeout_duration(connection.retransmission_timeout_ms());
            match tokio::time::timeout(wait, packets.recv()).await {
                Ok(Some(state)) => {
                    connection
                        .complete_initiator_handshake(&state)
                        .map_err(|error| error.to_string())?;
                    connection.consecutive_timeouts = 0;
                    return Ok::<(), String>(());
                }
                Ok(None) => {
                    return Err("uTP listener stopped before SYN acknowledgement".into());
                }
                Err(_) if retransmissions >= max_retransmissions => {
                    return Err("uTP SYN acknowledgement timed out".into());
                }
                Err(_) => {
                    retransmissions += 1;
                    connection.consecutive_timeouts =
                        connection.consecutive_timeouts.saturating_add(1);
                    connection.retransmission_timeout_ms =
                        connection.retransmission_timeout_ms.saturating_mul(2);
                    let now = now_microseconds();
                    connection.last_activity_microseconds = now;
                    syn.header.timestamp_microseconds = now;
                    let encoded_syn = syn.encode().map_err(|error| error.to_string())?;
                    socket
                        .send_to(&encoded_syn, remote)
                        .await
                        .map_err(|error| error.to_string())?;
                }
            }
        }
    }
    .await;
    if let Err(error) = handshake {
        let _ = listener.unregister_session(key).await;
        return Err(error.into());
    }
    Ok(UtpRegisteredSession {
        connection,
        remote,
        key,
        packets,
        pending_receives: VecDeque::new(),
        route_cleanup: Some(UtpSessionRouteCleanup {
            commands: listener.commands.clone(),
            key,
            registration_id,
        }),
    })
}

pub async fn accept_via_listener_at(
    socket: &UdpSocket,
    listener: &UtpListenerHandle,
    incoming_syn: &mut mpsc::Receiver<UtpIncomingSyn>,
    initial_seq_nr: u16,
    timestamp_microseconds: u32,
    timestamp_difference_microseconds: u32,
    wnd_size: u32,
) -> Result<UtpRegisteredSession, UtpError> {
    let incoming = incoming_syn
        .recv()
        .await
        .ok_or("uTP listener stopped before an incoming SYN arrived")?;
    accept_incoming_syn(
        socket,
        listener,
        incoming,
        initial_seq_nr,
        timestamp_microseconds,
        timestamp_difference_microseconds,
        wnd_size,
    )
    .await
}

pub async fn accept_via_listener(
    socket: &UdpSocket,
    listener: &UtpListenerHandle,
    incoming_syn: &mut mpsc::Receiver<UtpIncomingSyn>,
    wnd_size: u32,
) -> Result<UtpRegisteredSession, UtpError> {
    let incoming = incoming_syn
        .recv()
        .await
        .ok_or("uTP listener stopped before an incoming SYN arrived")?;
    let timestamp_microseconds = utp_now_microseconds();
    let timestamp_difference_microseconds =
        timestamp_microseconds.wrapping_sub(incoming.packet.header.timestamp_microseconds);
    accept_incoming_syn(
        socket,
        listener,
        incoming,
        rand::random(),
        timestamp_microseconds,
        timestamp_difference_microseconds,
        wnd_size,
    )
    .await
}

async fn accept_incoming_syn(
    socket: &UdpSocket,
    listener: &UtpListenerHandle,
    incoming: UtpIncomingSyn,
    initial_seq_nr: u16,
    timestamp_microseconds: u32,
    timestamp_difference_microseconds: u32,
    wnd_size: u32,
) -> Result<UtpRegisteredSession, UtpError> {
    let (connection, state) = UtpConnection::accept_syn(
        &incoming.packet,
        initial_seq_nr,
        timestamp_microseconds,
        timestamp_difference_microseconds,
        wnd_size,
    )?;
    let key = UtpRouteKey {
        remote: incoming.remote,
        connection_id: connection.receive_connection_id,
    };
    let (packets, registration_id) = listener.register_session_with_id(key).await?;
    let encoded_state = match state.encode().map_err(|error| error.to_string()) {
        Ok(encoded) => encoded,
        Err(message) => {
            let _ = listener.unregister_session(key).await;
            return Err(message.into());
        }
    };
    if let Err(error) = socket.send_to(&encoded_state, incoming.remote).await {
        let _ = listener.unregister_session(key).await;
        return Err(error.into());
    }
    Ok(UtpRegisteredSession {
        connection,
        remote: incoming.remote,
        key,
        packets,
        pending_receives: VecDeque::new(),
        route_cleanup: Some(UtpSessionRouteCleanup {
            commands: listener.commands.clone(),
            key,
            registration_id,
        }),
    })
}

#[cfg(test)]
async fn connect_exclusive_socket_once(
    socket: &UdpSocket,
    remote: SocketAddr,
    receive_connection_id: u16,
    timestamp_microseconds: u32,
    wnd_size: u32,
) -> Result<UtpConnection, UtpError> {
    let (mut connection, syn) =
        UtpConnection::initiate(receive_connection_id, timestamp_microseconds, wnd_size);
    let encoded_syn = syn.encode()?;
    socket.send_to(&encoded_syn, remote).await?;

    let mut buffer = [0_u8; u16::MAX as usize];
    let (length, source) = socket.recv_from(&mut buffer).await?;
    if source != remote {
        return Err("uTP handshake response came from an unexpected endpoint".into());
    }
    let state = UtpPacket::decode(&buffer[..length])?;
    connection.complete_initiator_handshake(&state)?;
    Ok(connection)
}

#[cfg(test)]
async fn accept_exclusive_socket_once(
    socket: &UdpSocket,
    initial_seq_nr: u16,
    timestamp_microseconds: u32,
    timestamp_difference_microseconds: u32,
    wnd_size: u32,
) -> Result<(UtpConnection, SocketAddr), UtpError> {
    let mut buffer = [0_u8; u16::MAX as usize];
    let (length, remote) = socket.recv_from(&mut buffer).await?;
    let syn = UtpPacket::decode(&buffer[..length])?;
    let (connection, state) = UtpConnection::accept_syn(
        &syn,
        initial_seq_nr,
        timestamp_microseconds,
        timestamp_difference_microseconds,
        wnd_size,
    )?;
    let encoded_state = state.encode()?;
    socket.send_to(&encoded_state, remote).await?;
    Ok((connection, remote))
}

fn validate_send_batch(
    connection: &UtpConnection,
    batch: &UtpSendBatch,
) -> Result<Vec<u16>, UtpError> {
    if batch.packets.is_empty() {
        if batch.bytes_queued == 0 {
            return Ok(Vec::new());
        }
        return Err("uTP send batch has bytes but no DATA packets".into());
    }
    batch
        .packets
        .iter()
        .map(|packet| {
            if packet.header.packet_type != UtpPacketType::Data || packet.payload.is_empty() {
                return Err("uTP send batch must contain non-empty ST_DATA packets".into());
            }
            if !connection
                .in_flight_data
                .iter()
                .any(|queued| queued.header.seq_nr == packet.header.seq_nr)
            {
                return Err("uTP send batch contains DATA that is not in flight".into());
            }
            Ok(packet.header.seq_nr)
        })
        .collect()
}

fn send_batch_is_pending(connection: &UtpConnection, sequences: &[u16]) -> bool {
    sequences.iter().any(|sequence| {
        connection
            .in_flight_data
            .iter()
            .any(|packet| packet.header.seq_nr == *sequence)
    })
}

#[cfg(test)]
async fn send_batch_until_ack_on_exclusive_socket_with_clock<F, T>(
    socket: &UdpSocket,
    remote: SocketAddr,
    connection: &mut UtpConnection,
    batch: &UtpSendBatch,
    timestamp_difference_microseconds: u32,
    wnd_size: u32,
    mut now_microseconds: F,
    mut timeout_duration: T,
) -> Result<(), UtpError>
where
    F: FnMut() -> u32,
    T: FnMut(u64) -> Duration,
{
    let batch_sequences = validate_send_batch(connection, batch)?;

    for packet in &batch.packets {
        socket.send_to(&packet.encode()?, remote).await?;
    }
    let mut buffer = [0_u8; u16::MAX as usize];

    while send_batch_is_pending(connection, &batch_sequences) {
        let wait = timeout_duration(connection.retransmission_timeout_ms());
        match tokio::time::timeout(wait, socket.recv_from(&mut buffer)).await {
            Ok(received) => {
                let (length, source) = received?;
                if source != remote {
                    return Err("uTP batch acknowledgement came from an unexpected endpoint".into());
                }
                let acknowledgement = UtpPacket::decode(&buffer[..length])?;
                let now = now_microseconds();
                connection.accept_data_ack_at(&acknowledgement, Some(now))?;
                if let Some(retransmission) = connection.prepare_retransmission(
                    now,
                    timestamp_difference_microseconds,
                    wnd_size,
                ) {
                    socket.send_to(&retransmission.encode()?, remote).await?;
                }
            }
            Err(_) => {
                let retransmission = connection
                    .handle_timeout(
                        now_microseconds(),
                        timestamp_difference_microseconds,
                        wnd_size,
                    )
                    .ok_or("uTP timeout had no packet to retransmit")?;
                socket.send_to(&retransmission.encode()?, remote).await?;
            }
        }
    }
    Ok(())
}

pub async fn send_batch_via_session_with_clock<F, T>(
    socket: &UdpSocket,
    session: &mut UtpRegisteredSession,
    batch: &UtpSendBatch,
    timestamp_difference_microseconds: u32,
    wnd_size: u32,
    mut now_microseconds: F,
    mut timeout_duration: T,
) -> Result<(), UtpError>
where
    F: FnMut() -> u32,
    T: FnMut(u64) -> Duration,
{
    let batch_sequences = validate_send_batch(&session.connection, batch)?;
    let encoded_packets = batch
        .packets
        .iter()
        .map(UtpPacket::encode)
        .collect::<Result<Vec<_>, _>>()?;
    for packet in encoded_packets {
        socket.send_to(&packet, session.remote).await?;
    }

    while send_batch_is_pending(&session.connection, &batch_sequences) {
        let wait = timeout_duration(session.connection.retransmission_timeout_ms());
        match tokio::time::timeout(wait, session.packets.recv()).await {
            Ok(Some(packet)) => {
                let now = now_microseconds();
                let receive = process_session_packet(
                    socket,
                    session,
                    packet,
                    now,
                    timestamp_difference_microseconds,
                    wnd_size,
                )
                .await?;
                if matches!(
                    receive,
                    UtpSessionReceive::Data(_)
                        | UtpSessionReceive::DataAndEof(_)
                        | UtpSessionReceive::Eof
                ) {
                    session.pending_receives.push_back(receive);
                }
            }
            Ok(None) => return Err("uTP session packet channel has closed".into()),
            Err(_) => {
                let retransmission = session
                    .connection
                    .handle_timeout(
                        now_microseconds(),
                        timestamp_difference_microseconds,
                        wnd_size,
                    )
                    .ok_or("uTP timeout had no packet to retransmit")?;
                let encoded = retransmission.encode()?;
                socket.send_to(&encoded, session.remote).await?;
            }
        }
    }
    Ok(())
}

pub async fn send_bytes_via_session_with_clock<F, T>(
    socket: &UdpSocket,
    session: &mut UtpRegisteredSession,
    bytes: &[u8],
    timestamp_difference_microseconds: u32,
    wnd_size: u32,
    mut now_microseconds: F,
    mut timeout_duration: T,
) -> Result<usize, UtpError>
where
    F: FnMut() -> u32,
    T: FnMut(u64) -> Duration,
{
    let mut bytes_sent = 0;
    while bytes_sent < bytes.len() {
        let batch = session.connection.queue_bytes(
            &bytes[bytes_sent..],
            now_microseconds(),
            timestamp_difference_microseconds,
            wnd_size,
        )?;
        if batch.bytes_queued == 0 {
            return Err("uTP byte stream has no available send window".into());
        }
        send_batch_via_session_with_clock(
            socket,
            session,
            &batch,
            timestamp_difference_microseconds,
            wnd_size,
            &mut now_microseconds,
            &mut timeout_duration,
        )
        .await?;
        bytes_sent += batch.bytes_queued;
    }
    Ok(bytes_sent)
}

pub async fn send_bytes_via_session(
    socket: &UdpSocket,
    session: &mut UtpRegisteredSession,
    bytes: &[u8],
    wnd_size: u32,
) -> Result<usize, UtpError> {
    let timestamp_difference_microseconds = session.connection.reply_microseconds();
    send_bytes_via_session_with_clock(
        socket,
        session,
        bytes,
        timestamp_difference_microseconds,
        wnd_size,
        utp_now_microseconds,
        Duration::from_millis,
    )
    .await
}

#[derive(Debug, Clone, Eq, PartialEq)]
#[must_use]
pub enum UtpSessionReceive {
    Data(Vec<Vec<u8>>),
    DataAndEof(Vec<Vec<u8>>),
    State,
    Pending,
    Eof,
}

async fn process_session_packet(
    socket: &UdpSocket,
    session: &mut UtpRegisteredSession,
    packet: UtpPacket,
    timestamp_microseconds: u32,
    timestamp_difference_microseconds: u32,
    wnd_size: u32,
) -> Result<UtpSessionReceive, UtpError> {
    match packet.header.packet_type {
        UtpPacketType::Data => {
            let acknowledgement = session.connection.accept_data_and_build_ack(
                &packet,
                timestamp_microseconds,
                timestamp_difference_microseconds,
                wnd_size,
            )?;
            let encoded_acknowledgement = acknowledgement.encode()?;
            socket
                .send_to(&encoded_acknowledgement, session.remote)
                .await?;
            let payloads = session.connection.take_received_payloads();
            let peer_eof = session.connection.eof_pkt == Some(session.connection.ack_nr);
            match (payloads.is_empty(), peer_eof) {
                (true, _) => Ok(UtpSessionReceive::Pending),
                (false, true) => Ok(UtpSessionReceive::DataAndEof(payloads)),
                (false, _) => Ok(UtpSessionReceive::Data(payloads)),
            }
        }
        UtpPacketType::State => {
            match session.connection.phase {
                UtpConnectionPhase::FinSent | UtpConnectionPhase::Closing
                    if session
                        .connection
                        .in_flight_fin
                        .as_ref()
                        .is_some_and(|fin| fin.header.seq_nr == packet.header.ack_nr) =>
                {
                    session.connection.accept_fin_ack(&packet)?;
                    return Ok(UtpSessionReceive::Eof);
                }
                UtpConnectionPhase::Connected
                | UtpConnectionPhase::FinSent
                | UtpConnectionPhase::Closing
                    if session.connection.in_flight_data_packets() > 0 =>
                {
                    session
                        .connection
                        .accept_data_ack_at(&packet, Some(timestamp_microseconds))?;
                    if let Some(retransmission) = session.connection.prepare_retransmission(
                        timestamp_microseconds,
                        timestamp_difference_microseconds,
                        wnd_size,
                    ) {
                        let encoded_retransmission = retransmission.encode()?;
                        socket
                            .send_to(&encoded_retransmission, session.remote)
                            .await?;
                    }
                }
                UtpConnectionPhase::Connected => session
                    .connection
                    .accept_zero_window_update(&packet, timestamp_microseconds)?,
                _ => return Err("uTP STATE packet is invalid in the current session phase".into()),
            }
            Ok(UtpSessionReceive::State)
        }
        UtpPacketType::Fin => {
            let duplicate_fin = session.connection.eof_pkt == Some(packet.header.seq_nr);
            let acknowledgement = session.connection.accept_fin_and_build_ack(
                &packet,
                timestamp_microseconds,
                timestamp_difference_microseconds,
                wnd_size,
            )?;
            let encoded_acknowledgement = acknowledgement.encode()?;
            socket
                .send_to(&encoded_acknowledgement, session.remote)
                .await?;
            if duplicate_fin {
                Ok(UtpSessionReceive::Pending)
            } else if session.connection.eof_pkt == Some(session.connection.ack_nr) {
                Ok(UtpSessionReceive::Eof)
            } else {
                Ok(UtpSessionReceive::Pending)
            }
        }
        UtpPacketType::Reset => {
            session
                .connection
                .accept_reset(&packet, timestamp_microseconds)?;
            Err("uTP connection reset by peer".into())
        }
        UtpPacketType::Syn => Err("uTP established session received an ST_SYN packet".into()),
    }
}

pub async fn receive_via_session_at(
    socket: &UdpSocket,
    session: &mut UtpRegisteredSession,
    timestamp_microseconds: u32,
    timestamp_difference_microseconds: u32,
    wnd_size: u32,
) -> Result<UtpSessionReceive, UtpError> {
    if let Some(receive) = session.pending_receives.pop_front() {
        return Ok(receive);
    }
    let packet = session
        .packets
        .recv()
        .await
        .ok_or("uTP session packet channel has closed")?;
    process_session_packet(
        socket,
        session,
        packet,
        timestamp_microseconds,
        timestamp_difference_microseconds,
        wnd_size,
    )
    .await
}

pub async fn receive_via_session(
    socket: &UdpSocket,
    session: &mut UtpRegisteredSession,
    wnd_size: u32,
) -> Result<UtpSessionReceive, UtpError> {
    let timestamp_microseconds = utp_now_microseconds();
    let timestamp_difference_microseconds = session.connection.reply_microseconds();
    receive_via_session_at(
        socket,
        session,
        timestamp_microseconds,
        timestamp_difference_microseconds,
        wnd_size,
    )
    .await
}

// See `connect_via_listener_with_clock`: these explicit inputs are test hooks.
#[allow(clippy::too_many_arguments)]
pub async fn close_via_session_with_clock<F, T>(
    socket: &UdpSocket,
    listener: &UtpListenerHandle,
    session: &mut UtpRegisteredSession,
    timestamp_microseconds: u32,
    timestamp_difference_microseconds: u32,
    wnd_size: u32,
    max_retransmissions: u32,
    mut now_microseconds: F,
    mut timeout_duration: T,
) -> Result<(), UtpError>
where
    F: FnMut() -> u32,
    T: FnMut(u64) -> Duration,
{
    close_via_session_with_linger_and_clock(
        socket,
        listener,
        session,
        timestamp_microseconds,
        timestamp_difference_microseconds,
        wnd_size,
        max_retransmissions,
        Duration::ZERO,
        &mut now_microseconds,
        &mut timeout_duration,
    )
    .await
}

pub fn recommended_close_linger(retransmission_timeout_ms: u64) -> Duration {
    Duration::from_millis(retransmission_timeout_ms.clamp(
        UTP_DEFAULT_CLOSE_LINGER_MIN_MS,
        UTP_DEFAULT_CLOSE_LINGER_MAX_MS,
    ))
}

pub async fn close_via_session(
    socket: &UdpSocket,
    listener: &UtpListenerHandle,
    session: &mut UtpRegisteredSession,
    wnd_size: u32,
) -> Result<(), UtpError> {
    let timestamp_microseconds = utp_now_microseconds();
    let timestamp_difference_microseconds = session.connection.reply_microseconds();
    let linger_duration = recommended_close_linger(session.connection.retransmission_timeout_ms());
    close_via_session_with_linger_and_clock(
        socket,
        listener,
        session,
        timestamp_microseconds,
        timestamp_difference_microseconds,
        wnd_size,
        UTP_SYN_MAX_RETRANSMISSIONS,
        linger_duration,
        utp_now_microseconds,
        Duration::from_millis,
    )
    .await
}

// See `connect_via_listener_with_clock`: these explicit inputs are test hooks.
#[allow(clippy::too_many_arguments)]
pub async fn close_via_session_with_linger_and_clock<F, T>(
    socket: &UdpSocket,
    listener: &UtpListenerHandle,
    session: &mut UtpRegisteredSession,
    timestamp_microseconds: u32,
    timestamp_difference_microseconds: u32,
    wnd_size: u32,
    max_retransmissions: u32,
    linger_duration: Duration,
    mut now_microseconds: F,
    mut timeout_duration: T,
) -> Result<(), UtpError>
where
    F: FnMut() -> u32,
    T: FnMut(u64) -> Duration,
{
    let close_result = async {
        let fin = session
            .connection
            .send_fin(
                timestamp_microseconds,
                timestamp_difference_microseconds,
                wnd_size,
            )
            .map_err(|error| error.to_string())?;
        let encoded_fin = fin.encode().map_err(|error| error.to_string())?;
        socket
            .send_to(&encoded_fin, session.remote)
            .await
            .map_err(|error| error.to_string())?;
        let mut retransmissions = 0;

        loop {
            let wait = timeout_duration(session.connection.retransmission_timeout_ms());
            match tokio::time::timeout(wait, session.packets.recv()).await {
                Ok(Some(packet)) => {
                    let receive = process_session_packet(
                        socket,
                        session,
                        packet,
                        now_microseconds(),
                        timestamp_difference_microseconds,
                        wnd_size,
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                    match receive {
                        UtpSessionReceive::Eof
                            if session.connection.phase == UtpConnectionPhase::Closed =>
                        {
                            break;
                        }
                        UtpSessionReceive::Data(_)
                        | UtpSessionReceive::DataAndEof(_)
                        | UtpSessionReceive::Eof => {
                            session.pending_receives.push_back(receive);
                        }
                        UtpSessionReceive::State | UtpSessionReceive::Pending => {}
                    }
                }
                Ok(None) => return Err("uTP session packet channel has closed".into()),
                Err(_) if retransmissions >= max_retransmissions => {
                    return Err("uTP FIN acknowledgement timed out".into());
                }
                Err(_) => {
                    retransmissions += 1;
                    let retransmission = session
                        .connection
                        .handle_timeout(
                            now_microseconds(),
                            timestamp_difference_microseconds,
                            wnd_size,
                        )
                        .ok_or("uTP FIN timeout had no packet to retransmit")?;
                    let encoded = retransmission.encode().map_err(|error| error.to_string())?;
                    socket
                        .send_to(&encoded, session.remote)
                        .await
                        .map_err(|error| error.to_string())?;
                }
            }
        }

        let linger_deadline = Instant::now() + linger_duration;
        while let Some(remaining) = linger_deadline.checked_duration_since(Instant::now()) {
            if remaining.is_zero() {
                break;
            }
            match tokio::time::timeout(remaining, session.packets.recv()).await {
                Ok(Some(packet))
                    if packet.header.packet_type == UtpPacketType::Fin
                        && session.connection.eof_pkt == Some(packet.header.seq_nr) =>
                {
                    let _ = process_session_packet(
                        socket,
                        session,
                        packet,
                        now_microseconds(),
                        timestamp_difference_microseconds,
                        wnd_size,
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                }
                Ok(Some(_)) => {}
                Ok(None) | Err(_) => break,
            }
        }
        Ok::<(), String>(())
    }
    .await;
    let unregister_result = listener.unregister_session(session.key).await;
    if unregister_result.is_ok() {
        session.disarm_route_cleanup();
    }

    match (close_result, unregister_result) {
        (Err(error), _) => Err(error.into()),
        (Ok(()), Err(error)) => Err(error),
        (Ok(()), Ok(_)) => Ok(()),
    }
}

pub async fn abort_via_session_at(
    socket: &UdpSocket,
    listener: &UtpListenerHandle,
    session: &mut UtpRegisteredSession,
    timestamp_microseconds: u32,
    timestamp_difference_microseconds: u32,
    wnd_size: u32,
) -> Result<(), UtpError> {
    let reset_result = session
        .connection
        .send_reset(
            timestamp_microseconds,
            timestamp_difference_microseconds,
            wnd_size,
        )
        .and_then(|reset| reset.encode())
        .map_err(|error| error.to_string());
    let abort_result = match reset_result {
        Ok(encoded_reset) => socket
            .send_to(&encoded_reset, session.remote)
            .await
            .map(|_| ())
            .map_err(|error| error.to_string()),
        Err(error) => Err(error),
    };
    let unregister_result = listener.unregister_session(session.key).await;
    if unregister_result.is_ok() {
        session.disarm_route_cleanup();
    }

    match (abort_result, unregister_result) {
        (Err(error), _) => Err(error.into()),
        (Ok(()), Err(error)) => Err(error),
        (Ok(()), Ok(_)) => Ok(()),
    }
}

pub async fn abort_via_session(
    socket: &UdpSocket,
    listener: &UtpListenerHandle,
    session: &mut UtpRegisteredSession,
    wnd_size: u32,
) -> Result<(), UtpError> {
    let timestamp_difference_microseconds = session.connection.reply_microseconds();
    abort_via_session_at(
        socket,
        listener,
        session,
        utp_now_microseconds(),
        timestamp_difference_microseconds,
        wnd_size,
    )
    .await
}

#[cfg(test)]
async fn send_bytes_until_ack_on_exclusive_socket_with_clock<F, T>(
    socket: &UdpSocket,
    remote: SocketAddr,
    connection: &mut UtpConnection,
    bytes: &[u8],
    timestamp_difference_microseconds: u32,
    wnd_size: u32,
    mut now_microseconds: F,
    mut timeout_duration: T,
) -> Result<usize, UtpError>
where
    F: FnMut() -> u32,
    T: FnMut(u64) -> Duration,
{
    let mut bytes_sent = 0;
    while bytes_sent < bytes.len() {
        let batch = connection.queue_bytes(
            &bytes[bytes_sent..],
            now_microseconds(),
            timestamp_difference_microseconds,
            wnd_size,
        )?;
        if batch.bytes_queued == 0 {
            return Err("uTP byte stream has no available send window".into());
        }
        send_batch_until_ack_on_exclusive_socket_with_clock(
            socket,
            remote,
            connection,
            &batch,
            timestamp_difference_microseconds,
            wnd_size,
            &mut now_microseconds,
            &mut timeout_duration,
        )
        .await?;
        bytes_sent += batch.bytes_queued;
    }
    Ok(bytes_sent)
}

#[cfg(test)]
async fn send_data_until_ack_on_exclusive_socket_with_clock<F, T>(
    socket: &UdpSocket,
    remote: SocketAddr,
    connection: &mut UtpConnection,
    data: UtpPacket,
    timestamp_difference_microseconds: u32,
    wnd_size: u32,
    mut now_microseconds: F,
    mut timeout_duration: T,
) -> Result<(), UtpError>
where
    F: FnMut() -> u32,
    T: FnMut(u64) -> Duration,
{
    let encoded_data = data.encode()?;
    socket.send_to(&encoded_data, remote).await?;
    let mut buffer = [0_u8; u16::MAX as usize];

    loop {
        let wait = timeout_duration(connection.retransmission_timeout_ms());
        match tokio::time::timeout(wait, socket.recv_from(&mut buffer)).await {
            Ok(received) => {
                let (length, source) = received?;
                if source != remote {
                    return Err("uTP DATA acknowledgement came from an unexpected endpoint".into());
                }
                let acknowledgement = UtpPacket::decode(&buffer[..length])?;
                connection.accept_data_ack_at(&acknowledgement, Some(now_microseconds()))?;
                return Ok(());
            }
            Err(_) => {
                let retransmission = connection
                    .handle_timeout(
                        now_microseconds(),
                        timestamp_difference_microseconds,
                        wnd_size,
                    )
                    .ok_or("uTP timeout had no DATA packet to retransmit")?;
                let encoded_retransmission = retransmission.encode()?;
                socket.send_to(&encoded_retransmission, remote).await?;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bep29_public_error_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<UtpError>();
        assert_send_sync::<Result<(), UtpError>>();
    }

    #[test]
    fn bep29_v1_header_encodes_network_byte_order_and_round_trips() {
        let header = UtpHeader {
            packet_type: UtpPacketType::Syn,
            connection_id: 0x1234,
            timestamp_microseconds: 0x0102_0304,
            timestamp_difference_microseconds: 0x1112_1314,
            wnd_size: 0x2122_2324,
            seq_nr: 0x3132,
            ack_nr: 0x4142,
        };

        let encoded = header.encode();
        assert_eq!(
            encoded,
            [
                0x41, 0x00, 0x12, 0x34, 0x01, 0x02, 0x03, 0x04, 0x11, 0x12, 0x13, 0x14, 0x21, 0x22,
                0x23, 0x24, 0x31, 0x32, 0x41, 0x42,
            ]
        );
        assert_eq!(UtpHeader::decode_prefix(&encoded).unwrap(), header);
    }

    #[test]
    fn bep29_v1_header_rejects_short_unknown_version_and_type() {
        assert_eq!(
            UtpHeader::decode_prefix(&[0; UTP_HEADER_LENGTH - 1])
                .unwrap_err()
                .to_string(),
            "uTP packet is shorter than the version 1 header"
        );

        for (first_byte, expected) in [
            (0x40, "unsupported uTP version"),
            (0x51, "unknown uTP packet type"),
        ] {
            let mut packet = [0_u8; UTP_HEADER_LENGTH];
            packet[0] = first_byte;
            assert_eq!(
                UtpHeader::decode_prefix(&packet).unwrap_err().to_string(),
                expected
            );
        }
    }

    #[test]
    fn bep29_demux_routes_by_remote_and_connection_id() {
        let remote_a: SocketAddr = "127.0.0.1:6001".parse().unwrap();
        let remote_b: SocketAddr = "127.0.0.1:6002".parse().unwrap();
        let key_a = UtpRouteKey {
            remote: remote_a,
            connection_id: 7,
        };
        let key_b = UtpRouteKey {
            remote: remote_b,
            connection_id: 7,
        };
        let mut demux = UtpDemux::new();
        assert!(demux.register(key_a));
        assert!(demux.register(key_b));
        assert!(!demux.register(key_a));

        let state = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds: 1,
                timestamp_difference_microseconds: 2,
                wnd_size: 3,
                seq_nr: 4,
                ack_nr: 5,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        assert_eq!(
            demux.route(remote_a, &state.encode().unwrap()).unwrap(),
            UtpDatagramRoute::Session {
                key: key_a,
                packet: state.clone(),
            }
        );
        assert_eq!(
            demux.route(remote_b, &state.encode().unwrap()).unwrap(),
            UtpDatagramRoute::Session {
                key: key_b,
                packet: state.clone(),
            }
        );

        assert!(demux.unregister(key_a));
        assert!(!demux.unregister(key_a));
        assert_eq!(
            demux.route(remote_a, &state.encode().unwrap()).unwrap(),
            UtpDatagramRoute::Unmatched {
                remote: remote_a,
                packet: state,
            }
        );
    }

    #[test]
    fn bep29_demux_separates_unknown_syn_unmatched_and_malformed_datagrams() {
        let remote: SocketAddr = "127.0.0.1:6003".parse().unwrap();
        let demux = UtpDemux::new();
        let (connection, syn) = UtpConnection::initiate(9, 10, 4096);
        assert_eq!(
            demux.route(remote, &syn.encode().unwrap()).unwrap(),
            UtpDatagramRoute::IncomingSyn {
                remote,
                packet: syn,
            }
        );

        let data = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Data,
                connection_id: connection.send_connection_id,
                timestamp_microseconds: 11,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 2,
                ack_nr: 0,
            },
            extensions: Vec::new(),
            payload: b"unknown".to_vec(),
        };
        assert_eq!(
            demux.route(remote, &data.encode().unwrap()).unwrap(),
            UtpDatagramRoute::Unmatched {
                remote,
                packet: data,
            }
        );
        assert_eq!(
            demux
                .route(remote, &[0; UTP_HEADER_LENGTH - 1])
                .unwrap_err()
                .to_string(),
            "uTP packet is shorter than the version 1 header"
        );
    }

    #[test]
    fn bep29_unmatched_reset_builder_excludes_syn_and_reset() {
        let packet = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Data,
                connection_id: 17,
                timestamp_microseconds: 100,
                timestamp_difference_microseconds: 5,
                wnd_size: 4096,
                seq_nr: 9,
                ack_nr: 4,
            },
            extensions: Vec::new(),
            payload: b"stale".to_vec(),
        };

        for packet_type in [
            UtpPacketType::Data,
            UtpPacketType::State,
            UtpPacketType::Fin,
        ] {
            let candidate = UtpPacket {
                header: UtpHeader {
                    packet_type,
                    ..packet.header
                },
                ..packet.clone()
            };
            assert_eq!(
                build_unmatched_reset(&candidate, 200)
                    .unwrap()
                    .header
                    .packet_type,
                UtpPacketType::Reset
            );
        }
        for packet_type in [UtpPacketType::Syn, UtpPacketType::Reset] {
            let candidate = UtpPacket {
                header: UtpHeader {
                    packet_type,
                    ..packet.header
                },
                ..packet.clone()
            };
            assert!(build_unmatched_reset(&candidate, 200).is_none());
        }
    }

    #[test]
    fn bep29_extension_chain_round_trips_selective_ack_unknown_and_payload() {
        let packet = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Data,
                connection_id: 7,
                timestamp_microseconds: 8,
                timestamp_difference_microseconds: 9,
                wnd_size: 10,
                seq_nr: 11,
                ack_nr: 12,
            },
            extensions: vec![
                UtpExtension::SelectiveAck(vec![0x01, 0x02, 0x04, 0x08]),
                UtpExtension::Unknown {
                    extension_type: 9,
                    data: vec![0xaa, 0xbb],
                },
            ],
            payload: b"data".to_vec(),
        };

        let encoded = packet.encode().unwrap();
        assert_eq!(encoded[1], 1);
        assert_eq!(&encoded[20..26], &[9, 4, 1, 2, 4, 8]);
        assert_eq!(&encoded[26..30], &[0, 2, 0xaa, 0xbb]);
        assert_eq!(&encoded[30..], b"data");
        assert_eq!(UtpPacket::decode(&encoded).unwrap(), packet);
    }

    #[test]
    fn bep29_extension_chain_rejects_invalid_sack_and_truncation() {
        for length in [0, 3, 5] {
            let packet = UtpPacket {
                header: UtpHeader {
                    packet_type: UtpPacketType::State,
                    connection_id: 0,
                    timestamp_microseconds: 0,
                    timestamp_difference_microseconds: 0,
                    wnd_size: 0,
                    seq_nr: 0,
                    ack_nr: 0,
                },
                extensions: vec![UtpExtension::SelectiveAck(vec![0; length])],
                payload: Vec::new(),
            };
            assert_eq!(
                packet.encode().unwrap_err().to_string(),
                "uTP selective ACK length must be a positive multiple of four bytes"
            );
        }

        let mut truncated_header = [0_u8; UTP_HEADER_LENGTH];
        truncated_header[0] = 0x21;
        truncated_header[1] = 1;
        assert_eq!(
            UtpPacket::decode(&truncated_header)
                .unwrap_err()
                .to_string(),
            "truncated uTP extension header"
        );

        let mut truncated_payload = truncated_header.to_vec();
        truncated_payload.extend_from_slice(&[0, 4, 1, 2]);
        assert_eq!(
            UtpPacket::decode(&truncated_payload)
                .unwrap_err()
                .to_string(),
            "truncated uTP extension payload"
        );
    }

    #[test]
    fn bep29_selective_ack_maps_least_significant_bits_from_ack_plus_two() {
        let sack = UtpExtension::SelectiveAck(vec![0b1000_0101, 0b0000_0010, 0, 0]);

        assert_eq!(
            sack.selective_acknowledged_sequences(100).unwrap(),
            vec![102, 104, 109, 111]
        );
    }

    #[test]
    fn bep29_selective_ack_sequence_mapping_wraps_at_u16_boundary() {
        let sack = UtpExtension::SelectiveAck(vec![0b0000_0011, 0, 0, 0]);

        assert_eq!(
            sack.selective_acknowledged_sequences(u16::MAX - 1).unwrap(),
            vec![0, 1]
        );
        assert_eq!(
            UtpExtension::Unknown {
                extension_type: 9,
                data: Vec::new(),
            }
            .selective_acknowledged_sequences(0)
            .unwrap_err()
            .to_string(),
            "uTP extension is not a selective ACK"
        );
    }

    #[test]
    fn bep29_syn_state_handshake_assigns_directional_connection_ids_and_sequences() {
        let (mut initiator, syn) = UtpConnection::initiate(u16::MAX, 10, 4096);
        assert_eq!(syn.header.packet_type, UtpPacketType::Syn);
        assert_eq!(syn.header.connection_id, u16::MAX);
        assert_eq!(syn.header.seq_nr, 1);
        assert_eq!(initiator.send_connection_id(), 0);
        assert_eq!(initiator.next_sequence_number(), 2);

        let (acceptor, state) = UtpConnection::accept_syn(&syn, u16::MAX, 20, 7, 8192).unwrap();
        assert_eq!(acceptor.send_connection_id(), u16::MAX);
        assert_eq!(acceptor.receive_connection_id(), 0);
        assert_eq!(acceptor.next_sequence_number(), 0);
        assert_eq!(acceptor.acknowledgement_number(), 1);
        assert_eq!(acceptor.phase(), UtpConnectionPhase::SynReceived);
        assert_eq!(state.header.connection_id, u16::MAX);
        assert_eq!(state.header.seq_nr, u16::MAX);
        assert_eq!(state.header.ack_nr, 1);

        initiator.complete_initiator_handshake(&state).unwrap();
        assert_eq!(initiator.acknowledgement_number(), u16::MAX);
        assert_eq!(initiator.phase(), UtpConnectionPhase::Connected);
    }

    #[test]
    fn bep29_syn_state_handshake_rejects_wrong_type_payload_id_and_ack() {
        let (_, mut syn) = UtpConnection::initiate(7, 0, 1);
        syn.header.packet_type = UtpPacketType::Data;
        assert_eq!(
            UtpConnection::accept_syn(&syn, 3, 0, 0, 1)
                .unwrap_err()
                .to_string(),
            "uTP accept requires an ST_SYN packet"
        );
        syn.header.packet_type = UtpPacketType::Syn;
        syn.payload.push(1);
        assert_eq!(
            UtpConnection::accept_syn(&syn, 3, 0, 0, 1)
                .unwrap_err()
                .to_string(),
            "uTP ST_SYN packet must not contain payload"
        );

        let (initiator, syn) = UtpConnection::initiate(7, 0, 1);
        let (_, state) = UtpConnection::accept_syn(&syn, 3, 0, 0, 1).unwrap();
        for (invalid, expected) in [
            (
                {
                    let mut packet = state.clone();
                    packet.header.packet_type = UtpPacketType::Data;
                    packet
                },
                "uTP SYN acknowledgement must be an empty ST_STATE packet",
            ),
            (
                {
                    let mut packet = state.clone();
                    packet.header.connection_id = 8;
                    packet
                },
                "uTP SYN acknowledgement has wrong connection ID",
            ),
            (
                {
                    let mut packet = state.clone();
                    packet.header.ack_nr = 0;
                    packet
                },
                "uTP SYN acknowledgement has wrong ACK number",
            ),
        ] {
            let mut connection = initiator.clone();
            assert_eq!(
                connection
                    .complete_initiator_handshake(&invalid)
                    .unwrap_err()
                    .to_string(),
                expected
            );
        }
    }

    #[test]
    fn bep29_acceptor_connects_only_after_valid_first_data() {
        let (initiator, syn) = UtpConnection::initiate(7, 0, 1024);
        let (acceptor, state) = UtpConnection::accept_syn(&syn, 20, 0, 0, 1024).unwrap();
        let data = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Data,
                connection_id: initiator.send_connection_id,
                timestamp_microseconds: 0,
                timestamp_difference_microseconds: 0,
                wnd_size: 1024,
                seq_nr: initiator.next_seq_nr,
                ack_nr: state.header.seq_nr,
            },
            extensions: Vec::new(),
            payload: b"x".to_vec(),
        };

        let mut connected = acceptor.clone();
        connected.accept_first_data(&data).unwrap();
        assert_eq!(connected.phase, UtpConnectionPhase::Connected);
        assert_eq!(connected.ack_nr, 2);

        for (mut invalid, expected) in [
            (
                data.clone(),
                "uTP first connected packet must be non-empty ST_DATA",
            ),
            (
                data.clone(),
                "uTP first DATA packet has wrong connection ID",
            ),
            (
                data.clone(),
                "uTP first DATA packet has non-consecutive sequence number",
            ),
            (data.clone(), "uTP first DATA packet has wrong ACK number"),
        ]
        .into_iter()
        .enumerate()
        .map(|(index, (mut packet, expected))| {
            match index {
                0 => packet.payload.clear(),
                1 => packet.header.connection_id = 99,
                2 => packet.header.seq_nr = 3,
                3 => packet.header.ack_nr = 19,
                _ => unreachable!(),
            }
            (packet, expected)
        }) {
            let mut connection = acceptor.clone();
            assert_eq!(
                connection
                    .accept_first_data(&invalid)
                    .unwrap_err()
                    .to_string(),
                expected
            );
            invalid.payload.clear();
        }
    }

    #[test]
    fn bep29_data_packet_is_acknowledged_by_empty_state_without_consuming_sequence() {
        let (mut sender, syn) = UtpConnection::initiate(7, 10, 4096);
        let (mut receiver, state) = UtpConnection::accept_syn(&syn, 40, 20, 3, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();

        let data = sender.send_data(b"hello".to_vec(), 30, 4, 4096).unwrap();
        assert_eq!(data.header.connection_id, 8);
        assert_eq!(data.header.seq_nr, 2);
        assert_eq!(data.header.ack_nr, 40);
        assert_eq!(sender.next_seq_nr, 3);

        let ack = receiver
            .accept_data_and_build_ack(&data, 40, 5, 2048)
            .unwrap();
        assert_eq!(receiver.phase, UtpConnectionPhase::Connected);
        assert_eq!(ack.header.packet_type, UtpPacketType::State);
        assert_eq!(ack.header.connection_id, 7);
        assert_eq!(ack.header.seq_nr, 40);
        assert_eq!(ack.header.ack_nr, 2);
        assert!(ack.payload.is_empty());
        assert_eq!(receiver.next_seq_nr, 41);

        sender.accept_data_ack(&ack).unwrap();
        assert_eq!(sender.ack_nr, 40);
        let next = sender.send_data(b"again".to_vec(), 50, 6, 4096).unwrap();
        assert_eq!(next.header.seq_nr, 3);
    }

    #[test]
    fn bep29_cumulative_data_ack_releases_only_acknowledged_in_flight_packets() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        for payload in [vec![1], vec![2], vec![3]] {
            sender.send_data(payload, 0, 0, 4096).unwrap();
        }
        assert_eq!(sender.in_flight_data_packets(), 3);

        let cumulative_ack = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds: 0,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: 3,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        sender.accept_data_ack(&cumulative_ack).unwrap();
        assert_eq!(sender.in_flight_data_packets(), 1);

        let final_ack = UtpPacket {
            header: UtpHeader {
                ack_nr: 4,
                ..cumulative_ack.header
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        sender.accept_data_ack(&final_ack).unwrap();
        assert_eq!(sender.in_flight_data_packets(), 0);
    }

    #[test]
    fn bep29_cumulative_data_ack_follows_send_order_across_sequence_wrap() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        sender.next_seq_nr = u16::MAX;
        sender.last_cumulative_data_ack_nr = u16::MAX - 1;

        for payload in [vec![1], vec![2], vec![3]] {
            sender.send_data(payload, 0, 0, 4096).unwrap();
        }
        let ack = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds: 0,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: 0,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };

        sender.accept_data_ack(&ack).unwrap();
        assert_eq!(sender.in_flight_data_packets(), 1);
        assert_eq!(sender.in_flight_data.front().unwrap().header.seq_nr, 1);
    }

    #[test]
    fn bep29_data_ack_rejects_invalid_state() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        sender.send_data(vec![1], 0, 0, 4096).unwrap();

        for (invalid, expected) in [
            (
                UtpPacket {
                    header: UtpHeader {
                        packet_type: UtpPacketType::Data,
                        connection_id: 7,
                        timestamp_microseconds: 0,
                        timestamp_difference_microseconds: 0,
                        wnd_size: 4096,
                        seq_nr: 40,
                        ack_nr: 2,
                    },
                    extensions: Vec::new(),
                    payload: vec![1],
                },
                "uTP DATA acknowledgement must be an empty ST_STATE packet",
            ),
            (
                UtpPacket {
                    header: UtpHeader {
                        packet_type: UtpPacketType::State,
                        connection_id: 99,
                        timestamp_microseconds: 0,
                        timestamp_difference_microseconds: 0,
                        wnd_size: 4096,
                        seq_nr: 40,
                        ack_nr: 2,
                    },
                    extensions: Vec::new(),
                    payload: Vec::new(),
                },
                "uTP DATA acknowledgement has wrong connection ID",
            ),
            (
                UtpPacket {
                    header: UtpHeader {
                        packet_type: UtpPacketType::State,
                        connection_id: 7,
                        timestamp_microseconds: 0,
                        timestamp_difference_microseconds: 0,
                        wnd_size: 4096,
                        seq_nr: 40,
                        ack_nr: 0,
                    },
                    extensions: Vec::new(),
                    payload: Vec::new(),
                },
                "uTP DATA acknowledgement has wrong ACK number",
            ),
        ] {
            let mut connection = sender.clone();
            assert_eq!(
                connection
                    .accept_data_ack(&invalid)
                    .unwrap_err()
                    .to_string(),
                expected
            );
        }
    }

    #[test]
    fn bep29_selective_ack_removes_received_packets_beyond_cumulative_ack() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        for payload in [vec![1], vec![2], vec![3]] {
            sender.send_data(payload, 0, 0, 4096).unwrap();
        }
        let selective_ack = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds: 0,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: 2,
            },
            extensions: vec![UtpExtension::SelectiveAck(vec![1, 0, 0, 0])],
            payload: Vec::new(),
        };

        sender.accept_data_ack(&selective_ack).unwrap();
        assert_eq!(sender.in_flight_data_sequences(), vec![3]);

        sender.accept_data_ack(&selective_ack).unwrap();
        assert_eq!(sender.in_flight_data_sequences(), vec![3]);
    }

    #[test]
    fn bep29_three_selective_acks_after_gap_schedule_original_packet_for_retransmit() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        for payload in [&b"two"[..], &b"three"[..], &b"four"[..], &b"five"[..]] {
            sender.send_data(payload.to_vec(), 0, 0, 4096).unwrap();
        }
        let selective_ack = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds: 0,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: 1,
            },
            extensions: vec![UtpExtension::SelectiveAck(vec![0b0000_0111, 0, 0, 0])],
            payload: Vec::new(),
        };

        sender.accept_data_ack(&selective_ack).unwrap();
        assert_eq!(sender.in_flight_data_sequences(), vec![2]);
        assert_eq!(sender.max_window(), 2048);
        assert_eq!(sender.transmission_count(2), Some(1));
        let retransmission = sender.prepare_retransmission(100, 7, 2048).unwrap();
        assert_eq!(retransmission.header.seq_nr, 2);
        assert_eq!(retransmission.payload, b"two");
        assert_eq!(retransmission.header.timestamp_microseconds, 100);
        assert_eq!(retransmission.header.timestamp_difference_microseconds, 7);
        assert_eq!(retransmission.header.wnd_size, 2048);
        assert_eq!(retransmission.header.ack_nr, 40);
        assert_eq!(sender.transmission_count(2), Some(2));
        assert!(sender.prepare_retransmission(200, 8, 1024).is_none());
    }

    #[test]
    fn bep29_three_duplicate_acks_schedule_ack_plus_one_for_retransmit() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        sender.send_data(b"two".to_vec(), 0, 0, 4096).unwrap();
        let duplicate_ack = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds: 0,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: 1,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };

        for _ in 0..2 {
            sender.accept_data_ack(&duplicate_ack).unwrap();
            assert!(sender.prepare_retransmission(0, 0, 4096).is_none());
        }
        sender.accept_data_ack(&duplicate_ack).unwrap();
        assert_eq!(
            sender
                .prepare_retransmission(1, 0, 4096)
                .unwrap()
                .header
                .seq_nr,
            2
        );
    }

    #[test]
    fn bep29_rtt_rto_uses_first_transmissions_and_skips_retransmitted_packet() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        assert_eq!(sender.retransmission_timeout_ms(), 1000);

        sender.send_data(vec![2], 100_000, 0, 4096).unwrap();
        let mut ack = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds: 0,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: 2,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        sender.accept_data_ack_at(&ack, Some(900_000)).unwrap();
        assert_eq!(sender.rtt_ms(), 100);
        assert_eq!(sender.rtt_var_ms(), 200);
        assert_eq!(sender.retransmission_timeout_ms(), 900);

        sender.send_data(vec![3], 1_000_000, 0, 4096).unwrap();
        ack.header.ack_nr = 3;
        sender.accept_data_ack_at(&ack, Some(1_400_000)).unwrap();
        assert_eq!(sender.rtt_ms(), 137);
        assert_eq!(sender.rtt_var_ms(), 225);
        assert_eq!(sender.retransmission_timeout_ms(), 1037);

        sender.send_data(vec![4], 2_000_000, 0, 4096).unwrap();
        sender.pending_retransmissions.push_back(4);
        sender.prepare_retransmission(2_100_000, 0, 4096).unwrap();
        ack.header.ack_nr = 4;
        sender.accept_data_ack_at(&ack, Some(2_600_000)).unwrap();
        assert_eq!(sender.rtt_ms(), 137);
        assert_eq!(sender.rtt_var_ms(), 225);
        assert_eq!(sender.retransmission_timeout_ms(), 1037);
        assert_eq!(sender.transmission_count(4), None);
    }

    #[test]
    fn bep29_delay_baseline_uses_minimum_sample_from_last_two_minutes() {
        let (mut connection, _) = UtpConnection::initiate(7, 0, 4096);
        let mut packet = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds: 900_000,
                timestamp_difference_microseconds: 50_000,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: 1,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        connection.observe_packet_timing(&packet, 1_000_000);
        assert_eq!(connection.reply_microseconds(), 100_000);
        assert_eq!(connection.base_delay_microseconds(), Some(50_000));
        assert_eq!(connection.our_delay_microseconds(), Some(0));

        packet.header.timestamp_difference_microseconds = 80_000;
        connection.observe_packet_timing(&packet, 61_000_000);
        assert_eq!(connection.base_delay_microseconds(), Some(50_000));
        assert_eq!(connection.our_delay_microseconds(), Some(30_000));

        packet.header.timestamp_difference_microseconds = 90_000;
        connection.observe_packet_timing(&packet, 121_000_001);
        assert_eq!(connection.base_delay_microseconds(), Some(80_000));
        assert_eq!(connection.our_delay_microseconds(), Some(10_000));

        connection.observe_packet_timing(&packet, 181_000_001);
        assert_eq!(connection.base_delay_microseconds(), Some(90_000));
        assert_eq!(connection.our_delay_microseconds(), Some(0));
    }

    #[test]
    fn bep29_delay_control_grows_below_target_and_shrinks_above_target() {
        fn connected_sender() -> UtpConnection {
            let (mut sender, syn) = UtpConnection::initiate(7, 0, 4000);
            let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4000).unwrap();
            sender.complete_initiator_handshake(&state).unwrap();
            sender
        }

        let mut low_delay = connected_sender();
        low_delay.send_data(vec![1; 1000], 0, 0, 4000).unwrap();
        let mut acknowledgement = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds: 0,
                timestamp_difference_microseconds: 50_000,
                wnd_size: 4000,
                seq_nr: 40,
                ack_nr: 2,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        low_delay
            .accept_data_ack_at(&acknowledgement, Some(100_000))
            .unwrap();
        assert_eq!(low_delay.our_delay_microseconds(), Some(0));
        assert_eq!(low_delay.max_window(), 4750);

        let mut high_delay = connected_sender();
        let mut baseline = acknowledgement.clone();
        baseline.header.ack_nr = 1;
        high_delay.observe_packet_timing(&baseline, 1);
        high_delay.send_data(vec![1; 1000], 0, 0, 4000).unwrap();
        acknowledgement.header.timestamp_difference_microseconds = 250_000;
        high_delay
            .accept_data_ack_at(&acknowledgement, Some(100_000))
            .unwrap();
        assert_eq!(high_delay.our_delay_microseconds(), Some(200_000));
        assert_eq!(high_delay.max_window(), 3250);
    }

    #[test]
    fn bep29_packet_size_recovers_and_shrinks_with_congestion_window() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        sender.send_data(vec![1; 100], 100_000, 0, 4096).unwrap();
        sender.handle_timeout(1_100_000, 0, 4096).unwrap();
        assert_eq!(sender.packet_size(), UTP_MIN_PACKET_SIZE);
        assert_eq!(sender.max_window(), UTP_MIN_PACKET_SIZE);

        let low_delay_ack = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds: 1_200_000,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: 2,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        sender
            .accept_data_ack_at(&low_delay_ack, Some(1_200_000))
            .unwrap();
        assert_eq!(sender.max_window(), 2150);
        assert_eq!(sender.packet_size(), 2150);

        sender.send_data(vec![2; 1000], 1_300_000, 0, 4096).unwrap();
        let high_delay_ack = UtpPacket {
            header: UtpHeader {
                timestamp_microseconds: 1_400_000,
                timestamp_difference_microseconds: 200_000,
                seq_nr: 41,
                ack_nr: 3,
                ..low_delay_ack.header
            },
            ..low_delay_ack
        };
        sender
            .accept_data_ack_at(&high_delay_ack, Some(1_400_000))
            .unwrap();
        assert_eq!(sender.max_window(), 754);
        assert_eq!(sender.packet_size(), 754);
    }

    #[test]
    fn bep29_peer_advertised_window_limits_in_flight_bytes_and_updates_on_ack() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4000);
        let (receiver, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 500).unwrap();
        assert_eq!(receiver.peer_wnd_size(), 4000);
        sender.complete_initiator_handshake(&state).unwrap();
        assert_eq!(sender.peer_wnd_size(), 500);

        sender.send_data(vec![1; 400], 0, 0, 4000).unwrap();
        assert_eq!(
            sender
                .send_data(vec![2; 101], 0, 0, 4000)
                .unwrap_err()
                .to_string(),
            "uTP DATA would exceed peer advertised receive window"
        );

        let acknowledgement = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds: 0,
                timestamp_difference_microseconds: 0,
                wnd_size: 200,
                seq_nr: 40,
                ack_nr: 2,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        sender.accept_data_ack(&acknowledgement).unwrap();
        assert_eq!(sender.peer_wnd_size(), 200);
        assert_eq!(
            sender
                .send_data(vec![3; 201], 0, 0, 4000)
                .unwrap_err()
                .to_string(),
            "uTP DATA would exceed peer advertised receive window"
        );
        sender.send_data(vec![4; 200], 0, 0, 4000).unwrap();
    }

    #[test]
    fn bep29_zero_window_probe_uses_empty_state_until_peer_reopens_window() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4000);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 0).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        assert_eq!(sender.peer_wnd_size(), 0);
        assert_eq!(
            sender
                .send_data(vec![1], 0, 0, 4000)
                .unwrap_err()
                .to_string(),
            "uTP DATA would exceed peer advertised receive window"
        );

        let probe = sender.build_zero_window_probe(100, 3, 4000).unwrap();
        assert_eq!(probe.header.packet_type, UtpPacketType::State);
        assert_eq!(probe.header.seq_nr, 1);
        assert_eq!(probe.header.ack_nr, 40);
        assert!(probe.payload.is_empty());
        assert_eq!(sender.next_seq_nr, 2);

        let window_update = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds: 110,
                timestamp_difference_microseconds: 4,
                wnd_size: 200,
                seq_nr: 40,
                ack_nr: 1,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        sender
            .accept_zero_window_update(&window_update, 120)
            .unwrap();
        assert_eq!(sender.peer_wnd_size(), 200);
        sender.send_data(vec![2; 200], 130, 4, 4000).unwrap();
        assert_eq!(
            sender
                .build_zero_window_probe(140, 4, 4000)
                .unwrap_err()
                .to_string(),
            "uTP zero-window probe requires peer wnd_size=0"
        );
    }

    #[test]
    fn bep29_ordered_fin_is_acknowledged_and_closes_both_sides() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut receiver, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();

        let first_data = sender.send_data(b"hello".to_vec(), 20, 0, 4096).unwrap();
        let data_ack = receiver
            .accept_data_and_build_ack(&first_data, 30, 0, 4096)
            .unwrap();
        sender.accept_data_ack(&data_ack).unwrap();

        let fin = sender.send_fin(40, 0, 4096).unwrap();
        assert_eq!(fin.header.packet_type, UtpPacketType::Fin);
        assert_eq!(fin.header.seq_nr, 3);
        assert_eq!(fin.header.ack_nr, 40);
        assert!(fin.payload.is_empty());
        assert_eq!(sender.phase, UtpConnectionPhase::FinSent);

        let fin_ack = receiver
            .accept_fin_and_build_ack(&fin, 50, 0, 4096)
            .unwrap();
        assert_eq!(fin_ack.header.packet_type, UtpPacketType::State);
        assert_eq!(fin_ack.header.ack_nr, 3);
        assert!(fin_ack.payload.is_empty());
        assert_eq!(receiver.phase, UtpConnectionPhase::Closed);
        assert_eq!(receiver.eof_packet_sequence(), Some(3));

        sender.accept_fin_ack(&fin_ack).unwrap();
        assert_eq!(sender.phase, UtpConnectionPhase::Closed);
        assert_eq!(
            sender
                .send_data(b"late".to_vec(), 60, 0, 4096)
                .unwrap_err()
                .to_string(),
            "uTP DATA requires a connected socket"
        );
        let repeated_fin_ack = receiver
            .accept_fin_and_build_ack(&fin, 60, 0, 4096)
            .unwrap();
        assert_eq!(repeated_fin_ack.header.ack_nr, fin_ack.header.ack_nr);
        assert_eq!(receiver.phase, UtpConnectionPhase::Closed);
        assert_eq!(receiver.eof_packet_sequence(), Some(3));
    }

    #[test]
    fn bep29_fin_rejects_invalid_wire_fields() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut receiver, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        let first_data = sender.send_data(b"hello".to_vec(), 20, 0, 4096).unwrap();
        let data_ack = receiver
            .accept_data_and_build_ack(&first_data, 30, 0, 4096)
            .unwrap();
        sender.accept_data_ack(&data_ack).unwrap();

        let fin = sender.send_fin(40, 0, 4096).unwrap();
        for (invalid, expected) in [
            (
                UtpPacket {
                    payload: b"not empty".to_vec(),
                    ..fin.clone()
                },
                "uTP ST_FIN packet must not contain payload",
            ),
            (
                UtpPacket {
                    header: UtpHeader {
                        connection_id: 999,
                        ..fin.header
                    },
                    ..fin.clone()
                },
                "uTP FIN packet has wrong connection ID",
            ),
            (
                UtpPacket {
                    header: UtpHeader {
                        seq_nr: 36,
                        ..fin.header
                    },
                    ..fin.clone()
                },
                "uTP FIN packet is outside the 32-packet receive window",
            ),
        ] {
            assert_eq!(
                receiver
                    .accept_fin_and_build_ack(&invalid, 50, 0, 4096)
                    .unwrap_err()
                    .to_string(),
                expected
            );
        }
    }

    #[test]
    fn bep29_out_of_order_fin_waits_for_missing_data_before_closing() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut receiver, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();

        let data_2 = sender.send_data(b"two".to_vec(), 20, 0, 4096).unwrap();
        let ack_2 = receiver
            .accept_data_and_build_ack(&data_2, 30, 0, 4096)
            .unwrap();
        sender.accept_data_ack(&ack_2).unwrap();

        let data_3 = sender.send_data(b"three".to_vec(), 40, 0, 4096).unwrap();
        let data_4 = sender.send_data(b"four".to_vec(), 41, 0, 4096).unwrap();
        let fin_5 = sender.send_fin(42, 0, 4096).unwrap();

        let ack_4 = receiver
            .accept_data_and_build_ack(&data_4, 50, 0, 4096)
            .unwrap();
        assert_eq!(ack_4.header.ack_nr, 2);
        assert_eq!(
            ack_4.extensions,
            vec![UtpExtension::SelectiveAck(vec![0b0000_0001, 0, 0, 0])]
        );

        let fin_sack = receiver
            .accept_fin_and_build_ack(&fin_5, 51, 0, 4096)
            .unwrap();
        assert_eq!(receiver.phase, UtpConnectionPhase::FinReceived);
        assert_eq!(receiver.eof_packet_sequence(), Some(5));
        assert_eq!(fin_sack.header.ack_nr, 2);
        assert_eq!(
            fin_sack.extensions,
            vec![UtpExtension::SelectiveAck(vec![0b0000_0011, 0, 0, 0])]
        );
        let data_after_fin = UtpPacket {
            header: UtpHeader {
                seq_nr: 6,
                ..data_4.header
            },
            payload: b"after fin".to_vec(),
            ..data_4.clone()
        };
        assert_eq!(
            receiver
                .accept_data_and_build_ack(&data_after_fin, 52, 0, 4096)
                .unwrap_err()
                .to_string(),
            "uTP DATA packet is at or beyond the recorded FIN"
        );

        let final_ack = receiver
            .accept_data_and_build_ack(&data_3, 60, 0, 4096)
            .unwrap();
        assert_eq!(
            receiver.take_received_payloads(),
            vec![b"two".to_vec(), b"three".to_vec(), b"four".to_vec()]
        );
        assert_eq!(final_ack.header.ack_nr, 5);
        assert!(final_ack.extensions.is_empty());
        assert_eq!(receiver.phase, UtpConnectionPhase::Closed);

        sender.accept_fin_ack(&final_ack).unwrap();
        assert_eq!(sender.in_flight_data_packets(), 0);
        assert_eq!(sender.phase, UtpConnectionPhase::Closed);
    }

    #[test]
    fn bep29_fin_timeout_retransmits_same_sequence_and_doubles_rto() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut receiver, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        let data = sender.send_data(b"connect".to_vec(), 10, 0, 4096).unwrap();
        let data_ack = receiver
            .accept_data_and_build_ack(&data, 20, 0, 4096)
            .unwrap();
        sender.accept_data_ack(&data_ack).unwrap();

        let fin = sender.send_fin(100_000, 1, 4096).unwrap();
        assert_eq!(sender.transmission_count(fin.header.seq_nr), Some(1));
        assert!(sender.handle_timeout(1_099_999, 7, 2048).is_none());

        let first_retransmission = sender.handle_timeout(1_100_000, 7, 2048).unwrap();
        assert_eq!(first_retransmission.header.packet_type, UtpPacketType::Fin);
        assert_eq!(first_retransmission.header.seq_nr, fin.header.seq_nr);
        assert_eq!(
            first_retransmission.header.timestamp_microseconds,
            1_100_000
        );
        assert_eq!(
            first_retransmission
                .header
                .timestamp_difference_microseconds,
            7
        );
        assert_eq!(first_retransmission.header.wnd_size, 2048);
        assert_eq!(first_retransmission.header.ack_nr, sender.ack_nr);
        assert!(first_retransmission.payload.is_empty());
        assert_eq!(sender.transmission_count(fin.header.seq_nr), Some(2));
        assert_eq!(sender.retransmission_timeout_ms(), 2000);
        assert_eq!(sender.consecutive_timeouts(), 1);

        assert!(sender.handle_timeout(3_099_999, 8, 1024).is_none());
        let second_retransmission = sender.handle_timeout(3_100_000, 8, 1024).unwrap();
        assert_eq!(second_retransmission.header.seq_nr, fin.header.seq_nr);
        assert_eq!(sender.transmission_count(fin.header.seq_nr), Some(3));
        assert_eq!(sender.retransmission_timeout_ms(), 4000);
        assert_eq!(sender.consecutive_timeouts(), 2);

        let fin_ack = receiver
            .accept_fin_and_build_ack(&second_retransmission, 3_200_000, 0, 4096)
            .unwrap();
        sender.accept_fin_ack(&fin_ack).unwrap();
        assert_eq!(sender.consecutive_timeouts(), 0);
        assert!(sender.handle_timeout(10_000_000, 0, 4096).is_none());
    }

    #[test]
    fn bep29_reset_forcefully_terminates_without_ack_or_retransmission() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut receiver, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        let data = sender.send_data(b"discard".to_vec(), 10, 0, 4096).unwrap();
        receiver
            .accept_data_and_build_ack(&data, 20, 0, 4096)
            .unwrap();

        let reset = sender.send_reset(30, 4, 2048).unwrap();
        assert_eq!(reset.header.packet_type, UtpPacketType::Reset);
        assert_eq!(reset.header.connection_id, 8);
        assert_eq!(reset.header.seq_nr, 2);
        assert_eq!(reset.header.ack_nr, 40);
        assert!(reset.payload.is_empty());
        assert_eq!(sender.next_seq_nr, 3);
        assert_eq!(sender.phase, UtpConnectionPhase::Reset);
        assert_eq!(sender.in_flight_data_packets(), 0);
        assert!(sender.handle_timeout(10_000_000, 0, 4096).is_none());

        receiver.accept_reset(&reset, 40).unwrap();
        assert_eq!(receiver.phase, UtpConnectionPhase::Reset);
        assert!(receiver.take_received_payloads().is_empty());
        assert_eq!(receiver.eof_packet_sequence(), None);
        assert_eq!(
            receiver
                .send_data(b"late".to_vec(), 50, 0, 4096)
                .unwrap_err()
                .to_string(),
            "uTP DATA requires a connected socket"
        );
    }

    #[test]
    fn bep29_reset_rejects_invalid_wire_fields_without_terminating() {
        let (sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut receiver, _) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        let reset = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Reset,
                connection_id: sender.send_connection_id,
                timestamp_microseconds: 10,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 1,
                ack_nr: 40,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };

        for (invalid, expected) in [
            (
                UtpPacket {
                    header: UtpHeader {
                        packet_type: UtpPacketType::State,
                        ..reset.header
                    },
                    ..reset.clone()
                },
                "uTP reset requires an ST_RESET packet",
            ),
            (
                UtpPacket {
                    header: UtpHeader {
                        connection_id: 999,
                        ..reset.header
                    },
                    ..reset.clone()
                },
                "uTP RESET packet has wrong connection ID",
            ),
            (
                UtpPacket {
                    payload: b"not empty".to_vec(),
                    ..reset.clone()
                },
                "uTP ST_RESET packet must not contain payload",
            ),
        ] {
            assert_eq!(
                receiver.accept_reset(&invalid, 20).unwrap_err().to_string(),
                expected
            );
            assert_eq!(receiver.phase, UtpConnectionPhase::SynReceived);
        }
    }

    #[test]
    fn bep29_stream_bytes_are_segmented_and_resume_after_window_ack() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 10);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 7).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        sender.packet_size = 4;
        sender.maximum_packet_size = 4;

        let bytes = b"abcdefghij";
        let first_batch = sender.queue_bytes(bytes, 10, 1, 4096).unwrap();
        assert_eq!(first_batch.bytes_queued(), 7);
        assert_eq!(first_batch.packets().len(), 2);
        assert_eq!(first_batch.packets()[0].header.seq_nr, 2);
        assert_eq!(first_batch.packets()[0].payload, b"abcd");
        assert_eq!(first_batch.packets()[1].header.seq_nr, 3);
        assert_eq!(first_batch.packets()[1].payload, b"efg");
        assert_eq!(sender.in_flight_data_packets(), 2);

        let acknowledgement = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds: 20,
                timestamp_difference_microseconds: 0,
                wnd_size: 10,
                seq_nr: 40,
                ack_nr: 3,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        sender.accept_data_ack(&acknowledgement).unwrap();

        let second_batch = sender
            .queue_bytes(&bytes[first_batch.bytes_queued()..], 30, 2, 4096)
            .unwrap();
        assert_eq!(second_batch.bytes_queued(), 3);
        assert_eq!(second_batch.packets().len(), 1);
        assert_eq!(second_batch.packets()[0].header.seq_nr, 4);
        assert_eq!(second_batch.packets()[0].payload, b"hij");
    }

    #[test]
    fn bep29_stream_queue_pauses_on_zero_window_and_rejects_closed_socket() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 10);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 0).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();

        let empty = sender.queue_bytes(b"", 10, 0, 4096).unwrap();
        assert_eq!(empty.bytes_queued(), 0);
        assert!(empty.is_empty());
        let blocked = sender.queue_bytes(b"blocked", 10, 0, 4096).unwrap();
        assert_eq!(blocked.bytes_queued(), 0);
        assert!(blocked.is_empty());
        assert_eq!(sender.next_seq_nr, 2);

        sender.send_reset(20, 0, 4096).unwrap();
        assert_eq!(
            sender
                .queue_bytes(b"late", 30, 0, 4096)
                .unwrap_err()
                .to_string(),
            "uTP byte stream requires a connected socket"
        );
    }

    #[test]
    fn bep29_timeout_retransmits_oldest_packet_and_doubles_rto() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        sender
            .send_data(b"oldest".to_vec(), 100_000, 0, 4096)
            .unwrap();
        sender
            .send_data(b"newer".to_vec(), 100_000, 0, 4096)
            .unwrap();
        assert_eq!(sender.packet_size(), 4096);
        assert_eq!(sender.max_window(), 4096);

        assert!(sender.handle_timeout(1_099_999, 7, 2048).is_none());
        let first_timeout = sender.handle_timeout(1_100_000, 7, 2048).unwrap();
        assert_eq!(first_timeout.header.seq_nr, 2);
        assert_eq!(first_timeout.payload, b"oldest");
        assert_eq!(first_timeout.header.timestamp_microseconds, 1_100_000);
        assert_eq!(sender.transmission_count(2), Some(2));
        assert_eq!(sender.retransmission_timeout_ms(), 2000);
        assert_eq!(sender.consecutive_timeouts(), 1);
        assert_eq!(sender.packet_size(), UTP_MIN_PACKET_SIZE);
        assert_eq!(sender.max_window(), UTP_MIN_PACKET_SIZE);
        assert_eq!(
            sender
                .send_data(vec![0; UTP_MIN_PACKET_SIZE + 1], 1_200_000, 0, 4096)
                .unwrap_err()
                .to_string(),
            "uTP DATA payload exceeds current packet size"
        );
        assert_eq!(
            sender
                .send_data(vec![0; 140], 1_200_000, 0, 4096)
                .unwrap_err()
                .to_string(),
            "uTP DATA would exceed current maximum send window"
        );

        assert!(sender.handle_timeout(3_099_999, 8, 1024).is_none());
        let second_timeout = sender.handle_timeout(3_100_000, 8, 1024).unwrap();
        assert_eq!(second_timeout.header.seq_nr, 2);
        assert_eq!(sender.transmission_count(2), Some(3));
        assert_eq!(sender.retransmission_timeout_ms(), 4000);
        assert_eq!(sender.consecutive_timeouts(), 2);

        let ack = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds: 0,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: 3,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        sender.accept_data_ack_at(&ack, Some(3_200_000)).unwrap();
        assert_eq!(sender.consecutive_timeouts(), 0);
        assert_eq!(sender.in_flight_data_packets(), 0);
        assert!(sender.handle_timeout(10_000_000, 0, 4096).is_none());
    }

    #[test]
    fn bep29_out_of_order_data_builds_sack_and_delivers_payloads_in_sequence() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut receiver, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        let data_2 = sender.send_data(b"two".to_vec(), 0, 0, 4096).unwrap();
        let data_3 = sender.send_data(b"three".to_vec(), 0, 0, 4096).unwrap();
        let data_4 = sender.send_data(b"four".to_vec(), 0, 0, 4096).unwrap();

        receiver
            .accept_data_and_build_ack(&data_2, 0, 0, 4096)
            .unwrap();
        assert_eq!(receiver.take_received_payloads(), vec![b"two".to_vec()]);

        let selective_ack = receiver
            .accept_data_and_build_ack(&data_4, 0, 0, 4096)
            .unwrap();
        assert_eq!(selective_ack.header.ack_nr, 2);
        assert_eq!(
            selective_ack.extensions,
            vec![UtpExtension::SelectiveAck(vec![1, 0, 0, 0])]
        );
        assert!(receiver.take_received_payloads().is_empty());

        let duplicate_ack = receiver
            .accept_data_and_build_ack(&data_4, 0, 0, 4096)
            .unwrap();
        assert_eq!(duplicate_ack.extensions, selective_ack.extensions);

        let cumulative_ack = receiver
            .accept_data_and_build_ack(&data_3, 0, 0, 4096)
            .unwrap();
        assert_eq!(cumulative_ack.header.ack_nr, 4);
        assert!(cumulative_ack.extensions.is_empty());
        assert_eq!(
            receiver.take_received_payloads(),
            vec![b"three".to_vec(), b"four".to_vec()]
        );
    }

    #[test]
    fn bep29_out_of_order_data_rejects_packets_beyond_sack_window() {
        let (sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut receiver, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        let first = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Data,
                connection_id: sender.send_connection_id,
                timestamp_microseconds: 0,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 2,
                ack_nr: state.header.seq_nr,
            },
            extensions: Vec::new(),
            payload: vec![1],
        };
        receiver
            .accept_data_and_build_ack(&first, 0, 0, 4096)
            .unwrap();
        let outside_window = UtpPacket {
            header: UtpHeader {
                seq_nr: 36,
                ..first.header
            },
            payload: vec![2],
            ..first
        };

        assert_eq!(
            receiver
                .accept_data_and_build_ack(&outside_window, 0, 0, 4096)
                .unwrap_err()
                .to_string(),
            "uTP DATA packet is outside the 32-packet receive window"
        );
    }

    #[tokio::test]
    async fn bep29_local_udp_syn_state_data_and_ack_exchange() {
        let server = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let server_address = server.local_addr().unwrap();
        let client = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();

        let server_task = tokio::spawn(async move {
            let (mut connection, remote) = accept_exclusive_socket_once(&server, 40, 200, 5, 4096)
                .await
                .unwrap();
            let mut buffer = [0_u8; 128];
            let (length, source) = server.recv_from(&mut buffer).await.unwrap();
            assert_eq!(source, remote);
            let data = UtpPacket::decode(&buffer[..length]).unwrap();
            let ack = connection
                .accept_data_and_build_ack(&data, 400, 7, 4096)
                .unwrap();
            let encoded_ack = ack.encode().unwrap();
            server.send_to(&encoded_ack, remote).await.unwrap();
            assert_eq!(connection.phase, UtpConnectionPhase::Connected);
            assert_eq!(data.payload, b"hello");
        });

        let mut connection = connect_exclusive_socket_once(&client, server_address, 7, 100, 4096)
            .await
            .unwrap();
        assert_eq!(connection.phase, UtpConnectionPhase::Connected);
        let data = connection
            .send_data(b"hello".to_vec(), 300, 6, 4096)
            .unwrap();
        let encoded_data = data.encode().unwrap();
        client.send_to(&encoded_data, server_address).await.unwrap();

        let mut buffer = [0_u8; 128];
        let (length, source) = client.recv_from(&mut buffer).await.unwrap();
        assert_eq!(source, server_address);
        let ack = UtpPacket::decode(&buffer[..length]).unwrap();
        connection.accept_data_ack(&ack).unwrap();
        server_task.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_local_udp_sack_detects_and_retransmits_dropped_data() {
        let server = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let server_address = server.local_addr().unwrap();
        let client = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();

        let server_task = tokio::spawn(async move {
            let (mut connection, remote) = accept_exclusive_socket_once(&server, 40, 200, 5, 4096)
                .await
                .unwrap();
            let mut buffer = [0_u8; 128];
            for timestamp in [400, 500, 600, 700, 800] {
                let (length, source) = server.recv_from(&mut buffer).await.unwrap();
                assert_eq!(source, remote);
                let data = UtpPacket::decode(&buffer[..length]).unwrap();
                let ack = connection
                    .accept_data_and_build_ack(&data, timestamp, 7, 4096)
                    .unwrap();
                let encoded_ack = ack.encode().unwrap();
                server.send_to(&encoded_ack, remote).await.unwrap();
            }
            assert_eq!(connection.ack_nr, 6);
            assert_eq!(
                connection.take_received_payloads(),
                vec![vec![2], vec![3], vec![4], vec![5], vec![6]]
            );
        });

        let mut connection = connect_exclusive_socket_once(&client, server_address, 7, 100, 4096)
            .await
            .unwrap();
        let packets = (2_u8..=6)
            .map(|payload| connection.send_data(vec![payload], 300, 6, 4096).unwrap())
            .collect::<Vec<_>>();
        let mut buffer = [0_u8; 128];
        for packet_index in [0, 2, 3, 4] {
            let encoded_data = packets[packet_index].encode().unwrap();
            client.send_to(&encoded_data, server_address).await.unwrap();
            let (length, source) = client.recv_from(&mut buffer).await.unwrap();
            assert_eq!(source, server_address);
            let ack = UtpPacket::decode(&buffer[..length]).unwrap();
            connection.accept_data_ack(&ack).unwrap();
        }

        let retransmission = connection.prepare_retransmission(900, 8, 2048).unwrap();
        assert_eq!(retransmission.header.seq_nr, 3);
        assert_eq!(retransmission.payload, vec![3]);
        let encoded_retransmission = retransmission.encode().unwrap();
        client
            .send_to(&encoded_retransmission, server_address)
            .await
            .unwrap();
        let (length, source) = client.recv_from(&mut buffer).await.unwrap();
        assert_eq!(source, server_address);
        let final_ack = UtpPacket::decode(&buffer[..length]).unwrap();
        assert_eq!(final_ack.header.ack_nr, 6);
        connection.accept_data_ack(&final_ack).unwrap();
        assert_eq!(connection.in_flight_data_packets(), 0);
        assert_eq!(connection.transmission_count(3), None);
        server_task.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_udp_batch_driver_sends_all_packets_and_fast_retransmits_gap() {
        let server = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let server_address = server.local_addr().unwrap();
        let client = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut receiver, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        let warmup = sender.send_data(b"warmup".to_vec(), 10, 0, 4096).unwrap();
        let warmup_ack = receiver
            .accept_data_and_build_ack(&warmup, 20, 0, 4096)
            .unwrap();
        sender.accept_data_ack(&warmup_ack).unwrap();
        sender.packet_size = 1;
        sender.maximum_packet_size = 1;
        let batch = sender.queue_bytes(b"3456", 30, 0, 4096).unwrap();

        let server_task = tokio::spawn(async move {
            let mut buffer = [0_u8; 128];
            let mut remote = None;
            for expected_sequence in 3_u16..=6 {
                let (length, source) = server.recv_from(&mut buffer).await.unwrap();
                remote = Some(source);
                let packet = UtpPacket::decode(&buffer[..length]).unwrap();
                assert_eq!(packet.header.seq_nr, expected_sequence);
                if expected_sequence == 3 {
                    continue;
                }
                let acknowledgement = receiver
                    .accept_data_and_build_ack(&packet, 100 + u32::from(expected_sequence), 0, 4096)
                    .unwrap();
                server
                    .send_to(&acknowledgement.encode().unwrap(), source)
                    .await
                    .unwrap();
            }

            let (length, source) = server.recv_from(&mut buffer).await.unwrap();
            assert_eq!(Some(source), remote);
            let retransmission = UtpPacket::decode(&buffer[..length]).unwrap();
            assert_eq!(retransmission.header.seq_nr, 3);
            assert_eq!(retransmission.payload, b"3");
            let final_ack = receiver
                .accept_data_and_build_ack(&retransmission, 200, 0, 4096)
                .unwrap();
            assert_eq!(final_ack.header.ack_nr, 6);
            server
                .send_to(&final_ack.encode().unwrap(), source)
                .await
                .unwrap();
            assert_eq!(
                receiver.take_received_payloads(),
                vec![
                    b"warmup".to_vec(),
                    b"3".to_vec(),
                    b"4".to_vec(),
                    b"5".to_vec(),
                    b"6".to_vec()
                ]
            );
        });
        let mut clock_values = [103, 104, 105, 200].into_iter();

        send_batch_until_ack_on_exclusive_socket_with_clock(
            &client,
            server_address,
            &mut sender,
            &batch,
            0,
            4096,
            || clock_values.next().unwrap(),
            |_| Duration::from_secs(1),
        )
        .await
        .unwrap();
        server_task.await.unwrap();
        assert_eq!(sender.in_flight_data_packets(), 0);
        assert_eq!(sender.transmission_count(3), None);
    }

    #[tokio::test]
    async fn bep29_udp_batch_driver_accepts_empty_and_rejects_stale_batch() {
        let socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let remote = socket.local_addr().unwrap();
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();

        let empty = UtpSendBatch {
            packets: Vec::new(),
            bytes_queued: 0,
        };
        send_batch_until_ack_on_exclusive_socket_with_clock(
            &socket,
            remote,
            &mut sender,
            &empty,
            0,
            4096,
            || 0,
            |_| Duration::ZERO,
        )
        .await
        .unwrap();

        let stale = sender.queue_bytes(b"old", 10, 0, 4096).unwrap();
        let acknowledgement = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds: 20,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: stale.packets.last().unwrap().header.seq_nr,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        sender.accept_data_ack(&acknowledgement).unwrap();
        assert_eq!(
            send_batch_until_ack_on_exclusive_socket_with_clock(
                &socket,
                remote,
                &mut sender,
                &stale,
                0,
                4096,
                || 0,
                |_| Duration::ZERO,
            )
            .await
            .unwrap_err()
            .to_string(),
            "uTP send batch contains DATA that is not in flight"
        );
    }

    #[tokio::test]
    async fn bep29_udp_stream_driver_sends_multiple_window_limited_batches() {
        let server = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let server_address = server.local_addr().unwrap();
        let client = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut receiver, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        let warmup = sender.send_data(b"w".to_vec(), 10, 0, 4096).unwrap();
        let warmup_ack = receiver
            .accept_data_and_build_ack(&warmup, 20, 0, 4)
            .unwrap();
        sender.accept_data_ack(&warmup_ack).unwrap();
        sender.packet_size = 2;
        sender.maximum_packet_size = 2;
        sender.max_window = 4;
        let mut base_delay_sample = state.clone();
        base_delay_sample.header.timestamp_difference_microseconds = 0;
        sender.observe_packet_timing(&base_delay_sample, 25);

        let server_task = tokio::spawn(async move {
            let mut buffer = [0_u8; 128];
            let mut payloads = Vec::new();
            for expected_sequence in 3_u16..=7 {
                let (length, source) = server.recv_from(&mut buffer).await.unwrap();
                let packet = UtpPacket::decode(&buffer[..length]).unwrap();
                assert_eq!(packet.header.seq_nr, expected_sequence);
                payloads.push(packet.payload.clone());
                let acknowledgement = receiver
                    .accept_data_and_build_ack(
                        &packet,
                        100 + u32::from(expected_sequence),
                        UTP_CCONTROL_TARGET_MICROSECONDS,
                        4,
                    )
                    .unwrap();
                server
                    .send_to(&acknowledgement.encode().unwrap(), source)
                    .await
                    .unwrap();
            }
            assert_eq!(
                payloads,
                vec![
                    b"ab".to_vec(),
                    b"cd".to_vec(),
                    b"ef".to_vec(),
                    b"gh".to_vec(),
                    b"ij".to_vec()
                ]
            );
        });
        let mut clock_values = [30, 100, 101, 40, 102, 103, 50, 104].into_iter();

        let sent = send_bytes_until_ack_on_exclusive_socket_with_clock(
            &client,
            server_address,
            &mut sender,
            b"abcdefghij",
            0,
            4,
            || clock_values.next().unwrap(),
            |_| Duration::from_secs(1),
        )
        .await
        .unwrap();
        server_task.await.unwrap();
        assert_eq!(sent, 10);
        assert_eq!(sender.next_seq_nr, 8);
        assert_eq!(sender.in_flight_data_packets(), 0);
        assert_eq!(sender.max_window(), 4);

        sender.peer_wnd_size = 0;
        assert_eq!(
            send_bytes_until_ack_on_exclusive_socket_with_clock(
                &client,
                server_address,
                &mut sender,
                b"blocked",
                0,
                4,
                || 200,
                |_| Duration::from_secs(1),
            )
            .await
            .unwrap_err()
            .to_string(),
            "uTP byte stream has no available send window"
        );
    }

    #[tokio::test]
    async fn bep29_shared_udp_listener_routes_sessions_and_incoming_syn() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client_a = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let client_b = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let client_c = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let key_a = UtpRouteKey {
            remote: client_a.local_addr().unwrap(),
            connection_id: 7,
        };
        let key_b = UtpRouteKey {
            remote: client_b.local_addr().unwrap(),
            connection_id: 7,
        };
        let (handle, mut incoming_syn, listener_task) = spawn_utp_listener(server);
        let mut session_a = handle.register_session(key_a).await.unwrap();
        let mut session_b = handle.register_session(key_b).await.unwrap();
        assert_eq!(
            handle
                .register_session(key_a)
                .await
                .unwrap_err()
                .to_string(),
            "uTP session route is already registered"
        );

        client_a
            .send_to(&[0; UTP_HEADER_LENGTH - 1], server_address)
            .await
            .unwrap();
        for (client, timestamp) in [(&client_a, 11), (&client_b, 22)] {
            let state = UtpPacket {
                header: UtpHeader {
                    packet_type: UtpPacketType::State,
                    connection_id: 7,
                    timestamp_microseconds: timestamp,
                    timestamp_difference_microseconds: 0,
                    wnd_size: 4096,
                    seq_nr: 40,
                    ack_nr: 1,
                },
                extensions: Vec::new(),
                payload: Vec::new(),
            };
            client
                .send_to(&state.encode().unwrap(), server_address)
                .await
                .unwrap();
        }
        assert_eq!(
            session_a
                .recv()
                .await
                .unwrap()
                .header
                .timestamp_microseconds,
            11
        );
        assert_eq!(
            session_b
                .recv()
                .await
                .unwrap()
                .header
                .timestamp_microseconds,
            22
        );

        let (_, syn) = UtpConnection::initiate(9, 33, 4096);
        client_c
            .send_to(&syn.encode().unwrap(), server_address)
            .await
            .unwrap();
        let incoming = incoming_syn.recv().await.unwrap();
        assert_eq!(incoming.remote, client_c.local_addr().unwrap());
        assert_eq!(incoming.packet, syn);

        assert!(handle.unregister_session(key_a).await.unwrap());
        assert!(session_a.recv().await.is_none());
        assert!(!handle.unregister_session(key_a).await.unwrap());
        handle.shutdown().await.unwrap();
        listener_task.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_shared_listener_resets_unmatched_packet_without_reset_loop() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let (handle, _incoming_syn, listener_task) = spawn_utp_listener(server);
        let unmatched_data = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Data,
                connection_id: 17,
                timestamp_microseconds: 100,
                timestamp_difference_microseconds: 5,
                wnd_size: 4096,
                seq_nr: 9,
                ack_nr: 4,
            },
            extensions: Vec::new(),
            payload: b"stale".to_vec(),
        };

        client
            .send_to(&unmatched_data.encode().unwrap(), server_address)
            .await
            .unwrap();
        let mut buffer = [0_u8; 128];
        let (length, source) =
            tokio::time::timeout(Duration::from_secs(1), client.recv_from(&mut buffer))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(source, server_address);
        let reset = UtpPacket::decode(&buffer[..length]).unwrap();
        assert_eq!(reset.header.packet_type, UtpPacketType::Reset);
        assert_eq!(reset.header.connection_id, 17);
        assert_eq!(reset.header.timestamp_difference_microseconds, 0);
        assert_eq!(reset.header.wnd_size, 0);
        assert_eq!(reset.header.seq_nr, 4);
        assert_eq!(reset.header.ack_nr, 9);
        assert!(reset.extensions.is_empty());
        assert!(reset.payload.is_empty());

        client
            .send_to(&reset.encode().unwrap(), server_address)
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(30), client.recv_from(&mut buffer))
                .await
                .is_err()
        );

        handle.shutdown().await.unwrap();
        listener_task.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_dropped_registered_session_releases_only_its_route_generation() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let client_address = client.local_addr().unwrap();
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_socket = Arc::clone(&server);
        let server_session_handle = server_handle.clone();
        let accept_task = tokio::spawn(async move {
            accept_via_listener_at(
                &server_socket,
                &server_session_handle,
                &mut server_incoming,
                40,
                200,
                0,
                4096,
            )
            .await
            .unwrap()
        });
        let session =
            connect_via_listener_at(&client, &client_handle, server_address, 7, 100, 4096)
                .await
                .unwrap();
        let server_session = accept_task.await.unwrap();
        let key = session.route_key();
        assert_eq!(session.remote(), server_address);

        drop(session);
        let mut replacement = client_handle.register_session(key).await.unwrap();
        let state = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: key.connection_id,
                timestamp_microseconds: 300,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: 1,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        server
            .send_to(&state.encode().unwrap(), client_address)
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), replacement.recv())
                .await
                .unwrap()
                .unwrap(),
            state
        );

        client_handle.unregister_session(key).await.unwrap();
        server_handle
            .unregister_session(server_session.key)
            .await
            .unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_bounded_session_queue_drops_full_route_without_blocking_others() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client_a = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let client_b = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let key_a = UtpRouteKey {
            remote: client_a.local_addr().unwrap(),
            connection_id: 7,
        };
        let key_b = UtpRouteKey {
            remote: client_b.local_addr().unwrap(),
            connection_id: 7,
        };
        let (handle, _incoming, listener_task) = spawn_utp_listener_with_capacity(server, 1, 1);
        let mut session_a = handle.register_session(key_a).await.unwrap();
        let mut session_b = handle.register_session(key_b).await.unwrap();
        let state = |timestamp_microseconds| UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: 1,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };

        for timestamp in [11, 12] {
            client_a
                .send_to(&state(timestamp).encode().unwrap(), server_address)
                .await
                .unwrap();
        }
        client_b
            .send_to(&state(21).encode().unwrap(), server_address)
            .await
            .unwrap();
        let packet_b = tokio::time::timeout(Duration::from_secs(1), session_b.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(packet_b.header.timestamp_microseconds, 21);
        assert_eq!(
            session_a
                .recv()
                .await
                .unwrap()
                .header
                .timestamp_microseconds,
            11
        );

        client_a
            .send_to(&state(13).encode().unwrap(), server_address)
            .await
            .unwrap();
        let resumed_a = tokio::time::timeout(Duration::from_secs(1), session_a.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(resumed_a.header.timestamp_microseconds, 13);

        handle.shutdown().await.unwrap();
        listener_task.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_shared_listener_handshake_and_data_use_only_session_channels() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_socket = Arc::clone(&server);
        let server_session_handle = server_handle.clone();
        let server_task = tokio::spawn(async move {
            let mut session = accept_via_listener_at(
                &server_socket,
                &server_session_handle,
                &mut server_incoming,
                40,
                200,
                5,
                4096,
            )
            .await
            .unwrap();
            assert_eq!(session.connection.phase, UtpConnectionPhase::SynReceived);
            let data = session.packets.recv().await.unwrap();
            let acknowledgement = session
                .connection
                .accept_data_and_build_ack(&data, 400, 7, 4096)
                .unwrap();
            server_socket
                .send_to(&acknowledgement.encode().unwrap(), session.remote)
                .await
                .unwrap();
            assert_eq!(
                session.connection.take_received_payloads(),
                vec![b"hello".to_vec()]
            );
            assert!(
                server_session_handle
                    .unregister_session(session.key)
                    .await
                    .unwrap()
            );
        });

        let mut client_session =
            connect_via_listener_at(&client, &client_handle, server_address, 7, 100, 4096)
                .await
                .unwrap();
        assert_eq!(
            client_session.connection.phase,
            UtpConnectionPhase::Connected
        );
        let data = client_session
            .connection
            .send_data(b"hello".to_vec(), 300, 6, 4096)
            .unwrap();
        client
            .send_to(&data.encode().unwrap(), server_address)
            .await
            .unwrap();
        let acknowledgement = client_session.packets.recv().await.unwrap();
        client_session
            .connection
            .accept_data_ack(&acknowledgement)
            .unwrap();
        assert_eq!(client_session.connection.in_flight_data_packets(), 0);
        assert!(
            client_handle
                .unregister_session(client_session.key)
                .await
                .unwrap()
        );

        server_task.await.unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_shared_listener_connect_cleans_route_after_invalid_state() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_socket = Arc::clone(&server);
        let server_task = tokio::spawn(async move {
            let incoming = server_incoming.recv().await.unwrap();
            let (_, mut state) =
                UtpConnection::accept_syn(&incoming.packet, 40, 200, 0, 4096).unwrap();
            state.header.ack_nr = state.header.ack_nr.wrapping_add(1);
            server_socket
                .send_to(&state.encode().unwrap(), incoming.remote)
                .await
                .unwrap();
        });

        let error =
            match connect_via_listener_at(&client, &client_handle, server_address, 7, 100, 4096)
                .await
            {
                Ok(_) => panic!("invalid STATE unexpectedly completed uTP handshake"),
                Err(error) => error,
            };
        assert_eq!(
            error.to_string(),
            "uTP SYN acknowledgement has wrong ACK number"
        );
        let key = UtpRouteKey {
            remote: server_address,
            connection_id: 7,
        };
        let _replacement = client_handle.register_session(key).await.unwrap();
        assert!(client_handle.unregister_session(key).await.unwrap());

        server_task.await.unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_shared_connect_retransmits_dropped_syn_with_same_sequence() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_socket = Arc::clone(&server);
        let server_task = tokio::spawn(async move {
            let first = server_incoming.recv().await.unwrap();
            assert_eq!(first.packet.header.seq_nr, 1);
            assert_eq!(first.packet.header.timestamp_microseconds, 100);

            let second = server_incoming.recv().await.unwrap();
            assert_eq!(
                second.packet.header.connection_id,
                first.packet.header.connection_id
            );
            assert_eq!(second.packet.header.seq_nr, first.packet.header.seq_nr);
            assert_eq!(second.packet.header.timestamp_microseconds, 200);
            let (_, state) = UtpConnection::accept_syn(&second.packet, 40, 210, 0, 4096).unwrap();
            server_socket
                .send_to(&state.encode().unwrap(), second.remote)
                .await
                .unwrap();
        });
        let mut clock_values = [200].into_iter();

        let session = connect_via_listener_with_clock(
            &client,
            &client_handle,
            server_address,
            7,
            100,
            4096,
            1,
            || clock_values.next().unwrap(),
            |_| Duration::from_millis(20),
        )
        .await
        .unwrap();
        assert_eq!(session.connection.phase, UtpConnectionPhase::Connected);
        client_handle.unregister_session(session.key).await.unwrap();

        server_task.await.unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_shared_connect_timeout_unregisters_route() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, _server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));
        let key = UtpRouteKey {
            remote: server_address,
            connection_id: 7,
        };

        let result = connect_via_listener_with_clock(
            &client,
            &client_handle,
            server_address,
            7,
            100,
            4096,
            0,
            || 200,
            |_| Duration::from_millis(10),
        )
        .await;
        let error = match result {
            Ok(_) => panic!("a dropped SYN must not establish a uTP connection"),
            Err(error) => error,
        };
        assert_eq!(error.to_string(), "uTP SYN acknowledgement timed out");

        let packets = client_handle.register_session(key).await.unwrap();
        drop(packets);
        client_handle.unregister_session(key).await.unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_shared_listener_batch_driver_uses_session_channel() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_socket = Arc::clone(&server);
        let server_session_handle = server_handle.clone();
        let server_task = tokio::spawn(async move {
            let mut session = accept_via_listener_at(
                &server_socket,
                &server_session_handle,
                &mut server_incoming,
                40,
                200,
                5,
                4096,
            )
            .await
            .unwrap();
            for now in [400, 500] {
                let data = session.packets.recv().await.unwrap();
                let acknowledgement = session
                    .connection
                    .accept_data_and_build_ack(&data, now, 7, 4096)
                    .unwrap();
                server_socket
                    .send_to(&acknowledgement.encode().unwrap(), session.remote)
                    .await
                    .unwrap();
            }
            assert_eq!(
                session.connection.take_received_payloads(),
                vec![b"abc".to_vec(), b"def".to_vec()]
            );
            server_session_handle
                .unregister_session(session.key)
                .await
                .unwrap();
        });

        let mut client_session =
            connect_via_listener_at(&client, &client_handle, server_address, 7, 100, 4096)
                .await
                .unwrap();
        client_session.connection.packet_size = 3;
        client_session.connection.maximum_packet_size = 3;
        client_session.connection.max_window = 6;
        let batch = client_session
            .connection
            .queue_bytes(b"abcdef", 300, 6, 4096)
            .unwrap();
        let mut clock_values = [410, 510].into_iter();
        send_batch_via_session_with_clock(
            &client,
            &mut client_session,
            &batch,
            6,
            4096,
            || clock_values.next().unwrap(),
            |_| Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(client_session.connection.in_flight_data_packets(), 0);
        assert!(
            client_handle
                .unregister_session(client_session.key)
                .await
                .unwrap()
        );
        let closed_batch = client_session
            .connection
            .queue_bytes(b"late", 600, 0, 4096)
            .unwrap();
        assert_eq!(
            send_batch_via_session_with_clock(
                &client,
                &mut client_session,
                &closed_batch,
                0,
                4096,
                || 700,
                |_| Duration::from_secs(1),
            )
            .await
            .unwrap_err()
            .to_string(),
            "uTP session packet channel has closed"
        );

        server_task.await.unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_shared_listener_stream_driver_sends_multiple_batches() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_socket = Arc::clone(&server);
        let server_session_handle = server_handle.clone();
        let server_task = tokio::spawn(async move {
            let mut session = accept_via_listener_at(
                &server_socket,
                &server_session_handle,
                &mut server_incoming,
                40,
                200,
                0,
                4,
            )
            .await
            .unwrap();
            for now in 400..=404 {
                let data = session.packets.recv().await.unwrap();
                let acknowledgement = session
                    .connection
                    .accept_data_and_build_ack(&data, now, UTP_CCONTROL_TARGET_MICROSECONDS, 4)
                    .unwrap();
                server_socket
                    .send_to(&acknowledgement.encode().unwrap(), session.remote)
                    .await
                    .unwrap();
            }
            assert_eq!(
                session.connection.take_received_payloads(),
                vec![
                    b"ab".to_vec(),
                    b"cd".to_vec(),
                    b"ef".to_vec(),
                    b"gh".to_vec(),
                    b"ij".to_vec()
                ]
            );
            server_session_handle
                .unregister_session(session.key)
                .await
                .unwrap();
        });

        let mut session =
            connect_via_listener_at(&client, &client_handle, server_address, 7, 100, 4)
                .await
                .unwrap();
        session.connection.packet_size = 2;
        session.connection.maximum_packet_size = 2;
        session.connection.max_window = 4;
        let baseline = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds: 0,
                timestamp_difference_microseconds: 0,
                wnd_size: 4,
                seq_nr: 40,
                ack_nr: 1,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        session.connection.observe_packet_timing(&baseline, 250);
        let mut clock_values = [300, 410, 420, 500, 510, 520, 600, 610].into_iter();

        let sent = send_bytes_via_session_with_clock(
            &client,
            &mut session,
            b"abcdefghij",
            0,
            4,
            || clock_values.next().unwrap(),
            |_| Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(sent, 10);
        assert_eq!(session.connection.in_flight_data_packets(), 0);
        assert_eq!(session.connection.max_window(), 4);

        session.connection.peer_wnd_size = 0;
        assert_eq!(
            send_bytes_via_session_with_clock(
                &client,
                &mut session,
                b"blocked",
                0,
                4,
                || 700,
                |_| Duration::from_secs(1),
            )
            .await
            .unwrap_err()
            .to_string(),
            "uTP byte stream has no available send window"
        );
        client_handle.unregister_session(session.key).await.unwrap();

        server_task.await.unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_production_accept_send_and_receive_use_protocol_defaults() {
        let before = utp_now_microseconds();
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(utp_now_microseconds().wrapping_sub(before) >= 1000);

        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_socket = Arc::clone(&server);
        let server_session_handle = server_handle.clone();
        let server_task = tokio::spawn(async move {
            let mut session = accept_via_listener(
                &server_socket,
                &server_session_handle,
                &mut server_incoming,
                4096,
            )
            .await
            .unwrap();
            assert_eq!(
                receive_via_session(&server_socket, &mut session, 4096)
                    .await
                    .unwrap(),
                UtpSessionReceive::Data(vec![b"hello".to_vec()])
            );
        });

        let mut session = connect_via_listener(&client, &client_handle, server_address, 4096)
            .await
            .unwrap();
        assert_eq!(
            send_bytes_via_session(&client, &mut session, b"hello", 4096)
                .await
                .unwrap(),
            5
        );
        assert_eq!(
            send_bytes_via_session(&client, &mut session, b"", 4096)
                .await
                .unwrap(),
            0
        );
        assert_eq!(session.connection.in_flight_data_packets(), 0);

        server_task.await.unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_production_api_completes_graceful_session_lifecycle() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_socket = Arc::clone(&server);
        let server_session_handle = server_handle.clone();
        let server_task = tokio::spawn(async move {
            let mut session = accept_via_listener(
                &server_socket,
                &server_session_handle,
                &mut server_incoming,
                4096,
            )
            .await
            .unwrap();
            assert_eq!(
                receive_via_session(&server_socket, &mut session, 4096)
                    .await
                    .unwrap(),
                UtpSessionReceive::Data(vec![b"complete".to_vec()])
            );
            assert_eq!(
                receive_via_session(&server_socket, &mut session, 4096)
                    .await
                    .unwrap(),
                UtpSessionReceive::Eof
            );
            assert_eq!(session.connection.phase, UtpConnectionPhase::Closed);
            server_session_handle
                .unregister_session(session.key)
                .await
                .unwrap();
        });

        let mut session = connect_via_listener(&client, &client_handle, server_address, 4096)
            .await
            .unwrap();
        let key = session.key;
        assert_eq!(
            send_bytes_via_session(&client, &mut session, b"complete", 4096)
                .await
                .unwrap(),
            8
        );
        close_via_session(&client, &client_handle, &mut session, 4096)
            .await
            .unwrap();
        assert_eq!(session.connection.phase, UtpConnectionPhase::Closed);
        let replacement = client_handle.register_session(key).await.unwrap();
        drop(replacement);
        client_handle.unregister_session(key).await.unwrap();

        server_task.await.unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_shared_session_close_acknowledges_fin_and_unregisters_route() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_socket = Arc::clone(&server);
        let server_session_handle = server_handle.clone();
        let server_task = tokio::spawn(async move {
            let mut session = accept_via_listener_at(
                &server_socket,
                &server_session_handle,
                &mut server_incoming,
                40,
                200,
                0,
                4096,
            )
            .await
            .unwrap();
            let data = session.packets.recv().await.unwrap();
            let acknowledgement = session
                .connection
                .accept_data_and_build_ack(&data, 300, 0, 4096)
                .unwrap();
            server_socket
                .send_to(&acknowledgement.encode().unwrap(), session.remote)
                .await
                .unwrap();

            let fin = session.packets.recv().await.unwrap();
            let acknowledgement = session
                .connection
                .accept_fin_and_build_ack(&fin, 400, 0, 4096)
                .unwrap();
            server_socket
                .send_to(&acknowledgement.encode().unwrap(), session.remote)
                .await
                .unwrap();
            assert_eq!(session.connection.phase, UtpConnectionPhase::Closed);
            server_session_handle
                .unregister_session(session.key)
                .await
                .unwrap();
        });

        let mut session =
            connect_via_listener_at(&client, &client_handle, server_address, 7, 100, 4096)
                .await
                .unwrap();
        send_bytes_via_session_with_clock(
            &client,
            &mut session,
            b"ready",
            0,
            4096,
            || 300,
            |_| Duration::from_secs(1),
        )
        .await
        .unwrap();
        close_via_session_with_clock(
            &client,
            &client_handle,
            &mut session,
            350,
            0,
            4096,
            1,
            || 1_000_000,
            |_| Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(session.connection.phase, UtpConnectionPhase::Closed);

        let packets = client_handle.register_session(session.key).await.unwrap();
        drop(packets);
        client_handle.unregister_session(session.key).await.unwrap();
        server_task.await.unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_shared_session_close_timeout_unregisters_route() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_socket = Arc::clone(&server);
        let server_session_handle = server_handle.clone();
        let server_task = tokio::spawn(async move {
            let mut session = accept_via_listener_at(
                &server_socket,
                &server_session_handle,
                &mut server_incoming,
                40,
                200,
                0,
                4096,
            )
            .await
            .unwrap();
            let fin = session.packets.recv().await.unwrap();
            assert_eq!(fin.header.packet_type, UtpPacketType::Fin);
            server_session_handle
                .unregister_session(session.key)
                .await
                .unwrap();
        });

        let mut session =
            connect_via_listener_at(&client, &client_handle, server_address, 7, 100, 4096)
                .await
                .unwrap();
        let result = close_via_session_with_clock(
            &client,
            &client_handle,
            &mut session,
            300,
            0,
            4096,
            0,
            || 1_000_000,
            |_| Duration::from_millis(10),
        )
        .await;
        assert_eq!(
            result.unwrap_err().to_string(),
            "uTP FIN acknowledgement timed out"
        );

        let packets = client_handle.register_session(session.key).await.unwrap();
        drop(packets);
        client_handle.unregister_session(session.key).await.unwrap();
        server_task.await.unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_close_driver_buffers_in_flight_peer_data_before_fin_ack() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_socket = Arc::clone(&server);
        let server_session_handle = server_handle.clone();
        let server_task = tokio::spawn(async move {
            let mut session = accept_via_listener_at(
                &server_socket,
                &server_session_handle,
                &mut server_incoming,
                40,
                200,
                0,
                4096,
            )
            .await
            .unwrap();
            assert!(matches!(
                receive_via_session_at(&server_socket, &mut session, 250, 0, 4096)
                    .await
                    .unwrap(),
                UtpSessionReceive::Data(_)
            ));

            let fin = session.packets.recv().await.unwrap();
            assert_eq!(fin.header.packet_type, UtpPacketType::Fin);
            let delayed_data = session
                .connection
                .send_data(b"before-fin".to_vec(), 310, 0, 4096)
                .unwrap();
            server_socket
                .send_to(&delayed_data.encode().unwrap(), session.remote)
                .await
                .unwrap();
            let fin_ack = UtpPacket {
                header: UtpHeader {
                    packet_type: UtpPacketType::State,
                    connection_id: session.connection.send_connection_id,
                    timestamp_microseconds: 320,
                    timestamp_difference_microseconds: 0,
                    wnd_size: 4096,
                    seq_nr: delayed_data.header.seq_nr,
                    ack_nr: fin.header.seq_nr,
                },
                extensions: Vec::new(),
                payload: Vec::new(),
            };
            server_socket
                .send_to(&fin_ack.encode().unwrap(), session.remote)
                .await
                .unwrap();
        });

        let mut session =
            connect_via_listener_at(&client, &client_handle, server_address, 7, 100, 4096)
                .await
                .unwrap();
        send_bytes_via_session_with_clock(
            &client,
            &mut session,
            b"warmup",
            0,
            4096,
            || 220,
            |_| Duration::from_secs(1),
        )
        .await
        .unwrap();
        let mut now = [330, 340].into_iter();
        close_via_session_with_clock(
            &client,
            &client_handle,
            &mut session,
            300,
            0,
            4096,
            1,
            || now.next().unwrap(),
            |_| Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(session.connection.phase, UtpConnectionPhase::Closed);
        assert_eq!(
            receive_via_session_at(&client, &mut session, 350, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::Data(vec![b"before-fin".to_vec()])
        );

        server_task.await.unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[test]
    fn bep29_fin_sent_distinguishes_data_ack_from_fin_ack() {
        let (mut connection, _) = UtpConnection::initiate(7, 100, 4096);
        let handshake = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds: 110,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: 1,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        connection.complete_initiator_handshake(&handshake).unwrap();
        let data = connection
            .send_data(b"pending".to_vec(), 120, 0, 4096)
            .unwrap();
        let fin = connection.send_fin(130, 0, 4096).unwrap();

        let data_ack = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds: 140,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: data.header.seq_nr,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        connection.accept_data_ack(&data_ack).unwrap();
        assert_eq!(connection.phase, UtpConnectionPhase::FinSent);
        assert_eq!(connection.in_flight_data_packets(), 0);

        let fin_ack = UtpPacket {
            header: UtpHeader {
                ack_nr: fin.header.seq_nr,
                ..data_ack.header
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        connection.accept_fin_ack(&fin_ack).unwrap();
        assert_eq!(connection.phase, UtpConnectionPhase::Closed);
    }

    #[tokio::test]
    async fn bep29_simultaneous_fin_closes_both_sessions() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_session = accept_via_listener_at(
            &server,
            &server_handle,
            &mut server_incoming,
            40,
            200,
            0,
            4096,
        );
        let client_session =
            connect_via_listener_at(&client, &client_handle, server_address, 7, 100, 4096);
        let (client_session, server_session) = tokio::join!(client_session, server_session);
        let mut client_session = client_session.unwrap();
        let mut server_session = server_session.unwrap();

        let warmup = client_session
            .connection
            .send_data(b"warmup".to_vec(), 210, 0, 4096)
            .unwrap();
        client
            .send_to(&warmup.encode().unwrap(), server_address)
            .await
            .unwrap();
        assert!(matches!(
            receive_via_session_at(&server, &mut server_session, 220, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::Data(_)
        ));
        assert_eq!(
            receive_via_session_at(&client, &mut client_session, 230, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::State
        );

        let client_close = close_via_session_with_clock(
            &client,
            &client_handle,
            &mut client_session,
            300,
            0,
            4096,
            1,
            || 400,
            |_| Duration::from_secs(1),
        );
        let server_close = close_via_session_with_clock(
            &server,
            &server_handle,
            &mut server_session,
            300,
            0,
            4096,
            1,
            || 400,
            |_| Duration::from_secs(1),
        );
        let (client_close, server_close) = tokio::join!(client_close, server_close);
        client_close.unwrap();
        server_close.unwrap();
        assert_eq!(client_session.connection.phase, UtpConnectionPhase::Closed);
        assert_eq!(server_session.connection.phase, UtpConnectionPhase::Closed);
        assert_eq!(
            receive_via_session_at(&client, &mut client_session, 500, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::Eof
        );
        assert_eq!(
            receive_via_session_at(&server, &mut server_session, 500, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::Eof
        );

        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_crossed_fin_retransmits_local_fin_until_acknowledged() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_socket = Arc::clone(&server);
        let server_session_handle = server_handle.clone();
        let server_task = tokio::spawn(async move {
            let mut session = accept_via_listener_at(
                &server_socket,
                &server_session_handle,
                &mut server_incoming,
                40,
                200,
                0,
                4096,
            )
            .await
            .unwrap();
            assert!(matches!(
                receive_via_session_at(&server_socket, &mut session, 230, 0, 4096)
                    .await
                    .unwrap(),
                UtpSessionReceive::Data(_)
            ));

            let first_fin = session.packets.recv().await.unwrap();
            assert_eq!(first_fin.header.packet_type, UtpPacketType::Fin);
            let peer_fin = session.connection.send_fin(310, 0, 4096).unwrap();
            server_socket
                .send_to(&peer_fin.encode().unwrap(), session.remote)
                .await
                .unwrap();

            let peer_fin_ack = session.packets.recv().await.unwrap();
            assert_eq!(peer_fin_ack.header.packet_type, UtpPacketType::State);
            assert_eq!(peer_fin_ack.header.ack_nr, peer_fin.header.seq_nr);

            let retransmitted_fin = session.packets.recv().await.unwrap();
            assert_eq!(retransmitted_fin.header.packet_type, UtpPacketType::Fin);
            assert_eq!(retransmitted_fin.header.seq_nr, first_fin.header.seq_nr);
            assert_ne!(
                retransmitted_fin.header.timestamp_microseconds,
                first_fin.header.timestamp_microseconds
            );
            let final_ack = UtpPacket {
                header: UtpHeader {
                    packet_type: UtpPacketType::State,
                    connection_id: session.connection.send_connection_id,
                    timestamp_microseconds: 1_600_000,
                    timestamp_difference_microseconds: 0,
                    wnd_size: 4096,
                    seq_nr: peer_fin.header.seq_nr,
                    ack_nr: retransmitted_fin.header.seq_nr,
                },
                extensions: Vec::new(),
                payload: Vec::new(),
            };
            server_socket
                .send_to(&final_ack.encode().unwrap(), session.remote)
                .await
                .unwrap();
        });

        let mut session =
            connect_via_listener_at(&client, &client_handle, server_address, 7, 100, 4096)
                .await
                .unwrap();
        send_bytes_via_session_with_clock(
            &client,
            &mut session,
            b"warmup",
            0,
            4096,
            || 220,
            |_| Duration::from_secs(1),
        )
        .await
        .unwrap();
        let mut now = [400, 1_500_000, 1_600_000].into_iter();
        close_via_session_with_clock(
            &client,
            &client_handle,
            &mut session,
            300,
            0,
            4096,
            1,
            || now.next().unwrap(),
            |_| Duration::from_millis(20),
        )
        .await
        .unwrap();
        assert_eq!(session.connection.phase, UtpConnectionPhase::Closed);
        assert_eq!(
            receive_via_session_at(&client, &mut session, 1_700_000, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::Eof
        );

        server_task.await.unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_duplicate_fin_is_idempotently_acknowledged_after_lost_state() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_socket = Arc::clone(&server);
        let server_session_handle = server_handle.clone();
        let server_task = tokio::spawn(async move {
            let mut session = accept_via_listener_at(
                &server_socket,
                &server_session_handle,
                &mut server_incoming,
                40,
                200,
                0,
                4096,
            )
            .await
            .unwrap();
            assert!(matches!(
                receive_via_session_at(&server_socket, &mut session, 230, 0, 4096)
                    .await
                    .unwrap(),
                UtpSessionReceive::Data(_)
            ));

            let first_fin = session.packets.recv().await.unwrap();
            let dropped_ack = session
                .connection
                .accept_fin_and_build_ack(&first_fin, 310, 0, 4096)
                .unwrap();
            assert_eq!(session.connection.phase, UtpConnectionPhase::Closed);
            assert_eq!(dropped_ack.header.ack_nr, first_fin.header.seq_nr);

            assert_eq!(
                receive_via_session_at(&server_socket, &mut session, 1_500_000, 0, 4096)
                    .await
                    .unwrap(),
                UtpSessionReceive::Pending
            );
            assert_eq!(session.connection.phase, UtpConnectionPhase::Closed);
            assert_eq!(
                session.connection.eof_packet_sequence(),
                Some(first_fin.header.seq_nr)
            );
        });

        let mut session =
            connect_via_listener_at(&client, &client_handle, server_address, 7, 100, 4096)
                .await
                .unwrap();
        send_bytes_via_session_with_clock(
            &client,
            &mut session,
            b"warmup",
            0,
            4096,
            || 220,
            |_| Duration::from_secs(1),
        )
        .await
        .unwrap();
        let mut now = [1_500_000, 1_600_000].into_iter();
        close_via_session_with_clock(
            &client,
            &client_handle,
            &mut session,
            300,
            0,
            4096,
            1,
            || now.next().unwrap(),
            |_| Duration::from_millis(20),
        )
        .await
        .unwrap();
        assert_eq!(session.connection.phase, UtpConnectionPhase::Closed);

        server_task.await.unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_close_linger_reacknowledges_late_duplicate_fin_then_unregisters() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_socket = Arc::clone(&server);
        let server_session_handle = server_handle.clone();
        let server_task = tokio::spawn(async move {
            let mut session = accept_via_listener_at(
                &server_socket,
                &server_session_handle,
                &mut server_incoming,
                40,
                200,
                0,
                4096,
            )
            .await
            .unwrap();
            assert!(matches!(
                receive_via_session_at(&server_socket, &mut session, 230, 0, 4096)
                    .await
                    .unwrap(),
                UtpSessionReceive::Data(_)
            ));

            let client_fin = session.packets.recv().await.unwrap();
            let peer_fin = session.connection.send_fin(310, 0, 4096).unwrap();
            server_socket
                .send_to(&peer_fin.encode().unwrap(), session.remote)
                .await
                .unwrap();
            let dropped_peer_fin_ack = session.packets.recv().await.unwrap();
            assert_eq!(dropped_peer_fin_ack.header.ack_nr, peer_fin.header.seq_nr);

            let client_fin_ack = UtpPacket {
                header: UtpHeader {
                    packet_type: UtpPacketType::State,
                    connection_id: session.connection.send_connection_id,
                    timestamp_microseconds: 320,
                    timestamp_difference_microseconds: 0,
                    wnd_size: 4096,
                    seq_nr: peer_fin.header.seq_nr,
                    ack_nr: client_fin.header.seq_nr,
                },
                extensions: Vec::new(),
                payload: Vec::new(),
            };
            server_socket
                .send_to(&client_fin_ack.encode().unwrap(), session.remote)
                .await
                .unwrap();

            let reset = session.connection.send_reset(330, 0, 4096).unwrap();
            server_socket
                .send_to(&reset.encode().unwrap(), session.remote)
                .await
                .unwrap();

            tokio::time::sleep(Duration::from_millis(5)).await;
            server_socket
                .send_to(&peer_fin.encode().unwrap(), session.remote)
                .await
                .unwrap();
            let repeated_ack = tokio::time::timeout(Duration::from_secs(1), session.packets.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(repeated_ack.header.packet_type, UtpPacketType::State);
            assert_eq!(repeated_ack.header.ack_nr, peer_fin.header.seq_nr);
        });

        let mut session =
            connect_via_listener_at(&client, &client_handle, server_address, 7, 100, 4096)
                .await
                .unwrap();
        send_bytes_via_session_with_clock(
            &client,
            &mut session,
            b"warmup",
            0,
            4096,
            || 220,
            |_| Duration::from_secs(1),
        )
        .await
        .unwrap();
        let key = session.key;
        let mut now = [400, 410, 420].into_iter();
        close_via_session_with_linger_and_clock(
            &client,
            &client_handle,
            &mut session,
            300,
            0,
            4096,
            1,
            Duration::from_millis(30),
            || now.next().unwrap(),
            |_| Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(session.connection.phase, UtpConnectionPhase::Closed);
        let replacement = client_handle.register_session(key).await.unwrap();
        drop(replacement);
        client_handle.unregister_session(key).await.unwrap();

        server_task.await.unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[test]
    fn bep29_default_close_linger_tracks_rto_with_resource_bounds() {
        assert_eq!(recommended_close_linger(100), Duration::from_millis(500));
        assert_eq!(recommended_close_linger(1000), Duration::from_secs(1));
        assert_eq!(recommended_close_linger(3000), Duration::from_secs(3));
        assert_eq!(recommended_close_linger(30_000), Duration::from_secs(5));
    }

    #[tokio::test]
    async fn bep29_shared_session_abort_sends_reset_and_unregisters_route() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_socket = Arc::clone(&server);
        let server_session_handle = server_handle.clone();
        let server_task = tokio::spawn(async move {
            let mut session = accept_via_listener_at(
                &server_socket,
                &server_session_handle,
                &mut server_incoming,
                40,
                200,
                0,
                4096,
            )
            .await
            .unwrap();
            let reset = session.packets.recv().await.unwrap();
            session.connection.accept_reset(&reset, 400).unwrap();
            assert_eq!(session.connection.phase, UtpConnectionPhase::Reset);
            server_session_handle
                .unregister_session(session.key)
                .await
                .unwrap();
        });

        let mut session =
            connect_via_listener_at(&client, &client_handle, server_address, 7, 100, 4096)
                .await
                .unwrap();
        abort_via_session(&client, &client_handle, &mut session, 4096)
            .await
            .unwrap();
        assert_eq!(session.connection.phase, UtpConnectionPhase::Reset);

        let packets = client_handle.register_session(session.key).await.unwrap();
        drop(packets);
        client_handle.unregister_session(session.key).await.unwrap();
        server_task.await.unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_shared_session_abort_error_still_unregisters_route() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_socket = Arc::clone(&server);
        let server_session_handle = server_handle.clone();
        let server_task = tokio::spawn(async move {
            let session = accept_via_listener_at(
                &server_socket,
                &server_session_handle,
                &mut server_incoming,
                40,
                200,
                0,
                4096,
            )
            .await
            .unwrap();
            server_session_handle
                .unregister_session(session.key)
                .await
                .unwrap();
        });

        let mut session =
            connect_via_listener_at(&client, &client_handle, server_address, 7, 100, 4096)
                .await
                .unwrap();
        let key = session.key;
        session.connection.phase = UtpConnectionPhase::Closed;
        assert_eq!(
            abort_via_session_at(&client, &client_handle, &mut session, 300, 0, 4096)
                .await
                .unwrap_err()
                .to_string(),
            "uTP socket is already terminated"
        );

        let packets = client_handle.register_session(key).await.unwrap();
        drop(packets);
        client_handle.unregister_session(key).await.unwrap();
        server_task.await.unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_session_receive_driver_handles_data_state_and_fin() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_session = accept_via_listener_at(
            &server,
            &server_handle,
            &mut server_incoming,
            40,
            200,
            0,
            4096,
        );
        let client_session =
            connect_via_listener_at(&client, &client_handle, server_address, 7, 100, 4096);
        let (client_session, server_session) = tokio::join!(client_session, server_session);
        let mut client_session = client_session.unwrap();
        let mut server_session = server_session.unwrap();

        let data = client_session
            .connection
            .send_data(b"hello".to_vec(), 300, 0, 4096)
            .unwrap();
        client
            .send_to(&data.encode().unwrap(), server_address)
            .await
            .unwrap();
        assert_eq!(
            receive_via_session_at(&server, &mut server_session, 310, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::Data(vec![b"hello".to_vec()])
        );
        assert_eq!(
            receive_via_session_at(&client, &mut client_session, 320, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::State
        );
        assert_eq!(client_session.connection.in_flight_data_packets(), 0);

        let fin = client_session.connection.send_fin(400, 0, 4096).unwrap();
        client
            .send_to(&fin.encode().unwrap(), server_address)
            .await
            .unwrap();
        assert_eq!(
            receive_via_session_at(&server, &mut server_session, 410, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::Eof
        );
        assert_eq!(
            receive_via_session_at(&client, &mut client_session, 420, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::Eof
        );

        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_session_receive_driver_reports_peer_reset() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_session = accept_via_listener_at(
            &server,
            &server_handle,
            &mut server_incoming,
            40,
            200,
            0,
            4096,
        );
        let client_session =
            connect_via_listener_at(&client, &client_handle, server_address, 7, 100, 4096);
        let (client_session, server_session) = tokio::join!(client_session, server_session);
        let mut client_session = client_session.unwrap();
        let mut server_session = server_session.unwrap();
        let reset = client_session.connection.send_reset(300, 0, 4096).unwrap();
        client
            .send_to(&reset.encode().unwrap(), server_address)
            .await
            .unwrap();

        assert_eq!(
            receive_via_session_at(&server, &mut server_session, 310, 0, 4096)
                .await
                .unwrap_err()
                .to_string(),
            "uTP connection reset by peer"
        );
        assert_eq!(server_session.connection.phase, UtpConnectionPhase::Reset);

        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_send_driver_buffers_inbound_data_while_waiting_for_ack() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));

        let server_socket = Arc::clone(&server);
        let server_session_handle = server_handle.clone();
        let server_task = tokio::spawn(async move {
            let mut session = accept_via_listener_at(
                &server_socket,
                &server_session_handle,
                &mut server_incoming,
                40,
                200,
                0,
                4096,
            )
            .await
            .unwrap();
            assert_eq!(
                receive_via_session_at(&server_socket, &mut session, 230, 0, 4096)
                    .await
                    .unwrap(),
                UtpSessionReceive::Data(vec![b"warmup".to_vec()])
            );
            let outbound = session
                .connection
                .send_data(b"from-server".to_vec(), 250, 0, 4096)
                .unwrap();
            server_socket
                .send_to(&outbound.encode().unwrap(), session.remote)
                .await
                .unwrap();
            assert_eq!(
                receive_via_session_at(&server_socket, &mut session, 310, 0, 4096)
                    .await
                    .unwrap(),
                UtpSessionReceive::Data(vec![b"from-client".to_vec()])
            );
            assert_eq!(
                receive_via_session_at(&server_socket, &mut session, 330, 0, 4096)
                    .await
                    .unwrap(),
                UtpSessionReceive::State
            );
            assert_eq!(session.connection.in_flight_data_packets(), 0);
        });

        let mut session =
            connect_via_listener_at(&client, &client_handle, server_address, 7, 100, 4096)
                .await
                .unwrap();
        send_bytes_via_session_with_clock(
            &client,
            &mut session,
            b"warmup",
            0,
            4096,
            || 220,
            |_| Duration::from_secs(1),
        )
        .await
        .unwrap();
        let batch = session
            .connection
            .queue_bytes(b"from-client", 300, 0, 4096)
            .unwrap();
        let mut now = [320, 340].into_iter();
        send_batch_via_session_with_clock(
            &client,
            &mut session,
            &batch,
            0,
            4096,
            || now.next().unwrap(),
            |_| Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(
            receive_via_session_at(&client, &mut session, 350, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::Data(vec![b"from-server".to_vec()])
        );

        server_task.await.unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_tokio_timeout_driver_retransmits_dropped_data_and_accepts_ack() {
        let server = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let server_address = server.local_addr().unwrap();
        let client = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut receiver, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        let data = sender.send_data(b"retry".to_vec(), 0, 0, 4096).unwrap();

        let server_task = tokio::spawn(async move {
            let mut buffer = [0_u8; 128];
            let (_, remote) = server.recv_from(&mut buffer).await.unwrap();
            let (length, retransmission_source) = server.recv_from(&mut buffer).await.unwrap();
            assert_eq!(retransmission_source, remote);
            let retransmission = UtpPacket::decode(&buffer[..length]).unwrap();
            assert_eq!(retransmission.header.seq_nr, 2);
            assert_eq!(retransmission.header.timestamp_microseconds, 1_000_000);
            assert_eq!(retransmission.payload, b"retry");
            let acknowledgement = receiver
                .accept_data_and_build_ack(&retransmission, 1_010_000, 0, 4096)
                .unwrap();
            let encoded_acknowledgement = acknowledgement.encode().unwrap();
            server
                .send_to(&encoded_acknowledgement, remote)
                .await
                .unwrap();
        });
        let mut clock_values = [1_000_000, 1_010_000].into_iter();

        send_data_until_ack_on_exclusive_socket_with_clock(
            &client,
            server_address,
            &mut sender,
            data,
            0,
            4096,
            || clock_values.next().unwrap(),
            |_| Duration::from_millis(20),
        )
        .await
        .unwrap();
        server_task.await.unwrap();
        assert_eq!(sender.in_flight_data_packets(), 0);
        assert_eq!(sender.consecutive_timeouts(), 0);
        assert_eq!(sender.packet_size(), 250);
        assert_eq!(sender.max_window(), 250);
    }
}
