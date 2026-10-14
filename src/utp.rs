use std::collections::{HashMap, HashSet, VecDeque};
use std::error::Error;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream, ReadBuf};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

pub type UtpError = Box<dyn Error + Send + Sync + 'static>;

pub const UTP_VERSION: u8 = 1;
pub const UTP_HEADER_LENGTH: usize = 20;
pub const UTP_MIN_PACKET_SIZE: usize = 150;
pub const UTP_DEFAULT_MAX_PAYLOAD_SIZE: usize = 1200;
pub const UTP_BASE_DELAY_WINDOW_MICROSECONDS: u32 = 120_000_000;
pub const UTP_CCONTROL_TARGET_MICROSECONDS: u32 = 100_000;
pub const UTP_MAX_CWND_INCREASE_BYTES_PER_RTT: usize = 3000;
pub const UTP_SESSION_CHANNEL_CAPACITY: usize = UTP_SACK_WINDOW_PACKETS as usize;
pub const UTP_INCOMING_SYN_CHANNEL_CAPACITY: usize = 64;
pub const UTP_STREAM_BUFFER_CAPACITY: usize = 1024 * 1024;
const UTP_SACK_WINDOW_PACKETS: u16 = 1024;
pub const UTP_SYN_MAX_RETRANSMISSIONS: u32 = 3;
pub const UTP_DEFAULT_CLOSE_LINGER_MIN_MS: u64 = 500;
pub const UTP_DEFAULT_CLOSE_LINGER_MAX_MS: u64 = 5000;
// Largest whole-millisecond interval representable by the 32-bit microsecond clock.
const UTP_MAX_RETRANSMISSION_TIMEOUT_MS: u64 = 4_294_967;

static UTP_CLOCK_EPOCH: OnceLock<Instant> = OnceLock::new();

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum UtpSequenceRelation {
    Equal,
    Ahead(u16),
    Behind,
    Ambiguous,
}

fn compare_utp_sequence(reference: u16, candidate: u16) -> UtpSequenceRelation {
    match candidate.wrapping_sub(reference) {
        0 => UtpSequenceRelation::Equal,
        distance @ 1..=32767 => UtpSequenceRelation::Ahead(distance),
        32768 => UtpSequenceRelation::Ambiguous,
        32769..=u16::MAX => UtpSequenceRelation::Behind,
    }
}

fn packet_rtt_milliseconds(sent_microseconds: u32, now_microseconds: u32) -> u64 {
    u64::from(now_microseconds.wrapping_sub(sent_microseconds)) / 1000
}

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
    fn validate_extensions(&self) -> Result<(), UtpError> {
        for extension in &self.extensions {
            extension.validate()?;
        }
        Ok(())
    }

    pub fn encode(&self) -> Result<Vec<u8>, UtpError> {
        self.validate_extensions()?;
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
    last_acked_fin_seq_nr: Option<u16>,
    eof_pkt: Option<u16>,
    pending_fin_payload: Option<Vec<u8>>,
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
            last_acked_fin_seq_nr: None,
            eof_pkt: None,
            pending_fin_payload: None,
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
            packet_size: (wnd_size as usize).min(UTP_DEFAULT_MAX_PAYLOAD_SIZE),
            maximum_packet_size: (wnd_size as usize).min(UTP_DEFAULT_MAX_PAYLOAD_SIZE),
            max_window: (wnd_size as usize).min(UTP_DEFAULT_MAX_PAYLOAD_SIZE),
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
        syn.validate_extensions()?;

        let connection = Self {
            send_connection_id: syn.header.connection_id,
            receive_connection_id: syn.header.connection_id.wrapping_add(1),
            next_seq_nr: initial_seq_nr,
            ack_nr: syn.header.seq_nr,
            phase: UtpConnectionPhase::SynReceived,
            syn_seq_nr: syn.header.seq_nr,
            in_flight_fin: None,
            last_acked_fin_seq_nr: None,
            eof_pkt: None,
            pending_fin_payload: None,
            in_flight_data: VecDeque::new(),
            out_of_order_data: Vec::new(),
            received_payloads: VecDeque::new(),
            last_duplicate_ack_nr: None,
            duplicate_ack_count: 0,
            pending_retransmissions: VecDeque::new(),
            transmission_counts: HashMap::new(),
            last_cumulative_data_ack_nr: initial_seq_nr.wrapping_sub(1),
            rtt_ms: 0,
            rtt_var_ms: 0,
            retransmission_timeout_ms: 1000,
            last_activity_microseconds: timestamp_microseconds,
            consecutive_timeouts: 0,
            packet_size: (wnd_size as usize).min(UTP_DEFAULT_MAX_PAYLOAD_SIZE),
            maximum_packet_size: (wnd_size as usize).min(UTP_DEFAULT_MAX_PAYLOAD_SIZE),
            max_window: (wnd_size as usize).min(UTP_DEFAULT_MAX_PAYLOAD_SIZE),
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
        state.validate_extensions()?;

        self.ack_nr = state.header.seq_nr.wrapping_sub(1);
        self.peer_wnd_size = state.header.wnd_size as usize;
        self.phase = UtpConnectionPhase::Connected;
        Ok(())
    }

    pub fn complete_initiator_handshake_at(
        &mut self,
        state: &UtpPacket,
        now_microseconds: u32,
    ) -> Result<(), UtpError> {
        self.complete_initiator_handshake(state)?;
        self.observe_packet_timing(state, now_microseconds);
        self.last_activity_microseconds = now_microseconds;
        self.consecutive_timeouts = 0;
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
        data.validate_extensions()?;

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
                wnd_size: self.available_receive_window(wnd_size),
                seq_nr,
                ack_nr: self.ack_nr,
            },
            extensions: self.selective_ack_extensions(),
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
                wnd_size: self.available_receive_window(wnd_size),
                seq_nr,
                ack_nr: self.ack_nr,
            },
            extensions: self.selective_ack_extensions(),
            payload: Vec::new(),
        };
        self.in_flight_fin = Some(fin.clone());
        self.transmission_counts.insert(seq_nr, 1);
        self.phase = UtpConnectionPhase::FinSent;
        self.last_activity_microseconds = timestamp_microseconds;
        Ok(fin)
    }

    // Packet-level tolerance belongs before the strict close transition. Never
    // let an unrelated/stale FIN mutate ACK, flow control, timing or EOF state.
    fn ignored_connected_fin(&self, fin: &UtpPacket) -> Result<Option<&'static str>, UtpError> {
        if fin.header.packet_type != UtpPacketType::Fin {
            return Err("uTP close requires an ST_FIN packet".into());
        }
        if fin.header.connection_id != self.receive_connection_id {
            return Err("uTP FIN packet has wrong connection ID".into());
        }
        fin.validate_extensions()?;
        if self.phase != UtpConnectionPhase::Connected
            || self.in_flight_fin.is_some()
            || self.eof_pkt.is_some()
        {
            return Ok(None);
        }
        let seq = compare_utp_sequence(self.ack_nr, fin.header.seq_nr);
        let ack = compare_utp_sequence(self.last_cumulative_data_ack_nr, fin.header.ack_nr);
        if seq == UtpSequenceRelation::Ambiguous || ack == UtpSequenceRelation::Ambiguous {
            return Ok(None);
        }
        // Keep the three duplicate-ACK tolerance used by libtorrent. A future
        // ACK is only known invalid relative to the last packet actually sent.
        if ack == UtpSequenceRelation::Behind
            && self
                .last_cumulative_data_ack_nr
                .wrapping_sub(fin.header.ack_nr)
                > 3
        {
            return Ok(Some("stale_ack"));
        }
        if matches!(
            compare_utp_sequence(self.next_seq_nr.wrapping_sub(1), fin.header.ack_nr),
            UtpSequenceRelation::Ahead(_)
        ) {
            return Ok(Some("unsent_ack"));
        }
        if matches!(
            seq,
            UtpSequenceRelation::Equal | UtpSequenceRelation::Behind
        ) || matches!(seq, UtpSequenceRelation::Ahead(distance) if distance > 1025)
        {
            return Ok(Some("outside_receive_window"));
        }
        Ok(None)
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
        if fin.header.connection_id != self.receive_connection_id {
            return Err("uTP FIN packet has wrong connection ID".into());
        }
        fin.validate_extensions()?;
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
        let acknowledged_local_fin = self
            .in_flight_fin
            .as_ref()
            .filter(|local_fin| local_fin.header.seq_nr == fin.header.ack_nr)
            .map(|local_fin| {
                let sent_once = self.transmission_counts.get(&local_fin.header.seq_nr) == Some(&1);
                (
                    local_fin.header.seq_nr,
                    local_fin.header.timestamp_microseconds,
                    sent_once,
                )
            });
        let sequence_relation = compare_utp_sequence(self.ack_nr, fin.header.seq_nr);

        if !duplicate_fin {
            match sequence_relation {
                UtpSequenceRelation::Ahead(1) => {}
                UtpSequenceRelation::Ahead(forward_distance @ 2..=1025) => {
                    if self.out_of_order_data.iter().any(|packet| {
                        matches!(
                            compare_utp_sequence(self.ack_nr, packet.header.seq_nr),
                            UtpSequenceRelation::Ahead(data_distance)
                                if data_distance > forward_distance
                        )
                    }) {
                        return Err("uTP FIN packet precedes already received DATA".into());
                    }
                }
                UtpSequenceRelation::Equal
                | UtpSequenceRelation::Behind
                | UtpSequenceRelation::Ambiguous
                | UtpSequenceRelation::Ahead(_) => {
                    return Err("uTP FIN packet is outside the 1024-packet receive window".into());
                }
            }
        }
        let data_ack_observed_timing = !self.in_flight_data.is_empty();
        if data_ack_observed_timing {
            self.accept_data_ack_at(fin, Some(timestamp_microseconds))?;
        }

        if !duplicate_fin {
            self.eof_pkt = Some(fin.header.seq_nr);
            match sequence_relation {
                UtpSequenceRelation::Ahead(1) => {
                    self.ack_nr = fin.header.seq_nr;
                    if !fin.payload.is_empty() {
                        self.received_payloads.push_back(fin.payload.clone());
                    }
                    self.phase = if local_fin_pending {
                        UtpConnectionPhase::Closing
                    } else {
                        UtpConnectionPhase::Closed
                    };
                }
                UtpSequenceRelation::Ahead(2..=1025) => {
                    self.pending_fin_payload =
                        (!fin.payload.is_empty()).then(|| fin.payload.clone());
                    self.phase = if local_fin_pending {
                        UtpConnectionPhase::Closing
                    } else {
                        UtpConnectionPhase::FinReceived
                    };
                }
                _ => unreachable!("FIN sequence relation was validated above"),
            }
        }

        if let Some((sequence, _, _)) = acknowledged_local_fin {
            self.finish_fin_acknowledgement(sequence);
        }
        self.peer_wnd_size = fin.header.wnd_size as usize;
        if !data_ack_observed_timing {
            self.observe_packet_timing(fin, timestamp_microseconds);
        }
        if let Some((_, sent_microseconds, true)) = acknowledged_local_fin {
            self.update_rtt(packet_rtt_milliseconds(
                sent_microseconds,
                timestamp_microseconds,
            ));
        }
        self.last_activity_microseconds = timestamp_microseconds;
        self.consecutive_timeouts = 0;
        Ok(UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: self.send_connection_id,
                timestamp_microseconds,
                timestamp_difference_microseconds,
                wnd_size: self.available_receive_window(wnd_size),
                seq_nr: self.next_seq_nr,
                ack_nr: self.ack_nr,
            },
            extensions: self.selective_ack_extensions(),
            payload: Vec::new(),
        })
    }

    pub fn accept_fin_ack(&mut self, state: &UtpPacket) -> Result<(), UtpError> {
        if !matches!(
            self.phase,
            UtpConnectionPhase::FinSent
                | UtpConnectionPhase::FinReceived
                | UtpConnectionPhase::Closing
        ) {
            return Err("uTP socket is not waiting for a FIN acknowledgement".into());
        }
        if state.header.packet_type != UtpPacketType::State || !state.payload.is_empty() {
            return Err("uTP FIN acknowledgement must be an empty ST_STATE packet".into());
        }
        if state.header.connection_id != self.receive_connection_id {
            return Err("uTP FIN acknowledgement has wrong connection ID".into());
        }
        let fin_seq_nr = self
            .in_flight_fin
            .as_ref()
            .map(|fin| fin.header.seq_nr)
            .or(self.last_acked_fin_seq_nr);
        if fin_seq_nr != Some(state.header.ack_nr) {
            return Err("uTP FIN acknowledgement has wrong ACK number".into());
        }
        state.validate_extensions()?;

        self.peer_wnd_size = state.header.wnd_size as usize;
        self.finish_fin_acknowledgement(fin_seq_nr.expect("validated above"));
        Ok(())
    }

    fn finish_fin_acknowledgement(&mut self, fin_seq_nr: u16) {
        let peer_fin_pending = matches!(
            self.phase,
            UtpConnectionPhase::FinReceived | UtpConnectionPhase::Closing
        );
        self.in_flight_data.clear();
        self.last_duplicate_ack_nr = None;
        self.duplicate_ack_count = 0;
        self.pending_retransmissions.clear();
        self.transmission_counts.clear();
        self.last_cumulative_data_ack_nr = fin_seq_nr.wrapping_sub(1);
        self.in_flight_fin = None;
        self.last_acked_fin_seq_nr = Some(fin_seq_nr);
        self.consecutive_timeouts = 0;
        self.phase = if peer_fin_pending && self.eof_pkt != Some(self.ack_nr) {
            UtpConnectionPhase::FinReceived
        } else {
            UtpConnectionPhase::Closed
        };
        if self.phase == UtpConnectionPhase::Closed {
            self.last_acked_fin_seq_nr = None;
        }
    }

    pub fn accept_fin_ack_at(
        &mut self,
        state: &UtpPacket,
        now_microseconds: u32,
    ) -> Result<(), UtpError> {
        let acknowledged_data_bytes = self
            .in_flight_data
            .iter()
            .map(|packet| packet.payload.len())
            .sum::<usize>();
        let mut acknowledged_packet_timestamps = self
            .in_flight_data
            .iter()
            .filter(|packet| self.transmission_counts.get(&packet.header.seq_nr) == Some(&1))
            .map(|packet| packet.header.timestamp_microseconds)
            .collect::<Vec<_>>();
        if let Some(fin) = self.in_flight_fin.as_ref()
            && self.transmission_counts.get(&fin.header.seq_nr) == Some(&1)
        {
            acknowledged_packet_timestamps.push(fin.header.timestamp_microseconds);
        }
        self.accept_fin_ack(state)?;
        self.observe_packet_timing(state, now_microseconds);
        self.last_activity_microseconds = now_microseconds;
        for sent_microseconds in acknowledged_packet_timestamps {
            self.update_rtt(packet_rtt_milliseconds(sent_microseconds, now_microseconds));
        }
        self.adjust_max_window(acknowledged_data_bytes);
        self.adjust_packet_size_to_window();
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
                seq_nr: self.next_seq_nr,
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
        reset.validate_extensions()?;

        self.discard_reliable_state();
        self.last_activity_microseconds = now_microseconds;
        self.phase = UtpConnectionPhase::Reset;
        Ok(())
    }

    // This is only a sequence disposition, not packet validation. Callers must
    // retain their type/ID/extension/ACK checks before accepting any side effects.
    fn data_exceeds_receive_window(&self, data: &UtpPacket) -> bool {
        data.header.packet_type == UtpPacketType::Data
            && self.phase == UtpConnectionPhase::Connected
            && self.in_flight_fin.is_none()
            && self.eof_pkt.is_none()
            && matches!(compare_utp_sequence(self.ack_nr, data.header.seq_nr),
                UtpSequenceRelation::Ahead(distance) if distance > UTP_SACK_WINDOW_PACKETS + 1)
    }

    // A repeated ACK is an observation of existing receive state, not progress.
    fn current_receive_ack(
        &self,
        timestamp_microseconds: u32,
        timestamp_difference_microseconds: u32,
        wnd_size: u32,
    ) -> UtpPacket {
        UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: self.send_connection_id,
                timestamp_microseconds,
                timestamp_difference_microseconds,
                wnd_size: self.available_receive_window(wnd_size),
                seq_nr: self.next_seq_nr,
                ack_nr: self.ack_nr,
            },
            extensions: self.selective_ack_extensions(),
            payload: Vec::new(),
        }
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
            data.validate_extensions()?;
            if self.data_exceeds_receive_window(data) {
                // The missing prefix must be retransmitted first. Retain the
                // bounded queue and ACK/SACK exactly; do not treat a dropped
                // payload as flow-control, timing or retry progress.
                return Ok(self.current_receive_ack(
                    timestamp_microseconds,
                    timestamp_difference_microseconds,
                    wnd_size,
                ));
            }
            let sequence_relation = compare_utp_sequence(self.ack_nr, data.header.seq_nr);
            if let UtpSequenceRelation::Ahead(forward_distance) = sequence_relation
                && let Some(eof_pkt) = self.eof_pkt
            {
                let eof_distance = eof_pkt.wrapping_sub(self.ack_nr);
                if forward_distance >= eof_distance {
                    return Err("uTP DATA packet is at or beyond the recorded FIN".into());
                }
            }
            match sequence_relation {
                UtpSequenceRelation::Equal | UtpSequenceRelation::Behind => {}
                UtpSequenceRelation::Ahead(1) => {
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
                UtpSequenceRelation::Ahead(2..=1025) => {
                    if !self
                        .out_of_order_data
                        .iter()
                        .any(|packet| packet.header.seq_nr == data.header.seq_nr)
                    {
                        self.out_of_order_data.push(data.clone());
                    }
                }
                UtpSequenceRelation::Ahead(_) | UtpSequenceRelation::Ambiguous => {
                    return Err("uTP DATA packet is outside the 1024-packet receive window".into());
                }
            }
            if matches!(
                self.phase,
                UtpConnectionPhase::FinReceived | UtpConnectionPhase::Closing
            ) && self.eof_pkt == Some(self.ack_nr.wrapping_add(1))
            {
                self.ack_nr = self.eof_pkt.expect("checked above");
                if let Some(payload) = self.pending_fin_payload.take() {
                    self.received_payloads.push_back(payload);
                }
                if self.in_flight_fin.is_none() {
                    self.phase = UtpConnectionPhase::Closed;
                    self.last_acked_fin_seq_nr = None;
                }
            }
        }
        self.peer_wnd_size = data.header.wnd_size as usize;
        self.observe_packet_timing(data, timestamp_microseconds);

        let acknowledgement = self.current_receive_ack(
            timestamp_microseconds,
            timestamp_difference_microseconds,
            wnd_size,
        );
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
                | UtpConnectionPhase::FinReceived
                | UtpConnectionPhase::Closing
        ) {
            return Err("uTP DATA acknowledgement requires a connected socket".into());
        }
        if !matches!(
            state.header.packet_type,
            UtpPacketType::State | UtpPacketType::Data | UtpPacketType::Fin
        ) || (state.header.packet_type == UtpPacketType::State && !state.payload.is_empty())
        {
            return Err("uTP DATA acknowledgement must be ST_STATE, ST_DATA, or ST_FIN".into());
        }
        if state.header.connection_id != self.receive_connection_id {
            return Err("uTP DATA acknowledgement has wrong connection ID".into());
        }
        if self.in_flight_data.is_empty() {
            return Err("uTP socket has no DATA packet waiting for an ACK".into());
        }
        state.validate_extensions()?;
        let mut selectively_acknowledged = state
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
        selectively_acknowledged.sort_unstable();
        selectively_acknowledged.dedup();
        let maximum_advance = self
            .next_seq_nr
            .wrapping_sub(1)
            .wrapping_sub(self.last_cumulative_data_ack_nr);
        let sack_losses = self
            .in_flight_data
            .iter()
            .filter(|packet| {
                let packet_distance = packet
                    .header
                    .seq_nr
                    .wrapping_sub(self.last_cumulative_data_ack_nr);
                selectively_acknowledged
                    .iter()
                    .filter(|sequence| {
                        let acknowledged_distance =
                            (**sequence).wrapping_sub(self.last_cumulative_data_ack_nr);
                        acknowledged_distance > packet_distance
                            && acknowledged_distance <= maximum_advance
                    })
                    .count()
                    >= 3
            })
            .map(|packet| packet.header.seq_nr)
            .collect::<Vec<_>>();
        let (cumulative_advance, stale_ack) =
            match compare_utp_sequence(self.last_cumulative_data_ack_nr, state.header.ack_nr) {
                UtpSequenceRelation::Equal => (0, false),
                UtpSequenceRelation::Ahead(distance) if distance <= maximum_advance => {
                    (distance, false)
                }
                UtpSequenceRelation::Behind => (0, true),
                UtpSequenceRelation::Ahead(_) | UtpSequenceRelation::Ambiguous => {
                    return Err("uTP DATA acknowledgement has wrong ACK number".into());
                }
            };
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
        // A dropped forward DATA may still carry an independently valid ACK
        // for our upload. Only newly acknowledged bytes justify timing/progress
        // updates; duplicate/SACK loss detection below keeps its existing rules.
        let now_microseconds = now_microseconds
            .filter(|_| !self.data_exceeds_receive_window(state) || acknowledged_bytes > 0);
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
                    packet_rtt_milliseconds(packet.header.timestamp_microseconds, now_microseconds)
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
        } else if stale_ack {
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
        for sequence in sack_losses.into_iter().chain(duplicate_ack_loss) {
            if self
                .in_flight_data
                .iter()
                .any(|packet| packet.header.seq_nr == sequence)
                && self.transmission_counts.get(&sequence) == Some(&1)
                && !self.pending_retransmissions.contains(&sequence)
            {
                self.pending_retransmissions.push_back(sequence);
                new_loss_detected = true;
            }
        }
        if new_loss_detected {
            self.max_window = (self.max_window / 2).max(UTP_MIN_PACKET_SIZE);
        }
        self.adjust_packet_size_to_window();
        let in_flight_fin_sequence = self.in_flight_fin.as_ref().map(|fin| fin.header.seq_nr);
        self.transmission_counts.retain(|sequence, _| {
            in_flight_fin_sequence == Some(*sequence)
                || self
                    .in_flight_data
                    .iter()
                    .any(|packet| packet.header.seq_nr == *sequence)
        });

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
            .clamp(500, UTP_MAX_RETRANSMISSION_TIMEOUT_MS);
    }

    fn discard_reliable_state(&mut self) {
        self.in_flight_fin = None;
        self.last_acked_fin_seq_nr = None;
        self.eof_pkt = None;
        self.pending_fin_payload = None;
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
        let mut selective_ack = vec![0_u8; usize::from(UTP_SACK_WINDOW_PACKETS / 8)];
        for sequence in self
            .out_of_order_data
            .iter()
            .map(|packet| packet.header.seq_nr)
            .chain(self.eof_pkt)
        {
            let forward_distance = sequence.wrapping_sub(self.ack_nr);
            if (2..=UTP_SACK_WINDOW_PACKETS + 1).contains(&forward_distance) {
                let bit_index = usize::from(forward_distance - 2);
                selective_ack[bit_index / 8] |= 1 << (bit_index % 8);
            }
        }
        if selective_ack.iter().any(|byte| *byte != 0) {
            while selective_ack.len() > 4
                && selective_ack[selective_ack.len() - 4..]
                    .iter()
                    .all(|byte| *byte == 0)
            {
                selective_ack.truncate(selective_ack.len() - 4);
            }
            vec![UtpExtension::SelectiveAck(selective_ack)]
        } else {
            Vec::new()
        }
    }

    fn available_receive_window(&self, configured_window: u32) -> u32 {
        let buffered_bytes = self
            .out_of_order_data
            .iter()
            .map(|packet| packet.payload.len())
            .chain(self.received_payloads.iter().map(|payload| payload.len()))
            .chain(self.pending_fin_payload.iter().map(Vec::len))
            .sum::<usize>();
        configured_window.saturating_sub(u32::try_from(buffered_bytes).unwrap_or(u32::MAX))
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

        self.retransmit_after_timeout(
            now_microseconds,
            timestamp_difference_microseconds,
            wnd_size,
        )
    }

    fn retransmit_after_timeout(
        &mut self,
        now_microseconds: u32,
        timestamp_difference_microseconds: u32,
        wnd_size: u32,
    ) -> Option<UtpPacket> {
        let oldest_data_sequence = self.in_flight_data.front().map(|p| p.header.seq_nr);
        self.consecutive_timeouts = self.consecutive_timeouts.saturating_add(1);
        self.retransmission_timeout_ms = self
            .retransmission_timeout_ms
            .saturating_mul(2)
            .min(UTP_MAX_RETRANSMISSION_TIMEOUT_MS);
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

    fn recover_idle_send_window_after_timeout(&mut self) -> bool {
        if self.max_window != 0
            || self.peer_wnd_size == 0
            || !self.in_flight_data.is_empty()
            || self.in_flight_fin.is_some()
        {
            return false;
        }
        let recovery_window = self
            .maximum_packet_size
            .min(UTP_MIN_PACKET_SIZE)
            .min(self.peer_wnd_size);
        if recovery_window == 0 {
            return false;
        }
        self.max_window = recovery_window;
        self.packet_size = recovery_window;
        self.consecutive_timeouts = self.consecutive_timeouts.saturating_add(1);
        self.retransmission_timeout_ms = self
            .retransmission_timeout_ms
            .saturating_mul(2)
            .min(UTP_MAX_RETRANSMISSION_TIMEOUT_MS);
        true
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
                wnd_size: self.available_receive_window(wnd_size),
                seq_nr: self.next_seq_nr,
                ack_nr: self.ack_nr,
            },
            extensions: self.selective_ack_extensions(),
            payload: Vec::new(),
        })
    }

    pub fn build_window_update(
        &mut self,
        timestamp_microseconds: u32,
        timestamp_difference_microseconds: u32,
        wnd_size: u32,
    ) -> Result<UtpPacket, UtpError> {
        if !matches!(
            self.phase,
            UtpConnectionPhase::Connected
                | UtpConnectionPhase::FinSent
                | UtpConnectionPhase::FinReceived
                | UtpConnectionPhase::Closing
        ) {
            return Err("uTP window update requires a connected socket".into());
        }
        self.last_activity_microseconds = timestamp_microseconds;
        Ok(UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: self.send_connection_id,
                timestamp_microseconds,
                timestamp_difference_microseconds,
                wnd_size: self.available_receive_window(wnd_size),
                seq_nr: self.next_seq_nr,
                ack_nr: self.ack_nr,
            },
            extensions: self.selective_ack_extensions(),
            payload: Vec::new(),
        })
    }

    pub fn accept_zero_window_update(
        &mut self,
        state: &UtpPacket,
        now_microseconds: u32,
    ) -> Result<(), UtpError> {
        if !matches!(
            self.phase,
            UtpConnectionPhase::Connected
                | UtpConnectionPhase::FinSent
                | UtpConnectionPhase::FinReceived
                | UtpConnectionPhase::Closing
        ) {
            return Err("uTP zero-window update requires a connected socket".into());
        }
        if state.header.packet_type != UtpPacketType::State || !state.payload.is_empty() {
            return Err("uTP zero-window update must be an empty ST_STATE packet".into());
        }
        if state.header.connection_id != self.receive_connection_id {
            return Err("uTP zero-window update has wrong connection ID".into());
        }
        state.validate_extensions()?;
        if state.header.ack_nr != self.last_cumulative_data_ack_nr {
            // UDP can deliver an older STATE after the last DATA was acknowledged.
            // Ignore its entire state, including its stale receive window and timing.
            // FIN transitions still use their existing strict acknowledgement rules.
            if self.phase == UtpConnectionPhase::Connected
                && self.in_flight_data.is_empty()
                && self.in_flight_fin.is_none()
                && compare_utp_sequence(self.last_cumulative_data_ack_nr, state.header.ack_nr)
                    == UtpSequenceRelation::Behind
            {
                return Ok(());
            }
            return Err("uTP zero-window update has wrong ACK number".into());
        }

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
        let extensions = self.selective_ack_extensions();
        let available_receive_window = self.available_receive_window(wnd_size);
        let packet = self
            .in_flight_data
            .iter_mut()
            .find(|packet| packet.header.seq_nr == sequence)?;
        packet.header.timestamp_microseconds = timestamp_microseconds;
        packet.header.timestamp_difference_microseconds = timestamp_difference_microseconds;
        packet.header.wnd_size = available_receive_window;
        packet.header.ack_nr = self.ack_nr;
        packet.extensions = extensions;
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
        let extensions = self.selective_ack_extensions();
        let available_receive_window = self.available_receive_window(wnd_size);
        let fin = self.in_flight_fin.as_mut()?;
        fin.header.timestamp_microseconds = timestamp_microseconds;
        fin.header.timestamp_difference_microseconds = timestamp_difference_microseconds;
        fin.header.wnd_size = available_receive_window;
        fin.header.ack_nr = self.ack_nr;
        fin.extensions = extensions;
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
    received_at_microseconds: u32,
}

#[derive(Debug)]
struct UtpReceivedPacket {
    packet: UtpPacket,
    received_at_microseconds: u32,
}

#[derive(Debug)]
pub struct UtpPacketReceiver {
    inner: mpsc::Receiver<UtpReceivedPacket>,
    resets: mpsc::UnboundedReceiver<UtpReceivedPacket>,
}

impl UtpPacketReceiver {
    pub async fn recv(&mut self) -> Option<UtpPacket> {
        self.recv_timed().await.map(|received| received.packet)
    }

    async fn recv_timed(&mut self) -> Option<UtpReceivedPacket> {
        if let Some(reset) = self.try_recv_reset_timed() {
            return Some(reset);
        }
        if self.resets.is_closed() {
            return self.inner.recv().await;
        }

        tokio::select! {
            biased;
            reset = self.resets.recv() => match reset {
                Some(reset) => Some(self.take_reset(reset)),
                None => self.inner.recv().await,
            },
            packet = self.inner.recv() => packet,
        }
    }

    pub fn try_recv(&mut self) -> Result<UtpPacket, mpsc::error::TryRecvError> {
        if let Some(reset) = self.try_recv_reset_timed() {
            return Ok(reset.packet);
        }
        self.inner.try_recv().map(|received| received.packet)
    }

    pub fn len(&self) -> usize {
        self.inner.len().saturating_add(self.resets.len())
    }

    pub fn is_empty(&self) -> bool {
        self.inner.is_empty() && self.resets.is_empty()
    }

    fn take_reset(&mut self, reset: UtpReceivedPacket) -> UtpReceivedPacket {
        while self.inner.try_recv().is_ok() {}
        reset
    }

    fn try_recv_reset_timed(&mut self) -> Option<UtpReceivedPacket> {
        self.resets
            .try_recv()
            .ok()
            .map(|reset| self.take_reset(reset))
    }
}

enum UtpListenerCommand {
    Register {
        key: UtpRouteKey,
        registration_id: u64,
        packets: mpsc::Sender<UtpReceivedPacket>,
        resets: mpsc::UnboundedSender<UtpReceivedPacket>,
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
    CacheSynAcknowledgement {
        syn_key: UtpRouteKey,
        session_key: UtpRouteKey,
        encoded_state: Vec<u8>,
        response: oneshot::Sender<bool>,
    },
    Shutdown {
        response: oneshot::Sender<()>,
    },
}

#[derive(Clone)]
pub struct UtpListenerHandle {
    commands: mpsc::UnboundedSender<UtpListenerCommand>,
    session_capacity: usize,
    next_registration_id: Arc<AtomicU64>,
}

impl UtpListenerHandle {
    pub async fn register_session(&self, key: UtpRouteKey) -> Result<UtpPacketReceiver, UtpError> {
        self.register_session_with_id(key)
            .await
            .map(|(packets, _)| packets)
    }

    async fn register_session_with_id(
        &self,
        key: UtpRouteKey,
    ) -> Result<(UtpPacketReceiver, u64), UtpError> {
        let (packets, receiver) = mpsc::channel(self.session_capacity);
        let (resets, reset_receiver) = mpsc::unbounded_channel();
        let (response, registered) = oneshot::channel();
        let registration_id = self.next_registration_id.fetch_add(1, Ordering::Relaxed);
        self.commands
            .send(UtpListenerCommand::Register {
                key,
                registration_id,
                packets,
                resets,
                response,
            })
            .map_err(|_| "uTP listener has stopped")?;
        if !registered.await.map_err(|_| "uTP listener has stopped")? {
            return Err("uTP session route is already registered".into());
        }
        Ok((
            UtpPacketReceiver {
                inner: receiver,
                resets: reset_receiver,
            },
            registration_id,
        ))
    }

    pub async fn unregister_session(&self, key: UtpRouteKey) -> Result<bool, UtpError> {
        let (response, unregistered) = oneshot::channel();
        self.commands
            .send(UtpListenerCommand::Unregister { key, response })
            .map_err(|_| "uTP listener has stopped")?;
        Ok(unregistered.await.map_err(|_| "uTP listener has stopped")?)
    }

    pub async fn shutdown(&self) -> Result<(), UtpError> {
        let (response, stopped) = oneshot::channel();
        self.commands
            .send(UtpListenerCommand::Shutdown { response })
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
    spawn_utp_listener_with_input(socket, session_capacity, incoming_syn_capacity, None)
}

pub(crate) fn spawn_utp_listener_shared(
    input: crate::shared_udp::DatagramReceiver,
) -> (
    UtpListenerHandle,
    mpsc::Receiver<UtpIncomingSyn>,
    JoinHandle<()>,
) {
    spawn_utp_listener_with_input(
        input.endpoint.socket(),
        UTP_SESSION_CHANNEL_CAPACITY,
        UTP_INCOMING_SYN_CHANNEL_CAPACITY,
        Some(input),
    )
}

fn spawn_utp_listener_with_input(
    socket: Arc<UdpSocket>,
    session_capacity: usize,
    incoming_syn_capacity: usize,
    mut input: Option<crate::shared_udp::DatagramReceiver>,
) -> (
    UtpListenerHandle,
    mpsc::Receiver<UtpIncomingSyn>,
    JoinHandle<()>,
) {
    let (commands, mut command_receiver) = mpsc::unbounded_channel();
    let (incoming_syn, incoming_receiver) = mpsc::channel(incoming_syn_capacity);
    let handle = UtpListenerHandle {
        commands,
        session_capacity,
        next_registration_id: Arc::new(AtomicU64::new(0)),
    };
    let task = tokio::spawn(async move {
        let started = Instant::now();
        let mut demux = UtpDemux::new();
        let mut sessions = HashMap::<
            UtpRouteKey,
            (
                u64,
                mpsc::Sender<UtpReceivedPacket>,
                mpsc::UnboundedSender<UtpReceivedPacket>,
            ),
        >::new();
        let mut syn_acknowledgements = HashMap::<UtpRouteKey, (UtpRouteKey, Vec<u8>)>::new();
        let mut buffer = [0_u8; u16::MAX as usize];
        loop {
            tokio::select! {
                command = command_receiver.recv() => match command {
                    Some(UtpListenerCommand::Register {
                        key,
                        registration_id,
                        packets,
                        resets,
                        response,
                    }) => {
                        let registered = demux.register(key);
                        if registered {
                            sessions.insert(key, (registration_id, packets, resets));
                        }
                        let _ = response.send(registered);
                    }
                    Some(UtpListenerCommand::Unregister { key, response }) => {
                        let unregistered = demux.unregister(key);
                        sessions.remove(&key);
                        syn_acknowledgements
                            .retain(|_, (session_key, _)| *session_key != key);
                        let _ = response.send(unregistered);
                    }
                    Some(UtpListenerCommand::UnregisterDetached { key, registration_id }) => {
                        if sessions
                            .get(&key)
                            .is_some_and(|(current_id, _, _)| *current_id == registration_id)
                        {
                            sessions.remove(&key);
                            demux.unregister(key);
                            syn_acknowledgements
                                .retain(|_, (session_key, _)| *session_key != key);
                        }
                    }
                    Some(UtpListenerCommand::CacheSynAcknowledgement {
                        syn_key,
                        session_key,
                        encoded_state,
                        response,
                    }) => {
                        let registered = sessions.contains_key(&session_key);
                        if registered {
                            syn_acknowledgements
                                .insert(syn_key, (session_key, encoded_state));
                        }
                        let _ = response.send(registered);
                    }
                    Some(UtpListenerCommand::Shutdown { response }) => {
                        let _ = response.send(());
                        break;
                    }
                    None => break,
                },
                received = async {
                    match input.as_mut() {
                        Some(input) => input.recv_from(&mut buffer).await,
                        None => socket.recv_from(&mut buffer).await,
                    }
                } => {
                    let Ok((length, remote)) = received else {
                        break;
                    };
                    let received_at_microseconds = utp_now_microseconds();
                    let Ok(route) = demux.route(remote, &buffer[..length]) else {
                        continue;
                    };
                    match route {
                        UtpDatagramRoute::Session { packet, .. }
                            if packet.header.packet_type == UtpPacketType::Syn => {}
                        UtpDatagramRoute::Session { key, packet } => {
                            let is_reset = packet.header.packet_type == UtpPacketType::Reset;
                            let valid_reset = is_reset && packet.payload.is_empty();
                            let closed_packet = if valid_reset {
                                if let Some((_, _, resets)) = sessions.remove(&key) {
                                    let _ = resets.send(UtpReceivedPacket {
                                        packet,
                                        received_at_microseconds,
                                    });
                                }
                                demux.unregister(key);
                                syn_acknowledgements
                                    .retain(|_, (session_key, _)| *session_key != key);
                                None
                            } else if is_reset {
                                // A malformed ST_RESET must not tear down a live route.
                                None
                            } else {
                                match sessions.get(&key) {
                                    Some((_, session, _)) => {
                                        match session.try_send(UtpReceivedPacket {
                                            packet,
                                            received_at_microseconds,
                                        }) {
                                            Ok(()) => None,
                                            Err(mpsc::error::TrySendError::Full(_)) => None,
                                            Err(mpsc::error::TrySendError::Closed(received)) => {
                                                Some(received.packet)
                                            }
                                        }
                                    }
                                    None => Some(packet),
                                }
                            };
                            if let Some(packet) = closed_packet {
                                sessions.remove(&key);
                                demux.unregister(key);
                                syn_acknowledgements
                                    .retain(|_, (session_key, _)| *session_key != key);
                                if let Some(reset) = build_unmatched_reset(
                                    &packet,
                                    started.elapsed().as_micros() as u32,
                                ) && let Ok(encoded) = reset.encode()
                                {
                                    let _ = socket.try_send_to(&encoded, key.remote);
                                }
                            }
                        }
                        UtpDatagramRoute::IncomingSyn { remote, packet } => {
                            let syn_key = UtpRouteKey {
                                remote,
                                connection_id: packet.header.connection_id,
                            };
                            if let Some((_, encoded_state)) = syn_acknowledgements.get(&syn_key) {
                                let _ = socket.try_send_to(encoded_state, remote);
                            } else {
                                let _ = incoming_syn.try_send(UtpIncomingSyn {
                                    remote,
                                    packet,
                                    received_at_microseconds,
                                });
                            }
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
    packets: UtpPacketReceiver,
    pending_receives: VecDeque<UtpSessionReceive>,
    stream_buffered_bytes: Option<Arc<AtomicUsize>>,
    route_cleanup: Option<UtpSessionRouteCleanup>,
}

#[derive(Clone, Copy)]
enum UtpHandshakeTiming {
    Clock,
    Arrival,
}

impl UtpHandshakeTiming {
    fn received_microseconds<F>(self, received: &UtpReceivedPacket, now_microseconds: &mut F) -> u32
    where
        F: FnMut() -> u32,
    {
        match self {
            Self::Clock => now_microseconds(),
            Self::Arrival => received.received_at_microseconds,
        }
    }
}

struct UtpSessionRouteCleanup {
    commands: mpsc::UnboundedSender<UtpListenerCommand>,
    key: UtpRouteKey,
    registration_id: u64,
}

impl Drop for UtpSessionRouteCleanup {
    fn drop(&mut self) {
        let _ = self.commands.send(UtpListenerCommand::UnregisterDetached {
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

    fn available_receive_window(&self, configured_window: u32) -> u32 {
        let pending_bytes = self
            .pending_receives
            .iter()
            .map(UtpSessionReceive::buffered_payload_bytes)
            .sum::<usize>();
        let stream_bytes = self
            .stream_buffered_bytes
            .as_ref()
            .map_or(0, |buffered| buffered.load(Ordering::Acquire));
        let buffered_bytes = pending_bytes.saturating_add(stream_bytes);
        configured_window.saturating_sub(u32::try_from(buffered_bytes).unwrap_or(u32::MAX))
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
    connect_via_listener_with_timing(
        socket,
        listener,
        remote,
        rand::random(),
        utp_now_microseconds(),
        wnd_size,
        UTP_SYN_MAX_RETRANSMISSIONS,
        UtpHandshakeTiming::Arrival,
        utp_now_microseconds,
        Duration::from_millis,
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
    connect_via_listener_with_timing(
        socket,
        listener,
        remote,
        receive_connection_id,
        timestamp_microseconds,
        wnd_size,
        max_retransmissions,
        UtpHandshakeTiming::Clock,
        &mut now_microseconds,
        &mut timeout_duration,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn connect_via_listener_with_timing<F, T>(
    socket: &UdpSocket,
    listener: &UtpListenerHandle,
    remote: SocketAddr,
    receive_connection_id: u16,
    timestamp_microseconds: u32,
    wnd_size: u32,
    max_retransmissions: u32,
    timing: UtpHandshakeTiming,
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
    let route_cleanup = Some(UtpSessionRouteCleanup {
        commands: listener.commands.clone(),
        key,
        registration_id,
    });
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
            match tokio::time::timeout(wait, packets.recv_timed()).await {
                Ok(Some(received)) => {
                    let now = timing.received_microseconds(&received, &mut now_microseconds);
                    connection
                        .complete_initiator_handshake_at(&received.packet, now)
                        .map_err(|error| error.to_string())?;
                    tracing::debug!(peer = %remote, connection_id = connection.receive_connection_id,
                        syn_seq = syn.header.seq_nr, peer_seq = received.packet.header.seq_nr,
                        peer_ack = received.packet.header.ack_nr, retransmissions,
                        "uTP initiator handshake completed");
                    if retransmissions == 0 {
                        let syn_rtt_ms =
                            packet_rtt_milliseconds(syn.header.timestamp_microseconds, now);
                        connection.update_rtt(syn_rtt_ms);
                    }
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
                    tracing::debug!(peer = %remote, connection_id = connection.receive_connection_id,
                        syn_seq = syn.header.seq_nr, retransmissions, "uTP SYN retransmission");
                    connection.consecutive_timeouts =
                        connection.consecutive_timeouts.saturating_add(1);
                    connection.retransmission_timeout_ms = connection
                        .retransmission_timeout_ms
                        .saturating_mul(2)
                        .min(UTP_MAX_RETRANSMISSION_TIMEOUT_MS);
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
        return Err(error.into());
    }
    Ok(UtpRegisteredSession {
        connection,
        remote,
        key,
        packets,
        pending_receives: VecDeque::new(),
        stream_buffered_bytes: None,
        route_cleanup,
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
    accept_incoming_syn_via_listener(socket, listener, incoming, wnd_size).await
}

pub async fn accept_incoming_syn_via_listener(
    socket: &UdpSocket,
    listener: &UtpListenerHandle,
    incoming: UtpIncomingSyn,
    wnd_size: u32,
) -> Result<UtpRegisteredSession, UtpError> {
    let timestamp_microseconds = utp_now_microseconds();
    let timestamp_difference_microseconds = incoming
        .received_at_microseconds
        .wrapping_sub(incoming.packet.header.timestamp_microseconds);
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
    let syn_key = UtpRouteKey {
        remote: incoming.remote,
        connection_id: incoming.packet.header.connection_id,
    };
    let (response, cached) = oneshot::channel();
    if listener
        .commands
        .send(UtpListenerCommand::CacheSynAcknowledgement {
            syn_key,
            session_key: key,
            encoded_state: encoded_state.clone(),
            response,
        })
        .is_err()
        || !cached.await.unwrap_or(false)
    {
        let _ = listener.unregister_session(key).await;
        return Err("uTP listener stopped before caching SYN acknowledgement".into());
    }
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
        stream_buffered_bytes: None,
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

#[derive(Clone, Copy)]
enum UtpSessionTiming {
    Fixed(u32),
    Arrival,
}

impl UtpSessionTiming {
    fn outgoing_reply_microseconds(self, connection: &UtpConnection) -> u32 {
        match self {
            Self::Fixed(timestamp_difference_microseconds) => timestamp_difference_microseconds,
            Self::Arrival => connection.reply_microseconds(),
        }
    }

    fn received_timing<F>(
        self,
        received: &UtpReceivedPacket,
        now_microseconds: &mut F,
    ) -> (u32, u32)
    where
        F: FnMut() -> u32,
    {
        match self {
            Self::Fixed(timestamp_difference_microseconds) => {
                (now_microseconds(), timestamp_difference_microseconds)
            }
            Self::Arrival => (
                received.received_at_microseconds,
                received
                    .received_at_microseconds
                    .wrapping_sub(received.packet.header.timestamp_microseconds),
            ),
        }
    }
}

#[cfg(test)]
#[derive(Clone, Copy)]
struct UtpSendTestConfig {
    timestamp_difference_microseconds: u32,
    wnd_size: u32,
}

#[cfg(test)]
async fn send_batch_until_ack_on_exclusive_socket_with_clock<F, T>(
    socket: &UdpSocket,
    remote: SocketAddr,
    connection: &mut UtpConnection,
    batch: &UtpSendBatch,
    config: UtpSendTestConfig,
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
                    config.timestamp_difference_microseconds,
                    config.wnd_size,
                ) {
                    socket.send_to(&retransmission.encode()?, remote).await?;
                }
            }
            Err(_) => {
                let retransmission = connection
                    .handle_timeout(
                        now_microseconds(),
                        config.timestamp_difference_microseconds,
                        config.wnd_size,
                    )
                    .ok_or("uTP timeout had no packet to retransmit")?;
                socket.send_to(&retransmission.encode()?, remote).await?;
            }
        }
    }
    Ok(())
}

// Log only bounded transport metadata; never peer payload or extension content.
fn report_send_stall(session: &UtpRegisteredSession, stage: &'static str) {
    let c = &session.connection;
    tracing::debug!(peer = %session.remote, stage,
        connection_id = c.receive_connection_id, phase = ?c.phase,
        peer_window = c.peer_wnd_size, congestion_window = c.max_window,
        in_flight_packets = c.in_flight_data.len(),
        pending_receives = session.pending_receives.len(),
        receive_ack = c.ack_nr, send_ack = c.last_cumulative_data_ack_nr,
        next_send_seq = c.next_seq_nr, rto_ms = c.retransmission_timeout_ms,
        consecutive_timeouts = c.consecutive_timeouts,
        "uTP send stalled");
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
    send_batch_via_session_with_timing(
        socket,
        session,
        batch,
        UtpSessionTiming::Fixed(timestamp_difference_microseconds),
        wnd_size,
        &mut now_microseconds,
        &mut timeout_duration,
    )
    .await
}

async fn send_batch_via_session_with_timing<F, T>(
    socket: &UdpSocket,
    session: &mut UtpRegisteredSession,
    batch: &UtpSendBatch,
    timing: UtpSessionTiming,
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

    let mut deadline = tokio::time::Instant::now()
        + timeout_duration(session.connection.retransmission_timeout_ms());
    while send_batch_is_pending(&session.connection, &batch_sequences) {
        if let Some(reset) = session.packets.try_recv_reset_timed() {
            return process_priority_reset(socket, session, reset, wnd_size).await;
        }
        // Incoming traffic without new upload ACKs must not postpone retry.
        // Prefer the timer even when the packet queue is continuously ready.
        let received = if tokio::time::Instant::now() >= deadline {
            None
        } else {
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => None,
                received = session.packets.recv_timed() => Some(received),
            }
        };
        match received {
            Some(Some(received)) => {
                let before = session.connection.in_flight_data_packets();
                let (now, timestamp_difference_microseconds) =
                    timing.received_timing(&received, &mut now_microseconds);
                let receive = process_session_packet(
                    socket,
                    session,
                    received.packet,
                    now,
                    timestamp_difference_microseconds,
                    wnd_size,
                )
                .await?;
                if session.connection.in_flight_data_packets() < before {
                    deadline = tokio::time::Instant::now()
                        + timeout_duration(session.connection.retransmission_timeout_ms());
                }
                if matches!(
                    receive,
                    UtpSessionReceive::Data(_)
                        | UtpSessionReceive::DataAndEof(_)
                        | UtpSessionReceive::Eof
                ) {
                    session.pending_receives.push_back(receive);
                }
                if session.connection.eof_pkt.is_some()
                    && matches!(
                        session.connection.phase,
                        UtpConnectionPhase::FinReceived | UtpConnectionPhase::Closed
                    )
                {
                    return Err("uTP peer closed during write".into());
                }
            }
            Some(None) => return Err("uTP session packet channel has closed".into()),
            None => {
                report_send_stall(session, "ack_wait");
                let timestamp_difference_microseconds =
                    timing.outgoing_reply_microseconds(&session.connection);
                let available_receive_window = session.available_receive_window(wnd_size);
                let retransmission = session
                    .connection
                    .retransmit_after_timeout(
                        now_microseconds(),
                        timestamp_difference_microseconds,
                        available_receive_window,
                    )
                    .ok_or("uTP timeout had no packet to retransmit")?;
                let encoded = retransmission.encode()?;
                socket.send_to(&encoded, session.remote).await?;
                deadline = tokio::time::Instant::now()
                    + timeout_duration(session.connection.retransmission_timeout_ms());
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
    send_bytes_via_session_with_timing(
        socket,
        session,
        bytes,
        UtpSessionTiming::Fixed(timestamp_difference_microseconds),
        wnd_size,
        &mut now_microseconds,
        &mut timeout_duration,
    )
    .await
}

async fn send_bytes_via_session_with_timing<F, T>(
    socket: &UdpSocket,
    session: &mut UtpRegisteredSession,
    bytes: &[u8],
    timing: UtpSessionTiming,
    wnd_size: u32,
    mut now_microseconds: F,
    mut timeout_duration: T,
) -> Result<usize, UtpError>
where
    F: FnMut() -> u32,
    T: FnMut(u64) -> Duration,
{
    let mut bytes_sent = 0;
    let mut blocked_deadline = None;
    while bytes_sent < bytes.len() {
        let timestamp_difference_microseconds =
            timing.outgoing_reply_microseconds(&session.connection);
        let available_receive_window = session.available_receive_window(wnd_size);
        let batch = session.connection.queue_bytes(
            &bytes[bytes_sent..],
            now_microseconds(),
            timestamp_difference_microseconds,
            available_receive_window,
        )?;
        if batch.bytes_queued == 0 {
            let wait = timeout_duration(session.connection.retransmission_timeout_ms());
            // Inbound DATA/STATE must not restart a blocked sender's recovery clock.
            let deadline =
                *blocked_deadline.get_or_insert_with(|| tokio::time::Instant::now() + wait);
            let received = tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => Err(()),
                received = session.packets.recv_timed() => Ok(received),
            };
            match received {
                Ok(Some(received)) => {
                    let (now, timestamp_difference_microseconds) =
                        timing.received_timing(&received, &mut now_microseconds);
                    let receive = process_session_packet(
                        socket,
                        session,
                        received.packet,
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
                    // A queued RESET still wins over timer-based recovery.
                    if let Some(reset) = session.packets.try_recv_reset_timed() {
                        return process_priority_reset(socket, session, reset, wnd_size)
                            .await
                            .map(|()| bytes_sent);
                    }
                    blocked_deadline = None;
                    report_send_stall(session, "send_window");
                    if session.connection.peer_wnd_size != 0 {
                        if session.connection.recover_idle_send_window_after_timeout() {
                            continue;
                        }
                        return Err("uTP byte stream has no available send window".into());
                    }
                    let timestamp_difference_microseconds =
                        timing.outgoing_reply_microseconds(&session.connection);
                    let available_receive_window = session.available_receive_window(wnd_size);
                    let probe = session.connection.build_zero_window_probe(
                        now_microseconds(),
                        timestamp_difference_microseconds,
                        available_receive_window,
                    )?;
                    socket.send_to(&probe.encode()?, session.remote).await?;
                }
            }
            continue;
        }
        blocked_deadline = None;
        send_batch_via_session_with_timing(
            socket,
            session,
            &batch,
            timing,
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
    send_bytes_via_session_with_timing(
        socket,
        session,
        bytes,
        UtpSessionTiming::Arrival,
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

impl UtpSessionReceive {
    fn buffered_payload_bytes(&self) -> usize {
        match self {
            Self::Data(payloads) | Self::DataAndEof(payloads) => {
                payloads.iter().map(Vec::len).sum()
            }
            Self::State | Self::Pending | Self::Eof => 0,
        }
    }
}

async fn process_session_packet(
    socket: &UdpSocket,
    session: &mut UtpRegisteredSession,
    packet: UtpPacket,
    timestamp_microseconds: u32,
    timestamp_difference_microseconds: u32,
    wnd_size: u32,
) -> Result<UtpSessionReceive, UtpError> {
    let wnd_size = session.available_receive_window(wnd_size);
    match packet.header.packet_type {
        UtpPacketType::Data => {
            let dropped_outside_window = session.connection.data_exceeds_receive_window(&packet);
            if session.connection.in_flight_data_packets() > 0 {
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
            let acknowledgement = session
                .connection
                .accept_data_and_build_ack(
                    &packet,
                    timestamp_microseconds,
                    timestamp_difference_microseconds,
                    wnd_size,
                )
                .inspect_err(|error| {
                    let c = &session.connection;
                    tracing::info!(peer = %session.remote, %error,
                    connection_id = c.receive_connection_id,
                    packet_connection_id = packet.header.connection_id,
                    packet_seq = packet.header.seq_nr, packet_ack = packet.header.ack_nr,
                    receive_ack = c.ack_nr,
                    sequence_relation = ?compare_utp_sequence(c.ack_nr, packet.header.seq_nr),
                    phase = ?c.phase, eof_seq = ?c.eof_pkt,
                    out_of_order_packets = c.out_of_order_data.len(),
                    payload_bytes = packet.payload.len(),
                    "uTP DATA rejected");
                })?;
            if dropped_outside_window {
                let c = &session.connection;
                tracing::debug!(peer = %session.remote, action = "dropped_outside_receive_window",
                    connection_id = c.receive_connection_id, packet_seq = packet.header.seq_nr,
                    packet_ack = packet.header.ack_nr, receive_ack = c.ack_nr,
                    forward_distance = packet.header.seq_nr.wrapping_sub(c.ack_nr),
                    out_of_order_packets = c.out_of_order_data.len(),
                    payload_bytes = packet.payload.len(), "uTP DATA disposition");
            }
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
                UtpConnectionPhase::FinSent
                | UtpConnectionPhase::FinReceived
                | UtpConnectionPhase::Closing
                    if session
                        .connection
                        .in_flight_fin
                        .as_ref()
                        .map(|fin| fin.header.seq_nr)
                        .or(session.connection.last_acked_fin_seq_nr)
                        == Some(packet.header.ack_nr) =>
                {
                    let duplicate_fin_ack = session.connection.in_flight_fin.is_none();
                    session
                        .connection
                        .accept_fin_ack_at(&packet, timestamp_microseconds)?;
                    return Ok(
                        if duplicate_fin_ack
                            || session.connection.phase != UtpConnectionPhase::Closed
                        {
                            UtpSessionReceive::State
                        } else {
                            UtpSessionReceive::Eof
                        },
                    );
                }
                UtpConnectionPhase::Connected
                | UtpConnectionPhase::FinSent
                | UtpConnectionPhase::FinReceived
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
                UtpConnectionPhase::Connected
                | UtpConnectionPhase::FinSent
                | UtpConnectionPhase::FinReceived
                | UtpConnectionPhase::Closing => {
                    let relation = compare_utp_sequence(
                        session.connection.last_cumulative_data_ack_nr,
                        packet.header.ack_nr,
                    );
                    let result = session
                        .connection
                        .accept_zero_window_update(&packet, timestamp_microseconds);
                    if result.is_err() || relation == UtpSequenceRelation::Behind {
                        let c = &session.connection;
                        tracing::debug!(peer = %session.remote,
                            action = if result.is_err() { "rejected" } else { "ignored_stale" },
                            error = ?result.as_ref().err().map(|error| error.to_string()),
                            connection_id = c.receive_connection_id,
                            packet_connection_id = packet.header.connection_id,
                            packet_seq = packet.header.seq_nr, packet_ack = packet.header.ack_nr,
                            send_ack = c.last_cumulative_data_ack_nr, next_send_seq = c.next_seq_nr,
                            ack_relation = ?relation, phase = ?c.phase,
                            in_flight_data = c.in_flight_data.len(),
                            in_flight_fin = ?c.in_flight_fin.as_ref().map(|fin| fin.header.seq_nr),
                            last_acked_fin = ?c.last_acked_fin_seq_nr,
                            peer_window = c.peer_wnd_size, packet_window = packet.header.wnd_size,
                            consecutive_timeouts = c.consecutive_timeouts,
                            "uTP idle STATE ACK disposition");
                    }
                    result?;
                }
                _ => return Err("uTP STATE packet is invalid in the current session phase".into()),
            }
            Ok(UtpSessionReceive::State)
        }
        UtpPacketType::Fin => {
            tracing::debug!(peer = %session.remote, connection_id = packet.header.connection_id,
                fin_seq = packet.header.seq_nr, fin_ack = packet.header.ack_nr,
                receive_ack = session.connection.ack_nr, send_ack = session.connection.last_cumulative_data_ack_nr,
                sequence_relation = ?compare_utp_sequence(session.connection.ack_nr, packet.header.seq_nr),
                ack_relation = ?compare_utp_sequence(session.connection.last_cumulative_data_ack_nr, packet.header.ack_nr),
                phase = ?session.connection.phase, packet_timestamp = packet.header.timestamp_microseconds,
                fin_payload_bytes = packet.payload.len(), "uTP FIN received before validation");
            if let Some(reason) = session.connection.ignored_connected_fin(&packet)? {
                tracing::debug!(peer = %session.remote, reason,
                    connection_id = packet.header.connection_id,
                    fin_seq = packet.header.seq_nr, fin_ack = packet.header.ack_nr,
                    "uTP FIN ignored without changing connection state");
                return Ok(UtpSessionReceive::Pending);
            }
            let duplicate_fin = session.connection.eof_pkt == Some(packet.header.seq_nr);
            let acknowledgement = session.connection.accept_fin_and_build_ack(
                &packet,
                timestamp_microseconds,
                timestamp_difference_microseconds,
                wnd_size,
            ).map_err(|error| -> UtpError {
                format!(
                    "{error}: connection_id={} fin_seq={} fin_ack={} receive_ack={} next_send_seq={} phase={:?} eof_seq={:?} out_of_order_packets={} fin_payload_bytes={}",
                    packet.header.connection_id,
                    packet.header.seq_nr,
                    packet.header.ack_nr,
                    session.connection.ack_nr,
                    session.connection.next_seq_nr,
                    session.connection.phase,
                    session.connection.eof_pkt,
                    session.connection.out_of_order_data.len(),
                    packet.payload.len(),
                ).into()
            })?;
            let encoded_acknowledgement = acknowledgement.encode()?;
            socket
                .send_to(&encoded_acknowledgement, session.remote)
                .await?;
            if duplicate_fin {
                Ok(UtpSessionReceive::Pending)
            } else if session.connection.eof_pkt == Some(session.connection.ack_nr) {
                let payloads = session.connection.take_received_payloads();
                Ok(if payloads.is_empty() {
                    UtpSessionReceive::Eof
                } else {
                    UtpSessionReceive::DataAndEof(payloads)
                })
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
        UtpPacketType::Syn => Ok(UtpSessionReceive::Pending),
    }
}

async fn process_priority_reset(
    socket: &UdpSocket,
    session: &mut UtpRegisteredSession,
    reset: UtpReceivedPacket,
    wnd_size: u32,
) -> Result<(), UtpError> {
    session.pending_receives.clear();
    let timestamp_difference_microseconds = reset
        .received_at_microseconds
        .wrapping_sub(reset.packet.header.timestamp_microseconds);
    match process_session_packet(
        socket,
        session,
        reset.packet,
        reset.received_at_microseconds,
        timestamp_difference_microseconds,
        wnd_size,
    )
    .await
    {
        Ok(_) => Err("uTP priority RESET did not terminate the session".into()),
        Err(error) => Err(error),
    }
}

pub async fn receive_via_session_at(
    socket: &UdpSocket,
    session: &mut UtpRegisteredSession,
    timestamp_microseconds: u32,
    timestamp_difference_microseconds: u32,
    wnd_size: u32,
) -> Result<UtpSessionReceive, UtpError> {
    if let Some(reset) = session.packets.try_recv_reset_timed() {
        session.pending_receives.clear();
        return process_session_packet(
            socket,
            session,
            reset.packet,
            timestamp_microseconds,
            timestamp_difference_microseconds,
            wnd_size,
        )
        .await;
    }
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
    if let Some(reset) = session.packets.try_recv_reset_timed() {
        session.pending_receives.clear();
        let timestamp_difference_microseconds = reset
            .received_at_microseconds
            .wrapping_sub(reset.packet.header.timestamp_microseconds);
        return process_session_packet(
            socket,
            session,
            reset.packet,
            reset.received_at_microseconds,
            timestamp_difference_microseconds,
            wnd_size,
        )
        .await;
    }
    if let Some(receive) = session.pending_receives.pop_front() {
        return Ok(receive);
    }
    let received = session
        .packets
        .recv_timed()
        .await
        .ok_or("uTP session packet channel has closed")?;
    let timestamp_difference_microseconds = received
        .received_at_microseconds
        .wrapping_sub(received.packet.header.timestamp_microseconds);
    process_session_packet(
        socket,
        session,
        received.packet,
        received.received_at_microseconds,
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
    close_via_session_with_linger_and_timing(
        socket,
        listener,
        session,
        timestamp_microseconds,
        timestamp_difference_microseconds,
        UtpSessionTiming::Arrival,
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
    close_via_session_with_linger_and_timing(
        socket,
        listener,
        session,
        timestamp_microseconds,
        timestamp_difference_microseconds,
        UtpSessionTiming::Fixed(timestamp_difference_microseconds),
        wnd_size,
        max_retransmissions,
        linger_duration,
        &mut now_microseconds,
        &mut timeout_duration,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn close_via_session_with_linger_and_timing<F, T>(
    socket: &UdpSocket,
    listener: &UtpListenerHandle,
    session: &mut UtpRegisteredSession,
    timestamp_microseconds: u32,
    timestamp_difference_microseconds: u32,
    timing: UtpSessionTiming,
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
        // A remote FIN already closes the connection after its preceding DATA.
        // Keep the route for duplicate FIN acknowledgements without sending another FIN.
        if session.connection.phase != UtpConnectionPhase::Closed {
            let available_receive_window = session.available_receive_window(wnd_size);
            let fin = session
                .connection
                .send_fin(
                    timestamp_microseconds,
                    timestamp_difference_microseconds,
                    available_receive_window,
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
                match tokio::time::timeout(wait, session.packets.recv_timed()).await {
                    Ok(Some(received)) => {
                        let (now, timestamp_difference_microseconds) =
                            timing.received_timing(&received, &mut now_microseconds);
                        let receive = process_session_packet(
                            socket,
                            session,
                            received.packet,
                            now,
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
                        let timestamp_difference_microseconds =
                            timing.outgoing_reply_microseconds(&session.connection);
                        let available_receive_window = session.available_receive_window(wnd_size);
                        let retransmission = session
                            .connection
                            .handle_timeout(
                                now_microseconds(),
                                timestamp_difference_microseconds,
                                available_receive_window,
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
        }

        let linger_deadline = Instant::now() + linger_duration;
        while let Some(remaining) = linger_deadline.checked_duration_since(Instant::now()) {
            if remaining.is_zero() {
                break;
            }
            match tokio::time::timeout(remaining, session.packets.recv_timed()).await {
                Ok(Some(received))
                    if received.packet.header.packet_type == UtpPacketType::Fin
                        && session.connection.eof_pkt == Some(received.packet.header.seq_nr) =>
                {
                    let (now, timestamp_difference_microseconds) =
                        timing.received_timing(&received, &mut now_microseconds);
                    let _ = process_session_packet(
                        socket,
                        session,
                        received.packet,
                        now,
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

#[derive(Debug)]
pub struct UtpStream {
    _application_lifetime: Option<tokio::sync::oneshot::Sender<()>>,
    inner: DuplexStream,
    buffered_bytes: Arc<AtomicUsize>,
    window_updates: mpsc::Sender<()>,
    terminal_state: Arc<AtomicU8>,
    terminal_reason: Arc<std::sync::Mutex<Option<String>>>,
}

const UTP_STREAM_OPEN: u8 = 0;
const UTP_STREAM_CONNECTION_RESET: u8 = 1;
const UTP_STREAM_CONNECTION_ABORTED: u8 = 2;

fn utp_stream_terminal_error(
    terminal_state: &AtomicU8,
    reason: &std::sync::Mutex<Option<String>>,
) -> Option<std::io::Error> {
    match terminal_state.load(Ordering::Acquire) {
        UTP_STREAM_OPEN => None,
        UTP_STREAM_CONNECTION_RESET => Some(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "uTP connection reset by peer",
        )),
        UTP_STREAM_CONNECTION_ABORTED => Some(std::io::Error::new(
            std::io::ErrorKind::ConnectionAborted,
            format!(
                "uTP byte stream driver stopped: {}",
                reason
                    .lock()
                    .expect("uTP terminal reason poisoned")
                    .as_deref()
                    .unwrap_or("unknown cause")
            ),
        )),
        _ => unreachable!("unknown uTP stream terminal state"),
    }
}

impl AsyncRead for UtpStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        if let Some(error) = utp_stream_terminal_error(&this.terminal_state, &this.terminal_reason)
        {
            return Poll::Ready(Err(error));
        }
        let filled_before = buffer.filled().len();
        let result = Pin::new(&mut this.inner).poll_read(cx, buffer);
        if matches!(result, Poll::Ready(Ok(()))) {
            let bytes_read = buffer.filled().len().saturating_sub(filled_before);
            release_buffered_bytes(&this.buffered_bytes, bytes_read);
            if bytes_read > 0 {
                let _ = this.window_updates.try_send(());
            } else if let Some(error) =
                utp_stream_terminal_error(&this.terminal_state, &this.terminal_reason)
            {
                return Poll::Ready(Err(error));
            }
        }
        result
    }
}

impl AsyncWrite for UtpStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        if let Some(error) = utp_stream_terminal_error(&this.terminal_state, &this.terminal_reason)
        {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut this.inner).poll_write(cx, buffer)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        if let Some(error) = utp_stream_terminal_error(&this.terminal_state, &this.terminal_reason)
        {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        if let Some(error) = utp_stream_terminal_error(&this.terminal_state, &this.terminal_reason)
        {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut this.inner).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffers: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        if let Some(error) = utp_stream_terminal_error(&this.terminal_state, &this.terminal_reason)
        {
            return Poll::Ready(Err(error));
        }
        Pin::new(&mut this.inner).poll_write_vectored(cx, buffers)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

fn release_buffered_bytes(buffered_bytes: &AtomicUsize, bytes: usize) {
    let _ = buffered_bytes.fetch_update(Ordering::AcqRel, Ordering::Acquire, |current| {
        Some(current.saturating_sub(bytes))
    });
}

struct UtpStreamDriverControl {
    buffered_bytes: Arc<AtomicUsize>,
    window_updates: mpsc::Receiver<()>,
    terminal_state: Arc<AtomicU8>,
    terminal_reason: Arc<std::sync::Mutex<Option<String>>>,
}

pub fn registered_session_into_stream(
    socket: Arc<UdpSocket>,
    listener: UtpListenerHandle,
    mut session: UtpRegisteredSession,
    wnd_size: u32,
) -> UtpStream {
    let effective_wnd_size = wnd_size.min(UTP_STREAM_BUFFER_CAPACITY as u32);
    let stream_capacity = usize::try_from(effective_wnd_size)
        .unwrap_or(usize::MAX)
        .clamp(1, UTP_STREAM_BUFFER_CAPACITY);
    let (stream, driver_stream) = tokio::io::duplex(stream_capacity);
    let buffered_bytes = Arc::new(AtomicUsize::new(0));
    let terminal_state = Arc::new(AtomicU8::new(UTP_STREAM_OPEN));
    let terminal_reason = Arc::new(std::sync::Mutex::new(None));
    let (window_updates, window_update_receiver) = mpsc::channel(1);
    session.stream_buffered_bytes = Some(Arc::clone(&buffered_bytes));
    let driver_control = UtpStreamDriverControl {
        buffered_bytes: Arc::clone(&buffered_bytes),
        window_updates: window_update_receiver,
        terminal_state: Arc::clone(&terminal_state),
        terminal_reason: Arc::clone(&terminal_reason),
    };
    let (application_lifetime, application_dropped) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let driver = drive_registered_session_stream(
            socket,
            listener,
            session,
            driver_stream,
            driver_control,
            effective_wnd_size,
        );
        tokio::pin!(driver);
        let result = tokio::select! {
            result = &mut driver => result,
            _ = application_dropped => {
                match tokio::time::timeout(Duration::from_secs(5), &mut driver).await {
                    Ok(result) => result,
                    Err(_) => Err("uTP application dropped; bounded driver cleanup elapsed".into()),
                }
            }
        };
        if let Err(error) = result {
            tracing::debug!(%error, "uTP byte stream driver stopped");
        }
    });
    UtpStream {
        _application_lifetime: Some(application_lifetime),
        inner: stream,
        buffered_bytes,
        window_updates,
        terminal_state,
        terminal_reason,
    }
}

pub async fn connect_stream_via_listener(
    socket: Arc<UdpSocket>,
    listener: UtpListenerHandle,
    remote: SocketAddr,
    wnd_size: u32,
) -> Result<UtpStream, UtpError> {
    let effective_wnd_size = wnd_size.min(UTP_STREAM_BUFFER_CAPACITY as u32);
    let session = connect_via_listener(&socket, &listener, remote, effective_wnd_size).await?;
    Ok(registered_session_into_stream(
        socket,
        listener,
        session,
        effective_wnd_size,
    ))
}

async fn drive_registered_session_stream(
    socket: Arc<UdpSocket>,
    listener: UtpListenerHandle,
    mut session: UtpRegisteredSession,
    mut stream: DuplexStream,
    control: UtpStreamDriverControl,
    wnd_size: u32,
) -> Result<(), UtpError> {
    let UtpStreamDriverControl {
        buffered_bytes,
        mut window_updates,
        terminal_state,
        terminal_reason,
    } = control;
    // One actor owns protocol state. Application reads, writes and network
    // packets all make progress independently; no send waits for a whole batch ACK.
    let (mut app_read, mut app_write) = tokio::io::split(&mut stream);
    let mut outgoing = vec![0_u8; 64 * 1024];
    let mut outgoing_range = 0..0;
    let mut incoming: VecDeque<Vec<u8>> = VecDeque::new();
    let mut incoming_offset = 0;
    let mut remote_eof = false;
    let mut eof_delivered = false;
    let mut app_eof = false;
    let mut window_updates_open = true;
    let mut retry_deadline = None;
    let mut stalled_since = None;
    let mut retries = 0_u32;
    let result = async {
        loop {
            if let Some(reset) = session.packets.try_recv_reset_timed() {
                return process_priority_reset(&socket, &mut session, reset, wnd_size).await;
            }
            while let Some(receive) = session.pending_receives.pop_front() {
                let (payloads, eof) = match receive {
                    UtpSessionReceive::Data(payloads) => (payloads, false),
                    UtpSessionReceive::DataAndEof(payloads) => (payloads, true),
                    UtpSessionReceive::Eof => (Vec::new(), true),
                    _ => continue,
                };
                for payload in payloads {
                    if payload.is_empty() { continue; }
                    if buffered_bytes.load(Ordering::Acquire).saturating_add(payload.len())
                        > UTP_STREAM_BUFFER_CAPACITY {
                        return Err("uTP application receive backlog exceeded byte limit".into());
                    }
                    buffered_bytes.fetch_add(payload.len(), Ordering::AcqRel);
                    incoming.push_back(payload);
                }
                remote_eof |= eof;
            }
            if remote_eof && incoming.is_empty() && !eof_delivered {
                app_write.shutdown().await?;
                eof_delivered = true;
            }
            if session.connection.eof_pkt.is_some() {
                outgoing_range = 0..0;
            } else if !outgoing_range.is_empty()
                && session.connection.phase == UtpConnectionPhase::Connected {
                let window = session.available_receive_window(wnd_size);
                let batch = session.connection.queue_bytes(
                    &outgoing[outgoing_range.clone()], utp_now_microseconds(),
                    session.connection.reply_microseconds(), window,
                )?;
                for packet in batch.packets {
                    socket.send_to(&packet.encode()?, session.remote).await?;
                }
                outgoing_range.start += batch.bytes_queued;
            }
            if (app_eof && outgoing_range.is_empty() && session.connection.in_flight_data.is_empty())
                || (eof_delivered && session.connection.phase == UtpConnectionPhase::Closed) {
                close_via_session(&socket, &listener, &mut session, wnd_size).await?;
                return Ok(());
            }
            let pending_send = !outgoing_range.is_empty() || !session.connection.in_flight_data.is_empty();
            if pending_send {
                stalled_since.get_or_insert_with(tokio::time::Instant::now);
                retry_deadline.get_or_insert_with(|| tokio::time::Instant::now()
                    + Duration::from_millis(session.connection.retransmission_timeout_ms()));
            } else {
                stalled_since = None;
                retry_deadline = None;
                retries = 0;
            }
            let wake = retry_deadline.unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_secs(30));
            let give_up = stalled_since.map(|at| at + Duration::from_secs(30));
            let wake = give_up.map_or(wake, |limit| wake.min(limit));
            let payload = incoming.front().map_or(&[][..], |p| &p[incoming_offset..]);
            tokio::select! {
                biased;
                // Check priority RESET again before any timeout action below.
                _ = tokio::time::sleep_until(wake), if pending_send => {
                    if let Some(reset) = session.packets.try_recv_reset_timed() {
                        return process_priority_reset(&socket, &mut session, reset, wnd_size).await;
                    }
                    report_send_stall(&session, "stream_send");
                    if retries >= 6 || give_up.is_some_and(|at| tokio::time::Instant::now() >= at) {
                        return Err("uTP DATA send exhausted retry or progress deadline".into());
                    }
                    retries += 1;
                    let window = session.available_receive_window(wnd_size);
                    let now = utp_now_microseconds();
                    let reply = session.connection.reply_microseconds();
                    if !session.connection.in_flight_data.is_empty() {
                        // This actor's absolute deadline is authoritative; unrelated
                        // inbound DATA must not defer retransmission of lost uploads.
                        let packet = session.connection.retransmit_after_timeout(now, reply, window)
                            .ok_or("uTP timeout had no packet to retransmit")?;
                        socket.send_to(&packet.encode()?, session.remote).await?;
                    } else if session.connection.peer_wnd_size == 0 {
                        let probe = session.connection.build_zero_window_probe(now, reply, window)?;
                        socket.send_to(&probe.encode()?, session.remote).await?;
                    } else {
                        session.connection.recover_idle_send_window_after_timeout();
                    }
                    retry_deadline = Some(tokio::time::Instant::now()
                        + Duration::from_millis(session.connection.retransmission_timeout_ms()));
                }
                written = app_write.write(payload), if !payload.is_empty() => {
                    let written = written?;
                    if written == 0 { return Err("uTP application receive stream closed".into()); }
                    incoming_offset += written;
                    if incoming_offset == incoming.front().unwrap().len() {
                        incoming.pop_front(); incoming_offset = 0;
                    }
                }
                read = app_read.read(&mut outgoing), if !app_eof && outgoing_range.is_empty() => {
                    let length = read?;
                    app_eof = length == 0;
                    outgoing_range = 0..length;
                }
                update = window_updates.recv(), if window_updates_open => {
                    if update.is_some() { send_receive_window_update(&socket, &mut session, wnd_size).await?; }
                    else { window_updates_open = false; }
                }
                received = session.packets.recv_timed() => {
                    let received = received.ok_or("uTP session packet channel has closed")?;
                    let before = session.connection.in_flight_data.len();
                    let difference = received.received_at_microseconds.wrapping_sub(received.packet.header.timestamp_microseconds);
                    let receive = process_session_packet(&socket, &mut session, received.packet,
                        received.received_at_microseconds, difference, wnd_size).await?;
                    session.pending_receives.push_back(receive);
                    if session.connection.in_flight_data.len() < before {
                        retries = 0;
                        stalled_since = Some(tokio::time::Instant::now());
                        retry_deadline = Some(tokio::time::Instant::now()
                            + Duration::from_millis(session.connection.retransmission_timeout_ms()));
                    }
                }
            }
        }
    }.await;
    if let Err(error) = &result {
        let reason: String = error.to_string().chars().take(256).collect();
        tracing::info!(peer = %session.remote, reason = %reason, "uTP session terminated");
        *terminal_reason
            .lock()
            .expect("uTP terminal reason poisoned") = Some(reason);
        let terminal = if session.connection.phase == UtpConnectionPhase::Reset {
            UTP_STREAM_CONNECTION_RESET
        } else {
            UTP_STREAM_CONNECTION_ABORTED
        };
        terminal_state.store(terminal, Ordering::Release);
    }
    result
}

async fn send_receive_window_update(
    socket: &UdpSocket,
    session: &mut UtpRegisteredSession,
    wnd_size: u32,
) -> Result<(), UtpError> {
    if !matches!(
        session.connection.phase,
        UtpConnectionPhase::Connected
            | UtpConnectionPhase::FinSent
            | UtpConnectionPhase::FinReceived
            | UtpConnectionPhase::Closing
    ) {
        return Ok(());
    }
    let available_receive_window = session.available_receive_window(wnd_size);
    let update = session.connection.build_window_update(
        utp_now_microseconds(),
        session.connection.reply_microseconds(),
        available_receive_window,
    )?;
    socket.send_to(&update.encode()?, session.remote).await?;
    Ok(())
}

#[cfg(test)]
async fn send_bytes_until_ack_on_exclusive_socket_with_clock<F, T>(
    socket: &UdpSocket,
    remote: SocketAddr,
    connection: &mut UtpConnection,
    bytes: &[u8],
    config: UtpSendTestConfig,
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
            config.timestamp_difference_microseconds,
            config.wnd_size,
        )?;
        if batch.bytes_queued == 0 {
            return Err("uTP byte stream has no available send window".into());
        }
        send_batch_until_ack_on_exclusive_socket_with_clock(
            socket,
            remote,
            connection,
            &batch,
            config,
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
    config: UtpSendTestConfig,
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
                        config.timestamp_difference_microseconds,
                        config.wnd_size,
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

    fn test_packet_receiver(inner: mpsc::Receiver<UtpReceivedPacket>) -> UtpPacketReceiver {
        let (_resets, reset_receiver) = mpsc::unbounded_channel();
        UtpPacketReceiver {
            inner,
            resets: reset_receiver,
        }
    }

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
    fn bep29_packet_rtt_milliseconds_truncates_submillisecond_and_handles_clock_wrap() {
        assert_eq!(packet_rtt_milliseconds(1_000, 1_999), 0);
        assert_eq!(packet_rtt_milliseconds(1_000, 2_000), 1);
        assert_eq!(packet_rtt_milliseconds(u32::MAX - 499, 500), 1);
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
                wnd_size: 123,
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
    fn bep29_data_and_fin_reject_invalid_extensions_before_receive_state_changes() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut receiver, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        let data = sender.send_data(vec![1], 100_000, 0, 4096).unwrap();
        let invalid_data = UtpPacket {
            extensions: vec![UtpExtension::SelectiveAck(vec![1])],
            ..data.clone()
        };
        assert!(
            receiver
                .accept_data_and_build_ack(&invalid_data, 200_000, 0, 4096)
                .is_err()
        );
        assert_eq!(receiver.phase, UtpConnectionPhase::SynReceived);
        assert_eq!(receiver.acknowledgement_number(), 1);
        assert!(receiver.take_received_payloads().is_empty());
        assert_eq!(receiver.last_activity_microseconds, 0);

        receiver
            .accept_data_and_build_ack(&data, 300_000, 0, 4096)
            .unwrap();
        assert_eq!(receiver.take_received_payloads(), vec![vec![1]]);
        let fin = sender.send_fin(400_000, 0, 4096).unwrap();
        let invalid_fin = UtpPacket {
            extensions: vec![UtpExtension::Unknown {
                extension_type: 0,
                data: Vec::new(),
            }],
            ..fin
        };
        assert!(
            receiver
                .accept_fin_and_build_ack(&invalid_fin, 500_000, 0, 4096)
                .is_err()
        );
        assert_eq!(receiver.phase, UtpConnectionPhase::Connected);
        assert_eq!(receiver.acknowledgement_number(), data.header.seq_nr);
        assert_eq!(receiver.eof_packet_sequence(), None);
        assert_eq!(receiver.last_activity_microseconds, 300_000);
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
    fn bep29_sequence_comparison_uses_half_range_serial_arithmetic() {
        assert_eq!(compare_utp_sequence(10, 10), UtpSequenceRelation::Equal);
        assert_eq!(
            compare_utp_sequence(u16::MAX, 0),
            UtpSequenceRelation::Ahead(1)
        );
        assert_eq!(compare_utp_sequence(10, 9), UtpSequenceRelation::Behind);
        assert_eq!(
            compare_utp_sequence(10, 10_u16.wrapping_add(32768)),
            UtpSequenceRelation::Ambiguous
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
        assert_eq!(acceptor.next_sequence_number(), u16::MAX);
        assert_eq!(acceptor.acknowledgement_number(), 1);
        assert_eq!(acceptor.phase(), UtpConnectionPhase::SynReceived);
        assert_eq!(state.header.connection_id, u16::MAX);
        assert_eq!(state.header.seq_nr, u16::MAX);
        assert_eq!(state.header.ack_nr, 1);

        initiator.complete_initiator_handshake(&state).unwrap();
        assert_eq!(initiator.acknowledgement_number(), u16::MAX - 1);
        assert_eq!(initiator.phase(), UtpConnectionPhase::Connected);
    }

    #[test]
    fn bep29_state_exposes_next_data_sequence_without_consuming_it() {
        let (mut initiator, syn) = UtpConnection::initiate(7, 10, 4096);
        let (acceptor, state) = UtpConnection::accept_syn(&syn, 40, 20, 0, 4096).unwrap();

        assert_eq!(state.header.seq_nr, 40);
        assert_eq!(acceptor.next_sequence_number(), 40);
        initiator.complete_initiator_handshake(&state).unwrap();
        assert_eq!(initiator.acknowledgement_number(), 39);

        let data = initiator.send_data(b"hello".to_vec(), 30, 0, 4096).unwrap();
        assert_eq!(data.header.ack_nr, 39);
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
                    .complete_initiator_handshake_at(&invalid, 100)
                    .unwrap_err()
                    .to_string(),
                expected
            );
            assert_eq!(connection.phase, UtpConnectionPhase::SynSent);
            assert_eq!(connection.reply_microseconds(), 0);
            assert_eq!(connection.last_activity_microseconds, 0);
        }
    }

    #[test]
    fn bep29_syn_state_window_update_and_reset_reject_invalid_extensions() {
        let (mut initiator, syn) = UtpConnection::initiate(7, 0, 4096);
        let invalid_syn = UtpPacket {
            extensions: vec![UtpExtension::SelectiveAck(vec![1])],
            ..syn.clone()
        };
        assert!(UtpConnection::accept_syn(&invalid_syn, 40, 10, 0, 4096).is_err());

        let (_, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        let invalid_state = UtpPacket {
            extensions: vec![UtpExtension::Unknown {
                extension_type: 0,
                data: Vec::new(),
            }],
            ..state.clone()
        };
        assert!(
            initiator
                .complete_initiator_handshake(&invalid_state)
                .is_err()
        );
        assert_eq!(initiator.phase, UtpConnectionPhase::SynSent);
        assert_eq!(initiator.acknowledgement_number(), 0);
        assert_eq!(initiator.peer_wnd_size(), usize::MAX);

        initiator.complete_initiator_handshake(&state).unwrap();
        let invalid_window_update = UtpPacket {
            header: UtpHeader {
                wnd_size: 123,
                ..state.header
            },
            extensions: vec![UtpExtension::SelectiveAck(vec![1])],
            ..state.clone()
        };
        assert!(
            initiator
                .accept_zero_window_update(&invalid_window_update, 20)
                .is_err()
        );
        assert_eq!(initiator.peer_wnd_size(), 4096);
        assert_eq!(initiator.last_activity_microseconds, 0);

        let invalid_reset = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Reset,
                ..state.header
            },
            extensions: vec![UtpExtension::Unknown {
                extension_type: 0,
                data: Vec::new(),
            }],
            ..state
        };
        assert!(initiator.accept_reset(&invalid_reset, 30).is_err());
        assert_eq!(initiator.phase, UtpConnectionPhase::Connected);
        assert_eq!(initiator.last_activity_microseconds, 0);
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
                ack_nr: state.header.seq_nr.wrapping_sub(1),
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
                3 => packet.header.ack_nr = 18,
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
        assert_eq!(data.header.ack_nr, 39);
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
        assert_eq!(receiver.next_seq_nr, 40);

        sender.accept_data_ack(&ack).unwrap();
        assert_eq!(sender.ack_nr, 39);
        let next = sender.send_data(b"again".to_vec(), 50, 6, 4096).unwrap();
        assert_eq!(next.header.seq_nr, 3);
    }

    #[test]
    fn bep29_peer_data_can_piggyback_acknowledgement_for_outbound_data() {
        let (mut sender, syn) = UtpConnection::initiate(7, 10, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 20, 3, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();

        let outbound = sender.send_data(b"outbound".to_vec(), 30, 4, 4096).unwrap();
        let peer_data = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Data,
                connection_id: sender.receive_connection_id(),
                timestamp_microseconds: 40,
                timestamp_difference_microseconds: 5,
                wnd_size: 2048,
                seq_nr: state.header.seq_nr,
                ack_nr: outbound.header.seq_nr,
            },
            extensions: Vec::new(),
            payload: b"inbound".to_vec(),
        };

        sender.accept_data_ack_at(&peer_data, Some(50)).unwrap();

        assert_eq!(sender.in_flight_data_packets(), 0);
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
    fn bep29_delayed_older_ack_is_ignored_without_triggering_duplicate_ack_loss() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        for payload in [vec![1], vec![2], vec![3]] {
            sender.send_data(payload, 0, 0, 4096).unwrap();
        }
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
        assert_eq!(sender.in_flight_data_sequences(), vec![4]);

        let delayed_ack = UtpPacket {
            header: UtpHeader {
                ack_nr: 1,
                ..cumulative_ack.header
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        for _ in 0..3 {
            sender.accept_data_ack(&delayed_ack).unwrap();
        }
        assert_eq!(sender.in_flight_data_sequences(), vec![4]);
        assert_eq!(sender.duplicate_ack_count, 0);
        assert!(sender.prepare_retransmission(1, 0, 4096).is_none());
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
                        packet_type: UtpPacketType::Syn,
                        connection_id: 7,
                        timestamp_microseconds: 0,
                        timestamp_difference_microseconds: 0,
                        wnd_size: 4096,
                        seq_nr: 40,
                        ack_nr: 2,
                    },
                    extensions: Vec::new(),
                    payload: Vec::new(),
                },
                "uTP DATA acknowledgement must be ST_STATE, ST_DATA, or ST_FIN",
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
                        ack_nr: 5,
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
        sender.max_window = 4096;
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
        assert_eq!(retransmission.header.ack_nr, 39);
        assert_eq!(sender.transmission_count(2), Some(2));
        assert!(sender.prepare_retransmission(200, 8, 1024).is_none());
    }

    #[test]
    fn bep29_selective_ack_schedules_every_packet_with_three_later_acks() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        sender.max_window = 4096;
        for payload in 2_u8..=6 {
            sender.send_data(vec![payload], 0, 0, 4096).unwrap();
        }
        let mut selective_ack = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: 7,
                timestamp_microseconds: 0,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: 1,
            },
            // ack_nr + 2 is sequence 3. Later packets arrive one at a time, so
            // the sender must retain the evidence from the cumulative SACK mask.
            extensions: vec![UtpExtension::SelectiveAck(vec![0b0000_0010, 0, 0, 0])],
            payload: Vec::new(),
        };

        sender.accept_data_ack(&selective_ack).unwrap();
        assert_eq!(sender.in_flight_data_sequences(), vec![2, 3, 5, 6]);
        assert_eq!(sender.max_window(), 4096);
        selective_ack.extensions = vec![UtpExtension::SelectiveAck(vec![0b0000_0110, 0, 0, 0])];
        sender.accept_data_ack(&selective_ack).unwrap();
        assert_eq!(sender.in_flight_data_sequences(), vec![2, 3, 6]);
        assert_eq!(sender.max_window(), 4096);
        selective_ack.extensions = vec![UtpExtension::SelectiveAck(vec![0b0000_1110, 0, 0, 0])];
        sender.accept_data_ack(&selective_ack).unwrap();
        assert_eq!(sender.in_flight_data_sequences(), vec![2, 3]);
        assert_eq!(sender.max_window(), 2048);
        assert_eq!(
            sender
                .prepare_retransmission(100, 0, 4096)
                .unwrap()
                .header
                .seq_nr,
            2
        );
        assert_eq!(
            sender
                .prepare_retransmission(101, 0, 4096)
                .unwrap()
                .header
                .seq_nr,
            3
        );
        assert!(sender.prepare_retransmission(102, 0, 4096).is_none());
        sender.accept_data_ack(&selective_ack).unwrap();
        assert_eq!(sender.max_window(), 2048);
        assert!(sender.prepare_retransmission(103, 0, 4096).is_none());
    }

    #[test]
    fn bep29_data_and_fin_retransmissions_refresh_piggyback_sack() {
        fn peer_data(sequence: u16) -> UtpPacket {
            UtpPacket {
                header: UtpHeader {
                    packet_type: UtpPacketType::Data,
                    connection_id: 7,
                    timestamp_microseconds: 0,
                    timestamp_difference_microseconds: 0,
                    wnd_size: 4096,
                    seq_nr: sequence,
                    ack_nr: 1,
                },
                extensions: Vec::new(),
                payload: vec![sequence as u8],
            }
        }

        let (mut data_sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        data_sender.complete_initiator_handshake(&state).unwrap();
        let data = data_sender.send_data(vec![1], 100, 0, 4096).unwrap();

        data_sender
            .accept_data_and_build_ack(&peer_data(41), 110, 0, 4096)
            .unwrap();
        data_sender
            .pending_retransmissions
            .push_back(data.header.seq_nr);
        let retransmission = data_sender.prepare_retransmission(120, 0, 4096).unwrap();
        assert_eq!(retransmission.header.ack_nr, 39);
        assert_eq!(retransmission.header.wnd_size, 4095);
        assert_eq!(
            retransmission.extensions,
            vec![UtpExtension::SelectiveAck(vec![1, 0, 0, 0])]
        );

        data_sender
            .accept_data_and_build_ack(&peer_data(40), 130, 0, 4096)
            .unwrap();
        data_sender
            .pending_retransmissions
            .push_back(data.header.seq_nr);
        let retransmission = data_sender.prepare_retransmission(140, 0, 4096).unwrap();
        assert_eq!(retransmission.header.ack_nr, 41);
        assert_eq!(retransmission.header.wnd_size, 4094);
        assert!(retransmission.extensions.is_empty());

        let (mut fin_sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        fin_sender.complete_initiator_handshake(&state).unwrap();
        fin_sender.send_fin(200, 0, 4096).unwrap();

        fin_sender
            .accept_data_and_build_ack(&peer_data(41), 210, 0, 4096)
            .unwrap();
        let retransmission = fin_sender.prepare_fin_retransmission(220, 0, 4096).unwrap();
        assert_eq!(retransmission.header.ack_nr, 39);
        assert_eq!(retransmission.header.wnd_size, 4095);
        assert_eq!(
            retransmission.extensions,
            vec![UtpExtension::SelectiveAck(vec![1, 0, 0, 0])]
        );

        fin_sender
            .accept_data_and_build_ack(&peer_data(40), 230, 0, 4096)
            .unwrap();
        let retransmission = fin_sender.prepare_fin_retransmission(240, 0, 4096).unwrap();
        assert_eq!(retransmission.header.ack_nr, 41);
        assert_eq!(retransmission.header.wnd_size, 4094);
        assert!(retransmission.extensions.is_empty());
    }

    #[test]
    fn bep29_loss_never_reduces_congestion_window_below_one_packet() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        for payload in [&b"two"[..], &b"three"[..], &b"four"[..], &b"five"[..]] {
            sender.send_data(payload.to_vec(), 0, 0, 4096).unwrap();
        }
        sender.max_window = UTP_MIN_PACKET_SIZE;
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
        assert_eq!(sender.max_window(), UTP_MIN_PACKET_SIZE);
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
    fn bep29_zero_millisecond_rtt_sample_keeps_rto_floor_and_allows_later_updates() {
        let (mut connection, _) = UtpConnection::initiate(7, 0, 4096);

        connection.update_rtt(0);
        assert_eq!(connection.rtt_ms(), 0);
        assert_eq!(connection.rtt_var_ms(), 0);
        assert_eq!(connection.retransmission_timeout_ms(), 500);

        connection.update_rtt(800);
        assert_eq!(connection.rtt_ms(), 100);
        assert_eq!(connection.rtt_var_ms(), 200);
        assert_eq!(connection.retransmission_timeout_ms(), 900);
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
            sender.max_window = 4000;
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
        assert_eq!(sender.packet_size(), UTP_DEFAULT_MAX_PAYLOAD_SIZE);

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

    fn idle_ack_fixture(wrapping: bool) -> (UtpConnection, UtpPacket) {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        if wrapping {
            sender.next_seq_nr = u16::MAX - 1;
            sender.last_cumulative_data_ack_nr = u16::MAX - 2;
        }
        let first = sender.send_data(vec![1; 16], 20, 0, 4096).unwrap();
        let second = sender.send_data(vec![2; 16], 30, 0, 4096).unwrap();
        let third = sender.send_data(vec![3; 16], 40, 0, 4096).unwrap();
        let ack = |seq| UtpPacket {
            header: UtpHeader {
                ack_nr: seq,
                ..state.header
            },
            ..state.clone()
        };
        sender
            .accept_data_ack_at(&ack(second.header.seq_nr), Some(50))
            .unwrap();
        sender
            .accept_data_ack_at(&ack(first.header.seq_nr), Some(60))
            .unwrap();
        sender
            .accept_data_ack_at(&ack(third.header.seq_nr), Some(70))
            .unwrap();
        assert_eq!(sender.in_flight_data_packets(), 0);
        sender.consecutive_timeouts = 2;
        let mut delayed = ack(second.header.seq_nr);
        delayed.header.wnd_size = 0;
        delayed.header.timestamp_microseconds = u32::MAX;
        delayed.header.timestamp_difference_microseconds = u32::MAX;
        (sender, delayed)
    }

    #[test]
    fn bep29_idle_state_ack_discards_delayed_ack_without_mutating_state() {
        for wrapping in [false, true] {
            let (mut sender, delayed) = idle_ack_fixture(wrapping);
            let before = sender.clone();
            sender.accept_zero_window_update(&delayed, 100).unwrap();
            assert_eq!(
                sender, before,
                "old window, timing and counters must not be applied"
            );
            let next = sender.send_data(vec![4; 16], 110, 0, 4096).unwrap();
            let current = UtpPacket {
                header: UtpHeader {
                    ack_nr: next.header.seq_nr,
                    wnd_size: 4096,
                    ..delayed.header
                },
                ..delayed.clone()
            };
            sender.accept_data_ack_at(&current, Some(120)).unwrap();
            assert_eq!(sender.in_flight_data_packets(), 0);
        }
    }

    #[test]
    fn bep29_idle_state_ack_still_rejects_invalid_packets_and_fin_phases() {
        let (sender, delayed) = idle_ack_fixture(false);
        let mut invalid = Vec::new();
        for offset in [1, 32768] {
            let mut packet = delayed.clone();
            packet.header.ack_nr = sender.last_cumulative_data_ack_nr.wrapping_add(offset);
            invalid.push(packet);
        }
        let mut packet = delayed.clone();
        packet.header.connection_id += 1;
        invalid.push(packet);
        let mut packet = delayed.clone();
        packet.payload.push(1);
        invalid.push(packet);
        let mut packet = delayed.clone();
        packet.header.packet_type = UtpPacketType::Data;
        invalid.push(packet);
        let mut packet = delayed.clone();
        packet.extensions = vec![UtpExtension::SelectiveAck(vec![1])];
        invalid.push(packet);
        for packet in invalid {
            let mut connection = sender.clone();
            assert!(connection.accept_zero_window_update(&packet, 100).is_err());
            assert_eq!(connection, sender);
        }
        for phase in [
            UtpConnectionPhase::FinSent,
            UtpConnectionPhase::FinReceived,
            UtpConnectionPhase::Closing,
        ] {
            let mut connection = sender.clone();
            connection.phase = phase;
            let before = connection.clone();
            assert!(connection.accept_zero_window_update(&delayed, 100).is_err());
            assert_eq!(connection, before);
        }
    }

    #[tokio::test]
    async fn bep29_idle_state_ack_session_survives_then_delivers_data() {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let (connection, delayed) = idle_ack_fixture(false);
        let before = connection.clone();
        let (_sender, receiver) = mpsc::channel(1);
        let mut session = UtpRegisteredSession {
            connection,
            remote: peer.local_addr().unwrap(),
            key: UtpRouteKey {
                remote: peer.local_addr().unwrap(),
                connection_id: 7,
            },
            packets: test_packet_receiver(receiver),
            pending_receives: VecDeque::new(),
            stream_buffered_bytes: None,
            route_cleanup: None,
        };
        assert_eq!(
            process_session_packet(&socket, &mut session, delayed, 100, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::State
        );
        assert_eq!(session.connection, before);
        let data = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Data,
                connection_id: 7,
                timestamp_microseconds: 110,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: before.ack_nr.wrapping_add(1),
                ack_nr: before.last_cumulative_data_ack_nr,
            },
            extensions: Vec::new(),
            payload: vec![1, 2, 3],
        };
        assert_eq!(
            process_session_packet(&socket, &mut session, data, 120, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::Data(vec![vec![1, 2, 3]])
        );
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

        let mut sender_with_gap = sender.clone();
        let out_of_order_data = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Data,
                connection_id: 7,
                timestamp_microseconds: 50,
                timestamp_difference_microseconds: 0,
                wnd_size: 0,
                seq_nr: 41,
                ack_nr: 1,
            },
            extensions: Vec::new(),
            payload: vec![41],
        };
        sender_with_gap
            .accept_data_and_build_ack(&out_of_order_data, 60, 0, 4000)
            .unwrap();
        let sack_probe = sender_with_gap
            .build_zero_window_probe(70, 3, 4000)
            .unwrap();
        assert_eq!(sack_probe.header.ack_nr, 39);
        assert_eq!(sack_probe.header.wnd_size, 3999);
        assert_eq!(
            sack_probe.extensions,
            vec![UtpExtension::SelectiveAck(vec![1, 0, 0, 0])]
        );

        let probe = sender.build_zero_window_probe(100, 3, 4000).unwrap();
        assert_eq!(probe.header.packet_type, UtpPacketType::State);
        assert_eq!(probe.header.seq_nr, 2);
        assert_eq!(probe.header.ack_nr, 39);
        assert_eq!(probe.header.wnd_size, 4000);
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
        assert_eq!(sender.acknowledgement_number(), 39);
        let first_remote_data = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Data,
                connection_id: 7,
                timestamp_microseconds: 125,
                timestamp_difference_microseconds: 4,
                wnd_size: 200,
                seq_nr: 40,
                ack_nr: 1,
            },
            extensions: Vec::new(),
            payload: b"first".to_vec(),
        };
        let acknowledgement = sender
            .accept_data_and_build_ack(&first_remote_data, 126, 4, 4000)
            .unwrap();
        assert_eq!(acknowledgement.header.ack_nr, 40);
        assert_eq!(sender.take_received_payloads(), vec![b"first".to_vec()]);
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
        assert_eq!(fin.header.ack_nr, 39);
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
    fn bep29_fin_piggyback_ack_releases_reverse_in_flight_data() {
        let (mut initiator, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut acceptor, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        initiator.complete_initiator_handshake(&state).unwrap();

        let warmup = initiator
            .send_data(b"warmup".to_vec(), 20, 0, 4096)
            .unwrap();
        let warmup_ack = acceptor
            .accept_data_and_build_ack(&warmup, 30, 0, 4096)
            .unwrap();
        initiator.accept_data_ack(&warmup_ack).unwrap();

        let reply = acceptor.send_data(b"reply".to_vec(), 40, 0, 4096).unwrap();
        initiator
            .accept_data_and_build_ack(&reply, 50, 0, 4096)
            .unwrap();
        assert_eq!(acceptor.in_flight_data_packets(), 1);

        let fin = initiator.send_fin(60, 0, 4096).unwrap();
        assert_eq!(fin.header.ack_nr, reply.header.seq_nr);
        acceptor
            .accept_fin_and_build_ack(&fin, 70, 0, 4096)
            .unwrap();

        assert_eq!(acceptor.in_flight_data_packets(), 0);
    }

    #[test]
    fn bep29_fin_piggyback_sack_releases_only_selected_reverse_data() {
        let (mut initiator, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut acceptor, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        initiator.complete_initiator_handshake(&state).unwrap();

        let warmup = initiator
            .send_data(b"warmup".to_vec(), 20, 0, 4096)
            .unwrap();
        let warmup_ack = acceptor
            .accept_data_and_build_ack(&warmup, 30, 0, 4096)
            .unwrap();
        initiator.accept_data_ack(&warmup_ack).unwrap();

        let reply_40 = acceptor.send_data(vec![40], 40, 0, 4096).unwrap();
        let reply_41 = acceptor.send_data(vec![41], 41, 0, 4096).unwrap();
        let reply_42 = acceptor.send_data(vec![42], 42, 0, 4096).unwrap();
        initiator
            .accept_data_and_build_ack(&reply_40, 50, 0, 4096)
            .unwrap();
        let selective_ack = initiator
            .accept_data_and_build_ack(&reply_42, 51, 0, 4096)
            .unwrap();
        assert_eq!(selective_ack.header.ack_nr, reply_40.header.seq_nr);
        assert_eq!(
            selective_ack.extensions,
            vec![UtpExtension::SelectiveAck(vec![1, 0, 0, 0])]
        );

        let mut fin = initiator.send_fin(60, 0, 4096).unwrap();
        fin.extensions = selective_ack.extensions;
        acceptor
            .accept_fin_and_build_ack(&fin, 70, 0, 4096)
            .unwrap();

        assert_eq!(acceptor.in_flight_data_packets(), 1);
        assert_eq!(
            acceptor.in_flight_data.front().unwrap().header.seq_nr,
            reply_41.header.seq_nr
        );
    }

    #[test]
    fn bep29_peer_fin_piggyback_acknowledges_local_fin() {
        let (mut connection, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        connection.complete_initiator_handshake(&state).unwrap();
        let local_fin = connection.send_fin(20, 0, 4096).unwrap();
        let mut peer_fin = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Fin,
                connection_id: connection.receive_connection_id,
                timestamp_microseconds: 30,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: local_fin.header.seq_nr.wrapping_sub(1),
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };

        let first_acknowledgement = connection
            .accept_fin_and_build_ack(&peer_fin, 40, 0, 4096)
            .unwrap();
        assert_eq!(first_acknowledgement.header.ack_nr, peer_fin.header.seq_nr);
        assert_eq!(connection.phase(), UtpConnectionPhase::Closing);
        assert!(connection.in_flight_fin.is_some());

        peer_fin.header.ack_nr = local_fin.header.seq_nr;
        let acknowledgement = connection
            .accept_fin_and_build_ack(&peer_fin, 50, 0, 4096)
            .unwrap();
        assert_eq!(acknowledgement.header.ack_nr, peer_fin.header.seq_nr);
        assert_eq!(connection.phase(), UtpConnectionPhase::Closed);
        assert!(connection.in_flight_fin.is_none());
        assert_eq!(connection.transmission_count(local_fin.header.seq_nr), None);
        assert!(connection.handle_timeout(2_000_000, 0, 4096).is_none());
    }

    #[test]
    fn bep29_fin_payload_is_delivered_once_before_eof() {
        fin_payload_is_delivered_once(false);
    }

    #[test]
    fn bep29_reordered_fin_payload_waits_for_gap_and_counts_receive_window() {
        fin_payload_is_delivered_once(true);
    }

    fn fin_payload_is_delivered_once(reordered: bool) {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut receiver, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        let first = sender.send_data(b"first".to_vec(), 20, 0, 4096).unwrap();
        let ack = receiver
            .accept_data_and_build_ack(&first, 30, 0, 4096)
            .unwrap();
        sender.accept_data_ack(&ack).unwrap();
        receiver.take_received_payloads();
        let gap = reordered.then(|| sender.send_data(b"gap".to_vec(), 40, 0, 4096).unwrap());
        let mut fin = sender.send_fin(50, 0, 4096).unwrap();
        fin.payload = b"tail".to_vec();
        let ack = receiver
            .accept_fin_and_build_ack(&fin, 60, 0, 4096)
            .unwrap();
        assert_eq!(ack.header.wnd_size, 4092);
        receiver
            .accept_fin_and_build_ack(&fin, 70, 0, 4096)
            .unwrap();
        if let Some(gap) = gap {
            assert_eq!(receiver.phase, UtpConnectionPhase::FinReceived);
            assert!(receiver.take_received_payloads().is_empty());
            receiver
                .accept_data_and_build_ack(&gap, 80, 0, 4096)
                .unwrap();
            assert_eq!(
                receiver.take_received_payloads(),
                vec![b"gap".to_vec(), b"tail".to_vec()]
            );
        } else {
            assert_eq!(receiver.take_received_payloads(), vec![b"tail".to_vec()]);
        }
        assert_eq!(receiver.phase, UtpConnectionPhase::Closed);
        assert_eq!(receiver.ack_nr, fin.header.seq_nr);
        receiver
            .accept_fin_and_build_ack(&fin, 90, 0, 4096)
            .unwrap();
        assert!(receiver.take_received_payloads().is_empty());
        assert_eq!(receiver.available_receive_window(4096), 4096);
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
                        seq_nr: 1028,
                        ..fin.header
                    },
                    ..fin.clone()
                },
                "uTP FIN packet is outside the 1024-packet receive window",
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
    fn bep29_fin_sequence_comparison_handles_wrap_stale_and_half_range() {
        let (sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut receiver, _) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        receiver.phase = UtpConnectionPhase::Connected;
        receiver.ack_nr = u16::MAX;
        let wrapped_fin = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Fin,
                connection_id: sender.send_connection_id,
                timestamp_microseconds: 20,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 0,
                ack_nr: 0,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        let acknowledgement = receiver
            .accept_fin_and_build_ack(&wrapped_fin, 30, 0, 4096)
            .unwrap();
        assert_eq!(acknowledgement.header.ack_nr, 0);
        assert_eq!(receiver.eof_packet_sequence(), Some(0));
        assert_eq!(receiver.phase, UtpConnectionPhase::Closed);

        for seq_nr in [u16::MAX - 1, 32767] {
            let (mut receiver, _) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
            receiver.phase = UtpConnectionPhase::Connected;
            receiver.ack_nr = u16::MAX;
            let invalid_fin = UtpPacket {
                header: UtpHeader {
                    seq_nr,
                    ..wrapped_fin.header
                },
                ..wrapped_fin.clone()
            };
            assert_eq!(
                receiver
                    .accept_fin_and_build_ack(&invalid_fin, 30, 0, 4096)
                    .unwrap_err()
                    .to_string(),
                "uTP FIN packet is outside the 1024-packet receive window"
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
        let stale_data = UtpPacket {
            header: UtpHeader {
                seq_nr: 1,
                ..data_4.header
            },
            payload: b"stale".to_vec(),
            ..data_4.clone()
        };
        let stale_ack = receiver
            .accept_data_and_build_ack(&stale_data, 51, 0, 4096)
            .unwrap();
        assert_eq!(stale_ack.header.ack_nr, 2);
        assert_eq!(receiver.phase, UtpConnectionPhase::FinReceived);
        assert_eq!(receiver.eof_packet_sequence(), Some(5));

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
    fn bep29_crossed_fin_ack_state_sequence_does_not_advance_receive_ack() {
        let (mut connection, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        connection.complete_initiator_handshake(&state).unwrap();
        let local_fin = connection.send_fin(20, 0, 4096).unwrap();
        let peer_fin = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Fin,
                connection_id: connection.receive_connection_id,
                timestamp_microseconds: 30,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 41,
                ack_nr: local_fin.header.seq_nr,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        connection
            .accept_fin_and_build_ack(&peer_fin, 40, 0, 4096)
            .unwrap();
        assert_eq!(connection.phase, UtpConnectionPhase::FinReceived);
        assert_eq!(connection.acknowledgement_number(), 39);

        let local_fin_ack = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: connection.receive_connection_id,
                timestamp_microseconds: 50,
                timestamp_difference_microseconds: 0,
                wnd_size: 123,
                seq_nr: 50_000,
                ack_nr: local_fin.header.seq_nr,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        connection.accept_fin_ack_at(&local_fin_ack, 60).unwrap();
        assert_eq!(connection.phase, UtpConnectionPhase::FinReceived);
        assert_eq!(
            connection.last_acked_fin_seq_nr,
            Some(local_fin.header.seq_nr)
        );
        assert_eq!(connection.acknowledgement_number(), 39);
        assert_eq!(connection.peer_wnd_size(), 123);

        let missing_peer_data = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Data,
                wnd_size: 456,
                seq_nr: 40,
                timestamp_microseconds: 70,
                ..peer_fin.header
            },
            extensions: Vec::new(),
            payload: vec![40],
        };
        let acknowledgement = connection
            .accept_data_and_build_ack(&missing_peer_data, 80, 0, 4096)
            .unwrap();
        assert_eq!(acknowledgement.header.ack_nr, 41);
        assert_eq!(connection.phase, UtpConnectionPhase::Closed);
        assert_eq!(connection.last_acked_fin_seq_nr, None);
        assert_eq!(connection.peer_wnd_size(), 456);
        assert_eq!(connection.take_received_payloads(), vec![vec![40]]);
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
        sender.accept_fin_ack_at(&fin_ack, 3_300_000).unwrap();
        assert_eq!(sender.consecutive_timeouts(), 0);
        assert_eq!(sender.retransmission_timeout_ms(), 4000);
        assert_eq!(sender.reply_microseconds(), 100_000);
        assert_eq!(sender.last_activity_microseconds, 3_300_000);
        assert!(sender.handle_timeout(10_000_000, 0, 4096).is_none());
    }

    #[test]
    fn bep29_first_fin_ack_updates_rtt_timing_and_socket_activity() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut receiver, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        sender.max_window = 4096;
        let data = sender
            .send_data(vec![1; UTP_DEFAULT_MAX_PAYLOAD_SIZE], 100_000, 0, 4096)
            .unwrap();
        let _dropped_data_ack = receiver
            .accept_data_and_build_ack(&data, 110_000, 0, 4096)
            .unwrap();
        sender.accept_data_ack(&state).unwrap();
        sender.accept_data_ack(&state).unwrap();
        assert_eq!(sender.last_duplicate_ack_nr, Some(state.header.ack_nr));
        assert_eq!(sender.duplicate_ack_count, 2);
        sender.pending_retransmissions.push_back(data.header.seq_nr);
        let fin = sender.send_fin(200_000, 0, 4096).unwrap();
        let fin_ack = receiver
            .accept_fin_and_build_ack(&fin, 300_000, 0, 4096)
            .unwrap();

        sender.accept_fin_ack_at(&fin_ack, 900_000).unwrap();
        assert_eq!(sender.rtt_ms(), 175);
        assert_eq!(sender.rtt_var_ms(), 300);
        assert_eq!(sender.retransmission_timeout_ms(), 1375);
        assert_eq!(sender.max_window(), 4974);
        assert_eq!(sender.reply_microseconds(), 600_000);
        assert_eq!(sender.last_activity_microseconds, 900_000);
        assert_eq!(sender.phase, UtpConnectionPhase::Closed);
        assert_eq!(
            sender.last_cumulative_data_ack_nr,
            fin.header.seq_nr.wrapping_sub(1)
        );
        assert!(sender.in_flight_data.is_empty());
        assert!(sender.in_flight_fin.is_none());
        assert!(sender.pending_retransmissions.is_empty());
        assert!(sender.transmission_counts.is_empty());
        assert_eq!(sender.last_duplicate_ack_nr, None);
        assert_eq!(sender.duplicate_ack_count, 0);
        assert_eq!(sender.last_acked_fin_seq_nr, None);
        assert!(sender.prepare_retransmission(1_000_000, 0, 4096).is_none());
    }

    #[test]
    fn bep29_fin_ack_cleanup_tracks_data_across_sequence_wrap() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        sender.next_seq_nr = u16::MAX;
        let data = sender.send_data(vec![1], 100, 0, 4096).unwrap();
        let fin = sender.send_fin(200, 0, 4096).unwrap();
        assert_eq!(data.header.seq_nr, u16::MAX);
        assert_eq!(fin.header.seq_nr, 0);

        let fin_ack = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: sender.receive_connection_id,
                timestamp_microseconds: 300,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: 0,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        sender.accept_fin_ack_at(&fin_ack, 400).unwrap();

        assert_eq!(sender.last_cumulative_data_ack_nr, u16::MAX);
        assert!(sender.in_flight_data.is_empty());
        assert!(sender.in_flight_fin.is_none());
        assert!(sender.pending_retransmissions.is_empty());
        assert!(sender.transmission_counts.is_empty());
        assert_eq!(sender.phase, UtpConnectionPhase::Closed);
    }

    #[test]
    fn bep29_data_and_fin_share_socket_activity_timeout_counter() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        let data = sender.send_data(vec![1], 100_000, 0, 4096).unwrap();
        let fin = sender.send_fin(900_000, 0, 4096).unwrap();

        assert!(sender.handle_timeout(1_899_999, 0, 4096).is_none());
        let retransmitted_data = sender.handle_timeout(1_900_000, 0, 4096).unwrap();
        assert_eq!(retransmitted_data.header.seq_nr, data.header.seq_nr);
        assert_eq!(sender.retransmission_timeout_ms(), 2000);

        let data_ack = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: sender.receive_connection_id,
                timestamp_microseconds: 2_000_000,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: data.header.seq_nr,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        sender
            .accept_data_ack_at(&data_ack, Some(2_000_000))
            .unwrap();
        assert_eq!(sender.in_flight_data_packets(), 0);

        assert!(sender.handle_timeout(3_999_999, 0, 4096).is_none());
        let retransmitted_fin = sender.handle_timeout(4_000_000, 0, 4096).unwrap();
        assert_eq!(retransmitted_fin.header.seq_nr, fin.header.seq_nr);
        assert_eq!(sender.transmission_count(fin.header.seq_nr), Some(2));
    }

    #[test]
    fn bep29_ack_removal_resets_timeout_counter_for_remaining_data() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        let data_2 = sender.send_data(vec![2], 100_000, 0, 4096).unwrap();
        let data_3 = sender.send_data(vec![3], 300_000, 0, 4096).unwrap();
        let data_4 = sender.send_data(vec![4], 500_000, 0, 4096).unwrap();
        let acknowledgement = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: sender.receive_connection_id,
                timestamp_microseconds: 600_000,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: data_2.header.seq_nr,
            },
            extensions: vec![UtpExtension::SelectiveAck(vec![1, 0, 0, 0])],
            payload: Vec::new(),
        };
        sender
            .accept_data_ack_at(&acknowledgement, Some(600_000))
            .unwrap();

        assert_eq!(
            sender.in_flight_data_sequences(),
            vec![data_3.header.seq_nr]
        );
        assert_eq!(sender.transmission_count(data_2.header.seq_nr), None);
        assert_eq!(sender.transmission_count(data_4.header.seq_nr), None);
        let timeout_microseconds =
            u32::try_from(sender.retransmission_timeout_ms()).unwrap() * 1000;
        let deadline = 600_000_u32.wrapping_add(timeout_microseconds);
        assert!(
            sender
                .handle_timeout(deadline.wrapping_sub(1), 0, 4096)
                .is_none()
        );
        let retransmission = sender.handle_timeout(deadline, 0, 4096).unwrap();
        assert_eq!(retransmission.header.seq_nr, data_3.header.seq_nr);
    }

    #[test]
    fn bep29_timeout_deadline_survives_32_bit_timestamp_wrap() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        let sent_at = u32::MAX - 499_999;
        let data = sender.send_data(vec![1], sent_at, 0, 4096).unwrap();

        assert!(sender.handle_timeout(499_999, 0, 4096).is_none());
        let first_retransmission = sender.handle_timeout(500_000, 0, 4096).unwrap();
        assert_eq!(first_retransmission.header.seq_nr, data.header.seq_nr);
        assert_eq!(first_retransmission.header.timestamp_microseconds, 500_000);
        assert_eq!(sender.retransmission_timeout_ms(), 2000);

        assert!(sender.handle_timeout(2_499_999, 0, 4096).is_none());
        let second_retransmission = sender.handle_timeout(2_500_000, 0, 4096).unwrap();
        assert_eq!(second_retransmission.header.seq_nr, data.header.seq_nr);
        assert_eq!(
            second_retransmission.header.timestamp_microseconds,
            2_500_000
        );
        assert_eq!(sender.transmission_count(data.header.seq_nr), Some(3));
    }

    #[test]
    fn bep29_timeout_backoff_stays_within_32_bit_activity_counter_range() {
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        let data = sender.send_data(vec![1], 0, 0, 4096).unwrap();
        let maximum_rto_ms = u64::from(u32::MAX) / 1000;
        let maximum_rto_microseconds = u32::try_from(maximum_rto_ms * 1000).unwrap();
        sender.retransmission_timeout_ms = maximum_rto_ms;

        let first_retransmission = sender.handle_timeout(u32::MAX, 0, 4096).unwrap();
        assert_eq!(first_retransmission.header.seq_nr, data.header.seq_nr);
        assert_eq!(sender.retransmission_timeout_ms(), maximum_rto_ms);

        let second_deadline = u32::MAX.wrapping_add(maximum_rto_microseconds);
        assert!(
            sender
                .handle_timeout(second_deadline.wrapping_sub(1), 0, 4096)
                .is_none()
        );
        let second_retransmission = sender.handle_timeout(second_deadline, 0, 4096).unwrap();
        assert_eq!(second_retransmission.header.seq_nr, data.header.seq_nr);
        assert_eq!(sender.transmission_count(data.header.seq_nr), Some(3));

        sender.rtt_ms = maximum_rto_ms * 2;
        sender.rtt_var_ms = maximum_rto_ms * 2;
        sender.update_rtt(maximum_rto_ms * 2);
        assert_eq!(sender.retransmission_timeout_ms(), maximum_rto_ms);
    }

    #[test]
    fn bep29_rejected_packets_do_not_reset_timeout_counter() {
        let (mut baseline, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        baseline.complete_initiator_handshake(&state).unwrap();
        let data = baseline.send_data(vec![1], 100_000, 0, 4096).unwrap();
        let invalid_state = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: baseline.receive_connection_id,
                timestamp_microseconds: 900_000,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: data.header.seq_nr.wrapping_add(1),
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        let invalid_data = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Data,
                connection_id: baseline.receive_connection_id.wrapping_add(1),
                seq_nr: 40,
                ack_nr: 1,
                ..invalid_state.header
            },
            extensions: Vec::new(),
            payload: vec![2],
        };
        let invalid_fin = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Fin,
                seq_nr: 1065,
                ack_nr: 1,
                ..invalid_state.header
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        let invalid_reset = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Reset,
                connection_id: baseline.receive_connection_id.wrapping_add(1),
                seq_nr: 40,
                ack_nr: 1,
                ..invalid_state.header
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };

        let mut cases = [
            (baseline.clone(), UtpPacketType::State),
            (baseline.clone(), UtpPacketType::Data),
            (baseline.clone(), UtpPacketType::Fin),
            (baseline, UtpPacketType::Reset),
        ];
        for (connection, packet_type) in &mut cases {
            let result = match packet_type {
                UtpPacketType::State => connection
                    .accept_data_ack_at(&invalid_state, Some(900_000))
                    .map(|_| ()),
                UtpPacketType::Data => connection
                    .accept_data_and_build_ack(&invalid_data, 900_000, 0, 4096)
                    .map(|_| ()),
                UtpPacketType::Fin => connection
                    .accept_fin_and_build_ack(&invalid_fin, 900_000, 0, 4096)
                    .map(|_| ()),
                UtpPacketType::Reset => connection.accept_reset(&invalid_reset, 900_000),
                UtpPacketType::Syn => unreachable!(),
            };
            assert!(result.is_err());
            assert_eq!(connection.last_activity_microseconds, 100_000);
            let retransmission = connection.handle_timeout(1_100_000, 0, 4096).unwrap();
            assert_eq!(retransmission.header.seq_nr, data.header.seq_nr);
        }
    }

    #[test]
    fn bep29_data_ack_extension_validation_is_transactional() {
        let (mut baseline, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        baseline.complete_initiator_handshake(&state).unwrap();
        let data_2 = baseline.send_data(vec![2], 100_000, 0, 4096).unwrap();
        let data_3 = baseline.send_data(vec![3], 110_000, 0, 4096).unwrap();
        let acknowledgement = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: baseline.receive_connection_id,
                timestamp_microseconds: 900_000,
                timestamp_difference_microseconds: 0,
                wnd_size: 123,
                seq_nr: 40,
                ack_nr: data_2.header.seq_nr,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };

        for invalid_extension in [
            UtpExtension::SelectiveAck(vec![1]),
            UtpExtension::Unknown {
                extension_type: 0,
                data: Vec::new(),
            },
        ] {
            let mut connection = baseline.clone();
            let invalid_acknowledgement = UtpPacket {
                extensions: vec![invalid_extension],
                ..acknowledgement.clone()
            };
            assert!(
                connection
                    .accept_data_ack_at(&invalid_acknowledgement, Some(900_000))
                    .is_err()
            );
            assert_eq!(
                connection.in_flight_data_sequences(),
                vec![data_2.header.seq_nr, data_3.header.seq_nr]
            );
            assert_eq!(connection.peer_wnd_size(), 4096);
            assert_eq!(connection.last_activity_microseconds, 110_000);
        }

        let mut connection = baseline;
        let unknown_extension_acknowledgement = UtpPacket {
            extensions: vec![UtpExtension::Unknown {
                extension_type: 9,
                data: vec![1, 2, 3],
            }],
            ..acknowledgement
        };
        connection
            .accept_data_ack_at(&unknown_extension_acknowledgement, Some(900_000))
            .unwrap();
        assert_eq!(
            connection.in_flight_data_sequences(),
            vec![data_3.header.seq_nr]
        );
        assert_eq!(connection.peer_wnd_size(), 123);
        assert_eq!(connection.last_activity_microseconds, 900_000);
    }

    #[test]
    fn bep29_valid_stale_and_duplicate_packets_reset_timeout_counter() {
        let (mut data_sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut data_receiver, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        data_sender.complete_initiator_handshake(&state).unwrap();
        let data_2 = data_sender.send_data(vec![2], 100_000, 0, 4096).unwrap();
        data_receiver
            .accept_data_and_build_ack(&data_2, 200_000, 0, 4096)
            .unwrap();
        let stale_data = UtpPacket {
            header: UtpHeader {
                seq_nr: data_2.header.seq_nr.wrapping_sub(1),
                ..data_2.header
            },
            ..data_2.clone()
        };
        data_receiver.consecutive_timeouts = 2;
        data_receiver
            .accept_data_and_build_ack(&stale_data, 900_000, 0, 4096)
            .unwrap();
        assert_eq!(data_receiver.last_activity_microseconds, 900_000);
        assert_eq!(data_receiver.consecutive_timeouts(), 0);

        let (mut ack_sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        ack_sender.complete_initiator_handshake(&state).unwrap();
        let data_2 = ack_sender.send_data(vec![2], 100_000, 0, 4096).unwrap();
        ack_sender.send_data(vec![3], 110_000, 0, 4096).unwrap();
        let acknowledgement = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: ack_sender.receive_connection_id,
                timestamp_microseconds: 200_000,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: data_2.header.seq_nr,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        ack_sender
            .accept_data_ack_at(&acknowledgement, Some(200_000))
            .unwrap();
        let stale_acknowledgement = UtpPacket {
            header: UtpHeader {
                timestamp_microseconds: 900_000,
                ack_nr: data_2.header.seq_nr.wrapping_sub(1),
                ..acknowledgement.header
            },
            ..acknowledgement
        };
        ack_sender.consecutive_timeouts = 2;
        ack_sender
            .accept_data_ack_at(&stale_acknowledgement, Some(900_000))
            .unwrap();
        assert_eq!(ack_sender.last_activity_microseconds, 900_000);
        assert_eq!(ack_sender.consecutive_timeouts(), 0);

        let (mut fin_sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut fin_receiver, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 4096).unwrap();
        fin_sender.complete_initiator_handshake(&state).unwrap();
        let data = fin_sender.send_data(vec![1], 100_000, 0, 4096).unwrap();
        fin_receiver
            .accept_data_and_build_ack(&data, 200_000, 0, 4096)
            .unwrap();
        let fin = fin_sender.send_fin(300_000, 0, 4096).unwrap();
        fin_receiver
            .accept_fin_and_build_ack(&fin, 400_000, 0, 4096)
            .unwrap();
        fin_receiver.consecutive_timeouts = 2;
        fin_receiver
            .accept_fin_and_build_ack(&fin, 900_000, 0, 4096)
            .unwrap();
        assert_eq!(fin_receiver.last_activity_microseconds, 900_000);
        assert_eq!(fin_receiver.consecutive_timeouts(), 0);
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
        assert_eq!(reset.header.seq_nr, 3);
        assert_eq!(reset.header.ack_nr, 39);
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
    fn bep29_large_receive_window_starts_with_one_packet_congestion_window() {
        let receive_window = UTP_STREAM_BUFFER_CAPACITY as u32;
        let (mut sender, syn) = UtpConnection::initiate(7, 0, receive_window);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, receive_window).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();

        let batch = sender
            .queue_bytes(
                &vec![0; UTP_DEFAULT_MAX_PAYLOAD_SIZE * 2],
                10,
                0,
                receive_window,
            )
            .unwrap();

        assert_eq!(sender.max_window(), UTP_DEFAULT_MAX_PAYLOAD_SIZE);
        assert_eq!(batch.bytes_queued(), UTP_DEFAULT_MAX_PAYLOAD_SIZE);
        assert_eq!(batch.packets().len(), 1);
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
        sender.max_window = 4096;
        sender
            .send_data(b"oldest".to_vec(), 100_000, 0, 4096)
            .unwrap();
        sender
            .send_data(b"newer".to_vec(), 100_000, 0, 4096)
            .unwrap();
        assert_eq!(sender.packet_size(), UTP_DEFAULT_MAX_PAYLOAD_SIZE);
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
        assert_eq!(selective_ack.header.wnd_size, 4092);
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
        assert_eq!(cumulative_ack.header.wnd_size, 4087);
        assert!(cumulative_ack.extensions.is_empty());
        assert_eq!(
            receiver.take_received_payloads(),
            vec![b"three".to_vec(), b"four".to_vec()]
        );
    }

    #[test]
    fn bep29_outbound_data_and_fin_piggyback_current_selective_ack() {
        let (mut initiator, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut acceptor, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        initiator.complete_initiator_handshake(&state).unwrap();

        let data_2 = initiator.send_data(vec![2], 20, 0, 4096).unwrap();
        let ack_2 = acceptor
            .accept_data_and_build_ack(&data_2, 30, 0, 4096)
            .unwrap();
        initiator.accept_data_ack(&ack_2).unwrap();
        let _missing_data_3 = initiator.send_data(vec![3], 40, 0, 4096).unwrap();
        let data_4 = initiator.send_data(vec![4], 41, 0, 4096).unwrap();
        let selective_ack = acceptor
            .accept_data_and_build_ack(&data_4, 50, 0, 4096)
            .unwrap();
        assert_eq!(
            selective_ack.extensions,
            vec![UtpExtension::SelectiveAck(vec![1, 0, 0, 0])]
        );

        let reply_data = acceptor.send_data(vec![40], 60, 0, 4096).unwrap();
        assert_eq!(reply_data.header.ack_nr, 2);
        assert_eq!(reply_data.header.wnd_size, 4094);
        assert_eq!(reply_data.extensions, selective_ack.extensions);

        let reply_fin = acceptor.send_fin(70, 0, 4096).unwrap();
        assert_eq!(reply_fin.header.ack_nr, 2);
        assert_eq!(reply_fin.header.wnd_size, 4094);
        assert_eq!(reply_fin.extensions, selective_ack.extensions);
    }

    #[test]
    fn bep29_out_of_order_data_drops_packets_beyond_sack_window() {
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
                ack_nr: state.header.seq_nr.wrapping_sub(1),
            },
            extensions: Vec::new(),
            payload: vec![1],
        };
        receiver
            .accept_data_and_build_ack(&first, 0, 0, 4096)
            .unwrap();
        let outside_window = UtpPacket {
            header: UtpHeader {
                seq_nr: 1028,
                ..first.header
            },
            payload: vec![2],
            ..first
        };

        let before = receiver.clone();
        let acknowledgement = receiver
            .accept_data_and_build_ack(&outside_window, 100, 0, 4096)
            .unwrap();
        assert_eq!(acknowledgement.header.ack_nr, 2);
        assert!(acknowledgement.extensions.is_empty());
        assert_eq!(receiver, before);
    }

    #[test]
    fn bep29_stale_retransmitted_data_is_acknowledged_without_duplicate_delivery() {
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
                ack_nr: state.header.seq_nr.wrapping_sub(1),
            },
            extensions: Vec::new(),
            payload: b"current".to_vec(),
        };
        receiver
            .accept_data_and_build_ack(&first, 0, 0, 4096)
            .unwrap();
        assert_eq!(receiver.take_received_payloads(), vec![b"current".to_vec()]);
        let stale = UtpPacket {
            header: UtpHeader {
                seq_nr: 1,
                ..first.header
            },
            payload: b"stale".to_vec(),
            ..first
        };

        let acknowledgement = receiver
            .accept_data_and_build_ack(&stale, 0, 0, 4096)
            .unwrap();
        assert_eq!(acknowledgement.header.ack_nr, 2);
        assert!(receiver.take_received_payloads().is_empty());
    }

    #[test]
    fn bep29_out_of_order_data_sacks_high_packet_within_advertised_window() {
        let (sender, syn) = UtpConnection::initiate(7, 0, 1_048_576);
        let (mut receiver, state) = UtpConnection::accept_syn(&syn, 40, 0, 0, 1_048_576).unwrap();
        let first = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Data,
                connection_id: sender.send_connection_id,
                timestamp_microseconds: 0,
                timestamp_difference_microseconds: 0,
                wnd_size: 1_048_576,
                seq_nr: 2,
                ack_nr: state.header.seq_nr.wrapping_sub(1),
            },
            extensions: Vec::new(),
            payload: vec![1],
        };
        receiver
            .accept_data_and_build_ack(&first, 0, 0, 1_048_576)
            .unwrap();
        let high_out_of_order = UtpPacket {
            header: UtpHeader {
                seq_nr: 1026,
                ..first.header
            },
            payload: vec![2],
            ..first
        };

        let ack = receiver
            .accept_data_and_build_ack(&high_out_of_order, 0, 0, 1_048_576)
            .unwrap();
        let UtpExtension::SelectiveAck(mask) = &ack.extensions[0] else {
            panic!("expected selective ACK");
        };
        assert_eq!(mask.len(), 128);
        assert_eq!(mask[127], 0b0100_0000);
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
            UtpSendTestConfig {
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
            },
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
            UtpSendTestConfig {
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
            },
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
                UtpSendTestConfig {
                    timestamp_difference_microseconds: 0,
                    wnd_size: 4096,
                },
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
        assert_eq!(receiver.take_received_payloads(), vec![b"w".to_vec()]);
        sender.packet_size = 2;
        sender.maximum_packet_size = 2;
        sender.max_window = 4;
        let mut base_delay_sample = state.clone();
        base_delay_sample.header.timestamp_difference_microseconds = 0;
        sender.observe_packet_timing(&base_delay_sample, 25);

        let server_task = tokio::spawn(async move {
            let mut buffer = [0_u8; 128];
            let mut payloads = Vec::new();
            let mut expected_sequence = 3_u16;
            while payloads.iter().map(Vec::len).sum::<usize>() < 10 {
                let (length, source) = server.recv_from(&mut buffer).await.unwrap();
                let packet = UtpPacket::decode(&buffer[..length]).unwrap();
                assert_eq!(packet.header.seq_nr, expected_sequence);
                expected_sequence = expected_sequence.wrapping_add(1);
                let acknowledgement = receiver
                    .accept_data_and_build_ack(
                        &packet,
                        100 + u32::from(expected_sequence),
                        UTP_CCONTROL_TARGET_MICROSECONDS,
                        4,
                    )
                    .unwrap();
                payloads.extend(receiver.take_received_payloads());
                server
                    .send_to(&acknowledgement.encode().unwrap(), source)
                    .await
                    .unwrap();
            }
            assert_eq!(payloads.concat(), b"abcdefghij");
        });
        let mut clock_value = 30_u32;

        let sent = send_bytes_until_ack_on_exclusive_socket_with_clock(
            &client,
            server_address,
            &mut sender,
            b"abcdefghij",
            UtpSendTestConfig {
                timestamp_difference_microseconds: 0,
                wnd_size: 4,
            },
            || {
                let now = clock_value;
                clock_value = clock_value.wrapping_add(10);
                now
            },
            |_| Duration::from_secs(1),
        )
        .await
        .unwrap();
        server_task.await.unwrap();
        assert_eq!(sent, 10);
        assert_eq!(sender.in_flight_data_packets(), 0);
        assert_eq!(sender.max_window(), 4);

        sender.peer_wnd_size = 0;
        assert_eq!(
            send_bytes_until_ack_on_exclusive_socket_with_clock(
                &client,
                server_address,
                &mut sender,
                b"blocked",
                UtpSendTestConfig {
                    timestamp_difference_microseconds: 0,
                    wnd_size: 4,
                },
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
    async fn bep29_shared_listener_resets_data_after_route_unregister_without_recreating_session() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let (handle, mut incoming_syn, listener_task) = spawn_utp_listener(server);
        let key = UtpRouteKey {
            remote: client.local_addr().unwrap(),
            connection_id: 17,
        };
        let mut old_session = handle.register_session(key).await.unwrap();
        assert!(handle.unregister_session(key).await.unwrap());
        assert!(old_session.recv().await.is_none());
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
        assert!(incoming_syn.try_recv().is_err());

        client
            .send_to(&reset.encode().unwrap(), server_address)
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(30), client.recv_from(&mut buffer))
                .await
                .is_err()
        );

        let replacement = handle.register_session(key).await.unwrap();
        drop(replacement);
        assert!(handle.unregister_session(key).await.unwrap());

        handle.shutdown().await.unwrap();
        listener_task.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_detached_cleanup_uses_nonblocking_unbounded_command_queue() {
        let (commands, mut command_receiver) = mpsc::unbounded_channel();
        let key = UtpRouteKey {
            remote: "127.0.0.1:6001".parse().unwrap(),
            connection_id: 7,
        };
        drop(UtpSessionRouteCleanup {
            commands: commands.clone(),
            key,
            registration_id: 42,
        });

        match tokio::time::timeout(Duration::from_secs(1), command_receiver.recv())
            .await
            .unwrap()
            .unwrap()
        {
            UtpListenerCommand::UnregisterDetached {
                key: cleanup_key,
                registration_id,
            } => {
                assert_eq!(cleanup_key, key);
                assert_eq!(registration_id, 42);
            }
            _ => panic!("expected detached uTP route cleanup"),
        }
    }

    #[tokio::test]
    async fn bep29_detached_cleanup_after_listener_shutdown_is_infallible() {
        let socket = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (handle, _incoming_syn, listener_task) = spawn_utp_listener(socket);
        let key = UtpRouteKey {
            remote: "127.0.0.1:6002".parse().unwrap(),
            connection_id: 8,
        };
        let (mut packets, registration_id) = handle.register_session_with_id(key).await.unwrap();
        let cleanup = UtpSessionRouteCleanup {
            commands: handle.commands.clone(),
            key,
            registration_id,
        };

        handle.shutdown().await.unwrap();
        listener_task.await.unwrap();
        assert!(packets.recv().await.is_none());
        assert!(handle.commands.is_closed());
        drop(cleanup);
        assert_eq!(
            handle.register_session(key).await.unwrap_err().to_string(),
            "uTP listener has stopped"
        );
    }

    #[tokio::test]
    async fn bep29_listener_shutdown_finishes_prior_commands_and_rejects_later_ones() {
        let socket = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (handle, _incoming_syn, listener_task) = spawn_utp_listener(socket);
        let key = UtpRouteKey {
            remote: "127.0.0.1:6003".parse().unwrap(),
            connection_id: 9,
        };
        let (packets, mut packet_receiver) = mpsc::channel(1);
        let (resets, _reset_receiver) = mpsc::unbounded_channel();
        let (register_response, registered) = oneshot::channel();
        let (unregister_response, unregistered) = oneshot::channel();
        let (shutdown_response, stopped) = oneshot::channel();
        let (late_response, late_registered) = oneshot::channel();

        handle
            .commands
            .send(UtpListenerCommand::Register {
                key,
                registration_id: 1,
                packets,
                resets,
                response: register_response,
            })
            .unwrap();
        handle
            .commands
            .send(UtpListenerCommand::Unregister {
                key,
                response: unregister_response,
            })
            .unwrap();
        handle
            .commands
            .send(UtpListenerCommand::Shutdown {
                response: shutdown_response,
            })
            .unwrap();
        let (late_packets, _late_packet_receiver) = mpsc::channel(1);
        let (late_resets, _late_reset_receiver) = mpsc::unbounded_channel();
        handle
            .commands
            .send(UtpListenerCommand::Register {
                key,
                registration_id: 2,
                packets: late_packets,
                resets: late_resets,
                response: late_response,
            })
            .unwrap();

        assert!(registered.await.unwrap());
        assert!(unregistered.await.unwrap());
        stopped.await.unwrap();
        listener_task.await.unwrap();
        assert!(packet_receiver.recv().await.is_none());
        assert!(
            tokio::time::timeout(Duration::from_secs(1), late_registered)
                .await
                .unwrap()
                .is_err()
        );
    }

    #[tokio::test]
    async fn bep29_concurrent_listener_shutdown_has_one_winner_without_hanging() {
        let socket = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (handle, _incoming_syn, listener_task) = spawn_utp_listener(socket);
        let other_handle = handle.clone();

        let (first, second) = tokio::join!(handle.shutdown(), other_handle.shutdown());
        assert_ne!(first.is_ok(), second.is_ok());
        let error = first.err().or_else(|| second.err()).unwrap();
        assert_eq!(error.to_string(), "uTP listener has stopped");
        listener_task.await.unwrap();
        assert!(handle.commands.is_closed());
    }

    #[tokio::test]
    async fn bep29_listener_shutdown_closes_incoming_and_all_session_receivers() {
        let socket = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (handle, mut incoming_syn, listener_task) = spawn_utp_listener(socket);
        let key_a = UtpRouteKey {
            remote: "127.0.0.1:6004".parse().unwrap(),
            connection_id: 10,
        };
        let key_b = UtpRouteKey {
            remote: "127.0.0.1:6005".parse().unwrap(),
            connection_id: 11,
        };
        let mut packets_a = handle.register_session(key_a).await.unwrap();
        let mut packets_b = handle.register_session(key_b).await.unwrap();

        handle.shutdown().await.unwrap();
        listener_task.await.unwrap();
        assert!(incoming_syn.recv().await.is_none());
        assert!(packets_a.recv().await.is_none());
        assert!(packets_b.recv().await.is_none());
    }

    #[tokio::test]
    async fn bep29_listener_shutdown_preserves_buffered_incoming_and_session_events() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let syn_peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let session_peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let (handle, mut incoming_syn, listener_task) = spawn_utp_listener(server);
        let key = UtpRouteKey {
            remote: session_peer.local_addr().unwrap(),
            connection_id: 17,
        };
        let mut packets = handle.register_session(key).await.unwrap();
        let (_, syn) = UtpConnection::initiate(33, 100, 4096);
        let state = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: key.connection_id,
                timestamp_microseconds: 200,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: 1,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        syn_peer
            .send_to(&syn.encode().unwrap(), server_address)
            .await
            .unwrap();
        session_peer
            .send_to(&state.encode().unwrap(), server_address)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while incoming_syn.len() != 1 || packets.len() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        handle.shutdown().await.unwrap();
        listener_task.await.unwrap();
        let routed_syn = incoming_syn.recv().await.unwrap();
        assert_eq!(routed_syn.remote, syn_peer.local_addr().unwrap());
        assert_eq!(routed_syn.packet, syn);
        assert!(incoming_syn.recv().await.is_none());
        assert_eq!(packets.recv().await.unwrap(), state);
        assert!(packets.recv().await.is_none());
    }

    #[tokio::test]
    async fn bep29_listener_shutdown_race_stops_consuming_new_datagrams() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let (handle, _incoming_syn, listener_task) = spawn_utp_listener(Arc::clone(&server));
        let key = UtpRouteKey {
            remote: client.local_addr().unwrap(),
            connection_id: 17,
        };
        let mut packets = handle.register_session(key).await.unwrap();
        let packet = |timestamp_microseconds| UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Data,
                connection_id: key.connection_id,
                timestamp_microseconds,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 9,
                ack_nr: 4,
            },
            extensions: Vec::new(),
            payload: b"shutdown race".to_vec(),
        };
        let ready_packet = packet(100);
        client
            .send_to(&ready_packet.encode().unwrap(), server_address)
            .await
            .unwrap();

        handle.shutdown().await.unwrap();
        listener_task.await.unwrap();
        let mut routed_packets = Vec::new();
        while let Ok(packet) = packets.try_recv() {
            routed_packets.push(packet);
        }
        assert!(routed_packets.len() <= 1);
        assert!(routed_packets.iter().all(|packet| packet == &ready_packet));
        assert!(packets.recv().await.is_none());

        let late_packet = packet(200);
        client
            .send_to(&late_packet.encode().unwrap(), server_address)
            .await
            .unwrap();
        let mut buffer = [0_u8; 128];
        let mut observed_late_packet = false;
        for _ in 0..2 {
            let (length, source) =
                tokio::time::timeout(Duration::from_secs(1), server.recv_from(&mut buffer))
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(source, client.local_addr().unwrap());
            if UtpPacket::decode(&buffer[..length]).unwrap() == late_packet {
                observed_late_packet = true;
                break;
            }
        }
        assert!(observed_late_packet);
    }

    #[tokio::test]
    async fn bep29_stale_detached_cleanup_preserves_new_route_generation() {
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

        assert!(client_handle.unregister_session(key).await.unwrap());
        let (stale_route, stale_registration_id) =
            client_handle.register_session_with_id(key).await.unwrap();
        assert!(client_handle.unregister_session(key).await.unwrap());
        drop(stale_route);
        let mut newest_route = client_handle.register_session(key).await.unwrap();
        client_handle
            .commands
            .send(UtpListenerCommand::UnregisterDetached {
                key,
                registration_id: stale_registration_id,
            })
            .unwrap();
        let barrier_key = UtpRouteKey {
            remote: key.remote,
            connection_id: key.connection_id.wrapping_add(100),
        };
        assert!(!client_handle.unregister_session(barrier_key).await.unwrap());
        let newest_state = UtpPacket {
            header: UtpHeader {
                timestamp_microseconds: 301,
                ..state.header
            },
            ..state
        };
        server
            .send_to(&newest_state.encode().unwrap(), client_address)
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), newest_route.recv())
                .await
                .unwrap()
                .unwrap(),
            newest_state
        );
        assert!(client_handle.unregister_session(key).await.unwrap());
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
    async fn bep29_active_route_ignores_colliding_syn_without_closing_session() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let key = UtpRouteKey {
            remote: peer.local_addr().unwrap(),
            connection_id: 17,
        };
        let (handle, mut incoming_syn, listener_task) = spawn_utp_listener(server);
        let mut packets = handle.register_session(key).await.unwrap();
        let (_, syn) = UtpConnection::initiate(key.connection_id, 100, 4096);

        peer.send_to(&syn.encode().unwrap(), server_address)
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(30), packets.recv())
                .await
                .is_err()
        );
        assert!(incoming_syn.try_recv().is_err());
        assert!(handle.unregister_session(key).await.unwrap());

        handle.shutdown().await.unwrap();
        listener_task.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_full_session_queue_reset_closes_route_instead_of_being_dropped() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let key = UtpRouteKey {
            remote: peer.local_addr().unwrap(),
            connection_id: 17,
        };
        let healthy_key = UtpRouteKey {
            connection_id: 18,
            ..key
        };
        let (handle, _incoming_syn, listener_task) = spawn_utp_listener_with_capacity(server, 1, 1);
        let mut packets = handle.register_session(key).await.unwrap();
        let mut healthy_packets = handle.register_session(healthy_key).await.unwrap();
        let packet = |packet_type, timestamp_microseconds| UtpPacket {
            header: UtpHeader {
                packet_type,
                connection_id: key.connection_id,
                timestamp_microseconds,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: 1,
            },
            extensions: Vec::new(),
            payload: match packet_type {
                UtpPacketType::Data => b"queued".to_vec(),
                _ => Vec::new(),
            },
        };
        let queued = packet(UtpPacketType::State, 100);
        peer.send_to(&queued.encode().unwrap(), server_address)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while packets.len() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let reset = packet(UtpPacketType::Reset, 101);
        let invalid_reset = UtpPacket {
            payload: b"invalid reset payload".to_vec(),
            ..reset.clone()
        };
        peer.send_to(&invalid_reset.encode().unwrap(), server_address)
            .await
            .unwrap();
        assert_eq!(packets.recv().await.unwrap(), queued);

        let queued_again = packet(UtpPacketType::State, 102);
        peer.send_to(&queued_again.encode().unwrap(), server_address)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while packets.len() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        peer.send_to(&reset.encode().unwrap(), server_address)
            .await
            .unwrap();
        let healthy = UtpPacket {
            header: UtpHeader {
                connection_id: healthy_key.connection_id,
                timestamp_microseconds: 103,
                ..queued.header
            },
            ..queued.clone()
        };
        peer.send_to(&healthy.encode().unwrap(), server_address)
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), healthy_packets.recv())
                .await
                .unwrap()
                .unwrap(),
            healthy
        );
        assert!(!handle.unregister_session(key).await.unwrap());
        assert_eq!(packets.recv().await.unwrap(), reset);
        assert!(packets.recv().await.is_none());

        let stale = packet(UtpPacketType::Data, 104);
        peer.send_to(&stale.encode().unwrap(), server_address)
            .await
            .unwrap();
        let mut buffer = [0_u8; 128];
        let (length, source) =
            tokio::time::timeout(Duration::from_secs(1), peer.recv_from(&mut buffer))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(source, server_address);
        assert_eq!(
            UtpPacket::decode(&buffer[..length])
                .unwrap()
                .header
                .packet_type,
            UtpPacketType::Reset
        );

        assert!(handle.unregister_session(healthy_key).await.unwrap());
        handle.shutdown().await.unwrap();
        listener_task.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_full_incoming_syn_queue_does_not_block_sessions_and_recovers_capacity() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let key = UtpRouteKey {
            remote: peer.local_addr().unwrap(),
            connection_id: 17,
        };
        let (handle, mut incoming_syn, listener_task) =
            spawn_utp_listener_with_capacity(server, 1, 1);
        let mut packets = handle.register_session(key).await.unwrap();
        let (_, syn_1) = UtpConnection::initiate(20, 100, 4096);
        let (_, syn_2) = UtpConnection::initiate(21, 200, 4096);
        let (_, syn_3) = UtpConnection::initiate(22, 300, 4096);
        let state = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: key.connection_id,
                timestamp_microseconds: 250,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: 1,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };

        peer.send_to(&syn_1.encode().unwrap(), server_address)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while incoming_syn.len() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        peer.send_to(&syn_2.encode().unwrap(), server_address)
            .await
            .unwrap();
        peer.send_to(&state.encode().unwrap(), server_address)
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), packets.recv())
                .await
                .unwrap()
                .unwrap(),
            state
        );
        assert_eq!(incoming_syn.recv().await.unwrap().packet, syn_1);

        peer.send_to(&syn_3.encode().unwrap(), server_address)
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), incoming_syn.recv())
                .await
                .unwrap()
                .unwrap()
                .packet,
            syn_3
        );
        assert!(incoming_syn.try_recv().is_err());

        assert!(handle.unregister_session(key).await.unwrap());
        handle.shutdown().await.unwrap();
        listener_task.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_dropped_incoming_syn_receiver_does_not_stop_session_routing() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let key = UtpRouteKey {
            remote: peer.local_addr().unwrap(),
            connection_id: 17,
        };
        let (handle, incoming_syn, listener_task) = spawn_utp_listener_with_capacity(server, 1, 1);
        drop(incoming_syn);
        let mut packets = handle.register_session(key).await.unwrap();
        let (_, syn) = UtpConnection::initiate(20, 100, 4096);
        let state = |timestamp_microseconds| UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: key.connection_id,
                timestamp_microseconds,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: 1,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };

        peer.send_to(&syn.encode().unwrap(), server_address)
            .await
            .unwrap();
        for timestamp in [200, 201] {
            let expected = state(timestamp);
            peer.send_to(&expected.encode().unwrap(), server_address)
                .await
                .unwrap();
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(1), packets.recv())
                    .await
                    .unwrap()
                    .unwrap(),
                expected
            );
        }

        assert!(handle.unregister_session(key).await.unwrap());
        handle.shutdown().await.unwrap();
        listener_task.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_dropped_session_receiver_removes_only_its_route_and_resets_same_packet() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let dropped_key = UtpRouteKey {
            remote: peer.local_addr().unwrap(),
            connection_id: 17,
        };
        let healthy_key = UtpRouteKey {
            remote: peer.local_addr().unwrap(),
            connection_id: 18,
        };
        let (handle, _incoming_syn, listener_task) = spawn_utp_listener(server);
        let dropped_packets = handle.register_session(dropped_key).await.unwrap();
        let mut healthy_packets = handle.register_session(healthy_key).await.unwrap();
        drop(dropped_packets);
        let packet = |connection_id, timestamp_microseconds| UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Data,
                connection_id,
                timestamp_microseconds,
                timestamp_difference_microseconds: 5,
                wnd_size: 4096,
                seq_nr: 9,
                ack_nr: 4,
            },
            extensions: Vec::new(),
            payload: b"stale".to_vec(),
        };

        let cleanup_trigger = packet(dropped_key.connection_id, 100);
        peer.send_to(&cleanup_trigger.encode().unwrap(), server_address)
            .await
            .unwrap();
        let mut buffer = [0_u8; 128];
        let (length, source) =
            tokio::time::timeout(Duration::from_secs(1), peer.recv_from(&mut buffer))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(source, server_address);
        let reset = UtpPacket::decode(&buffer[..length]).unwrap();
        assert_eq!(reset.header.packet_type, UtpPacketType::Reset);
        assert_eq!(reset.header.connection_id, dropped_key.connection_id);
        assert_eq!(reset.header.seq_nr, cleanup_trigger.header.ack_nr);
        assert_eq!(reset.header.ack_nr, cleanup_trigger.header.seq_nr);

        let healthy_packet = packet(healthy_key.connection_id, 101);
        peer.send_to(&healthy_packet.encode().unwrap(), server_address)
            .await
            .unwrap();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(1), healthy_packets.recv())
                .await
                .unwrap()
                .unwrap(),
            healthy_packet
        );
        assert!(!handle.unregister_session(dropped_key).await.unwrap());

        let unmatched = packet(dropped_key.connection_id, 102);
        peer.send_to(&unmatched.encode().unwrap(), server_address)
            .await
            .unwrap();
        let (length, source) =
            tokio::time::timeout(Duration::from_secs(1), peer.recv_from(&mut buffer))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(source, server_address);
        let reset = UtpPacket::decode(&buffer[..length]).unwrap();
        assert_eq!(reset.header.packet_type, UtpPacketType::Reset);
        assert_eq!(reset.header.connection_id, dropped_key.connection_id);
        assert_eq!(reset.header.seq_nr, unmatched.header.ack_nr);
        assert_eq!(reset.header.ack_nr, unmatched.header.seq_nr);

        assert!(handle.unregister_session(healthy_key).await.unwrap());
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
        let mut clock_values = [200, 260].into_iter();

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
        assert_eq!(session.connection.consecutive_timeouts(), 0);
        assert_eq!(session.connection.reply_microseconds(), 50);
        assert_eq!(session.connection.rtt_ms(), 0);
        assert_eq!(session.connection.retransmission_timeout_ms(), 2000);
        client_handle.unregister_session(session.key).await.unwrap();

        server_task.await.unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_cancelled_shared_connect_releases_registered_route() {
        let silent_peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let remote = silent_peer.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (handle, _incoming, listener_task) = spawn_utp_listener(Arc::clone(&client));
        let connection_id = 7;

        let connect = connect_via_listener_with_clock(
            &client,
            &handle,
            remote,
            connection_id,
            100,
            4096,
            3,
            || 200,
            |_| Duration::from_secs(1),
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(20), connect)
                .await
                .is_err()
        );

        let key = UtpRouteKey {
            remote,
            connection_id,
        };
        let replacement = handle.register_session(key).await.unwrap();
        drop(replacement);
        assert!(handle.unregister_session(key).await.unwrap());

        handle.shutdown().await.unwrap();
        listener_task.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_shared_connect_uses_first_syn_ack_as_rtt_sample() {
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
            let (_, state) =
                UtpConnection::accept_syn(&incoming.packet, 40, 200_000, 0, 4096).unwrap();
            server_socket
                .send_to(&state.encode().unwrap(), incoming.remote)
                .await
                .unwrap();
        });
        let mut clock_values = [500_000].into_iter();

        let session = connect_via_listener_with_clock(
            &client,
            &client_handle,
            server_address,
            7,
            100_000,
            4096,
            0,
            || clock_values.next().unwrap(),
            |_| Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(session.connection.reply_microseconds(), 300_000);
        assert_eq!(session.connection.rtt_ms(), 50);
        assert_eq!(session.connection.rtt_var_ms(), 100);
        assert_eq!(session.connection.retransmission_timeout_ms(), 500);
        client_handle.unregister_session(session.key).await.unwrap();

        server_task.await.unwrap();
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_shared_connect_caps_syn_retransmission_timeout_to_u32_clock() {
        let server = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));
        let observed_timeouts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let timeout_samples = Arc::clone(&observed_timeouts);

        let result = connect_via_listener_with_clock(
            &client,
            &client_handle,
            server_address,
            7,
            100,
            4096,
            14,
            || 200,
            move |timeout_ms| {
                timeout_samples.lock().unwrap().push(timeout_ms);
                Duration::ZERO
            },
        )
        .await;
        let error = match result {
            Ok(_) => panic!("dropped SYN packets unexpectedly established a uTP connection"),
            Err(error) => error,
        };
        assert_eq!(error.to_string(), "uTP SYN acknowledgement timed out");
        {
            let observed_timeouts = observed_timeouts.lock().unwrap();
            assert_eq!(
                observed_timeouts.last(),
                Some(&UTP_MAX_RETRANSMISSION_TIMEOUT_MS)
            );
            assert!(
                observed_timeouts
                    .iter()
                    .all(|timeout| *timeout <= UTP_MAX_RETRANSMISSION_TIMEOUT_MS)
            );
        }

        client_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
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
            let mut payloads = Vec::new();
            for now in 400..=404 {
                let data = session.packets.recv().await.unwrap();
                let acknowledgement = session
                    .connection
                    .accept_data_and_build_ack(&data, now, UTP_CCONTROL_TARGET_MICROSECONDS, 4)
                    .unwrap();
                payloads.extend(session.connection.take_received_payloads());
                server_socket
                    .send_to(&acknowledgement.encode().unwrap(), session.remote)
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
            let window_update = UtpPacket {
                header: UtpHeader {
                    packet_type: UtpPacketType::State,
                    connection_id: session.connection.send_connection_id,
                    timestamp_microseconds: 405,
                    timestamp_difference_microseconds: 0,
                    wnd_size: 4,
                    seq_nr: session.connection.next_seq_nr,
                    ack_nr: session.connection.ack_nr,
                },
                extensions: Vec::new(),
                payload: Vec::new(),
            };
            server_socket
                .send_to(&window_update.encode().unwrap(), session.remote)
                .await
                .unwrap();
            for now in 406..=409 {
                let data = session.packets.recv().await.unwrap();
                let acknowledgement = session
                    .connection
                    .accept_data_and_build_ack(&data, now, UTP_CCONTROL_TARGET_MICROSECONDS, 4)
                    .unwrap();
                payloads.extend(session.connection.take_received_payloads());
                server_socket
                    .send_to(&acknowledgement.encode().unwrap(), session.remote)
                    .await
                    .unwrap();
            }
            assert_eq!(
                payloads.split_off(5),
                vec![
                    b"bl".to_vec(),
                    b"oc".to_vec(),
                    b"ke".to_vec(),
                    b"d".to_vec()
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
        let mut clock_value = 300_u32;

        let sent = send_bytes_via_session_with_clock(
            &client,
            &mut session,
            b"abcdefghij",
            0,
            4,
            || {
                let now = clock_value;
                clock_value = clock_value.wrapping_add(10);
                now
            },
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
            .unwrap(),
            7
        );
        assert_eq!(session.connection.acknowledgement_number(), 39);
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
    async fn bep29_duplicate_syn_retransmits_cached_state_without_second_accept() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let (handle, mut incoming_syn, listener_task) = spawn_utp_listener(Arc::clone(&server));
        let (_, syn) = UtpConnection::initiate(17, 100, 4096);
        peer.send_to(&syn.encode().unwrap(), server_address)
            .await
            .unwrap();
        let session =
            accept_via_listener_at(&server, &handle, &mut incoming_syn, 40, 200, 100, 4096)
                .await
                .unwrap();
        let mut buffer = [0_u8; 128];
        let (length, source) =
            tokio::time::timeout(Duration::from_secs(1), peer.recv_from(&mut buffer))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(source, server_address);
        let first_state = UtpPacket::decode(&buffer[..length]).unwrap();

        peer.send_to(&syn.encode().unwrap(), server_address)
            .await
            .unwrap();
        let (length, source) =
            tokio::time::timeout(Duration::from_secs(1), peer.recv_from(&mut buffer))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(source, server_address);
        assert_eq!(UtpPacket::decode(&buffer[..length]).unwrap(), first_state);
        assert!(incoming_syn.try_recv().is_err());

        assert!(handle.unregister_session(session.key).await.unwrap());
        handle.shutdown().await.unwrap();
        listener_task.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_remote_fin_during_write_preserves_received_payload() {
        remote_fin_during_write_preserves_payload(false, false).await;
    }

    #[tokio::test]
    async fn bep29_reordered_remote_fin_during_write_preserves_received_payload() {
        remote_fin_during_write_preserves_payload(true, false).await;
    }

    #[tokio::test]
    async fn bep29_stream_fin_payload_is_delivered_before_eof() {
        remote_fin_during_write_preserves_payload(false, true).await;
        remote_fin_during_write_preserves_payload(true, true).await;
    }

    async fn remote_fin_during_write_preserves_payload(reordered: bool, fin_payload: bool) {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _, client_listener) = spawn_utp_listener(Arc::clone(&client));
        let server_socket = Arc::clone(&server);
        let handle = server_handle.clone();
        let mut peer = tokio::spawn(async move {
            let mut session = accept_via_listener(&server_socket, &handle, &mut incoming, 128)
                .await
                .unwrap();
            assert!(matches!(
                receive_via_session(&server_socket, &mut session, 128)
                    .await
                    .unwrap(),
                UtpSessionReceive::Data(_)
            ));
            if reordered || fin_payload {
                let data = session
                    .connection
                    .send_data(b"final payload".to_vec(), utp_now_microseconds(), 0, 128)
                    .unwrap();
                let mut fin = session
                    .connection
                    .send_fin(utp_now_microseconds(), 0, 128)
                    .unwrap();
                if fin_payload {
                    fin.payload = b" and FIN payload".to_vec();
                }
                let packets = if reordered {
                    [&fin, &data]
                } else {
                    [&data, &fin]
                };
                for packet in packets {
                    server_socket
                        .send_to(&packet.encode().unwrap(), session.remote)
                        .await
                        .unwrap();
                }
                while session.connection.phase != UtpConnectionPhase::Closed {
                    let _ = receive_via_session(&server_socket, &mut session, 128)
                        .await
                        .unwrap();
                }
            } else {
                send_bytes_via_session(&server_socket, &mut session, b"final payload", 128)
                    .await
                    .unwrap();
                close_via_session(&server_socket, &handle, &mut session, 128)
                    .await
                    .unwrap();
            }
        });
        let mut stream =
            connect_stream_via_listener(Arc::clone(&client), client_handle.clone(), address, 16384)
                .await
                .unwrap();
        stream.write_all(&vec![1; 8192]).await.unwrap();
        let mut received = Vec::new();
        let result =
            tokio::time::timeout(Duration::from_secs(3), stream.read_to_end(&mut received)).await;
        let peer_result = tokio::time::timeout(Duration::from_secs(3), &mut peer).await;
        if peer_result.is_err() {
            peer.abort();
            let _ = peer.await;
        }
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
        peer_result.unwrap().unwrap();
        result.unwrap().unwrap();
        assert_eq!(
            received,
            if fin_payload {
                b"final payload and FIN payload".as_slice()
            } else {
                b"final payload".as_slice()
            }
        );
    }

    #[tokio::test]
    async fn bep29_stalled_stream_releases_route_on_drop_and_progress_deadline() {
        for drop_application in [true, false] {
            let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
            let address = server.local_addr().unwrap();
            let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
            let (sh, mut incoming, sl) = spawn_utp_listener(server.clone());
            let (ch, _, cl) = spawn_utp_listener(client.clone());
            let (ready, seen) = oneshot::channel();
            let (release, held) = oneshot::channel::<()>();
            let handle = sh.clone();
            let remote = tokio::spawn(async move {
                let mut session = accept_via_listener(&server, &handle, &mut incoming, 4096)
                    .await
                    .unwrap();
                let packet = session.packets.recv_timed().await.unwrap();
                assert_eq!(packet.packet.header.packet_type, UtpPacketType::Data);
                ready.send(session.connection.send_connection_id).unwrap();
                let _ = held.await;
            });
            let mut stream = connect_stream_via_listener(client, ch.clone(), address, 4096)
                .await
                .unwrap();
            stream.write_all(b"not acknowledged").await.unwrap();
            let id = seen.await.unwrap();
            tokio::time::pause();
            if drop_application {
                drop(stream);
                tokio::task::yield_now().await;
                tokio::time::advance(Duration::from_secs(6)).await;
            } else {
                tokio::time::advance(Duration::from_secs(31)).await;
                let error = stream.read_u8().await.unwrap_err();
                assert!(error.to_string().contains("progress deadline"));
                drop(stream);
            }
            for _ in 0..20 {
                tokio::task::yield_now().await;
            }
            assert!(
                !ch.unregister_session(UtpRouteKey {
                    remote: address,
                    connection_id: id
                })
                .await
                .unwrap(),
                "driver must release its route"
            );
            tokio::time::resume();
            let _ = release.send(());
            remote.await.unwrap();
            ch.shutdown().await.unwrap();
            sh.shutdown().await.unwrap();
            cl.await.unwrap();
            sl.await.unwrap();
        }
    }

    #[tokio::test]
    async fn bep29_stream_delivers_data_while_its_upload_is_unacknowledged() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (sh, mut incoming, sl) = spawn_utp_listener(server.clone());
        let (ch, _, cl) = spawn_utp_listener(client.clone());
        let socket = server.clone();
        let handle = sh.clone();
        let remote = tokio::spawn(async move {
            let mut session = accept_via_listener(&socket, &handle, &mut incoming, 4096)
                .await
                .unwrap();
            // Take the DATA off the demux without acknowledging it.
            let packet = session.packets.recv_timed().await.unwrap();
            assert_eq!(packet.packet.header.packet_type, UtpPacketType::Data);
            let previous_ack = session.connection.ack_nr;
            session
                .connection
                .accept_data_and_build_ack(&packet.packet, utp_now_microseconds(), 0, 4096)
                .unwrap();
            let mut data = session
                .connection
                .send_data(
                    b"download still flows".to_vec(),
                    utp_now_microseconds(),
                    0,
                    4096,
                )
                .unwrap();
            data.header.ack_nr = previous_ack;
            socket
                .send_to(&data.encode().unwrap(), session.remote)
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_secs(2)).await;
        });
        let mut stream =
            connect_stream_via_listener(client, ch.clone(), server.local_addr().unwrap(), 4096)
                .await
                .unwrap();
        stream.write_all(b"upload").await.unwrap();
        let mut received = [0; 20];
        let result =
            tokio::time::timeout(Duration::from_millis(500), stream.read_exact(&mut received))
                .await;
        remote.abort();
        drop(stream);
        ch.shutdown().await.unwrap();
        sh.shutdown().await.unwrap();
        cl.await.unwrap();
        sl.await.unwrap();
        result
            .expect("download must not wait for upload ACK")
            .unwrap();
        assert_eq!(&received, b"download still flows");
    }

    #[tokio::test]
    async fn bep29_registered_session_stream_round_trips_multiple_packets() {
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
            let session = accept_via_listener(
                &server_socket,
                &server_session_handle,
                &mut server_incoming,
                4096,
            )
            .await
            .unwrap();
            let mut stream =
                registered_session_into_stream(server_socket, server_session_handle, session, 4096);
            let mut request = vec![0_u8; 32 * 1024];
            tokio::time::timeout(Duration::from_secs(2), stream.read_exact(&mut request))
                .await
                .unwrap()
                .unwrap();
            assert!(
                request
                    .iter()
                    .copied()
                    .eq((0_u8..=255).cycle().take(request.len()))
            );
            stream.write_all(b"stream reply").await.unwrap();
            stream
        });

        let mut stream = connect_stream_via_listener(
            Arc::clone(&client),
            client_handle.clone(),
            server_address,
            4096,
        )
        .await
        .unwrap();
        let request: Vec<_> = (0_u8..=255).cycle().take(32 * 1024).collect();
        stream.write_all(&request).await.unwrap();
        let mut reply = [0_u8; 12];
        tokio::time::timeout(Duration::from_secs(2), stream.read_exact(&mut reply))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&reply, b"stream reply");

        drop(stream);
        drop(server_task.await.unwrap());
        tokio::task::yield_now().await;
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
        assert_eq!(connection.transmission_count(data.header.seq_nr), None);
        assert_eq!(connection.transmission_count(fin.header.seq_nr), Some(1));

        let fin_timeout_at = 130_u32
            .wrapping_add(u32::try_from(connection.retransmission_timeout_ms()).unwrap() * 1000);
        let retransmitted_fin = connection.handle_timeout(fin_timeout_at, 0, 4096).unwrap();
        assert_eq!(retransmitted_fin.header.seq_nr, fin.header.seq_nr);
        assert_eq!(connection.transmission_count(fin.header.seq_nr), Some(2));

        let fin_ack = UtpPacket {
            header: UtpHeader {
                ack_nr: fin.header.seq_nr,
                ..data_ack.header
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        let invalid_fin_ack = UtpPacket {
            header: UtpHeader {
                wnd_size: 123,
                ..fin_ack.header
            },
            extensions: vec![UtpExtension::Unknown {
                extension_type: 0,
                data: Vec::new(),
            }],
            ..fin_ack.clone()
        };
        let activity_before_invalid_ack = connection.last_activity_microseconds;
        assert!(
            connection
                .accept_fin_ack_at(&invalid_fin_ack, fin_timeout_at.wrapping_add(100))
                .is_err()
        );
        assert_eq!(connection.phase, UtpConnectionPhase::FinSent);
        assert_eq!(connection.transmission_count(fin.header.seq_nr), Some(2));
        assert_eq!(connection.consecutive_timeouts(), 1);
        assert_eq!(connection.peer_wnd_size(), 4096);
        assert_eq!(connection.rtt_ms(), 0);
        assert_eq!(connection.rtt_var_ms(), 0);
        assert_eq!(connection.retransmission_timeout_ms(), 2000);
        assert_eq!(connection.reply_microseconds(), 0);
        assert_eq!(
            connection.last_activity_microseconds,
            activity_before_invalid_ack
        );

        connection
            .accept_fin_ack_at(&fin_ack, fin_timeout_at.wrapping_add(200))
            .unwrap();
        assert_eq!(connection.phase, UtpConnectionPhase::Closed);
        assert_eq!(connection.transmission_count(fin.header.seq_nr), None);
        assert_eq!(connection.consecutive_timeouts(), 0);
        assert_eq!(connection.retransmission_timeout_ms(), 2000);
        assert_eq!(
            connection.reply_microseconds(),
            fin_timeout_at.wrapping_add(60)
        );
        assert_eq!(
            connection.last_activity_microseconds,
            fin_timeout_at.wrapping_add(200)
        );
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
    async fn bep29_close_linger_ends_after_peer_reset_and_resets_duplicate_fin() {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));
        let (route_unregistered, wait_for_route_unregister) = oneshot::channel();
        let (late_fin_checked, wait_for_late_fin_check) = oneshot::channel();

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

            let duplicate_fin_ack = UtpPacket {
                header: UtpHeader {
                    timestamp_microseconds: 325,
                    wnd_size: 123,
                    ..client_fin_ack.header
                },
                ..client_fin_ack.clone()
            };
            server_socket
                .send_to(&duplicate_fin_ack.encode().unwrap(), session.remote)
                .await
                .unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(5), session.packets.recv())
                    .await
                    .is_err()
            );

            let late_data = UtpPacket {
                header: UtpHeader {
                    packet_type: UtpPacketType::Data,
                    connection_id: session.connection.send_connection_id,
                    timestamp_microseconds: 327,
                    timestamp_difference_microseconds: 0,
                    wnd_size: 222,
                    seq_nr: client_fin.header.seq_nr.wrapping_sub(1),
                    ack_nr: peer_fin.header.seq_nr,
                },
                extensions: Vec::new(),
                payload: b"warmup".to_vec(),
            };
            server_socket
                .send_to(&late_data.encode().unwrap(), session.remote)
                .await
                .unwrap();
            assert!(
                tokio::time::timeout(Duration::from_millis(5), session.packets.recv())
                    .await
                    .is_err()
            );

            let reset = session.connection.send_reset(330, 0, 4096).unwrap();
            server_socket
                .send_to(&reset.encode().unwrap(), session.remote)
                .await
                .unwrap();

            tokio::time::sleep(Duration::from_millis(5)).await;
            let reset_key = UtpRouteKey {
                remote: session.remote,
                connection_id: peer_fin.header.connection_id,
            };
            let mut duplicate_fin_reset_packets = server_session_handle
                .register_session(reset_key)
                .await
                .unwrap();
            server_socket
                .send_to(&peer_fin.encode().unwrap(), session.remote)
                .await
                .unwrap();
            let repeated_reset =
                tokio::time::timeout(Duration::from_secs(1), duplicate_fin_reset_packets.recv())
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(repeated_reset.header.packet_type, UtpPacketType::Reset);
            assert_eq!(repeated_reset.header.ack_nr, peer_fin.header.seq_nr);
            assert!(
                !server_session_handle
                    .unregister_session(reset_key)
                    .await
                    .unwrap()
            );

            wait_for_route_unregister.await.unwrap();
            let mut reset_packets = server_session_handle
                .register_session(reset_key)
                .await
                .unwrap();
            server_socket
                .send_to(&peer_fin.encode().unwrap(), session.remote)
                .await
                .unwrap();
            let reset = tokio::time::timeout(Duration::from_secs(1), reset_packets.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(reset.header.packet_type, UtpPacketType::Reset);
            assert_eq!(reset.header.connection_id, peer_fin.header.connection_id);
            assert_eq!(reset.header.seq_nr, peer_fin.header.ack_nr);
            assert_eq!(reset.header.ack_nr, peer_fin.header.seq_nr);
            drop(reset_packets);
            assert!(
                !server_session_handle
                    .unregister_session(reset_key)
                    .await
                    .unwrap()
            );
            late_fin_checked.send(()).unwrap();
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
        assert_eq!(session.connection.peer_wnd_size(), 4096);
        assert_eq!(
            session.pending_receives,
            VecDeque::from([UtpSessionReceive::Eof])
        );
        route_unregistered.send(()).unwrap();
        wait_for_late_fin_check.await.unwrap();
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

    fn tolerant_fin_fixture(wrapped: bool) -> (UtpConnection, UtpPacket) {
        let (mut c, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        c.complete_initiator_handshake(&state).unwrap();
        c.last_cumulative_data_ack_nr = if wrapped { 1 } else { 100 };
        c.next_seq_nr = c.last_cumulative_data_ack_nr.wrapping_add(1);
        c.ack_nr = if wrapped { 65530 } else { 40 };
        let fin = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Fin,
                seq_nr: c.ack_nr.wrapping_add(1),
                ack_nr: c.last_cumulative_data_ack_nr,
                ..state.header
            },
            extensions: Vec::new(),
            payload: vec![99],
        };
        (c, fin)
    }

    #[test]
    fn bep29_fin_tolerance_preserves_validation_and_close_boundaries() {
        for wrapped in [false, true] {
            let (c, fin) = tolerant_fin_fixture(wrapped);
            for distance in [1, 2, 1025] {
                let mut p = fin.clone();
                p.header.seq_nr = c.ack_nr.wrapping_add(distance);
                assert_eq!(c.ignored_connected_fin(&p).unwrap(), None);
            }
            for distance in [1, 3] {
                let mut p = fin.clone();
                p.header.ack_nr = c.last_cumulative_data_ack_nr.wrapping_sub(distance);
                assert_eq!(c.ignored_connected_fin(&p).unwrap(), None);
            }
            let mut stale = fin.clone();
            stale.header.ack_nr = c.last_cumulative_data_ack_nr.wrapping_sub(4);
            assert_eq!(c.ignored_connected_fin(&stale).unwrap(), Some("stale_ack"));
            for phase in [
                UtpConnectionPhase::FinSent,
                UtpConnectionPhase::FinReceived,
                UtpConnectionPhase::Closing,
                UtpConnectionPhase::Closed,
            ] {
                let mut closing = c.clone();
                closing.phase = phase;
                assert_eq!(closing.ignored_connected_fin(&stale).unwrap(), None);
            }
            for field in [0, 1] {
                let mut p = fin.clone();
                if field == 0 {
                    p.header.seq_nr = c.ack_nr.wrapping_add(32768);
                } else {
                    p.header.ack_nr = c.last_cumulative_data_ack_nr.wrapping_add(32768);
                }
                assert_eq!(c.ignored_connected_fin(&p).unwrap(), None);
            }
            let mut invalid = stale.clone();
            invalid.header.connection_id ^= 1;
            assert!(c.ignored_connected_fin(&invalid).is_err());
            invalid = stale.clone();
            invalid.extensions = vec![UtpExtension::SelectiveAck(vec![1])];
            assert!(c.ignored_connected_fin(&invalid).is_err());
            invalid = stale;
            invalid.header.packet_type = UtpPacketType::Reset;
            assert!(c.ignored_connected_fin(&invalid).is_err());
        }
    }

    #[tokio::test]
    async fn bep29_fin_tolerance_keeps_session_alive_and_delivers_data_then_valid_fin() {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        for wrapped in [false, true] {
            for in_flight in [false, true] {
                let (mut connection, template) = tolerant_fin_fixture(wrapped);
                if in_flight {
                    connection.send_data(vec![8], 20, 0, 4096).unwrap();
                }
                let before = connection.clone();
                let (_sender, receiver) = mpsc::channel(1);
                let mut session = UtpRegisteredSession {
                    connection,
                    remote: peer.local_addr().unwrap(),
                    key: UtpRouteKey {
                        remote: peer.local_addr().unwrap(),
                        connection_id: 7,
                    },
                    packets: test_packet_receiver(receiver),
                    pending_receives: VecDeque::new(),
                    stream_buffered_bytes: None,
                    route_cleanup: None,
                };
                for case in 0..5 {
                    let mut p = template.clone();
                    match case {
                        0 => p.header.ack_nr = before.last_cumulative_data_ack_nr.wrapping_sub(4),
                        1 => p.header.ack_nr = before.next_seq_nr,
                        2 => p.header.seq_nr = before.ack_nr.wrapping_add(1026),
                        3 => p.header.seq_nr = before.ack_nr,
                        _ => p.header.seq_nr = before.ack_nr.wrapping_sub(1),
                    }
                    p.header.wnd_size = 0;
                    assert_eq!(
                        process_session_packet(&socket, &mut session, p, 100, 77, 4096)
                            .await
                            .unwrap(),
                        UtpSessionReceive::Pending
                    );
                    assert_eq!(session.connection, before);
                    assert!(session.pending_receives.is_empty());
                }
                let mut bytes = [0; 128];
                assert_eq!(
                    peer.try_recv_from(&mut bytes).unwrap_err().kind(),
                    std::io::ErrorKind::WouldBlock
                );
                let mut data = template.clone();
                data.header.packet_type = UtpPacketType::Data;
                data.header.ack_nr = before.next_seq_nr.wrapping_sub(1);
                data.payload = vec![1, 2, 3];
                assert_eq!(
                    process_session_packet(&socket, &mut session, data, 120, 0, 4096)
                        .await
                        .unwrap(),
                    UtpSessionReceive::Data(vec![vec![1, 2, 3]])
                );
                let mut valid = template.clone();
                valid.header.seq_nr = session.connection.ack_nr.wrapping_add(1);
                valid.header.ack_nr = before.next_seq_nr.wrapping_sub(1);
                valid.payload.clear();
                assert_eq!(
                    process_session_packet(&socket, &mut session, valid, 130, 0, 4096)
                        .await
                        .unwrap(),
                    UtpSessionReceive::Eof
                );
                // Drain DATA/FIN acknowledgements before the next independent session.
                while peer.try_recv_from(&mut bytes).is_ok() {}
            }
        }
    }

    #[tokio::test]
    async fn bep29_fin_failure_reports_sequence_context_without_changing_state() {
        let socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let (mut connection, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        connection.complete_initiator_handshake(&state).unwrap();
        let (_sender, receiver) = mpsc::channel(1);
        let remote = socket.local_addr().unwrap();
        let mut session = UtpRegisteredSession {
            connection,
            remote,
            key: UtpRouteKey {
                remote,
                connection_id: 7,
            },
            packets: test_packet_receiver(receiver),
            pending_receives: VecDeque::new(),
            stream_buffered_bytes: None,
            route_cleanup: None,
        };
        let fin = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Fin,
                seq_nr: 39_u16.wrapping_add(32768),
                ..state.header
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        let error = process_session_packet(&socket, &mut session, fin, 20, 0, 4096)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains("FIN packet is outside"));
        assert!(error.contains("fin_seq=32807"));
        assert!(error.contains("receive_ack=39"));
        assert!(error.contains("connection_id=7"));
        assert!(error.contains("phase=Connected"));
        assert_eq!(session.connection.ack_nr, 39);
        assert_eq!(session.connection.eof_pkt, None);
    }

    #[tokio::test]
    async fn bep29_fin_received_dispatcher_consumes_missing_data_piggyback_ack() {
        let socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let (mut initiator, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut acceptor, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        initiator.complete_initiator_handshake(&state).unwrap();

        let data_2 = initiator.send_data(vec![2], 20, 0, 4096).unwrap();
        let ack_2 = acceptor
            .accept_data_and_build_ack(&data_2, 30, 0, 4096)
            .unwrap();
        assert_eq!(acceptor.take_received_payloads(), vec![vec![2]]);
        initiator.accept_data_ack(&ack_2).unwrap();

        let reply_40 = acceptor.send_data(vec![40], 35, 0, 4096).unwrap();
        let mut missing_data_3 = initiator.send_data(vec![3], 40, 0, 4096).unwrap();
        let data_4 = initiator.send_data(vec![4], 41, 0, 4096).unwrap();
        let fin_5 = initiator.send_fin(42, 0, 4096).unwrap();
        acceptor
            .accept_data_and_build_ack(&data_4, 50, 0, 4096)
            .unwrap();
        acceptor
            .accept_fin_and_build_ack(&fin_5, 51, 0, 4096)
            .unwrap();
        assert_eq!(acceptor.phase, UtpConnectionPhase::FinReceived);
        assert_eq!(acceptor.in_flight_data_packets(), 1);

        missing_data_3.header.ack_nr = reply_40.header.seq_nr;
        let (_packets, packet_receiver) = mpsc::channel(1);
        let mut session = UtpRegisteredSession {
            connection: acceptor,
            remote: peer.local_addr().unwrap(),
            key: UtpRouteKey {
                remote: peer.local_addr().unwrap(),
                connection_id: 7,
            },
            packets: test_packet_receiver(packet_receiver),
            pending_receives: VecDeque::new(),
            stream_buffered_bytes: None,
            route_cleanup: None,
        };
        assert_eq!(
            process_session_packet(&socket, &mut session, missing_data_3, 60, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::DataAndEof(vec![vec![3], vec![4]])
        );
        assert_eq!(session.connection.in_flight_data_packets(), 0);
        assert_eq!(session.connection.phase, UtpConnectionPhase::Closed);
    }

    #[tokio::test]
    async fn bep29_fin_received_dispatcher_consumes_state_ack_for_in_flight_data() {
        let socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let (mut connection, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        connection.complete_initiator_handshake(&state).unwrap();
        let data = connection.send_data(vec![1], 20, 0, 4096).unwrap();
        connection.phase = UtpConnectionPhase::FinReceived;
        connection.eof_pkt = Some(42);
        let acknowledgement = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: connection.receive_connection_id,
                timestamp_microseconds: 30,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: data.header.seq_nr,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        let (_packets, packet_receiver) = mpsc::channel(1);
        let mut session = UtpRegisteredSession {
            connection,
            remote: peer.local_addr().unwrap(),
            key: UtpRouteKey {
                remote: peer.local_addr().unwrap(),
                connection_id: 7,
            },
            packets: test_packet_receiver(packet_receiver),
            pending_receives: VecDeque::new(),
            stream_buffered_bytes: None,
            route_cleanup: None,
        };

        assert_eq!(
            process_session_packet(&socket, &mut session, acknowledgement.clone(), 40, 0, 4096,)
                .await
                .unwrap(),
            UtpSessionReceive::State
        );
        assert_eq!(session.connection.in_flight_data_packets(), 0);
        assert_eq!(session.connection.phase, UtpConnectionPhase::FinReceived);

        let window_update = UtpPacket {
            header: UtpHeader {
                timestamp_microseconds: 50,
                wnd_size: 123,
                ..acknowledgement.header
            },
            ..acknowledgement
        };
        assert_eq!(
            process_session_packet(&socket, &mut session, window_update, 60, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::State
        );
        assert_eq!(session.connection.peer_wnd_size(), 123);
        assert_eq!(session.connection.phase, UtpConnectionPhase::FinReceived);
    }

    #[tokio::test]
    async fn bep29_fin_received_without_local_fin_does_not_guess_duplicate_fin_ack() {
        let socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let (mut connection, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        connection.complete_initiator_handshake(&state).unwrap();
        let peer_fin = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Fin,
                connection_id: connection.receive_connection_id,
                timestamp_microseconds: 20,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 41,
                ack_nr: connection.last_cumulative_data_ack_nr,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        connection
            .accept_fin_and_build_ack(&peer_fin, 30, 0, 4096)
            .unwrap();
        assert_eq!(connection.phase, UtpConnectionPhase::FinReceived);
        assert_eq!(connection.last_acked_fin_seq_nr, None);

        let guessed_fin_ack = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: connection.receive_connection_id,
                timestamp_microseconds: 40,
                timestamp_difference_microseconds: 0,
                wnd_size: 123,
                seq_nr: 50,
                ack_nr: connection.last_cumulative_data_ack_nr.wrapping_add(1),
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        let valid_window_update = UtpPacket {
            header: UtpHeader {
                timestamp_microseconds: 60,
                wnd_size: 456,
                ack_nr: connection.last_cumulative_data_ack_nr,
                ..guessed_fin_ack.header
            },
            ..guessed_fin_ack.clone()
        };
        let (_packets, packet_receiver) = mpsc::channel(1);
        let mut session = UtpRegisteredSession {
            connection,
            remote: peer.local_addr().unwrap(),
            key: UtpRouteKey {
                remote: peer.local_addr().unwrap(),
                connection_id: 7,
            },
            packets: test_packet_receiver(packet_receiver),
            pending_receives: VecDeque::new(),
            stream_buffered_bytes: None,
            route_cleanup: None,
        };

        assert_eq!(
            process_session_packet(&socket, &mut session, guessed_fin_ack, 50, 0, 4096)
                .await
                .unwrap_err()
                .to_string(),
            "uTP zero-window update has wrong ACK number"
        );
        assert_eq!(session.connection.phase, UtpConnectionPhase::FinReceived);
        assert_eq!(session.connection.last_acked_fin_seq_nr, None);
        assert_eq!(session.connection.peer_wnd_size(), 4096);
        assert_eq!(session.connection.last_activity_microseconds, 30);

        assert_eq!(
            process_session_packet(&socket, &mut session, valid_window_update, 70, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::State
        );
        assert_eq!(session.connection.peer_wnd_size(), 456);
        assert_eq!(session.connection.last_activity_microseconds, 70);
    }

    #[tokio::test]
    async fn bep29_crossed_fin_ack_waits_for_missing_peer_data_before_eof() {
        let socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let (mut connection, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        connection.complete_initiator_handshake(&state).unwrap();
        let local_fin = connection.send_fin(20, 0, 4096).unwrap();
        let peer_fin = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Fin,
                connection_id: connection.receive_connection_id,
                timestamp_microseconds: 30,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 41,
                ack_nr: local_fin.header.seq_nr,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        connection
            .accept_fin_and_build_ack(&peer_fin, 40, 0, 4096)
            .unwrap();
        let local_fin_ack = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: connection.receive_connection_id,
                timestamp_microseconds: 50,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 50,
                ack_nr: local_fin.header.seq_nr,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        let missing_peer_data = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Data,
                timestamp_microseconds: 70,
                seq_nr: 40,
                ..peer_fin.header
            },
            extensions: Vec::new(),
            payload: vec![40],
        };
        let empty_missing_peer_data = UtpPacket {
            payload: Vec::new(),
            ..missing_peer_data.clone()
        };
        let (_packets, packet_receiver) = mpsc::channel(1);
        let mut session = UtpRegisteredSession {
            connection,
            remote: peer.local_addr().unwrap(),
            key: UtpRouteKey {
                remote: peer.local_addr().unwrap(),
                connection_id: 7,
            },
            packets: test_packet_receiver(packet_receiver),
            pending_receives: VecDeque::new(),
            stream_buffered_bytes: None,
            route_cleanup: None,
        };

        assert_eq!(
            process_session_packet(&socket, &mut session, local_fin_ack, 60, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::State
        );
        assert_eq!(session.connection.phase, UtpConnectionPhase::FinReceived);
        assert_eq!(session.connection.acknowledgement_number(), 39);

        assert_eq!(
            process_session_packet(&socket, &mut session, empty_missing_peer_data, 70, 0, 4096)
                .await
                .unwrap_err()
                .to_string(),
            "uTP connected packet must be non-empty ST_DATA"
        );
        assert_eq!(session.connection.phase, UtpConnectionPhase::FinReceived);
        assert_eq!(session.connection.acknowledgement_number(), 39);
        assert_eq!(session.connection.last_activity_microseconds, 60);

        assert_eq!(
            process_session_packet(&socket, &mut session, missing_peer_data, 80, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::DataAndEof(vec![vec![40]])
        );
        assert_eq!(session.connection.phase, UtpConnectionPhase::Closed);
    }

    #[tokio::test]
    async fn bep29_fin_received_dispatcher_accepts_duplicate_fin_ack_at_sequence_zero() {
        let socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let (mut connection, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        connection.complete_initiator_handshake(&state).unwrap();
        connection.next_seq_nr = u16::MAX;
        let in_flight_data = connection.send_data(vec![1], 15, 0, 4096).unwrap();
        assert_eq!(in_flight_data.header.seq_nr, u16::MAX);
        let local_fin = connection.send_fin(20, 0, 4096).unwrap();
        assert_eq!(local_fin.header.seq_nr, 0);
        assert_eq!(connection.in_flight_data_packets(), 1);
        connection.phase = UtpConnectionPhase::Closing;
        connection.eof_pkt = Some(42);
        let fin_ack = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: connection.receive_connection_id,
                timestamp_microseconds: 30,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: local_fin.header.seq_nr,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        connection.accept_fin_ack_at(&fin_ack, 40).unwrap();
        assert_eq!(connection.phase, UtpConnectionPhase::FinReceived);
        assert_eq!(connection.last_cumulative_data_ack_nr, u16::MAX);
        assert_eq!(connection.in_flight_data_packets(), 0);
        assert_eq!(
            connection.transmission_count(in_flight_data.header.seq_nr),
            None
        );
        assert_eq!(connection.transmission_count(local_fin.header.seq_nr), None);
        assert_eq!(
            connection
                .send_data(vec![2], 45, 0, 4096)
                .unwrap_err()
                .to_string(),
            "uTP DATA requires a connected socket"
        );

        let invalid_duplicate_fin_ack = UtpPacket {
            header: UtpHeader {
                timestamp_microseconds: 50,
                wnd_size: 123,
                ..fin_ack.header
            },
            extensions: vec![UtpExtension::Unknown {
                extension_type: 0,
                data: Vec::new(),
            }],
            ..fin_ack.clone()
        };
        let duplicate_fin_ack = UtpPacket {
            header: UtpHeader {
                timestamp_microseconds: 70,
                wnd_size: 123,
                ..fin_ack.header
            },
            ..fin_ack
        };
        let (_packets, packet_receiver) = mpsc::channel(1);
        let mut session = UtpRegisteredSession {
            connection,
            remote: peer.local_addr().unwrap(),
            key: UtpRouteKey {
                remote: peer.local_addr().unwrap(),
                connection_id: 7,
            },
            packets: test_packet_receiver(packet_receiver),
            pending_receives: VecDeque::new(),
            stream_buffered_bytes: None,
            route_cleanup: None,
        };

        assert_eq!(
            process_session_packet(
                &socket,
                &mut session,
                invalid_duplicate_fin_ack,
                60,
                0,
                4096,
            )
            .await
            .unwrap_err()
            .to_string(),
            "uTP extension type zero terminates the extension chain"
        );
        assert_eq!(session.connection.peer_wnd_size(), 4096);
        assert_eq!(session.connection.phase, UtpConnectionPhase::FinReceived);
        assert_eq!(session.connection.acknowledgement_number(), 39);
        assert_eq!(session.connection.reply_microseconds(), 10);
        assert_eq!(session.connection.last_activity_microseconds, 40);

        assert_eq!(
            process_session_packet(&socket, &mut session, duplicate_fin_ack, 90, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::State
        );
        assert_eq!(session.connection.peer_wnd_size(), 123);
        assert_eq!(session.connection.phase, UtpConnectionPhase::FinReceived);
        assert_eq!(session.connection.acknowledgement_number(), 39);
        assert_eq!(session.connection.reply_microseconds(), 20);
        assert_eq!(session.connection.last_activity_microseconds, 90);
        assert_eq!(
            session.connection.last_acked_fin_seq_nr,
            Some(local_fin.header.seq_nr)
        );

        let reset = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Reset,
                connection_id: session.connection.receive_connection_id,
                timestamp_microseconds: 100,
                timestamp_difference_microseconds: 0,
                wnd_size: 0,
                seq_nr: 41,
                ack_nr: 39,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        session.connection.accept_reset(&reset, 110).unwrap();
        assert_eq!(session.connection.phase, UtpConnectionPhase::Reset);
        assert_eq!(session.connection.last_acked_fin_seq_nr, None);
    }

    #[tokio::test]
    async fn bep29_fin_sent_and_closing_dispatcher_accept_delayed_data_state() {
        let socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let (mut connection, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, handshake) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        connection.complete_initiator_handshake(&handshake).unwrap();
        let data = connection.send_data(vec![1], 20, 0, 4096).unwrap();
        let data_ack = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::State,
                connection_id: connection.receive_connection_id,
                timestamp_microseconds: 30,
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
                seq_nr: 40,
                ack_nr: data.header.seq_nr,
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        connection.accept_data_ack(&data_ack).unwrap();
        let local_fin = connection.send_fin(40, 0, 4096).unwrap();
        assert_ne!(data_ack.header.ack_nr, local_fin.header.seq_nr);

        let (_packets, packet_receiver) = mpsc::channel(1);
        let mut session = UtpRegisteredSession {
            connection,
            remote: peer.local_addr().unwrap(),
            key: UtpRouteKey {
                remote: peer.local_addr().unwrap(),
                connection_id: 7,
            },
            packets: test_packet_receiver(packet_receiver),
            pending_receives: VecDeque::new(),
            stream_buffered_bytes: None,
            route_cleanup: None,
        };
        let wrong_ack = UtpPacket {
            header: UtpHeader {
                ack_nr: data_ack.header.ack_nr.wrapping_sub(1),
                ..data_ack.header
            },
            ..data_ack.clone()
        };
        assert_eq!(
            process_session_packet(&socket, &mut session, wrong_ack, 50, 0, 4096)
                .await
                .unwrap_err()
                .to_string(),
            "uTP zero-window update has wrong ACK number"
        );
        assert_eq!(session.connection.phase, UtpConnectionPhase::FinSent);

        let fin_sent_update = UtpPacket {
            header: UtpHeader {
                timestamp_microseconds: 50,
                wnd_size: 123,
                ..data_ack.header
            },
            ..data_ack.clone()
        };
        assert_eq!(
            process_session_packet(&socket, &mut session, fin_sent_update, 60, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::State
        );
        assert_eq!(session.connection.phase, UtpConnectionPhase::FinSent);
        assert_eq!(session.connection.peer_wnd_size(), 123);

        let peer_fin = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Fin,
                timestamp_microseconds: 70,
                seq_nr: 40,
                wnd_size: 123,
                ..data_ack.header
            },
            extensions: Vec::new(),
            payload: Vec::new(),
        };
        session
            .connection
            .accept_fin_and_build_ack(&peer_fin, 80, 0, 4096)
            .unwrap();
        assert_eq!(session.connection.phase, UtpConnectionPhase::Closing);

        let closing_update = UtpPacket {
            header: UtpHeader {
                timestamp_microseconds: 90,
                wnd_size: 456,
                seq_nr: 41,
                ..data_ack.header
            },
            ..data_ack
        };
        assert_eq!(
            process_session_packet(&socket, &mut session, closing_update, 100, 0, 4096)
                .await
                .unwrap(),
            UtpSessionReceive::State
        );
        assert_eq!(session.connection.phase, UtpConnectionPhase::Closing);
        assert_eq!(session.connection.peer_wnd_size(), 456);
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
        server_session
            .pending_receives
            .push_back(UtpSessionReceive::Data(vec![b"stale".to_vec()]));
        let reset = client_session.connection.send_reset(300, 0, 4096).unwrap();
        client
            .send_to(&reset.encode().unwrap(), server_address)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while server_session.packets.resets.is_empty() {
                tokio::task::yield_now().await;
            }
        })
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
        assert!(server_session.pending_receives.is_empty());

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
            UtpSendTestConfig {
                timestamp_difference_microseconds: 0,
                wnd_size: 4096,
            },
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

    #[test]
    fn bep29_production_handshake_timing_uses_listener_arrival_instead_of_consumer_clock() {
        let (mut connection, syn) = UtpConnection::initiate(7, 100_000, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 200_000, 0, 4096).unwrap();
        let received = UtpReceivedPacket {
            packet: state,
            received_at_microseconds: 350_000,
        };
        let mut delayed_consumer_clock = || 900_000;

        let observed_at = UtpHandshakeTiming::Arrival
            .received_microseconds(&received, &mut delayed_consumer_clock);
        connection
            .complete_initiator_handshake_at(&received.packet, observed_at)
            .unwrap();
        connection.update_rtt(packet_rtt_milliseconds(
            syn.header.timestamp_microseconds,
            observed_at,
        ));

        assert_eq!(observed_at, 350_000);
        assert_eq!(connection.reply_microseconds(), 150_000);
        assert_eq!(connection.last_activity_microseconds, 350_000);
        assert_eq!(connection.rtt_ms(), 31);
    }

    #[tokio::test]
    async fn bep29_session_ack_window_counts_pending_stream_and_new_receive_payloads() {
        let socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 8);
        let (receiver, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 8).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        let data = sender.send_data(vec![1; 4], 20, 0, 8).unwrap();
        let (_packets, packet_receiver) = mpsc::channel(1);
        let mut session = UtpRegisteredSession {
            connection: receiver,
            remote: peer.local_addr().unwrap(),
            key: UtpRouteKey {
                remote: peer.local_addr().unwrap(),
                connection_id: 7,
            },
            packets: test_packet_receiver(packet_receiver),
            pending_receives: VecDeque::from([UtpSessionReceive::Data(vec![vec![0; 3]])]),
            stream_buffered_bytes: Some(Arc::new(AtomicUsize::new(2))),
            route_cleanup: None,
        };

        assert_eq!(
            process_session_packet(&socket, &mut session, data, 30, 0, 8)
                .await
                .unwrap(),
            UtpSessionReceive::Data(vec![vec![1; 4]])
        );
        let mut buffer = [0_u8; 128];
        let (length, _) = peer.recv_from(&mut buffer).await.unwrap();
        let acknowledgement = UtpPacket::decode(&buffer[..length]).unwrap();
        assert_eq!(acknowledgement.header.wnd_size, 0);
    }

    #[tokio::test]
    async fn bep29_utp_stream_read_releases_buffered_receive_window() {
        let buffered_bytes = Arc::new(AtomicUsize::new(5));
        let terminal_state = Arc::new(AtomicU8::new(UTP_STREAM_OPEN));
        let (window_updates, mut window_update_receiver) = mpsc::channel(1);
        let (inner, mut driver) = tokio::io::duplex(8);
        let mut stream = UtpStream {
            _application_lifetime: None,
            inner,
            buffered_bytes: Arc::clone(&buffered_bytes),
            window_updates,
            terminal_state,
            terminal_reason: Arc::new(std::sync::Mutex::new(None)),
        };
        driver.write_all(b"hello").await.unwrap();

        let mut first = [0_u8; 2];
        stream.read_exact(&mut first).await.unwrap();
        assert_eq!(&first, b"he");
        assert_eq!(buffered_bytes.load(Ordering::Acquire), 3);
        assert_eq!(window_update_receiver.recv().await, Some(()));

        let mut rest = [0_u8; 3];
        stream.read_exact(&mut rest).await.unwrap();
        assert_eq!(&rest, b"llo");
        assert_eq!(buffered_bytes.load(Ordering::Acquire), 0);
        assert_eq!(window_update_receiver.recv().await, Some(()));
    }

    #[tokio::test]
    async fn bep29_stream_consumption_builds_receive_window_update() {
        let socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let (mut peer_connection, syn) = UtpConnection::initiate(7, 0, 8);
        let (mut local_connection, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 8).unwrap();
        peer_connection
            .complete_initiator_handshake(&state)
            .unwrap();
        let first_data = peer_connection.send_data(vec![1], 20, 0, 8).unwrap();
        local_connection.accept_first_data(&first_data).unwrap();
        assert_eq!(local_connection.take_received_payloads(), vec![vec![1]]);
        let (_packets, packet_receiver) = mpsc::channel(1);
        let mut session = UtpRegisteredSession {
            connection: local_connection,
            remote: peer.local_addr().unwrap(),
            key: UtpRouteKey {
                remote: peer.local_addr().unwrap(),
                connection_id: 7,
            },
            packets: test_packet_receiver(packet_receiver),
            pending_receives: VecDeque::new(),
            stream_buffered_bytes: Some(Arc::new(AtomicUsize::new(3))),
            route_cleanup: None,
        };

        send_receive_window_update(&socket, &mut session, 8)
            .await
            .unwrap();
        let mut buffer = [0_u8; 128];
        let (length, _) = peer.recv_from(&mut buffer).await.unwrap();
        let update = UtpPacket::decode(&buffer[..length]).unwrap();
        assert_eq!(update.header.packet_type, UtpPacketType::State);
        assert_eq!(update.header.wnd_size, 5);
        peer_connection.accept_data_ack(&update).unwrap();
        assert_eq!(peer_connection.peer_wnd_size(), 5);
    }

    #[test]
    fn utp_stream_terminal_error_retains_driver_failure_reason() {
        let terminal = AtomicU8::new(UTP_STREAM_CONNECTION_ABORTED);
        let reason = std::sync::Mutex::new(Some("retransmission timed out".to_string()));
        let error = utp_stream_terminal_error(&terminal, &reason).unwrap();
        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionAborted);
        assert!(error.to_string().contains("retransmission timed out"));
    }

    #[tokio::test]
    async fn bep29_utp_stream_surfaces_reset_before_buffered_bytes() {
        let buffered_bytes = Arc::new(AtomicUsize::new(5));
        let terminal_state = Arc::new(AtomicU8::new(UTP_STREAM_CONNECTION_RESET));
        let (window_updates, _window_update_receiver) = mpsc::channel(1);
        let (inner, mut driver) = tokio::io::duplex(8);
        driver.write_all(b"stale").await.unwrap();
        let mut stream = UtpStream {
            _application_lifetime: None,
            inner,
            buffered_bytes,
            window_updates,
            terminal_state,
            terminal_reason: Arc::new(std::sync::Mutex::new(None)),
        };

        let mut byte = [0_u8; 1];
        let error = stream.read_exact(&mut byte).await.unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);
    }

    #[tokio::test]
    async fn bep29_full_stream_buffer_does_not_delay_peer_reset() {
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
        let (server_session, client_session) = tokio::join!(server_session, client_session);
        let mut server_session = server_session.unwrap();
        let mut client_session = client_session.unwrap();
        server_session
            .pending_receives
            .push_back(UtpSessionReceive::Data(vec![vec![7; 8]]));
        let mut stream = registered_session_into_stream(
            Arc::clone(&server),
            server_handle.clone(),
            server_session,
            4,
        );
        let buffered_bytes = Arc::clone(&stream.buffered_bytes);
        let terminal_state = Arc::clone(&stream.terminal_state);
        tokio::time::timeout(Duration::from_secs(1), async {
            while buffered_bytes.load(Ordering::Acquire) < 8 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let reset = client_session.connection.send_reset(300, 0, 4096).unwrap();
        client
            .send_to(&reset.encode().unwrap(), server_address)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while terminal_state.load(Ordering::Acquire) != UTP_STREAM_CONNECTION_RESET {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        let mut byte = [0_u8; 1];
        let error = stream.read_exact(&mut byte).await.unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::ConnectionReset);

        assert!(
            client_handle
                .unregister_session(client_session.key)
                .await
                .unwrap()
        );
        client_handle.shutdown().await.unwrap();
        server_handle.shutdown().await.unwrap();
        client_listener.await.unwrap();
        server_listener.await.unwrap();
    }

    #[tokio::test]
    async fn bep29_incoming_packets_do_not_postpone_zero_window_recovery() {
        let socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (_, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        sender.max_window = 0;
        let (packet_sender, packet_receiver) = mpsc::channel(64);
        let mut session = UtpRegisteredSession {
            connection: sender,
            remote: peer.local_addr().unwrap(),
            key: UtpRouteKey {
                remote: peer.local_addr().unwrap(),
                connection_id: 7,
            },
            packets: test_packet_receiver(packet_receiver),
            pending_receives: VecDeque::new(),
            stream_buffered_bytes: None,
            route_cleanup: None,
        };
        let chatter = tokio::spawn(async move {
            for _ in 0..200 {
                if packet_sender
                    .send(UtpReceivedPacket {
                        packet: state.clone(),
                        received_at_microseconds: 100,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
        let send = send_bytes_via_session_with_clock(
            &socket,
            &mut session,
            b"probe",
            0,
            4096,
            || 100,
            |_| Duration::from_millis(100),
        );
        tokio::pin!(send);
        let mut buffer = [0; 256];
        let received = tokio::select! {
            result = &mut send => panic!("send ended before probe: {result:?}"),
            result = tokio::time::timeout(Duration::from_secs(1), peer.recv_from(&mut buffer)) => result,
        };
        chatter.abort();
        let (length, _) = received
            .expect("incoming packets must not postpone recovery")
            .unwrap();
        assert_eq!(
            UtpPacket::decode(&buffer[..length]).unwrap().payload,
            b"probe"
        );
    }

    #[tokio::test]
    async fn bep29_send_bytes_recovers_zero_congestion_window_after_idle_timeout() {
        let socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
        let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
        let (mut receiver, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
        sender.complete_initiator_handshake(&state).unwrap();
        sender.max_window = 0;
        sender.packet_size = UTP_MIN_PACKET_SIZE;
        let (packet_sender, packet_receiver) = mpsc::channel(1);
        let mut session = UtpRegisteredSession {
            connection: sender,
            remote: peer.local_addr().unwrap(),
            key: UtpRouteKey {
                remote: peer.local_addr().unwrap(),
                connection_id: 7,
            },
            packets: test_packet_receiver(packet_receiver),
            pending_receives: VecDeque::new(),
            stream_buffered_bytes: None,
            route_cleanup: None,
        };
        let peer_task = tokio::spawn(async move {
            let mut buffer = [0_u8; 256];
            let (length, _) = peer.recv_from(&mut buffer).await.unwrap();
            let data = UtpPacket::decode(&buffer[..length]).unwrap();
            assert_eq!(data.payload, b"probe");
            let acknowledgement = receiver
                .accept_data_and_build_ack(&data, 200, 0, 4096)
                .unwrap();
            packet_sender
                .send(UtpReceivedPacket {
                    packet: acknowledgement,
                    received_at_microseconds: 200,
                })
                .await
                .unwrap();
        });
        let timeout_count = std::cell::Cell::new(0_u8);

        assert_eq!(
            send_bytes_via_session_with_clock(
                &socket,
                &mut session,
                b"probe",
                0,
                4096,
                || 100,
                |_| {
                    let count = timeout_count.get();
                    timeout_count.set(count + 1);
                    if count == 0 {
                        Duration::ZERO
                    } else {
                        Duration::from_secs(1)
                    }
                },
            )
            .await
            .unwrap(),
            5
        );
        peer_task.await.unwrap();
        assert!(session.connection.max_window() >= UTP_MIN_PACKET_SIZE);
        assert_eq!(session.connection.in_flight_data_packets(), 0);
    }
}

#[cfg(test)]
#[path = "utp/window_tests.rs"]
mod window_tests;
