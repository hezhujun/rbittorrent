use std::error::Error;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const HANDSHAKE_LENGTH: usize = 68;
pub const PROTOCOL_NAME: &[u8; 19] = b"BitTorrent protocol";
const EXTENSION_PROTOCOL_BYTE: usize = 5;
const EXTENSION_PROTOCOL_MASK: u8 = 0x10;
const DHT_BYTE: usize = 7;
const DHT_MASK: u8 = 0x01;
const V2_BYTE: usize = 7;
const V2_MASK: u8 = 0x10;
const FAST_EXTENSION_BYTE: usize = 7;
const FAST_EXTENSION_MASK: u8 = 0x04;

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct Handshake {
    pub reserved: [u8; 8],
    pub info_hash: [u8; 20],
    pub peer_id: [u8; 20],
}

impl Handshake {
    pub fn supports_extension_protocol(&self) -> bool {
        self.reserved[EXTENSION_PROTOCOL_BYTE] & EXTENSION_PROTOCOL_MASK != 0
    }

    pub fn enable_extension_protocol(&mut self) {
        self.reserved[EXTENSION_PROTOCOL_BYTE] |= EXTENSION_PROTOCOL_MASK;
    }

    pub fn supports_dht(&self) -> bool {
        self.reserved[DHT_BYTE] & DHT_MASK != 0
    }

    pub fn enable_dht(&mut self) {
        self.reserved[DHT_BYTE] |= DHT_MASK;
    }

    pub fn supports_v2(&self) -> bool {
        self.reserved[V2_BYTE] & V2_MASK != 0
    }

    pub fn enable_v2(&mut self) {
        self.reserved[V2_BYTE] |= V2_MASK;
    }

    pub fn supports_fast_extension(&self) -> bool {
        self.reserved[FAST_EXTENSION_BYTE] & FAST_EXTENSION_MASK != 0
    }

    pub fn enable_fast_extension(&mut self) {
        self.reserved[FAST_EXTENSION_BYTE] |= FAST_EXTENSION_MASK;
    }

    pub fn encode(&self) -> [u8; HANDSHAKE_LENGTH] {
        let mut encoded = [0; HANDSHAKE_LENGTH];

        encoded[0] = PROTOCOL_NAME.len() as u8;
        encoded[1..20].copy_from_slice(PROTOCOL_NAME);
        encoded[20..28].copy_from_slice(&self.reserved);
        encoded[28..48].copy_from_slice(&self.info_hash);
        encoded[48..68].copy_from_slice(&self.peer_id);

        encoded
    }

    pub fn decode(encoded: &[u8]) -> Result<Self, Box<dyn Error>> {
        if encoded.len() != HANDSHAKE_LENGTH {
            return Err("handshake must be exactly 68 bytes".into());
        }
        if encoded[0] as usize != PROTOCOL_NAME.len() {
            return Err("handshake protocol name length must be 19".into());
        }
        if &encoded[1..20] != PROTOCOL_NAME {
            return Err("handshake protocol name must be BitTorrent protocol".into());
        }

        let mut reserved = [0; 8];
        reserved.copy_from_slice(&encoded[20..28]);
        let mut info_hash = [0; 20];
        info_hash.copy_from_slice(&encoded[28..48]);
        let mut peer_id = [0; 20];
        peer_id.copy_from_slice(&encoded[48..68]);

        Ok(Self {
            reserved,
            info_hash,
            peer_id,
        })
    }

    pub async fn read_from<R>(reader: &mut R) -> Result<Self, Box<dyn Error>>
    where
        R: AsyncRead + Unpin,
    {
        let mut encoded = [0; HANDSHAKE_LENGTH];
        reader.read_exact(&mut encoded).await?;
        Self::decode(&encoded)
    }

    pub async fn write_to<W>(&self, writer: &mut W) -> Result<(), Box<dyn Error>>
    where
        W: AsyncWrite + Unpin,
    {
        writer.write_all(&self.encode()).await?;
        Ok(())
    }
}

pub(crate) async fn read_handshake_with_timeout<R>(
    reader: &mut R,
    handshake_timeout: Duration,
) -> Result<Handshake, Box<dyn Error>>
where
    R: AsyncRead + Unpin,
{
    match tokio::time::timeout(handshake_timeout, Handshake::read_from(reader)).await {
        Ok(result) => result,
        Err(_) => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "peer handshake timed out",
        )
        .into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handshake_encodes_bep03_byte_layout() {
        let handshake = Handshake {
            reserved: [0; 8],
            info_hash: [0x11; 20],
            peer_id: *b"-RB0001-LOCAL--PEER1",
        };

        let encoded = handshake.encode();

        assert_eq!(encoded.len(), 68);
        assert_eq!(encoded[0], 19);
        assert_eq!(&encoded[1..20], b"BitTorrent protocol");
        assert_eq!(&encoded[20..28], &[0; 8]);
        assert_eq!(&encoded[28..48], &[0x11; 20]);
        assert_eq!(&encoded[48..68], b"-RB0001-LOCAL--PEER1");
    }

    #[test]
    fn handshake_decodes_bep03_byte_layout() {
        let expected = Handshake {
            reserved: [0, 0, 0, 0, 0, 0x10, 0, 0],
            info_hash: [0x22; 20],
            peer_id: *b"-RB0001-REMOTE-PEER1",
        };

        let decoded = Handshake::decode(&expected.encode()).unwrap();

        assert_eq!(decoded, expected);
    }

    #[test]
    fn handshake_checks_and_enables_bep10_reserved_bit_without_changing_other_bits() {
        let mut handshake = Handshake {
            reserved: [0x80, 0, 0, 0, 0, 0x02, 0, 0x01],
            info_hash: [0; 20],
            peer_id: [0; 20],
        };
        assert!(!handshake.supports_extension_protocol());

        handshake.enable_extension_protocol();

        assert!(handshake.supports_extension_protocol());
        assert_eq!(handshake.reserved, [0x80, 0, 0, 0, 0, 0x12, 0, 0x01]);
        assert!(
            Handshake::decode(&handshake.encode())
                .unwrap()
                .supports_extension_protocol()
        );
    }

    #[test]
    fn handshake_checks_and_enables_bep5_reserved_bit_without_changing_other_bits() {
        let mut handshake = Handshake {
            reserved: [0x80, 0, 0, 0, 0, 0x12, 0, 0x80],
            info_hash: [0; 20],
            peer_id: [0; 20],
        };
        assert!(!handshake.supports_dht());

        handshake.enable_dht();

        assert!(handshake.supports_dht());
        assert_eq!(handshake.reserved, [0x80, 0, 0, 0, 0, 0x12, 0, 0x81]);
        assert!(handshake.supports_extension_protocol());
        assert!(
            Handshake::decode(&handshake.encode())
                .unwrap()
                .supports_dht()
        );
    }

    #[test]
    fn handshake_checks_and_enables_bep52_reserved_bit_without_changing_other_bits() {
        let mut handshake = Handshake {
            reserved: [0x80, 0, 0, 0, 0, 0x10, 0, 0x01],
            info_hash: [0; 20],
            peer_id: [0; 20],
        };
        assert!(!handshake.supports_v2());

        handshake.enable_v2();

        assert!(handshake.supports_v2());
        assert_eq!(handshake.reserved, [0x80, 0, 0, 0, 0, 0x10, 0, 0x11]);
        assert!(
            Handshake::decode(&handshake.encode())
                .unwrap()
                .supports_v2()
        );
    }

    #[test]
    fn handshake_checks_and_enables_bep6_reserved_bit_without_changing_other_bits() {
        let mut handshake = Handshake {
            reserved: [0x80, 0, 0, 0, 0, 0x10, 0, 0x11],
            info_hash: [0; 20],
            peer_id: [0; 20],
        };
        assert!(!handshake.supports_fast_extension());

        handshake.enable_fast_extension();

        assert!(handshake.supports_fast_extension());
        assert_eq!(handshake.reserved, [0x80, 0, 0, 0, 0, 0x10, 0, 0x15]);
        assert!(
            Handshake::decode(&handshake.encode())
                .unwrap()
                .supports_fast_extension()
        );
    }

    #[test]
    fn handshake_rejects_invalid_length_and_protocol_header() {
        assert_eq!(
            Handshake::decode(&[0; 67]).unwrap_err().to_string(),
            "handshake must be exactly 68 bytes"
        );

        let mut invalid_name_length = Handshake {
            reserved: [0; 8],
            info_hash: [0; 20],
            peer_id: [0; 20],
        }
        .encode();
        invalid_name_length[0] = 18;
        assert_eq!(
            Handshake::decode(&invalid_name_length)
                .unwrap_err()
                .to_string(),
            "handshake protocol name length must be 19"
        );

        let mut invalid_protocol_name = Handshake {
            reserved: [0; 8],
            info_hash: [0; 20],
            peer_id: [0; 20],
        }
        .encode();
        invalid_protocol_name[1] = b'b';
        assert_eq!(
            Handshake::decode(&invalid_protocol_name)
                .unwrap_err()
                .to_string(),
            "handshake protocol name must be BitTorrent protocol"
        );
    }

    #[tokio::test]
    async fn handshake_stream_io_reads_fragmented_bytes() {
        let expected = Handshake {
            reserved: [0; 8],
            info_hash: [0x33; 20],
            peer_id: *b"-RB0001-MOCK---PEER1",
        };
        let encoded = expected.encode();
        let (mut client, mut mock_peer) = tokio::io::duplex(HANDSHAKE_LENGTH);

        let mock = tokio::spawn(async move {
            mock_peer.write_all(&encoded[..17]).await.unwrap();
            mock_peer.write_all(&encoded[17..]).await.unwrap();
        });

        let received = Handshake::read_from(&mut client).await.unwrap();

        mock.await.unwrap();
        assert_eq!(received, expected);
    }

    #[tokio::test]
    async fn handshake_stream_io_writes_all_bytes() {
        let expected = Handshake {
            reserved: [0; 8],
            info_hash: [0x44; 20],
            peer_id: *b"-RB0001-LOCAL--PEER1",
        };
        let (mut client, mut mock_peer) = tokio::io::duplex(HANDSHAKE_LENGTH);

        expected.write_to(&mut client).await.unwrap();
        let received = Handshake::read_from(&mut mock_peer).await.unwrap();

        assert_eq!(received, expected);
    }

    #[tokio::test]
    async fn handshake_stream_io_rejects_truncated_handshake() {
        let (mut client, mut mock_peer) = tokio::io::duplex(HANDSHAKE_LENGTH);

        mock_peer
            .write_all(&[0; HANDSHAKE_LENGTH - 1])
            .await
            .unwrap();
        drop(mock_peer);

        let error = Handshake::read_from(&mut client).await.unwrap_err();

        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::UnexpectedEof
        );
    }
}
