use std::io;
use std::pin::Pin;
use std::sync::OnceLock;
use std::task::{Context, Poll};

use num_bigint::BigUint;
use sha1::{Digest, Sha1};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

pub const MSE_DH_PUBLIC_KEY_LENGTH: usize = 96;
pub const MSE_DH_PRIVATE_KEY_LENGTH: usize = 20;
pub const MSE_MAX_PADDING_LENGTH: usize = 512;
pub const MSE_MAX_INITIAL_PAYLOAD_LENGTH: usize = 68;
const MSE_VERIFICATION_CONSTANT: [u8; 8] = [0; 8];
const MSE_CRYPTO_PLAINTEXT: u32 = 0x01;
const MSE_CRYPTO_RC4: u32 = 0x02;
const WEBTORRENT_CRYPTO_PLAINTEXT_AND_RC4: u32 = 0x0000_0102;

const MSE_DH_PRIME_HEX: &str = concat!(
    "FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD1",
    "29024E088A67CC74020BBEA63B139B22514A08798E3404DD",
    "EF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C2",
    "45E485B576625E7EC6F44C42E9A63A36210000000000090563",
);

fn dh_prime() -> &'static BigUint {
    static PRIME: OnceLock<BigUint> = OnceLock::new();
    PRIME.get_or_init(|| {
        BigUint::parse_bytes(MSE_DH_PRIME_HEX.as_bytes(), 16)
            .expect("the built-in MSE DH prime must be valid hexadecimal")
    })
}

fn fixed_width_96(value: &BigUint) -> Result<[u8; MSE_DH_PUBLIC_KEY_LENGTH], io::Error> {
    let bytes = value.to_bytes_be();
    if bytes.len() > MSE_DH_PUBLIC_KEY_LENGTH {
        return Err(invalid_data("MSE DH value exceeds 768 bits"));
    }
    let mut encoded = [0; MSE_DH_PUBLIC_KEY_LENGTH];
    encoded[MSE_DH_PUBLIC_KEY_LENGTH - bytes.len()..].copy_from_slice(&bytes);
    Ok(encoded)
}

#[derive(Debug, Clone)]
pub struct MseKeyExchange {
    private_key: [u8; MSE_DH_PRIVATE_KEY_LENGTH],
    public_key: [u8; MSE_DH_PUBLIC_KEY_LENGTH],
}

impl MseKeyExchange {
    pub fn generate() -> Self {
        loop {
            let private_key = rand::random();
            if let Ok(exchange) = Self::from_private_key(private_key) {
                return exchange;
            }
        }
    }

    pub fn from_private_key(
        private_key: [u8; MSE_DH_PRIVATE_KEY_LENGTH],
    ) -> Result<Self, io::Error> {
        let exponent = BigUint::from_bytes_be(&private_key);
        if exponent == BigUint::ZERO {
            return Err(invalid_data("MSE DH private key must be non-zero"));
        }
        let public = BigUint::from(2_u8).modpow(&exponent, dh_prime());
        Ok(Self {
            private_key,
            public_key: fixed_width_96(&public)?,
        })
    }

    pub fn public_key(&self) -> &[u8; MSE_DH_PUBLIC_KEY_LENGTH] {
        &self.public_key
    }

    pub fn compute_shared_secret(
        &self,
        remote_public_key: &[u8; MSE_DH_PUBLIC_KEY_LENGTH],
    ) -> Result<[u8; MSE_DH_PUBLIC_KEY_LENGTH], io::Error> {
        let remote = BigUint::from_bytes_be(remote_public_key);
        let prime = dh_prime();
        if remote < BigUint::from(2_u8) || remote >= prime - BigUint::from(1_u8) {
            return Err(invalid_data(
                "MSE DH public key must be in the range 2..=p-2",
            ));
        }
        let exponent = BigUint::from_bytes_be(&self.private_key);
        fixed_width_96(&remote.modpow(&exponent, prime))
    }
}

pub fn mse_req1_hash(shared_secret: &[u8; MSE_DH_PUBLIC_KEY_LENGTH]) -> [u8; 20] {
    sha1_parts(&[b"req1", shared_secret])
}

pub fn mse_obfuscated_skey_hash(
    shared_secret: &[u8; MSE_DH_PUBLIC_KEY_LENGTH],
    skey: &[u8; 20],
) -> [u8; 20] {
    let req2 = sha1_parts(&[b"req2", skey]);
    let req3 = sha1_parts(&[b"req3", shared_secret]);
    std::array::from_fn(|index| req2[index] ^ req3[index])
}

pub fn mse_rc4_keys(
    shared_secret: &[u8; MSE_DH_PUBLIC_KEY_LENGTH],
    skey: &[u8; 20],
) -> ([u8; 20], [u8; 20]) {
    (
        sha1_parts(&[b"keyA", shared_secret, skey]),
        sha1_parts(&[b"keyB", shared_secret, skey]),
    )
}

/// Stateful RC4 transform used only for MSE/PE wire compatibility.
///
/// RC4 is cryptographically broken and must not be reused for new protocols.
#[derive(Clone)]
pub struct Rc4State {
    permutation: [u8; 256],
    i: u8,
    j: u8,
}

impl Rc4State {
    pub fn new(key: &[u8]) -> Result<Self, io::Error> {
        if key.is_empty() || key.len() > 256 {
            return Err(invalid_data(
                "RC4 key length must be between 1 and 256 bytes",
            ));
        }
        let mut permutation = std::array::from_fn(|index| index as u8);
        let mut j = 0_u8;
        for index in 0..256 {
            j = j
                .wrapping_add(permutation[index])
                .wrapping_add(key[index % key.len()]);
            permutation.swap(index, usize::from(j));
        }
        Ok(Self {
            permutation,
            i: 0,
            j: 0,
        })
    }

    pub fn new_mse(key: &[u8; 20]) -> Self {
        let mut state = Self::new(key).expect("a 20-byte MSE key is always a valid RC4 key");
        let mut discarded = [0; 1024];
        state.apply(&mut discarded);
        state
    }

    pub fn apply(&mut self, bytes: &mut [u8]) {
        for byte in bytes {
            *byte ^= self.next_byte();
        }
    }

    fn advance(&mut self, length: usize) {
        for _ in 0..length {
            self.next_byte();
        }
    }

    fn next_byte(&mut self) -> u8 {
        self.i = self.i.wrapping_add(1);
        self.j = self.j.wrapping_add(self.permutation[usize::from(self.i)]);
        self.permutation
            .swap(usize::from(self.i), usize::from(self.j));
        let index = self.permutation[usize::from(self.i)]
            .wrapping_add(self.permutation[usize::from(self.j)]);
        self.permutation[usize::from(index)]
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum MseRole {
    Initiator,
    Responder,
}

pub struct MseRc4Pair {
    outgoing: Rc4State,
    incoming: Rc4State,
}

impl MseRc4Pair {
    pub fn new(
        role: MseRole,
        shared_secret: &[u8; MSE_DH_PUBLIC_KEY_LENGTH],
        skey: &[u8; 20],
    ) -> Self {
        let (key_a, key_b) = mse_rc4_keys(shared_secret, skey);
        let (outgoing_key, incoming_key) = match role {
            MseRole::Initiator => (&key_a, &key_b),
            MseRole::Responder => (&key_b, &key_a),
        };
        Self {
            outgoing: Rc4State::new_mse(outgoing_key),
            incoming: Rc4State::new_mse(incoming_key),
        }
    }

    pub fn apply_outgoing(&mut self, bytes: &mut [u8]) {
        self.outgoing.apply(bytes);
    }

    pub fn apply_incoming(&mut self, bytes: &mut [u8]) {
        self.incoming.apply(bytes);
    }

    fn into_directions(self) -> (Rc4State, Rc4State) {
        (self.incoming, self.outgoing)
    }
}

pub struct MseEncryptedStream<S> {
    inner: S,
    incoming: Rc4State,
    outgoing: Rc4State,
    write_buffer: Vec<u8>,
}

impl<S> MseEncryptedStream<S> {
    fn new(inner: S, ciphers: MseRc4Pair) -> Self {
        let (incoming, outgoing) = ciphers.into_directions();
        Self {
            inner,
            incoming,
            outgoing,
            write_buffer: Vec::new(),
        }
    }

    pub fn into_inner(self) -> S {
        self.inner
    }
}

impl<S: std::fmt::Debug> std::fmt::Debug for MseEncryptedStream<S> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MseEncryptedStream")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for MseEncryptedStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let filled_before = buffer.filled().len();
        match Pin::new(&mut self.inner).poll_read(context, buffer) {
            Poll::Ready(Ok(())) => {
                let filled_after = buffer.filled().len();
                self.incoming
                    .apply(&mut buffer.filled_mut()[filled_before..filled_after]);
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for MseEncryptedStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.as_mut().get_mut();
        this.write_buffer.clear();
        this.write_buffer.extend_from_slice(buffer);
        let mut trial = this.outgoing.clone();
        trial.apply(&mut this.write_buffer);
        match Pin::new(&mut this.inner).poll_write(context, &this.write_buffer) {
            Poll::Ready(Ok(written)) => {
                if written == buffer.len() {
                    this.outgoing = trial;
                } else {
                    this.outgoing.advance(written);
                }
                Poll::Ready(Ok(written))
            }
            other => other,
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(context)
    }
}

pub async fn initiate_mse<S>(stream: S, skey: [u8; 20]) -> Result<MseEncryptedStream<S>, io::Error>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let padding_length = rand::random_range(0..=MSE_MAX_PADDING_LENGTH);
    let padding = (0..padding_length).map(|_| rand::random()).collect();
    initiate_mse_with_padding(stream, skey, padding).await
}

async fn initiate_mse_with_padding<S>(
    mut stream: S,
    skey: [u8; 20],
    padding_a: Vec<u8>,
) -> Result<MseEncryptedStream<S>, io::Error>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    validate_padding(&padding_a)?;
    let exchange = MseKeyExchange::generate();
    stream.write_all(exchange.public_key()).await?;
    stream.write_all(&padding_a).await?;

    let mut remote_public_key = [0; MSE_DH_PUBLIC_KEY_LENGTH];
    stream.read_exact(&mut remote_public_key).await?;
    let shared_secret = exchange.compute_shared_secret(&remote_public_key)?;
    let mut ciphers = MseRc4Pair::new(MseRole::Initiator, &shared_secret, &skey);

    let mut request = Vec::with_capacity(40 + 16);
    request.extend_from_slice(&mse_req1_hash(&shared_secret));
    request.extend_from_slice(&mse_obfuscated_skey_hash(&shared_secret, &skey));
    let mut encrypted_payload = MseInitiatorPayload {
        methods: MseCryptoMethods::RC4,
        padding: Vec::new(),
        initial_payload: Vec::new(),
    }
    .encode()?;
    ciphers.apply_outgoing(&mut encrypted_payload);
    request.extend_from_slice(&encrypted_payload);
    stream.write_all(&request).await?;

    let marker = encrypted_verification_constant(MseRole::Initiator, &shared_secret, &skey, false);
    scan_for_marker(&mut stream, &marker, MSE_MAX_PADDING_LENGTH).await?;
    let mut response_prefix = [0; 14];
    response_prefix[..8].copy_from_slice(&marker);
    stream.read_exact(&mut response_prefix[8..]).await?;
    ciphers.apply_incoming(&mut response_prefix);
    let padding_length = usize::from(u16::from_be_bytes(
        response_prefix[12..14].try_into().unwrap(),
    ));
    if padding_length > MSE_MAX_PADDING_LENGTH {
        return Err(invalid_data("MSE PadD exceeds 512 bytes"));
    }
    let mut padding = vec![0; padding_length];
    stream.read_exact(&mut padding).await?;
    ciphers.apply_incoming(&mut padding);
    let mut full_response = response_prefix.to_vec();
    full_response.extend_from_slice(&padding);
    let response = MseResponderPayload::decode(&full_response)?;
    if response.selected != MseCryptoMethod::Rc4 {
        return Err(invalid_data("MSE responder did not select RC4"));
    }
    Ok(MseEncryptedStream::new(stream, ciphers))
}

pub async fn accept_mse<S>(
    stream: S,
    skeys: &[[u8; 20]],
) -> Result<([u8; 20], MseEncryptedStream<S>), io::Error>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let padding_length = rand::random_range(0..=MSE_MAX_PADDING_LENGTH);
    let padding = (0..padding_length).map(|_| rand::random()).collect();
    accept_mse_with_padding(stream, skeys, padding).await
}

async fn accept_mse_with_padding<S>(
    mut stream: S,
    skeys: &[[u8; 20]],
    padding_b: Vec<u8>,
) -> Result<([u8; 20], MseEncryptedStream<S>), io::Error>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    if skeys.is_empty() {
        return Err(invalid_data("MSE responder has no registered torrent keys"));
    }
    validate_padding(&padding_b)?;
    let exchange = MseKeyExchange::generate();
    let mut remote_public_key = [0; MSE_DH_PUBLIC_KEY_LENGTH];
    stream.read_exact(&mut remote_public_key).await?;
    stream.write_all(exchange.public_key()).await?;
    stream.write_all(&padding_b).await?;
    let shared_secret = exchange.compute_shared_secret(&remote_public_key)?;

    let req1 = mse_req1_hash(&shared_secret);
    scan_for_marker(&mut stream, &req1, MSE_MAX_PADDING_LENGTH).await?;
    let mut obfuscated = [0; 20];
    stream.read_exact(&mut obfuscated).await?;
    let skey = skeys
        .iter()
        .copied()
        .find(|candidate| mse_obfuscated_skey_hash(&shared_secret, candidate) == obfuscated)
        .ok_or_else(|| invalid_data("MSE SKEY does not match a registered torrent"))?;

    let mut ciphers = MseRc4Pair::new(MseRole::Responder, &shared_secret, &skey);
    let mut prefix = [0; 14];
    stream.read_exact(&mut prefix).await?;
    ciphers.apply_incoming(&mut prefix);
    if prefix[..8] != MSE_VERIFICATION_CONSTANT {
        return Err(invalid_data("MSE initiator VC mismatch"));
    }
    let padding_length = usize::from(u16::from_be_bytes(prefix[12..14].try_into().unwrap()));
    if padding_length > MSE_MAX_PADDING_LENGTH {
        return Err(invalid_data("MSE PadC exceeds 512 bytes"));
    }
    let mut suffix = vec![0; padding_length + 2];
    stream.read_exact(&mut suffix).await?;
    ciphers.apply_incoming(&mut suffix);
    let initial_payload_length = usize::from(u16::from_be_bytes(
        suffix[padding_length..].try_into().unwrap(),
    ));
    if initial_payload_length > MSE_MAX_INITIAL_PAYLOAD_LENGTH {
        return Err(invalid_data("MSE initial payload exceeds 68 bytes"));
    }
    let mut initial_payload = vec![0; initial_payload_length];
    stream.read_exact(&mut initial_payload).await?;
    ciphers.apply_incoming(&mut initial_payload);
    let mut encoded_payload = prefix.to_vec();
    encoded_payload.extend_from_slice(&suffix);
    encoded_payload.extend_from_slice(&initial_payload);
    let request = MseInitiatorPayload::decode(&encoded_payload)?;
    if !request.methods.contains(MseCryptoMethod::Rc4) || !request.initial_payload.is_empty() {
        return Err(invalid_data(
            "MSE initiator must offer RC4 and use an empty initial payload",
        ));
    }

    let mut response = MseResponderPayload {
        selected: MseCryptoMethod::Rc4,
        padding: Vec::new(),
    }
    .encode()?;
    ciphers.apply_outgoing(&mut response);
    stream.write_all(&response).await?;
    Ok((skey, MseEncryptedStream::new(stream, ciphers)))
}

fn encrypted_verification_constant(
    role: MseRole,
    shared_secret: &[u8; MSE_DH_PUBLIC_KEY_LENGTH],
    skey: &[u8; 20],
    outgoing: bool,
) -> [u8; 8] {
    let mut ciphers = MseRc4Pair::new(role, shared_secret, skey);
    let mut marker = MSE_VERIFICATION_CONSTANT;
    if outgoing {
        ciphers.apply_outgoing(&mut marker);
    } else {
        ciphers.apply_incoming(&mut marker);
    }
    marker
}

async fn scan_for_marker<R>(
    reader: &mut R,
    marker: &[u8],
    max_padding: usize,
) -> Result<(), io::Error>
where
    R: AsyncRead + Unpin,
{
    let mut window = Vec::with_capacity(marker.len());
    for _ in 0..max_padding + marker.len() {
        let byte = reader.read_u8().await?;
        if window.len() == marker.len() {
            window.remove(0);
        }
        window.push(byte);
        if window == marker {
            return Ok(());
        }
    }
    Err(invalid_data(
        "MSE synchronization marker exceeds padding limit",
    ))
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct MseCryptoMethods(u32);

impl MseCryptoMethods {
    pub const PLAINTEXT: Self = Self(MSE_CRYPTO_PLAINTEXT);
    pub const RC4: Self = Self(MSE_CRYPTO_RC4);
    pub const PLAINTEXT_AND_RC4: Self = Self(MSE_CRYPTO_PLAINTEXT | MSE_CRYPTO_RC4);

    pub fn from_bits(bits: u32) -> Result<Self, io::Error> {
        // bittorrent-protocol 4.x writes the two method identifiers as bytes
        // `00 00 01 02` instead of the specified bitmask `00 00 00 03`.
        if bits == WEBTORRENT_CRYPTO_PLAINTEXT_AND_RC4 {
            return Ok(Self::PLAINTEXT_AND_RC4);
        }
        if bits == 0 || bits & !(MSE_CRYPTO_PLAINTEXT | MSE_CRYPTO_RC4) != 0 {
            return Err(invalid_data(
                "MSE crypto methods must contain only plaintext and/or RC4",
            ));
        }
        Ok(Self(bits))
    }

    pub fn bits(self) -> u32 {
        self.0
    }

    pub fn contains(self, method: MseCryptoMethod) -> bool {
        self.0 & method.bit() != 0
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum MseCryptoMethod {
    Plaintext,
    Rc4,
}

impl MseCryptoMethod {
    fn bit(self) -> u32 {
        match self {
            Self::Plaintext => MSE_CRYPTO_PLAINTEXT,
            Self::Rc4 => MSE_CRYPTO_RC4,
        }
    }

    fn decode(bits: u32) -> Result<Self, io::Error> {
        match bits {
            MSE_CRYPTO_PLAINTEXT => Ok(Self::Plaintext),
            MSE_CRYPTO_RC4 => Ok(Self::Rc4),
            _ => Err(invalid_data(
                "MSE crypto_select must contain exactly one known method",
            )),
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MseInitiatorPayload {
    pub methods: MseCryptoMethods,
    pub padding: Vec<u8>,
    pub initial_payload: Vec<u8>,
}

impl MseInitiatorPayload {
    pub fn encode(&self) -> Result<Vec<u8>, io::Error> {
        validate_padding(&self.padding)?;
        if self.initial_payload.len() > MSE_MAX_INITIAL_PAYLOAD_LENGTH {
            return Err(invalid_data("MSE initial payload exceeds 68 bytes"));
        }
        let padding_length = u16::try_from(self.padding.len()).unwrap();
        let initial_payload_length = u16::try_from(self.initial_payload.len()).unwrap();
        let mut encoded = Vec::with_capacity(16 + self.padding.len() + self.initial_payload.len());
        encoded.extend_from_slice(&MSE_VERIFICATION_CONSTANT);
        encoded.extend_from_slice(&self.methods.bits().to_be_bytes());
        encoded.extend_from_slice(&padding_length.to_be_bytes());
        encoded.extend_from_slice(&self.padding);
        encoded.extend_from_slice(&initial_payload_length.to_be_bytes());
        encoded.extend_from_slice(&self.initial_payload);
        Ok(encoded)
    }

    pub fn decode(encoded: &[u8]) -> Result<Self, io::Error> {
        if encoded.len() < 16 || encoded[..8] != MSE_VERIFICATION_CONSTANT {
            return Err(invalid_data(
                "MSE initiator payload is truncated or has the wrong VC",
            ));
        }
        let methods =
            MseCryptoMethods::from_bits(u32::from_be_bytes(encoded[8..12].try_into().unwrap()))?;
        let padding_length = usize::from(u16::from_be_bytes(encoded[12..14].try_into().unwrap()));
        if padding_length > MSE_MAX_PADDING_LENGTH {
            return Err(invalid_data("MSE PadC exceeds 512 bytes"));
        }
        let initial_length_offset = 14_usize
            .checked_add(padding_length)
            .ok_or_else(|| invalid_data("MSE PadC length overflow"))?;
        if encoded.len() < initial_length_offset + 2 {
            return Err(invalid_data("MSE initiator payload is truncated in PadC"));
        }
        let initial_payload_length = usize::from(u16::from_be_bytes(
            encoded[initial_length_offset..initial_length_offset + 2]
                .try_into()
                .unwrap(),
        ));
        if initial_payload_length > MSE_MAX_INITIAL_PAYLOAD_LENGTH {
            return Err(invalid_data("MSE initial payload exceeds 68 bytes"));
        }
        let expected_length = initial_length_offset + 2 + initial_payload_length;
        if encoded.len() != expected_length {
            return Err(invalid_data(
                "MSE initiator payload length does not match PadC and IA",
            ));
        }
        Ok(Self {
            methods,
            padding: encoded[14..initial_length_offset].to_vec(),
            initial_payload: encoded[initial_length_offset + 2..].to_vec(),
        })
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct MseResponderPayload {
    pub selected: MseCryptoMethod,
    pub padding: Vec<u8>,
}

impl MseResponderPayload {
    pub fn encode(&self) -> Result<Vec<u8>, io::Error> {
        validate_padding(&self.padding)?;
        let padding_length = u16::try_from(self.padding.len()).unwrap();
        let mut encoded = Vec::with_capacity(14 + self.padding.len());
        encoded.extend_from_slice(&MSE_VERIFICATION_CONSTANT);
        encoded.extend_from_slice(&self.selected.bit().to_be_bytes());
        encoded.extend_from_slice(&padding_length.to_be_bytes());
        encoded.extend_from_slice(&self.padding);
        Ok(encoded)
    }

    pub fn decode(encoded: &[u8]) -> Result<Self, io::Error> {
        if encoded.len() < 14 || encoded[..8] != MSE_VERIFICATION_CONSTANT {
            return Err(invalid_data(
                "MSE responder payload is truncated or has the wrong VC",
            ));
        }
        let selected =
            MseCryptoMethod::decode(u32::from_be_bytes(encoded[8..12].try_into().unwrap()))?;
        let padding_length = usize::from(u16::from_be_bytes(encoded[12..14].try_into().unwrap()));
        if padding_length > MSE_MAX_PADDING_LENGTH || encoded.len() != 14 + padding_length {
            return Err(invalid_data(
                "MSE responder payload length does not match PadD",
            ));
        }
        Ok(Self {
            selected,
            padding: encoded[14..].to_vec(),
        })
    }
}

fn validate_padding(padding: &[u8]) -> Result<(), io::Error> {
    if padding.len() > MSE_MAX_PADDING_LENGTH {
        return Err(invalid_data("MSE padding exceeds 512 bytes"));
    }
    Ok(())
}

fn sha1_parts(parts: &[&[u8]]) -> [u8; 20] {
    let mut hasher = Sha1::new();
    for part in parts {
        hasher.update(part);
    }
    hasher.finalize().into()
}

fn invalid_data(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use super::*;

    enum WriteStep {
        Pending,
        Limit(usize),
        Error,
    }

    #[derive(Default)]
    struct ScriptedWriter {
        steps: VecDeque<WriteStep>,
        written: Vec<u8>,
    }

    impl ScriptedWriter {
        fn new(steps: impl IntoIterator<Item = WriteStep>) -> Self {
            Self {
                steps: steps.into_iter().collect(),
                written: Vec::new(),
            }
        }
    }

    impl AsyncWrite for ScriptedWriter {
        fn poll_write(
            mut self: Pin<&mut Self>,
            context: &mut Context<'_>,
            buffer: &[u8],
        ) -> Poll<io::Result<usize>> {
            match self.steps.pop_front() {
                Some(WriteStep::Pending) => {
                    context.waker().wake_by_ref();
                    Poll::Pending
                }
                Some(WriteStep::Error) => Poll::Ready(Err(io::Error::other("scripted error"))),
                Some(WriteStep::Limit(limit)) => {
                    let written = limit.min(buffer.len());
                    self.written.extend_from_slice(&buffer[..written]);
                    Poll::Ready(Ok(written))
                }
                None => {
                    self.written.extend_from_slice(buffer);
                    Poll::Ready(Ok(buffer.len()))
                }
            }
        }

        fn poll_flush(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    fn private_key(value: u8) -> [u8; MSE_DH_PRIVATE_KEY_LENGTH] {
        let mut key = [0; MSE_DH_PRIVATE_KEY_LENGTH];
        key[MSE_DH_PRIVATE_KEY_LENGTH - 1] = value;
        key
    }

    #[test]
    fn fixed_private_keys_produce_padded_public_keys_and_same_secret() {
        let alice = MseKeyExchange::from_private_key(private_key(1)).unwrap();
        let bob = MseKeyExchange::from_private_key(private_key(2)).unwrap();

        assert_eq!(&alice.public_key()[..95], &[0; 95]);
        assert_eq!(alice.public_key()[95], 2);
        assert_eq!(&bob.public_key()[..95], &[0; 95]);
        assert_eq!(bob.public_key()[95], 4);

        let alice_secret = alice.compute_shared_secret(bob.public_key()).unwrap();
        let bob_secret = bob.compute_shared_secret(alice.public_key()).unwrap();
        assert_eq!(alice_secret, bob_secret);
        assert_eq!(&alice_secret[..95], &[0; 95]);
        assert_eq!(alice_secret[95], 4);
    }

    #[test]
    fn rejects_zero_private_and_degenerate_remote_public_keys() {
        assert!(MseKeyExchange::from_private_key([0; 20]).is_err());
        let exchange = MseKeyExchange::from_private_key(private_key(7)).unwrap();
        assert!(exchange.compute_shared_secret(&[0; 96]).is_err());
        let one = fixed_width_96(&BigUint::from(1_u8)).unwrap();
        assert!(exchange.compute_shared_secret(&one).is_err());
        let p_minus_one = fixed_width_96(&(dh_prime() - BigUint::from(1_u8))).unwrap();
        assert!(exchange.compute_shared_secret(&p_minus_one).is_err());
    }

    #[test]
    fn req_and_directional_key_derivation_match_fixed_vectors() {
        let mut shared_secret = [0; MSE_DH_PUBLIC_KEY_LENGTH];
        shared_secret[95] = 4;
        let skey: [u8; 20] = std::array::from_fn(|index| index as u8);

        assert_eq!(
            hex::encode(mse_req1_hash(&shared_secret)),
            "65fe548bb789cef5c7f42f3b28ef68188fc1b5cf"
        );
        assert_eq!(
            hex::encode(mse_obfuscated_skey_hash(&shared_secret, &skey)),
            "7990ab6bfb4c90f4cfc2bbf3b471a0f7e3c5f059"
        );
        let (key_a, key_b) = mse_rc4_keys(&shared_secret, &skey);
        assert_eq!(
            hex::encode(key_a),
            "e6b2479a10c3d8d86a45d8bdf8d40eca2e7e6932"
        );
        assert_eq!(
            hex::encode(key_b),
            "5d5ba808bd1daaa474814d6cd9678c32966a0368"
        );
    }

    #[test]
    fn raw_rc4_matches_rfc_6229_at_offsets_zero_and_1024() {
        let key = [1, 2, 3, 4, 5];
        let mut state = Rc4State::new(&key).unwrap();
        let mut stream = [0; 1040];
        state.apply(&mut stream);
        assert_eq!(
            hex::encode(&stream[..16]),
            "b2396305f03dc027ccc3524a0a1118a8"
        );
        assert_eq!(
            hex::encode(&stream[1024..]),
            "30abbcc7c20b01609f23ee2d5f6bb7df"
        );
    }

    #[test]
    fn rc4_keeps_one_stream_position_across_fragmented_calls() {
        let key = b"fragmented-key";
        let plaintext = b"one logical message split across buffers";
        let mut whole = plaintext.to_vec();
        Rc4State::new(key).unwrap().apply(&mut whole);

        let mut fragmented = plaintext.to_vec();
        let mut state = Rc4State::new(key).unwrap();
        state.apply(&mut fragmented[..7]);
        state.apply(&mut fragmented[7..19]);
        state.apply(&mut fragmented[19..]);
        assert_eq!(fragmented, whole);
    }

    #[test]
    fn mse_pair_discards_1024_bytes_and_matches_opposite_direction() {
        let mut shared_secret = [0; MSE_DH_PUBLIC_KEY_LENGTH];
        shared_secret[95] = 4;
        let skey = [0x5a; 20];
        let mut initiator = MseRc4Pair::new(MseRole::Initiator, &shared_secret, &skey);
        let mut responder = MseRc4Pair::new(MseRole::Responder, &shared_secret, &skey);

        let plaintext = b"BitTorrent protocol after MSE";
        let mut initiator_to_responder = plaintext.to_vec();
        initiator.apply_outgoing(&mut initiator_to_responder);
        assert_ne!(initiator_to_responder, plaintext);
        responder.apply_incoming(&mut initiator_to_responder);
        assert_eq!(initiator_to_responder, plaintext);

        let mut responder_to_initiator = plaintext.to_vec();
        responder.apply_outgoing(&mut responder_to_initiator);
        initiator.apply_incoming(&mut responder_to_initiator);
        assert_eq!(responder_to_initiator, plaintext);

        let (key_a, _) = mse_rc4_keys(&shared_secret, &skey);
        let mut raw = Rc4State::new(&key_a).unwrap();
        let mut expected = [0; 1040];
        raw.apply(&mut expected);
        let mut dropped = Rc4State::new_mse(&key_a);
        let mut actual = [0; 16];
        dropped.apply(&mut actual);
        assert_eq!(actual, expected[1024..]);
    }

    #[test]
    fn rc4_rejects_empty_and_oversized_keys() {
        assert!(Rc4State::new(&[]).is_err());
        assert!(Rc4State::new(&[0; 257]).is_err());
    }

    #[tokio::test]
    async fn encrypted_stream_reuses_buffer_across_pending_and_partial_writes() {
        let shared_secret = [0x31; MSE_DH_PUBLIC_KEY_LENGTH];
        let skey = [0x32; 20];
        let writer = ScriptedWriter::new([WriteStep::Pending, WriteStep::Limit(3)]);
        let ciphers = MseRc4Pair::new(MseRole::Initiator, &shared_secret, &skey);
        let mut stream = MseEncryptedStream::new(writer, ciphers);

        stream.write_all(b"first payload").await.unwrap();
        let capacity = stream.write_buffer.capacity();
        stream.write_all(b"next").await.unwrap();
        assert_eq!(stream.write_buffer.capacity(), capacity);

        let writer = stream.into_inner();
        let mut decoded = writer.written;
        let mut peer = MseRc4Pair::new(MseRole::Responder, &shared_secret, &skey);
        peer.apply_incoming(&mut decoded);
        assert_eq!(decoded, b"first payloadnext");
    }

    #[tokio::test]
    async fn encrypted_stream_error_does_not_advance_outgoing_cipher() {
        let shared_secret = [0x41; MSE_DH_PUBLIC_KEY_LENGTH];
        let skey = [0x42; 20];
        let writer = ScriptedWriter::new([WriteStep::Error]);
        let ciphers = MseRc4Pair::new(MseRole::Initiator, &shared_secret, &skey);
        let mut stream = MseEncryptedStream::new(writer, ciphers);

        assert!(stream.write(b"payload").await.is_err());
        stream.write_all(b"payload").await.unwrap();

        let writer = stream.into_inner();
        let mut decoded = writer.written;
        let mut peer = MseRc4Pair::new(MseRole::Responder, &shared_secret, &skey);
        peer.apply_incoming(&mut decoded);
        assert_eq!(decoded, b"payload");
    }

    #[test]
    fn initiator_payload_round_trips_exact_network_order_layout() {
        let payload = MseInitiatorPayload {
            methods: MseCryptoMethods::PLAINTEXT_AND_RC4,
            padding: vec![0xaa, 0xbb],
            initial_payload: b"handshake".to_vec(),
        };
        let encoded = payload.encode().unwrap();
        assert_eq!(&encoded[..14], &[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 0, 2]);
        assert_eq!(&encoded[14..18], &[0xaa, 0xbb, 0, 9]);
        assert_eq!(&encoded[18..], b"handshake");
        assert_eq!(MseInitiatorPayload::decode(&encoded).unwrap(), payload);
    }

    #[test]
    fn responder_payload_round_trips_exact_network_order_layout() {
        let payload = MseResponderPayload {
            selected: MseCryptoMethod::Rc4,
            padding: vec![1, 2, 3],
        };
        let encoded = payload.encode().unwrap();
        assert_eq!(encoded, [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 3, 1, 2, 3]);
        assert_eq!(MseResponderPayload::decode(&encoded).unwrap(), payload);
    }

    #[test]
    fn payload_codecs_reject_unknown_methods_bad_selection_and_lengths() {
        assert!(MseCryptoMethods::from_bits(0).is_err());
        assert!(MseCryptoMethods::from_bits(4).is_err());
        assert_eq!(
            MseCryptoMethods::from_bits(WEBTORRENT_CRYPTO_PLAINTEXT_AND_RC4).unwrap(),
            MseCryptoMethods::PLAINTEXT_AND_RC4
        );
        assert!(MseCryptoMethod::decode(3).is_err());

        let mut initiator = MseInitiatorPayload {
            methods: MseCryptoMethods::RC4,
            padding: vec![0; 513],
            initial_payload: Vec::new(),
        };
        assert!(initiator.encode().is_err());
        initiator.padding.clear();
        initiator.initial_payload = vec![0; 69];
        assert!(initiator.encode().is_err());

        let mut truncated = vec![0; 16];
        truncated[11] = 2;
        truncated[13] = 1;
        assert!(MseInitiatorPayload::decode(&truncated).is_err());

        let mut responder = vec![0; 14];
        responder[11] = 3;
        assert!(MseResponderPayload::decode(&responder).is_err());
        responder[11] = 2;
        responder[12..14].copy_from_slice(&513_u16.to_be_bytes());
        assert!(MseResponderPayload::decode(&responder).is_err());
    }

    #[tokio::test]
    async fn complete_mse_handshake_wraps_a_fragmented_bidirectional_stream() {
        let skey = [0x42; 20];
        let (initiator_io, responder_io) = tokio::io::duplex(1024);
        let registered_skeys = [skey];
        let initiator = initiate_mse_with_padding(initiator_io, skey, vec![0x11; 37]);
        let responder = accept_mse_with_padding(responder_io, &registered_skeys, vec![0x22; 29]);
        let (initiator, responder) = tokio::join!(initiator, responder);
        let mut initiator = initiator.unwrap();
        let (matched_skey, mut responder) = responder.unwrap();
        assert_eq!(matched_skey, skey);

        let initiator_task = tokio::spawn(async move {
            initiator.write_all(b"initiator payload").await.unwrap();
            initiator.flush().await.unwrap();
            let mut response = [0; 17];
            initiator.read_exact(&mut response).await.unwrap();
            response
        });
        let mut request = [0; 17];
        responder.read_exact(&mut request).await.unwrap();
        assert_eq!(&request, b"initiator payload");
        responder.write_all(b"responder payload").await.unwrap();
        responder.flush().await.unwrap();
        assert_eq!(&initiator_task.await.unwrap(), b"responder payload");
    }

    #[tokio::test]
    async fn mse_handshake_rejects_unknown_skey() {
        let (initiator_io, responder_io) = tokio::io::duplex(1024);
        let (initiator, responder) = tokio::join!(
            initiate_mse_with_padding(initiator_io, [8; 20], Vec::new()),
            accept_mse_with_padding(responder_io, &[[9; 20]], Vec::new())
        );
        assert!(initiator.is_err());
        assert!(responder.is_err());
    }

    #[tokio::test]
    async fn mse_responder_rejects_excessive_pad_a() {
        let (mut initiator_io, responder_io) = tokio::io::duplex(1024);
        let responder = tokio::spawn(async move { accept_mse(responder_io, &[[9; 20]]).await });
        let initiator = tokio::spawn(async move {
            let exchange = MseKeyExchange::from_private_key(private_key(3)).unwrap();
            initiator_io.write_all(exchange.public_key()).await.unwrap();
            initiator_io.write_all(&[0; 532]).await.unwrap();
            initiator_io
        });
        assert!(responder.await.unwrap().is_err());
        drop(initiator.await.unwrap());
    }
}
