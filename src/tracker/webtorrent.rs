use serde_json::{Value, json};

use crate::tracker::request_param::TrackerRequestParam;

use std::sync::Arc;
use webrtc::data_channel::{DataChannel, RTCDataChannelInit};
#[cfg(not(test))]
use webrtc::peer_connection::RTCIceServer;
use webrtc::peer_connection::{
    MediaEngine, PeerConnection, PeerConnectionBuilder, PeerConnectionEventHandler,
    RTCConfiguration, RTCConfigurationBuilder, RTCIceGatheringState, Registry,
    register_default_interceptors,
};
use webrtc::runtime::{Sender, channel, default_runtime};

pub const DEFAULT_NUMWANT: usize = 5;

fn rtc_configuration() -> RTCConfiguration {
    let builder = RTCConfigurationBuilder::new();
    #[cfg(not(test))]
    let builder = builder.with_ice_servers(vec![RTCIceServer {
        urls: vec!["stun:stun.l.google.com:19302".to_owned()],
        ..Default::default()
    }]);
    builder.build()
}

// Includes construction, negotiation, live streams and asynchronous close. Each ICE
// connection binds a socket per interface, so abandoned offers must not accumulate.
const MAX_WEBRTC_CONNECTIONS: usize = 32;
static WEBRTC_CONNECTIONS: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(MAX_WEBRTC_CONNECTIONS);
pub(crate) const NEGOTIATION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

pub(crate) struct WebRtcConnection {
    inner: Arc<dyn PeerConnection>,
    // The close worker owns the only other connection reference. Dropping this
    // sender requests close even when an enclosing timeout/abort drops a future.
    _release: tokio::sync::oneshot::Sender<()>,
}

impl std::ops::Deref for WebRtcConnection {
    type Target = dyn PeerConnection;
    fn deref(&self) -> &Self::Target {
        self.inner.as_ref()
    }
}

impl WebRtcConnection {
    async fn build(
        handler: Arc<dyn PeerConnectionEventHandler>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        let permit = WEBRTC_CONNECTIONS
            .try_acquire()
            .map_err(|_| "WebTorrent connection limit reached")?;
        let runtime = default_runtime().ok_or("WebRTC runtime is unavailable")?;
        let mut media = MediaEngine::default();
        media.register_default_codecs()?;
        let registry = register_default_interceptors(Registry::new(), &mut media)?;
        let (result, receiver) = tokio::sync::oneshot::channel();
        // Do not cancel the library's build midway: it starts a driver before
        // returning its handle. The worker closes it if the caller disappeared.
        tokio::spawn(async move {
            let built = PeerConnectionBuilder::new()
                .with_configuration(rtc_configuration())
                .with_media_engine(media)
                .with_interceptor_registry(registry)
                .with_handler(handler)
                .with_runtime(runtime)
                .with_udp_addrs(vec!["0.0.0.0:0".to_owned(), "127.0.0.1:0".to_owned()])
                .build()
                .await;
            match built {
                Ok(connection) => {
                    let connection: Arc<dyn PeerConnection> = Arc::new(connection);
                    let (release, released) = tokio::sync::oneshot::channel();
                    let _ = result.send(Ok(Self {
                        inner: Arc::clone(&connection),
                        _release: release,
                    }));
                    let _ = released.await;
                    if let Err(error) = connection.close().await {
                        tracing::warn!(%error, "WebTorrent connection close failed");
                    }
                }
                Err(error) => {
                    let _ = result.send(Err(error.to_string()));
                }
            }
            drop(permit);
        });
        receiver
            .await
            .map_err(|_| "WebTorrent connection worker stopped")?
            .map_err(Into::into)
    }
}

pub struct PendingOffer {
    pub description: SignalDescription,
    connection: WebRtcConnection,
    channel: Arc<dyn DataChannel>,
}

impl PendingOffer {
    pub async fn accept_answer(
        self,
        answer: SignalDescription,
    ) -> Result<crate::peer::transport::PeerTransport, Box<dyn std::error::Error>> {
        if answer.kind != "answer" {
            return Err("WebTorrent answer has an invalid SDP type".into());
        }
        let description = serde_json::from_value(json!({
            "type": "answer",
            "sdp": answer.sdp,
        }))?;
        self.connection.set_remote_description(description).await?;
        Ok(crate::peer::transport::PeerTransport::WebTorrent(
            crate::peer::webtorrent_stream::WebTorrentStream::new(self.channel, self.connection),
        ))
    }
}

#[derive(Clone)]
struct GatheringHandler {
    complete: Sender<()>,
}

#[derive(Clone)]
struct AnswerHandler {
    complete: Sender<()>,
    channel: Sender<Arc<dyn DataChannel>>,
}

#[async_trait::async_trait]
impl PeerConnectionEventHandler for AnswerHandler {
    async fn on_ice_gathering_state_change(&self, state: RTCIceGatheringState) {
        if state == RTCIceGatheringState::Complete {
            let _ = self.complete.try_send(());
        }
    }

    async fn on_data_channel(&self, channel: Arc<dyn DataChannel>) {
        let _ = self.channel.try_send(channel);
    }
}

pub struct PendingAnswer {
    pub description: SignalDescription,
    connection: WebRtcConnection,
    channel: webrtc::runtime::Receiver<Arc<dyn DataChannel>>,
}

impl PendingAnswer {
    pub async fn wait_transport(
        mut self,
    ) -> Result<crate::peer::transport::PeerTransport, Box<dyn std::error::Error>> {
        let data_channel = tokio::time::timeout(NEGOTIATION_TIMEOUT, self.channel.recv())
            .await
            .map_err(|_| "WebTorrent data channel negotiation timed out")?
            .ok_or("remote WebTorrent data channel was not created")?;
        Ok(crate::peer::transport::PeerTransport::WebTorrent(
            crate::peer::webtorrent_stream::WebTorrentStream::new(data_channel, self.connection),
        ))
    }
}

pub async fn accept_offer(
    offer: SignalDescription,
) -> Result<PendingAnswer, Box<dyn std::error::Error>> {
    if offer.kind != "offer" {
        return Err("WebTorrent offer has an invalid SDP type".into());
    }
    let (complete, mut completed) = channel(1);
    let (channel_sender, channel_receiver) = channel(1);
    let connection = WebRtcConnection::build(Arc::new(AnswerHandler {
        complete,
        channel: channel_sender,
    }))
    .await?;
    let remote = serde_json::from_value(json!({ "type": "offer", "sdp": offer.sdp }))?;
    connection.set_remote_description(remote).await?;
    let answer = connection.create_answer(None).await?;
    connection.set_local_description(answer).await?;
    completed.recv().await.ok_or("ICE gathering stopped")?;
    let local = connection
        .local_description()
        .await
        .ok_or("local WebRTC answer is missing")?;
    Ok(PendingAnswer {
        description: SignalDescription {
            kind: "answer".to_owned(),
            sdp: local.sdp,
        },
        connection,
        channel: channel_receiver,
    })
}

#[async_trait::async_trait]
impl PeerConnectionEventHandler for GatheringHandler {
    async fn on_ice_gathering_state_change(&self, state: RTCIceGatheringState) {
        if state == RTCIceGatheringState::Complete {
            let _ = self.complete.try_send(());
        }
    }
}

pub async fn create_offer() -> Result<PendingOffer, Box<dyn std::error::Error>> {
    let (complete, mut completed) = channel(1);
    let connection = WebRtcConnection::build(Arc::new(GatheringHandler { complete })).await?;
    let channel = connection
        .create_data_channel(
            "data",
            Some(RTCDataChannelInit {
                ordered: true,
                ..Default::default()
            }),
        )
        .await?;
    let offer = connection.create_offer(None).await?;
    connection.set_local_description(offer).await?;
    completed.recv().await.ok_or("ICE gathering stopped")?;
    let description = connection
        .local_description()
        .await
        .ok_or("local WebRTC offer is missing")?;
    Ok(PendingOffer {
        description: SignalDescription {
            kind: "offer".to_owned(),
            sdp: description.sdp,
        },
        connection,
        channel,
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SignalDescription {
    pub kind: String,
    pub sdp: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WebTorrentTrackerMessage {
    Interval {
        interval_seconds: u64,
        complete: Option<u64>,
        incomplete: Option<u64>,
    },
    Offer {
        peer_id: [u8; 20],
        offer_id: [u8; 20],
        offer: SignalDescription,
    },
    Answer {
        peer_id: [u8; 20],
        offer_id: [u8; 20],
        answer: SignalDescription,
    },
    Failure(String),
}

pub fn announce_message(
    request: &TrackerRequestParam,
    offers: &[([u8; 20], SignalDescription)],
) -> Value {
    let mut message = json!({
        "action": "announce",
        "info_hash": encode_binary_string(&request.info_hash),
        "peer_id": encode_binary_string(&request.peer_id),
        "uploaded": request.uploaded,
        "downloaded": request.downloaded,
        "left": request.left,
        "numwant": offers.len(),
    });
    if let Some(event) = request.event {
        message["event"] = Value::String(event.as_str().to_owned());
    }
    if !offers.is_empty() {
        message["offers"] = Value::Array(
            offers
                .iter()
                .map(|(offer_id, offer)| {
                    json!({
                        "offer_id": encode_binary_string(offer_id),
                        "offer": { "type": offer.kind, "sdp": offer.sdp },
                    })
                })
                .collect(),
        );
    }
    message
}

pub fn answer_message(
    request: &TrackerRequestParam,
    peer_id: [u8; 20],
    offer_id: [u8; 20],
    answer: &SignalDescription,
) -> Value {
    json!({
        "action": "announce",
        "info_hash": encode_binary_string(&request.info_hash),
        "peer_id": encode_binary_string(&request.peer_id),
        "to_peer_id": encode_binary_string(&peer_id),
        "offer_id": encode_binary_string(&offer_id),
        "answer": { "type": answer.kind, "sdp": answer.sdp },
    })
}

pub fn parse_message(text: &str) -> Result<WebTorrentTrackerMessage, Box<dyn std::error::Error>> {
    let value: Value = serde_json::from_str(text)?;
    let object = value
        .as_object()
        .ok_or("WebTorrent tracker message must be an object")?;
    if object.get("action").and_then(Value::as_str) != Some("announce") {
        return Err("WebTorrent tracker action must be announce".into());
    }
    if let Some(reason) = object.get("failure reason").and_then(Value::as_str) {
        return Ok(WebTorrentTrackerMessage::Failure(reason.to_owned()));
    }
    if let Some(offer) = object.get("offer") {
        return Ok(WebTorrentTrackerMessage::Offer {
            peer_id: required_binary_20(object.get("peer_id"), "peer_id")?,
            offer_id: required_binary_20(object.get("offer_id"), "offer_id")?,
            offer: parse_description(offer, "offer")?,
        });
    }
    if let Some(answer) = object.get("answer") {
        return Ok(WebTorrentTrackerMessage::Answer {
            peer_id: required_binary_20(object.get("peer_id"), "peer_id")?,
            offer_id: required_binary_20(object.get("offer_id"), "offer_id")?,
            answer: parse_description(answer, "answer")?,
        });
    }
    let interval_seconds = object
        .get("interval")
        .and_then(Value::as_u64)
        .ok_or("WebTorrent tracker interval must be a positive integer")?;
    if interval_seconds == 0 {
        return Err("WebTorrent tracker interval must be a positive integer".into());
    }
    Ok(WebTorrentTrackerMessage::Interval {
        interval_seconds,
        complete: object.get("complete").and_then(Value::as_u64),
        incomplete: object.get("incomplete").and_then(Value::as_u64),
    })
}

fn parse_description(
    value: &Value,
    name: &str,
) -> Result<SignalDescription, Box<dyn std::error::Error>> {
    let value = value
        .as_object()
        .ok_or_else(|| format!("WebTorrent {name} must be an object"))?;
    Ok(SignalDescription {
        kind: value
            .get("type")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("WebTorrent {name} type is missing"))?
            .to_owned(),
        sdp: value
            .get("sdp")
            .and_then(Value::as_str)
            .ok_or_else(|| format!("WebTorrent {name} SDP is missing"))?
            .to_owned(),
    })
}

fn required_binary_20(
    value: Option<&Value>,
    name: &str,
) -> Result<[u8; 20], Box<dyn std::error::Error>> {
    let text = value
        .and_then(Value::as_str)
        .ok_or_else(|| format!("WebTorrent {name} is missing"))?;
    let bytes = decode_binary_string(text)?;
    bytes
        .try_into()
        .map_err(|_| format!("WebTorrent {name} must be 20 bytes").into())
}

fn encode_binary_string(bytes: &[u8]) -> String {
    bytes.iter().copied().map(char::from).collect()
}

fn decode_binary_string(value: &str) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    value
        .chars()
        .map(|character| {
            u8::try_from(u32::from(character))
                .map_err(|_| "WebTorrent binary string contains a non-byte code point".into())
        })
        .collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::tracker::request_param::TrackerAnnouncementEvent;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn request() -> TrackerRequestParam {
        TrackerRequestParam {
            info_hash: [0xff; 20],
            peer_id: [0x80; 20],
            ip: None,
            port: 0,
            uploaded: 1,
            downloaded: 2,
            left: 3,
            event: Some(TrackerAnnouncementEvent::Started),
        }
    }

    pub(crate) fn candidate_addresses(
        description: &SignalDescription,
    ) -> Vec<std::net::SocketAddr> {
        description
            .sdp
            .lines()
            .filter_map(|line| {
                let fields = line
                    .strip_prefix("a=candidate:")?
                    .split_whitespace()
                    .collect::<Vec<_>>();
                if fields.get(2)?.eq_ignore_ascii_case("udp") && *fields.get(7)? == "host" {
                    Some(std::net::SocketAddr::new(
                        fields.get(4)?.parse().ok()?,
                        fields.get(5)?.parse().ok()?,
                    ))
                } else {
                    None
                }
            })
            .collect()
    }

    pub(crate) async fn assert_candidates_released(addresses: &[std::net::SocketAddr]) {
        assert!(
            !addresses.is_empty(),
            "fixture must allocate real ICE sockets"
        );
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            loop {
                if addresses
                    .iter()
                    .all(|address| std::net::UdpSocket::bind(address).is_ok())
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("abandoned WebRTC connection retained its ICE sockets");
    }

    #[tokio::test]
    async fn abandoned_offer_releases_ice_sockets() {
        // More than the connection budget: both sockets and admission permits
        // must be returned rather than accumulating across metadata retries.
        for _ in 0..MAX_WEBRTC_CONNECTIONS + 1 {
            let offer = create_offer().await.unwrap();
            let addresses = candidate_addresses(&offer.description);
            drop(offer);
            assert_candidates_released(&addresses).await;
        }
    }

    #[tokio::test]
    async fn invalid_answer_releases_ice_sockets() {
        let offer = create_offer().await.unwrap();
        let addresses = candidate_addresses(&offer.description);
        assert!(
            offer
                .accept_answer(SignalDescription {
                    kind: "offer".into(),
                    sdp: String::new()
                })
                .await
                .is_err()
        );
        assert_candidates_released(&addresses).await;
    }

    #[tokio::test]
    async fn cancelled_answer_wait_releases_ice_sockets() {
        let offer = create_offer().await.unwrap();
        let answer = accept_offer(offer.description.clone()).await.unwrap();
        let addresses = candidate_addresses(&answer.description);
        let wait = answer.wait_transport();
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), wait)
                .await
                .is_err()
        );
        assert_candidates_released(&addresses).await;
    }

    #[tokio::test]
    async fn unanswered_data_channel_has_a_deadline_and_releases_sockets() {
        let offer = create_offer().await.unwrap();
        let answer = accept_offer(offer.description.clone()).await.unwrap();
        let addresses = candidate_addresses(&answer.description);
        tokio::time::pause();
        let wait = answer.wait_transport();
        tokio::pin!(wait);
        assert!(futures_util::poll!(&mut wait).is_pending());
        tokio::time::advance(NEGOTIATION_TIMEOUT).await;
        let error = wait.await.unwrap_err().to_string();
        tokio::time::resume();
        assert!(error.contains("timed out"), "{error}");
        assert_candidates_released(&addresses).await;
    }

    #[test]
    fn announce_preserves_raw_twenty_byte_identifiers() {
        assert_eq!(DEFAULT_NUMWANT, 5);
        let message = announce_message(&request(), &[]);
        assert_eq!(
            decode_binary_string(message["info_hash"].as_str().unwrap()).unwrap(),
            [0xff; 20]
        );
        assert_eq!(
            decode_binary_string(message["peer_id"].as_str().unwrap()).unwrap(),
            [0x80; 20]
        );
        assert_eq!(message["event"], "started");
    }

    #[test]
    fn parses_offer_and_rejects_non_byte_identifiers() {
        let text = serde_json::to_string(&json!({ "action": "announce", "peer_id": encode_binary_string(&[1; 20]), "offer_id": encode_binary_string(&[2; 20]), "offer": { "type": "offer", "sdp": "v=0" } })).unwrap();
        let WebTorrentTrackerMessage::Offer { offer_id, .. } = parse_message(&text).unwrap() else {
            panic!("expected WebTorrent offer");
        };
        assert_eq!(offer_id, [2; 20]);
        assert!(parse_message(r#"{"action":"announce","peer_id":"01234567890123456789","offer_id":"😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀😀","offer":{"type":"offer","sdp":"v=0"}}"#).is_err());
    }

    #[tokio::test]
    async fn offer_and_answer_open_a_bidirectional_data_channel() {
        let offer = tokio::time::timeout(std::time::Duration::from_secs(10), create_offer())
            .await
            .unwrap()
            .unwrap();
        let answer = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            accept_offer(offer.description.clone()),
        )
        .await
        .unwrap()
        .unwrap();
        let mut addresses = candidate_addresses(&offer.description);
        addresses.extend(candidate_addresses(&answer.description));
        let answer_description = answer.description.clone();
        let (initiator, responder) = tokio::join!(
            offer.accept_answer(answer_description),
            answer.wait_transport(),
        );
        let mut initiator = initiator.unwrap();
        let mut responder = responder.unwrap();

        initiator.write_all(b"peer-wire").await.unwrap();
        let mut received = [0_u8; 9];
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            responder.read_exact(&mut received),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(&received, b"peer-wire");
        drop(initiator);
        drop(responder);
        assert_candidates_released(&addresses).await;
    }
}
