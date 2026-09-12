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

pub struct PendingOffer {
    pub description: SignalDescription,
    pub connection: Arc<dyn PeerConnection>,
    pub channel: Arc<dyn DataChannel>,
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
    connection: Arc<dyn PeerConnection>,
    channel: webrtc::runtime::Receiver<Arc<dyn DataChannel>>,
}

impl PendingAnswer {
    pub async fn wait_transport(
        mut self,
    ) -> Result<crate::peer::transport::PeerTransport, Box<dyn std::error::Error>> {
        let data_channel = self
            .channel
            .recv()
            .await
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
    let runtime = default_runtime().ok_or("WebRTC runtime is unavailable")?;
    let (complete, mut completed) = channel(1);
    let (channel_sender, channel_receiver) = channel(1);
    let mut media = MediaEngine::default();
    media.register_default_codecs()?;
    let registry = register_default_interceptors(Registry::new(), &mut media)?;
    let connection: Arc<dyn PeerConnection> = Arc::new(
        PeerConnectionBuilder::new()
            .with_configuration(rtc_configuration())
            .with_media_engine(media)
            .with_interceptor_registry(registry)
            .with_handler(Arc::new(AnswerHandler {
                complete,
                channel: channel_sender,
            }))
            .with_runtime(runtime)
            .with_udp_addrs(vec!["0.0.0.0:0".to_owned(), "127.0.0.1:0".to_owned()])
            .build()
            .await?,
    );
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
    let runtime = default_runtime().ok_or("WebRTC runtime is unavailable")?;
    let (complete, mut completed) = channel(1);
    let mut media = MediaEngine::default();
    media.register_default_codecs()?;
    let registry = register_default_interceptors(Registry::new(), &mut media)?;
    let connection: Arc<dyn PeerConnection> = Arc::new(
        PeerConnectionBuilder::new()
            .with_configuration(rtc_configuration())
            .with_media_engine(media)
            .with_interceptor_registry(registry)
            .with_handler(Arc::new(GatheringHandler { complete }))
            .with_runtime(runtime)
            .with_udp_addrs(vec!["0.0.0.0:0".to_owned(), "127.0.0.1:0".to_owned()])
            .build()
            .await?,
    );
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
mod tests {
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
    }
}
