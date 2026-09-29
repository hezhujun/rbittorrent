//! In-process fixtures: real loopback TCP, no public tracker/discovery endpoints.
use std::{collections::BTreeMap, io, net::SocketAddr, sync::Arc};

use rbittorrent::{
    bencode::BencodeValue,
    peer::{
        handshake::Handshake,
        message::{PeerMessage, PeerMessageReadError},
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::watch,
    task::{JoinHandle, JoinSet},
};

pub struct Servers {
    stop: watch::Sender<bool>,
    joins: Vec<JoinHandle<Result<(), String>>>,
}

impl Servers {
    pub fn new() -> Self {
        Self {
            stop: watch::channel(false).0,
            joins: Vec::new(),
        }
    }

    pub async fn bind(&mut self) -> io::Result<(TcpListener, String)> {
        let peer = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
        let tracker = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
        let url = format!("http://{}/announce", tracker.local_addr()?);
        let address = peer.local_addr()?;
        let mut stop = self.stop.subscribe();
        self.joins.push(tokio::spawn(async move {
            let mut clients = JoinSet::new();
            loop {
                tokio::select! {
                    _ = stop.changed() => break,
                    accepted = tracker.accept() => {
                        let (stream, _) = accepted.map_err(|e| e.to_string())?;
                        clients.spawn(serve_tracker(stream, address));
                    }
                    Some(result) = clients.join_next() => { result.map_err(|e| e.to_string())??; }
                }
            }
            while let Some(result) = clients.join_next().await {
                result.map_err(|e| e.to_string())??;
            }
            Ok(())
        }));
        Ok((peer, url))
    }

    pub fn seed(
        &mut self,
        listener: TcpListener,
        hash: [u8; 20],
        v2: bool,
        data: Arc<Vec<u8>>,
        piece_length: usize,
    ) {
        let mut stop = self.stop.subscribe();
        self.joins.push(tokio::spawn(async move {
            let mut clients = JoinSet::new();
            loop {
                tokio::select! {
                    _ = stop.changed() => break,
                    accepted = listener.accept() => {
                        let (stream, _) = accepted.map_err(|e| e.to_string())?;
                        clients.spawn(serve_peer(stream, hash, v2, Arc::clone(&data), piece_length, stop.clone()));
                    }
                    Some(result) = clients.join_next() => { result.map_err(|e| e.to_string())??; }
                }
            }
            while let Some(result) = clients.join_next().await { result.map_err(|e| e.to_string())??; }
            Ok(())
        }));
    }

    pub async fn finish(self) -> Result<(), String> {
        self.stop.send_replace(true);
        let mut failures = Vec::new();
        for join in self.joins {
            match join.await {
                Ok(Ok(())) => (),
                Ok(Err(error)) => failures.push(error),
                Err(error) => failures.push(error.to_string()),
            }
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(failures.join("; "))
        }
    }
}

async fn serve_tracker(mut stream: TcpStream, peer: SocketAddr) -> Result<(), String> {
    let mut request = Vec::new();
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !request.ends_with(b"\r\n\r\n") {
            if request.len() >= 16 * 1024 { return Err(io::Error::other("tracker request too large")); }
            request.push(stream.read_u8().await?);
        }
        let mut compact = vec![127, 0, 0, 1];
        compact.extend(peer.port().to_be_bytes());
        let body = BencodeValue::Dict(BTreeMap::from([
            (b"interval".to_vec(), BencodeValue::Integer(3600)),
            (b"complete".to_vec(), BencodeValue::Integer(1)),
            (b"incomplete".to_vec(), BencodeValue::Integer(0)),
            (b"peers".to_vec(), BencodeValue::String(compact)),
        ])).encode();
        stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).as_bytes()).await?;
        stream.write_all(&body).await?;
        stream.shutdown().await
    }).await.map_err(|e| e.to_string())?.map_err(|e| e.to_string())
}

async fn serve_peer(
    mut stream: TcpStream,
    hash: [u8; 20],
    v2: bool,
    data: Arc<Vec<u8>>,
    piece_length: usize,
    mut stop: watch::Receiver<bool>,
) -> Result<(), String> {
    stream.set_nodelay(true).map_err(|e| e.to_string())?;
    let request = Handshake::read_from(&mut stream)
        .await
        .map_err(|e| e.to_string())?;
    if request.info_hash != hash {
        return Err("seed received unexpected info hash".into());
    }
    let mut response = Handshake {
        reserved: [0; 8],
        info_hash: hash,
        peer_id: *b"-RB0001-BASELINESEED",
    };
    if v2 {
        response.enable_v2();
    }
    response
        .write_to(&mut stream)
        .await
        .map_err(|e| e.to_string())?;
    let count = data.len().div_ceil(piece_length);
    let mut bytes = vec![0; count.div_ceil(8)];
    for piece in 0..count {
        bytes[piece / 8] |= 1 << (7 - piece % 8);
    }
    PeerMessage::Bitfield { bytes }
        .write_to(&mut stream)
        .await
        .map_err(|e| e.to_string())?;
    PeerMessage::Unchoke
        .write_to(&mut stream)
        .await
        .map_err(|e| e.to_string())?;
    loop {
        let message = tokio::select! {
            _ = stop.changed() => return Ok(()),
            message = read_peer_message(&mut stream) => message?,
        };
        let Some(message) = message else {
            return Ok(());
        };
        if let PeerMessage::Request {
            piece_index,
            begin,
            length,
        } = message
        {
            let offset = piece_index as usize * piece_length + begin as usize;
            let end = offset
                .checked_add(length as usize)
                .ok_or("seed request overflow")?;
            if length == 0
                || length > 16 * 1024
                || begin as usize + length as usize > piece_length
                || end > data.len()
            {
                return Err("invalid seed block request".into());
            }
            PeerMessage::Piece {
                piece_index,
                begin,
                block: data[offset..end].to_vec(),
            }
            .write_to(&mut stream)
            .await
            .map_err(|e| e.to_string())?;
        }
        // Drain Have/Cancel/NotInterested until downloader closes; early EOF by
        // the seed would turn a successful download into a failed session.
    }
}

// Consume the library's non-Send boxed errors before the next network await.
async fn read_peer_message(stream: &mut TcpStream) -> Result<Option<PeerMessage>, String> {
    match PeerMessage::read_from(stream, 1024 * 1024).await {
        Ok(message) => Ok(Some(message)),
        Err(error) if error.is::<PeerMessageReadError>() => Ok(None),
        Err(error)
            if error.downcast_ref::<io::Error>().is_some_and(|error| {
                matches!(
                    error.kind(),
                    io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset
                )
            }) =>
        {
            Ok(None)
        }
        Err(error) => Err(error.to_string()),
    }
}
