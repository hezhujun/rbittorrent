//! One receive owner per socket; protocol consumers never race on `recv_from`.
use std::{
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::{net::UdpSocket, sync::mpsc, task::JoinHandle};

const QUEUE_CAPACITY: usize = 256;
type Datagram = (Vec<u8>, SocketAddr);

#[derive(Clone, Copy)]
pub(crate) enum Protocol {
    Dht,
    Utp,
}

#[derive(Debug)]
pub(crate) struct SharedUdp {
    socket: Arc<UdpSocket>,
    routes: Arc<Mutex<[Option<mpsc::Sender<Datagram>>; 2]>>,
    task: JoinHandle<()>,
}

impl Drop for SharedUdp {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(crate) struct DatagramReceiver {
    pub(crate) endpoint: Arc<SharedUdp>,
    receiver: mpsc::Receiver<Datagram>,
}

impl SharedUdp {
    pub(crate) fn new(socket: UdpSocket) -> Arc<Self> {
        let socket = Arc::new(socket);
        let routes = Arc::new(Mutex::new([None::<mpsc::Sender<Datagram>>, None]));
        let input = socket.clone();
        let destinations = routes.clone();
        let task = tokio::spawn(async move {
            let mut buffer = vec![0; 65536];
            loop {
                let Ok((size, source)) = input.recv_from(&mut buffer).await else {
                    break;
                };
                let packet = &buffer[..size];
                let index = if packet.first() == Some(&b'd') {
                    0 // KRPC validates bencoding, message type and transaction in the DHT actor.
                } else if crate::utp::UtpPacket::decode(packet).is_ok() {
                    1
                } else {
                    continue;
                };
                if let Some(sender) = &destinations.lock().unwrap()[index] {
                    // UDP loss is recoverable; a slow protocol must not stall the other one.
                    let _ = sender.try_send((packet.to_vec(), source));
                }
            }
        });
        Arc::new(Self {
            socket,
            routes,
            task,
        })
    }

    pub(crate) fn socket(&self) -> Arc<UdpSocket> {
        self.socket.clone()
    }

    pub(crate) fn subscribe(self: &Arc<Self>, protocol: Protocol) -> io::Result<DatagramReceiver> {
        let index = match protocol {
            Protocol::Dht => 0,
            Protocol::Utp => 1,
        };
        let mut routes = self.routes.lock().unwrap();
        if routes[index]
            .as_ref()
            .is_some_and(|sender| !sender.is_closed())
        {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "UDP protocol receiver already registered",
            ));
        }
        let (sender, receiver) = mpsc::channel(QUEUE_CAPACITY);
        routes[index] = Some(sender);
        Ok(DatagramReceiver {
            endpoint: self.clone(),
            receiver,
        })
    }
}

impl DatagramReceiver {
    pub(crate) async fn recv_from(&mut self, buffer: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        let (packet, source) =
            self.receiver.recv().await.ok_or_else(|| {
                io::Error::new(io::ErrorKind::BrokenPipe, "UDP dispatcher stopped")
            })?;
        let size = packet.len().min(buffer.len());
        buffer[..size].copy_from_slice(&packet[..size]);
        Ok((size, source))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn full_dht_queue_does_not_block_utp() {
        let endpoint = SharedUdp::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let address = endpoint.socket.local_addr().unwrap();
        let _dht = endpoint.subscribe(Protocol::Dht).unwrap();
        let mut utp = endpoint.subscribe(Protocol::Utp).unwrap();
        {
            let routes = endpoint.routes.lock().unwrap();
            let sender = routes[0].as_ref().unwrap();
            for _ in 0..QUEUE_CAPACITY {
                sender.try_send((vec![b'd'], address)).unwrap();
            }
        }
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        peer.send_to(b"de", address).await.unwrap();
        let mut syn = [0; 20];
        syn[0] = 0x41;
        peer.send_to(&syn, address).await.unwrap();
        let mut buffer = [0; 20];
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            utp.recv_from(&mut buffer),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(buffer, syn);
    }

    #[tokio::test]
    async fn shared_udp_routes_protocols_and_releases_port() {
        let endpoint = SharedUdp::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let address = endpoint.socket.local_addr().unwrap();
        let mut dht = endpoint.subscribe(Protocol::Dht).unwrap();
        let mut utp = endpoint.subscribe(Protocol::Utp).unwrap();
        assert!(endpoint.subscribe(Protocol::Utp).is_err());
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mut syn = vec![0; 20];
        syn[0] = 0x41;
        peer.send_to(b"garbage", address).await.unwrap();
        peer.send_to(&syn, address).await.unwrap();
        peer.send_to(b"d1:t2:aa1:y1:qe", address).await.unwrap();
        let mut buffer = [0; 100];
        let (size, source) = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            dht.recv_from(&mut buffer),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(&buffer[..size], b"d1:t2:aa1:y1:qe");
        assert_eq!(source, peer.local_addr().unwrap());
        let (size, _) = utp.recv_from(&mut buffer).await.unwrap();
        assert_eq!(&buffer[..size], syn);
        drop(utp);
        let utp = endpoint.subscribe(Protocol::Utp).unwrap();
        drop(endpoint);
        drop(dht);
        drop(utp);
        tokio::task::yield_now().await;
        assert!(UdpSocket::bind(address).await.is_ok());
    }
}
