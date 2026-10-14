use super::*;

const WINDOW: u32 = UTP_STREAM_BUFFER_CAPACITY as u32;
const PAYLOAD_BYTES: usize = 528;

fn connected(receive_ack: u16) -> UtpConnection {
    let (mut connection, syn) = UtpConnection::initiate(7, 0, WINDOW);
    let (_, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, WINDOW).unwrap();
    connection.complete_initiator_handshake(&state).unwrap();
    connection.ack_nr = receive_ack;
    connection
}

fn incoming(connection: &UtpConnection, distance: u16) -> UtpPacket {
    UtpPacket {
        header: UtpHeader {
            packet_type: UtpPacketType::Data,
            connection_id: connection.receive_connection_id,
            timestamp_microseconds: 80,
            timestamp_difference_microseconds: 17,
            wnd_size: WINDOW,
            seq_nr: connection.ack_nr.wrapping_add(distance),
            ack_nr: connection.last_cumulative_data_ack_nr,
        },
        extensions: Vec::new(),
        payload: vec![(distance % 251) as u8; PAYLOAD_BYTES],
    }
}

#[test]
fn receive_window_boundaries_wrap_and_invalid_packets_remain_strict() {
    for base in [40_u16, 65530] {
        let mut connection = connected(base);
        let edge = incoming(&connection, 1025);
        let ack = connection
            .accept_data_and_build_ack(&edge, 100, 0, WINDOW)
            .unwrap();
        assert_eq!(ack.header.ack_nr, base);
        assert_eq!(connection.out_of_order_data.len(), 1);
        assert_eq!(
            ack.extensions,
            vec![UtpExtension::SelectiveAck({
                let mut sack = vec![0; 128];
                sack[127] = 0x80;
                sack
            })]
        );
        connection.consecutive_timeouts = 3;
        for distance in [1026, 32767] {
            let outside = incoming(&connection, distance);
            let before = connection.clone();
            let repeated = connection
                .accept_data_and_build_ack(&outside, 200, 0, WINDOW)
                .unwrap();
            assert_eq!(repeated.header.ack_nr, base);
            assert_eq!(repeated.extensions, ack.extensions);
            assert_eq!(connection, before);
        }
        let outside = incoming(&connection, 1026);
        let mut invalid = vec![incoming(&connection, 32768)];
        let mut wrong_id = outside.clone();
        wrong_id.header.connection_id = wrong_id.header.connection_id.wrapping_add(1);
        invalid.push(wrong_id);
        let mut wrong_type = outside.clone();
        wrong_type.header.packet_type = UtpPacketType::State;
        invalid.push(wrong_type);
        let mut empty = outside.clone();
        empty.payload.clear();
        invalid.push(empty);
        let mut bad_extension = outside.clone();
        bad_extension.extensions = vec![UtpExtension::SelectiveAck(vec![1])];
        invalid.push(bad_extension);
        for packet in invalid {
            let before = connection.clone();
            assert!(
                connection
                    .accept_data_and_build_ack(&packet, 200, 0, WINDOW)
                    .is_err()
            );
            assert_eq!(connection, before);
        }
        for phase in [
            UtpConnectionPhase::SynReceived,
            UtpConnectionPhase::FinSent,
            UtpConnectionPhase::FinReceived,
            UtpConnectionPhase::Closing,
            UtpConnectionPhase::Closed,
            UtpConnectionPhase::Reset,
        ] {
            let mut strict = connection.clone();
            strict.phase = phase;
            let before = strict.clone();
            assert!(
                strict
                    .accept_data_and_build_ack(&outside, 200, 0, WINDOW)
                    .is_err()
            );
            assert_eq!(strict, before);
        }
        for local_fin in [false, true] {
            let mut strict = connection.clone();
            if local_fin {
                let mut fin = outside.clone();
                fin.header.packet_type = UtpPacketType::Fin;
                fin.payload.clear();
                strict.in_flight_fin = Some(fin);
            } else {
                strict.eof_pkt = Some(base.wrapping_add(1500));
            }
            let before = strict.clone();
            assert!(
                strict
                    .accept_data_and_build_ack(&outside, 200, 0, WINDOW)
                    .is_err()
            );
            assert_eq!(strict, before);
        }
    }
}

#[test]
fn full_receive_window_recovers_gap_and_delivers_retransmission_once() {
    for base in [40_u16, 65530] {
        let mut connection = connected(base);
        let packets: Vec<_> = (1..=1026)
            .map(|distance| incoming(&connection, distance))
            .collect();
        for packet in &packets[1..1025] {
            connection
                .accept_data_and_build_ack(packet, 100, 0, WINDOW)
                .unwrap();
        }
        assert_eq!(connection.out_of_order_data.len(), 1024);
        assert_eq!(
            connection.available_receive_window(WINDOW),
            WINDOW - (1024 * PAYLOAD_BYTES) as u32
        );
        let before = connection.clone();
        for _ in 0..2 {
            let ack = connection
                .accept_data_and_build_ack(&packets[1025], 200, 0, WINDOW)
                .unwrap();
            assert_eq!(ack.header.ack_nr, base);
            assert_eq!(
                ack.extensions,
                vec![UtpExtension::SelectiveAck(vec![255; 128])]
            );
            assert_eq!(connection, before);
        }
        let ack = connection
            .accept_data_and_build_ack(&packets[0], 300, 0, WINDOW)
            .unwrap();
        assert_eq!(ack.header.ack_nr, base.wrapping_add(1025));
        assert!(connection.out_of_order_data.is_empty());
        assert_eq!(
            connection.take_received_payloads(),
            packets[..1025]
                .iter()
                .map(|p| p.payload.clone())
                .collect::<Vec<_>>()
        );
        let ack = connection
            .accept_data_and_build_ack(&packets[1025], 400, 0, WINDOW)
            .unwrap();
        assert_eq!(ack.header.ack_nr, base.wrapping_add(1026));
        assert_eq!(
            connection.take_received_payloads(),
            vec![packets[1025].payload.clone()]
        );
        connection
            .accept_data_and_build_ack(&packets[1025], 500, 0, WINDOW)
            .unwrap();
        assert!(connection.take_received_payloads().is_empty());
        assert_eq!(connection.available_receive_window(WINDOW), WINDOW);
    }
}

#[test]
fn sparse_receive_window_drops_by_sequence_without_waiting_for_full_queue() {
    let mut connection = connected(400);
    for distance in 2..=834 {
        let packet = incoming(&connection, distance);
        connection
            .accept_data_and_build_ack(&packet, 100, 0, WINDOW)
            .unwrap();
    }
    assert_eq!(connection.out_of_order_data.len(), 833);
    let outside = incoming(&connection, 1200);
    let before = connection.clone();
    let ack = connection
        .accept_data_and_build_ack(&outside, 200, 0, WINDOW)
        .unwrap();
    assert_eq!(ack.header.ack_nr, 400);
    assert_eq!(ack.extensions, before.selective_ack_extensions());
    assert_eq!(connection, before);
}

#[tokio::test]
async fn out_of_window_piggyback_ack_keeps_real_progress_without_resetting_stale_timers() {
    let socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
    let peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
    for mode in 0..4 {
        let mut connection = connected(400);
        let first = connection.send_data(vec![1], 100, 0, WINDOW).unwrap();
        let second = connection.send_data(vec![2], 110, 0, WINDOW).unwrap();
        connection.last_activity_microseconds = 123;
        connection.consecutive_timeouts = 3;
        let mut packet = incoming(&connection, 1026);
        match mode {
            0 => {}
            1 => packet.header.ack_nr = second.header.seq_nr,
            2 => packet.extensions = vec![UtpExtension::SelectiveAck(vec![1, 0, 0, 0])],
            _ => packet.header.ack_nr = second.header.seq_nr.wrapping_add(1),
        }
        let before = connection.clone();
        let (_, receiver) = mpsc::channel(1);
        let (_, resets) = mpsc::unbounded_channel();
        let mut session = UtpRegisteredSession {
            connection,
            remote: peer.local_addr().unwrap(),
            key: UtpRouteKey {
                remote: peer.local_addr().unwrap(),
                connection_id: 7,
            },
            packets: UtpPacketReceiver {
                inner: receiver,
                resets,
            },
            pending_receives: VecDeque::new(),
            stream_buffered_bytes: None,
            route_cleanup: None,
        };
        let result =
            process_session_packet(&socket, &mut session, packet, 1_000_000, 0, WINDOW).await;
        if mode == 3 {
            assert!(result.is_err());
            assert_eq!(session.connection, before);
            continue;
        }
        assert!(matches!(result.unwrap(), UtpSessionReceive::Pending));
        let mut bytes = [0; 512];
        let (length, _) = tokio::time::timeout(Duration::from_secs(2), peer.recv_from(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        let ack = UtpPacket::decode(&bytes[..length]).unwrap();
        assert_eq!(ack.header.packet_type, UtpPacketType::State);
        assert_eq!(ack.header.ack_nr, 400);
        assert!(ack.extensions.is_empty());
        assert!(session.connection.out_of_order_data.is_empty());
        assert!(session.connection.take_received_payloads().is_empty());
        if mode == 0 {
            assert_eq!(session.connection.in_flight_data_packets(), 2);
            assert_eq!(session.connection.last_activity_microseconds, 123);
            assert_eq!(session.connection.consecutive_timeouts, 3);
            assert_eq!(session.connection.delay_samples, before.delay_samples);
            assert_eq!(session.connection.rtt_ms, before.rtt_ms);
        } else {
            assert_eq!(
                session.connection.in_flight_data_packets(),
                usize::from(mode == 2)
            );
            assert_eq!(session.connection.last_activity_microseconds, 1_000_000);
            assert_eq!(session.connection.consecutive_timeouts, 0);
            if mode == 2 {
                assert_eq!(
                    session
                        .connection
                        .in_flight_data
                        .front()
                        .unwrap()
                        .header
                        .seq_nr,
                    first.header.seq_nr
                );
                assert_eq!(
                    session.connection.last_cumulative_data_ack_nr,
                    before.last_cumulative_data_ack_nr
                );
            }
        }
    }
}

async fn wait_for_ack(
    session: &mut UtpRegisteredSession,
    receive_ack: u16,
    sack_sequence: Option<u16>,
) -> UtpPacket {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let packet = session
                .packets
                .recv()
                .await
                .expect("listener remains registered");
            assert_eq!(packet.header.packet_type, UtpPacketType::State);
            if packet.header.ack_nr != receive_ack {
                continue;
            }
            if let Some(sequence) = sack_sequence {
                let acknowledged = packet.extensions.iter().any(|extension| {
                    extension
                        .selective_acknowledged_sequences(receive_ack)
                        .is_ok_and(|sequences| sequences.contains(&sequence))
                });
                if !acknowledged {
                    continue;
                }
            }
            return packet;
        }
    })
    .await
    .expect("UDP driver replies without disconnecting")
}

#[tokio::test]
async fn udp_stream_survives_full_window_drop_then_gap_and_retransmission() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let server = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let server_address = server.local_addr().unwrap();
        let client = Arc::new(UdpSocket::bind(("127.0.0.1", 0)).await.unwrap());
        let (server_handle, mut server_incoming, server_listener) =
            spawn_utp_listener(Arc::clone(&server));
        let (client_handle, _client_incoming, client_listener) =
            spawn_utp_listener(Arc::clone(&client));
        let (server_session, client_session) = tokio::join!(
            accept_via_listener_at(
                &server,
                &server_handle,
                &mut server_incoming,
                40,
                200,
                0,
                WINDOW
            ),
            connect_via_listener_at(&client, &client_handle, server_address, 7, 100, WINDOW)
        );
        let mut client_session = client_session.unwrap();
        let mut stream = registered_session_into_stream(
            Arc::clone(&server),
            server_handle.clone(),
            server_session.unwrap(),
            WINDOW,
        );
        let terminal_state = Arc::clone(&stream.terminal_state);

        // Establish the existing strict first-DATA transition before introducing reordering.
        let first = client_session
            .connection
            .send_data(vec![b'w'], 300, 0, WINDOW)
            .unwrap();
        let base = first.header.seq_nr;
        client
            .send_to(&first.encode().unwrap(), server_address)
            .await
            .unwrap();
        let ack = wait_for_ack(&mut client_session, base, None).await;
        client_session.connection.accept_data_ack(&ack).unwrap();
        let mut warmup = [0];
        stream.read_exact(&mut warmup).await.unwrap();
        assert_eq!(warmup, [b'w']);

        let packets: Vec<_> = (1..=1026_u16)
            .map(|distance| {
                let mut packet = first.clone();
                packet.header.seq_nr = base.wrapping_add(distance);
                packet.payload = vec![(distance % 251) as u8; PAYLOAD_BYTES];
                packet
            })
            .collect();
        // One acknowledgement per datagram bounds test-side queues and avoids UDP loss
        // obscuring the receive-window condition being exercised.
        for packet in &packets[1..1025] {
            client
                .send_to(&packet.encode().unwrap(), server_address)
                .await
                .unwrap();
            wait_for_ack(&mut client_session, base, Some(packet.header.seq_nr)).await;
        }
        client
            .send_to(&packets[1025].encode().unwrap(), server_address)
            .await
            .unwrap();
        let repeated = wait_for_ack(&mut client_session, base, None).await;
        assert_eq!(
            repeated.extensions,
            vec![UtpExtension::SelectiveAck(vec![255; 128])]
        );
        assert_eq!(
            repeated.header.wnd_size,
            WINDOW - (1024 * PAYLOAD_BYTES) as u32
        );
        assert_eq!(terminal_state.load(Ordering::Acquire), UTP_STREAM_OPEN);

        client
            .send_to(&packets[0].encode().unwrap(), server_address)
            .await
            .unwrap();
        wait_for_ack(&mut client_session, base.wrapping_add(1025), None).await;
        client
            .send_to(&packets[1025].encode().unwrap(), server_address)
            .await
            .unwrap();
        wait_for_ack(&mut client_session, base.wrapping_add(1026), None).await;
        let expected: Vec<_> = packets
            .iter()
            .flat_map(|packet| packet.payload.iter().copied())
            .collect();
        let mut delivered = vec![0; expected.len()];
        stream.read_exact(&mut delivered).await.unwrap();
        assert_eq!(delivered, expected);

        // A duplicate of the previously dropped/retransmitted packet must not be delivered.
        client
            .send_to(&packets[1025].encode().unwrap(), server_address)
            .await
            .unwrap();
        let mut tail = first.clone();
        tail.header.seq_nr = base.wrapping_add(1027);
        tail.payload = b"tail".to_vec();
        client
            .send_to(&tail.encode().unwrap(), server_address)
            .await
            .unwrap();
        wait_for_ack(&mut client_session, base.wrapping_add(1027), None).await;
        let mut delivered_tail = [0; 4];
        stream.read_exact(&mut delivered_tail).await.unwrap();
        assert_eq!(&delivered_tail, b"tail");
        assert_eq!(terminal_state.load(Ordering::Acquire), UTP_STREAM_OPEN);

        let reset = client_session
            .connection
            .send_reset(400, 0, WINDOW)
            .unwrap();
        client
            .send_to(&reset.encode().unwrap(), server_address)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while terminal_state.load(Ordering::Acquire) != UTP_STREAM_CONNECTION_RESET {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(stream);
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
    })
    .await
    .expect("bounded real UDP recovery and cleanup");
}

#[tokio::test]
async fn expired_batch_deadline_retransmits_before_ready_outside_window_packets() {
    let socket = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
    let peer = UdpSocket::bind(("127.0.0.1", 0)).await.unwrap();
    let remote = peer.local_addr().unwrap();
    let (mut sender, syn) = UtpConnection::initiate(7, 0, 4096);
    let (mut receiver, state) = UtpConnection::accept_syn(&syn, 40, 10, 0, 4096).unwrap();
    sender.complete_initiator_handshake(&state).unwrap();
    let batch = sender.queue_bytes(b"retry", 20, 0, 4096).unwrap();
    assert_eq!(batch.packets.len(), 1);
    let original = batch.packets[0].clone();
    let outside = UtpPacket {
        header: UtpHeader {
            packet_type: UtpPacketType::Data,
            connection_id: sender.receive_connection_id,
            timestamp_microseconds: 30,
            timestamp_difference_microseconds: 0,
            wnd_size: 4096,
            seq_nr: sender.ack_nr.wrapping_add(1026),
            // A stale ACK cannot accidentally make this pass by triggering
            // three-duplicate-ACK fast retransmission or acknowledging data.
            ack_nr: sender.last_cumulative_data_ack_nr.wrapping_sub(1),
        },
        extensions: Vec::new(),
        payload: vec![9],
    };
    let (packets, incoming) = mpsc::channel(64);
    for _ in 0..64 {
        packets
            .send(UtpReceivedPacket {
                packet: outside.clone(),
                received_at_microseconds: 30,
            })
            .await
            .unwrap();
    }
    let (_, resets) = mpsc::unbounded_channel();
    let mut session = UtpRegisteredSession {
        connection: sender,
        remote,
        key: UtpRouteKey {
            remote,
            connection_id: 7,
        },
        packets: UtpPacketReceiver {
            inner: incoming,
            resets,
        },
        pending_receives: VecDeque::new(),
        stream_buffered_bytes: None,
        route_cleanup: None,
    };
    let timeout_calls = std::cell::Cell::new(0);
    let send = send_batch_via_session_with_clock(
        &socket,
        &mut session,
        &batch,
        0,
        4096,
        || 1_000_000,
        |_| {
            let call = timeout_calls.get();
            timeout_calls.set(call + 1);
            if call == 0 {
                Duration::ZERO
            } else {
                Duration::from_secs(1)
            }
        },
    );
    let inspect_peer = async {
        let mut buffer = [0_u8; 2048];
        let (length, _) = peer.recv_from(&mut buffer).await.unwrap();
        let first = UtpPacket::decode(&buffer[..length]).unwrap();
        assert_eq!(first, original);
        let (length, _) = peer.recv_from(&mut buffer).await.unwrap();
        let retry = UtpPacket::decode(&buffer[..length]).unwrap();
        // The old relative timeout processes a ready outside-window DATA first
        // and sends STATE here. The deadline must win even with 64 ready packets.
        assert_eq!(retry.header.packet_type, UtpPacketType::Data);
        assert_eq!(retry.header.seq_nr, original.header.seq_nr);
        assert_eq!(retry.payload, original.payload);
        assert_eq!(retry.header.timestamp_microseconds, 1_000_000);
        let acknowledgement = receiver
            .accept_data_and_build_ack(&retry, 1_000_010, 0, 4096)
            .unwrap();
        packets
            .send(UtpReceivedPacket {
                packet: acknowledgement,
                received_at_microseconds: 1_000_010,
            })
            .await
            .unwrap();
        assert_eq!(receiver.take_received_payloads(), vec![b"retry".to_vec()]);
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(send, inspect_peer)
    })
    .await
    .expect("ready dropped packets must not postpone the upload retransmission");
    result.unwrap();
    assert!(session.connection.in_flight_data.is_empty());
    assert!(session.connection.received_payloads.is_empty());
    assert!(session.connection.out_of_order_data.is_empty());
}
