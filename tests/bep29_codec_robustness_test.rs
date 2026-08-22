use rbittorrent::utp::{UtpExtension, UtpHeader, UtpPacket, UtpPacketType};

fn next_xorshift64(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

#[test]
fn arbitrary_datagrams_never_panic_and_accepted_packets_round_trip() {
    let mut state = 0x29be_0000_0000_0001_u64;
    let mut accepted = 0_usize;

    for length in 0..=512 {
        for sample in 0..16 {
            let mut datagram = vec![0_u8; length];
            for byte in &mut datagram {
                *byte = next_xorshift64(&mut state).to_le_bytes()[0];
            }
            if length == 20 && sample == 0 {
                datagram.fill(0);
                datagram[0] = 1;
            }

            let Ok(decoded) = UtpPacket::decode(&datagram) else {
                continue;
            };
            accepted += 1;
            let canonical = decoded.encode().expect("decoded packet must re-encode");
            assert_eq!(
                UtpPacket::decode(&canonical).expect("canonical packet must decode"),
                decoded
            );
        }
    }

    assert!(
        accepted > 0,
        "deterministic corpus must include valid packets"
    );
}

#[test]
fn extension_chains_round_trip_and_reject_every_structural_truncation() {
    for depth in 1..=4_u8 {
        let mut extensions = vec![UtpExtension::SelectiveAck(vec![0x01, 0x02, 0x04, 0x08])];
        extensions.extend((1..depth).map(|index| UtpExtension::Unknown {
            extension_type: index + 1,
            data: vec![index; usize::from(index + 1)],
        }));
        let packet = UtpPacket {
            header: UtpHeader {
                packet_type: UtpPacketType::Data,
                connection_id: 0x1234,
                timestamp_microseconds: 0x1020_3040,
                timestamp_difference_microseconds: 0x5060_7080,
                wnd_size: 4096,
                seq_nr: 0xfffe,
                ack_nr: 0xfffd,
            },
            extensions,
            payload: b"payload".to_vec(),
        };
        let encoded = packet.encode().expect("encode extension chain");
        assert_eq!(
            UtpPacket::decode(&encoded).expect("decode complete extension chain"),
            packet
        );

        let structural_length = encoded.len() - packet.payload.len();
        for cut in 0..structural_length {
            assert!(
                UtpPacket::decode(&encoded[..cut]).is_err(),
                "depth {depth} accepted extension chain truncated at byte {cut}"
            );
        }
    }
}

#[test]
fn selective_ack_bit_mapping_is_exact_across_every_bit_and_sequence_wrap() {
    for ack_nr in [0_u16, 1, 32_767, 65_534, u16::MAX] {
        for byte_length in [4_usize, 8, 12] {
            for bit_offset in 0..byte_length * 8 {
                let mut bitmask = vec![0_u8; byte_length];
                bitmask[bit_offset / 8] = 1 << (bit_offset % 8);
                let extension = UtpExtension::SelectiveAck(bitmask);
                let acknowledged = extension
                    .selective_acknowledged_sequences(ack_nr)
                    .expect("valid SACK bitmask");
                assert_eq!(
                    acknowledged,
                    vec![ack_nr.wrapping_add(u16::try_from(bit_offset + 2).unwrap())],
                    "ack_nr={ack_nr}, byte_length={byte_length}, bit_offset={bit_offset}"
                );
            }
        }
    }

    for invalid_length in [0_usize, 1, 2, 3, 5, 6, 7] {
        let extension = UtpExtension::SelectiveAck(vec![0; invalid_length]);
        assert!(
            extension.selective_acknowledged_sequences(0).is_err(),
            "accepted invalid SACK length {invalid_length}"
        );
    }
}

#[test]
fn packet_type_and_version_nibbles_accept_exactly_the_bep29_combinations() {
    let mut accepted = Vec::new();
    for first_byte in u8::MIN..=u8::MAX {
        let mut datagram = [0_u8; 20];
        datagram[0] = first_byte;
        match UtpPacket::decode(&datagram) {
            Ok(packet) => {
                accepted.push(first_byte);
                assert_eq!(
                    packet.encode().expect("re-encode accepted header")[0],
                    first_byte
                );
            }
            Err(error) => {
                let expected_error = if first_byte >> 4 > 4 {
                    "unknown uTP packet type"
                } else {
                    "unsupported uTP version"
                };
                assert_eq!(
                    error.to_string(),
                    expected_error,
                    "first_byte={first_byte:#04x}"
                );
            }
        }
    }

    assert_eq!(accepted, vec![0x01, 0x11, 0x21, 0x31, 0x41]);
}

#[test]
fn extension_type_and_length_fields_cover_their_complete_u8_ranges() {
    let packet_with = |extension| UtpPacket {
        header: UtpHeader {
            packet_type: UtpPacketType::State,
            connection_id: 7,
            timestamp_microseconds: 11,
            timestamp_difference_microseconds: 13,
            wnd_size: 4096,
            seq_nr: 17,
            ack_nr: 19,
        },
        extensions: vec![extension],
        payload: Vec::new(),
    };

    for extension_type in 2..=u8::MAX {
        let packet = packet_with(UtpExtension::Unknown {
            extension_type,
            data: Vec::new(),
        });
        let encoded = packet.encode().expect("encode unknown extension type");
        assert_eq!(UtpPacket::decode(&encoded).unwrap(), packet);
    }

    for length in 0..=usize::from(u8::MAX) {
        let packet = packet_with(UtpExtension::Unknown {
            extension_type: 2,
            data: vec![0x5a; length],
        });
        let encoded = packet.encode().expect("encode unknown extension length");
        assert_eq!(UtpPacket::decode(&encoded).unwrap(), packet);
    }
    assert!(
        packet_with(UtpExtension::Unknown {
            extension_type: 2,
            data: vec![0; usize::from(u8::MAX) + 1],
        })
        .encode()
        .is_err()
    );

    for length in 0..=usize::from(u8::MAX) {
        let packet = packet_with(UtpExtension::SelectiveAck(vec![0; length]));
        let encoded = packet.encode();
        if length >= 4 && length.is_multiple_of(4) {
            let encoded = encoded.expect("encode valid SACK length");
            assert_eq!(UtpPacket::decode(&encoded).unwrap(), packet);
        } else {
            assert!(encoded.is_err(), "accepted invalid SACK length {length}");
        }
    }
}
