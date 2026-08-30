use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use rbittorrent::peer::block::{BLOCK_LENGTH, PieceAssembler};
use rbittorrent::peer::message::PeerMessage;

const PIECE_LENGTHS: [usize; 3] = [256 * 1024, 1024 * 1024, 4 * 1024 * 1024];

fn piece_messages(length: usize) -> Vec<PeerMessage> {
    (0..length)
        .step_by(BLOCK_LENGTH as usize)
        .map(|begin| PeerMessage::Piece {
            piece_index: 7,
            begin: begin as u32,
            block: vec![0x5a; (length - begin).min(BLOCK_LENGTH as usize)],
        })
        .collect()
}

fn current_assembly(messages: &[PeerMessage], length: usize) -> Vec<u8> {
    let mut assembler = PieceAssembler::new(7, length as u32).unwrap();
    for message in messages {
        assembler.apply_piece_message(message).unwrap();
    }
    assembler.take_assembled_piece().unwrap()
}

fn contiguous_assembly(messages: &[PeerMessage], length: usize) -> Vec<u8> {
    let mut piece = vec![0; length];
    for message in messages {
        let PeerMessage::Piece { begin, block, .. } = message else {
            unreachable!();
        };
        let begin = *begin as usize;
        piece[begin..begin + block.len()].copy_from_slice(block);
    }
    piece
}

fn benchmark_piece_assembly(c: &mut Criterion) {
    let mut group = c.benchmark_group("piece_assembly");
    for length in PIECE_LENGTHS {
        let messages = piece_messages(length);
        assert_eq!(
            current_assembly(&messages, length),
            contiguous_assembly(&messages, length)
        );
        group.throughput(Throughput::Bytes(length as u64));
        group.bench_with_input(
            BenchmarkId::new("current_slots_then_join", length),
            &length,
            |b, &length| {
                b.iter(|| black_box(current_assembly(black_box(&messages), length)));
            },
        );
        group.bench_with_input(
            BenchmarkId::new("contiguous_single_copy", length),
            &length,
            |b, &length| {
                b.iter(|| black_box(contiguous_assembly(black_box(&messages), length)));
            },
        );
    }
    group.finish();
}

criterion_group!(benches, benchmark_piece_assembly);
criterion_main!(benches);
