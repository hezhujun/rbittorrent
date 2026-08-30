use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use rbittorrent::peer::message::PeerMessage;

const BLOCK_LENGTHS: [usize; 3] = [1024, 16 * 1024, 64 * 1024];

fn benchmark_piece_message(c: &mut Criterion) {
    let mut group = c.benchmark_group("peer_piece_message");
    for length in BLOCK_LENGTHS {
        group.throughput(Throughput::Bytes(length as u64));
        group.bench_with_input(BenchmarkId::new("encode", length), &length, |b, &length| {
            let message = PeerMessage::Piece {
                piece_index: 7,
                begin: 16 * 1024,
                block: vec![0x5a; length],
            };
            b.iter(|| black_box(black_box(&message).encode()));
        });
        group.bench_with_input(BenchmarkId::new("decode", length), &length, |b, &length| {
            let encoded = PeerMessage::Piece {
                piece_index: 7,
                begin: 16 * 1024,
                block: vec![0x5a; length],
            }
            .encode();
            b.iter(|| black_box(PeerMessage::decode(black_box(&encoded)).unwrap()));
        });
    }
    group.finish();
}

criterion_group!(benches, benchmark_piece_message);
criterion_main!(benches);
