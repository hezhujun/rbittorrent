use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use rbittorrent::metainfo::calculate_v2_piece_hash;
use rbittorrent::peer::block::verify_piece_hash;
use sha1::{Digest, Sha1};

const PIECE_LENGTHS: [usize; 3] = [256 * 1024, 1024 * 1024, 4 * 1024 * 1024];

fn benchmark_piece_hash(c: &mut Criterion) {
    let mut group = c.benchmark_group("piece_hash");
    for length in PIECE_LENGTHS {
        group.throughput(Throughput::Bytes(length as u64));
        group.bench_with_input(
            BenchmarkId::new("v1_sha1", length),
            &length,
            |b, &length| {
                let piece = vec![0x5a; length];
                let expected: [u8; 20] = Sha1::digest(&piece).into();
                b.iter(|| black_box(verify_piece_hash(black_box(&piece), black_box(&expected))));
            },
        );
        group.bench_with_input(
            BenchmarkId::new("v2_sha256_merkle", length),
            &length,
            |b, &length| {
                let piece = vec![0x5a; length];
                b.iter(|| {
                    black_box(calculate_v2_piece_hash(black_box(&piece), length as u64).unwrap())
                });
            },
        );
    }
    group.finish();
}

criterion_group!(benches, benchmark_piece_hash);
criterion_main!(benches);
