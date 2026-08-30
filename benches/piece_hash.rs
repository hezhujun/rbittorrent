use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use rbittorrent::metainfo::calculate_v2_piece_hash;
use rbittorrent::peer::block::verify_piece_hash;
use sha1::{Digest, Sha1};
use sha2::{Digest as Sha2Digest, Sha256};

const PIECE_LENGTHS: [usize; 3] = [256 * 1024, 1024 * 1024, 4 * 1024 * 1024];
const V2_LEAF_LENGTH: usize = 16 * 1024;

fn calculate_v2_piece_hash_in_place(piece: &[u8]) -> [u8; 32] {
    let mut hashes = piece
        .chunks(V2_LEAF_LENGTH)
        .map(|leaf| Sha256::digest(leaf).into())
        .collect::<Vec<[u8; 32]>>();
    while hashes.len() > 1 {
        let parent_count = hashes.len() / 2;
        for parent_index in 0..parent_count {
            let child_index = parent_index * 2;
            let mut hasher = Sha256::new();
            hasher.update(hashes[child_index]);
            hasher.update(hashes[child_index + 1]);
            hashes[parent_index] = hasher.finalize().into();
        }
        hashes.truncate(parent_count);
    }
    hashes[0]
}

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
            BenchmarkId::new("v2_current", length),
            &length,
            |b, &length| {
                let piece = vec![0x5a; length];
                b.iter(|| {
                    black_box(calculate_v2_piece_hash(black_box(&piece), length as u64).unwrap())
                });
            },
        );
        group.bench_with_input(
            BenchmarkId::new("v2_in_place", length),
            &length,
            |b, &length| {
                let piece = vec![0x5a; length];
                assert_eq!(
                    calculate_v2_piece_hash(&piece, length as u64).unwrap(),
                    calculate_v2_piece_hash_in_place(&piece)
                );
                b.iter(|| black_box(calculate_v2_piece_hash_in_place(black_box(&piece))));
            },
        );
    }
    group.finish();
}

criterion_group!(benches, benchmark_piece_hash);
criterion_main!(benches);
