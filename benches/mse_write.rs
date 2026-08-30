use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use rbittorrent::encryption::Rc4State;

const KEY: [u8; 20] = [0x42; 20];
const BUFFER_LENGTHS: [usize; 3] = [1024, 16 * 1024, 64 * 1024];

fn current_full_write_cost(state: &mut Rc4State, input: &[u8]) {
    let mut encrypted = input.to_vec();
    let mut trial = state.clone();
    trial.apply(&mut encrypted);
    black_box(&encrypted);

    let mut consumed = vec![0; input.len()];
    state.apply(&mut consumed);
    black_box(consumed);
}

fn reusable_full_write_cost(state: &mut Rc4State, input: &[u8], encrypted: &mut Vec<u8>) {
    encrypted.clear();
    encrypted.extend_from_slice(input);
    let mut trial = state.clone();
    trial.apply(encrypted);
    black_box(&encrypted);
    *state = trial;
}

fn benchmark_mse_write(c: &mut Criterion) {
    let mut group = c.benchmark_group("mse_write");
    for length in BUFFER_LENGTHS {
        group.throughput(Throughput::Bytes(length as u64));
        group.bench_with_input(
            BenchmarkId::new("rc4_apply", length),
            &length,
            |b, &length| {
                let mut state = Rc4State::new_mse(&KEY);
                let mut buffer = vec![0x5a; length];
                b.iter(|| {
                    state.apply(black_box(&mut buffer));
                    black_box(&buffer);
                });
            },
        );
        group.bench_with_input(
            BenchmarkId::new("current_full_write", length),
            &length,
            |b, &length| {
                let mut state = Rc4State::new_mse(&KEY);
                let input = vec![0x5a; length];
                b.iter(|| current_full_write_cost(&mut state, black_box(&input)));
            },
        );
        group.bench_with_input(
            BenchmarkId::new("reusable_full_write", length),
            &length,
            |b, &length| {
                let mut state = Rc4State::new_mse(&KEY);
                let input = vec![0x5a; length];
                let mut encrypted = Vec::with_capacity(length);
                b.iter(|| {
                    reusable_full_write_cost(
                        &mut state,
                        black_box(&input),
                        black_box(&mut encrypted),
                    );
                });
            },
        );
    }
    group.finish();
}

criterion_group!(benches, benchmark_mse_write);
criterion_main!(benches);
