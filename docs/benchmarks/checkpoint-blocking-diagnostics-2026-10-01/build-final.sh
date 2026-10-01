#!/bin/sh
set -eu
cd /home/user/rbittorrent
export CARGO_INCREMENTAL=0
CARGO_TARGET_DIR=/tmp/rb-checkpoint-blocking-target RUSTFLAGS='--cfg tokio_unstable' cargo test --release --locked --offline --features checkpoint-blocking-diagnostics --example download_baseline -- --test-threads=1 > /tmp/rb-blocking-diagnostic-tests-final.log 2>&1
CARGO_TARGET_DIR=/tmp/rb-checkpoint-blocking-target RUSTFLAGS='--cfg tokio_unstable' cargo clippy --release --locked --offline --features checkpoint-blocking-diagnostics --all-targets -- -D warnings > /tmp/rb-blocking-diagnostic-clippy.log 2>&1
cargo build --release --locked --offline --example download_baseline > /tmp/rb-blocking-normal-build.log 2>&1
cp target/release/examples/download_baseline /tmp/rb-blocking-normal-binary
CARGO_TARGET_DIR=/tmp/rb-checkpoint-blocking-target RUSTFLAGS='--cfg tokio_unstable' cargo build --release --locked --offline --features checkpoint-blocking-diagnostics --example download_baseline > /tmp/rb-blocking-diagnostic-build.log 2>&1
cp /tmp/rb-checkpoint-blocking-target/release/examples/download_baseline /tmp/rb-blocking-diagnostic-binary
cargo build --release --locked --offline --features checkpoint-blocking-diagnostics --example download_baseline > /tmp/rb-blocking-no-cfg-build.log 2>&1
cp target/release/examples/download_baseline /tmp/rb-blocking-no-cfg-binary
