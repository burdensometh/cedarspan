#!/bin/sh
set -eu
cargo test --locked --offline -- --test-threads=1
cargo build --locked --offline --release
python3 -B scripts/blackbox.py --bin target/release/cedarspan
python3 -B scripts/repair_check.py --bin target/release/cedarspan
