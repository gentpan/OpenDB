# OpenDB offline LZ4 source

This directory contains original official `PSeitz/lz4_flex` source from GitHub
tree `0c027fd21e7e3545c5b409f11699ac0c6a680111`, retrieved on 2026-11-11.
The upstream manifest declares version `0.14.0`; this is a pinned GitHub tree
snapshot, not a verified crates.io release archive. `provenance.json` records
every original file's Git blob SHA-1 and byte length. Rust sources, README,
LICENSE, SECURITY.md, and `Cargo.toml.upstream` are unchanged upstream bytes.

The replacement Cargo.toml selects only the standard-library LZ4 block API,
with `safe-encode`, `safe-decode`, and `checked-decode`. It has no third-party
runtime dependencies. Frame support (which requires twox-hash), upstream
development dependencies, benches, and upstream test/doc-test targets are
excluded from this offline build. Inactive frame sources are retained to keep
the source inventory complete. `nightly` is unused.

OpenDB calls `block::compress` and bounded `block::decompress_into`; the stored
bytes use standard raw LZ4 block format. OpenDB's CMD2 metadata carries length,
version, codec, and CRC32C instead of LZ4 frame headers. Its column tests cover
round trips, a separately constructed standard block, malformed blocks, output
limits, checksums, page chains, legacy compatibility, and compression benefit.
The upstream test suite has not been run or represented as passing.

Run `python3 tests/compatibility/check_lz4_vendor.py` from the project root to
verify original bytes and the offline feature selection. The original MIT
license is in LICENSE.
