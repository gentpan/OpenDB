# Third-party notices

OpenDB's own code is MIT licensed. Vendored code retains its original licensing:

- `vendor/sqlparser`: Apache License 2.0. See [LICENSE](vendor/sqlparser/LICENSE.TXT) and [NOTICE](vendor/sqlparser/NOTICE.TXT), from the Apache DataFusion sqlparser-rs project.
- `vendor/log`: MIT OR Apache-2.0. See [LICENSE-MIT](vendor/log/LICENSE-MIT) and [LICENSE-APACHE](vendor/log/LICENSE-APACHE), from the Rust log project.
- `vendor/lz4_flex`: MIT. See [LICENSE](vendor/lz4_flex/LICENSE). Fixed official PSeitz/lz4_flex Git tree with safe, checked block encoding/decoding; [provenance](vendor/lz4_flex/provenance.json) records original file hashes and the adapted offline manifest.
- `bindings/node/vendor/napi-sys`: MIT. See [LICENSE](bindings/node/vendor/napi-sys/LICENSE). The official napi-rs low-level Node-API binding, fixed by [original Git blob hashes](bindings/node/vendor/provenance.json); the Unix offline profile uses direct Node symbols.

Original source inventories and build-profile adaptations are described in [vendor/README.md](vendor/README.md).

## Native relational SQL dependencies (2026-12-01)

Registry source packages are preserved in `vendor/registry`; [inventory](vendor/registry/inventory.json) records versions, declared licenses, registry package checksums and checksum-manifest hashes. Each package retains its upstream license files. `.cargo/config.toml` selects these local sources for offline builds.

- `autocfg 1.5.1`: Apache-2.0 OR MIT.
- `chrono 0.4.45`: MIT OR Apache-2.0.
- `chrono-tz 0.10.4`: MIT OR Apache-2.0.
- `itoa 1.0.19`: MIT OR Apache-2.0.
- `memchr 2.8.3`: Unlicense OR MIT.
- `num-traits 0.2.19`: MIT OR Apache-2.0.
- `phf 0.12.1`: MIT.
- `phf_shared 0.12.1`: MIT.
- `proc-macro2 1.0.107`: MIT OR Apache-2.0.
- `quote 1.0.47`: MIT OR Apache-2.0.
- `serde 1.0.229`: MIT OR Apache-2.0.
- `serde_core 1.0.229`: MIT OR Apache-2.0.
- `serde_derive 1.0.229`: MIT OR Apache-2.0.
- `serde_json 1.0.154`: MIT OR Apache-2.0.
- `siphasher 1.0.4`: MIT OR Apache-2.0.
- `syn 3.0.10`: MIT OR Apache-2.0.
- `unicode-ident 1.0.27`: (MIT OR Apache-2.0) AND Unicode-3.0.
- `zmij 1.0.23`: MIT.
