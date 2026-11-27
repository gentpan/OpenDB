# Third-party notices

OpenDB's own code is MIT licensed. Vendored code retains its original licensing:

- `vendor/sqlparser`: Apache License 2.0. See [LICENSE](vendor/sqlparser/LICENSE.TXT) and [NOTICE](vendor/sqlparser/NOTICE.TXT), from the Apache DataFusion sqlparser-rs project.
- `vendor/log`: MIT OR Apache-2.0. See [LICENSE-MIT](vendor/log/LICENSE-MIT) and [LICENSE-APACHE](vendor/log/LICENSE-APACHE), from the Rust log project.
- `vendor/lz4_flex`: MIT. See [LICENSE](vendor/lz4_flex/LICENSE). Fixed official PSeitz/lz4_flex Git tree with safe, checked block encoding/decoding; [provenance](vendor/lz4_flex/provenance.json) records original file hashes and the adapted offline manifest.
- `bindings/node/vendor/napi-sys`: MIT. See [LICENSE](bindings/node/vendor/napi-sys/LICENSE). The official napi-rs low-level Node-API binding, fixed by [original Git blob hashes](bindings/node/vendor/provenance.json); the Unix offline profile uses direct Node symbols.

Original source inventories and build-profile adaptations are described in [vendor/README.md](vendor/README.md).
