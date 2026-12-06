# 固定上游源码与离线构建

为避免当前环境无法访问 crates.io，源码通过官方 GitHub 仓库逐文件取得，按 Git blob SHA-1 和长度校验。
来源及完整文件清单在 `provenance.json`；这是固定源码树快照，不宣称来自已发布的同名 crates.io tarball。

| 包 | 上游声明版本 | 官方仓库 | 固定 Git tree |
| --- | --- | --- | --- |
| sqlparser | 0.64.0 | https://github.com/apache/datafusion-sqlparser-rs | `8a176d98b37b361084c11f1b466fc3746c696594` |
| log | 0.4.35 | https://github.com/rust-lang/log | `75fcb86da1cce3b9476c58c911482ec43ec235f4` |

`src/`、许可证和 NOTICE/README 保留上游原字节；原 Cargo manifest 保存为 `Cargo.toml.upstream`。
用于本项目的 `Cargo.toml` 只保留当前实际编译的运行配置：sqlparser 的 std，log 的最小实现。
未下载上游 optional/dev dependencies；serde、visitor、bigdecimal 和 recursive-protection 不提供。
不应在此配置上任意打开上游可选 feature。两个适配 manifest 的 SHA-256 也由校验脚本固定。

SQL 入口在调用上游 Parser 前限制输入字节、token/关键字/运算符数量与括号层级，Parser 另设递归深度32。
没有用自研 Parser 代替 sqlparser；更新上游时必须更新来源清单并重跑 SQL、故障与兼容性测试。
上游单元测试文件不在运行依赖快照中，本仓库运行的是 OpenDB 集成与差异测试，不冒称运行过上游全套测试。

```sh
python3 tests/compatibility/check_vendor.py
cargo test --workspace --locked --offline
```

列段压缩另固定了官方 lz4_flex 的 Git tree，见 [来源清单](lz4_flex/provenance.json)。
其原始文件与离线安全 block-only 构建由 `python3 tests/compatibility/check_lz4_vendor.py` 独立校验。
当前不提供 LZ4 Frame 或 Zstd；这不改变 sqlparser/log 两个依赖的既有校验清单。

## Registry dependencies for native JSON/time-zone functions

`registry/` contains the Cargo.lock versions of serde_json, chrono, chrono-tz and their dependency graph, copied using `cargo vendor --locked --offline --versioned-dirs vendor/registry`. `registry/inventory.json` records package checksums and license declarations. Their `.cargo-checksum.json` files are retained; Cargo verifies files against those checksums during local-source builds. These are Rust JSON/time-zone libraries, not SQL execution backends.
