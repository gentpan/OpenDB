# OpenDB 预览版发布流程

把项目的公开源码放在 GitHub 仓库中。每个版本配一个 Git 标签、版本说明、源码包和已验证平台的二进制包。用户通过 Releases 下载，通过仓库 Issues 报告问题。

## 在本地构建候选版本

安装 Rust 1.89 或更新版本、Python 3 和系统 C 工具链。在源码根目录执行：

```sh
cargo test --workspace --locked --offline
cargo build --release --locked --offline -p opendb-cli -p opendb-ffi
python3 tests/cli/check_cli.py target/release/opendb
python3 tests/ffi/check_c_abi.py release
python3 tools/package_source.py
python3 tools/package_binary.py
```

产物位于 `dist/`。脚本从工作区读取版本号，并为每份 ZIP 生成 `.sha256`。源码包保留构建、文档、测试、指定的兼容性夹具与第三方依赖。公开仓库以解包后的源码树为基础，工作区的数据库、编译目录和历史基准结果留在本地。

二进制 ZIP 附带 `bin/opendb`、`include/opendb.h`、共享库、许可证和 C 示例。在解包目录用 `shasum -a 256 -c SHA256SUMS` 或 `sha256sum -c SHA256SUMS` 校验内容。

## 在 GitHub 公开预览

1. 在自己有权限的 GitHub 账号或组织下创建公开仓库。将解包后的源码作为仓库内容提交并推送。
2. 用与 Cargo 版本对应的标签，例如 `v0.1.0-alpha.1`。标签触发 **Release packages** 工作流，工作流验证并上传构建产物。macOS Apple Silicon 和 Linux x86-64 的二进制分别在对应平台构建与测试。
3. 检查工作流结果，下载本次的源码包、已通过测试的二进制包及校验文件。
4. 以该标签创建 GitHub Release 草稿，粘贴 [版本说明](CHANGELOG.md)，将 ZIP 和各自的 `.sha256` 上传为附件。标记为 **Pre-release**，核对内容后公开。

GitHub 将源码归档与手动上传的附件一起展示。 [GitHub Releases 文档](https://docs.github.com/en/repositories/releasing-projects-on-github/managing-releases-in-a-repository)
