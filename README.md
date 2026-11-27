# OpenDB

OpenDB 是一个用 Rust 编写的开源嵌入式 SQL 数据库。应用在自己的进程里打开本地数据库文件，可用行存做读写，并为报表显式建立列快照。项目自有代码采用 [MIT 许可证](LICENSE)。

OpenDB is an MIT-licensed embedded SQL database written in Rust, with local transactional storage and explicit column snapshots for analytics.

**当前版本 `0.1.0-alpha.1` 为开发者预览版。** 适合本地工具、分析原型和有备份的试用数据。每个文件同一时间由一个句柄打开。SQL、文件格式和 API 的稳定承诺将在后续版本确定。

## 快速上手

从源码目录离线安装。需要 Rust 1.89 或更新版本。

```sh
cargo install --path crates/opendb-cli --locked --offline
opendb --version
opendb --help
```

使用预编译包时，从解包后的目录运行 `./bin/opendb`。以下以 `opendb` 已加入 PATH 为例。

```sh
opendb create demo.odb
opendb sql demo.odb 'CREATE TABLE visits(id BIGINT PRIMARY KEY, page TEXT NOT NULL)'
opendb sql demo.odb "INSERT INTO visits VALUES(1,'/home'),(2,'/home'),(3,'/docs')"
opendb sql demo.odb 'SELECT page, COUNT(*) AS views FROM visits GROUP BY page ORDER BY page'
opendb check demo.odb
opendb backup demo.odb demo-backup.odb
```

报表输出为 JSON。

```json
{"columns":["page","views"],"rows":[["/docs",1],["/home",2]],"affected_rows":0}
```

`sql` 每次执行一条语句，也可用 `-` 从标准输入读取。`stream` 分批输出 SELECT 结果，格式为 NDJSON。`create` 和 `backup` 会拒绝覆盖已有目标。

## 嵌入应用

- **Rust** 在应用的 Cargo 清单中把本项目的 `crates/opendb` 作为路径依赖，使用 `Database`、绑定参数和显式事务。 [Rust API](docs/api-spec.md)
- **C** 二进制包包含 `include/opendb.h` 和本机共享库，可用附带的 C11 示例验证链接。 [C API](docs/c-abi.md)
- **Node.js** SDK 使用 Node-API，从源码编译本机模块。需要 Node.js 22 或更新版本。 [Node.js SDK](bindings/node/README.md)

Rust 示例展示如何执行写入并发布列快照。

```rust,no_run
use opendb::{Database, Result, Value};

fn main() -> Result<()> {
    let mut db = Database::create("example.odb")?;
    db.execute("CREATE TABLE users(id BIGINT PRIMARY KEY, name TEXT)", &[])?;
    db.execute("BEGIN", &[])?;
    db.execute(
        "INSERT INTO users VALUES (?, ?)",
        &[Value::Integer(1), Value::Text("Peter".into())],
    )?;
    db.execute("COMMIT", &[])?;
    db.refresh_column_snapshot("users")?;
    let result = db.execute("SELECT name FROM users WHERE id = ?", &[Value::Integer(1)])?;
    assert_eq!(result.rows[0][0], Value::Text("Peter".into()));
    db.close()
}
```

## 试用前了解

- OpenDB 使用自己的数据库格式。SQL 支持范围见 [SQL 文档](docs/sql-spec.md)。
- 提交通过 WAL 持久化。正常关闭会检查点并清除 WAL。进程异常退出后，应同时保留数据库和 WAL，重开会恢复已提交的数据。 [事务与恢复](docs/transactions.md)
- 列快照固定在发布时的水位。受支持的追加和有界主键更新会通过增量合并可见，其他写入可能让查询回到行存。列快照由应用显式刷新。 [列快照](docs/hybrid-snapshots.md)
- 完整性检查和一致性备份适合试用期间验证数据。升级预览版前先创建备份，并用副本验证。 [备份](docs/backup.md)

## 开发与发布

```sh
cargo test --workspace --locked --offline
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked --offline -- -D warnings
```

OpenDB 将固定版本的依赖源码随项目提供。 [第三方许可证](THIRD_PARTY_NOTICES.md) · [依赖来源](vendor/README.md) · [磁盘格式](docs/storage-format.md) · [版本说明](CHANGELOG.md) · [发布流程](RELEASING.md)
