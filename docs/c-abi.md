# 实验 C ABI v0

实现位置：`crates/opendb-ffi`。声明：`crates/opendb-ffi/include/opendb.h`。
输出动态库、静态库和Rust库。当前提供类型建表/写入/点查，以及 SQL DDL/CRUD/查询/事务和参数执行。SQL 子集限制见 sql-spec.md。
另提供只读流式回调与取消；`examples/c/streaming.c` 验证相关生命周期。Python（`bindings/python`）、Go（`bindings/go`）、Node.js（`bindings/node`）与 C11 示例（含 `arrow.c` 与 `encryption.c`）均已完整实现并接入验证。

## 构建与调用

```sh
cargo build -p opendb-ffi --locked --offline
python3 tests/ffi/check_c_abi.py
cargo build -p opendb-ffi --release --locked --offline
python3 tests/ffi/check_c_abi.py release
```

测试脚本编译`examples/c/basic.c`，链接实际动态库并运行，使用`-std=c11 -Wall -Wextra -Werror`。
macOS输出`libopendb_ffi.dylib`，Linux输出`libopendb_ffi.so`，默认位于`target/debug`或`target/release`。
架构、调用者C类型布局必须与所链接库一致，结构体使用`#[repr(C)]`；不得把它们当作磁盘序列化格式。
当前本地验证平台为macOS ARM64，ABI版本为0，不承诺跨版本二进制兼容。

## 函数范围

| 函数 | 行为 |
| --- | --- |
| odb_create / odb_open | UTF-8路径，不透明数据库句柄，打开时自动恢复WAL |
| odb_create_with_options / odb_open_with_options | 通过 `odb_open_options_t` 配置缓存大小、`busy_timeout_ms`、`passphrase` 或 32-byte `raw_key` 静态加密 |
| odb_close | 丢弃未提交修改并检查点，始终消耗非NULL句柄 |
| odb_begin / odb_commit / odb_rollback | 单事务生命周期 |
| odb_savepoint / odb_release_savepoint / odb_rollback_to_savepoint | 事务内命名保存点创建、释放与局部回滚 |
| odb_checkpoint | 清理已检查点空日志 |
| odb_backup / odb_backup_with_cancellation | 一致性单文件备份，拒绝覆盖/活跃事务，可协作取消 |
| odb_info | ABI/文件版本、页数、目录根、generation和UUID |
| odb_execute_stream_spill / odb_statement_stream_spill | 额外spill配置启用外部排序与排序式聚合；原流式结构体布局不变 |
| odb_execute_stream / odb_statement_stream | SELECT批次回调，可提前停止、协作取消；回调结果仅借用 |
| odb_cancellation_create / cancel / free | 独立取消句柄，cancel可跨线程调用 |
| odb_execute | 单条 SQL、可选参数；返回拥有数据的独立结果句柄 |
| odb_prepare / odb_statement_parameter_count | 解析并保留独立语法句柄，查询参数数目 |
| odb_statement_execute / odb_statement_free | 重复执行时重新绑定当前连接、显式释放语句 |
| odb_result_shape / odb_result_column | 行列数、影响行数、输出列名/类型/可空信息 |
| odb_result_row / odb_result_free | 克隆独立行句柄、释放结果 |
| odb_result_export_arrow / odb_result_export_arrow_stream | 导出 Apache Arrow C Data Interface（`ArrowSchema` + `ArrowArray`）与流式接口（`ArrowArrayStream`） |
| odb_arrow_schema_{new,free} / odb_arrow_array_{new,free} / odb_arrow_stream_{new,free} | 为 FFI 调用方安全分配与释放 Arrow C 结构体外壳 |
| odb_create_table | C列数组，严格类型，可选单列非空整数主键 |
| odb_insert | 值数组，返回RecordId |
| odb_get_by_key | 主键点查，无匹配时成功且输出行句柄为NULL |
| odb_row_len / odb_row_value | 访问独立持有数据的行句柄 |
| odb_row_free | 释放行；不自动随数据库关闭释放 |
| odb_check | 校验并返回已检查的数据页数 |
| odb_error_message | 复制线程局部最近错误，返回包含NUL所需的字节数 |

状态码：0成功，1参数/约束，2 I/O，3已锁，4损坏，5不支持，6捕获的Rust panic，7查询或备份取消。
`odb_info_t.abi_version`当前为0。列和值标签：0=NULL（仅值）、1=i64、2=bool、3=f64、4=UTF-8文本、5=BLOB。
布尔通过integer字段传0或1。文本/BLOB通过data+len传入，可以包含NUL，空buffer允许NULL。

## 所有权与错误约定

- 数据库、结果与行句柄是不透明指针，必须由同一个库版本创建和释放，绝不能复制内部Rust布局。
- 句柄不能并发使用，调用者必须同步。释放后不能再访问、不能重复释放。
- 输入指针、数组、对齐、长度、NUL终止字符串由调用者保证有效；NULL和受限长度会额外校验，但库无法验证任意悬空指针。
- 输入数据只在本次调用期间借用；输出行拥有独立数据，可以活得比数据库久。
- `odb_row_value`返回的文本/BLOB缓冲区只借用，不是NUL终止字符串；在row_free前有效，不可修改或自行free。
- 结果句柄可在数据库关闭后读取；列名 bytes 借用至 result_free，非NUL终止。result_row 克隆的行也可在 result_free 后使用。
- execute/statement_execute 参数count=0允许NULL；SQL为NUL终止UTF-8。物化结果采用默认预算；stream接口另指定批次/预算与回调，见 streaming.md。
- 预备语句句柄不持有数据库；可跨关闭重开使用，也可在数据库释放后独立释放。不能与执行并发free。
- `odb_close`即使返回错误也消耗句柄，调用者随后应设为NULL。NULL close/row_free/result_free是空操作。
- 失败后应立即复制线程局部错误；后续成功调用会清除旧错误。error_message本身不清除错误，支持先查询所需长度。
- 提交I/O失败可能已经提交，需要关闭并重开恢复；业务请求重试要自行处理幂等。

## 备份

`odb_backup(db, path)` 与 `odb_backup_with_cancellation(db, path, token)` 将当前已提交视图保存成独立可重开的文件。
目标及其 `-wal` 必须不存在，父目录必须存在。源句柄不会被消耗，成功后源与备份可分别继续读写。
活跃事务返回 `ODB_INVALID`，保留事务暂存修改，由调用者自行提交或回滚。

取消版本要求非 NULL token；用已有 create/cancel/free 函数组管理，保持 token 存活至备份及并发 cancel 均结束。
取消不撤销源提交，进入原子发布后不再响应晚到的请求。
任何数据库调用都必须独占句柄，不得从该句柄的流式回调调用备份。
返回 `ODB_CANCELLED` 表示本次没有发布目标。
发布后目录同步等 I/O 错误可能留下完整目标，不能把所有失败都解释为目标不存在；详见 backup.md。

## Unsafe与panic边界

其他核心crate继续禁止unsafe；FFI crate单独允许必要的原始指针访问，启用`unsafe_op_in_unsafe_fn=deny`，每处转换必须显式unsafe。
不把Rust结构体、Vec/String或panic作为C协议。函数把常规Rust panic转换为错误码；数据库操作panic后将句柄标记失效，后续只应关闭。
无法恢复硬件故障、进程abort、OOM终止或C调用者的未定义行为，这些不属于catch_unwind范围。

## 已验证

C11客户端实际验证建表、事务提交/回滚、唯一约束、跨句柄锁、错误截断缓冲区、重开、完整性与检查点；真实SQL、参数、语句整体回退、输出列元数据与结果/行独立生命周期。
另验证备份重开/独立写入、拒绝覆盖/活跃事务、取消 token 生命周期、预取消及源句柄继续正常。
文本包含NUL、BLOB包含0/255、f64负零位模式均逐字节核对；输出行在数据库关闭后读取再释放。
Rust单测另验证NULL输入、错误值和panic捕获。此后仍需Miri/内存检测、更多错误路径及完整ABI兼容测试。

`odb_read_snapshot(writer, &reader)` captures an independent committed read-only
handle when no writer transaction is active. It may execute on a separate thread
while the sole writer commits. Close it with `odb_close`; all mutation APIs reject
it. The retention and lifetime limits are documented in transactions.md. This is
an additive ABI symbol; clients requiring it must use a matching library.
