# 事务与持久性

## 已实现：单句柄、单写者、No-steal

`Database::begin` 创建内存修改集与 Catalog 副本；新页只分配逻辑 ID，不修改主文件。
读取依次查询事务内修改集、已提交WAL页索引、主文件，保证读自身写入与读最近已确认提交；外部句柄由 OS 独占锁排除。LockedFile 在关闭及打开/验证失败时显式 unlock；避免并行 fork/exec 暂时继承同一打开文件描述而延迟释放锁。
这是顺序访问模型，没有并发读者，也没有 MVCC 快照隔离。

页面修改集通过 Arc 共享未改页，写入替换为新页对象，避免保存点深拷贝全部payload。
SQL多行语句另包整体保存点。每条写操作在私有保存点中修改页面与 Catalog，成功才替换事务状态。类型、唯一约束或空间错误不会留下半条语句。
没有显式事务时自动提交每个写操作；有显式事务时由调用者 commit/rollback。
回滚或 Drop 丢弃修改集。未提交事务返回的 RecordId 在回滚后失效，不保证未来不会重用同一未提交 ID。
已提交记录删除后使用槽位代次，防止旧 ID 指向复用槽位的新记录。

事务上限 4096 个暂存页面（约 16 MiB payload），不包含 Catalog 副本、保存点、返回结果与 WAL 的额外内存。
超大事务需要拆批；没有长事务溢写。查询 scan/range 当前会物化全结果。

## WAL 提交协议

每笔事务形成一个完整 redo 帧，包含 UUID、base/target generation、最终页数、Catalog 根、目标 superblock 和修改页面全镜像。
内部事务帧沿用WAL01编码，以 COMMIT 标记与 CRC32C 结束；外层WAL02增加带CRC的基线头与独立长度校验的事务封装。累计日志硬上限64 MiB；事务仍受4096暂存页限制。

1. 持有独占主文件锁；若已有日志且下一笔追加将超过4 MiB阈值，先安全检查点。单笔较大事务可超过软阈值，但不能超过硬上限。
2. 创建/打开 `canonical-database-path-wal`，首次写入带CRC的物理基线头。新建日志、打开句柄后的首次提交、检查点删除日志后的首次提交均同步父目录，后续复用持久化目录项及打开的日志句柄。
3. 追加带独立长度校验的完整事务封装和提交标记，执行WAL `sync_all`。
4. 同步成功后更新最新页→WAL偏移索引、逻辑元数据和缓存，然后返回成功；主文件可仍在旧检查点。每笔提交都同步，没有默认关闭同步的模式。

显式checkpoint、close、sync、备份及4 MiB阈值触发检查点。检查点重新读取并验证整个日志链，按页只保留最新镜像；先写数据页和目标superblock并同步，再镜像最新头并同步，最后截断WAL并同步。完整损坏日志在任何主文件写之前拒绝；检查点失败使句柄失效并保留恢复依据。

检查点的首写槽根据有效物理头选择，保留已验证且代次最高的物理头，不能沿用最后一笔事务的逻辑槽。新增回归先复现“唯一有效物理头被半写覆盖”后修复，覆盖另一头损坏/代次较旧与三个头写入切点，各恢复两次。

共享屏障前，设备可能先写入新头、尚未写完数据；完整且已同步的日志链负责恢复，另一份旧头也仍保留。单事务旧格式与多事务新格式均有新头已落盘但数据页完全缺失的回归。提交确认要求WAL持久化；主文件数据和双头的同步在检查点完成。

已实现累积多笔提交和阈值检查点；暂时不使用group commit、后台checkpoint或并发读者。
Generation 是原型提交序号，不宣称已经提供通用 LSN/page LSN；Checkpoint LSN 字段仍为零。
全页重放以连续generation和物理基线/目标头验证保证幂等。单写者No-steal模型中不需要undo；逻辑头已持久化于WAL，不要求每次确认前发布到主文件。

## 恢复

打开主文件并加锁后，在验证最终文件长度和装载 Catalog 前先读取 WAL。
不完整尾部代表尚未发布的事务，可以清除，因为完整日志同步前不会修改主文件。
完整帧必须通过版本、CRC、UUID、base/target generation、页范围、页校验、重复页和新分配页覆盖验证，全部验证后才可写主文件。
WAL02先验证基线头与全部完整事务的CRC、代次连续性、能力位单调、UUID及新页覆盖，再合并最新页镜像重放，然后清空日志。不完整末尾只丢弃该事务，前面的完整提交仍恢复。独立封装长度校验防止损坏长度将完整提交伪装成不完整尾部。完整损坏或跨数据库日志保留原文件并拒绝打开；WAL01仍用原恢复路径。

提交过程中任何 I/O 错误使当前 Storage 句柄失效，拒绝后续读写/同步。必须释放句柄并重开。
错误返回不保证回滚：日志同步后即可能已提交；业务重试必须具备自己的幂等机制。
即使日志同步前崩溃，完整有效帧也可能在恢复时被视为提交；这属于未收到确认的事务状态不确定。

## 文件关闭与边界

创建主文件与 WAL 均同步父目录。`Database::checkpoint` 先镜像当前头并同步，再移除空 WAL 并同步目录；不允许在活跃事务中调用。
`Database::close` 丢弃未提交修改并检查点，正常成功后保留单个主文件。
普通 Drop 释放锁并丢弃未提交事务，可以留下包含已提交数据的非空WAL，必须与主文件一起保留。路径用canonicalize统一符号链接别名；不支持硬链接、外部替换与网络文件系统。旧版拒绝非空WAL02且不修改文件；用新版恢复/正常关闭后，主文件v1可继续互读。

底层 `Storage::write_page/allocate_page/set_catalog_root` 是非事务原语，先检查点未应用日志再原始修改，避免旧WAL覆盖新原始页；保留给底层测试与工具，应用应使用公共Database事务。
CRC 只能检测意外损坏，不能恢复没有有效日志保护的介质损坏，也不能防恶意篡改。
所有耐久性依赖 OS/文件系统/设备正确实现同步；当前没有真实断电测试。

## 已运行的恢复测试

- 11 个阶段子进程终止：日志同步后、页面半写/整页写后、数据页写完尚未同步、元数据半写/整页写后、共享数据/元数据同步后、镜像半写/同步后、清日志前后。
- 每个恢复结果重复重开，核对旧页覆盖与新页分配，验证幂等。
- 8 个阶段模拟 I/O 错误，验证句柄失效及重开后的提交结果。
- 不完整日志清理、完整日志损坏保留拒绝、外库 UUID 拒绝。
- 多提交缓存禁用即时读取/重开、反复覆盖同页、阈值与原始写屏障、损坏早期事务、带有效CRC的非法链/缺页/重复页/未知能力、缓存有效而日志损坏拒绝、最后事务各字节截断保留前缀、32次提交后10个检查点切点和新头先落盘恢复。
- DDL + 1000 行同事务、回滚、错误语句回退、主键与 Heap 对应、正常/未提交进程退出。

这些是基础故障覆盖，不是穷尽所有写入长度、任意 OS 故障、随机长期压力或设备断电的完整验收。

## 后续

增加通用LSN/page LSN、group commit、后台checkpoint、多读单写及MVCC。
明确事务 ID、版本链、提交表、快照与回收水位，文档化隔离异常。
行列使用稳定行 ID 与统一可见性；转换清单原子发布，活跃快照引用的旧版本不能提前回收。

## 真实随机进程终止驱动

`examples/crash_workload.rs`与`tests/recovery/random_crash.py`不依赖预设测试钩子。
子进程每笔事务同时插入事件、写列段、插入提交标记、通过SQL更新汇总值，并维护主键；同事务发布完整分析快照，SQL COMMIT成功后才向父进程发ACK。
父进程在随机延迟后发送SIGKILL，重开两次再核对：

- 每个已ACK事务必须存在。
- 最多允许一个已持久化但尚未ACK的事务。
- 提交标记形成完整连续前缀，不能出现部分事件或漏更新的汇总值。
- 每个事件的主键与内容、每笔事务的列段和完整性检查必须一致。
- 恢复后SQL/IR必须自动选择完整列快照，COUNT须覆盖相同提交前缀。

```sh
cargo build -p opendb --example crash_workload --locked --offline
python3 tests/recovery/random_crash.py --rounds 20 --seed 20261111
```

种子重现的是延迟与批量选择，不保证OS调度或具体写入切点相同。脚本只针对Unix/Linux/macOS。
这扩大了进程故障覆盖，但仍不是真实设备断电或长期压力认证。

## Committed in-process read views

A sole writer may capture up to eight independent read-only views. Each captures
the committed catalog/header and WAL pages, shares the OS lock lease, and retains
old page images before subsequent commits/checkpoints replace them. Reads use
positional I/O, avoiding shared seek offsets. Each view retains at most 256 MiB;
exhaustion invalidates that reader while durable writer commits continue. These
views are distinct from analytical column snapshots and are currently Unix only.
Root close does not release the OS lease until the last view closes. Read-only
backup exports the captured logical header and pages without writer checkpoint.
