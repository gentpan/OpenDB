# Append-only 行列增量融合

状态：**第七轮已实现追加融合，更新覆盖仍未实现**。CAT4精确布局及当前协议以[行列快照文档](hybrid-snapshots.md)为准；本文件保留下列设计背景，未落实的枚举及接口名称不可当作现有API。
当前实现以完整Heap为权威，CAT4有效前缀后成功INSERT只追加新槽，Source合并列前缀与Heap尾部。UPDATE/DELETE与公共raw-write使前缀失效。
限定单连接独占事务视图，保留WAL02、CSP1、CMD1/CMD2，不引入并发版本协议。

## 目标与不变量

完整列快照发布后，成功 INSERT 保持旧 Heap 前缀不变，并只在物理尾部增加槽或新页。
查询输入为“列快照覆盖的前缀 + 严格位于覆盖边界之后的 Heap 活记录”，两部分不重不漏。
Heap 始终保留完整权威数据；刷新快照仍扫描完整 Heap，不删除已转换记录。
UPDATE、DELETE 或公共原始页写入使相关快照失效；最保守的 raw-write 策略使所有表快照失效。
对尾部行的 UPDATE/DELETE 也先使用这一保守规则。

## 最小元数据与 CAT4

| 字段 | 设计 |
| --- | --- |
| 当前 revision | 沿用 Table.revision |
| snapshot root/base revision | 沿用 PublishedSnapshot.root/revision；CSP1 的 revision 仍是 base revision |
| Coverage 状态 | LegacyFull、AppendPrefix、Invalid；未知值拒绝 |
| 覆盖边界页 | u64，刷新扫描完成时的实际 Heap 尾页 |
| 覆盖边界槽 | u16，当时的 slot_count，排他边界，包含删除槽 |
| Reserved | 固定为零，持久化布局明确长度与字节序 |
| 前缀活行数 | 可取 CSP1 total_rows，无须重复保存 |

CAT4实际编码不使用下表的Coverage枚举：有boundary为追加前缀，没有boundary沿用旧完整快照的revision规则。固定布局为CAT3 snapshot字段之后追加page(u64)、slot(u16)、reserved(u16=0)，再跟Schema；magic为CAT4且必须有snapshot。没有直接持久化Rust对象布局。
AppendPrefix 要求 base revision 不大于当前 revision；有效期间每个成功 INSERT 恰好增加一次 revision，
因此两者之差可用于核对尾部活行数。Catalog 的 record_mutation 默认失效，
新增受限的 record_append 才能保留 AppendPrefix，避免未来写路径误保留快照。

CAT1/2/3 继续读取。旧快照默认 LegacyFull，仅 revision 相等时有效；缺少边界时不能默认从 Heap root/slot 0 拼接。
首次 INSERT 可以使旧快照失效，显式刷新后再得到 AppendPrefix。
CAT4 发布应原子设置 required feature 0x8，功能位单调；旧引擎必须在打开/恢复前拒绝未知能力。
Storage/WAL 的允许位及未知位测试须随实现升级，本草案不改变当前格式能力。

## Heap 与 tail hint

现有 insert_with_hint 会复用删除槽，也会退回从 root 寻找空位，不能用于有效 AppendPrefix。
必须新增 append-only 路径：只向真正尾页追加新槽，放不下时链接新尾页，绝不回收覆盖区内旧槽。
RecordId 的 page/slot/generation 保持稳定；页面重编码可以移动值字节，但不能移动既有逻辑槽。

tail hint 仅是可丢弃的性能提示，必须重新验证所有权与 next == 0。
提示缺失或不再指向尾页时，从持久化边界沿后继链找到实际尾页，不能回退普通 insert。
边界来自完整 HeapCursor 的物理结束位置，不能从最后活 RecordId 或当前 hint 推导。
历史删除、完全空的尾页和空表都必须保留真实结束位置。

新增 cursor_after(boundary) 与 cursor_prefix(boundary)。现有 HeapCursor 首次加载页会重置 slot 为零，
实现起始槽时必须避开这个陷阱。边界槽允许等于该页 slot_count，随后继续后继页；空 CSP1 必须继续 tail，不能提前 EOF。

## 事务、原始页与恢复

边界、状态、revision 和提示必须属于可回滚的 Catalog/Pending/Changes。
Heap 新行、旧尾页链接、PK、Catalog 和必需功能位同批 WAL 发布。
多行 SQL 后续行失败、重复主键、空间不足或 revision 溢出均恢复语句前状态；整个事务回滚恢复原快照与提示。
刷新后再 INSERT、事务内查询自身增量、刷新失败及新尾页分配失败都遵循现有语句 savepoint。

**原始页漏洞已在第七轮处理。** 原先Database::write_page只清heap_hints，
不会持久化失效快照，存在修改 Heap 后仍读取旧列快照的风险。
失效应放在公共 raw-write 边界，不能放入内部 View::write_page，否则正常 INSERT 的内部写页也会失效。
原始 Catalog 写入还有覆盖风险：先写失效标记，再写用户提供的 Catalog 页，可能将标记覆盖，重开后复活旧快照。
实现必须限制这类写入，或在暂存 raw write 后重新加载、验证、失效并重编码 Catalog，同时更新内存 Catalog。
仅修改内存标记不足以保证恢复后正确；任何拒绝均须保持语句原子性。
实际实现禁止公共raw Catalog写入及覆盖当前Catalog页；其他raw-write在同一语句保存点中清提示/解码缓存、去除边界并递增相关表revision。保留旧snapshot引用，使check/backup继续验证其结构。

## 水位验证与 check

检查边界页范围、所有权、页类型、槽号、reserved 和 revision 关系；拒绝环、截断及不可达边界。
合法页号和槽号不足以证明水位正确：指向早期页会重复，指向后期位置会漏行。
若要求查询开始前拒绝语义损坏，应在重开验证有效 CAT4 时检查从 Heap root 到边界的可达性，
并核对前缀活行数等于 CSP1 total_rows；可同时核对尾部活行数等于 revision 差。
该方案有打开时扫描成本。若完整验证只放入 check，必须明确普通查询仅做局部检查，不能宣称已排除所有损坏水位。

check 对有效 AppendPrefix 使用受边界限制的 Heap cursor，逐行比较 ROW1 编码，保留 NaN/正负零位语义。
CSP1 结束时前缀 cursor 必须恰好 EOF，不能要求整个 Heap EOF；尾部及完整索引仍由现有 Heap/PK 检查覆盖。
LegacyFull 保持全量比较，Invalid 只验证旧快照结构和类型。发现损坏返回错误，不静默改走 Heap 掩盖问题。

## 查询入口与分工

| 模块 | 下一阶段改动 |
| --- | --- |
| opendb-row | 物理结束位置、append-only 插入、prefix/tail cursor |
| opendb-catalog | CAT4、Coverage、默认失效与 record_append |
| Core/hybrid/transaction | 原子发布边界、raw-write 防护、回滚与 feature 0x8 |
| Planner/Source | 统一可用性判断及 ColumnsThenTail 输入状态机 |
| Check/recovery tests | 前缀比较、水位验证、恢复与兼容测试 |

普通查询、流式查询、aggregate_table、排序与聚合溢写共享同一个融合 Source。
先输出列批次，再输出 tail 批次；过滤、LIMIT/OFFSET 和同一个聚合器处理完整输入。
不能分别求 COUNT DISTINCT/GROUP BY 最终结果再拼接，否则跨前缀与尾部的相同值会计算错误。
PreparedStatement 保持每次执行绑定当前 Catalog，QueryStream 继续独占借用连接，保证批次间视图稳定。

当前 Planner 让 Empty/精确PK点查、双边有界且候选键不超过1024的窄范围优先；有效快照仍覆盖其他PK range。
下一阶段必须明确是保留这一策略还是让 range 也优先，并对两部分中的主键点查、范围、过滤和聚合交叉核对。

## 验收与后续边界

至少覆盖：空表、全删空表、删除槽在边界之前、同页多次追加、跨新页、重开后无 hint、
显式事务和多行语句失败回滚、刷新后继续写、前缀/尾部 UPDATE/DELETE 失效、raw Heap/Catalog 写入、
损坏页号/槽号/归属/计数/链表、LegacyFull、PK 路径、跨两部分 DISTINCT/聚合、流式停止与取消，
以及各 WAL 写入边界下功能位、Catalog、尾链和索引同批恢复。

旧快照和列段继续保留；页回收、记录搬移与页 ID 复用均未设计，不得据此复用覆盖区。
未来 GC、Compaction、多写者或 MVCC 会改变证明前提，必须另行设计版本可见性与安全回收协议。
