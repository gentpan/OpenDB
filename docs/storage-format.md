# OpenDB 磁盘格式 v1

文件：`*.odb`，除明确标记的i64值外，格式整数字段为无符号小端。固定页面 4096 bytes，页 ID 对应文件偏移 `id * 4096`。
页 0、1 是双份 superblock；页 2 起是数据页。WAL为独立 `*.odb-wal`，当前写WAL02多提交流，继续恢复WAL01单事务帧。主文件格式仍为v1。
当前锁直接施加在主文件上，没有 `*.odb-lock`。绝不能通过删除或替换文件绕过锁。

## Superblock

每份占一整页，checksum 覆盖前 4092 bytes，存储在最后 4 bytes。

| 偏移 | 长度 | 字段 / 当前约束 |
| --- | --- | --- |
| 0 | 8 | ASCII `OPENDB01` |
| 8 | 4 | Format Version = 1 |
| 12 | 4 | Page Size = 4096 |
| 16 | 16 | OS 熵生成的 UUID v4，按原始 16 bytes 保存 |
| 32 | 8 | Feature Flags：bit0=Catalog存在，bit1(0x2)=CAT3 revision/分析快照，bit2(0x4)=CMD2 LZ4列段，bit3(0x8)=CAT4追加覆盖边界；未知位拒绝 |
| 40 | 8 | Catalog Root：0 或已分配页 ID |
| 48 | 8 | Checkpoint LSN = 0，保留 |
| 56 | 8 | Reserved = 0 |
| 64 | 8 | Generation，创建时0，原始分配/根发布/事务提交递增 |
| 72 | 8 | Page Count，包含两个元数据页，最小 2 |
| 80 | 4012 | Reserved = 0 |
| 4092 | 4 | CRC32C |

创建时两份相同；公共事务同步WAL后发布逻辑头；检查点先同步目标头，再镜像并同步到另一份，之后才清WAL。
检查点也修复另一份元数据。任一头事后校验损坏时，另一份仍含最新 Catalog 根和页数。
打开时先恢复 WAL，再选校验通过的最大 generation；两份同时介质损坏不自动修复。
若两个有效头 UUID 不同，或相同 generation 内容不同，拒绝打开。
checksum 有效但版本、页大小、flags 或保留字段不支持时直接拒绝，不回退旧版本，防止破坏较新格式。
文件长度必须覆盖被选元数据指向的所有页面。元数据之外的尾部不参与查询，可在下一次分配时覆盖。

## 数据页

| 偏移 | 长度 | 字段 |
| --- | --- | --- |
| 0 | 8 | ASCII `ODBPAGE1` |
| 8 | 8 | Page ID，必须与物理位置一致 |
| 16 | 2 | Page Kind，类型分配见下文；底层Storage只验证封装 |
| 18 | 2 | Flags = 0 |
| 20 | 4 | Payload Length，最大 4064 |
| 24 | 4 | Reserved = 0 |
| 28 | 4 | CRC32C，计算时本字段置零，覆盖整页 |
| 32 | 0–4064 | Payload，剩余尾部必须为零 |

CRC32C：反射 Castagnoli 多项式 `0x82f63b78`，初始与最终 XOR `0xffffffff`。
标准测试向量 `123456789 -> e3069283`。CRC 是意外损坏检测，不是防恶意篡改机制。

## 分配发布顺序

1. 写入新空页，执行 `sync_all`。
2. 向非活跃 superblock 写入递增 generation 与 page count。
3. 再次执行 `sync_all`，然后才更新内存中活跃头。

任一步 I/O 写入或同步失败，当前实例拒绝继续操作，需要关闭重开。
新头撕裂时可以回退到旧分配边界，但这不是已提交业务数据的恢复保证。
两个 superblock 都损坏时不尝试重建、不自动初始化。底层原始写没有备份；公共 Database 写由全页 WAL 保护。
当前不是稳定发布格式；未来变更必须升级格式版本并提供显式迁移，不静默解释旧数据。

## ROW1 记录编码

`ROW1` + column_count(u16，最大256)，随后为各值的 type_tag 与数据。
0=NULL（无数据），1=i64（8 bytes），2=Boolean（0/1，1 byte），3=f64（8-byte IEEE bits），
4=TEXT（u32 byte length + UTF-8），5=BLOB（u32 byte length + raw bytes）。
解码拒绝不完整、未知类型、不合法布尔/UTF-8 与额外尾部。

## Heap Slotted Page（kind 1）

Payload 固定 4064 bytes：`HEP1`(4) + table_id(u64) + next_page(u64) + slot_count(u16) + reserved(10)。
头共32 bytes，随后每槽12 bytes：offset(u16)、len(u16)、generation(u32)、state(u8)、reserved(3)。
state 0=删除、1=活记录，代次不能为0。删除槽 offset/len 均为0；有效空记录由 state 区分。
记录从 payload 尾部向前按槽顺序紧密排列；槽目录与数据之间必须为零，拒绝重叠。
复用已删除槽时 generation+1，达到 u32::MAX 后不再复用该槽。单记录最大4020 bytes。
更新/删除通过重打包页面回收空间，不改变其他槽号。链式 Heap 按 table_id 验证所有权，扫描检测环。

## Catalog（kind 2）

每张表一页：`CAT1`(4)、next_catalog(u64)、table_id(u64)、heap_root(u64)、Schema。
旧的含主键页使用 `CAT2`，在 Schema 前增加 primary_column(u16)、index_anchor(u64)。
新写入使用 CAT3：revision、可选主键、可选完整快照，见 hybrid-snapshots.md；兼容读取 CAT1/CAT2。
CAT3 提交原子设置必需功能位0x2，功能位单调，不允许回退。
有效追加快照使用CAT4，在snapshot_root/revision后增加boundary_page(u64)、boundary_slot(u16)、reserved(u16=0)，再编码Schema；与全部相关页同一WAL提交设置能力0x8。旧版必须拒绝该能力。详细的前缀/尾部读取和重开检查见[行列协议](hybrid-snapshots.md)。
Schema：表名(u32长度+UTF-8)、列数(u16)，逐列为列名(u32长度+UTF-8)、type_tag(u8)、nullable(u8，0/1)。
名称1..255 bytes，列1..256，禁止空名称/NUL/重复列；Catalog 拒绝重复表名、ID、Heap 根与循环链。

## B+Tree

Anchor（kind 5）：`BTA1` + root_page(u64)，页 ID 为树的持久化身份。
节点头32 bytes：magic(4)、anchor(u64)、next_leaf(u64)、key_count(u16)、reserved(10)。
Leaf（kind 3，`BTL1`）：逐项 key(i64)、record_page(u64)、slot(u16)、generation(u32)、reserved(u16)，每项24 bytes，最多168项。
Internal（kind 4，`BTI1`）：首 child(u64)，随后 key(i64)+right_child(u64)，最多251键；next_leaf 必须0。
键严格递增，右子树键 >= separator，左子树键 < separator。删除不合并，separator 可以保留合法的旧下界。
检查器验证平衡深度、键范围、唯一子页与叶链和树遍历顺序一致。

## WAL v1

帧固定前缀80 bytes：

| 偏移 | 长度 | 字段 |
| --- | --- | --- |
| 0 | 8 | `ODBWAL01` |
| 8 | 4 | WAL Version=1 |
| 12 | 4 | Image Size=4096 |
| 16 | 16 | Database UUID |
| 32 | 8 | Base Generation |
| 40 | 8 | Target Generation=Base+1 |
| 48 | 8 | Final Page Count |
| 56 | 8 | Catalog Root |
| 64 | 8 | Target Header Slot，0/1 |
| 72 | 4 | Image Count |
| 76 | 4 | Reserved=0 |

接着是目标 superblock 全页镜像4096 bytes、每项 page_id(u64)+page_image(4096 bytes)，
最后 `COMMIT01`(8) 与 CRC32C(4)。CRC 覆盖除自身外的整个帧，包括提交标记。
帧不超过64 MiB。版本、长度、提交标记、CRC 与所有页面验证通过后才允许重放。
协议与失败处理见 transactions.md；列段 kind 6/7 见 column-format.md，完整快照清单 kind 8 见 hybrid-snapshots.md。

## WAL v2多提交流

WAL02是独立日志格式，不修改主文件v1的页面布局。累计日志上限64 MiB；默认下一笔提交将超过4 MiB时先检查点，允许单笔超过软阈值。检查点完整同步并截断/同步日志后才复用；UUID与递增generation将各次流区分开，不复用未同步清理的尾部。

| 流头偏移 | 长度 | 字段 |
| --- | --- | --- |
| 0 | 8 | `ODBWAL02` |
| 8 | 4 | Version=2 |
| 12 | 4 | Image Size=4096 |
| 16 | 4096 | 检查点基线superblock镜像 |
| 4112 | 4 | 前4112 bytes的CRC32C |

流头共4116 bytes，之后逐个追加事务封装：

| 封装偏移 | 长度 | 字段 |
| --- | --- | --- |
| 0 | 8 | `ODBTXN02` |
| 8 | 8 | 内层WAL01帧字节数L |
| 16 | 8 | 按位取反的L |
| 24 | 4 | 前24 bytes的CRC32C |
| 28 | L | 完整WAL01事务帧，包含自身提交标记和CRC |

独立校验长度，防止长度损坏把完整提交误判为可丢弃的半写尾部；完整封装中的不完整内层帧也报错。物理未写完的最后一个封装/帧仅丢弃该事务，前面的完整提交仍恢复。流头不完整时无完整提交可发布；完整头/帧损坏拒绝打开并保留日志。

每个内层帧base generation等于前一完整帧target，首帧base匹配流头基线。UUID一致、page count不缩小、features单调，新增页必须在该事务提供镜像。完整链校验后才检查点，按页合并最新镜像；物理双头须至少一份匹配流的基线或某个已验证提交头，拒绝外库/落后日志及冲突元数据。

WAL02检查点从已验证的物理头中选择代次最高的一份作为恢复依据，先写另一槽。内层帧的逻辑header_slot不能作为检查点首写位置：逻辑槽可在多次提交中反复翻转，物理基线却尚未移动。新头和数据同步后才覆盖保留的物理头；单头损坏或另一头较旧时也保持这一顺序。

旧读取器无法读取非空WAL02，应使用新版恢复并关闭后再交还旧版。旧版对完整新日志的拒绝及不修改文件已有实际CLI测试；新读取器继续接受WAL01。检查点后的主文件v1双向读写互通，不代表跨任意历史版本的完整迁移保证。
