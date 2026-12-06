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
| 32 | 8 | Feature Flags：bit0=Catalog存在，bit1(0x2)=CAT3 revision/分析快照，bit2(0x4)=CMD2 LZ4列段，bit3(0x8)=CAT4追加覆盖边界，bit4(0x10)=CAT5更新覆盖，bit5(0x20)=SQL托管结构/约束，bit6(0x40)=SQL物理二级索引，bit7(0x80)=溢出记录，bit8(0x100)=compact singleton SQL index prefixes，bit9(0x200)=CAT6事务插入游标，bit10(0x400)=分析层/Freelist，bit11(0x800)=页级ChaCha20-Poly1305静态加密；未知位拒绝 |
| 40 | 8 | Catalog Root：0 或已分配页 ID |
| 48 | 16 | 非加密库保留全 0；启用 `FEATURE_ENCRYPTED (0x800)` 时存放 16-byte `key_check`（HMAC-SHA256 密钥校验指纹） |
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
复用已删除槽时 generation+1，达到 u32::MAX 后不再复用该槽。单个槽最大4020 bytes；更大逻辑记录使用下文溢出引用。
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

WAL02是独立日志格式，不修改主文件v1的页面布局。累计日志上限已扩展至 512 MiB（单笔超过 4096 页时自动采用 `BufWriter` 流式编码以保持有界工作内存）；默认下一笔提交将超过 4 MiB 时先检查点，允许单笔超过软阈值。检查点完整同步并截断/同步日志后才复用；UUID与递增generation将各次流区分开，不复用未同步清理的尾部。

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

## SQL schema required feature (0x20)

The native SQL metadata table, logical table creation/alteration and the required feature bit are committed together in the ordinary WAL. The feature is monotonic; older readers reject the file. Existing files do not acquire it until an explicit SQL-managed schema operation. Page sizes, CRCs, WAL framing and sync policy remain unchanged. SQL-rule definitions and sequence watermarks are ordinary typed native rows validated against the physical catalog on open/check. They are copied by native backup. Public typed row/raw-page writes are disabled in this mode; SQL applies checks and unique/FK rules before native mutations. ADD COLUMN currently rejects tables with any existing column segments to avoid reinterpreting historical column widths.


## SQL physical index required feature (0x40)

`__opendb_sql_indexes` stores id/name/definition/table_name/buckets/prefixes/entries in normal typed native rows. Each index has native bucket, prefix and entry tables. Full canonical prefix bytes are checked after hashing; collisions never establish equality. Prefix descriptors own an i64 B+Tree for integer final keys, or key zero for full-tuple equality. Duplicate leaf values link native entries containing canonical full key, target RecordId and next RecordId. RecordId is 14 little-endian bytes (page u64, slot u16, generation u32); an empty BLOB denotes no pointer. Creation, row maintenance, rebuild and the required feature bit use the same WAL transaction. Old rebuilt physical tables remain allocated and structurally checked; no reclamation/compaction claim.

## Overflow logical records (kind 12, required feature 0x80)

The heap slot contains `OVR1` + owner table u64 + total length u64 + first page u64 + full record CRC32C u32: 32 bytes. Logical bytes are limited to 8 MiB. Literal low-level bytes starting with OVR1 are also stored via a chain to escape the marker. Typed records continue to use ROW1 after dereferencing.

Each kind-12 page payload is `OVP1` + owner table u64 + first-page identity u64 + next page u64 + up to 4036 chunk bytes. Last next is zero; intermediate chunks are full. Readers verify owner, identity, exact length/termination, cycles and the complete logical-record CRC, in addition to normal physical-page validation. Active chains are traversed by integrity checks. Replaced/deleted chains remain allocated; page reuse/compaction is not implemented. Heap batches stop around one MiB of logical bytes (a single larger valid record can exceed that target). Tables, overflow pages and feature publication retain normal WAL and full-sync durability.

## Compact singleton SQL index prefixes (required feature 0x100)

The prefix descriptor's signed tree field uses 0 for an empty prefix, positive
values for existing B+Tree anchors and negative values for an inline single
entry pointer. Bit 63 marks the pointer, followed by 32 page bits, 8 slot bits
and 23 generation bits. A second distinct integer key promotes the prefix to
a normal B+Tree. IDs that cannot be packed use an ordinary B+Tree. The required
feature bit is committed atomically with inline descriptors, so older readers
reject these files. WAL, CRC, page format and fsync boundaries are unchanged.

## CAT6 插入游标封装

CAT6 要求必需功能位 0x200。原目录的 next/table ID/heap root 三个 u64 字段保持位置；其后新增 inner_version(u8，ASCII 3/4/5) 与 append_hint(u64，至少2且在文件页范围内)，剩余字段沿用声明的 CAT3/4/5 格式。提示页须为同表的、CRC 与规范布局有效的 Heap 页；完整检查验证 Heap 链可达性。提示随正常目录页在同一事务提交，没有独立侧车文件；它不改变分析快照边界。新文件和带提示的修改使用 CAT6，无提示时可继续写旧目录，功能位一旦提交不清除。旧读取器根据未知必需位拒绝打开，不可直接降级。WAL、页 CRC、同步与事务容量限制不变。

## 页级 ChaCha20-Poly1305 静态加密（required feature 0x800）

启用静态加密时，Superblock 设置单调不可清除的功能位 `FEATURE_ENCRYPTED = 2048 (0x800)`，并在 `bytes[48..64]` 写入 16 字节 `key_check`；未加密文件保留 `bytes[48..64] == [0; 16]`，磁盘二进制布局 100% 不变且保持原有 `mmap` 只读路径。

- **密钥派生与擦除**：纯 safe Rust 实现 FIPS 180-4 SHA-256、RFC 2104 HMAC-SHA256、RFC 2898 PBKDF2-HMAC-SHA256 与 RFC 8439 ChaCha20-Poly1305 AEAD。口令模式以 16-byte DB UUID 为盐执行 100,000 次 PBKDF2-HMAC-SHA256；256-bit `Raw` 密钥经 `HMAC-SHA256(raw, b"opendb-raw-master-v1" || uuid)` 绑定主密钥。密钥材料在 `Drop` 时覆写清零并 redacted `Debug`。
- **4096 字节加密页布局**：保持 `MAX_PAYLOAD = 4064` 不变，每页格式为 `[nonce (12B)][enc_meta (4B: kind u16 || payload_len u16)][poly1305_tag (16B)][enc_body (4064B)]`。
- **绑定防跨库/跨页替换 AAD**：32 字节 AAD 固定为 `b"ODBE0001" || db_uuid(16B) || page_id_le(8B)`，任意比特篡改、跨库移植或页号互换均在解密/校验阶段即拒绝并返回 `Error::Corrupt`。WAL02 与原位加密备份继续使用同一 `PageCipher` 加密保护每帧页面镜像。
