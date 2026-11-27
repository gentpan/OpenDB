# OpenDB 独立数据库内核技术基线

版本 v1.0 · 2026-11-11 · Rust 技术路线。本文记录目标设计，README 与 roadmap 记录实现状态。

OpenDB 定位：开源、嵌入式、单文件优先、行列混合 HTAP 数据库，自主实现内核。
借鉴 SQLite 的嵌入体验和 DuckDB 的分析执行思路，不封装这两个引擎。
通用 SQL 优先，Plost 作为实际负载，不设计项目专有查询语言。

## 正式技术栈

| 层级 | 目标技术 |
| --- | --- |
| 核心 / 构建 | Rust Stable、Edition 2024 / Cargo Workspace |
| 接口 | Rust API + C ABI |
| SQL 解析 | sqlparser-rs |
| 绑定 / 规划 / 优化 | 自研 Binder、Planner，先规则后代价优化 |
| 执行 | 自研向量化执行器，初始批次测试 1024 / 2048 行 |
| 行存 | Slotted Page + Heap |
| 列存 | Column Segment、统计信息、增量更新记录 |
| 索引 | B+Tree |
| 事务 | 单写者起步，WAL，然后 MVCC 快照隔离 |
| 压缩 / 校验 | LZ4 / Zstd / CRC32C |
| Node.js / Python | napi-rs / PyO3 |
| Go / Swift / Android | C ABI + cgo / C ABI / JNI |
| CLI | 目标采用 clap；当前使用标准库解析文件管理与单条 SQL 命令 |
| 验证 | cargo test、proptest、cargo-fuzz、Criterion，后面三项待接入 |

持久化格式与 Rust 对象布局解耦，禁止直接写入含指针的对象。
所有字段明确长度、字节序、版本和校验范围；内存对象可以自由重构，磁盘格式需单独评审。

## 模块与依赖

当前公共 API 组合 Catalog、Row、Index、Storage；Storage 依赖 WAL 编码与 Common。Catalog/Index/Row 通过 PageStore 接口访问页面，公共 API 使用事务修改集实现该接口。
已建立十三个实际 crate，包括 SQL 文本适配、Column、Executor、Planner 基础与实验 FFI；代价优化模块后续加入。
只为已有实现建立 crate，避免把空壳模块误当已交付功能。

| 优先级 | 后续 crate | 职责 |
| --- | --- | --- |
| P0 | opendb-storage | 页面、分配、Buffer Pool，后续增加空闲空间回收 |
| P0 | opendb-wal | 日志、检查点、恢复 |
| P0 | opendb-row | Slotted Page、Heap、记录编码 |
| P0 | opendb-catalog | 表与 Schema、事务化元数据 |
| P0 | opendb-txn | 事务、锁、版本可见性 |
| P1 | opendb-sql、opendb-planner | SQL 解析、绑定、逻辑与物理计划 |
| P1 | opendb-index | 主键与范围查询 |
| P2 | opendb-column、opendb-executor | 列段、压缩、向量化执行 |
| P2 | HTAP Coordinator（归属后续确定） | 行列转换、持久化清单、统一快照 |
| P3 | opendb-optimizer | 统计信息与代价模型 |
| 接口 | opendb-ffi | 不透明句柄、错误码、显式释放 |

## HTAP 设计约束

逻辑表使用稳定行 ID；事务快照统一过滤行存、列存和增量变更。
新数据进入行存，后台按批次生成列段。转换清单持久化后原子发布，查询不能同时计入两份数据。
列存上的 UPDATE/DELETE 先产生带版本的增量记录，Compaction 合并，旧版本必须等待活跃快照释放后回收。
M5 前必须明确：转换状态机、发布点、崩溃恢复、重复去除及垃圾回收协议。

| 字段特征 | 候选编码 |
| --- | --- |
| 连续整数 | Delta |
| 重复字符串 | Dictionary |
| 布尔 | Bit Packing |
| 时间戳 | Delta / Frame of Reference |
| NULL | Validity Bitmap，表达有效性，不保证稀疏压缩收益 |
| 通用块 | LZ4 / Zstd，保留未压缩选项 |

向量化执行必须有内存预算与取消机制。大排序和 Hash Aggregation 必须提供磁盘溢写后，才能宣称支持超过内存规模的数据分析。

## 平台与嵌入

Linux x86-64、macOS ARM64 优先，随后 Windows x86-64，移动端在核心稳定后进入。
Rust API 与 C ABI v0 子集已有实现；C ABI 稳定后优先 Node.js，再 Python、Go、Swift 与 Android。
SDK 目标是直接访问数据库文件，不要求常驻服务器。

## 排除范围

v0.1 不做分布式、分片、复制、PostgreSQL 协议、完整 SQL、全文搜索、GIS、多进程并发写入、自研 Parser 或 Web 后台。
HTAP、事务可靠性和跨语言接口按阶段验收，不预先承诺优于成熟数据库的性能。
