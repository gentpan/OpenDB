# 当前公共 API（开发者预览版）

| 接口 | 行为 |
| --- | --- |
| Database::create(path) | 拒绝覆盖；初始化主文件并独占锁 |
| Database::open(path) | 只打开现有文件；先恢复 WAL，再加载 Catalog |
| execute(sql, parameters) | 单条 SQL：DDL/CRUD/查询/事务；语句原子性与结果元数据 |
| execute_with_options(sql, parameters, QueryOptions) | 同 execute，可指定查询预算 |
| prepare(sql) | 解析/验证语法一次，返回独立PreparedStatement；表/类型在执行时绑定 |
| execute_prepared(statement, parameters) | 重用AST，每次绑定当前Catalog与事务；可跨关闭重开/兼容连接 |
| execute_prepared_with_options(statement, parameters, options) | 同上，可指定查询预算 |
| begin / commit / rollback | 单事务生命周期；不支持嵌套 |
| in_transaction | 是否有未提交修改集 |
| create_table(Schema) | 事务化表结构和 Heap 根创建 |
| create_table_with_primary_key(Schema, column) | 单列 NOT NULL i64 唯一主键 |
| tables | 当前事务可见的表结构 |
| insert(table, &[Value]) | 严格类型/约束验证，返回 RecordId |
| get(table, RecordId) | 按物理 ID 获取，已删除/陈旧槽位返回 None |
| scan(table) | 物化所有行及 RecordId |
| update(table, RecordId, &[Value]) | 保留 ID；同步维护主键，跨页增长暂不支持 |
| delete(table, RecordId) | 同时删除 Heap 记录和主键条目 |
| get_by_key(table, i64) | B+Tree 点查并核对记录键 |
| range_by_key(table, Bound, Bound) | B+Tree 范围检索，物化结果 |
| write_column_segment(table, rows) | 原子创建不可变列段，最多2048行，返回需自行保存的句柄 |
| read_column_segment(table, handle) | 验证页链、编码、Schema，返回 typed ColumnBatch |
| refresh_column_snapshot(table) | 原子创建完整 Heap 的列式副本、清单与 Catalog 发布；写入使其失效 |
| aggregate_table(table, keys, specs, predicate, budget) | 1024行流式批次+记账分组预算；列用编号绑定，列编号接口 |
| plan_query(Query, parameters) | 绑定查询IR并选择Heap/主键点查或范围/当前列快照/空访问路径，不解析SQL文本 |
| query(Query, parameters, QueryOptions) | 投影/分组/排序/分页，返回Schema和结果，超预算失败 |
| query_stream(Query, parameters, StreamOptions) | 只读批次游标；借用当前事务视图，普通扫描按批次预算输出 |
| StreamOptions.spill: Option<SpillOptions> | 可选外部排序与排序式外部聚合；各阶段共享磁盘配额，父目录/fan-in可配置，默认None |
| stream_sql / stream_prepared | 只接受SELECT，直接SQL/预备AST入口；支持协作取消 |
| check / check_with_cancellation(token) | 页面、Heap、Schema、列快照、B+Tree与Heap对应校验；分批核对记录，可协作取消 |
| backup(path) / backup_with_cancellation(path, token) | 校验、检查点后创建已同步的单文件副本；拒绝覆盖和活跃事务，详见backup.md |
| info | 已提交的持久化逻辑元数据，可能仍在WAL；不包括暂存页分配 |
| allocate/read/write_page | 高层原始页面接口，同样参与事务；可破坏表结构，应仅供底层工具 |
| sync | 同步主文件；活跃事务中拒绝，不能代替 commit |
| checkpoint | 应用并同步已提交WAL、镜像双头、清日志并同步目录；活跃事务中拒绝 |
| close(self) | 丢弃未提交事务、检查点、释放句柄；返回关闭错误 |

无显式事务时每个写操作自动提交；有显式事务时每条语句使用保存点，失败保留之前的修改。
Drop 不会隐式提交。提交 I/O 错误可能处于已提交但未确认状态，需要重开确定。
RecordId 包含 page(u64)、slot(u16)、generation(u32)。回滚事务的 ID 不可继续使用。

名称区分大小写，1..255 UTF-8 bytes，禁止 NUL；每表 1..256 列，Schema 必须能装入一页。
类型：Integer(i64)、Boolean、Float(f64)、Text(UTF-8)、Blob、Null。没有隐式类型转换。
当前每条记录包含 ROW1 编码，最大总编码长度 4020 bytes；没有溢出记录页。
`get` 的错误不等于记录不存在：跨表引用、损坏页面等返回错误。

Storage 默认缓存 64 页，可由底层 Storage::create/open 指定容量，0 禁用。
LRU 更新是 O(capacity)，读返回拥有自身 payload 的副本，无自动写回或页面 pin。
底层 Storage 原始写函数不带 WAL；应用应使用 Database。

底层 `HeapCursor::visit_batch(store, limit, callback)` 在回调期间借用编码记录，limit为1..2048；读取或回调失败后游标永久失效，已执行的回调不撤销。原有 `next_batch` 仍返回独立记录副本。SQL全表扫描与列快照刷新使用前者直接构建列批次，主键与范围读取继续核对索引和记录键。

完整性检查不再收集整表记录或全部索引条目。Heap按1024行批次读取，每个主键点查核对RecordId，
再比较索引条目数与Heap记录数；树结构单独校验。这样减少结果集内存，代价是每个主键行多一次树查找。
仍会保留结构遍历的页访问集合和Catalog元数据，不是严格总内存上限。
取消在页访问及行循环之间检查，单次系统IO、解码和分配不会被强制中断；取消保持此前显式事务修改。

独立列段不替代Heap；通过 refresh_column_snapshot 创建的完整表快照自动参与查询，Catalog 持久化段清单，但尚无回收。过滤/聚合详见executor.md。

SQL execute、PreparedStatement、只读结果流与协作取消已提供。初步Node SDK使用官方napi-rs低层napi-sys直接调用内核，提供同步/worker异步与取消，详见 bindings/node/README.md；Python/Go/移动端SDK尚未提供。
实验 C ABI v0 已提供建表、写入、主键读取和事务，见c-abi.md；已有SQL执行与独立结果句柄。C ABI使用不透明句柄、固定宽度类型、错误码、显式释放、线程归属与 panic 边界。
Node已使用napi-rs的napi-sys原生接口，明确BigInt/Number/float参数合同与资源释放；尚未npm发布。后续Python使用PyO3，Go/Swift/JNI使用C ABI。
