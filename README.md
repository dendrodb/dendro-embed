# dendro-embed

`dendro-embed` 是 dendro 作为**嵌入式数据库**的入口（与 `dendro-gateway` 作为 wire/server 入口并列）。

- 纯 Rust 进程内 API：`Connection::{memory, open}`、`Database::{memory, open, connect}`；
- 可选 SQL 后端：`Backend::Sqlite`（SQLite 兼容）或 `Backend::Duckdb`（DuckDB 方言，
  SQLite 超集 + DuckDB 扩展；默认 `Duckdb`）；
- 复用 IR 对齐的 `dendro-parse` Statement AST 与 `dendro-ir` 值/列契约；
  嵌入式运行时随本仓自带（`src/runtime.rs`，纯 Rust，不依赖 `dendro-gateway`）；
- 支持 `execute` / `query` / `stream`（`OutputSink` 逐行）/ `prepare` +
  `execute_prepared`，支持事务；
- 统一元数据：`Database::metadata_snapshot` / `Connection::metadata_snapshot` 返回
  `dendro_ir::meta::MetadataSnapshot`（schema、列类型/可空/默认值/identity、
  PK/UNIQUE 约束与行数统计），`Connection::metadata_catalog` 转为
  `InMemoryMetadataCatalog`，可直接作为 `MetadataProvider` 供校验/改写/优化使用；
- 运行时观测：`Database::observability_snapshot` / `Connection::observability_snapshot`
  返回 `InMemoryObservability`（`ObservabilityProvider` 实现），暴露当前 relation 的
  live/estimated 行数与 `StatsFreshness`、可观测能力与设置，供 `RewriteContext` 的
  改写/自适应优化路径读取；
- 可选 JSON 快照持久化（`Database::open` / `Connection::open` + 每次修改自动落盘，
  也可显式 `flush`）；`snapshot`/`restore` 用于诊断与导入导出；
- 语义 Provider 注入：`Database::set_semantic_provider` / `Connection::set_semantic_provider`
  （及 `clear_semantic_provider`、`semantic_provider`）接受任意
  `dendro_aef::semantic::SemanticProvider`；普通 `query`/`prepare` 在物理表未命中时经
  `dendro_parse::parse_to_ssa` 解析逻辑 Entity/View 并执行改写后的物理 SQL，物理表始终
  优先；事务开始后语义解析固定在事务起始 active 快照（active 切换不影响进行中的事务）；
  `semantic_rewrite_sql` 可查看改写后的物理 SQL；
- 真实 PostgreSQL / MySQL / DuckDB 事务/会话适配器（`postgres_adapter` /
  `mysql_adapter` / `duckdb_adapter`，均在 embed，gateway 保持纯 wire）：
  `PostgresDatabase::{open,new}` + `connect`（链接系统 `libpq`，`PostgresConfig`
  含凭据脱敏与 `lock_timeout_ms`）、`MysqlDatabase::{open,new}` + `connect`
  （运行时动态加载 `libmysqlclient`/`libmariadb`，`MysqlConfig` 凭据脱敏与
  `lock_wait_timeout_secs`）、`DuckdbDatabase::{open,open_with_config,memory,
  memory_with_config}` + `connect`（运行时动态加载 `libduckdb`，`DuckdbConfig`
  支持 threads/memory_limit/preserve_insertion_order）；三个 `*Session` 均具备真实
  独立连接、显式 `begin`/`commit`/`rollback`、语句错误标记 aborted（后续 `25P02`）、
  drop 未提交连接自动回滚、跨线程连接、row lock/lock timeout/乐观写冲突映射 `40001`
  并可在释放/提交后重试、close/reopen 在真实服务器/文件上持久恢复；事务开始固定
  active 语义快照（`transaction_snapshot_id`，active 切换保持 pinned，新连接使用新
  active，历史缺失 fail-closed），`query_semantic_oql`/`query_semantic_odata` 经
  `dendro-parse`→`dendro-ir` emit canonical SQL 执行，物理表缺失时语义重写且物理表
  始终优先；PG 使用内部 probe savepoint 避免 abort-on-error 破坏事务内语义 fallback，
  DuckDB 因引擎无 `SAVEPOINT` 语句而显式 fail-closed `0A000`（不模拟/不降级）并在
  事务内预检顶层物理 relation 避免误中止事务；PG 真实测试使用临时 trust-auth
  cluster，MySQL 真实测试经 `DENDRO_MYSQL_TEST_*` 环境变量门控（不提交凭据），
  DuckDB 通过 `DENDRO_DUCKDB_LIBRARY` 或标准库名动态解析；详见
  `spec/native-adapters.allium`、`tests/postgres_adapter.rs`、
  `tests/mysql_adapter.rs`、`tests/duckdb_adapter.rs`；
- 真实 SQLite 事务/会话适配器（`SqliteDatabase` / `SqliteSession`，链接系统
  `libsqlite3`）：`SqliteDatabase::{open,memory}` / `connect` 管理真实连接，
  `begin`（`BEGIN IMMEDIATE`）/`commit`/`rollback` 与嵌套 `savepoint`/
  `rollback_to_savepoint`/`release_savepoint` 具备真实 SQLite 原子性与锁语义；
  语句错误标记事务 aborted（`txn_status() == b'E'`、后续命令 `25P02`），
  `rollback_to_savepoint` 可恢复事务；`busy_timeout`/并发写锁返回 `40001`，
  支持跨线程连接；提交数据跨 close/reopen 持久化，drop 未提交连接自动回滚；
  事务开始固定当前 active 语义快照（`transaction_snapshot_id`），事务中 active 切换
  不影响运行中事务，新连接/新事务使用新 active，缺失历史快照 fail-closed；
  `query_semantic_oql`/`query_semantic_odata` 经 `dendro-parse` lowering 到
  `dendro-ir` 并 emit canonical SQLite SQL 后执行，`query`/`exec` 先校验 SQL 并在
  物理表缺失时语义重写（物理优先）；`execute_generated_sql` 仅显式执行生成/DDL SQL；
  详见 `spec/sqlite-adapter.allium` 与 `tests/sqlite_adapter.rs`；
- Pinned 记录/聚合版本载体：`PinnedVersionStore` 实现 `RecordVersionCarrier`，作为
  与业务表列无关的 sidecar carrier 随 `DatabaseSnapshot` 持久化（字段
  `pinned_versions`）；`pin_current_snapshot(object_id, record_key)` 以当前 active
  快照 pin `entity:`/`aggregate:` 对象，`record_version`/`unpin_record` 管理；
  `Connection::query_pinned(object_id, record_key, sql)` 按该 pin 的不可变历史快照解析
  结构与绑定，policy 始终取当前 active 快照（当前策略覆盖历史读取），hash 不匹配、
  非 pinned 对象、缺失历史快照或缺失 pin 均 fail-closed；
- Entity/View 统计：`observability_snapshot()` 记录的关系行数/新鲜度在 provider 注入后由
  `dendro-parse` 语义解析读取（含 `main.<table>` 对无 schema 绑定的唯一匹配），用于
  最小代价感知 inner-join 左右输入交换；统计缺失/陈旧/不可用/epoch 不一致或 wildcard/
  outer join 时 fail-closed 保持原计划并保留 `cost.*` provenance；
- 不支持的 SQL 构造显式返回 SQLSTATE `0A000`，不静默降级。

```rust
use dendro_embed::{Backend, Connection};

let mut conn = Connection::memory(Backend::Duckdb).unwrap();
conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)").unwrap();
conn.execute("INSERT INTO t VALUES (1, 'one')").unwrap();
let rs = conn.query("SELECT name FROM t WHERE id = 1").unwrap();
assert_eq!(rs.get_string(0, 0).as_deref(), Some("one"));
```

## 边界

- 纯 Rust `MemorySession` 后端是 dendro 自身的 SQL 方言/运行时（不依赖外部
  libsqlite3/libduckdb）；真实连接适配器全部位于 embed：`SqliteSession`
  （`libsqlite3`）、`PostgresSession`（`libpq`）、`MysqlSession`（动态加载
  `libmysqlclient`/`libmariadb`）与 `DuckdbSession`（动态加载 `libduckdb`）；它们
  均不进入 `dendro-gateway`（gateway 保持纯 wire）；DuckDB 引擎不支持
  `SAVEPOINT`，对应 API 显式返回 `0A000`；
- 参考会话执行器覆盖常规 DDL/DML/查询/事务/预编译与流式输出；CTE、集合运算、
  窗口、QUALIFY 等尚未实现的查询特性显式 `0A000`；
- 持久化为 JSON 快照（原子性/并发/大库性能未按生产存储引擎承诺）；
- 后端名称/规则由 `spec/embed.allium` 校验。
