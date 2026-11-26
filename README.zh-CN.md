# cloudiful-tasks

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-2024-orange.svg)](https://www.rust-lang.org/)

[English](README.md) | [简体中文](README.zh-CN.md)

基于 PostgreSQL 的持久化任务执行库。

`cloudiful-tasks` 将任务、执行尝试和租约保存在本库拥有的一个 PostgreSQL
schema 中。本库不会自行执行任务：worker 运行时由应用显式启动。

执行语义是**至少一次**。失去租约的 worker 仍可能完成其工作，因此处理函数
必须幂等，副作用必须用执行尝试的 fencing token 做栅栏保护。

## 能力

- 数据模型：命名空间、队列、任务类型、任务与尝试状态、重试策略、进度上报和
  fencing token，
- 显式的 schema 初始化：包含归属标记、版本化的 schema 协议和迁移校验和验证，
- 持久化队列存储：带幂等键的入队、带租约的领取、续租、进度、完成、失败、取消、
  手动重试、按任务的协作式暂停与恢复、自己持有的尝试的释放以及过期租约的恢复，
- 按队列范围删除终态任务、有界的按年龄清理以及可选的终态任务保留运行器，
- 持久化队列策略：可选地限制队列中同时运行的尝试数量，
- worker 运行时：有界并发、租约心跳、协作式取消、过期租约恢复、唤醒通知、
  处理函数拥有的终态结果以及优雅停机。

## 安装

本库未发布到 crates.io，请使用 Git 依赖并固定你验证过的提交：

```toml
[dependencies]
cloudiful-tasks = { git = "https://github.com/cloudiful/tasks", rev = "<COMMIT_SHA>" }
sea-orm = { version = "2.0.4", default-features = false, features = [
    "macros",
    "with-json",
    "with-uuid",
    "with-time",
    "sqlx-postgres",
    "runtime-tokio-rustls",
] }
tokio-util = "0.7"
```

公开 API 接收 `sea_orm::DatabaseConnection`，因此应用负责提供连接及其连接池配置。
时间戳使用 `time::OffsetDateTime`，必须能以 UTC 表示在 `time` 默认的年份范围内
（-9999 至 9999）；不支持超出该范围的 PostgreSQL 值。持久化的可用时间使用
UTC、固定六位小数及 `Z` 后缀，因此同一个请求在不同构建之间保持同一身份。

## 使用

### schema

schema 必须显式创建。打开队列或启动 worker 都不会创建或修改 schema。

```rust
use cloudiful_tasks::{check_schema, migrate};
use sea_orm::Database;

let db = Database::connect("postgresql://user@localhost/tasks").await?;
migrate(&db).await?;
check_schema(&db).await?;
```

`migrate` 是幂等的，并且按数据库串行化：创建缺失的 schema，升级受支持的旧版本。
`check_schema` 只读，分别返回 `SchemaMissing` 或 `OutdatedSchemaVersion`。
两者都拒绝其他库的 schema（`ForeignSchema`）和更新的协议版本
（`UnsupportedSchemaVersion`），不属于本库的 schema 不会被接管或覆盖。未成功完成的
迁移记录属于脏迁移：`check_schema` 返回 `DirtyMigration`，且不会被重试。

schema 协议版本 5 增加了终态清理所需的部分索引。该升级是追加式的，保留所有任务、
尝试、载荷和租约。旧版本的二进制拒绝更新的协议版本，因此发布流程是先停止旧写入方，
用新版本迁移，再启动新写入方。不支持混用协议版本，也不承诺在新版本写入之后回滚。
仍然固定在旧协议的消费者保持旧行为，这次 schema 变更不会升级它们。

### 队列

队列负责一个命名空间和一个队列名中的任务。

```rust
use cloudiful_tasks::{EnqueueRequest, Queue, TaskKind, WorkerConfig};
use serde_json::json;

let queue = Queue::open(db.clone(), "stock", "k8s", &WorkerConfig::default()).await?;
let request = EnqueueRequest::new(TaskKind::new("sync")?, json!({"cluster": "a"})).with_idempotency_key("sync:cluster-a")?;
queue.enqueue(request).await?;

if let Some(claim) = queue.claim("worker-1").await? {
    queue.renew(claim.attempt()).await?;
    queue.complete(claim.attempt(), Some(json!({"ok": true}))).await?;
}
```

- 同一个幂等键配同一个请求返回已有任务，即使任务已经结束；同一个键配不同请求
  返回 `IdempotencyConflict`。没有键的请求总是创建新任务。
- 只有就绪的任务会被领取，先按优先级。领取持有租约并携带全新的 fencing token；
  续租、进度上报、完成和失败都需要对应的尝试、其 token 和未过期的租约，否则
  调用返回 `LeaseLost` 且不做任何修改。
- 过期的尝试被封为 interrupted，其任务在预算允许时重新排队。可重试的失败在
  剩余预算内自动重试；`retry_failed` 用于手动重试已处于 failed 终态的任务。
  先于完成提交的取消优先生效。
- `claim_by_id` 只领取被指定的任务。队列策略通过
  `queue.set_policy(QueuePolicy { max_concurrent_attempts: Some(1) })` 设置，
  对打开同一队列的所有实例生效。

### worker

在调用 `run` 之前不会启动任何工作。

```rust
use async_trait::async_trait;
use cloudiful_tasks::{CancellationToken, HandlerError, Outcome, TaskContext, TaskHandler, TaskKind, Worker, WorkerConfig};
use serde_json::json;

struct Sync;

#[async_trait]
impl TaskHandler for Sync {
    async fn handle(&self, context: TaskContext) -> Result<Outcome, HandlerError> {
        Ok(Outcome::completed(Some(json!({"synced": true}))))
    }
}

let config = WorkerConfig::default();
let queue = Queue::open(db.clone(), "stock", "k8s", &config).await?;
let worker = Worker::builder(queue, config).handler(TaskKind::new("sync")?, Sync)?.build()?;
worker.run(CancellationToken::new()).await?;
```

- 同时运行的处理函数数量受配置限制。worker 为运行中的尝试续租，租约丢失时会
  停止处理函数并阻止其写入。
- 被取消的任务会停止其处理函数；panic 会让任务永久失败，worker 继续运行。任务的
  payload 绝不会被打印。
- `Outcome::ExternallyCompleted` 表示处理函数已经提交了该尝试的终态；worker 校验
  尝试、fencing token 和封存状态之后才跳过自己的终态写入。停机时 worker 停止
  领取、通知处理函数停止并等待宽限期。

### 协作式暂停

暂停按单个任务生效，且独立于任务状态，因此排队中的任务可以在保持 queued 的
同时暂停。

```rust
let paused = queue.request_pause(task_id).await?;
if paused.pause_state() == cloudiful_tasks::TaskPauseState::Pausing {
    // 运行中的尝试会在下一个检查点停靠。
}
queue.resume(task_id).await?;
```

运行中的任务在暂停期间保留租约。处理函数观察 `TaskContext::pause_requested`、
持久化检查点并返回 `Outcome::Paused`，worker 通过 `park_paused` 封存该次尝试。
恢复会把已暂停的任务重新排队，并保留其可用时间、尝试历史和有效失败预算。暂停
一个任务绝不会停止另一个任务。

### 释放自己持有的尝试

调度方可以停止某个 worker，并把该 worker 的任务交还队列，而不必等待租约过期。

```rust
let claim = queue.claim("worker-1").await?.expect("a task");
// 调用方先停止并等待该次尝试的工作结束。
queue.release(claim.attempt(), "worker-1").await?;
```

`release` 把该次尝试封为 `released`，并立即重新排队它的任务，不带退避。该次尝试
在任务历史中保留，释放不消耗任务的失败预算：任务的有效预算是
`attempt_count - paused_attempts - released_attempts`，因此 `max_attempts` 为 1 的
任务在释放之后仍然可以执行一次。

第二个参数是停止该工作的调用方身份。它由应用提供，并与尝试所属的 worker 独立
匹配，因此其他 worker 的尝试永远不会被释放，即使该尝试是从队列中读到的。这个
身份是应用的执行身份，不是认证边界。

释放需要该次尝试、它的 fencing token、未过期的租约和归属身份。错误的归属、过期
的 token、过期的租约以及已被更新的尝试取代的尝试都返回 `LeaseLost` 且不做任何
修改。已经由同一归属方完成的释放是只读的重放：它返回当前任务且不做任何修改，
即使此时任务已经在执行更新的尝试。先于释放提交的取消优先生效，任务以 cancelled
结束；等待协作式暂停的任务在释放后仍然暂停且不可领取。真正的释放会通知 worker，
即使任务仍处于暂停状态；重放不会通知。库永远不会释放正在运行的 worker 的尝试：
调用方必须先停止并等待工作结束。

### 终态清理与可选保留

可以显式删除单个终态任务，也可以让应用对队列中的终态任务运行有界的保留循环。

```rust
let deleted = queue.delete(task_id).await?;
let deleted_ids = queue.delete_many(&task_ids).await?;
let pruned = queue
    .prune_terminal(TaskStatus::Succeeded, Duration::from_secs(7 * 24 * 60 * 60), 100)
    .await?;
```

`delete` 只删除该队列中的一个终态任务；任务不存在或不在队列范围内时返回
`false`，仍在活动的任务返回 `InvalidTaskState`。`delete_many` 按精确的标识符批量
删除终态任务，并返回已删除任务的标识符（已排序）。它最多接受 512 个标识符，
重复的标识符只删除一次；不存在或不属于本命名空间、本队列的标识符会被忽略，
因此重复删除是无害的。批次中存在的任务会先按标识符顺序锁定再读取状态：仍在活动的
任务会让整批操作返回 `InvalidTaskState`，此时批次中没有任何任务被删除。
`prune_terminal` 删除某个终态状态中
`finished_at` 早于给定年龄的最旧任务，数量上限为 1 至 1000。三个操作都会锁定任务行，
因此不会删除被并发重试或领取重新激活的任务。

保留循环必须显式启动，并且是唯一的自动清理入口：

```rust
let config = cloudiful_tasks::RetentionConfig::new(Duration::from_secs(60 * 60), 100)?
    .with_status(TaskStatus::Succeeded, Duration::from_secs(7 * 24 * 60 * 60))?
    .with_status(TaskStatus::Failed, Duration::from_secs(30 * 24 * 60 * 60))?;

let shutdown = CancellationToken::new();
let runner = tokio::spawn({
    let queue = queue.clone();
    async move { queue.run_retention(config, shutdown.clone()).await }
});
// 之后：shutdown.cancel(); 并 join 该运行器。
```

在返回的 future 被轮询之前不会执行任何清理，第一个周期会先等待完整的间隔。每个周期
总共最多删除 `max_per_cycle` 个任务，并在所有启用的状态中按全局最旧顺序选择，因此
某个状态不会在另一个状态已经足够旧时耗尽全部预算。未配置年龄的状态永远不会被删除。
取消在周期之间观察：正在执行的周期会完成其事务，然后调用返回 `Ok(())`。某个周期
出错时会返回给调用方，由调用方负责任务、监督和日志。迁移、打开队列或启动 worker
都不会自动启动保留清理。

上面的年龄只是示例，不是库默认值。删除是永久的：载荷、结果和尝试历史都会消失，
被删除的失败任务不能重试，之后的 `get` 返回 `None`，释放的幂等键可以创建新任务。
`delete_many_in` 在调用方事务中运行：只有调用方提交之后删除才持久化，调用方回滚
会连同尝试历史一起恢复被删除的行。队列范围不是授权边界；调用方负责授权，
任何引用已删除任务的应用记录都必须容忍任务不存在。

### 事务 API

每个写操作都有一个在调用方事务中运行的变体：`enqueue_in`、`claim_in`、
`renew_in`、`report_progress_in`、`complete_in`、`fail_in`、
`request_cancel_in`、`request_pause_in`、`resume_in`、`park_paused_in`、
`release_in`、`retry_failed_in`、`delete_in`、`delete_many_in`、
`prune_terminal_in`、`recover_expired_in` 和 `recover_expired_by_id_in`。

```rust
use sea_orm::TransactionTrait;

let mut transaction = db.begin().await?;
queue.enqueue_in(&mut transaction, request).await?;
write_business_row(&mut transaction).await?;
transaction.commit().await?;
```

变体从不开启、提交或回滚事务，因此变体的结果在调用方提交之前是有效的，但在
提交之前并不持久。该事务必须属于队列所在的 schema 实例，否则调用会在写入之前
被拒绝。被拒绝的操作不能被忽略：请回滚事务，否则已经失去租约的尝试所产生的
业务副作用会被提交。

变体既接受 SeaORM 事务，也接受调用方原生的 SQLx 事务：

```rust
use sea_orm::sqlx;

let mut transaction = pool.begin().await?;
queue.enqueue_in(&mut transaction, request).await?;
write_business_row(&mut transaction).await?;
transaction.commit().await?;
```

本库在调用方的连接上执行自己的语句：它不会开启第二个事务，不会提交或回滚调用方
的事务，也不会在该路径上从连接池取连接，因此只持有唯一连接的调用方依然保持原子性。

### 作用域读取与定点恢复

`get_in`、`get_many_in` 和 `attempts_in` 在调用方事务中读取队列的任务与尝试，
不加行锁。`lock_task_in` 对单个任务加更新锁，`has_live_attempts_in` 对一批任务
中的每个不同任务按标识顺序加共享锁，并报告其中是否存在租约尚未过期的运行中尝试。
批量读取最多接受 `MAX_TASK_BATCH_SIZE`（512）个标识，重复标识只读取一次，结果按
任务标识排序。不存在或不在本队列范围内的任务会被 `get_many_in` 省略，
`has_live_attempts_in` 则会拒绝，而不会误报为没有运行中的尝试。
`get_by_idempotency_key_in` 在调用方事务中按精确的幂等键读取一个任务。该键遵循
入队时的键校验；不存在或属于其他命名空间、其他队列的键会返回 `None`。

`recover_expired_by_id` 和 `recover_expired_by_id_in` 只恢复指定的任务。它们按
`recover_expired` 的相同规则封存该任务已过期的运行中尝试，绝不回退到其他任务，
也绝不撤销仍然有效的租约。

### 活动读取

`active_tasks_in` 在调用方事务中读取某个 kind 的活动任务，`active_task_in` 读取其中
一个。任务处于 queued、running 或 cancel_requested 状态，或者持有运行中尝试且其租约
到期时间晚于“事务时钟减去调用方指定的租约宽限期”时，该任务即为活动；尚未到期的租约
也包括在内。宽限期必须为正，且不超过一小时。

```rust
let mut transaction = db.begin().await?;
let active = queue
    .active_tasks_in(&mut transaction, &kind, Duration::from_secs(30))
    .await?;
transaction.commit().await?;
```

该读取限定在队列句柄的命名空间与队列以及给定的 kind，任务负载保持不透明，结果按
任务标识排序。

该读取要么完整，要么失败。活动任务超过 `MAX_TASK_BATCH_SIZE`（512）个时会以
`Error::Validation` 拒绝，而不是截断，因此调用方不会读到部分结果，也不会把它误认为
没有活动。空结果就是完整结果。`active_task_in` 对不存在或属于其他命名空间、其他队列、
其他 kind 的任务报告 `Error::NotFound`，对范围内但不活动的任务报告 `None`。

该读取不加行锁，它是快照而不是守卫：它不会阻塞认领、恢复或终态写入，也不能阻止在
读取与后续写入之间出现该 kind 的新任务。必须排除这种情况的调用方需要自行以一致的
顺序锁住任务的业务标识，不能用该读取代替这些锁。

## 构建

持久化通过 SeaORM 执行。普通的读写使用本库私有的 SeaORM 实体；并发关键语句、
迁移和旧版迁移记录表位于 `sql/*.sql`，以 SeaORM 语句执行。构建不需要编译期查询
元数据，可离线完成：

```sh
cargo check --locked --offline --all-targets
```

示例展示了本库的两侧：`cargo run --example basic` 和
`cargo run --example transactional`。

测试套件是源码模块内的隔离单元测试，不需要数据库，毫秒级完成：

```sh
cargo test --locked --offline
```

单元测试套件不验证 PostgreSQL 的行为：schema、SQL 语句、并发、租约、栅栏和
迁移记录表都没有自动化测试覆盖。

## 许可证

Apache-2.0，见 [LICENSE](LICENSE)。
