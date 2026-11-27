# Agent notes

`cloudiful-tasks` is a Rust 2024 library that stores tasks, attempts and leases
in one PostgreSQL schema. The crate is published as `cloudiful-tasks`, imported
as `cloudiful_tasks`, licensed Apache-2.0 and is not published to crates.io.

## Build and test

```sh
cargo fmt --all -- --check
cargo check --locked --offline --all-targets
cargo test --locked --offline
cargo test --locked --offline --doc
```

The test suite is a set of isolated unit tests inside the source modules. It
needs no database, no credentials and no fixture provisioning, and it runs in
milliseconds. The unit suite does not validate the behavior of PostgreSQL: the
schema, the SQL statements, the concurrency, the leases, the fencing and the
migration ledger are not covered by an automated test.

## Databases

| Database | Purpose |
| --- | --- |
| `cloudiful_tasks_dev` | Manual inspection and the examples |

The library never creates a database. The application supplies the connection
and owns the database; the library owns the schema `cloudiful_tasks` inside it.
Never reset a shared project database.

## Execution protocol of a collection of attempts

Every write of an attempt takes a set of attempts and reports one outcome per
attempt, in the order of the attempts: `renew`, `park_paused`, `release`,
`complete`, `fail` and `report_progress` and their `_in` variants. The public
request values of `src/model.rs` are `Completion<'a> { attempt, result }`,
`FailureReport<'a> { attempt, failure }` and `ProgressReport<'a> { attempt,
report }`; they borrow the attempt and the value they carry.

- The outer error is a validation, a schema, an instance, a migration or a
  database failure of the whole collection. The inner error is the refusal of
  one attempt: `Error::NotFound` for an attempt of an absent or out-of-scope
  task, `Error::LeaseLost` for an attempt that lost its lease, its fencing
  token or its worker and `Error::PauseGenerationMismatch` for a park of an
  attempt whose task moved on. One refused attempt never discards the healthy
  attempts of the same collection and an infrastructure failure still aborts
  the whole transaction.
- A write addresses every attempt once, so a collection that names the same
  attempt twice is refused with `Error::Validation` before any database work.
  Different attempts of the same task may appear in one collection.
- `MAX_TASK_COLLECTION_SIZE` (512) bounds the attempts of one collection.
- The collection locks the tasks of its attempts for update in identifier order
  and then the attempts in identifier order, so two collections of the same
  queue take their locks in the same order. The statement of the operation
  checks the task, the attempt, the fencing token, the lease and the scope of
  every attempt again, and only the valid rows are written.
- The statements live in `sql/store_renew_attempts.sql`,
  `sql/store_report_progress_attempts.sql`, `sql/store_complete_attempts.sql`,
  `sql/store_fail_attempts.sql`, `sql/store_park_paused_attempts.sql` and
  `sql/store_release_attempts.sql`. The payload of an attempt is carried as a
  JSON array that is paired with the writes by its position, so one statement
  writes the whole collection and no collection operation waits for a
  statement per attempt.
- Every write of a collection takes the same path, also a collection of one
  attempt. There is no shorter path that writes an attempt without the locks
  of its task, so a write never holds the lock of an attempt without the lock
  of its task and two collections of the same task never deadlock.
- The payload of a progress report is built by `src/progress.rs`, the module
  owns the stored representation of a report and no longer writes an attempt
  on its own.

## Transaction variants

Every mutating queue operation has a variant that takes the transaction of the
caller: `enqueue_in`, `claim_in`, `renew_in`, `report_progress_in`,
`complete_in`, `fail_in`, `request_cancel_in`, `request_pause_in`, `resume_in`,
`park_paused_in`, `release_in`, `retry_failed_in`, `delete_in`,
`prune_terminal_in` and `recover_expired_in`.

The variant takes a `&mut sea_orm::DatabaseTransaction` or a
`&mut sea_orm::sqlx::Transaction<'_, Postgres>`.

- A variant verifies the schema instance of the queue before it writes and
  refuses a transaction of another database or of another schema instance.
- A variant never begins, commits or rolls back a transaction. The caller owns
  the commit and the rollback, so a refused operation must roll the transaction
  back.
- A variant shares its implementation with its self-committing counterpart
  through a private `*_on<C: ConnectionTrait>(&self, &C, ...)` helper in
  `src/queue.rs`, so the two cannot diverge in result, error or bounds.
- The result of a variant is valid before the commit of the caller but not
  durable until it.
- A borrowed transaction runs on the connection of the caller. The library
  checks no connection out of a pool on that path, so a caller that holds its
  only connection keeps its atomicity. `TaskTransaction` is the closed handle
  of that path: it is created from a SeaORM transaction or from a native SQLx
  transaction and exposes no task statement to the caller.

## Scoped reads and batch locks

Every task of the library is addressed through a collection. `get` and `get_in`
read a set of identifiers in the transaction of the caller without a row lock.
`lock_in` locks the present tasks of a set for update in identifier order and
omits an absent or out-of-scope task, exactly like `get`. `attempts` and
`attempts_in` read the attempts of a set of tasks as one flat result that is
ordered by task id and then by the history of the attempt, at most
`MAX_ATTEMPT_LIMIT` attempts per task. `has_live_attempts_in` locks every
distinct task of its set for share in identifier order, requires every candidate
to be present and then reports whether a running attempt has an unexpired
lease; an unknown task is refused, never reported as `false`.

`MAX_TASK_COLLECTION_SIZE` (512) bounds the identifiers of one collection before
any database work. Duplicate identifiers are accepted and read or locked once,
and results are ordered by task id. The shared and update locks last until the
caller ends its transaction, so they block claim, recovery and terminal writers
of those tasks.

Every public collection method validates its raw input before it begins or
borrows a transaction, verifies the schema instance or issues a statement. The
bound counts the raw collection, so a duplicate or a repeated idempotency key
never reduces it; a refusal of that bound is an outer `Error::Validation`.

A caller that requires every identifier of a set to be present checks its own
requirements and maps an absent task to `Error::NotFound` before its business
writes, because the read of a set omits an absent task.

`RecoveryRequest` names the largest number of attempts a pass may seal and,
optionally, the tasks it may touch. The pass reuses
`sql/store_recover_expired.sql` with an optional set of target identifiers. An
unrestricted pass binds `None`; a restricted pass binds the set and never falls
back to another task.

## Management transitions

`request_cancel`, `request_pause`, `resume` and `retry_failed` take a set of
identifiers and report one outcome per identifier, in the order of the
identifiers.

- The outer error is a validation, a schema, an instance, a migration or a
  database failure of the whole set. The inner error is the refusal of one
  task: `Error::NotFound` for an absent or out-of-scope task and
  `Error::InvalidTaskState` for a task whose state blocks the transition.
- A management write addresses every identifier once, so a set that names the
  same task twice is refused with `Error::Validation`. A read or a delete set
  accepts a duplicate identifier and reads or deletes it once.
- A self-committing management write runs in one explicit transaction from
  `begin` through the instance verification, the ordered task locks, the
  classification, the update and the commit; an outer failure rolls the whole
  transaction back. The borrowed `_in` variant runs the same helper on the
  caller transaction and never begins, commits or rolls it back.
- A transition locks the present tasks of the set for update in identifier
  order before it updates them, so two sets of the same queue take their locks
  in the same order. The lock also carries the state that the transition
  refuses, so the refusal of a task needs no second round trip.
- `request_pause` and `resume` take the queue advisory lock once for the whole
  set. `request_cancel` takes no queue lock, exactly like the single task
  cancellation of the earlier API.
- `retry_failed` takes `&[RetryRequest]`, and every request grants its own
  number of additional attempts. The identifiers and the additional attempts
  are paired by their position in `sql/store_retry_failed_tasks.sql`.
- A `resume` that actually makes a queued task claimable and a successful
  `retry_failed` that queues a failed task send `cloudiful_tasks_ready` once for
  the whole collection, in the same transaction as the update. A no-op, an
  already unpaused task, an absent or refused-only set, an empty set and a
  resume of a running task alone notify nothing; a mixed set notifies once when
  at least one task genuinely becomes runnable. The decision reads the locked
  before-state and the applied rows, never the requested identifiers. A
  borrowed `_in` variant notifies only when the caller commits.

## Cooperative pause

`TaskPauseState { Unpaused, Pausing, Paused }` is an independent task field; it
is not a `TaskStatus` variant. A queued task can be paused and stays nonterminal
and unclaimable. A running task enters `Pausing` until its attempt parks.

- `request_pause` locks the queue advisory lock and updates the tasks of the
  set only. A
  queued task is paused at once; a running task keeps its lease and heartbeat.
  A repeated request keeps the generation, a terminal task is refused.
- `park_paused` locks the task and then the attempt, like complete and fail.
  It requires the exact running attempt, fence and an unexpired lease, seals
  the attempt `paused` with `paused_at`, and queues the task. A park that races
  a resume leaves the task unpaused and claimable; a cancellation that was
  requested before the park wins.
- `resume` clears `pausing`/`paused` without revoking the lease and without
  changing `available_at` or the attempt history. It does not advance the
  generation. A terminal task is refused. A resume that clears a queued paused
  task wakes the workers once for the collection, in its own transaction; a
  resume of a running task alone sends no wake up.
- An attempt captures the task pause generation at claim. `TaskContext::
  pause_requested` is true only for its own task id while the state is pausing
  or paused and the task generation exceeds the captured one, so a resume
  clears the signal and one task's pause never stops another. The worker polls
  the state with the existing cancellation poll interval.
- `attempt_count` stays the monotonic physical total. `paused_attempts` counts
  only parked checkpoints, so every claim, failure, recovery and retry budget
  uses `attempt_count - paused_attempts - released_attempts`. An expired
  attempt of a pausing or paused task is sealed `paused` (unless a cancellation
  was requested) and never consumes the failure budget.

## Release of an owned attempt

`release` and `release_in` hand the task of a stopped worker back to the queue.
The queue has no configured worker identity, so the caller supplies its own
execution identity as an explicit parameter, next to the set of attempts:
`release(attempts, worker_id)` and `release_in(transaction, attempts,
worker_id)`. The identity applies to every attempt of the collection.

- The identity of the caller is matched against the worker of the attempt
  independently: it is never derived from the attempt itself. The attempt must
  still run, its lease must not have expired, its fencing token must be the
  current one and the worker of the row must be the identity of the caller. A
  caller with another identity is refused with `LeaseLost` and changes
  nothing, also when it read the attempt of another worker through
  `Queue::attempts`. The identity is an application supplied execution
  identity, not a cryptographic authentication boundary.
- The locks are taken in task then attempt order, like `complete`, `fail` and
  `park_paused`. `release_in` verifies the schema instance of the queue and
  uses the transaction of the caller without beginning, committing or rolling
  it back.
- A genuine release seals the attempt `released` and queues the task with
  `available_at = now()`, without a backoff, and notifies
  `cloudiful_tasks_ready` in the same transaction, also when the task stays
  paused. An exact replay of the same caller, owner and fence is read only: it
  returns the current task, it never increments a counter and it never
  notifies. A replay never authorizes a change of a newer execution.
- A cancellation that was requested before the release wins and seals the
  attempt `cancelled`, the task is not requeued and no notification is sent.
  Otherwise a pausing task becomes `paused` and a paused task stays paused, so
  a released task is not claimable while it is paused. A release never
  increments `paused_attempts` and never unpauses a task.
- `tasks.released_attempts` counts the released attempts, separately from
  `paused_attempts`. The effective failure budget of a task is
  `attempt_count - paused_attempts - released_attempts`, so a release spends no
  budget, also with `max_attempts` of 1. The physical attempt count stays
  monotonic and the attempt numbers are never reused.
- The library never releases an attempt of a running worker. The caller must
  stop and join the work before it releases the attempt. The fence of a
  released attempt rejects every later write of that attempt.

## Queue policies and external terminals

`QueuePolicy { max_concurrent_attempts: Option<u32> }` is stored in
`cloudiful_tasks.queue_policies` and read on every `Queue::policy` call. A
missing row is unlimited. Every claim path takes the queue scoped transaction
advisory lock and then requires `READ COMMITTED` before it reads the policy,
counts the running attempts of the queue and claims in separate statements; a
non-default isolation is refused even while the queue is unlimited, so an old
snapshot cannot bypass a limit stored after the transaction began. Recovery
keeps an expired attempt counted until it seals it.

`Outcome::ExternallyCompleted` means the handler already committed the terminal
of the captured attempt. The worker verifies the namespace, queue, task,
attempt, fencing token and a sealed `succeeded`, `failed`, `cancelled`,
`paused` or `released` status with `sql/store_attempt_sealed.sql`. Only a verified seal skips the worker
terminal; an unsealed signal uses the normal failure write and a lost lease
never touches a newer attempt.

## Enqueue and the idempotency rules of a collection

`enqueue` takes a set of requests and reports one outcome per request, in the
order of the requests. The outcome of a request is `Created`, `Existing` or an
`IdempotencyConflict`; the refusal of one request never discards the healthy
requests of the same collection.

- A collection may name the same key more than once. The earliest request of a
  key is its candidate: the insert of the collection creates the task of that
  key once, every request of the key resolves against the task of the key and a
  request with a different specification reports an `IdempotencyConflict`.
- The resolution of a key is a lookup that does not consume the entry of the
  key, so a collection that names the same key more than once resolves every
  request of that key and never reports an outer `NotFound`.
- The raw request length is bounded before any database work: `enqueue` and
  `enqueue_in` refuse more than `MAX_TASK_COLLECTION_SIZE` requests with an
  outer `Error::Validation` before they begin or borrow a transaction, before
  the instance verification and before any statement. A repeated key does not
  reduce the raw length.
- The payload is opaque and is stored exactly as sent. `store_insert_tasks.sql`
  transports the payloads as their own `jsonb` array and pairs them with the
  request rowset by ordinality, so a JSON null payload stays a jsonb null and
  is never converted to SQL NULL. Only the optional columns that use absence
  (`available_at`, `idempotency_key`) stay SQL NULL. A completion result and a
  failure error use the same distinction: an absent value is SQL NULL and
  `Some(Value::Null)` is a jsonb null.
- The wake up notification is sent once and only when the collection created
  at least one task.

## Claims

`ClaimRequest` names the worker, the largest number of tasks the claim may take
and, optionally, the tasks it may claim. `claim` and `claim_in` return the
claimed tasks.

- A restricted claim never falls back to another task. A target that is
  absent, of another namespace or queue, terminal, not ready, already running
  or locked by another transaction is skipped, and an empty set claims nothing.
- The claim shares the lease, attempt and fencing mechanics of the queue:
  `sql/store_claim_tasks.sql` takes the target set as an optional bind,
  `src/store.rs::claim_tasks` takes an optional set of identifiers and the
  private `claim_on` helper of `src/queue.rs` forwards `None` or `Some`.
- The limit of a claim is between 1 and `MAX_TASK_COLLECTION_SIZE`. The
  concurrency limit of the queue is respected under the queue advisory lock and
  `READ COMMITTED`, exactly like the single task claim of the earlier API.
- The decision which task is eligible stays with the caller, together with the
  locks that guard that decision.

## Activity read

`active_tasks_in` reads the active tasks of one kind in the transaction of the
caller. A set of identifiers narrows the read to those tasks; an empty set
reads nothing.

- A task is active when its status is `queued`, `running` or
  `cancel_requested`, or when it holds a running attempt whose
  `lease_expires_at` is later than `now() - lease_grace`. The lease is compared
  against the transaction clock, exactly like the predicate of
  `has_live_attempts_in`. The grace must be positive and at most
  `MAX_ACTIVITY_LEASE_GRACE` (one hour).
- The read is scoped to the namespace and the queue of the queue handle and to
  the given kind. The payload stays opaque and the result is ordered by task
  id. A narrowed read reports an absent or out-of-scope task as
  `Error::NotFound` and omits a task of another kind.
- The read is complete or it fails. More than `MAX_TASK_COLLECTION_SIZE` (512)
  matching tasks are refused with `Error::Validation` instead of truncated, so
  a caller never treats a partial result as an absence of activity. An empty
  result is a complete result.
- The read takes no row lock. It is a snapshot and not a guard: it blocks no
  claim, recovery or terminal writer and it does not prevent a task of the
  kind from appearing between the read and a later write. A caller that needs
  that exclusion must lock the business identities of the task itself, in a
  consistent order, and must not use this read as a substitute.
- The statement lives in `sql/store_active_tasks_of_kind.sql` and runs on the
  connection of the caller through the private adapter of
  `src/transaction.rs`. The scope of a narrowed read is checked by
  `sql/store_task_ids_in_scope.sql` before the activity is read.

## Tests

The test suite consists of isolated unit tests inside the source modules:
`src/migrate.rs`, `src/idempotency.rs`, `src/model.rs`, `src/config.rs`,
`src/backoff.rs`, `src/queue.rs`, `src/transaction.rs`, `src/progress.rs` and
`src/worker.rs`. They cover the bounds and the validation of the public values,
the serde contracts, the payload redaction, the canonicalization of the
idempotency key, the saturation of the backoff, the creation of the borrowed
transaction handle, the fencing registry of the worker and the integrity
decisions of the migration ledger. They need no database.

The unit suite does not validate PostgreSQL: the schema, the SQL statements,
the isolation, the leases, the pause and the recovery budgets, the worker
lifecycle and the migration ledger against a real database are not covered by
an automated test.

## The background traffic of a worker

The heartbeat, the cancellation poll, the recovery pass and the final seal
checks of a worker take their connections from the pool of the caller. They
share the lock `RunContext::background`, so the background traffic of a worker
uses at most one connection at a time and the heartbeat of a worker is never
starved by the background traffic of its own worker.

- The heartbeat takes the lock first, the cancellation poll and the recovery
  pass skip their cycle when the lock is busy.
- A final seal check never queues on the background lock. It takes the
  admission with `try_lock`, retries after a short slice and gives up at the
  absolute deadline of its own attempt; an attempt whose admission never
  becomes available is conservatively revoked. A queued swarm of seal checks
  therefore cannot flood the mutex ahead of the heartbeat.
- An acquired seal query is bounded by the shorter of the remaining authority
  of its attempt and one `background_cycle_limit`, and it releases the
  admission before the caller changes the registry.
- The pool of the caller needs the capacity of the running handlers and one
  connection for the background traffic. A pool that cannot serve the
  background traffic starves the heartbeat, and a starved heartbeat loses the
  lease of a healthy attempt.

The local authority of an attempt is conservative and monotonic. The claim
stamps its boundary before the queue call, so the boundary never includes the
pool checkout, the statement, the commit or the response latency; a claim that
returns after its boundary starts no handler. A renewal stamps its boundary
before its queue call and never uses the time after the response. The
cancellation poll and the recovery pass release the background lock within
`background_cycle_limit`, and the heartbeat releases it before the final seal
checks. An expired attempt is revoked before any sibling is checked, and every
remaining seal check runs as an independent task bounded by the absolute
deadline of its own attempt, so a stalled or later sibling never delays an
earlier boundary. The seal tasks of one renewal run as concurrently spawned
checks over the shared admission, never as a serial await of the siblings.

## Rules

- Ordinary persistence uses the private SeaORM entities in `src/entity/`.
  Concurrency-critical statements, guarded transitions, migrations and
  introspection live in `sql/*.sql` and are executed as SeaORM statements; they
  are only inline when they cannot be expressed as a static file.
- The borrowed transaction path runs the same statement files and the same
  store helpers on the connection of the caller, through the private adapter in
  `src/transaction.rs`. It never begins, commits or rolls back a transaction
  and never checks a connection out of a pool.
- `src/entity/schema.rs` holds the native SeaQuery declarations of the current
  schema. They are a public description of the schema, they never write the
  application schema and no test compares them with a migrated schema.
- The crate needs no compile-time query metadata and builds offline without a
  database.
- Migrations live in `migrations/` and use the actual system clock in the file
  name, `YYYYMMDDHHMMSS_lower_snake_case.sql`. An applied migration is never
  edited or renamed; a change is a new migration.
- The library owns the schema `cloudiful_tasks` and the migration ledger
  `cloudiful_tasks._sqlx_migrations`. Nothing is ever written to the public
  schema or to `public._sqlx_migrations`.
- Only `migrate` creates or alters the schema. Opening a queue or starting a
  worker never touches the schema.
- A schema without the ownership marker of the library is refused, never
  adopted.
- A ledger row with `success = false` is dirty and is refused before any
  pending migration; an unsuccessful migration is never retried.
- The payload of a task is opaque data of the caller. The library never
  interprets it and never logs it.
- The worker runs only when `run` is called. Nothing starts in the background
  before that.
- Test reports of the implementation phases are written to `target/test-results/`.
