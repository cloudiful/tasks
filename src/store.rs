//! The durable store of tasks and attempts.
//!
//! Ordinary reads use the native entities of [`crate::entity`]. The guarded
//! state transitions, advisory locks and the PostgreSQL introspection keep the
//! statements in `sql/`, which are executed as raw statements with positional
//! values. The store never creates or alters the schema and never writes
//! outside the schema of the library.

use std::time::Duration;

use sea_orm::sea_query::{ArrayType, Value as SeaValue};
use sea_orm::{
    ColumnTrait, Condition, ConnectionTrait, EntityTrait, FromQueryResult, QueryFilter, QueryOrder,
    QueryResult, QuerySelect, Statement, TryGetable,
};
use serde_json::Value;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::entity::{
    attempt as attempt_entity, queue_policy as policy_entity, schema_ownership, task as task_entity,
};
use crate::error::{Error, Result};
use crate::migrate::SCHEMA_NAME;
use crate::model::{
    Attempt, AttemptId, AttemptStatus, FencingToken, ListCursor, Namespace, ProgressUpdate,
    QueueName, Task, TaskId, TaskKind, TaskPauseState, TaskStatus,
};
use crate::queue::QueuePolicy;
use crate::retention::RetentionAges;
use crate::sql;

const MARKER_PRESENT: &str = include_str!("../sql/store_marker_present.sql");
const LOCK_QUEUE: &str = include_str!("../sql/store_lock_queue.sql");
const QUEUE_POLICY_SET: &str = include_str!("../sql/store_queue_policy_set.sql");
const QUEUE_POLICY_COUNT: &str = include_str!("../sql/store_queue_policy_count.sql");
const TRANSACTION_ISOLATION: &str = include_str!("../sql/store_queue_policy_isolation.sql");
const ATTEMPT_SEALED: &str = include_str!("../sql/store_attempt_sealed.sql");
const LOCK_ATTEMPTS_BY_IDS: &str = include_str!("../sql/store_lock_attempts_by_ids.sql");
const LOCK_TASK_IDS: &str = include_str!("../sql/store_lock_task_ids.sql");
const LOCK_TASKS_BY_IDS: &str = include_str!("../sql/store_lock_tasks_by_ids.sql");
const NOTIFY_READY: &str = include_str!("../sql/store_notify_ready.sql");
const GET_TASKS_BY_IDS: &str = include_str!("../sql/store_get_tasks_by_ids.sql");
const TASKS_BY_IDEMPOTENCY_KEYS: &str = include_str!("../sql/store_tasks_by_idempotency_keys.sql");
const INSERT_TASKS: &str = include_str!("../sql/store_insert_tasks.sql");
const TASK_IDS_IN_SCOPE: &str = include_str!("../sql/store_task_ids_in_scope.sql");
const HAS_LIVE_ATTEMPTS: &str = include_str!("../sql/store_has_live_attempts.sql");
const ACTIVE_TASKS_OF_KIND: &str = include_str!("../sql/store_active_tasks_of_kind.sql");
const ATTEMPTS_BY_TASK_IDS: &str = include_str!("../sql/store_attempts_by_task_ids.sql");
const CLAIM_TASKS: &str = include_str!("../sql/store_claim_tasks.sql");
const RENEW_ATTEMPTS: &str = include_str!("../sql/store_renew_attempts.sql");
const REPORT_PROGRESS_ATTEMPTS: &str = include_str!("../sql/store_report_progress_attempts.sql");
const COMPLETE_ATTEMPTS: &str = include_str!("../sql/store_complete_attempts.sql");
const FAIL_ATTEMPTS: &str = include_str!("../sql/store_fail_attempts.sql");
const CANCEL_TASKS: &str = include_str!("../sql/store_cancel_tasks.sql");
const RETRY_FAILED_TASKS: &str = include_str!("../sql/store_retry_failed_tasks.sql");
const PAUSE_TASKS: &str = include_str!("../sql/store_pause_tasks.sql");
const RESUME_TASKS: &str = include_str!("../sql/store_resume_tasks.sql");
const PARK_PAUSED_ATTEMPTS: &str = include_str!("../sql/store_park_paused_attempts.sql");
const RELEASE_ATTEMPTS: &str = include_str!("../sql/store_release_attempts.sql");
const RECOVER_EXPIRED: &str = include_str!("../sql/store_recover_expired.sql");
const LOCK_DELETE_TASK_IDS: &str = include_str!("../sql/store_lock_delete_task_ids.sql");
const DELETE_TASKS_BY_IDS: &str = include_str!("../sql/store_delete_tasks_by_ids.sql");
const PRUNE_TERMINAL: &str = include_str!("../sql/store_prune_terminal.sql");

/// Checks that a connection belongs to the schema instance of the queue.
///
/// A transaction of another database is refused, also when that database holds
/// a schema of the library.
pub(crate) async fn verify_instance<C: ConnectionTrait>(
    connection: &C,
    expected: Uuid,
) -> Result<()> {
    let present = fetch_scalar::<bool>(connection, sql::statement(MARKER_PRESENT, vec![]))
        .await?
        .unwrap_or(false);
    if !present {
        return Err(Error::SchemaMissing {
            schema: SCHEMA_NAME.to_owned(),
        });
    }
    let marker = schema_ownership::Entity::find()
        .one(connection)
        .await?
        .ok_or(Error::SchemaMissing {
            schema: SCHEMA_NAME.to_owned(),
        })?;
    if marker.instance_uuid != expected {
        return Err(Error::InstanceMismatch {
            expected,
            found: marker.instance_uuid,
        });
    }
    Ok(())
}

/// Takes the queue scoped transaction advisory lock.
///
/// Claims and policy replacement use the same lock, so a policy change and a
/// count-and-claim cannot interleave. The lock is held until the end of the
/// transaction of the caller.
pub(crate) async fn lock_queue<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
) -> Result<()> {
    connection
        .query_one_raw(sql::statement(
            LOCK_QUEUE,
            vec![namespace.as_str().into(), queue.as_str().into()],
        ))
        .await?;
    Ok(())
}

/// Reads the durable execution policy of the queue.
pub(crate) async fn queue_policy<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
) -> Result<QueuePolicy> {
    let row = policy_entity::Entity::find_by_id((
        namespace.as_str().to_owned(),
        queue.as_str().to_owned(),
    ))
    .one(connection)
    .await?;
    match row {
        Some(row) => {
            let limit = u32::try_from(row.max_concurrent_attempts)
                .ok()
                .filter(|limit| *limit > 0)
                .ok_or(Error::Validation {
                    field: "max_concurrent_attempts",
                    reason: "the stored policy is not a positive supported integer".to_owned(),
                })?;
            Ok(QueuePolicy {
                max_concurrent_attempts: Some(limit),
            })
        }
        None => Ok(QueuePolicy::unlimited()),
    }
}

/// Stores the positive concurrency limit of the queue.
pub(crate) async fn set_queue_policy<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    max_concurrent_attempts: i32,
) -> Result<()> {
    connection
        .execute_raw(sql::statement(
            QUEUE_POLICY_SET,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                max_concurrent_attempts.into(),
            ],
        ))
        .await?;
    Ok(())
}

/// Removes the stored policy of the queue and restores the unlimited default.
pub(crate) async fn clear_queue_policy<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
) -> Result<()> {
    policy_entity::Entity::delete_by_id((namespace.as_str().to_owned(), queue.as_str().to_owned()))
        .exec(connection)
        .await?;
    Ok(())
}

async fn running_attempt_count<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
) -> Result<i64> {
    Ok(fetch_scalar::<i64>(
        connection,
        sql::statement(
            QUEUE_POLICY_COUNT,
            vec![namespace.as_str().into(), queue.as_str().into()],
        ),
    )
    .await?
    .unwrap_or_default())
}

async fn transaction_isolation<C: ConnectionTrait>(connection: &C) -> Result<String> {
    fetch_scalar::<String>(connection, sql::statement(TRANSACTION_ISOLATION, vec![]))
        .await?
        .ok_or(Error::Validation {
            field: "transaction_isolation",
            reason: "the database did not report its isolation level".to_owned(),
        })
}

/// Whether the captured attempt already holds a terminal seal.
pub(crate) async fn attempt_is_sealed<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    attempt: &Attempt,
) -> Result<bool> {
    Ok(fetch_scalar::<bool>(
        connection,
        sql::statement(
            ATTEMPT_SEALED,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                attempt.task_id().as_uuid().into(),
                attempt.id().as_uuid().into(),
                attempt.fencing_token().as_uuid().into(),
            ],
        ),
    )
    .await?
    .unwrap_or(false))
}

/// The largest number of additional attempts a manual retry can grant.
///
/// The budget of a task is stored in a column of a signed 32 bit integer, the
/// limit keeps the sum of the attempts that ran and the additional attempts
/// inside that range.
pub(crate) const MAX_ADDITIONAL_ATTEMPTS: u32 = i32::MAX as u32;

/// A locked attempt of the queue.
///
/// The row was locked for update, so the state of the attempt cannot change
/// while the transaction of the caller is open.
pub(crate) struct LockedAttempt {
    /// The identifier of the attempt.
    pub id: Uuid,
    /// The task of the attempt.
    pub task_id: Uuid,
    /// The fencing token of the attempt.
    pub fencing_token: Uuid,
    /// The worker that owns the attempt.
    pub worker_id: String,
    /// The status of the attempt.
    pub status: String,
}

/// A write of one attempt of a collection.
///
/// The write names the attempt, its task and the fencing token that the
/// caller captured. The statement of the operation checks them again.
pub(crate) struct AttemptWrite {
    /// The identifier of the attempt.
    pub attempt_id: Uuid,
    /// The task of the attempt.
    pub task_id: Uuid,
    /// The fencing token of the attempt.
    pub fencing_token: Uuid,
}

impl AttemptWrite {
    /// Builds the write of an attempt.
    pub(crate) fn new(attempt: &Attempt) -> Self {
        Self {
            attempt_id: attempt.id().as_uuid(),
            task_id: attempt.task_id().as_uuid(),
            fencing_token: attempt.fencing_token().as_uuid(),
        }
    }
}

/// Locks the attempts of a set for update.
///
/// The rows are locked in identifier order, so two sets of the same queue take
/// their locks in the same order. An attempt of a task that is absent or that
/// belongs to another namespace or another queue is not part of the result.
pub(crate) async fn lock_attempts_by_ids<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    attempt_ids: &[Uuid],
) -> Result<Vec<LockedAttempt>> {
    if attempt_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = connection
        .query_all_raw(sql::statement(
            LOCK_ATTEMPTS_BY_IDS,
            vec![
                uuid_array(attempt_ids),
                namespace.as_str().into(),
                queue.as_str().into(),
            ],
        ))
        .await?;
    rows.into_iter()
        .map(|row| {
            Ok(LockedAttempt {
                id: row.try_get::<Uuid>("", "id")?,
                task_id: row.try_get::<Uuid>("", "task_id")?,
                fencing_token: row.try_get::<Uuid>("", "fencing_token")?,
                worker_id: row.try_get::<String>("", "worker_id")?,
                status: row.try_get::<String>("", "status")?,
            })
        })
        .collect()
}

/// Renews the leases of a set of attempts.
///
/// The statement renews only the attempts that still run, that carry the
/// fencing token of the caller and whose lease did not expire.
pub(crate) async fn renew_attempts<C: ConnectionTrait>(
    connection: &C,
    writes: &[AttemptWrite],
    lease_ttl: Duration,
) -> Result<Vec<(Uuid, OffsetDateTime)>> {
    let (attempt_ids, task_ids, fences) = write_arrays(writes);
    let rows = connection
        .query_all_raw(sql::statement(
            RENEW_ATTEMPTS,
            vec![
                attempt_ids,
                task_ids,
                fences,
                duration_millis(lease_ttl).into(),
            ],
        ))
        .await?;
    rows.into_iter()
        .map(|row| {
            Ok((
                row.try_get::<Uuid>("", "id")?,
                row.try_get::<OffsetDateTime>("", "lease_expires_at")?,
            ))
        })
        .collect()
}

/// Writes the progress reports of a set of attempts.
///
/// The payloads are paired with the writes by their position.
pub(crate) async fn report_progress_attempts<C: ConnectionTrait>(
    connection: &C,
    writes: &[AttemptWrite],
    payloads: &[Value],
) -> Result<Vec<Uuid>> {
    let (attempt_ids, task_ids, fences) = write_arrays(writes);
    let rows = connection
        .query_all_raw(sql::statement(
            REPORT_PROGRESS_ATTEMPTS,
            vec![
                attempt_ids,
                task_ids,
                fences,
                SeaValue::Json(Some(Box::new(Value::Array(payloads.to_vec())))),
            ],
        ))
        .await?;
    rows.into_iter()
        .map(|row| row.try_get::<Uuid>("", "id").map_err(Error::from))
        .collect()
}

/// Completes a set of attempts.
///
/// The result holds the task of every attempt that was completed.
pub(crate) async fn complete_attempts<C: ConnectionTrait>(
    connection: &C,
    writes: &[AttemptWrite],
    payloads: &[Value],
) -> Result<Vec<(Uuid, Task)>> {
    let (attempt_ids, task_ids, fences) = write_arrays(writes);
    let rows = connection
        .query_all_raw(sql::statement(
            COMPLETE_ATTEMPTS,
            vec![
                attempt_ids,
                task_ids,
                fences,
                SeaValue::Json(Some(Box::new(Value::Array(payloads.to_vec())))),
            ],
        ))
        .await?;
    rows.into_iter().map(task_and_attempt).collect()
}

/// Fails a set of attempts.
///
/// The result holds the task of every attempt that was failed.
pub(crate) async fn fail_attempts<C: ConnectionTrait>(
    connection: &C,
    writes: &[AttemptWrite],
    payloads: &[Value],
) -> Result<Vec<(Uuid, Task)>> {
    let (attempt_ids, task_ids, fences) = write_arrays(writes);
    let rows = connection
        .query_all_raw(sql::statement(
            FAIL_ATTEMPTS,
            vec![
                attempt_ids,
                task_ids,
                fences,
                SeaValue::Json(Some(Box::new(Value::Array(payloads.to_vec())))),
            ],
        ))
        .await?;
    rows.into_iter().map(task_and_attempt).collect()
}

/// Seals a set of attempts as parked pause checkpoints.
///
/// The result holds the task of every attempt that was parked.
pub(crate) async fn park_paused_attempts<C: ConnectionTrait>(
    connection: &C,
    writes: &[AttemptWrite],
) -> Result<Vec<(Uuid, Task)>> {
    let (attempt_ids, task_ids, fences) = write_arrays(writes);
    let rows = connection
        .query_all_raw(sql::statement(
            PARK_PAUSED_ATTEMPTS,
            vec![attempt_ids, task_ids, fences],
        ))
        .await?;
    rows.into_iter().map(task_and_attempt).collect()
}

/// Releases a set of attempts without spending their failure budget.
///
/// The identity of the caller is matched against the worker of the attempt,
/// it is never derived from the attempt itself.
pub(crate) async fn release_attempts<C: ConnectionTrait>(
    connection: &C,
    writes: &[AttemptWrite],
    worker_id: &str,
) -> Result<Vec<(Uuid, Task)>> {
    let (attempt_ids, task_ids, fences) = write_arrays(writes);
    let rows = connection
        .query_all_raw(sql::statement(
            RELEASE_ATTEMPTS,
            vec![attempt_ids, task_ids, fences, worker_id.into()],
        ))
        .await?;
    rows.into_iter().map(task_and_attempt).collect()
}

/// Reads the task and the attempt of a row of a task update.
fn task_and_attempt(row: QueryResult) -> Result<(Uuid, Task)> {
    let attempt_id = row.try_get::<Uuid>("", "attempt_id")?;
    let task = task_from_model(task_entity::Model::from_query_result(&row, "")?)?;
    Ok((attempt_id, task))
}

/// The identifier arrays of a set of writes.
fn write_arrays(writes: &[AttemptWrite]) -> (SeaValue, SeaValue, SeaValue) {
    let attempt_ids: Vec<Uuid> = writes.iter().map(|write| write.attempt_id).collect();
    let task_ids: Vec<Uuid> = writes.iter().map(|write| write.task_id).collect();
    let fences: Vec<Uuid> = writes.iter().map(|write| write.fencing_token).collect();
    (
        uuid_array(&attempt_ids),
        uuid_array(&task_ids),
        uuid_array(&fences),
    )
}

/// Notifies the workers that a task is ready.
pub(crate) async fn notify_ready<C: ConnectionTrait>(connection: &C) -> Result<()> {
    connection
        .query_one_raw(sql::statement(NOTIFY_READY, vec![]))
        .await?;
    Ok(())
}

/// Reads the tasks of the queue that carry one of the given idempotency keys.
///
/// The read is scoped to the namespace and the queue of the caller and matches
/// the exact keys. A missing key, or a key of another namespace or queue, is
/// not part of the result.
pub(crate) async fn tasks_by_idempotency_keys<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    idempotency_keys: &[String],
) -> Result<Vec<Task>> {
    let rows = connection
        .query_all_raw(sql::statement(
            TASKS_BY_IDEMPOTENCY_KEYS,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                text_array(idempotency_keys),
            ],
        ))
        .await?;
    rows.into_iter()
        .map(|row| task_from_model(task_entity::Model::from_query_result(&row, "")?))
        .collect()
}

/// Reads the tasks of the queue that carry one of the given idempotency keys.
///
/// The read is scoped to the namespace and the queue of the caller and matches
/// the exact keys. A missing key, or a key of another namespace or queue, is
/// not part of the result. The stored request specification is read with the
/// task, so a caller can compare it with a request.
pub(crate) async fn tasks_by_idempotency_keys_with_spec<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    idempotency_keys: &[String],
) -> Result<Vec<(Task, Value)>> {
    let rows = connection
        .query_all_raw(sql::statement(
            TASKS_BY_IDEMPOTENCY_KEYS,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                text_array(idempotency_keys),
            ],
        ))
        .await?;
    let mut tasks = Vec::with_capacity(rows.len());
    for row in &rows {
        let specification = row.try_get_by::<Value, &str>("request_spec")?;
        let task = task_from_model(task_entity::Model::from_query_result(row, "")?)?;
        tasks.push((task, specification));
    }
    Ok(tasks)
}

/// Inserts a set of tasks of the queue.
///
/// The requests are bound as one set, so the whole batch is one statement. A
/// request with an idempotency key that already exists is not inserted.
pub(crate) async fn insert_tasks<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    set: &[Value],
    payloads: &[Value],
) -> Result<Vec<Task>> {
    let rows = connection
        .query_all_raw(sql::statement(
            INSERT_TASKS,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                SeaValue::Json(Some(Box::new(Value::Array(set.to_vec())))),
                SeaValue::Json(Some(Box::new(Value::Array(payloads.to_vec())))),
            ],
        ))
        .await?;
    rows.into_iter()
        .map(|row| task_from_model(task_entity::Model::from_query_result(&row, "")?))
        .collect()
}

/// Reads the identifiers of the tasks of the scope that are present.
///
/// A task that is absent or belongs to another namespace or another queue is
/// not part of the result.
pub(crate) async fn task_ids_in_scope<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    task_ids: &[Uuid],
) -> Result<Vec<Uuid>> {
    let rows = connection
        .query_all_raw(sql::statement(
            TASK_IDS_IN_SCOPE,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                uuid_array(task_ids),
            ],
        ))
        .await?;
    rows.iter()
        .map(|row| row.try_get_by::<Uuid, usize>(0).map_err(Error::from))
        .collect()
}

/// Locks the tasks of the queue that are present for update.
///
/// The rows are locked in identifier order, so two sets of the same queue take
/// their locks in the same order. A task that is absent or belongs to another
/// namespace or another queue is not part of the result.
pub(crate) async fn lock_tasks_by_ids<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    task_ids: &[Uuid],
) -> Result<Vec<Task>> {
    let rows = connection
        .query_all_raw(sql::statement(
            LOCK_TASKS_BY_IDS,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                uuid_array(task_ids),
            ],
        ))
        .await?;
    rows.into_iter()
        .map(|row| task_from_model(task_entity::Model::from_query_result(&row, "")?))
        .collect()
}

/// Reads the present tasks of the queue from a batch of identifiers.
pub(crate) async fn tasks_by_ids<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    task_ids: &[Uuid],
) -> Result<Vec<Task>> {
    let rows = connection
        .query_all_raw(sql::statement(
            GET_TASKS_BY_IDS,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                uuid_array(task_ids),
            ],
        ))
        .await?;
    rows.into_iter()
        .map(|row| task_from_model(task_entity::Model::from_query_result(&row, "")?))
        .collect()
}

/// Reports whether any task of a batch holds a running attempt with a live
/// lease.
///
/// Every task of the batch is locked for share before the attempts are read.
/// A task that is absent or out of scope is refused instead of reported as
/// without a live attempt.
pub(crate) async fn has_live_attempts<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    task_ids: &[Uuid],
) -> Result<bool> {
    let locked = connection
        .query_all_raw(sql::statement(
            LOCK_TASK_IDS,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                uuid_array(task_ids),
            ],
        ))
        .await?;
    if locked.len() != task_ids.len() {
        return Err(Error::NotFound);
    }
    Ok(fetch_scalar::<bool>(
        connection,
        sql::statement(
            HAS_LIVE_ATTEMPTS,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                uuid_array(task_ids),
            ],
        ),
    )
    .await?
    .unwrap_or(false))
}

/// Reads the active tasks of one kind in the transaction of the caller.
///
/// A task is active when its status is queued, running or cancel requested, or
/// when it holds a running attempt whose lease expires within the grace of
/// the caller. The lease is compared against the transaction clock. The read
/// takes no row lock.
///
/// An optional set of identifiers restricts the read to those tasks, a task of
/// another kind is then not part of the result.
///
/// More than [`crate::queue::MAX_TASK_COLLECTION_SIZE`] matching tasks are
/// refused instead of truncated, so a caller never reads a partial activity
/// result.
pub(crate) async fn active_tasks_of_kind<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    kind: &TaskKind,
    lease_grace: Duration,
    task_ids: Option<&[Uuid]>,
) -> Result<Vec<Task>> {
    let rows = connection
        .query_all_raw(sql::statement(
            ACTIVE_TASKS_OF_KIND,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                kind.as_ref().into(),
                duration_micros(lease_grace).into(),
                optional_uuid_array(task_ids),
            ],
        ))
        .await?;
    if rows.len() > crate::queue::MAX_TASK_COLLECTION_SIZE {
        return Err(Error::Validation {
            field: "activity",
            reason: format!(
                "activity result exceeds the bound of {} tasks",
                crate::queue::MAX_TASK_COLLECTION_SIZE
            ),
        });
    }
    rows.into_iter()
        .map(|row| task_from_model(task_entity::Model::from_query_result(&row, "")?))
        .collect()
}

/// Lists the tasks of the queue, newest first.
pub(crate) async fn list_tasks<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    cursor: Option<ListCursor>,
    limit: u32,
) -> Result<Vec<Task>> {
    let mut query = task_entity::Entity::find()
        .filter(task_entity::Column::Namespace.eq(namespace.as_str()))
        .filter(task_entity::Column::Queue.eq(queue.as_str()));
    let (created_at, id) = match cursor {
        Some(cursor) => (cursor.utc_created_at()?, cursor.id().as_uuid()),
        None => first_page_cursor(),
    };
    query = query.filter(
        Condition::any()
            .add(task_entity::Column::CreatedAt.lt(created_at))
            .add(
                Condition::all()
                    .add(task_entity::Column::CreatedAt.eq(created_at))
                    .add(task_entity::Column::Id.lt(id)),
            ),
    );
    let rows = query
        .order_by_desc(task_entity::Column::CreatedAt)
        .order_by_desc(task_entity::Column::Id)
        .limit(u64::from(limit))
        .all(connection)
        .await?;
    rows.into_iter().map(task_from_model).collect()
}

/// Reads the attempts of a set of tasks.
///
/// Every task of the set contributes at most the given number of its
/// attempts, the newest attempt of a task first. The attempts are ordered by
/// the identifier of their task and then by their history.
pub(crate) async fn attempts_by_task_ids<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    task_ids: &[Uuid],
    limit: u32,
) -> Result<Vec<Attempt>> {
    if task_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = connection
        .query_all_raw(sql::statement(
            ATTEMPTS_BY_TASK_IDS,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                uuid_array(task_ids),
                i64::from(limit).into(),
            ],
        ))
        .await?;
    rows.into_iter()
        .map(|row| attempt_from_model(attempt_entity::Model::from_query_result(&row, "")?))
        .collect()
}

/// Claims a bounded set of ready tasks of the queue.
///
/// An optional set of identifiers restricts the claim to those tasks, the claim
/// never falls back to another task of the queue. The claim is empty when the
/// targets are not ready, not of this queue or locked by another transaction.
pub(crate) async fn claim_tasks<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    worker_id: &str,
    lease_ttl: Duration,
    limit: u32,
    task_ids: Option<&[Uuid]>,
) -> Result<Vec<crate::model::Claim>> {
    // The lock statement runs on its own so that a READ COMMITTED transaction
    // takes a fresh snapshot after it acquired the lock. A limit that was
    // stored while the claim waited is therefore visible to the count below.
    lock_queue(connection, namespace, queue).await?;
    // Every claim requires READ COMMITTED, whether or not the queue has a
    // policy now. An older snapshot could otherwise miss a policy committed
    // while the claim waited, or act on a stale policy and running count.
    if transaction_isolation(connection).await? != "read committed" {
        return Err(Error::Validation {
            field: "transaction_isolation",
            reason: "all task claims require READ COMMITTED".to_owned(),
        });
    }
    let mut limit = i64::from(limit);
    if let Some(policy) = queue_policy(connection, namespace, queue)
        .await?
        .max_concurrent_attempts
    {
        let running = running_attempt_count(connection, namespace, queue).await?;
        limit = limit.min(i64::from(policy) - running);
        if limit <= 0 {
            return Ok(Vec::new());
        }
    }

    let rows = connection
        .query_all_raw(sql::statement(
            CLAIM_TASKS,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                worker_id.into(),
                duration_millis(lease_ttl).into(),
                limit.into(),
                optional_uuid_array(task_ids),
            ],
        ))
        .await?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let mut attempts = Vec::with_capacity(rows.len());
    for row in &rows {
        attempts.push(attempt_from_model(
            attempt_entity::Model::from_query_result(row, "")?,
        )?);
    }
    let claimed_ids: Vec<Uuid> = attempts
        .iter()
        .map(|attempt| attempt.task_id().as_uuid())
        .collect();
    let tasks = tasks_by_ids(connection, namespace, queue, &claimed_ids).await?;
    let mut claims = Vec::with_capacity(attempts.len());
    for attempt in attempts {
        let task = tasks
            .iter()
            .find(|task| task.id() == attempt.task_id())
            .cloned()
            .ok_or(Error::NotFound)?;
        claims.push(crate::model::Claim::from_parts(task, attempt));
    }
    Ok(claims)
}

/// Requests the cancellation of a set of tasks.
///
/// A queued task is cancelled at once, a running task is marked for
/// cancellation. A task that is already cancel requested keeps its state, a
/// terminal task is not part of the result.
pub(crate) async fn cancel_tasks<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    task_ids: &[Uuid],
) -> Result<Vec<Task>> {
    let rows = connection
        .query_all_raw(sql::statement(
            CANCEL_TASKS,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                uuid_array(task_ids),
            ],
        ))
        .await?;
    rows.into_iter()
        .map(|row| task_from_model(task_entity::Model::from_query_result(&row, "")?))
        .collect()
}

/// Grants the requested additional attempts to a set of failed tasks.
///
/// The additional attempts are paired with the identifiers by their position.
/// A task that is not failed is not part of the result.
pub(crate) async fn retry_failed_tasks<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    task_ids: &[Uuid],
    additional_attempts: &[u32],
) -> Result<Vec<Task>> {
    let rows = connection
        .query_all_raw(sql::statement(
            RETRY_FAILED_TASKS,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                uuid_array(task_ids),
                bigint_array(additional_attempts),
                i64::from(i32::MAX).into(),
            ],
        ))
        .await?;
    rows.into_iter()
        .map(|row| task_from_model(task_entity::Model::from_query_result(&row, "")?))
        .collect()
}

/// Deletes a batch of terminal tasks of the queue by their identifiers.
///
/// The present and scoped tasks of the batch are locked in identifier order
/// and their status is read, so a concurrent retry or claim either completes
/// before the check or waits for the deletion. An active task of the scope
/// refuses the whole batch and nothing is deleted. A task that is absent or
/// out of scope is omitted.
///
/// The result holds the identifiers of the deleted tasks, sorted.
pub(crate) async fn delete_tasks_by_ids<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    task_ids: &[Uuid],
) -> Result<Vec<TaskId>> {
    if task_ids.is_empty() {
        return Ok(Vec::new());
    }
    let locked = connection
        .query_all_raw(sql::statement(
            LOCK_DELETE_TASK_IDS,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                uuid_array(task_ids),
            ],
        ))
        .await?;
    let mut locked_rows = Vec::with_capacity(locked.len());
    for row in &locked {
        let id = row.try_get_by::<Uuid, usize>(0)?;
        let status = row.try_get_by::<String, usize>(1)?;
        locked_rows.push((id, status));
    }
    if let Some((task_id, status)) = offending_task(&locked_rows)? {
        return Err(Error::InvalidTaskState {
            task_id,
            status,
            action: "deleted",
        });
    }
    let locked_ids: Vec<Uuid> = locked_rows.into_iter().map(|(id, _)| id).collect();
    if locked_ids.is_empty() {
        return Ok(Vec::new());
    }
    let deleted = connection
        .query_all_raw(sql::statement(
            DELETE_TASKS_BY_IDS,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                uuid_array(&locked_ids),
            ],
        ))
        .await?;
    let mut deleted_ids: Vec<Uuid> = Vec::with_capacity(deleted.len());
    for row in &deleted {
        deleted_ids.push(row.try_get_by::<Uuid, usize>(0)?);
    }
    deleted_ids.sort();
    Ok(deleted_ids.into_iter().map(TaskId::from_uuid).collect())
}

/// Reports the first active task of a locked batch.
///
/// The rows arrive in identifier order, so the reported task is deterministic.
fn offending_task(locked_rows: &[(Uuid, String)]) -> Result<Option<(Uuid, String)>> {
    for (id, status) in locked_rows {
        if !TaskStatus::from_db(status)?.is_terminal() {
            return Ok(Some((*id, status.clone())));
        }
    }
    Ok(None)
}

/// Deletes a bounded batch of old terminal tasks, globally oldest first.
///
/// Every optional age is a microsecond cutoff before the clock of the
/// database. The candidate rows are locked with `FOR UPDATE SKIP LOCKED`
/// before they are deleted, so concurrent retention instances skip a locked
/// row instead of blocking on it.
pub(crate) async fn prune_terminal_tasks<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    ages: RetentionAges,
    limit: u32,
) -> Result<Vec<TaskId>> {
    let rows = connection
        .query_all_raw(sql::statement(
            PRUNE_TERMINAL,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                ages.succeeded.into(),
                ages.failed.into(),
                ages.cancelled.into(),
                i64::from(limit).into(),
            ],
        ))
        .await?;
    rows.into_iter()
        .map(|row| {
            row.try_get_by::<Uuid, usize>(0)
                .map(TaskId::from_uuid)
                .map_err(Error::from)
        })
        .collect()
}

/// Requests the cooperative pause of a set of tasks.
///
/// A queued task is paused at once without an attempt, a running task enters
/// the pausing state until its attempt parks. A task that is already paused or
/// pausing keeps its generation, so it is not part of the result.
pub(crate) async fn pause_tasks<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    task_ids: &[Uuid],
) -> Result<Vec<Task>> {
    let rows = connection
        .query_all_raw(sql::statement(
            PAUSE_TASKS,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                uuid_array(task_ids),
            ],
        ))
        .await?;
    rows.into_iter()
        .map(|row| task_from_model(task_entity::Model::from_query_result(&row, "")?))
        .collect()
}

/// Resumes a set of pausing or paused tasks.
///
/// A task that is already unpaused keeps its state, so it is not part of the
/// result.
pub(crate) async fn resume_tasks<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    task_ids: &[Uuid],
) -> Result<Vec<Task>> {
    let rows = connection
        .query_all_raw(sql::statement(
            RESUME_TASKS,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                uuid_array(task_ids),
            ],
        ))
        .await?;
    rows.into_iter()
        .map(|row| task_from_model(task_entity::Model::from_query_result(&row, "")?))
        .collect()
}

/// Seals the attempts whose lease expired and schedules their tasks again.
///
/// An optional set of identifiers restricts the pass to those tasks, the pass
/// never falls back to another task of the queue.
pub(crate) async fn recover_expired_tasks<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    limit: u32,
    task_ids: Option<&[Uuid]>,
) -> Result<Vec<Task>> {
    let rows = connection
        .query_all_raw(sql::statement(
            RECOVER_EXPIRED,
            vec![
                namespace.as_str().into(),
                queue.as_str().into(),
                i64::from(limit).into(),
                optional_uuid_array(task_ids),
            ],
        ))
        .await?;
    rows.into_iter()
        .map(|row| task_from_model(task_entity::Model::from_query_result(&row, "")?))
        .collect()
}

pub(crate) fn task_from_model(row: task_entity::Model) -> Result<Task> {
    Ok(Task {
        id: TaskId::from_uuid(row.id),
        namespace: Namespace::new(&row.namespace)?,
        queue: QueueName::new(&row.queue)?,
        kind: TaskKind::new(&row.kind)?,
        payload: row.payload,
        result: row.result,
        status: TaskStatus::from_db(&row.status)?,
        priority: row.priority,
        available_at: row.available_at,
        created_at: row.created_at,
        updated_at: row.updated_at,
        idempotency_key: row.idempotency_key,
        attempt_count: u32::try_from(row.attempt_count).unwrap_or_default(),
        max_attempts: u32::try_from(row.max_attempts).unwrap_or_default(),
        retry_initial_delay_ns: row.retry_initial_delay_ns,
        retry_max_delay_ns: row.retry_max_delay_ns,
        cancel_requested_at: row.cancel_requested_at,
        finished_at: row.finished_at,
        terminal_reason: row.terminal_reason,
        pause_state: TaskPauseState::from_db(&row.pause_state)?,
        pause_generation: row.pause_generation,
        paused_attempts: u32::try_from(row.paused_attempts).unwrap_or_default(),
        released_attempts: u32::try_from(row.released_attempts).unwrap_or_default(),
    })
}

fn attempt_from_model(row: attempt_entity::Model) -> Result<Attempt> {
    Ok(Attempt {
        id: AttemptId::from_uuid(row.id),
        task_id: TaskId::from_uuid(row.task_id),
        attempt_number: u32::try_from(row.attempt_number).unwrap_or_default(),
        worker_id: row.worker_id,
        fencing_token: FencingToken::from_uuid(row.fencing_token),
        status: AttemptStatus::from_db(&row.status)?,
        lease_expires_at: row.lease_expires_at,
        started_at: row.started_at,
        finished_at: row.finished_at,
        error: row.error,
        progress: row.progress.map(progress_from_json).transpose()?,
        progress_updated_at: row.progress_updated_at,
        pause_generation: row.pause_generation,
        paused_at: row.paused_at,
    })
}

fn progress_from_json(value: Value) -> Result<ProgressUpdate> {
    serde_json::from_value(value).map_err(|error| Error::Validation {
        field: "progress",
        reason: format!("the stored progress report is invalid: {error}"),
    })
}

fn uuid_array(task_ids: &[Uuid]) -> SeaValue {
    SeaValue::Array(
        ArrayType::Uuid,
        Some(Box::new(
            task_ids
                .iter()
                .map(|task_id| SeaValue::Uuid(Some(*task_id)))
                .collect(),
        )),
    )
}

/// An optional set of identifiers.
///
/// A missing set binds `NULL`, so a statement can tell an unrestricted call
/// from a call with an empty set.
fn optional_uuid_array(task_ids: Option<&[Uuid]>) -> SeaValue {
    match task_ids {
        Some(task_ids) => uuid_array(task_ids),
        None => SeaValue::Array(ArrayType::Uuid, None),
    }
}

fn text_array(values: &[String]) -> SeaValue {
    SeaValue::Array(
        ArrayType::String,
        Some(Box::new(
            values
                .iter()
                .map(|value| SeaValue::String(Some(value.clone())))
                .collect(),
        )),
    )
}

fn bigint_array(values: &[u32]) -> SeaValue {
    SeaValue::Array(
        ArrayType::BigInt,
        Some(Box::new(
            values
                .iter()
                .map(|value| SeaValue::BigInt(Some(i64::from(*value))))
                .collect(),
        )),
    )
}

fn first_page_cursor() -> (OffsetDateTime, Uuid) {
    let end_of_time = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(253_402_300_799);
    (end_of_time, Uuid::from_u128(u128::MAX))
}

pub(crate) fn duration_millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis())
        .unwrap_or(i64::MAX)
        .max(1)
}

pub(crate) fn duration_micros(duration: Duration) -> i64 {
    i64::try_from(duration.as_micros())
        .unwrap_or(i64::MAX)
        .max(1)
}

async fn fetch_scalar<T>(
    connection: &impl ConnectionTrait,
    statement: Statement,
) -> Result<Option<T>>
where
    T: TryGetable,
{
    match connection.query_one_raw(statement).await? {
        Some(row) => Ok(Some(row.try_get_by::<T, usize>(0)?)),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_active_task_of_a_locked_batch_is_reported_deterministically() {
        let first = Uuid::from_u128(1);
        let second = Uuid::from_u128(2);

        assert_eq!(
            offending_task(&[
                (first, "succeeded".to_owned()),
                (second, "failed".to_owned()),
            ])
            .unwrap(),
            None
        );
        assert_eq!(
            offending_task(&[
                (first, "succeeded".to_owned()),
                (second, "running".to_owned()),
            ])
            .unwrap(),
            Some((second, "running".to_owned()))
        );
        assert!(offending_task(&[(first, "unknown".to_owned())]).is_err());
    }
}
