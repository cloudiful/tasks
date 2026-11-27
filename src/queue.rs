//! The scoped queue of one namespace.
//!
//! A queue addresses the tasks of one namespace and one queue name. Every
//! operation of the queue is scoped that way, so tasks of another namespace
//! or another queue are never visible to it.
//!
//! Opening a queue never creates or alters the schema. The schema must be
//! owned by the library, otherwise the queue refuses to open.
//!
//! Every task of the library is addressed through a collection. A read takes
//! a set of identifiers, a management transition takes a set of identifiers
//! and reports one outcome per identifier, a claim takes a bounded request
//! and reports the tasks it claimed. There is no single task variant of an
//! operation.

use sea_orm::{ConnectionTrait, DatabaseConnection, TransactionTrait};
use serde_json::Value;
use std::collections::HashMap;
use std::time::Duration;
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::backoff;
use crate::config::WorkerConfig;
use crate::error::{Error, Result};
use crate::migrate::check_schema;
use crate::model::{
    Attempt, Claim, ClaimRequest, Completion, EnqueueOutcome, EnqueueRequest, FailureReport,
    ListCursor, Namespace, ProgressReport, QueueName, RecoveryRequest, RetryRequest, Task, TaskId,
    TaskKind, TaskStatus, validate_idempotency_key,
};
use crate::retention::{
    MAX_RETENTION_LIMIT, RetentionAges, RetentionConfig, retention_micros, validate_terminal_status,
};
use crate::transaction::TaskTransaction;
use crate::{idempotency, progress, store};

/// The largest number of tasks a listing returns.
pub const MAX_LIST_LIMIT: u32 = 100;

/// The largest number of attempts a listing returns per task.
pub const MAX_ATTEMPT_LIMIT: u32 = 100;

/// The largest number of tasks a recovery pass handles.
pub const MAX_RECOVERY_LIMIT: u32 = 1000;

/// The largest number of task identifiers one collection holds.
///
/// The limit bounds the input of one call and keeps its statement and its row
/// locks inside the resources of one transaction. A caller that holds more
/// identifiers passes them in several batches of a known, sorted set.
pub const MAX_TASK_COLLECTION_SIZE: usize = 512;

/// The largest lease grace an activity read accepts.
///
/// The grace widens the window in which an attempt counts as active, so a
/// larger grace reports more activity. A grace of at most one hour keeps the
/// comparison inside a bounded interval.
pub const MAX_ACTIVITY_LEASE_GRACE: Duration = Duration::from_secs(3600);

/// The largest length of a worker identifier.
pub const MAX_WORKER_ID_LENGTH: usize = 128;

/// The durable execution policy of one namespace and queue.
///
/// The policy applies to every instance that opens the same queue. A missing
/// policy row is the same as [`QueuePolicy::unlimited`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct QueuePolicy {
    /// The largest number of attempts that may run at the same time.
    ///
    /// `None` keeps the queue unlimited. `Some(limit)` must be positive and
    /// fit the integer column of the queue policy table.
    pub max_concurrent_attempts: Option<u32>,
}

impl QueuePolicy {
    /// A policy without a global concurrency limit.
    pub const fn unlimited() -> Self {
        Self {
            max_concurrent_attempts: None,
        }
    }

    fn validate(&self) -> Result<()> {
        if let Some(limit) = self.max_concurrent_attempts {
            if limit == 0 {
                return Err(Error::Validation {
                    field: "max_concurrent_attempts",
                    reason: "must be at least 1".to_owned(),
                });
            }
            if limit > i32::MAX as u32 {
                return Err(Error::Validation {
                    field: "max_concurrent_attempts",
                    reason: format!("must not exceed {}", i32::MAX),
                });
            }
        }
        Ok(())
    }
}

/// A queue of one namespace and one queue name.
#[derive(Debug, Clone)]
pub struct Queue {
    db: DatabaseConnection,
    namespace: Namespace,
    queue: QueueName,
    lease_ttl: Duration,
    instance: Uuid,
}

impl Queue {
    /// Opens a queue over a database connection.
    ///
    /// The connection must point at a database whose schema is owned by this
    /// library. The lease time to live of the claims of this queue is taken
    /// from the validated configuration.
    pub async fn open(
        db: DatabaseConnection,
        namespace: &str,
        queue: &str,
        config: &WorkerConfig,
    ) -> Result<Self> {
        config.validate()?;
        let namespace = Namespace::new(namespace)?;
        let queue = QueueName::new(queue)?;
        let info = check_schema(&db).await?;
        Ok(Self {
            db,
            namespace,
            queue,
            lease_ttl: config.lease_ttl,
            instance: info.instance_uuid(),
        })
    }

    /// The database connection of the queue.
    pub fn connection(&self) -> &DatabaseConnection {
        &self.db
    }

    /// The namespace of the queue.
    pub fn namespace(&self) -> &Namespace {
        &self.namespace
    }

    /// The queue name of the queue.
    pub fn queue(&self) -> &QueueName {
        &self.queue
    }

    /// The lease time to live of the claims of this queue.
    pub fn lease_ttl(&self) -> Duration {
        self.lease_ttl
    }

    /// Reads the durable execution policy of the queue.
    ///
    /// The policy is read from the database on every call. A queue without a
    /// stored policy is unlimited.
    pub async fn policy(&self) -> Result<QueuePolicy> {
        store::queue_policy(&self.db, &self.namespace, &self.queue).await
    }

    /// Replaces the durable execution policy of the queue.
    ///
    /// The replacement and every claim of the queue are serialized by the
    /// queue scoped transaction lock. A lower limit applies to future claims
    /// and never cancels running attempts. `None` removes the policy row and
    /// restores the unlimited behavior.
    pub async fn set_policy(&self, policy: QueuePolicy) -> Result<()> {
        policy.validate()?;
        let transaction = self.db.begin().await?;
        let outcome = self.set_policy_on(&transaction, policy).await;
        match outcome {
            Ok(()) => {
                transaction.commit().await?;
                Ok(())
            }
            Err(error) => {
                transaction.rollback().await.ok();
                Err(error)
            }
        }
    }

    /// Enqueues a set of tasks.
    ///
    /// The tasks and their wake up notification are committed together. The
    /// notification is sent once, and only when the set created at least one
    /// task.
    ///
    /// The result holds one entry per request, in the order of the requests.
    /// A request whose idempotency key already carries the same request
    /// resolves to the existing task, a request whose key already carries
    /// another request is an idempotency conflict. The outer error is a
    /// validation, a schema or a database failure of the whole set.
    pub async fn enqueue(
        &self,
        requests: &[EnqueueRequest],
    ) -> Result<Vec<Result<EnqueueOutcome>>> {
        validate_enqueue_requests(requests)?;
        let transaction = self.db.begin().await?;
        let outcome =
            idempotency::enqueue_tasks(&transaction, &self.namespace, &self.queue, requests).await;
        match outcome {
            Ok(outcomes) => {
                transaction.commit().await?;
                Ok(outcomes)
            }
            Err(error) => {
                transaction.rollback().await.ok();
                Err(error)
            }
        }
    }

    /// Enqueues a set of tasks in the transaction of the caller.
    ///
    /// The tasks and their wake up notification are only durable when the
    /// caller commits the transaction. The transaction must belong to the schema
    /// instance of this queue, otherwise the call is refused.
    ///
    /// The transaction is a SeaORM transaction or a native SQLx transaction of
    /// the caller. The library never commits or rolls it back.
    pub async fn enqueue_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        requests: &[EnqueueRequest],
    ) -> Result<Vec<Result<EnqueueOutcome>>> {
        validate_enqueue_requests(requests)?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        idempotency::enqueue_tasks(
            transaction.connection(),
            &self.namespace,
            &self.queue,
            requests,
        )
        .await
    }

    /// Reads a set of tasks of the queue.
    ///
    /// The set holds at most [`MAX_TASK_COLLECTION_SIZE`] identifiers before
    /// any database work, and duplicate identifiers are read once. A task that
    /// is absent or belongs to another namespace or another queue is omitted.
    /// The tasks are ordered by their identifier.
    pub async fn get(&self, task_ids: &[TaskId]) -> Result<Vec<Task>> {
        let task_ids = validate_task_id_set(task_ids)?;
        store::tasks_by_ids(&self.db, &self.namespace, &self.queue, &task_ids).await
    }

    /// Reads a set of tasks of the queue in the transaction of the caller.
    ///
    /// The read takes no row lock. The bounds and the omissions are the same
    /// as [`Queue::get`]. The transaction must belong to the schema instance of
    /// this queue, otherwise the call is refused.
    pub async fn get_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        task_ids: &[TaskId],
    ) -> Result<Vec<Task>> {
        let task_ids = validate_task_id_set(task_ids)?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        store::tasks_by_ids(
            transaction.connection(),
            &self.namespace,
            &self.queue,
            &task_ids,
        )
        .await
    }

    /// Reads the tasks of a set of idempotency keys in the transaction of the
    /// caller.
    ///
    /// The keys follow the validation of an enqueue key. The read is scoped to
    /// the namespace and the queue of this handle and matches the exact keys,
    /// so a key that is absent or belongs to another namespace or queue is
    /// not part of the result. Duplicate keys are read once and the tasks are
    /// ordered by their identifier.
    ///
    /// The read takes no row lock, the payload of the task stays opaque and
    /// the transaction of the caller is never committed or rolled back. The
    /// transaction must belong to the schema instance of this queue, otherwise
    /// the call is refused.
    pub async fn get_by_idempotency_key_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        idempotency_keys: &[&str],
    ) -> Result<Vec<Task>> {
        let idempotency_keys = validate_idempotency_keys(idempotency_keys)?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        store::tasks_by_idempotency_keys(
            transaction.connection(),
            &self.namespace,
            &self.queue,
            &idempotency_keys,
        )
        .await
    }

    /// Locks a set of tasks of the queue in the transaction of the caller.
    ///
    /// The tasks are locked for update in identifier order until the caller
    /// ends its transaction, so a claim, a recovery and a terminal writer of
    /// those tasks wait for the caller. A task that is absent or belongs to
    /// another namespace or another queue is omitted, like a [`Queue::get`]
    /// call that does not report it.
    ///
    /// A caller that requires every identifier to be present checks its own
    /// requirements and maps an absent task to [`Error::NotFound`] before its
    /// business writes.
    pub async fn lock_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        task_ids: &[TaskId],
    ) -> Result<Vec<Task>> {
        let task_ids = validate_task_id_set(task_ids)?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        store::lock_tasks_by_ids(
            transaction.connection(),
            &self.namespace,
            &self.queue,
            &task_ids,
        )
        .await
    }

    /// Reports whether any task of a set holds a live attempt in the
    /// transaction of the caller.
    ///
    /// Every distinct task of the set is locked for share in identifier
    /// order until the caller ends its transaction, so a claim, a recovery and
    /// a terminal writer of those tasks wait for the caller. A task that is
    /// absent or belongs to another namespace or another queue is reported as
    /// `NotFound`; the call never reports `false` for a set it could not
    /// verify. An attempt is live while it runs and its lease expires in the
    /// future of the transaction clock. The set is limited to
    /// [`MAX_TASK_COLLECTION_SIZE`] identifiers before any database work.
    pub async fn has_live_attempts_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        task_ids: &[TaskId],
    ) -> Result<bool> {
        let task_ids = validate_task_id_set(task_ids)?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        if task_ids.is_empty() {
            return Ok(false);
        }
        store::has_live_attempts(
            transaction.connection(),
            &self.namespace,
            &self.queue,
            &task_ids,
        )
        .await
    }

    /// Reads the active tasks of one kind in the transaction of the caller.
    ///
    /// A task is active when its status is queued, running or cancel
    /// requested, or when it holds a running attempt whose lease expires later
    /// than the grace of the caller before the clock of the transaction. The
    /// tasks belong to the namespace and the queue of this handle and carry
    /// the given kind. Their payload stays opaque.
    ///
    /// A set of identifiers narrows the read to those tasks. A task of the
    /// set that is absent or belongs to another namespace or another queue is
    /// reported as [`Error::NotFound`], a task of the set that carries another
    /// kind is omitted. An empty set reads nothing.
    ///
    /// The read takes no row lock. A snapshot alone does not guarantee that no
    /// task of the kind appears between the read and a later write. A caller
    /// that needs that guarantee must exclude the creation, the adoption and
    /// the reactivation of a task with its own locks, in a consistent order,
    /// before it uses this read.
    ///
    /// The read is complete or it fails. More than
    /// [`MAX_TASK_COLLECTION_SIZE`] matching tasks are refused with
    /// [`Error::Validation`] instead of truncated, so a caller never treats a
    /// partial result as an absence of activity. An empty result is a
    /// complete result.
    ///
    /// The grace must be positive and at most
    /// [`MAX_ACTIVITY_LEASE_GRACE`]. The transaction must belong to the schema
    /// instance of this queue, otherwise the call is refused.
    pub async fn active_tasks_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        kind: &TaskKind,
        task_ids: Option<&[TaskId]>,
        lease_grace: Duration,
    ) -> Result<Vec<Task>> {
        let lease_grace = validate_lease_grace(lease_grace)?;
        let task_ids = validate_optional_task_id_set(task_ids)?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        if let Some(task_ids) = task_ids.as_deref() {
            if task_ids.is_empty() {
                return Ok(Vec::new());
            }
            let present = store::task_ids_in_scope(
                transaction.connection(),
                &self.namespace,
                &self.queue,
                task_ids,
            )
            .await?;
            if present.len() != task_ids.len() {
                return Err(Error::NotFound);
            }
        }
        store::active_tasks_of_kind(
            transaction.connection(),
            &self.namespace,
            &self.queue,
            kind,
            lease_grace,
            task_ids.as_deref(),
        )
        .await
    }

    /// Lists the tasks of the queue, newest first.
    ///
    /// The listing is bounded and continues after the given cursor.
    pub async fn list(&self, cursor: Option<ListCursor>, limit: u32) -> Result<Vec<Task>> {
        let limit = validate_limit(limit, MAX_LIST_LIMIT, "limit")?;
        store::list_tasks(&self.db, &self.namespace, &self.queue, cursor, limit).await
    }

    /// Reads the attempts of a set of tasks.
    ///
    /// Every task of the set contributes at most `limit_per_task` of its
    /// attempts, the newest attempt of a task first. The attempts are ordered
    /// by the identifier of their task and then by their history. The limit
    /// must be between 1 and [`MAX_ATTEMPT_LIMIT`], the set holds at most
    /// [`MAX_TASK_COLLECTION_SIZE`] identifiers.
    pub async fn attempts(&self, task_ids: &[TaskId], limit_per_task: u32) -> Result<Vec<Attempt>> {
        let limit_per_task = validate_limit(limit_per_task, MAX_ATTEMPT_LIMIT, "limit_per_task")?;
        let task_ids = validate_task_id_set(task_ids)?;
        store::attempts_by_task_ids(
            &self.db,
            &self.namespace,
            &self.queue,
            &task_ids,
            limit_per_task,
        )
        .await
    }

    /// Reads the attempts of a set of tasks in the transaction of the caller.
    ///
    /// The bounds, the order and the omissions are the same as
    /// [`Queue::attempts`], and the read takes no row lock. The transaction
    /// must belong to the schema instance of this queue, otherwise the call is
    /// refused.
    pub async fn attempts_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        task_ids: &[TaskId],
        limit_per_task: u32,
    ) -> Result<Vec<Attempt>> {
        let limit_per_task = validate_limit(limit_per_task, MAX_ATTEMPT_LIMIT, "limit_per_task")?;
        let task_ids = validate_task_id_set(task_ids)?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        store::attempts_by_task_ids(
            transaction.connection(),
            &self.namespace,
            &self.queue,
            &task_ids,
            limit_per_task,
        )
        .await
    }

    /// Claims the ready tasks of the queue.
    ///
    /// The request bounds the number of claimed tasks and may restrict the
    /// claim to a set of identifiers. The claim holds the lease of every
    /// claimed task until it expires, and carries the fencing token of its new
    /// attempt.
    ///
    /// The transaction of the claim requires `READ COMMITTED`, so another
    /// isolation level is refused before the policy is read. The concurrency
    /// limit of the queue is respected: the claim never exceeds it.
    pub async fn claim(&self, request: &ClaimRequest<'_>) -> Result<Vec<Claim>> {
        let worker_id = validate_worker_id(request.worker_id())?;
        let limit = validate_limit(
            request.limit(),
            u32::try_from(MAX_TASK_COLLECTION_SIZE).unwrap_or(u32::MAX),
            "limit",
        )?;
        let task_ids = validate_optional_task_id_set(request.task_ids())?;
        let transaction = self.db.begin().await?;
        let outcome = self
            .claim_on(&transaction, worker_id, limit, task_ids.as_deref())
            .await;
        match outcome {
            Ok(claims) => {
                transaction.commit().await?;
                Ok(claims)
            }
            Err(error) => {
                transaction.rollback().await.ok();
                Err(error)
            }
        }
    }

    /// Claims the ready tasks of the queue in the transaction of the caller.
    ///
    /// The claims and the business write of the caller are only durable when
    /// the caller commits the transaction. The transaction must belong to the
    /// schema instance of this queue, otherwise the call is refused. The
    /// transaction must run at `READ COMMITTED`; every claim requires it, so
    /// another isolation level is refused before the policy is read.
    pub async fn claim_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        request: &ClaimRequest<'_>,
    ) -> Result<Vec<Claim>> {
        let worker_id = validate_worker_id(request.worker_id())?;
        let limit = validate_limit(
            request.limit(),
            u32::try_from(MAX_TASK_COLLECTION_SIZE).unwrap_or(u32::MAX),
            "limit",
        )?;
        let task_ids = validate_optional_task_id_set(request.task_ids())?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        self.claim_on(
            transaction.connection(),
            worker_id,
            limit,
            task_ids.as_deref(),
        )
        .await
    }

    /// Renews the leases of a set of attempts.
    ///
    /// The locks of the attempts and the renewal run in one transaction, so
    /// that the lease of every attempt is checked against the clock of the
    /// database after its lock was taken.
    ///
    /// The result holds one entry per attempt, in the order of the attempts.
    /// An attempt whose lease was lost is reported as [`Error::LeaseLost`],
    /// the other attempts of the collection keep their lease.
    pub async fn renew(&self, attempts: &[Attempt]) -> Result<Vec<Result<OffsetDateTime>>> {
        validate_attempt_set(attempts)?;
        let transaction = self.db.begin().await?;
        let outcome = self.renew_on(&transaction, attempts).await;
        match outcome {
            Ok(results) => {
                transaction.commit().await?;
                Ok(results)
            }
            Err(error) => {
                transaction.rollback().await.ok();
                Err(error)
            }
        }
    }

    /// Renews the leases of a set of attempts in the transaction of the caller.
    ///
    /// The renewal and the business write of the caller are only durable when
    /// the caller commits the transaction. The transaction must belong to the
    /// schema instance of this queue, otherwise the call is refused. The locks
    /// of the attempts are held until the caller ends its transaction, so the
    /// leases are checked against the clock of the database after the locks
    /// were taken.
    pub async fn renew_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        attempts: &[Attempt],
    ) -> Result<Vec<Result<OffsetDateTime>>> {
        validate_attempt_set(attempts)?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        self.renew_on(transaction.connection(), attempts).await
    }

    /// Writes the progress reports of a set of running attempts.
    ///
    /// The locks of the attempts and the reports run in one transaction, so
    /// that the lease of every attempt is checked against the clock of the
    /// database after its lock was taken.
    ///
    /// The result holds one entry per report, in the order of the reports. A
    /// report of an attempt that lost its lease is refused, the other reports
    /// of the collection are written.
    pub async fn report_progress(&self, reports: &[ProgressReport<'_>]) -> Result<Vec<Result<()>>> {
        validate_progress_reports(reports)?;
        let transaction = self.db.begin().await?;
        let outcome = self.report_progress_on(&transaction, reports).await;
        match outcome {
            Ok(results) => {
                transaction.commit().await?;
                Ok(results)
            }
            Err(error) => {
                transaction.rollback().await.ok();
                Err(error)
            }
        }
    }

    /// Writes the progress reports of a set of attempts in the transaction of
    /// the caller.
    ///
    /// The reports and the business write of the caller are only durable when
    /// the caller commits the transaction. The transaction must belong to the
    /// schema instance of this queue, otherwise the call is refused. The locks
    /// of the attempts are held until the caller ends its transaction.
    pub async fn report_progress_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        reports: &[ProgressReport<'_>],
    ) -> Result<Vec<Result<()>>> {
        validate_progress_reports(reports)?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        self.report_progress_on(transaction.connection(), reports)
            .await
    }

    /// Completes a set of attempts.
    ///
    /// A task whose cancellation was requested before the completion ends as
    /// cancelled and its result is discarded.
    ///
    /// The result holds one entry per completion, in the order of the
    /// completions. A completion of an attempt that lost its lease is refused,
    /// the other completions of the collection are applied.
    pub async fn complete(&self, completions: &[Completion<'_>]) -> Result<Vec<Result<Task>>> {
        validate_attempt_set_of(completions.iter().map(|item| item.attempt()))?;
        let transaction = self.db.begin().await?;
        let outcome = self.complete_on(&transaction, completions).await;
        match outcome {
            Ok(results) => {
                transaction.commit().await?;
                Ok(results)
            }
            Err(error) => {
                transaction.rollback().await.ok();
                Err(error)
            }
        }
    }

    /// Completes a set of attempts in the transaction of the caller.
    ///
    /// The completion and the business write of the caller are only durable
    /// when the caller commits the transaction. A refused completion must not
    /// be ignored, otherwise the caller commits business side effects of an
    /// attempt that lost its lease.
    pub async fn complete_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        completions: &[Completion<'_>],
    ) -> Result<Vec<Result<Task>>> {
        validate_attempt_set_of(completions.iter().map(|item| item.attempt()))?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        self.complete_on(transaction.connection(), completions)
            .await
    }

    /// Fails a set of attempts.
    ///
    /// A retryable failure schedules the task again while the budget of the
    /// task allows it, a permanent failure ends the task.
    ///
    /// The result holds one entry per failure, in the order of the failures. A
    /// failure of an attempt that lost its lease is refused, the other
    /// failures of the collection are applied.
    pub async fn fail(&self, failures: &[FailureReport<'_>]) -> Result<Vec<Result<Task>>> {
        validate_attempt_set_of(failures.iter().map(|item| item.attempt()))?;
        let transaction = self.db.begin().await?;
        let outcome = self.fail_on(&transaction, failures).await;
        match outcome {
            Ok(results) => {
                transaction.commit().await?;
                Ok(results)
            }
            Err(error) => {
                transaction.rollback().await.ok();
                Err(error)
            }
        }
    }

    /// Fails a set of attempts in the transaction of the caller.
    ///
    /// The failure and the business write of the caller are only durable when
    /// the caller commits the transaction. A refused failure must not be
    /// ignored, otherwise the caller commits business side effects of an
    /// attempt that lost its lease.
    pub async fn fail_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        failures: &[FailureReport<'_>],
    ) -> Result<Vec<Result<Task>>> {
        validate_attempt_set_of(failures.iter().map(|item| item.attempt()))?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        self.fail_on(transaction.connection(), failures).await
    }

    /// Requests the cancellation of a set of tasks.
    ///
    /// A queued task is cancelled at once, a running task is marked for
    /// cancellation, and a terminal task is reported unchanged.
    ///
    /// The result holds one entry per identifier, in the order of the
    /// identifiers. A task that is absent or belongs to another namespace or
    /// another queue is reported as [`Error::NotFound`].
    pub async fn request_cancel(&self, task_ids: &[TaskId]) -> Result<Vec<Result<Task>>> {
        let task_ids = validate_management_task_ids(task_ids)?;
        let transaction = self.db.begin().await?;
        let outcome = match self.verify_instance(&transaction).await {
            Ok(()) => self.cancel_on(&transaction, &task_ids).await,
            Err(error) => Err(error),
        };
        match outcome {
            Ok(results) => {
                transaction.commit().await?;
                Ok(results)
            }
            Err(error) => {
                transaction.rollback().await.ok();
                Err(error)
            }
        }
    }

    /// Requests the cancellation of a set of tasks in the transaction of the
    /// caller.
    ///
    /// The cancellation and the business write of the caller are only durable
    /// when the caller commits the transaction. The transaction must belong to
    /// the schema instance of this queue, otherwise the call is refused.
    pub async fn request_cancel_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        task_ids: &[TaskId],
    ) -> Result<Vec<Result<Task>>> {
        let task_ids = validate_management_task_ids(task_ids)?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        self.cancel_on(transaction.connection(), &task_ids).await
    }

    /// Requests the cooperative pause of a set of tasks.
    ///
    /// A queued task is paused at once without an attempt; a running task
    /// enters the pausing state and keeps its lease until its handler parks at
    /// a checkpoint. A task that is already pausing or paused keeps its
    /// generation. A terminal task is refused.
    ///
    /// The result holds one entry per identifier, in the order of the
    /// identifiers. A task that is absent or belongs to another namespace or
    /// another queue is reported as [`Error::NotFound`].
    pub async fn request_pause(&self, task_ids: &[TaskId]) -> Result<Vec<Result<Task>>> {
        let task_ids = validate_management_task_ids(task_ids)?;
        let transaction = self.db.begin().await?;
        let outcome = match self.verify_instance(&transaction).await {
            Ok(()) => self.pause_on(&transaction, &task_ids).await,
            Err(error) => Err(error),
        };
        match outcome {
            Ok(results) => {
                transaction.commit().await?;
                Ok(results)
            }
            Err(error) => {
                transaction.rollback().await.ok();
                Err(error)
            }
        }
    }

    /// Requests the cooperative pause of a set of tasks in the transaction of
    /// the caller.
    ///
    /// The pause and the business write of the caller are only durable when
    /// the caller commits the transaction. The transaction must belong to the
    /// schema instance of this queue, otherwise the call is refused.
    pub async fn request_pause_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        task_ids: &[TaskId],
    ) -> Result<Vec<Result<Task>>> {
        let task_ids = validate_management_task_ids(task_ids)?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        self.pause_on(transaction.connection(), &task_ids).await
    }

    /// Resumes a set of pausing or paused tasks.
    ///
    /// A running task keeps its lease and stops reporting a pause; a parked
    /// task is queued again with its available time and attempt history
    /// unchanged. A resume of an unpaused task is an idempotent no-op.
    ///
    /// The result holds one entry per identifier, in the order of the
    /// identifiers. A task that is absent or belongs to another namespace or
    /// another queue is reported as [`Error::NotFound`].
    pub async fn resume(&self, task_ids: &[TaskId]) -> Result<Vec<Result<Task>>> {
        let task_ids = validate_management_task_ids(task_ids)?;
        let transaction = self.db.begin().await?;
        let outcome = match self.verify_instance(&transaction).await {
            Ok(()) => self.resume_on(&transaction, &task_ids).await,
            Err(error) => Err(error),
        };
        match outcome {
            Ok(results) => {
                transaction.commit().await?;
                Ok(results)
            }
            Err(error) => {
                transaction.rollback().await.ok();
                Err(error)
            }
        }
    }

    /// Resumes a set of tasks in the transaction of the caller.
    ///
    /// The resume and the business write of the caller are only durable when
    /// the caller commits the transaction. The transaction must belong to the
    /// schema instance of this queue, otherwise the call is refused.
    pub async fn resume_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        task_ids: &[TaskId],
    ) -> Result<Vec<Result<Task>>> {
        let task_ids = validate_management_task_ids(task_ids)?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        self.resume_on(transaction.connection(), &task_ids).await
    }

    /// Seals a set of attempts as parked pause checkpoints.
    ///
    /// Every attempt must still hold its unexpired lease and fencing token. A
    /// parked attempt is queued again and does not consume the failure budget.
    /// A park that races a resume leaves the task claimable, a cancellation
    /// that was requested before the park wins.
    ///
    /// The result holds one entry per attempt, in the order of the attempts.
    /// An attempt that lost its lease is reported as [`Error::LeaseLost`], an
    /// attempt whose task moved on reports
    /// [`Error::PauseGenerationMismatch`], the other attempts of the
    /// collection are parked.
    pub async fn park_paused(&self, attempts: &[Attempt]) -> Result<Vec<Result<Task>>> {
        validate_attempt_set(attempts)?;
        let transaction = self.db.begin().await?;
        let outcome = self.park_on(&transaction, attempts).await;
        match outcome {
            Ok(results) => {
                transaction.commit().await?;
                Ok(results)
            }
            Err(error) => {
                transaction.rollback().await.ok();
                Err(error)
            }
        }
    }

    /// Seals a set of parked pause checkpoints in the transaction of the
    /// caller.
    ///
    /// The park and the business write of the caller are only durable when the
    /// caller commits the transaction. A refused park must not be ignored,
    /// otherwise the caller commits business side effects of an attempt that
    /// lost its lease.
    pub async fn park_paused_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        attempts: &[Attempt],
    ) -> Result<Vec<Result<Task>>> {
        validate_attempt_set(attempts)?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        self.park_on(transaction.connection(), attempts).await
    }

    /// Releases a set of attempts without spending their budget.
    ///
    /// The release hands the tasks of stopped workers back to the queue. Every
    /// attempt must be the one of the caller: it must still run, its lease
    /// must not have expired and its fencing token must be the current one.
    /// The task becomes queued and immediately claimable, without a backoff,
    /// and the failure budget of the task does not change. The attempt keeps
    /// its place in the history of the task.
    ///
    /// `worker_id` is the identity of the caller that stops the work. It is
    /// supplied by the application and matched against the worker of the
    /// attempt independently, so the attempt of another worker is never
    /// released, also when the attempt was read from the queue. The identity
    /// is an execution identity of the application, not an authentication
    /// boundary.
    ///
    /// A cancellation that was requested before the release wins, a task that
    /// waits for a cooperative pause stays paused and unclaimable. A release
    /// that was already applied by the same owner is a read only replay, it
    /// returns the current task of the task and changes nothing. A replay
    /// never seals or queues a newer attempt of the task.
    ///
    /// The caller must stop the work of the attempts before it releases them.
    /// The library never releases an attempt of a running worker.
    ///
    /// The result holds one entry per attempt, in the order of the attempts.
    /// An attempt that lost its lease is reported as [`Error::LeaseLost`], the
    /// other attempts of the collection are released.
    pub async fn release(
        &self,
        attempts: &[Attempt],
        worker_id: &str,
    ) -> Result<Vec<Result<Task>>> {
        let worker_id = validate_worker_id(worker_id)?;
        validate_attempt_set(attempts)?;
        let transaction = self.db.begin().await?;
        let outcome = self.release_on(&transaction, attempts, worker_id).await;
        match outcome {
            Ok(results) => {
                transaction.commit().await?;
                Ok(results)
            }
            Err(error) => {
                transaction.rollback().await.ok();
                Err(error)
            }
        }
    }

    /// Releases a set of attempts in the transaction of the caller.
    ///
    /// The release and the business write of the caller are only durable when
    /// the caller commits the transaction. The transaction must belong to the
    /// schema instance of this queue, otherwise the call is refused. A refused
    /// release must not be ignored, otherwise the caller commits business side
    /// effects of an attempt that lost its lease.
    ///
    /// The identity of the caller is matched like in [`Queue::release`].
    pub async fn release_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        attempts: &[Attempt],
        worker_id: &str,
    ) -> Result<Vec<Result<Task>>> {
        let worker_id = validate_worker_id(worker_id)?;
        validate_attempt_set(attempts)?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        self.release_on(transaction.connection(), attempts, worker_id)
            .await
    }

    /// Schedules failed tasks again with a larger budget.
    ///
    /// The new budget of a task is the number of the attempts that ran plus
    /// the additional attempts of its own request. An unused budget of the task
    /// is not granted again, so the budget can shrink.
    ///
    /// The attempt history of the task and its request stay untouched. A task
    /// that is not failed is not retried.
    ///
    /// The result holds one entry per request, in the order of the requests.
    /// A task that is absent or belongs to another namespace or another queue
    /// is reported as [`Error::NotFound`], a task that is not failed is
    /// reported as [`Error::InvalidTaskState`].
    pub async fn retry_failed(&self, requests: &[RetryRequest]) -> Result<Vec<Result<Task>>> {
        let requests = validate_retry_requests(requests)?;
        let transaction = self.db.begin().await?;
        let outcome = match self.verify_instance(&transaction).await {
            Ok(()) => self.retry_failed_on(&transaction, &requests).await,
            Err(error) => Err(error),
        };
        match outcome {
            Ok(results) => {
                transaction.commit().await?;
                Ok(results)
            }
            Err(error) => {
                transaction.rollback().await.ok();
                Err(error)
            }
        }
    }

    /// Schedules failed tasks again with a larger budget in the transaction
    /// of the caller.
    ///
    /// The retry and the business write of the caller are only durable when
    /// the caller commits the transaction. The transaction must belong to the
    /// schema instance of this queue, otherwise the call is refused.
    pub async fn retry_failed_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        requests: &[RetryRequest],
    ) -> Result<Vec<Result<Task>>> {
        let requests = validate_retry_requests(requests)?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        self.retry_failed_on(transaction.connection(), &requests)
            .await
    }

    /// Deletes a set of terminal tasks of the queue.
    ///
    /// Only a task whose status is succeeded, failed or cancelled is deleted.
    /// A task of the queue that is still active refuses the whole set with
    /// [`Error::InvalidTaskState`], and no task of the set is deleted then. A
    /// task that is absent or belongs to another namespace or another queue is
    /// omitted, so a repeated deletion is harmless.
    ///
    /// The present tasks of the set are locked in identifier order before
    /// their status is read, so a concurrent retry or claim either completes
    /// before the check or waits for the deletion. The attempt history of a
    /// deleted task is removed by the foreign key cascade.
    ///
    /// The set holds at most [`MAX_TASK_COLLECTION_SIZE`] identifiers,
    /// duplicates are deleted once and the result holds the identifiers of the
    /// deleted tasks, sorted.
    ///
    /// The deletion is permanent: the payload, the result and the attempt
    /// history disappear, a deleted failure cannot be retried and its
    /// idempotency key becomes free for a later enqueue.
    pub async fn delete(&self, task_ids: &[TaskId]) -> Result<Vec<TaskId>> {
        let task_ids = validate_task_id_set(task_ids)?;
        let transaction = self.db.begin().await?;
        let outcome = self.delete_on(&transaction, &task_ids).await;
        match outcome {
            Ok(deleted) => {
                transaction.commit().await?;
                Ok(deleted)
            }
            Err(error) => {
                transaction.rollback().await.ok();
                Err(error)
            }
        }
    }

    /// Deletes a set of terminal tasks in the transaction of the caller.
    ///
    /// The deletion is only durable when the caller commits the transaction.
    /// The transaction must belong to the schema instance of this queue,
    /// otherwise the call is refused. The scope, the status and the bounds are
    /// the same as [`Queue::delete`].
    pub async fn delete_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        task_ids: &[TaskId],
    ) -> Result<Vec<TaskId>> {
        let task_ids = validate_task_id_set(task_ids)?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        self.delete_on(transaction.connection(), &task_ids).await
    }

    /// Deletes a bounded batch of old terminal tasks of one status.
    ///
    /// The status must be succeeded, failed or cancelled. A task is eligible
    /// when it carries that status and its `finished_at` is older than
    /// `older_than` before the clock of the database; a terminal task without
    /// `finished_at` is never eligible. The oldest eligible tasks are locked
    /// with `FOR UPDATE SKIP LOCKED` and deleted in one transaction, so
    /// concurrent retention instances skip the same rows instead of blocking.
    ///
    /// The limit must be between 1 and [`MAX_RETENTION_LIMIT`]. The result
    /// holds the identifiers of the deleted tasks ordered by `finished_at` and
    /// id. A full batch does not promise that no further candidate remains.
    ///
    /// The deletion has the permanent effects of [`Queue::delete`].
    pub async fn prune_terminal(
        &self,
        status: TaskStatus,
        older_than: Duration,
        limit: u32,
    ) -> Result<Vec<TaskId>> {
        let ages = prune_ages(status, older_than)?;
        let limit = validate_limit(limit, MAX_RETENTION_LIMIT, "limit")?;
        let transaction = self.db.begin().await?;
        let outcome = self.prune_terminal_on(&transaction, ages, limit).await;
        match outcome {
            Ok(deleted) => {
                transaction.commit().await?;
                Ok(deleted)
            }
            Err(error) => {
                transaction.rollback().await.ok();
                Err(error)
            }
        }
    }

    /// Deletes old terminal tasks of one status in the transaction of the
    /// caller.
    ///
    /// The deletion is only durable when the caller commits the transaction.
    /// The transaction must belong to the schema instance of this queue,
    /// otherwise the call is refused. The selection and the permanent effects
    /// are the same as [`Queue::prune_terminal`].
    pub async fn prune_terminal_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        status: TaskStatus,
        older_than: Duration,
        limit: u32,
    ) -> Result<Vec<TaskId>> {
        let ages = prune_ages(status, older_than)?;
        let limit = validate_limit(limit, MAX_RETENTION_LIMIT, "limit")?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        self.prune_terminal_on(transaction.connection(), ages, limit)
            .await
    }

    /// Runs the opt-in retention of terminal tasks until the token is
    /// cancelled.
    ///
    /// Nothing is deleted before a full interval elapsed. Each following cycle
    /// deletes at most [`RetentionConfig::max_per_cycle`] tasks in total across
    /// the enabled statuses, choosing the globally oldest eligible tasks, so a
    /// single enabled status never spends the whole budget while another is
    /// old enough for deletion.
    ///
    /// Cancellation is observed between cycles: a running cycle completes its
    /// transaction and the call then returns `Ok(())`. An error of any cycle is
    /// returned to the caller and the caller owns the future, its supervision
    /// and any logging. The library starts no retention on migration, on
    /// opening a queue or with a worker.
    pub async fn run_retention(
        &self,
        config: RetentionConfig,
        shutdown: CancellationToken,
    ) -> Result<()> {
        config.validate()?;
        let ages = config.ages()?;
        let interval = config.interval();
        let limit = config.max_per_cycle();
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => return Ok(()),
                _ = tokio::time::sleep(interval) => {}
            }
            if shutdown.is_cancelled() {
                return Ok(());
            }
            let transaction = self.db.begin().await?;
            let outcome = self.prune_terminal_on(&transaction, ages, limit).await;
            match outcome {
                Ok(_) => transaction.commit().await?,
                Err(error) => {
                    transaction.rollback().await.ok();
                    return Err(error);
                }
            }
            if shutdown.is_cancelled() {
                return Ok(());
            }
        }
    }

    /// Seals the attempts whose lease expired and schedules their tasks again.
    ///
    /// The pass is bounded and only touches the tasks of this queue. A set of
    /// identifiers restricts the pass to those tasks, the pass never falls back
    /// to another task. A task whose cancellation was requested ends as
    /// cancelled, a task without remaining budget ends as failed.
    pub async fn recover_expired(&self, request: &RecoveryRequest<'_>) -> Result<Vec<Task>> {
        let limit = validate_limit(request.limit(), MAX_RECOVERY_LIMIT, "limit")?;
        let task_ids = validate_optional_task_id_set(request.task_ids())?;
        self.recover_expired_on(&self.db, limit, task_ids.as_deref())
            .await
    }

    /// Seals the attempts whose lease expired and schedules their tasks again
    /// in the transaction of the caller.
    ///
    /// The recovery and the business write of the caller are only durable when
    /// the caller commits the transaction. The transaction must belong to the
    /// schema instance of this queue, otherwise the call is refused.
    pub async fn recover_expired_in(
        &self,
        transaction: impl Into<TaskTransaction<'_>>,
        request: &RecoveryRequest<'_>,
    ) -> Result<Vec<Task>> {
        let limit = validate_limit(request.limit(), MAX_RECOVERY_LIMIT, "limit")?;
        let task_ids = validate_optional_task_id_set(request.task_ids())?;
        let transaction = transaction.into();
        self.verify_instance(transaction.connection()).await?;
        self.recover_expired_on(transaction.connection(), limit, task_ids.as_deref())
            .await
    }

    async fn set_policy_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        policy: QueuePolicy,
    ) -> Result<()> {
        store::lock_queue(connection, &self.namespace, &self.queue).await?;
        match policy.max_concurrent_attempts {
            Some(limit) => {
                let limit = i32::try_from(limit).map_err(|_| Error::Validation {
                    field: "max_concurrent_attempts",
                    reason: format!("must not exceed {}", i32::MAX),
                })?;
                store::set_queue_policy(connection, &self.namespace, &self.queue, limit).await
            }
            None => store::clear_queue_policy(connection, &self.namespace, &self.queue).await,
        }
    }

    /// Whether the captured attempt already holds a terminal seal.
    ///
    /// The check is scoped to the namespace, the queue, the task, the attempt
    /// and its fencing token, so a terminal of another attempt never matches.
    pub(crate) async fn attempt_is_sealed(&self, attempt: &Attempt) -> Result<bool> {
        store::attempt_is_sealed(&self.db, &self.namespace, &self.queue, attempt).await
    }

    async fn claim_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        worker_id: &str,
        limit: u32,
        task_ids: Option<&[Uuid]>,
    ) -> Result<Vec<Claim>> {
        store::claim_tasks(
            connection,
            &self.namespace,
            &self.queue,
            worker_id,
            self.lease_ttl,
            limit,
            task_ids,
        )
        .await
    }

    async fn renew_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        attempts: &[Attempt],
    ) -> Result<Vec<Result<OffsetDateTime>>> {
        let refs: Vec<&Attempt> = attempts.iter().collect();
        let locked = self.lock_attempt_collection(connection, &refs).await?;
        let mut writes = Vec::new();
        let mut refused = vec![None; attempts.len()];
        for (index, attempt) in attempts.iter().enumerate() {
            match classify_attempt(attempt, &locked, None) {
                AttemptVerdict::Ready => writes.push(store::AttemptWrite::new(attempt)),
                AttemptVerdict::Refused(refusal) => refused[index] = Some(refusal),
                AttemptVerdict::Replay => refused[index] = Some(Refusal::LeaseLost),
            }
        }
        let renewed = store::renew_attempts(connection, &writes, self.lease_ttl).await?;
        let renewed: HashMap<Uuid, OffsetDateTime> = renewed.into_iter().collect();
        let mut results = Vec::with_capacity(attempts.len());
        for (index, attempt) in attempts.iter().enumerate() {
            if let Some(refusal) = refused[index].take() {
                results.push(Err(refusal.into_error(attempt.task_id().as_uuid())));
                continue;
            }
            match renewed.get(&attempt.id().as_uuid()) {
                Some(expiry) => results.push(Ok(*expiry)),
                None => results.push(Err(Error::LeaseLost {
                    task_id: attempt.task_id().as_uuid(),
                })),
            }
        }
        Ok(results)
    }

    async fn report_progress_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        reports: &[ProgressReport<'_>],
    ) -> Result<Vec<Result<()>>> {
        // Every collection takes the same path: the tasks of the attempts are
        // locked before the attempts, so a report never holds an attempt
        // lock without the task lock of its task. A failure of the statement
        // is a failure of the whole collection, only the refusal of an
        // attempt is reported per attempt.
        let attempts: Vec<&Attempt> = reports.iter().map(|report| report.attempt()).collect();
        let locked = self.lock_attempt_collection(connection, &attempts).await?;
        let mut writes = Vec::new();
        let mut payloads = Vec::new();
        let mut refused = vec![None; reports.len()];
        for (index, report) in reports.iter().enumerate() {
            match classify_attempt(report.attempt(), &locked, None) {
                AttemptVerdict::Ready => {
                    writes.push(store::AttemptWrite::new(report.attempt()));
                    payloads.push(progress::progress_payload(report.report()));
                }
                AttemptVerdict::Refused(refusal) => refused[index] = Some(refusal),
                AttemptVerdict::Replay => refused[index] = Some(Refusal::LeaseLost),
            }
        }
        let written = store::report_progress_attempts(connection, &writes, &payloads).await?;
        let written: std::collections::HashSet<Uuid> = written.into_iter().collect();
        let mut results = Vec::with_capacity(reports.len());
        for (index, report) in reports.iter().enumerate() {
            if let Some(refusal) = refused[index].take() {
                results.push(Err(refusal.into_error(report.attempt().task_id().as_uuid())));
                continue;
            }
            if written.contains(&report.attempt().id().as_uuid()) {
                results.push(Ok(()));
            } else {
                results.push(Err(Error::LeaseLost {
                    task_id: report.attempt().task_id().as_uuid(),
                }));
            }
        }
        Ok(results)
    }

    async fn complete_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        completions: &[Completion<'_>],
    ) -> Result<Vec<Result<Task>>> {
        let attempts: Vec<&Attempt> = completions.iter().map(|item| item.attempt()).collect();
        let locked = self.lock_attempt_collection(connection, &attempts).await?;
        let mut writes = Vec::new();
        let mut payloads = Vec::new();
        let mut refused = vec![None; completions.len()];
        for (index, completion) in completions.iter().enumerate() {
            match classify_attempt(completion.attempt(), &locked, None) {
                AttemptVerdict::Ready => {
                    writes.push(store::AttemptWrite::new(completion.attempt()));
                    payloads.push(completion_payload(completion.result()));
                }
                AttemptVerdict::Refused(refusal) => refused[index] = Some(refusal),
                AttemptVerdict::Replay => refused[index] = Some(Refusal::LeaseLost),
            }
        }
        let applied = store::complete_attempts(connection, &writes, &payloads).await?;
        Ok(task_results(&attempts, &refused, applied))
    }

    async fn fail_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        failures: &[FailureReport<'_>],
    ) -> Result<Vec<Result<Task>>> {
        let attempts: Vec<&Attempt> = failures.iter().map(|item| item.attempt()).collect();
        let locked = self.lock_attempt_collection(connection, &attempts).await?;
        let mut writes = Vec::new();
        let mut payloads = Vec::new();
        let mut refused = vec![None; failures.len()];
        for (index, failure) in failures.iter().enumerate() {
            match classify_attempt(failure.attempt(), &locked, None) {
                AttemptVerdict::Ready => {
                    let task = locked
                        .tasks
                        .get(&failure.attempt().task_id().as_uuid())
                        .expect("the task of a locked attempt is locked");
                    let delay = backoff::delay_for(
                        task.retry_initial_delay(),
                        task.retry_max_delay(),
                        failure.attempt().attempt_number(),
                    );
                    writes.push(store::AttemptWrite::new(failure.attempt()));
                    payloads.push(failure_payload(
                        failure.failure().error(),
                        failure.failure().is_retryable(),
                        store::duration_micros(delay),
                    ));
                }
                AttemptVerdict::Refused(refusal) => refused[index] = Some(refusal),
                AttemptVerdict::Replay => refused[index] = Some(Refusal::LeaseLost),
            }
        }
        let applied = store::fail_attempts(connection, &writes, &payloads).await?;
        Ok(task_results(&attempts, &refused, applied))
    }

    /// Locks the tasks and the attempts of a collection.
    ///
    /// The tasks are locked before the attempts, so that every operation of a
    /// task takes its locks in the same order.
    async fn lock_attempt_collection<C: ConnectionTrait>(
        &self,
        connection: &C,
        attempts: &[&Attempt],
    ) -> Result<LockedAttempts> {
        let attempt_ids: Vec<Uuid> = attempts
            .iter()
            .map(|attempt| attempt.id().as_uuid())
            .collect();
        let task_ids: Vec<Uuid> = attempts
            .iter()
            .map(|attempt| attempt.task_id().as_uuid())
            .collect();
        let tasks =
            store::lock_tasks_by_ids(connection, &self.namespace, &self.queue, &task_ids).await?;
        let locked =
            store::lock_attempts_by_ids(connection, &self.namespace, &self.queue, &attempt_ids)
                .await?;
        Ok(LockedAttempts {
            tasks: tasks
                .into_iter()
                .map(|task| (task.id().as_uuid(), task))
                .collect(),
            attempts: locked
                .into_iter()
                .map(|attempt| (attempt.id, attempt))
                .collect(),
        })
    }

    async fn cancel_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        task_ids: &[Uuid],
    ) -> Result<Vec<Result<Task>>> {
        let locked =
            store::lock_tasks_by_ids(connection, &self.namespace, &self.queue, task_ids).await?;
        let updated =
            store::cancel_tasks(connection, &self.namespace, &self.queue, task_ids).await?;
        Ok(transition_outcomes(task_ids, &locked, &updated, |task| {
            Ok(task.clone())
        }))
    }

    async fn pause_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        task_ids: &[Uuid],
    ) -> Result<Vec<Result<Task>>> {
        store::lock_queue(connection, &self.namespace, &self.queue).await?;
        let locked =
            store::lock_tasks_by_ids(connection, &self.namespace, &self.queue, task_ids).await?;
        let updated =
            store::pause_tasks(connection, &self.namespace, &self.queue, task_ids).await?;
        Ok(transition_outcomes(task_ids, &locked, &updated, |task| {
            if matches!(task.status(), TaskStatus::Queued | TaskStatus::Running) {
                Ok(task.clone())
            } else {
                Err(Error::InvalidTaskState {
                    task_id: task.id().as_uuid(),
                    status: task.status().to_string(),
                    action: "paused",
                })
            }
        }))
    }

    async fn resume_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        task_ids: &[Uuid],
    ) -> Result<Vec<Result<Task>>> {
        store::lock_queue(connection, &self.namespace, &self.queue).await?;
        let locked =
            store::lock_tasks_by_ids(connection, &self.namespace, &self.queue, task_ids).await?;
        let updated =
            store::resume_tasks(connection, &self.namespace, &self.queue, task_ids).await?;
        // A resume that makes a queued task claimable wakes the workers once
        // for the whole collection, in the same transaction. A running task
        // stays running and a no-op resume applies no row, so neither notifies.
        if updated
            .iter()
            .any(|task| task.status() == TaskStatus::Queued)
        {
            store::notify_ready(connection).await?;
        }
        Ok(transition_outcomes(task_ids, &locked, &updated, |task| {
            if matches!(task.status(), TaskStatus::Queued | TaskStatus::Running) {
                Ok(task.clone())
            } else {
                Err(Error::InvalidTaskState {
                    task_id: task.id().as_uuid(),
                    status: task.status().to_string(),
                    action: "resumed",
                })
            }
        }))
    }

    async fn park_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        attempts: &[Attempt],
    ) -> Result<Vec<Result<Task>>> {
        let refs: Vec<&Attempt> = attempts.iter().collect();
        let locked = self.lock_attempt_collection(connection, &refs).await?;
        let mut writes = Vec::new();
        let mut refused = vec![None; attempts.len()];
        for (index, attempt) in attempts.iter().enumerate() {
            match classify_attempt(attempt, &locked, None) {
                AttemptVerdict::Ready => {
                    // The attempt of a task that moved on cannot park against
                    // the pause generation of its task.
                    let generation = locked
                        .tasks
                        .get(&attempt.task_id().as_uuid())
                        .map(|task| task.pause_generation());
                    if let Some(expected) = generation
                        && attempt.pause_generation() > expected
                    {
                        refused[index] = Some(Refusal::PauseMismatch {
                            expected,
                            found: attempt.pause_generation(),
                        });
                        continue;
                    }
                    writes.push(store::AttemptWrite::new(attempt));
                }
                AttemptVerdict::Refused(refusal) => refused[index] = Some(refusal),
                AttemptVerdict::Replay => refused[index] = Some(Refusal::LeaseLost),
            }
        }
        let applied = store::park_paused_attempts(connection, &writes).await?;
        Ok(task_results(&refs, &refused, applied))
    }

    async fn release_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        attempts: &[Attempt],
        worker_id: &str,
    ) -> Result<Vec<Result<Task>>> {
        let refs: Vec<&Attempt> = attempts.iter().collect();
        let locked = self.lock_attempt_collection(connection, &refs).await?;
        let mut writes = Vec::new();
        let mut refused = vec![None; attempts.len()];
        let mut replays: Vec<Option<Task>> = vec![None; attempts.len()];
        for (index, attempt) in attempts.iter().enumerate() {
            match classify_attempt(attempt, &locked, Some(worker_id)) {
                AttemptVerdict::Ready => writes.push(store::AttemptWrite::new(attempt)),
                AttemptVerdict::Replay => {
                    // The release was already applied by the same owner, the
                    // replay reads the current task of the task and changes
                    // nothing.
                    replays[index] = locked.tasks.get(&attempt.task_id().as_uuid()).cloned();
                }
                AttemptVerdict::Refused(refusal) => refused[index] = Some(refusal),
            }
        }
        let applied = store::release_attempts(connection, &writes, worker_id).await?;
        let applied: HashMap<Uuid, Task> = applied.into_iter().collect();
        let mut requeued = false;
        let mut results = Vec::with_capacity(attempts.len());
        for (index, attempt) in attempts.iter().enumerate() {
            if let Some(task) = replays[index].clone() {
                results.push(Ok(task));
                continue;
            }
            if let Some(refusal) = refused[index].take() {
                results.push(Err(refusal.into_error(attempt.task_id().as_uuid())));
                continue;
            }
            match applied.get(&attempt.id().as_uuid()) {
                Some(task) => {
                    // A genuine release queues the task, also when the task
                    // stays paused: the wake up notification tells the workers
                    // that the state of the task changed, not that the task is
                    // claimable.
                    if matches!(task.status(), TaskStatus::Queued) {
                        requeued = true;
                    }
                    results.push(Ok(task.clone()));
                }
                None => results.push(Err(Error::LeaseLost {
                    task_id: attempt.task_id().as_uuid(),
                })),
            }
        }
        if requeued {
            store::notify_ready(connection).await?;
        }
        Ok(results)
    }

    async fn retry_failed_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        requests: &[(Uuid, u32)],
    ) -> Result<Vec<Result<Task>>> {
        let task_ids: Vec<Uuid> = requests.iter().map(|(task_id, _)| *task_id).collect();
        let additional: Vec<u32> = requests.iter().map(|(_, attempts)| *attempts).collect();
        let locked =
            store::lock_tasks_by_ids(connection, &self.namespace, &self.queue, &task_ids).await?;
        let updated = store::retry_failed_tasks(
            connection,
            &self.namespace,
            &self.queue,
            &task_ids,
            &additional,
        )
        .await?;
        // A successful retry queues the task, so the collection wakes the
        // workers once in the same transaction. A failed, absent or refused
        // task applies no row and notifies nothing.
        if !updated.is_empty() {
            store::notify_ready(connection).await?;
        }
        Ok(transition_outcomes(&task_ids, &locked, &updated, |task| {
            Err(Error::InvalidTaskState {
                task_id: task.id().as_uuid(),
                status: task.status().to_string(),
                action: "retry",
            })
        }))
    }

    async fn delete_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        task_ids: &[Uuid],
    ) -> Result<Vec<TaskId>> {
        self.verify_instance(connection).await?;
        if task_ids.is_empty() {
            return Ok(Vec::new());
        }
        store::delete_tasks_by_ids(connection, &self.namespace, &self.queue, task_ids).await
    }

    async fn prune_terminal_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        ages: RetentionAges,
        limit: u32,
    ) -> Result<Vec<TaskId>> {
        self.verify_instance(connection).await?;
        store::prune_terminal_tasks(connection, &self.namespace, &self.queue, ages, limit).await
    }

    async fn recover_expired_on<C: ConnectionTrait>(
        &self,
        connection: &C,
        limit: u32,
        task_ids: Option<&[Uuid]>,
    ) -> Result<Vec<Task>> {
        store::recover_expired_tasks(connection, &self.namespace, &self.queue, limit, task_ids)
            .await
    }

    async fn verify_instance<C: ConnectionTrait>(&self, connection: &C) -> Result<()> {
        store::verify_instance(connection, self.instance).await
    }
}

/// The locked tasks and attempts of a collection of attempts.
struct LockedAttempts {
    /// The tasks of the scope, keyed by their identifier.
    tasks: HashMap<Uuid, Task>,
    /// The attempts of the scope, keyed by their identifier.
    attempts: HashMap<Uuid, store::LockedAttempt>,
}

/// The verdict of one attempt of a collection.
enum AttemptVerdict {
    /// The attempt may be written.
    Ready,
    /// The attempt was already released by its owner, the write of the attempt
    /// is a read only replay.
    Replay,
    /// The attempt is refused.
    Refused(Refusal),
}

/// The reason why an attempt of a collection is refused.
#[derive(Clone)]
enum Refusal {
    /// The task of the attempt is absent or out of scope.
    NotFound,
    /// The caller no longer owns the lease of the attempt.
    LeaseLost,
    /// The attempt cannot park against the pause generation of its task.
    PauseMismatch {
        /// The pause generation of the task.
        expected: i64,
        /// The pause generation that the attempt captured.
        found: i64,
    },
}

impl Refusal {
    /// The error of the refusal.
    fn into_error(self, task_id: Uuid) -> Error {
        match self {
            Refusal::NotFound => Error::NotFound,
            Refusal::LeaseLost => Error::LeaseLost { task_id },
            Refusal::PauseMismatch { expected, found } => Error::PauseGenerationMismatch {
                task_id,
                expected,
                found,
            },
        }
    }
}

/// The status of an attempt that still runs.
const ATTEMPT_RUNNING: &str = "running";

/// The status of an attempt that its owner released.
const ATTEMPT_RELEASED: &str = "released";

/// The verdict of one attempt of a collection.
///
/// The task of the attempt must be in the scope of the queue, the attempt must
/// belong to the task, it must carry the fencing token of the caller and it
/// must still run. The identity of the caller is matched against the worker
/// of the attempt, it is never derived from the attempt itself.
fn classify_attempt(
    attempt: &Attempt,
    locked: &LockedAttempts,
    worker_id: Option<&str>,
) -> AttemptVerdict {
    let task_id = attempt.task_id().as_uuid();
    if !locked.tasks.contains_key(&task_id) {
        return AttemptVerdict::Refused(Refusal::NotFound);
    }
    let Some(row) = locked.attempts.get(&attempt.id().as_uuid()) else {
        return AttemptVerdict::Refused(Refusal::LeaseLost);
    };
    if row.task_id != task_id || row.fencing_token != attempt.fencing_token().as_uuid() {
        return AttemptVerdict::Refused(Refusal::LeaseLost);
    }
    if let Some(worker) = worker_id {
        if !attempt.is_owned_by(worker) {
            return AttemptVerdict::Refused(Refusal::LeaseLost);
        }
        if row.status == ATTEMPT_RELEASED && row.worker_id == worker {
            return AttemptVerdict::Replay;
        }
    }
    if row.status != ATTEMPT_RUNNING {
        return AttemptVerdict::Refused(Refusal::LeaseLost);
    }
    AttemptVerdict::Ready
}

/// The outcome of a write of a collection of attempts.
///
/// The result holds one entry per attempt, in the order of the attempts. An
/// attempt that the write refused reports the refusal of the caller, an
/// attempt that the statement of the write refused reports the lost lease.
fn task_results(
    attempts: &[&Attempt],
    refused: &[Option<Refusal>],
    applied: Vec<(Uuid, Task)>,
) -> Vec<Result<Task>> {
    let applied: HashMap<Uuid, Task> = applied.into_iter().collect();
    let mut results = Vec::with_capacity(attempts.len());
    for (index, attempt) in attempts.iter().enumerate() {
        if let Some(refusal) = refused[index].clone() {
            results.push(Err(refusal.into_error(attempt.task_id().as_uuid())));
            continue;
        }
        match applied.get(&attempt.id().as_uuid()) {
            Some(task) => results.push(Ok(task.clone())),
            None => results.push(Err(Error::LeaseLost {
                task_id: attempt.task_id().as_uuid(),
            })),
        }
    }
    results
}

/// The payload of a completion.
///
/// The payload carries the result of the completion and whether the completion
/// carries a result at all.
fn completion_payload(result: Option<&Value>) -> Value {
    match result {
        Some(value) => serde_json::json!({ "present": true, "value": value }),
        None => serde_json::json!({ "present": false, "value": Value::Null }),
    }
}

/// The payload of a failure.
///
/// The payload carries the error of the failure, whether the failure carries
/// an error at all, whether the failure may be retried and the delay of the
/// retry.
fn failure_payload(error: Option<&Value>, retryable: bool, delay: i64) -> Value {
    serde_json::json!({
        "present": error.is_some(),
        "value": error.cloned().unwrap_or(Value::Null),
        "retryable": retryable,
        "delay": delay,
    })
}

/// The identifiers of a collection of attempts.
///
/// A write addresses every attempt once, so a collection that names the same
/// attempt twice is refused.
fn validate_attempt_set(attempts: &[Attempt]) -> Result<Vec<Uuid>> {
    let ids: Vec<Uuid> = attempts
        .iter()
        .map(|attempt| attempt.id().as_uuid())
        .collect();
    validate_attempt_ids(&ids)
}

/// The identifiers of a collection of attempts.
fn validate_attempt_set_of<'a>(attempts: impl Iterator<Item = &'a Attempt>) -> Result<Vec<Uuid>> {
    let ids: Vec<Uuid> = attempts.map(|attempt| attempt.id().as_uuid()).collect();
    validate_attempt_ids(&ids)
}

/// The identifiers of a collection of attempts.
///
/// The collection is bounded and free of duplicates, so a collection that
/// names the same attempt twice is refused before any database work.
fn validate_attempt_ids(ids: &[Uuid]) -> Result<Vec<Uuid>> {
    if ids.len() > MAX_TASK_COLLECTION_SIZE {
        return Err(Error::Validation {
            field: "attempts",
            reason: format!("must not exceed {MAX_TASK_COLLECTION_SIZE} attempts"),
        });
    }
    let mut sorted = ids.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    if sorted.len() != ids.len() {
        return Err(Error::Validation {
            field: "attempts",
            reason: "must not name the same attempt twice".to_owned(),
        });
    }
    Ok(ids.to_vec())
}

/// The reports of a collection of progress reports.
///
/// Every report is validated before any database work.
fn validate_progress_reports(reports: &[ProgressReport<'_>]) -> Result<Vec<Uuid>> {
    for report in reports {
        report.report().validate()?;
    }
    validate_attempt_set_of(reports.iter().map(|report| report.attempt()))
}

/// The outcome of a management transition for every requested identifier.
///
/// A task that the transition changed reports the new task, a task that the
/// transition refused reports the refusal of the caller, a task that is absent
/// or out of scope reports [`Error::NotFound`].
fn transition_outcomes(
    requested: &[Uuid],
    locked: &[Task],
    updated: &[Task],
    refused: impl Fn(&Task) -> Result<Task>,
) -> Vec<Result<Task>> {
    let updated: HashMap<Uuid, Task> = updated
        .iter()
        .map(|task| (task.id().as_uuid(), task.clone()))
        .collect();
    let locked: HashMap<Uuid, Task> = locked
        .iter()
        .map(|task| (task.id().as_uuid(), task.clone()))
        .collect();
    requested
        .iter()
        .map(|task_id| {
            if let Some(task) = updated.get(task_id) {
                return Ok(task.clone());
            }
            match locked.get(task_id) {
                Some(task) => refused(task),
                None => Err(Error::NotFound),
            }
        })
        .collect()
}

fn validate_limit(limit: u32, max: u32, field: &'static str) -> Result<u32> {
    if limit == 0 || limit > max {
        return Err(Error::Validation {
            field,
            reason: format!("must be between 1 and {max}"),
        });
    }
    Ok(limit)
}

fn prune_ages(status: TaskStatus, older_than: Duration) -> Result<RetentionAges> {
    let status = validate_terminal_status(status)?;
    let micros = retention_micros(older_than, "older_than")?;
    Ok(RetentionAges::from_status(status, micros))
}

/// The identifiers of a read or delete set.
///
/// The set is bounded, sorted and free of duplicates, so a set that names the
/// same task twice reads or deletes it once.
fn validate_task_id_set(task_ids: &[TaskId]) -> Result<Vec<Uuid>> {
    if task_ids.len() > MAX_TASK_COLLECTION_SIZE {
        return Err(Error::Validation {
            field: "task_ids",
            reason: format!("must not exceed {MAX_TASK_COLLECTION_SIZE} identifiers"),
        });
    }
    let mut task_ids: Vec<Uuid> = task_ids.iter().map(|task_id| task_id.as_uuid()).collect();
    task_ids.sort_unstable();
    task_ids.dedup();
    Ok(task_ids)
}

/// The requests of an enqueue.
///
/// The raw length is bounded before any database work, and a repeated
/// idempotency key does not reduce it: the bound counts the requests, not the
/// distinct keys.
fn validate_enqueue_requests(requests: &[EnqueueRequest]) -> Result<()> {
    if requests.len() > MAX_TASK_COLLECTION_SIZE {
        return Err(Error::Validation {
            field: "requests",
            reason: format!("must not exceed {MAX_TASK_COLLECTION_SIZE} requests"),
        });
    }
    Ok(())
}

/// The identifiers of an optional set.
fn validate_optional_task_id_set(task_ids: Option<&[TaskId]>) -> Result<Option<Vec<Uuid>>> {
    match task_ids {
        Some(task_ids) => Ok(Some(validate_task_id_set(task_ids)?)),
        None => Ok(None),
    }
}

/// The identifiers of a management write set.
///
/// A management write addresses every identifier once, so a set that names the
/// same task twice is refused.
fn validate_management_task_ids(task_ids: &[TaskId]) -> Result<Vec<Uuid>> {
    if task_ids.len() > MAX_TASK_COLLECTION_SIZE {
        return Err(Error::Validation {
            field: "task_ids",
            reason: format!("must not exceed {MAX_TASK_COLLECTION_SIZE} identifiers"),
        });
    }
    let task_ids: Vec<Uuid> = task_ids.iter().map(|task_id| task_id.as_uuid()).collect();
    let mut sorted = task_ids.clone();
    sorted.sort_unstable();
    sorted.dedup();
    if sorted.len() != task_ids.len() {
        return Err(Error::Validation {
            field: "task_ids",
            reason: "must not name the same task twice".to_owned(),
        });
    }
    Ok(task_ids)
}

/// The requests of a manual retry.
///
/// Every request addresses one task, so a set that names the same task twice
/// is refused.
fn validate_retry_requests(requests: &[RetryRequest]) -> Result<Vec<(Uuid, u32)>> {
    if requests.len() > MAX_TASK_COLLECTION_SIZE {
        return Err(Error::Validation {
            field: "requests",
            reason: format!("must not exceed {MAX_TASK_COLLECTION_SIZE} requests"),
        });
    }
    let mut seen: Vec<Uuid> = Vec::with_capacity(requests.len());
    let mut validated = Vec::with_capacity(requests.len());
    for request in requests {
        let additional_attempts = validate_additional_attempts(request.additional_attempts())?;
        let task_id = request.task_id().as_uuid();
        if seen.contains(&task_id) {
            return Err(Error::Validation {
                field: "requests",
                reason: "must not name the same task twice".to_owned(),
            });
        }
        seen.push(task_id);
        validated.push((task_id, additional_attempts));
    }
    Ok(validated)
}

/// The idempotency keys of a read set.
///
/// The set is bounded and free of duplicates, so a key that is named twice is
/// read once.
fn validate_idempotency_keys(idempotency_keys: &[&str]) -> Result<Vec<String>> {
    if idempotency_keys.len() > MAX_TASK_COLLECTION_SIZE {
        return Err(Error::Validation {
            field: "idempotency_keys",
            reason: format!("must not exceed {MAX_TASK_COLLECTION_SIZE} keys"),
        });
    }
    let mut keys = Vec::with_capacity(idempotency_keys.len());
    for key in idempotency_keys {
        validate_idempotency_key(key)?;
        if !keys.iter().any(|existing: &String| existing == key) {
            keys.push(key.to_string());
        }
    }
    Ok(keys)
}

fn validate_lease_grace(lease_grace: Duration) -> Result<Duration> {
    if lease_grace.is_zero() || lease_grace > MAX_ACTIVITY_LEASE_GRACE {
        return Err(Error::Validation {
            field: "lease_grace",
            reason: format!("must be between 1 microsecond and {MAX_ACTIVITY_LEASE_GRACE:?}"),
        });
    }
    Ok(lease_grace)
}

fn validate_worker_id(worker_id: &str) -> Result<&str> {
    if worker_id.is_empty() || worker_id.len() > MAX_WORKER_ID_LENGTH {
        return Err(Error::Validation {
            field: "worker_id",
            reason: format!("must be between 1 and {} bytes", MAX_WORKER_ID_LENGTH),
        });
    }
    Ok(worker_id)
}

fn validate_additional_attempts(additional_attempts: u32) -> Result<u32> {
    if additional_attempts == 0 {
        return Err(Error::Validation {
            field: "additional_attempts",
            reason: "must be at least 1".to_owned(),
        });
    }
    if additional_attempts > store::MAX_ADDITIONAL_ATTEMPTS {
        return Err(Error::Validation {
            field: "additional_attempts",
            reason: format!("must not exceed {}", store::MAX_ADDITIONAL_ATTEMPTS),
        });
    }
    Ok(additional_attempts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits_are_bounded() {
        assert!(validate_limit(0, MAX_LIST_LIMIT, "limit").is_err());
        assert!(validate_limit(MAX_LIST_LIMIT + 1, MAX_LIST_LIMIT, "limit").is_err());
        assert!(validate_limit(MAX_LIST_LIMIT, MAX_LIST_LIMIT, "limit").is_ok());
    }

    #[test]
    fn worker_identifiers_are_bounded() {
        assert!(validate_worker_id("").is_err());
        assert!(validate_worker_id(&"w".repeat(MAX_WORKER_ID_LENGTH + 1)).is_err());
        assert!(validate_worker_id("worker-1").is_ok());
    }

    #[test]
    fn task_id_sets_are_bounded_deduplicated_and_sorted() {
        let first = TaskId::from_uuid(Uuid::from_u128(1));
        let second = TaskId::from_uuid(Uuid::from_u128(2));

        assert_eq!(
            validate_task_id_set(&[second, first, second]).unwrap(),
            vec![first.as_uuid(), second.as_uuid()]
        );
        assert!(validate_task_id_set(&[first; MAX_TASK_COLLECTION_SIZE]).is_ok());
        assert!(validate_task_id_set(&[first; MAX_TASK_COLLECTION_SIZE + 1]).is_err());
    }

    #[test]
    fn management_sets_refuse_a_duplicate_identifier() {
        let first = TaskId::from_uuid(Uuid::from_u128(1));
        let second = TaskId::from_uuid(Uuid::from_u128(2));

        assert!(validate_management_task_ids(&[first, second]).is_ok());
        assert!(validate_management_task_ids(&[first, first]).is_err());
        assert!(validate_management_task_ids(&[first; MAX_TASK_COLLECTION_SIZE]).is_err());
    }

    #[test]
    fn retry_requests_refuse_a_duplicate_task() {
        let first = TaskId::from_uuid(Uuid::from_u128(1));

        assert!(
            validate_retry_requests(&[RetryRequest::new(first, 1)])
                .unwrap()
                .len()
                == 1
        );
        assert!(
            validate_retry_requests(&[RetryRequest::new(first, 1), RetryRequest::new(first, 2)])
                .is_err()
        );
        assert!(validate_retry_requests(&[RetryRequest::new(first, 0)]).is_err());
    }

    #[test]
    fn an_attempt_collection_refuses_a_duplicate_attempt() {
        let first = Uuid::from_u128(1);
        let second = Uuid::from_u128(2);

        assert_eq!(validate_attempt_ids(&[first, second]).unwrap().len(), 2);
        assert!(
            validate_attempt_ids(&[first, first]).is_err(),
            "a write addresses every attempt once"
        );
        assert!(
            validate_attempt_ids(&[first; MAX_TASK_COLLECTION_SIZE + 1]).is_err(),
            "a collection is bounded"
        );
        let bounded: Vec<Uuid> = (0..MAX_TASK_COLLECTION_SIZE)
            .map(|index| Uuid::from_u128(index as u128 + 1))
            .collect();
        assert!(validate_attempt_ids(&bounded).is_ok());
        assert!(validate_attempt_ids(&[]).is_ok());
    }

    #[test]
    fn activity_lease_grace_is_bounded() {
        assert!(validate_lease_grace(Duration::ZERO).is_err());
        assert!(validate_lease_grace(Duration::from_micros(1)).is_ok());
        assert!(validate_lease_grace(MAX_ACTIVITY_LEASE_GRACE).is_ok());
        assert!(validate_lease_grace(MAX_ACTIVITY_LEASE_GRACE + Duration::from_micros(1)).is_err());
    }

    #[test]
    fn manual_pruning_accepts_only_terminal_statuses_and_positive_ages() {
        let ages = prune_ages(TaskStatus::Failed, Duration::from_micros(2_500)).unwrap();
        assert_eq!(ages.failed, Some(2_500));
        assert_eq!(ages.succeeded, None);
        assert_eq!(ages.cancelled, None);

        assert!(prune_ages(TaskStatus::Queued, Duration::from_secs(60)).is_err());
        assert!(prune_ages(TaskStatus::Failed, Duration::ZERO).is_err());
        assert!(prune_ages(TaskStatus::Failed, Duration::from_nanos(1)).is_err());
    }

    #[test]
    fn enqueue_bounds_the_raw_request_length_before_database_work() {
        let kind = TaskKind::new("enqueue-bound").unwrap();
        let bounded: Vec<EnqueueRequest> = (0..MAX_TASK_COLLECTION_SIZE)
            .map(|index| EnqueueRequest::new(kind.clone(), serde_json::json!({ "index": index })))
            .collect();
        assert!(validate_enqueue_requests(&bounded).is_ok());
        assert!(validate_enqueue_requests(&[]).is_ok());

        // A repeated key does not reduce the raw length.
        let repeated: Vec<EnqueueRequest> = (0..MAX_TASK_COLLECTION_SIZE + 1)
            .map(|_| {
                EnqueueRequest::new(kind.clone(), Value::Null)
                    .with_idempotency_key("same-key")
                    .expect("the key is valid")
            })
            .collect();
        assert!(matches!(
            validate_enqueue_requests(&repeated),
            Err(Error::Validation {
                field: "requests",
                ..
            })
        ));
    }
}
