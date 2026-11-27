//! The worker runtime.
//!
//! A worker claims the tasks of one queue and runs their handlers. Nothing
//! starts on its own: the worker runs when [`Worker::run`] is called and it
//! stops when the shutdown token of the caller is cancelled.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::Value;
use time::OffsetDateTime;
use tokio::task::{AbortHandle, JoinError, JoinHandle, JoinSet};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::config::WorkerConfig;
use crate::error::{Error, Result};
use crate::handler::{HandlerError, Outcome, SharedHandler, TaskContext, TaskHandler};
use crate::model::{
    Attempt, ClaimRequest, Completion, Failure, FailureReport, RecoveryRequest, Task, TaskId,
    TaskKind, TaskPauseState,
};
use crate::queue::{MAX_TASK_COLLECTION_SIZE, Queue};
use crate::wake::{WakeListener, Wakeup};

/// The delay before the worker tries again after a failed claim.
const CLAIM_BACKOFF: Duration = Duration::from_millis(100);

/// The number of tasks a recovery pass handles.
const RECOVERY_LIMIT: u32 = 1000;

/// The identity of the attempt an action of the registry belongs to.
///
/// An action of the registry only changes the entry of the attempt it was
/// started for. An attempt that was replaced by a later attempt of the same
/// task keeps its own state: a callback of the replaced attempt changes
/// nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct AttemptIdentity {
    id: Uuid,
    fencing_token: Uuid,
}

impl AttemptIdentity {
    fn of(attempt: &Attempt) -> Self {
        Self {
            id: attempt.id().as_uuid(),
            fencing_token: attempt.fencing_token().as_uuid(),
        }
    }

    fn matches(&self, attempt: &Attempt) -> bool {
        self.id == attempt.id().as_uuid() && self.fencing_token == attempt.fencing_token().as_uuid()
    }
}

/// A running attempt of the worker.
///
/// The entry holds the local authority of the attempt: the deadline of its
/// lease and the handle that stops its handler. When the entry is gone, the
/// worker gave the authority up and no write of the attempt is allowed.
struct ActiveAttempt {
    attempt: Attempt,
    cancel: CancellationToken,
    pause: Arc<AtomicBool>,
    abort: Option<AbortHandle>,
    deadline: Instant,
    failures: u32,
    renewing: bool,
    terminal: bool,
}

/// The registry of the running attempts of a worker.
///
/// Every action of the registry belongs to the attempt it was started for. A
/// callback of an attempt that was replaced by a later attempt of the same
/// task changes nothing.
#[derive(Default)]
struct Registry {
    active: Mutex<HashMap<TaskId, ActiveAttempt>>,
}

impl Registry {
    fn register(
        &self,
        task_id: TaskId,
        attempt: Attempt,
        cancel: CancellationToken,
        pause: Arc<AtomicBool>,
        abort: Option<AbortHandle>,
        deadline: Instant,
    ) {
        let mut active = self
            .active
            .lock()
            .expect("the registry of the worker is not poisoned");
        active.insert(
            task_id,
            ActiveAttempt {
                attempt,
                cancel,
                pause,
                abort,
                deadline,
                failures: 0,
                renewing: false,
                terminal: false,
            },
        );
    }

    /// Sets the pause signal of an attempt.
    ///
    /// The signal belongs to the captured attempt; a callback of a replaced
    /// attempt changes nothing. The handler reads the signal through its own
    /// context, so one attempt never observes the pause of another task.
    fn set_pause_signal(&self, task_id: &TaskId, identity: AttemptIdentity, requested: bool) {
        let active = self
            .active
            .lock()
            .expect("the registry of the worker is not poisoned");
        if let Some(entry) = active.get(task_id)
            && identity.matches(&entry.attempt)
        {
            entry.pause.store(requested, Ordering::Relaxed);
        }
    }

    /// Takes the authority of an attempt out of the registry.
    ///
    /// The authority is only valid while the entry of the attempt is there.
    fn take(&self, task_id: &TaskId, identity: AttemptIdentity) -> Option<ActiveAttempt> {
        let mut active = self
            .active
            .lock()
            .expect("the registry of the worker is not poisoned");
        match active.get(task_id) {
            Some(entry) if identity.matches(&entry.attempt) => active.remove(task_id),
            _ => None,
        }
    }

    /// Gives the authority of an attempt up.
    ///
    /// The handler of the attempt is stopped, also when it ignores the
    /// cancellation token of its attempt.
    fn revoke(&self, task_id: &TaskId, identity: AttemptIdentity) {
        let mut active = self
            .active
            .lock()
            .expect("the registry of the worker is not poisoned");
        let matches = active
            .get(task_id)
            .is_some_and(|entry| identity.matches(&entry.attempt) && !entry.terminal);
        if !matches {
            return;
        }
        if let Some(entry) = active.remove(task_id) {
            entry.cancel.cancel();
            if let Some(abort) = entry.abort {
                abort.abort();
            }
        }
    }

    /// Cancels the token of an attempt.
    fn cancel(&self, task_id: &TaskId, identity: AttemptIdentity) {
        let active = self
            .active
            .lock()
            .expect("the registry of the worker is not poisoned");
        if let Some(entry) = active.get(task_id)
            && identity.matches(&entry.attempt)
            && !entry.terminal
        {
            entry.cancel.cancel();
        }
    }

    fn cancel_all(&self) {
        let active = self
            .active
            .lock()
            .expect("the registry of the worker is not poisoned");
        for attempt in active.values() {
            attempt.cancel.cancel();
        }
    }

    /// The attempts that still hold their authority.
    fn active_attempts(&self) -> Vec<(TaskId, Attempt, Instant)> {
        let active = self
            .active
            .lock()
            .expect("the registry of the worker is not poisoned");
        active
            .values()
            .filter(|entry| !entry.terminal)
            .map(|entry| {
                (
                    entry.attempt.task_id(),
                    entry.attempt.clone(),
                    entry.deadline,
                )
            })
            .collect()
    }

    /// Marks the renewal of an attempt as running.
    ///
    /// The renewal of an attempt runs at most once at a time.
    fn start_renewal(&self, task_id: &TaskId, identity: AttemptIdentity) -> bool {
        let mut active = self
            .active
            .lock()
            .expect("the registry of the worker is not poisoned");
        match active.get_mut(task_id) {
            Some(entry)
                if identity.matches(&entry.attempt) && !entry.renewing && !entry.terminal =>
            {
                entry.renewing = true;
                true
            }
            _ => false,
        }
    }

    fn mark_terminal(&self, task_id: &TaskId, identity: AttemptIdentity) {
        let mut active = self
            .active
            .lock()
            .expect("the registry of the worker is not poisoned");
        if let Some(entry) = active.get_mut(task_id)
            && identity.matches(&entry.attempt)
        {
            entry.terminal = true;
            entry.renewing = false;
        }
    }

    /// Marks the renewal of an attempt as finished.
    fn finish_renewal(&self, task_id: &TaskId, identity: AttemptIdentity) {
        let mut active = self
            .active
            .lock()
            .expect("the registry of the worker is not poisoned");
        if let Some(entry) = active.get_mut(task_id)
            && identity.matches(&entry.attempt)
        {
            entry.renewing = false;
        }
    }

    /// Whether the renewal of an attempt runs.
    #[cfg(test)]
    fn is_renewing(&self, task_id: &TaskId, identity: AttemptIdentity) -> bool {
        let active = self
            .active
            .lock()
            .expect("the registry of the worker is not poisoned");
        match active.get(task_id) {
            Some(entry) if identity.matches(&entry.attempt) => entry.renewing,
            _ => false,
        }
    }

    /// The number of the failed renewals of an attempt.
    #[cfg(test)]
    fn failures(&self, task_id: &TaskId, identity: AttemptIdentity) -> u32 {
        let active = self
            .active
            .lock()
            .expect("the registry of the worker is not poisoned");
        match active.get(task_id) {
            Some(entry) if identity.matches(&entry.attempt) => entry.failures,
            _ => 0,
        }
    }

    /// Counts a failed renewal of an attempt.
    fn count_failure(&self, task_id: &TaskId, identity: AttemptIdentity) -> u32 {
        let mut active = self
            .active
            .lock()
            .expect("the registry of the worker is not poisoned");
        match active.get_mut(task_id) {
            Some(entry) if identity.matches(&entry.attempt) => {
                entry.failures += 1;
                entry.failures
            }
            _ => 0,
        }
    }

    /// Moves the deadline of an attempt after a renewal.
    fn extend_deadline(&self, task_id: &TaskId, identity: AttemptIdentity, deadline: Instant) {
        let mut active = self
            .active
            .lock()
            .expect("the registry of the worker is not poisoned");
        if let Some(entry) = active.get_mut(task_id)
            && identity.matches(&entry.attempt)
        {
            entry.deadline = deadline;
            entry.failures = 0;
        }
    }
}

/// The shared state of a running worker.
struct RunContext {
    queue: Queue,
    config: WorkerConfig,
    worker_id: String,
    handlers: HashMap<TaskKind, SharedHandler>,
    registry: Registry,
    wakeup: Wakeup,
    shutdown: CancellationToken,
    /// The lock of the background traffic of the worker.
    ///
    /// The heartbeat, the cancellation poll and the recovery pass take their
    /// connections from the pool of the caller. They share one lock, so that
    /// the background traffic of a worker uses at most one connection at a
    /// time and the heartbeat of a worker is never starved by its own
    /// background traffic. The lock is taken by the heartbeat first, the
    /// other two skip their cycle when the lock is busy.
    background: tokio::sync::Mutex<()>,
}

/// Whether a claimed task may still be started.
///
/// A task that was claimed while the shutdown was requested is not started.
/// Its lease stays recoverable, the task is never finished with a result the
/// worker did not produce.
fn may_dispatch(shutdown: &CancellationToken) -> bool {
    !shutdown.is_cancelled()
}

/// The margin between the local deadline of a lease and its real expiry.
///
/// The local deadline is a conservative estimate of the expiry of the lease,
/// the margin keeps the worker from starting a renewal that would finish
/// after the lease expired.
fn authority_margin(lease_ttl: Duration) -> Duration {
    (lease_ttl / 10).max(Duration::from_millis(1))
}

/// The longest a background cycle may hold the lock of the background traffic.
///
/// The cancellation poll and the recovery pass release the lock within this
/// time, so a busy or stalled background query cannot defer the heartbeat for
/// more than half of the lease and the heartbeat can still stop a handler
/// within its own authority.
fn background_cycle_limit(config: &WorkerConfig) -> Duration {
    (config.lease_ttl / 2).max(config.heartbeat_interval)
}

/// A worker of one queue.
///
/// The worker holds the handlers of the kinds it serves. A kind without a
/// handler fails permanently, it is never retried in a loop.
pub struct Worker {
    queue: Queue,
    config: WorkerConfig,
    worker_id: String,
    handlers: HashMap<TaskKind, SharedHandler>,
}

impl Worker {
    /// Builds a worker for a queue.
    pub fn builder(queue: Queue, config: WorkerConfig) -> WorkerBuilder {
        WorkerBuilder {
            queue,
            config,
            worker_id: format!("worker-{}", uuid::Uuid::new_v4()),
            handlers: HashMap::new(),
        }
    }

    /// The queue of the worker.
    pub fn queue(&self) -> &Queue {
        &self.queue
    }

    /// The configuration of the worker.
    pub fn config(&self) -> &WorkerConfig {
        &self.config
    }

    /// Runs the worker until the shutdown is requested.
    ///
    /// The worker stops claiming new tasks, asks its handlers to stop and
    /// waits for the grace period of the configuration. Handlers that do not
    /// stop in time are aborted, their leases stay recoverable.
    pub async fn run(self, shutdown: CancellationToken) -> Result<()> {
        // The lease of the queue decides the lifetime of a lease, the
        // intervals of the worker are checked against it.
        let mut config = self.config.clone();
        config.lease_ttl = self.queue.lease_ttl();
        config.validate()?;
        let context = Arc::new(RunContext {
            queue: self.queue.clone(),
            config,
            worker_id: self.worker_id.clone(),
            handlers: self.handlers.clone(),
            registry: Registry::default(),
            wakeup: Wakeup::new(),
            shutdown: shutdown.clone(),
            background: tokio::sync::Mutex::new(()),
        });

        let wakeup = context.wakeup.clone();
        let listener = tokio::spawn(
            WakeListener::new(context.queue.connection().clone()).run(wakeup, shutdown.clone()),
        );
        let heartbeat = tokio::spawn(heartbeat_loop(context.clone()));
        let recovery = tokio::spawn(recovery_loop(context.clone()));
        let cancellation = tokio::spawn(cancellation_loop(context.clone()));

        let result = claim_loop(context.clone()).await;

        listener.abort();
        heartbeat.abort();
        recovery.abort();
        cancellation.abort();

        result
    }
}

/// The builder of a worker.
pub struct WorkerBuilder {
    queue: Queue,
    config: WorkerConfig,
    worker_id: String,
    handlers: HashMap<TaskKind, SharedHandler>,
}

impl WorkerBuilder {
    /// Registers the handler of a kind.
    ///
    /// A kind can only be registered once.
    pub fn handler(mut self, kind: TaskKind, handler: impl TaskHandler + 'static) -> Result<Self> {
        if self.handlers.contains_key(&kind) {
            return Err(Error::Validation {
                field: "kind",
                reason: format!("the kind `{kind}` already has a handler"),
            });
        }
        self.handlers.insert(kind, Arc::new(handler));
        Ok(self)
    }

    /// Sets the identifier of the worker.
    pub fn worker_id(mut self, worker_id: impl Into<String>) -> Result<Self> {
        let worker_id = worker_id.into();
        if worker_id.is_empty() || worker_id.len() > 128 {
            return Err(Error::Validation {
                field: "worker_id",
                reason: "must be between 1 and 128 bytes".to_owned(),
            });
        }
        self.worker_id = worker_id;
        Ok(self)
    }

    /// Builds the worker.
    pub fn build(self) -> Result<Worker> {
        self.config.validate()?;
        Ok(Worker {
            queue: self.queue,
            config: self.config,
            worker_id: self.worker_id,
            handlers: self.handlers,
        })
    }
}

/// Reserves the permits of one collection claim.
///
/// The first permit was awaited by the caller, every additional permit is
/// taken only when it is available now. The reservation never waits for a
/// future slot and never exceeds the collection bound of the queue.
async fn reserve_permits(
    permits: &Arc<tokio::sync::Semaphore>,
    first: tokio::sync::OwnedSemaphorePermit,
) -> Vec<tokio::sync::OwnedSemaphorePermit> {
    let mut reserved = Vec::with_capacity(MAX_TASK_COLLECTION_SIZE);
    reserved.push(first);
    while reserved.len() < MAX_TASK_COLLECTION_SIZE {
        match permits.clone().try_acquire_owned() {
            Ok(permit) => reserved.push(permit),
            Err(_) => break,
        }
    }
    reserved
}

/// Claims the tasks of the queue and runs their handlers.
async fn claim_loop(context: Arc<RunContext>) -> Result<()> {
    let mut handlers = JoinSet::new();
    let permits = Arc::new(tokio::sync::Semaphore::new(context.config.concurrency));

    loop {
        if context.shutdown.is_cancelled() {
            break;
        }
        while let Some(result) = handlers.try_join_next() {
            let _ = result;
        }

        let first = tokio::select! {
            _ = context.shutdown.cancelled() => break,
            permit = permits.clone().acquire_owned() => match permit {
                Ok(permit) => permit,
                Err(_) => break,
            },
        };
        // Reserve every permit that is available now, without waiting for a
        // later one. The claim of the collection is bounded by this
        // reservation and by the collection contract of the queue.
        let reserved = reserve_permits(&permits, first).await;
        let limit = u32::try_from(reserved.len()).expect("the reservation is bounded");

        // The conservative authority of the claim is stamped before the queue
        // call, so it never includes the pool checkout, the statement, the
        // commit or the response latency. A claim whose authority is gone when
        // it returns never starts a handler.
        let claim_boundary =
            Instant::now() + context.config.lease_ttl - authority_margin(context.config.lease_ttl);

        // The claim waits for a connection and for the database. The shutdown
        // interrupts it, so that the grace period of the worker starts at once
        // and is not deferred by a busy pool or by a slow statement.
        let request = ClaimRequest::new(&context.worker_id, limit);
        let claim = tokio::select! {
            biased;
            _ = context.shutdown.cancelled() => {
                drop(reserved);
                break;
            }
            claim = context.queue.claim(&request) => claim,
        };

        match claim {
            Ok(claims) => {
                let mut reserved = reserved.into_iter();
                let mut dispatched = 0usize;
                let mut stop = false;
                let mut expired = false;
                for claim in claims {
                    let Some(permit) = reserved.next() else {
                        break;
                    };
                    // The dispatch boundary: a task that was claimed while the
                    // shutdown was requested is not started. Its lease stays
                    // recoverable, the task is not finished.
                    if !may_dispatch(&context.shutdown) {
                        stop = true;
                        break;
                    }
                    // A delayed claim response must never start a handler with
                    // an authority that is already gone.
                    if Instant::now() >= claim_boundary {
                        expired = true;
                        break;
                    }
                    let task_context = TaskContext::new(
                        context.queue.clone(),
                        claim.attempt().clone(),
                        claim.task().id(),
                        claim.task().kind().clone(),
                        claim.task().payload().clone(),
                        CancellationToken::new(),
                        Arc::new(AtomicBool::new(false)),
                    );
                    let handler = context.handlers.get(claim.task().kind()).cloned();
                    let task_context = Arc::new(task_context);
                    let context = context.clone();
                    handlers.spawn(async move {
                        supervise(context, handler, task_context, permit, claim_boundary).await;
                    });
                    dispatched += 1;
                }
                // The unused reservations of a partial, empty or stopped
                // dispatch return to the semaphore at once.
                drop(reserved);
                if stop {
                    break;
                }
                if dispatched == 0 || expired {
                    tokio::select! {
                        _ = context.shutdown.cancelled() => break,
                        _ = context.wakeup.wait() => {}
                        _ = tokio::time::sleep(context.config.idle_poll_interval) => {}
                    }
                }
            }
            Err(_) => {
                drop(reserved);
                tokio::select! {
                    _ = context.shutdown.cancelled() => break,
                    _ = tokio::time::sleep(CLAIM_BACKOFF) => {}
                }
            }
        }
    }

    shutdown(&context, &mut handlers).await;
    Ok(())
}

/// Runs a handler and writes its outcome.
async fn supervise(
    context: Arc<RunContext>,
    handler: Option<SharedHandler>,
    task_context: Arc<TaskContext>,
    _permit: tokio::sync::OwnedSemaphorePermit,
    deadline: Instant,
) {
    let task_id = task_context.task_id();
    let attempt = task_context.attempt().clone();
    let identity = AttemptIdentity::of(&attempt);
    let cancel = task_context.cancellation_token();
    let pause = task_context.pause_signal();

    let outcome = match handler {
        Some(handler) => {
            let handle = tokio::spawn(async move { handler.handle((*task_context).clone()).await });
            let abort = handle.abort_handle();
            context.registry.register(
                task_id,
                attempt.clone(),
                cancel.clone(),
                pause.clone(),
                Some(abort),
                deadline,
            );
            let handle = HandlerTask { handle };
            match handle.wait().await {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(error)) => Outcome::failed(Failure::permanent(Some(failure_payload(
                    &error.to_string(),
                )))),
                Err(join_error) => {
                    if join_error.is_panic() {
                        Outcome::failed(Failure::permanent(Some(failure_payload(
                            "handler panicked",
                        ))))
                    } else {
                        Outcome::failed(Failure::permanent(Some(failure_payload(
                            "handler was aborted",
                        ))))
                    }
                }
            }
        }
        None => {
            context.registry.register(
                task_id,
                attempt.clone(),
                cancel.clone(),
                pause,
                None,
                deadline,
            );
            Outcome::failed(Failure::permanent(Some(failure_payload(
                "no handler for the kind",
            ))))
        }
    };

    // The authority of the attempt must still be there. When the worker gave
    // it up, the attempt lost its lease and no write is allowed, also when the
    // lease of the database is still live.
    let Some(active) = context.registry.take(&task_id, identity) else {
        return;
    };
    if active.terminal {
        context.wakeup.wake();
        return;
    }

    if context.shutdown.is_cancelled() {
        // The worker stops here. The lease stays recoverable, the task is not
        // finished with an outcome the worker did not produce.
        return;
    }

    let result = match outcome {
        Outcome::Completed(result) => single_outcome(
            context
                .queue
                .complete(&[Completion::new(&attempt, result)])
                .await,
        ),
        Outcome::Failed(failure) => single_outcome(
            context
                .queue
                .fail(&[FailureReport::new(&attempt, &failure)])
                .await,
        ),
        Outcome::Paused => {
            single_outcome(
                context
                    .queue
                    .park_paused(std::slice::from_ref(&attempt))
                    .await,
            )
            // A park that lost the lease changes nothing; the newer attempt
            // is authoritative.
            .or_else(|error| match error {
                Error::LeaseLost { .. } | Error::PauseGenerationMismatch { .. } => Ok(()),
                other => Err(other),
            })
        }
        Outcome::ExternallyCompleted => {
            match context.queue.attempt_is_sealed(&attempt).await {
                // The handler committed the terminal of this exact attempt.
                // The worker must not write a second terminal.
                Ok(true) => Ok(()),
                // The signal is not backed by a seal of this attempt. The
                // normal failure write either seals the still owned attempt or
                // reports the lost lease without touching a newer attempt.
                Ok(false) => single_outcome(
                    context
                        .queue
                        .fail(&[FailureReport::new(
                            &attempt,
                            &Failure::permanent(Some(failure_payload(
                                "external completion was not sealed",
                            ))),
                        )])
                        .await,
                ),
                Err(error) => Err(error),
            }
        }
    };
    let _ = result;

    context.wakeup.wake();
}

/// The outcome of a write of a collection with one attempt.
///
/// The write of the worker always carries one attempt, so the outcome of the
/// collection is the outcome of that attempt.
fn single_outcome(outcomes: Result<Vec<Result<Task>>>) -> Result<(), Error> {
    match outcomes {
        Ok(results) => match results.into_iter().next() {
            Some(Ok(_)) => Ok(()),
            Some(Err(error)) => Err(error),
            None => Ok(()),
        },
        Err(error) => Err(error),
    }
}

/// The payload of a failure of the worker.
fn failure_payload(reason: &str) -> Value {
    serde_json::json!({ "reason": reason })
}

/// A spawned handler that is aborted when it is dropped.
///
/// The handle stays in the struct while the handler is awaited, so that the
/// handler is aborted when the worker drops it, also when the handler ignores
/// the cancellation token of its attempt.
struct HandlerTask {
    handle: JoinHandle<std::result::Result<Outcome, HandlerError>>,
}

impl HandlerTask {
    async fn wait(
        mut self,
    ) -> std::result::Result<std::result::Result<Outcome, HandlerError>, JoinError> {
        (&mut self.handle).await
    }
}

impl Drop for HandlerTask {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

/// Renews the leases of the running attempts.
///
/// The attempts of a heartbeat are renewed as bounded collections, so that one
/// statement renews the leases of many attempts. Every attempt of the
/// collection keeps its own failure budget and its own authority.
async fn heartbeat_loop(context: Arc<RunContext>) {
    let mut ticker = tokio::time::interval(context.config.heartbeat_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut renewals = JoinSet::new();
    loop {
        tokio::select! {
            _ = context.shutdown.cancelled() => break,
            _ = ticker.tick() => {}
        }
        while renewals.try_join_next().is_some() {}
        let mut batch = Vec::new();
        for (task_id, attempt, deadline) in context.registry.active_attempts() {
            let identity = AttemptIdentity::of(&attempt);
            if !context.registry.start_renewal(&task_id, identity) {
                continue;
            }
            batch.push((task_id, attempt, deadline));
        }
        for chunk in batch.chunks(MAX_TASK_COLLECTION_SIZE) {
            let context = context.clone();
            let chunk = chunk.to_vec();
            renewals.spawn(async move {
                renew_batch(context, chunk).await;
            });
        }
    }
    renewals.abort_all();
}

/// The renewal decision of one attempt of a batch.
enum RenewalAction {
    /// The renewal succeeded; the attempt keeps a conservative boundary.
    Extend(Instant),
    /// The attempt is stopped at once.
    Revoke,
    /// The attempt needs a final seal check at its own absolute boundary.
    Check(Instant),
    /// The attempt keeps its handler and its captured authority.
    Keep,
}

/// The decision of one attempt of a renewal batch.
///
/// The decision never awaits another attempt, so an earlier boundary is
/// revoked before any sibling is checked.
fn renewal_action(
    result: Option<&Result<OffsetDateTime>>,
    expired: bool,
    failures: u32,
    budget: u32,
    renew_boundary: Instant,
    deadline: Instant,
) -> RenewalAction {
    match result {
        Some(Ok(_)) => RenewalAction::Extend(renew_boundary),
        Some(Err(Error::LeaseLost { .. })) => {
            if expired {
                RenewalAction::Revoke
            } else {
                RenewalAction::Check(deadline)
            }
        }
        Some(Err(_)) | None => {
            if expired {
                RenewalAction::Revoke
            } else if failures > budget {
                RenewalAction::Check(deadline)
            } else {
                RenewalAction::Keep
            }
        }
    }
}

/// Renews the leases of a batch of attempts.
///
/// The conservative authority of the statement is stamped before the queue
/// call, so the local deadline never includes the pool checkout, the statement,
/// the commit or the response latency. Every wait of the renewal fits within
/// the captured authority of its attempt.
///
/// The attempts that already lost their authority are revoked before any
/// sibling is checked. The remaining final seal checks are independent tasks,
/// each bounded by the absolute deadline of its own attempt, so the batch order
/// and the latency of another sibling never delay an earlier boundary. The
/// background lock is released before the seal checks, so a stalled check never
/// starves the cancellation poll of the same worker.
async fn renew_batch(context: Arc<RunContext>, batch: Vec<(TaskId, Attempt, Instant)>) {
    let margin = authority_margin(context.config.lease_ttl);
    let attempts: Vec<Attempt> = batch
        .iter()
        .map(|(_, attempt, _)| attempt.clone())
        .collect();
    // The earliest deadline of the batch bounds the collection statement, the
    // per-attempt deadline bounds the work of that attempt.
    let boundary = batch
        .iter()
        .map(|(_, _, deadline)| *deadline)
        .min()
        .unwrap_or_else(Instant::now);

    // The renewal waits for the background traffic of the worker, so that the
    // pool of the caller always has a connection for the heartbeat. The wait
    // itself is bounded by the earliest authority of the batch.
    let guard = tokio::time::timeout_at(boundary, context.background.lock())
        .await
        .ok();
    let renew_boundary = Instant::now() + context.config.lease_ttl - margin;
    let outcome = match &guard {
        Some(_guard) => {
            // The lock wait may have consumed the budget, so the remaining
            // authority is read again from the absolute deadline.
            let remaining = boundary.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                None
            } else {
                Some(tokio::time::timeout(remaining, context.queue.renew(&attempts)).await)
            }
        }
        None => None,
    };
    // The seal checks are unrelated to the background traffic, so the lock is
    // released before they can wait.
    drop(guard);

    let results: Vec<Option<&Result<OffsetDateTime>>> = match &outcome {
        Some(Ok(Ok(results))) => (0..batch.len()).map(|index| results.get(index)).collect(),
        Some(Ok(Err(_))) | Some(Err(_)) | None => vec![None; batch.len()],
    };

    let mut checks = Vec::new();
    for (index, (task_id, attempt, deadline)) in batch.iter().enumerate() {
        let identity = AttemptIdentity::of(attempt);
        let expired = Instant::now() >= *deadline;
        let failures = match results[index] {
            Some(Ok(_)) | Some(Err(Error::LeaseLost { .. })) => 0,
            _ if expired => 0,
            _ => context.registry.count_failure(task_id, identity),
        };
        let action = renewal_action(
            results[index],
            expired,
            failures,
            context.config.heartbeat_failure_budget,
            renew_boundary,
            *deadline,
        );
        match action {
            RenewalAction::Extend(boundary) => {
                context
                    .registry
                    .extend_deadline(task_id, identity, boundary);
                context.registry.finish_renewal(task_id, identity);
            }
            RenewalAction::Revoke => {
                context.registry.revoke(task_id, identity);
                context.registry.finish_renewal(task_id, identity);
            }
            RenewalAction::Keep => {
                context.registry.finish_renewal(task_id, identity);
            }
            RenewalAction::Check(deadline) => checks.push((*task_id, attempt.clone(), deadline)),
        }
    }

    if checks.is_empty() {
        return;
    }
    let mut seal_checks = tokio::task::JoinSet::new();
    for (task_id, attempt, deadline) in checks {
        let context = context.clone();
        seal_checks.spawn(async move {
            let identity = AttemptIdentity::of(&attempt);
            // The verification uses only the authority of the attempt. An
            // unavailable database never grants an unbounded continuation to
            // an unverified attempt.
            if sealed_with_admission(&context, &attempt, deadline).await == Some(true) {
                context.registry.mark_terminal(&task_id, identity);
            } else {
                context.registry.revoke(&task_id, identity);
            }
            context.registry.finish_renewal(&task_id, identity);
        });
    }
    while seal_checks.join_next().await.is_some() {}
}

/// Whether the exact captured attempt is sealed, within the authority of the
/// attempt and the background admission of the worker.
///
/// The check never queues on the background lock: it takes the admission only
/// when it is free, retries after a short slice otherwise and gives up at the
/// absolute deadline of its own attempt. A swarm of seal checks therefore
/// cannot displace the heartbeat, the cancellation poll or the recovery pass,
/// and the worker never checks out more than one background connection. An
/// acquired query is bounded by the shorter of the remaining authority of the
/// attempt and one background cycle. The admission is released before the
/// caller changes the registry.
async fn sealed_with_admission(
    context: &RunContext,
    attempt: &Attempt,
    deadline: Instant,
) -> Option<bool> {
    let cycle = background_cycle_limit(&context.config);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return None;
        }
        match context.background.try_lock() {
            Ok(_admission) => {
                let budget = remaining.min(cycle);
                return match tokio::time::timeout(budget, context.queue.attempt_is_sealed(attempt))
                    .await
                {
                    Ok(Ok(sealed)) => Some(sealed),
                    Ok(Err(_)) | Err(_) => None,
                };
            }
            Err(_) => {
                // The heartbeat keeps its priority on the lock: this task
                // waits without joining the queue of the lock and retries only
                // while its own authority remains.
                tokio::time::sleep(Duration::from_millis(5).min(remaining)).await;
            }
        }
    }
}

/// Asks the running attempts to stop when their task was cancelled.
async fn cancellation_loop(context: Arc<RunContext>) {
    let mut ticker = tokio::time::interval(context.config.cancel_poll_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = context.shutdown.cancelled() => return,
            _ = ticker.tick() => {}
        }
        let active = context.registry.active_attempts();
        if active.is_empty() {
            continue;
        }
        let task_ids: Vec<TaskId> = active.iter().map(|(task_id, _, _)| *task_id).collect();
        // The poll reads the tasks of the active attempts as bounded
        // collections, one read per chunk of the collection. The poll shares
        // the lock of the background traffic with the heartbeat, it skips its
        // cycle when the heartbeat holds the lock.
        for chunk in task_ids.chunks(MAX_TASK_COLLECTION_SIZE) {
            let Ok(_background) = context.background.try_lock() else {
                break;
            };
            let tasks = match tokio::time::timeout(
                background_cycle_limit(&context.config),
                context.queue.get(chunk),
            )
            .await
            {
                Ok(Ok(tasks)) => tasks,
                Ok(Err(_)) | Err(_) => continue,
            };
            let tasks: HashMap<TaskId, Task> =
                tasks.into_iter().map(|task| (task.id(), task)).collect();
            for (task_id, attempt, _) in &active {
                let Some(task) = tasks.get(task_id) else {
                    continue;
                };
                let identity = AttemptIdentity::of(attempt);
                if task.status() == crate::model::TaskStatus::CancelRequested {
                    context.registry.cancel(task_id, identity);
                }
                // The pause signal is scoped to this attempt and the
                // generation it captured. A resume clears the signal, so a
                // stale pause never stops a resumed task.
                let pause_requested = task.pause_state() != TaskPauseState::Unpaused
                    && task.pause_generation() > attempt.pause_generation();
                context
                    .registry
                    .set_pause_signal(task_id, identity, pause_requested);
            }
        }
    }
}

/// Seals the attempts whose lease expired.
async fn recovery_loop(context: Arc<RunContext>) {
    let mut ticker = tokio::time::interval(context.config.recovery_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = context.shutdown.cancelled() => return,
            _ = ticker.tick() => {}
        }
        // The recovery shares the lock of the background traffic with the
        // heartbeat, it skips its cycle when the heartbeat holds the lock.
        let Ok(_background) = context.background.try_lock() else {
            continue;
        };
        let _ = tokio::time::timeout(
            background_cycle_limit(&context.config),
            context
                .queue
                .recover_expired(&RecoveryRequest::new(RECOVERY_LIMIT)),
        )
        .await;
    }
}

/// Stops the running handlers when the worker shuts down.
async fn shutdown(context: &Arc<RunContext>, handlers: &mut JoinSet<()>) {
    context.registry.cancel_all();

    let deadline = Instant::now() + context.config.shutdown_grace;
    while !handlers.is_empty() {
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => break,
            result = handlers.join_next() => {
                let _ = result;
            }
        }
    }

    handlers.abort_all();
    while handlers.join_next().await.is_some() {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{AttemptId, AttemptStatus, FencingToken, TaskId};

    fn attempt(task_id: TaskId, number: u32) -> Attempt {
        Attempt {
            id: AttemptId::new(),
            task_id,
            attempt_number: number,
            worker_id: "worker-1".to_owned(),
            fencing_token: FencingToken::new(),
            status: AttemptStatus::Running,
            lease_expires_at: None,
            started_at: time::OffsetDateTime::UNIX_EPOCH,
            finished_at: None,
            error: None,
            progress: None,
            progress_updated_at: None,
            pause_generation: 0,
            paused_at: None,
        }
    }

    #[test]
    fn a_callback_of_a_replaced_attempt_changes_nothing() {
        let registry = Registry::default();
        let task_id = TaskId::new();
        let token = CancellationToken::new();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("the runtime must build");
        let handler = runtime.spawn(std::future::pending::<()>());

        // The first attempt runs and is registered.
        let first = attempt(task_id, 1);
        let first_identity = AttemptIdentity::of(&first);
        let first_pause = Arc::new(AtomicBool::new(false));
        registry.register(
            task_id,
            first.clone(),
            token.clone(),
            first_pause.clone(),
            None,
            Instant::now(),
        );
        assert!(registry.start_renewal(&task_id, first_identity));

        // The supervisor of the first attempt takes its authority out, the
        // task is retried and a later attempt of the same task is registered.
        assert!(registry.take(&task_id, first_identity).is_some());
        let second = attempt(task_id, 2);
        let second_identity = AttemptIdentity::of(&second);
        let second_pause = Arc::new(AtomicBool::new(false));
        registry.register(
            task_id,
            second.clone(),
            token.clone(),
            second_pause.clone(),
            Some(handler.abort_handle()),
            Instant::now(),
        );

        // The second attempt starts its own renewal and counts a failure.
        assert!(registry.start_renewal(&task_id, second_identity));
        assert_eq!(registry.count_failure(&task_id, second_identity), 1);

        // The pause signal of the first attempt is not the signal of the
        // second one.
        registry.set_pause_signal(&task_id, first_identity, true);
        assert!(!first_pause.load(Ordering::Relaxed));
        assert!(!second_pause.load(Ordering::Relaxed));
        registry.set_pause_signal(&task_id, second_identity, true);
        assert!(second_pause.load(Ordering::Relaxed));
        registry.set_pause_signal(&task_id, second_identity, false);
        assert!(!second_pause.load(Ordering::Relaxed));

        // The callbacks of the first attempt change nothing of the second one.
        let deadline = Instant::now() + Duration::from_secs(30);
        registry.mark_terminal(&task_id, first_identity);
        registry.revoke(&task_id, first_identity);
        registry.extend_deadline(&task_id, first_identity, deadline);
        registry.finish_renewal(&task_id, first_identity);
        assert_eq!(registry.count_failure(&task_id, first_identity), 0);
        assert!(registry.take(&task_id, first_identity).is_none());

        // The entry of the second attempt is untouched: its renewal still
        // runs, its failures and its deadline are unchanged and its handler
        // was not stopped.
        assert!(!token.is_cancelled());
        assert!(registry.is_renewing(&task_id, second_identity));
        assert_eq!(registry.failures(&task_id, second_identity), 1);
        let (_, entry_attempt, entry_deadline) = registry
            .active_attempts()
            .pop()
            .expect("the second attempt must hold its authority");
        assert_eq!(entry_attempt.id(), second.id());
        assert_ne!(entry_deadline, deadline);

        // The second attempt renews on its own.
        registry.extend_deadline(&task_id, second_identity, deadline);
        let (_, _, entry_deadline) = registry
            .active_attempts()
            .pop()
            .expect("the second attempt must hold its authority");
        assert_eq!(entry_deadline, deadline);
        registry.mark_terminal(&task_id, second_identity);
        assert!(registry.active_attempts().is_empty());
        assert!(!registry.start_renewal(&task_id, second_identity));
        registry.cancel(&task_id, second_identity);
        registry.revoke(&task_id, second_identity);
        assert!(!token.is_cancelled());
        registry.cancel_all();
        assert!(token.is_cancelled());
        assert!(registry.take(&task_id, second_identity).unwrap().terminal);
    }

    #[test]
    fn a_claimed_task_is_not_started_after_the_shutdown() {
        let shutdown = CancellationToken::new();
        assert!(
            may_dispatch(&shutdown),
            "a running worker dispatches a task"
        );

        shutdown.cancel();
        assert!(
            !may_dispatch(&shutdown),
            "a task that was claimed after the shutdown must not be started"
        );
    }

    #[test]
    fn the_renewal_of_a_replaced_attempt_does_not_count_a_failure() {
        let registry = Registry::default();
        let task_id = TaskId::new();
        let token = CancellationToken::new();

        let first = attempt(task_id, 1);
        let first_identity = AttemptIdentity::of(&first);
        registry.register(
            task_id,
            first.clone(),
            token.clone(),
            Arc::new(AtomicBool::new(false)),
            None,
            Instant::now(),
        );

        let second = attempt(task_id, 2);
        let second_identity = AttemptIdentity::of(&second);
        registry.register(
            task_id,
            second.clone(),
            token.clone(),
            Arc::new(AtomicBool::new(false)),
            None,
            Instant::now(),
        );

        // The failure of the first attempt is not counted for the second one.
        assert_eq!(registry.count_failure(&task_id, first_identity), 0);
        assert_eq!(registry.count_failure(&task_id, second_identity), 1);
        assert_eq!(registry.count_failure(&task_id, first_identity), 0);
    }

    #[test]
    fn a_background_cycle_is_bounded_by_the_lease() {
        let config = WorkerConfig {
            lease_ttl: Duration::from_secs(3),
            heartbeat_interval: Duration::from_millis(800),
            ..WorkerConfig::default()
        };
        assert_eq!(background_cycle_limit(&config), Duration::from_millis(1500));

        let config = WorkerConfig {
            lease_ttl: Duration::from_secs(2),
            heartbeat_interval: Duration::from_millis(300),
            ..WorkerConfig::default()
        };
        assert_eq!(background_cycle_limit(&config), Duration::from_secs(1));

        let config = WorkerConfig {
            lease_ttl: Duration::from_secs(2),
            heartbeat_interval: Duration::from_secs(3),
            ..WorkerConfig::default()
        };
        assert_eq!(background_cycle_limit(&config), Duration::from_secs(3));
    }

    #[test]
    fn the_permit_reservation_is_bounded_and_never_waits() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("the runtime must build");
        runtime.block_on(async {
            // A concurrency below the bound reserves every available permit.
            let permits = Arc::new(tokio::sync::Semaphore::new(3));
            let first = permits.clone().acquire_owned().await.expect("a permit");
            let reserved = reserve_permits(&permits, first).await;
            assert_eq!(reserved.len(), 3);
            assert_eq!(permits.available_permits(), 0);
            drop(reserved);
            assert_eq!(permits.available_permits(), 3);

            // A concurrency above the collection bound reserves exactly the
            // bound and leaves the rest available.
            let permits = Arc::new(tokio::sync::Semaphore::new(600));
            let first = permits.clone().acquire_owned().await.expect("a permit");
            let reserved = reserve_permits(&permits, first).await;
            assert_eq!(reserved.len(), MAX_TASK_COLLECTION_SIZE);
            assert_eq!(permits.available_permits(), 600 - MAX_TASK_COLLECTION_SIZE);
            drop(reserved);

            // A single available permit is reserved without waiting for more.
            let permits = Arc::new(tokio::sync::Semaphore::new(1));
            let first = permits.clone().acquire_owned().await.expect("a permit");
            let reserved = reserve_permits(&permits, first).await;
            assert_eq!(reserved.len(), 1);
        });
    }

    #[test]
    fn an_expired_attempt_is_revoked_without_a_seal_check() {
        let now = Instant::now();
        let deadline = now - Duration::from_millis(1);
        let budget = 3;
        // An expired attempt is revoked at once, also when its seal would tell
        // more and also when a sibling would have a later deadline.
        assert!(matches!(
            renewal_action(
                Some(&Err(Error::LeaseLost {
                    task_id: Uuid::nil(),
                })),
                true,
                0,
                budget,
                now,
                deadline,
            ),
            RenewalAction::Revoke
        ));
        assert!(matches!(
            renewal_action(
                Some(&Err(Error::Migration("stalled".to_owned()))),
                true,
                9,
                budget,
                now,
                deadline,
            ),
            RenewalAction::Revoke
        ));
    }

    #[test]
    fn a_seal_check_keeps_the_absolute_boundary_of_its_attempt() {
        let now = Instant::now();
        let later = now + Duration::from_secs(2);
        let budget = 3;

        // A lost lease within the authority keeps its own boundary.
        let check = renewal_action(
            Some(&Err(Error::LeaseLost {
                task_id: Uuid::nil(),
            })),
            false,
            0,
            budget,
            now,
            later,
        );
        assert!(matches!(check, RenewalAction::Check(deadline) if deadline == later));

        // An exhausted failure budget keeps the boundary as well, so an
        // earlier sibling is never delayed by a later one.
        let check = renewal_action(None, false, budget + 1, budget, now, later);
        assert!(matches!(check, RenewalAction::Check(deadline) if deadline == later));

        // A failed attempt within its budget keeps its handler.
        assert!(matches!(
            renewal_action(None, false, budget, budget, now, later),
            RenewalAction::Keep
        ));

        // A successful renewal carries the conservative boundary that was
        // stamped before the queue call, never the time after the response.
        let conservative = now + Duration::from_millis(900);
        let renewed = Ok(OffsetDateTime::UNIX_EPOCH);
        assert!(matches!(
            renewal_action(Some(&renewed), false, 0, budget, conservative, later),
            RenewalAction::Extend(boundary) if boundary == conservative
        ));
    }
}
