//! The idempotency rules of an enqueue.
//!
//! An idempotency key identifies a request inside one namespace and queue.
//! The same key with the same request returns the existing task, the same key
//! with a different request is a conflict. The comparison uses the
//! deterministic request specification, not the order of the keys of the
//! payload.

use sea_orm::ConnectionTrait;
use serde_json::Value;
use std::collections::HashMap;
use std::time::Duration;
use time::format_description::StaticFormatDescription;
use time::format_description::well_known::Rfc3339;
use time::macros::format_description;
use time::{OffsetDateTime, UtcOffset};
use uuid::Uuid;

use crate::error::{Error, Result};
use crate::model::{
    EnqueueOutcome, EnqueueRequest, Namespace, QueueName, RetryPolicy, Task, TaskId,
};
use crate::store;

/// Canonical representation of an availability timestamp in the persisted
/// request specification.
///
/// The representation is the UTC wall clock with exactly six fractional
/// digits, `YYYY-MM-DDTHH:MM:SS.ffffffZ`. Nanoseconds below the sixth digit
/// are truncated, the offset of the timestamp is normalized to UTC.
const AVAILABLE_AT_FORMAT: StaticFormatDescription =
    format_description!("[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:6]Z");

/// Builds the deterministic request specification of an enqueue request.
///
/// The specification covers every immutable part of the request. Two requests
/// with the same specification are the same intent, independent of the order
/// of the keys of the payload and of the moment the request was made.
///
/// The availability of the request is canonicalized to UTC. A timestamp whose
/// UTC wall clock lies outside the supported range is refused with an error
/// instead of a specification that cannot be compared.
pub fn canonical_request_spec(request: &EnqueueRequest) -> Result<String> {
    let mut spec = serde_json::Map::new();
    spec.insert(
        "available_at".to_owned(),
        available_at_value(request.available_at())?,
    );
    spec.insert(
        "kind".to_owned(),
        Value::String(request.kind().as_str().to_owned()),
    );
    spec.insert("payload".to_owned(), canonical_value(request.payload()));
    spec.insert("priority".to_owned(), Value::from(request.priority()));
    spec.insert("retry".to_owned(), retry_value(request.retry_policy()));
    Ok(serde_json::to_string(&Value::Object(spec))
        .expect("a request specification is serializable"))
}

/// Enqueues a set of tasks and resolves their idempotency keys.
///
/// The insert and the wake up notification belong to the transaction of the
/// caller, so the notification is only delivered when that transaction
/// commits. The notification is sent once, and only when the set created at
/// least one task.
///
/// The result holds one entry per request, in the order of the requests. A
/// request whose key already exists with the same specification resolves to
/// the existing task, a request whose key exists with another specification
/// is an idempotency conflict.
pub(crate) async fn enqueue_tasks<C: ConnectionTrait>(
    connection: &C,
    namespace: &Namespace,
    queue: &QueueName,
    requests: &[EnqueueRequest],
) -> Result<Vec<Result<EnqueueOutcome>>> {
    if requests.is_empty() {
        return Ok(Vec::new());
    }

    let mut specifications = Vec::with_capacity(requests.len());
    let mut identifiers = Vec::with_capacity(requests.len());
    let mut set = Vec::with_capacity(requests.len());
    // The payload is transported as its own JSON array, so a JSON null stays a
    // jsonb null element instead of becoming SQL NULL through a recordset.
    let mut payloads = Vec::with_capacity(requests.len());
    for request in requests {
        let specification = canonical_request_spec(request)?;
        let value =
            serde_json::from_str::<Value>(&specification).map_err(|error| Error::Validation {
                field: "request",
                reason: format!("the request specification is not valid json: {error}"),
            })?;
        let identifier = TaskId::new();
        specifications.push(value.clone());
        identifiers.push(identifier);
        set.push(request_set(request, identifier, &value)?);
        payloads.push(request.payload().clone());
    }

    let rows = store::insert_tasks(connection, namespace, queue, &set, &payloads).await?;
    let mut created: HashMap<Uuid, Task> = HashMap::with_capacity(rows.len());
    for task in rows {
        created.insert(task.id().as_uuid(), task);
    }

    if !created.is_empty() {
        store::notify_ready(connection).await?;
    }

    // The requests that were not created carry an idempotency key that already
    // exists. Their tasks are read in one statement.
    let mut keys = Vec::new();
    for (index, request) in requests.iter().enumerate() {
        if created.contains_key(&identifiers[index].as_uuid()) {
            continue;
        }
        if let Some(key) = request.idempotency_key() {
            keys.push(key.to_owned());
        }
    }
    let existing = if keys.is_empty() {
        Vec::new()
    } else {
        store::tasks_by_idempotency_keys_with_spec(connection, namespace, queue, &keys).await?
    };
    let existing: HashMap<String, (Task, Value)> = existing
        .into_iter()
        .filter_map(|(task, specification)| {
            let key = task.idempotency_key()?.to_owned();
            Some((key, (task, specification)))
        })
        .collect();

    let mut outcomes = Vec::with_capacity(requests.len());
    for (index, request) in requests.iter().enumerate() {
        if let Some(task) = created.get(&identifiers[index].as_uuid()) {
            outcomes.push(Ok(EnqueueOutcome::Created(task.clone())));
            continue;
        }
        let key = match request.idempotency_key() {
            Some(key) => key.to_owned(),
            None => {
                outcomes.push(Err(Error::NotFound));
                continue;
            }
        };
        // The lookup does not consume the entry: a collection may name the
        // same key more than once, and every request of that key resolves
        // against the task of the key.
        let Some((task, specification)) = existing.get(&key) else {
            outcomes.push(Err(Error::NotFound));
            continue;
        };
        if *specification != specifications[index] {
            outcomes.push(Err(Error::IdempotencyConflict { key }));
            continue;
        }
        outcomes.push(Ok(EnqueueOutcome::Existing(task.clone())));
    }
    Ok(outcomes)
}

/// The set representation of one request.
fn request_set(request: &EnqueueRequest, task_id: TaskId, specification: &Value) -> Result<Value> {
    let available_at =
        match request.available_at() {
            Some(available_at) => Value::String(available_at.format(&Rfc3339).map_err(
                |error| Error::Validation {
                    field: "available_at",
                    reason: format!("the timestamp cannot be represented: {error}"),
                },
            )?),
            None => Value::Null,
        };
    let mut entry = serde_json::Map::new();
    entry.insert(
        "id".to_owned(),
        Value::String(task_id.as_uuid().to_string()),
    );
    entry.insert(
        "kind".to_owned(),
        Value::String(request.kind().as_str().to_owned()),
    );
    entry.insert("priority".to_owned(), Value::from(request.priority()));
    entry.insert("available_at".to_owned(), available_at);
    entry.insert(
        "idempotency_key".to_owned(),
        match request.idempotency_key() {
            Some(key) => Value::String(key.to_owned()),
            None => Value::Null,
        },
    );
    entry.insert("request_spec".to_owned(), specification.clone());
    entry.insert(
        "max_attempts".to_owned(),
        Value::from(request.retry_policy().max_attempts()),
    );
    entry.insert(
        "retry_initial_delay_ns".to_owned(),
        Value::from(duration_nanos(request.retry_policy().initial_delay())),
    );
    entry.insert(
        "retry_max_delay_ns".to_owned(),
        Value::from(duration_nanos(request.retry_policy().max_delay())),
    );
    Ok(Value::Object(entry))
}

fn available_at_value(available_at: Option<OffsetDateTime>) -> Result<Value> {
    match available_at {
        Some(at) => {
            let utc = at
                .checked_to_offset(UtcOffset::UTC)
                .ok_or_else(|| Error::Validation {
                    field: "available_at",
                    reason: "the timestamp is outside the supported range in UTC".to_owned(),
                })?;
            let value = utc
                .format(AVAILABLE_AT_FORMAT)
                .map_err(|error| Error::Validation {
                    field: "available_at",
                    reason: format!("the timestamp cannot be represented: {error}"),
                })?;
            Ok(Value::String(value))
        }
        None => Ok(Value::Null),
    }
}

fn retry_value(retry: &RetryPolicy) -> Value {
    let mut value = serde_json::Map::new();
    value.insert(
        "initial_delay_ns".to_owned(),
        Value::from(duration_nanos(retry.initial_delay())),
    );
    value.insert("max_attempts".to_owned(), Value::from(retry.max_attempts()));
    value.insert(
        "max_delay_ns".to_owned(),
        Value::from(duration_nanos(retry.max_delay())),
    );
    Value::Object(value)
}

pub(crate) fn duration_nanos(duration: Duration) -> i64 {
    i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX)
}

fn canonical_value(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by(|left, right| left.0.cmp(right.0));
            let mut sorted = serde_json::Map::new();
            for (key, item) in entries {
                sorted.insert(key.clone(), canonical_value(item));
            }
            Value::Object(sorted)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonical_value).collect()),
        other => other.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::TaskKind;
    use time::macros::datetime;

    fn availability_value(available_at: OffsetDateTime) -> Value {
        available_at_value(Some(available_at)).unwrap()
    }

    #[test]
    fn the_specification_ignores_the_order_of_the_payload_keys() {
        let kind = TaskKind::new("demo").unwrap();
        let first = EnqueueRequest::new(kind.clone(), serde_json::json!({"a": 1, "b": 2}))
            .with_priority(3)
            .with_retry_policy(
                RetryPolicy::new(2, Duration::from_secs(1), Duration::from_secs(5)).unwrap(),
            );
        let second = EnqueueRequest::new(kind, serde_json::json!({"b": 2, "a": 1}))
            .with_priority(3)
            .with_retry_policy(
                RetryPolicy::new(2, Duration::from_secs(1), Duration::from_secs(5)).unwrap(),
            );

        assert_eq!(
            canonical_request_spec(&first).unwrap(),
            canonical_request_spec(&second).unwrap()
        );
    }

    #[test]
    fn the_specification_separates_different_requests() {
        let kind = TaskKind::new("demo").unwrap();
        let base = EnqueueRequest::new(kind.clone(), serde_json::json!({"a": 1}));
        let other_payload = EnqueueRequest::new(kind.clone(), serde_json::json!({"a": 2}));
        let other_priority =
            EnqueueRequest::new(kind.clone(), serde_json::json!({"a": 1})).with_priority(1);
        let other_retry = EnqueueRequest::new(kind, serde_json::json!({"a": 1})).with_retry_policy(
            RetryPolicy::new(2, Duration::from_secs(1), Duration::from_secs(5)).unwrap(),
        );

        let base_spec = canonical_request_spec(&base).unwrap();
        assert_ne!(base_spec, canonical_request_spec(&other_payload).unwrap());
        assert_ne!(base_spec, canonical_request_spec(&other_priority).unwrap());
        assert_ne!(base_spec, canonical_request_spec(&other_retry).unwrap());
    }

    #[test]
    fn the_specification_ignores_the_enqueue_time() {
        let kind = TaskKind::new("demo").unwrap();
        let request = EnqueueRequest::new(kind, serde_json::json!({"a": 1}));

        assert!(
            canonical_request_spec(&request)
                .unwrap()
                .contains("\"available_at\":null"),
            "the specification carries no enqueue time"
        );
    }

    #[test]
    fn the_availability_of_the_specification_has_six_fractional_digits() {
        assert_eq!(
            availability_value(datetime!(2024-01-02 03:04:05.123456 UTC)),
            Value::String("2024-01-02T03:04:05.123456Z".to_owned())
        );
        assert_eq!(
            availability_value(datetime!(2024-01-02 03:04:05 UTC)),
            Value::String("2024-01-02T03:04:05.000000Z".to_owned())
        );
    }

    #[test]
    fn the_availability_of_the_specification_truncates_below_the_microsecond() {
        assert_eq!(
            availability_value(datetime!(2024-01-02 03:04:05.123456789 UTC)),
            Value::String("2024-01-02T03:04:05.123456Z".to_owned())
        );
        assert_eq!(
            availability_value(datetime!(2024-01-02 03:04:05.999999999 UTC)),
            Value::String("2024-01-02T03:04:05.999999Z".to_owned())
        );
    }

    #[test]
    fn the_availability_of_the_specification_is_normalized_to_utc() {
        assert_eq!(
            availability_value(datetime!(2024-01-02 03:04:05.123456 +02:00)),
            Value::String("2024-01-02T01:04:05.123456Z".to_owned())
        );
        assert_eq!(
            availability_value(datetime!(2024-01-02 03:04:05.123456 -05:30)),
            Value::String("2024-01-02T08:34:05.123456Z".to_owned())
        );
    }

    #[test]
    fn the_availability_of_the_specification_covers_the_end_of_the_supported_range() {
        assert_eq!(
            availability_value(datetime!(9999-12-31 23:59:59 UTC)),
            Value::String("9999-12-31T23:59:59.000000Z".to_owned())
        );
    }

    #[test]
    fn an_availability_outside_the_supported_range_is_refused() {
        let error = available_at_value(Some(datetime!(9999-12-31 23:59:59 -01:00)))
            .expect_err("the utc wall clock of the timestamp is out of range");
        assert!(matches!(
            error,
            Error::Validation {
                field: "available_at",
                ..
            }
        ));
    }
}
