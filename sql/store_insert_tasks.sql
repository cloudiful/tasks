-- Inserts a set of tasks of the queue.
--
-- The requests are bound as one set, so the whole batch is one statement. The
-- columns that the library does not set keep the default of the schema. A
-- request with an idempotency key that already exists is not inserted, the
-- existing task stays untouched.
--
-- The payload is paired with its request by position and read from a jsonb
-- array, so a JSON null payload stays a jsonb null and is never converted to
-- SQL NULL. The optional columns that use absence (available_at,
-- idempotency_key) stay SQL NULL.
INSERT INTO cloudiful_tasks.tasks (
    id,
    namespace,
    queue,
    kind,
    payload,
    status,
    priority,
    available_at,
    idempotency_key,
    request_spec,
    max_attempts,
    retry_initial_delay_ns,
    retry_max_delay_ns
)
SELECT
    u.id,
    $1,
    $2,
    u.kind,
    p.payload,
    'queued',
    u.priority,
    COALESCE(u.available_at, now()),
    u.idempotency_key,
    u.request_spec,
    u.max_attempts,
    u.retry_initial_delay_ns,
    u.retry_max_delay_ns
FROM ROWS FROM (
    jsonb_to_recordset($3::jsonb) AS (
        id uuid,
        kind text,
        priority int,
        available_at timestamptz,
        idempotency_key text,
        request_spec jsonb,
        max_attempts int,
        retry_initial_delay_ns bigint,
        retry_max_delay_ns bigint
    )
) WITH ORDINALITY AS u(
    id,
    kind,
    priority,
    available_at,
    idempotency_key,
    request_spec,
    max_attempts,
    retry_initial_delay_ns,
    retry_max_delay_ns,
    ord
)
JOIN jsonb_array_elements($4::jsonb) WITH ORDINALITY AS p(payload, ord)
    ON p.ord = u.ord
ON CONFLICT (namespace, queue, idempotency_key) WHERE idempotency_key IS NOT NULL
DO NOTHING
RETURNING *
