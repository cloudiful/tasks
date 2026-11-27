-- Fails a set of attempts.
--
-- The tasks and the attempts were locked by the caller in task then attempt
-- order. Every attempt of the set is sealed on its own, the attempt must
-- still run, it must carry the fencing token of the caller and its lease
-- must not have expired. A retryable failure schedules the task again while
-- the budget of the task allows it, a permanent failure ends the task. A
-- cancellation that was requested before the failure wins. The error and the
-- budget of an attempt are the ones of its own failure, the failures are
-- paired by their position.
WITH input AS (
    SELECT v.attempt_id, v.ord, w.task_id, f.fence,
           CASE WHEN (p.payload ->> 'present')::boolean THEN p.payload -> 'value' END AS error,
           (p.payload ->> 'retryable')::boolean AS retryable,
           (p.payload ->> 'delay')::bigint AS delay
    FROM unnest($1::uuid[]) WITH ORDINALITY AS v(attempt_id, ord)
    JOIN unnest($2::uuid[]) WITH ORDINALITY AS w(task_id, ord) ON w.ord = v.ord
    JOIN unnest($3::uuid[]) WITH ORDINALITY AS f(fence, ord) ON f.ord = v.ord
    JOIN jsonb_array_elements($4::jsonb) WITH ORDINALITY AS p(payload, ord) ON p.ord = v.ord
),
sealed AS (
    UPDATE cloudiful_tasks.attempts AS a
    SET status = CASE WHEN t.status = 'cancel_requested' THEN 'cancelled' ELSE 'failed' END,
        finished_at = clock_timestamp(),
        lease_expires_at = NULL,
        error = i.error
    FROM input AS i
    JOIN cloudiful_tasks.tasks AS t ON t.id = i.task_id
    WHERE a.id = i.attempt_id
      AND a.task_id = i.task_id
      AND a.fencing_token = i.fence
      AND a.status = 'running'
      AND a.lease_expires_at > clock_timestamp()
    RETURNING a.task_id, a.id AS attempt_id
)
UPDATE cloudiful_tasks.tasks AS t
SET status = CASE
        WHEN t.status = 'cancel_requested' THEN 'cancelled'
        WHEN i.retryable
            AND (t.attempt_count - t.paused_attempts - t.released_attempts) < t.max_attempts THEN 'queued'
        ELSE 'failed'
    END,
    pause_state = 'unpaused',
    available_at = CASE
        WHEN t.status = 'cancel_requested' THEN t.available_at
        WHEN i.retryable
            AND (t.attempt_count - t.paused_attempts - t.released_attempts) < t.max_attempts
            THEN clock_timestamp() + (i.delay * interval '1 microsecond')
        ELSE t.available_at
    END,
    result = NULL,
    finished_at = CASE
        WHEN t.status = 'cancel_requested' THEN clock_timestamp()
        WHEN i.retryable
            AND (t.attempt_count - t.paused_attempts - t.released_attempts) < t.max_attempts THEN NULL
        ELSE clock_timestamp()
    END,
    terminal_reason = CASE
        WHEN t.status = 'cancel_requested' THEN 'cancelled'
        WHEN i.retryable
            AND (t.attempt_count - t.paused_attempts - t.released_attempts) < t.max_attempts THEN NULL
        ELSE 'failed'
    END,
    updated_at = clock_timestamp()
FROM input AS i
JOIN sealed AS s ON s.attempt_id = i.attempt_id
WHERE t.id = i.task_id
RETURNING t.*, i.attempt_id
