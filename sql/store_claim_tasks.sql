-- Claims a bounded set of ready tasks of the queue.
--
-- The candidates are the queued and unpaused tasks of the queue whose
-- availability has passed. An optional set of identifiers restricts the claim
-- to those tasks, the claim never falls back to another task. The candidate
-- rows are locked with `FOR UPDATE SKIP LOCKED`, so a task that is locked by
-- another transaction is skipped instead of waited for.
--
-- Every claimed task receives exactly one running attempt with its own
-- identifier and its own fencing token.
WITH candidate AS (
    SELECT ready.id, ready.attempt_count, ready.pause_generation
    FROM (
        SELECT t.id, t.attempt_count, t.pause_generation
        FROM cloudiful_tasks.tasks AS t
        WHERE t.namespace = $1
          AND t.queue = $2
          AND t.status = 'queued'
          AND t.pause_state = 'unpaused'
          AND t.available_at <= clock_timestamp()
          AND ($6::uuid[] IS NULL OR t.id = ANY($6::uuid[]))
        ORDER BY t.priority DESC, t.available_at, t.created_at, t.id
        FOR UPDATE SKIP LOCKED
        LIMIT $5
    ) AS ready
),
claimed AS (
    UPDATE cloudiful_tasks.tasks AS t
    SET status = 'running',
        attempt_count = t.attempt_count + 1,
        updated_at = clock_timestamp()
    FROM candidate AS c
    WHERE t.id = c.id
    RETURNING t.id, t.attempt_count, t.pause_generation
),
sealed_attempt AS (
    INSERT INTO cloudiful_tasks.attempts (
        id,
        task_id,
        attempt_number,
        worker_id,
        fencing_token,
        status,
        lease_expires_at,
        started_at,
        pause_generation
    )
    SELECT
        gen_random_uuid(),
        c.id,
        c.attempt_count,
        $3,
        gen_random_uuid(),
        'running',
        clock_timestamp() + ($4::bigint * interval '1 millisecond'),
        clock_timestamp(),
        c.pause_generation
    FROM claimed AS c
    RETURNING
        task_id,
        id,
        attempt_number,
        worker_id,
        fencing_token,
        status,
        lease_expires_at,
        started_at,
        finished_at,
        error,
        progress,
        progress_updated_at,
        pause_generation,
        paused_at
)
SELECT *
FROM sealed_attempt
ORDER BY attempt_number, task_id
