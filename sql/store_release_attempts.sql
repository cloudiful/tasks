-- Releases a set of attempts without spending their failure budget.
--
-- The tasks and the attempts were locked by the caller in task then attempt
-- order. Only the attempt that the caller owns is released: the namespace,
-- the queue, the task, the attempt, the fencing token and the worker of the
-- attempt must match, the attempt must still run and its lease must not have
-- expired. A cancellation that was requested before the release wins and
-- seals the attempt as cancelled, a task that waits for a cooperative pause
-- stays paused and unclaimable.
--
-- The attempt count already counts the attempt, the release only adds it to
-- the released counter, so the effective failure budget of the task does not
-- change. The task becomes queued and immediately claimable, without a
-- backoff.
WITH input AS (
    SELECT v.attempt_id, v.ord, w.task_id, f.fence
    FROM unnest($1::uuid[]) WITH ORDINALITY AS v(attempt_id, ord)
    JOIN unnest($2::uuid[]) WITH ORDINALITY AS w(task_id, ord) ON w.ord = v.ord
    JOIN unnest($3::uuid[]) WITH ORDINALITY AS f(fence, ord) ON f.ord = v.ord
),
sealed AS (
    UPDATE cloudiful_tasks.attempts AS a
    SET status = CASE WHEN t.status = 'cancel_requested' THEN 'cancelled' ELSE 'released' END,
        finished_at = clock_timestamp(),
        lease_expires_at = NULL,
        error = NULL,
        paused_at = NULL
    FROM input AS i
    JOIN cloudiful_tasks.tasks AS t ON t.id = i.task_id
    WHERE a.id = i.attempt_id
      AND a.task_id = i.task_id
      AND a.fencing_token = i.fence
      AND a.worker_id = $4
      AND a.status = 'running'
      AND a.lease_expires_at > clock_timestamp()
    RETURNING a.task_id, a.id AS attempt_id, (a.status = 'released') AS released
)
UPDATE cloudiful_tasks.tasks AS t
SET status = CASE WHEN t.status = 'cancel_requested' THEN 'cancelled' ELSE 'queued' END,
    pause_state = CASE
        WHEN t.status = 'cancel_requested' THEN 'unpaused'
        WHEN t.pause_state = 'unpaused' THEN 'unpaused'
        ELSE 'paused'
    END,
    released_attempts = t.released_attempts + CASE WHEN s.released THEN 1 ELSE 0 END,
    available_at = CASE WHEN t.status = 'cancel_requested' THEN t.available_at ELSE clock_timestamp() END,
    result = NULL,
    finished_at = CASE WHEN t.status = 'cancel_requested' THEN clock_timestamp() ELSE NULL END,
    terminal_reason = CASE WHEN t.status = 'cancel_requested' THEN 'cancelled' ELSE NULL END,
    updated_at = clock_timestamp()
FROM input AS i
JOIN sealed AS s ON s.attempt_id = i.attempt_id
WHERE t.id = i.task_id
RETURNING t.*, i.attempt_id
