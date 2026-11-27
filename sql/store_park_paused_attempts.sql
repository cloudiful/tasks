-- Seals a set of attempts as parked pause checkpoints.
--
-- The tasks and the attempts were locked by the caller in task then attempt
-- order. Every attempt of the set is parked on its own, the attempt must
-- still run, it must carry the fencing token of the caller and its lease
-- must not have expired. A running attempt that parked while a pause is
-- still active leaves the task queued and paused; a park that races a resume
-- leaves the task queued and unpaused so the continuation is claimable again.
-- A cancellation that was requested before the park wins. The attempt count
-- already counts the attempt, the park only adds it to the parked counter, so
-- the effective failure budget is not consumed.
WITH input AS (
    SELECT v.attempt_id, v.ord, w.task_id, f.fence
    FROM unnest($1::uuid[]) WITH ORDINALITY AS v(attempt_id, ord)
    JOIN unnest($2::uuid[]) WITH ORDINALITY AS w(task_id, ord) ON w.ord = v.ord
    JOIN unnest($3::uuid[]) WITH ORDINALITY AS f(fence, ord) ON f.ord = v.ord
),
sealed AS (
    UPDATE cloudiful_tasks.attempts AS a
    SET status = CASE WHEN t.status = 'cancel_requested' THEN 'cancelled' ELSE 'paused' END,
        finished_at = clock_timestamp(),
        lease_expires_at = NULL,
        error = CASE WHEN t.status = 'cancel_requested' THEN a.error ELSE NULL END,
        paused_at = CASE WHEN t.status = 'cancel_requested' THEN NULL ELSE clock_timestamp() END
    FROM input AS i
    JOIN cloudiful_tasks.tasks AS t ON t.id = i.task_id
    WHERE a.id = i.attempt_id
      AND a.task_id = i.task_id
      AND a.fencing_token = i.fence
      AND a.status = 'running'
      AND a.lease_expires_at > clock_timestamp()
    RETURNING a.task_id, a.id AS attempt_id, (a.status = 'paused') AS paused
)
UPDATE cloudiful_tasks.tasks AS t
SET status = CASE WHEN t.status = 'cancel_requested' THEN 'cancelled' ELSE 'queued' END,
    pause_state = CASE
        WHEN t.status = 'cancel_requested' THEN 'unpaused'
        WHEN t.pause_state = 'unpaused' THEN 'unpaused'
        ELSE 'paused'
    END,
    paused_attempts = t.paused_attempts + CASE WHEN s.paused THEN 1 ELSE 0 END,
    finished_at = CASE WHEN t.status = 'cancel_requested' THEN clock_timestamp() ELSE NULL END,
    terminal_reason = CASE WHEN t.status = 'cancel_requested' THEN 'cancelled' ELSE NULL END,
    updated_at = clock_timestamp()
FROM input AS i
JOIN sealed AS s ON s.attempt_id = i.attempt_id
WHERE t.id = i.task_id
RETURNING t.*, i.attempt_id
