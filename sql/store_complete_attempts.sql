-- Completes a set of attempts.
--
-- The tasks and the attempts were locked by the caller in task then attempt
-- order. Every attempt of the set is sealed on its own, the attempt must
-- still run, it must carry the fencing token of the caller and its lease
-- must not have expired. A cancellation that was requested before the
-- completion wins and seals the attempt as cancelled. The result of an
-- attempt is the result of its own completion, the completions are paired by
-- their position.
WITH input AS (
    SELECT v.attempt_id, v.ord, w.task_id, f.fence,
           CASE WHEN (p.payload ->> 'present')::boolean THEN p.payload -> 'value' END AS result
    FROM unnest($1::uuid[]) WITH ORDINALITY AS v(attempt_id, ord)
    JOIN unnest($2::uuid[]) WITH ORDINALITY AS w(task_id, ord) ON w.ord = v.ord
    JOIN unnest($3::uuid[]) WITH ORDINALITY AS f(fence, ord) ON f.ord = v.ord
    JOIN jsonb_array_elements($4::jsonb) WITH ORDINALITY AS p(payload, ord) ON p.ord = v.ord
),
sealed AS (
    UPDATE cloudiful_tasks.attempts AS a
    SET status = CASE WHEN t.status = 'cancel_requested' THEN 'cancelled' ELSE 'succeeded' END,
        finished_at = clock_timestamp(),
        lease_expires_at = NULL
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
SET status = CASE WHEN t.status = 'cancel_requested' THEN 'cancelled' ELSE 'succeeded' END,
    result = CASE WHEN t.status = 'cancel_requested' THEN NULL ELSE i.result END,
    finished_at = clock_timestamp(),
    updated_at = clock_timestamp(),
    pause_state = 'unpaused',
    terminal_reason = CASE WHEN t.status = 'cancel_requested' THEN 'cancelled' ELSE t.terminal_reason END
FROM input AS i
JOIN sealed AS s ON s.attempt_id = i.attempt_id
WHERE t.id = i.task_id
RETURNING t.*, i.attempt_id
