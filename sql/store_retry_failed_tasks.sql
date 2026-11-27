-- Grants the requested additional attempts to a set of failed tasks.
--
-- The new budget of a task is the effective number of attempts that ran plus
-- the additional attempts of its own request, the unused budget of the task is
-- not granted again. The effective number of attempts excludes the attempts
-- that parked at a cooperative pause checkpoint and the attempts that their
-- owner released, so neither a parked attempt nor a released attempt consumes
-- the failure budget. The limit is checked, the sum cannot overflow the
-- column.
--
-- The identifiers and the additional attempts are paired by their position.
UPDATE cloudiful_tasks.tasks AS t
SET status = 'queued',
    max_attempts = LEAST(
        (t.attempt_count - t.paused_attempts - t.released_attempts)::bigint + u.additional::bigint,
        $5::bigint
    )::integer,
    pause_state = 'unpaused',
    available_at = clock_timestamp(),
    finished_at = NULL,
    terminal_reason = NULL,
    result = NULL,
    updated_at = clock_timestamp()
FROM unnest($3::uuid[], $4::bigint[]) AS u(id, additional)
WHERE t.id = u.id
  AND t.namespace = $1
  AND t.queue = $2
  AND t.status = 'failed'
RETURNING t.*
