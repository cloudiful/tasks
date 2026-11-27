-- Requests the cancellation of a set of tasks.
--
-- A queued task is cancelled at once, a running task is marked for
-- cancellation. A task that is already cancel requested keeps its state. The
-- identifiers are the ones the caller locked, so the rows are updated in the
-- order of the lock of the caller.
UPDATE cloudiful_tasks.tasks
SET status = CASE
        WHEN status = 'queued' THEN 'cancelled'
        WHEN status = 'running' THEN 'cancel_requested'
        ELSE status
    END,
    cancel_requested_at = CASE
        WHEN status = 'queued' THEN clock_timestamp()
        ELSE COALESCE(cancel_requested_at, clock_timestamp())
    END,
    finished_at = CASE WHEN status = 'queued' THEN clock_timestamp() ELSE finished_at END,
    terminal_reason = CASE WHEN status = 'queued' THEN 'cancelled' ELSE terminal_reason END,
    pause_state = CASE WHEN status = 'queued' THEN 'unpaused' ELSE pause_state END,
    updated_at = clock_timestamp()
WHERE id = ANY($3::uuid[]) AND namespace = $1 AND queue = $2
  AND status IN ('queued', 'running', 'cancel_requested')
RETURNING *
