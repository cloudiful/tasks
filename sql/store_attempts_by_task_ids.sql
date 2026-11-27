-- Reads the attempts of a set of tasks.
--
-- Every task of the set contributes at most the requested number of its
-- attempts, the newest attempt of a task first. The window is computed once
-- for the whole set, so the read is a single statement. The attempts are
-- ordered by the identifier of their task and then by their history.
SELECT
    windowed.id,
    windowed.task_id,
    windowed.attempt_number,
    windowed.worker_id,
    windowed.fencing_token,
    windowed.status,
    windowed.lease_expires_at,
    windowed.started_at,
    windowed.finished_at,
    windowed.error,
    windowed.progress,
    windowed.progress_updated_at,
    windowed.pause_generation,
    windowed.paused_at
FROM (
    SELECT
        a.*,
        row_number() OVER (
            PARTITION BY a.task_id
            ORDER BY a.attempt_number DESC
        ) AS history_rank
    FROM cloudiful_tasks.attempts AS a
    INNER JOIN cloudiful_tasks.tasks AS t ON t.id = a.task_id
    WHERE t.namespace = $1
      AND t.queue = $2
      AND a.task_id = ANY($3::uuid[])
) AS windowed
WHERE windowed.history_rank <= $4
ORDER BY windowed.task_id, windowed.attempt_number DESC
