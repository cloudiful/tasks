-- Reads the active tasks of one kind, optionally of a set of identifiers.
--
-- An optional set of identifiers restricts the read to those tasks, a task of
-- another kind is not part of the result. The tasks belong to the namespace
-- and the queue of the caller and carry the given kind. The read takes no row
-- lock.
--
-- The limit is one above the bound of a collection, so a caller can tell a
-- complete result from a truncated one.
WITH active AS (
    SELECT t.id
    FROM cloudiful_tasks.tasks AS t
    WHERE t.namespace = $1
      AND t.queue = $2
      AND t.kind = $3
      AND ($5::uuid[] IS NULL OR t.id = ANY($5::uuid[]))
      AND (
          t.status IN ('queued', 'running', 'cancel_requested')
          OR EXISTS (
              SELECT 1
              FROM cloudiful_tasks.attempts AS a
              WHERE a.task_id = t.id
                AND a.status = 'running'
                AND a.lease_expires_at > now() - ($4::bigint * interval '1 microsecond')
          )
      )
    ORDER BY t.id
    LIMIT 513
)
SELECT t.*
FROM cloudiful_tasks.tasks AS t
INNER JOIN active ON active.id = t.id
ORDER BY t.id
