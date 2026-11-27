-- Reads the tasks of a set of idempotency keys.
--
-- The read is scoped to the namespace and the queue of the caller and matches
-- the exact keys. A key that is absent or belongs to another namespace or
-- another queue is not part of the result. The tasks are ordered by their
-- identifier.
SELECT t.*
FROM cloudiful_tasks.tasks AS t
WHERE t.namespace = $1
  AND t.queue = $2
  AND t.idempotency_key = ANY($3::text[])
ORDER BY t.id
