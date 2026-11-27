-- Reads the identifiers of the tasks of the scope that are present.
--
-- The read takes no row lock. A task that is absent or belongs to another
-- namespace or another queue is not part of the result, so a caller can tell
-- a missing task from a task of another scope.
SELECT t.id
FROM cloudiful_tasks.tasks AS t
WHERE t.namespace = $1
  AND t.queue = $2
  AND t.id = ANY($3::uuid[])
ORDER BY t.id
