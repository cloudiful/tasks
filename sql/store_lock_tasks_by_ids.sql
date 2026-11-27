-- Locks the existing tasks of a set for update.
--
-- The rows are locked in identifier order, so two sets of the same queue take
-- their locks in the same order. A task that is absent or belongs to another
-- namespace or another queue is not part of the result.
SELECT t.*
FROM cloudiful_tasks.tasks AS t
WHERE t.namespace = $1
  AND t.queue = $2
  AND t.id = ANY($3::uuid[])
ORDER BY t.id
FOR UPDATE
