-- Locks the existing tasks of the queue of a batch and reads their status.
--
-- Only the identifier and the status are read, the opaque payload of a task
-- stays unloaded. The rows are locked in identifier order, so two batches of
-- the same queue take their locks in the same order. A task that is absent or
-- belongs to another namespace or another queue is not part of the result.
SELECT t.id, t.status
FROM cloudiful_tasks.tasks AS t
WHERE t.namespace = $1
  AND t.queue = $2
  AND t.id = ANY($3::uuid[])
ORDER BY t.id
FOR UPDATE
