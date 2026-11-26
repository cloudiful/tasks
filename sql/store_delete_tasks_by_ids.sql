-- Deletes the locked terminal tasks of the queue.
--
-- The identifiers are the ones the lock statement returned, so a task that
-- appeared concurrently after the lock is never deleted. Only a terminal task
-- of the namespace and the queue is deleted; the attempts of the task are
-- removed by the ON DELETE CASCADE of the foreign key.
DELETE FROM cloudiful_tasks.tasks
WHERE namespace = $1
  AND queue = $2
  AND id = ANY($3::uuid[])
  AND status IN ('succeeded', 'failed', 'cancelled')
RETURNING id
