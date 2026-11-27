-- Locks the attempts of a set for update.
--
-- The rows are locked in identifier order, so two sets of the same queue take
-- their locks in the same order. The caller locks the tasks of the set before
-- it locks the attempts, so that every operation of a task takes its locks in
-- the same order. An attempt of a task that is absent or belongs to another
-- namespace or another queue is not part of the result.
SELECT a.id, a.task_id, a.fencing_token, a.worker_id, a.status
FROM cloudiful_tasks.attempts AS a
WHERE a.id = ANY($1::uuid[])
  AND EXISTS (
      SELECT 1
      FROM cloudiful_tasks.tasks AS t
      WHERE t.id = a.task_id
        AND t.namespace = $2
        AND t.queue = $3
  )
ORDER BY a.id
FOR UPDATE OF a
