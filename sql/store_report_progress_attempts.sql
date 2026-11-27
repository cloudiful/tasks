-- Writes the progress reports of a set of attempts.
--
-- The attempts were locked by the caller, the statement writes only the
-- attempts that still run, that carry the fencing token of the caller and
-- whose lease did not expire. The payload of an attempt is the progress of
-- its own report, the reports are paired by their position.
UPDATE cloudiful_tasks.attempts AS a
SET progress = p.payload -> 'value',
    progress_updated_at = clock_timestamp()
FROM unnest($1::uuid[]) WITH ORDINALITY AS v(attempt_id, ord)
JOIN unnest($2::uuid[]) WITH ORDINALITY AS w(task_id, ord) ON w.ord = v.ord
JOIN unnest($3::uuid[]) WITH ORDINALITY AS f(fence, ord) ON f.ord = v.ord
JOIN jsonb_array_elements($4::jsonb) WITH ORDINALITY AS p(payload, ord) ON p.ord = v.ord
WHERE a.id = v.attempt_id
  AND a.task_id = w.task_id
  AND a.fencing_token = f.fence
  AND a.status = 'running'
  AND a.lease_expires_at > clock_timestamp()
RETURNING a.id
