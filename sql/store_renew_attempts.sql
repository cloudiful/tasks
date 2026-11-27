-- Renews the leases of a set of attempts.
--
-- The attempts were locked by the caller, the statement renews only the
-- attempts that still run, that carry the fencing token of the caller and
-- whose lease did not expire. Every attempt of the set is renewed with one
-- statement, the lease of an attempt is measured against the clock of the
-- database after the lock was taken.
UPDATE cloudiful_tasks.attempts AS a
SET lease_expires_at = clock_timestamp() + ($4::bigint * interval '1 millisecond')
FROM unnest($1::uuid[]) WITH ORDINALITY AS v(attempt_id, ord)
JOIN unnest($2::uuid[]) WITH ORDINALITY AS w(task_id, ord) ON w.ord = v.ord
JOIN unnest($3::uuid[]) WITH ORDINALITY AS f(fence, ord) ON f.ord = v.ord
WHERE a.id = v.attempt_id
  AND a.task_id = w.task_id
  AND a.fencing_token = f.fence
  AND a.status = 'running'
  AND a.lease_expires_at > clock_timestamp()
RETURNING a.id, a.lease_expires_at
