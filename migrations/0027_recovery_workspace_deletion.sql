-- Keep the historical claim state when recording an exact released workspace.
DROP TRIGGER offline_recovery_workspace_deletion_requires_live_claim;

CREATE TRIGGER offline_recovery_workspace_deletion_requires_live_claim
BEFORE INSERT ON offline_recovery_workspace_deletions
WHEN NOT EXISTS (SELECT 1 FROM workspace_claims AS claim
    WHERE json_array(typeof(claim.claim_id)||':'||hex(CAST(claim.claim_id AS BLOB)))=NEW.canonical_pk
    AND claim.runtime_owner=NEW.runtime_owner AND claim.task_id=NEW.task_id
    AND claim.owner_fence=NEW.owner_fence
    AND (claim.state='active' OR (claim.state='recovery_needed'
        AND EXISTS (SELECT 1 FROM execution_leases AS lease
            WHERE lease.task_id=claim.task_id AND lease.owner_token=claim.runtime_owner
            AND lease.fence=claim.owner_fence AND lease.state='released'))))
BEGIN SELECT RAISE(ABORT, 'offline-recovery-deletion-without-claim'); END;
