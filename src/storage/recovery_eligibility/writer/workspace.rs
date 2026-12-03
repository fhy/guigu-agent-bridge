use super::{RecoveryScope, SqliteConnection, effect_scope, refused, require, text_identity};
use crate::storage::recovery_eligibility::deletion::{self, ReleaseEvidence};

pub(crate) async fn delete_workspace(
    connection: &mut SqliteConnection,
    scope: Option<&RecoveryScope>,
    claim: &str,
    owner: &str,
    task: &str,
    fence: i64,
) -> Result<(), sqlx::Error> {
    let identity = text_identity("workspace_claims", claim)?;
    let routed = match scope {
        Some(scope) => Some(effect_scope::resolve(connection, scope, &identity).await?),
        None => None,
    };
    require(connection, routed.as_ref(), &identity).await?;
    let state: String = sqlx::query_scalar("SELECT state FROM workspace_claims WHERE claim_id=? AND runtime_owner=? AND task_id=? AND owner_fence=?")
        .bind(claim).bind(owner).bind(task).bind(fence).fetch_optional(&mut *connection).await?.ok_or_else(refused)?;
    if state == "recovery_needed" {
        require_terminal_workspace(connection, task, owner, fence).await?;
    } else if state != "active" {
        return Err(refused());
    }
    if let Some(scope) = routed.as_ref() {
        deletion::record(
            connection,
            &scope.context(),
            &identity,
            ReleaseEvidence {
                owner,
                task,
                fence,
                authority: scope.fence.as_ref(),
            },
        )
        .await?;
    }
    let deleted = sqlx::query("DELETE FROM workspace_claims WHERE claim_id=? AND runtime_owner=? AND task_id=? AND owner_fence=? AND state=?")
        .bind(claim).bind(owner).bind(task).bind(fence).bind(state).execute(connection).await?;
    if deleted.rows_affected() != 1 {
        return Err(refused());
    }
    Ok(())
}

// The durable image written only after failed setup has been reaped. This is
// not authority to delete: callers must also authenticate the row and its scope.
pub(crate) async fn require_terminal_workspace(
    c: &mut SqliteConnection,
    task: &str,
    owner: &str,
    fence: i64,
) -> Result<(), sqlx::Error> {
    let valid: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM task_admissions a JOIN tasks t USING(task_id) JOIN task_continuations c USING(task_id) JOIN deliveries d ON d.delivery_id=c.delivery_id AND d.task_id=c.task_id JOIN delivery_dispositions p ON p.delivery_id=d.delivery_id AND p.task_id=d.task_id AND p.attempt=d.attempt JOIN execution_leases l ON l.resource_key=c.resource_key AND l.task_id=c.task_id AND l.fence=c.lease_fence WHERE a.task_id=? AND a.state='terminal' AND t.version=2 AND c.state='terminal' AND c.revision=3 AND c.next_turn=1 AND c.completed_turns=1 AND c.observed_output_bytes=0 AND c.runtime_generation_version=1 AND l.owner_token=? AND l.fence=? AND l.state='released' AND d.attempt=1 AND d.acknowledged_at IS NOT NULL AND p.state='terminal' AND p.session_id IS NULL AND p.child_fingerprint IS NULL AND p.reap_status IS NULL AND p.reap_at IS NULL AND (SELECT count(*) FROM deliveries WHERE task_id=a.task_id)=1 AND (SELECT count(*) FROM task_events WHERE task_id=a.task_id)=3 AND EXISTS(SELECT 1 FROM task_events WHERE task_id=a.task_id AND seq=1 AND status='queued') AND EXISTS(SELECT 1 FROM task_events WHERE task_id=a.task_id AND seq=2 AND status='dispatched') AND EXISTS(SELECT 1 FROM task_events WHERE task_id=a.task_id AND seq=3 AND status='failed') AND (SELECT count(*) FROM continuation_response_receipts r WHERE r.task_id=c.task_id AND r.delivery_id=c.delivery_id AND r.resource_key=c.resource_key AND r.lease_fence=c.lease_fence AND r.continuation_revision=2 AND r.runtime_generation=c.runtime_generation AND r.outcome='structured')=1 AND NOT EXISTS(SELECT 1 FROM acp_output_sets WHERE task_id=a.task_id) AND NOT EXISTS(SELECT 1 FROM agent_work_queue WHERE task_id=a.task_id) AND NOT EXISTS(SELECT 1 FROM session_owner_bindings WHERE task_id=a.task_id))")
        .bind(task).bind(owner).bind(fence).fetch_one(c).await?;
    if valid { Ok(()) } else { Err(refused()) }
}
