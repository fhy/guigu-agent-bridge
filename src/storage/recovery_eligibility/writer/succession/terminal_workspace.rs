//! Close only the terminal failed-setup residue, under publication's current
//! process exclusion and BEGIN IMMEDIATE transaction. Never assert past reap.
use super::{EffectDomain, RecoveryScope, SqliteConnection, State, state, text_identity};

pub(super) async fn close(
    c: &mut SqliteConnection,
    scope: &RecoveryScope,
    expected: &State,
    proof: &super::Exclusion,
) -> Result<(), sqlx::Error> {
    let claims: Vec<(String, String, String, i64, i64, String)> = sqlx::query_as(
        "SELECT w.claim_id,w.task_id,w.runtime_owner,w.owner_fence,w.revision,w.canonical_path FROM workspace_claims w JOIN task_admissions a USING(task_id) WHERE a.runtime_instance=? AND a.state='terminal' AND w.state='recovery_needed' ORDER BY w.claim_id")
        .bind(&expected.owner.token).fetch_all(&mut *c).await?;
    for (claim, task, owner, fence, revision, path) in claims {
        let config = proof
            .decision_config
            .as_ref()
            .ok_or_else(|| state::refuse("terminal-workspace-exclusion"))?;
        if proof.owner != expected.owner
            || !proof
                .boot
                .as_ref()
                .is_some_and(|boot| boot.valid_for(&expected.owner))
            || !config
                .agents
                .values()
                .filter(|a| a.enabled)
                .flat_map(|a| a.workspace.iter().chain(&a.additional_workspaces))
                .any(|p| p == std::path::Path::new(&path))
        {
            return Err(state::refuse("terminal-workspace-exclusion"));
        }
        super::super::workspace::require_terminal_workspace(c, &task, &owner, fence).await?;
        // Validate each persisted fact used by the terminal predicate, including
        // event and response receipt rows which are not workspace parents.
        let mut ids = vec![
            text_identity("workspace_claims", &claim)?,
            text_identity("tasks", &task)?,
            text_identity("task_admissions", &task)?,
            text_identity("task_continuations", &task)?,
        ];
        for (table, query) in [
            (
                "execution_leases",
                "SELECT resource_key FROM execution_leases WHERE task_id=?",
            ),
            (
                "deliveries",
                "SELECT delivery_id FROM deliveries WHERE task_id=?",
            ),
            (
                "delivery_dispositions",
                "SELECT delivery_id FROM delivery_dispositions WHERE task_id=?",
            ),
            (
                "task_events",
                "SELECT event_id FROM task_events WHERE task_id=?",
            ),
            (
                "continuation_response_receipts",
                "SELECT idempotency_key FROM continuation_response_receipts WHERE task_id=?",
            ),
        ] {
            for key in sqlx::query_scalar::<_, String>(query)
                .bind(&task)
                .fetch_all(&mut *c)
                .await?
            {
                ids.push(text_identity(table, &key)?);
            }
        }
        for id in ids {
            super::super::super::require_lineage(c, &scope.context(), EffectDomain::Matrix, &id)
                .await?;
        }
        let id = text_identity("workspace_claims", &claim)?;
        super::super::super::deletion::record(
            c,
            &scope.context(),
            &id,
            super::super::super::deletion::ReleaseEvidence {
                owner: &owner,
                task: &task,
                fence,
                authority: None,
            },
        )
        .await?;
        let changed = sqlx::query("DELETE FROM workspace_claims WHERE claim_id=? AND task_id=? AND runtime_owner=? AND owner_fence=? AND revision=? AND state='recovery_needed'")
            .bind(&claim).bind(&task).bind(&owner).bind(fence).bind(revision).execute(&mut *c).await?;
        if changed.rows_affected() != 1 {
            return Err(state::refuse("terminal-workspace-cas"));
        }
    }
    Ok(())
}
