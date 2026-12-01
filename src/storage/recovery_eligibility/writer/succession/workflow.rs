//! Native queue transition for the exact frozen startup association only.
use super::{RecoveryScope, lineage, state};
use crate::native_succession::post_ack::inputs::Inputs;
use crate::storage::recovery_eligibility::{EffectDomain, require_lineage, writer};
use sqlx::{Row, SqliteConnection};

// A deleted workspace is authenticated by its immutable receipt, never by the
// live-row writer. The caller separately checks task, lease owner and fence.
pub(crate) async fn require_workspace_history(
    c: &mut SqliteConnection,
    scope: Option<&RecoveryScope>,
) -> Result<(), sqlx::Error> {
    let Some(scope) = scope else {
        return Ok(());
    };
    writer::validate_scope(c, Some(scope)).await?;
    // Includes receipt digest, historical context, classification, exact deleted
    // snapshot and absence of the live row. Run even with no receipts so deleting
    // a receipt cannot hide a still-classified workspace from this check.
    crate::storage::recovery_eligibility::bootstrap::readback::inventory(c, &scope.context()).await
}

pub(super) async fn transition(
    c: &mut SqliteConnection,
    scope: &RecoveryScope,
    inputs: &Inputs,
    now: &str,
) -> Result<(), sqlx::Error> {
    let w = inputs
        .workflow
        .as_ref()
        .ok_or_else(|| state::refuse("workflow-input"))?;
    w.queue.unchanged(c).await?;
    w.binding.unchanged(c).await?;
    let id = &inputs.attempt.identity;
    let queue = writer::text_identity("agent_work_queue", &w.queue_id()?)?;
    // This adapter grants only the new, typed native queue transition. The generic
    // writer and the existing native table whitelist remain unchanged.
    require_lineage(c, &scope.context(), EffectDomain::Matrix, &queue).await?;
    let row = sqlx::query("SELECT original_revision,original_digest,parent_relations FROM offline_recovery_rows WHERE table_name='agent_work_queue' AND canonical_pk=? AND disposition IN ('eligible_new','eligible_preserved')")
        .bind(&queue.key).fetch_one(&mut *c).await?;
    let mutation = writer::Mutation {
        identity: queue,
        revision: row.try_get(0)?,
        digest: row.try_get(1)?,
        parents: row.try_get(2)?,
        released_lease: None,
    };
    w.queue
        .integer("revision")?
        .checked_add(1)
        .ok_or_else(|| state::refuse("workflow-revision"))?;
    let changed = sqlx::query("UPDATE agent_work_queue SET state='recovery_needed',reason='native_containment_unknown',revision=revision+1,updated_at=? WHERE queue_id=? AND task_id=? AND delivery_id=? AND revision=? AND runtime_owner=? AND owner_fence=? AND state=? AND send_started=1")
        .bind(now).bind(w.queue_id()?).bind(&id.task_id).bind(&id.delivery_id)
        .bind(w.queue.integer("revision")?).bind(&id.lease_owner).bind(id.lease_fence)
        .bind(w.queue.text("state")?).execute(&mut *c).await?;
    if changed.rows_affected() != 1 {
        return Err(state::refuse("workflow-queue-cas"));
    }
    lineage::complete(c, scope, mutation).await
}

pub(super) async fn disposition(
    c: &mut SqliteConnection,
    inputs: &Inputs,
) -> Result<(), sqlx::Error> {
    let w = inputs
        .workflow
        .as_ref()
        .ok_or_else(|| state::refuse("workflow-input"))?;
    let id = &inputs.attempt.identity;
    let result = sqlx::query("UPDATE delivery_dispositions SET state='outcome_unknown',reason_code='recovery_needed' WHERE delivery_id=? AND task_id=? AND attempt=? AND state=? AND session_id IS ? AND child_fingerprint IS ? AND reason_code IS ? AND reap_status IS ? AND reap_at IS ?")
        .bind(&id.delivery_id).bind(&id.task_id).bind(id.attempt).bind(&inputs.attempt.disposition_state)
        .bind(&w.disposition_session).bind(&w.fingerprint).bind(&inputs.attempt.disposition_reason)
        .bind(&inputs.attempt.disposition_reap_status).bind(&inputs.attempt.disposition_reap_at)
        .execute(c).await?;
    if result.rows_affected() != 1 {
        return Err(state::refuse("workflow-disposition-cas"));
    }
    Ok(())
}

pub(super) fn contained(
    inputs: &Inputs,
    owner: &crate::native_succession::state::Owner,
) -> Result<(), sqlx::Error> {
    let w = inputs
        .workflow
        .as_ref()
        .ok_or_else(|| state::refuse("workflow-input"))?;
    w.validate_image(crate::native_succession::post_ack::ReadMode::Containment)?;
    let a = &inputs.attempt;
    if a.identity.runtime_instance != owner.token
        || a.admission_state != "recovery_needed"
        || a.admission_revision < 2
        || a.disposition_state != "outcome_unknown"
        || a.disposition_reason.as_deref() != Some("recovery_needed")
        || a.lease_state != "released"
        || !inputs.workspaces.is_empty()
        || w.queue.text("reason")?.as_deref() != Some("native_containment_unknown")
        || inputs
            .continuation
            .as_ref()
            .is_some_and(|v| v.state != "recovery_needed" || v.revision < 2)
    {
        return Err(state::refuse("workflow-contained"));
    }
    Ok(())
}
