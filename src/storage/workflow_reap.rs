use super::workflow_binding::binding_context;
use super::{ReliabilityError, ReliabilityStore, SessionOwnerBinding};
use crate::{bus::QueueLeaseContext, storage::recovery_eligibility::writer};
impl ReliabilityStore {
    pub(crate) async fn reap_workflow_binding(
        &self,
        context: &QueueLeaseContext,
        expected: &SessionOwnerBinding,
        proof: &crate::acp::WorkflowReapProof,
        now: &str,
    ) -> Result<(), ReliabilityError> {
        binding_context(expected, context)?;
        if !proof.matches(expected) || !matches!(expected.state, "bound" | "unknown") {
            return Err(ReliabilityError::WorkflowConflict);
        }
        let mut tx = writer::begin(&self.pool, self.recovery.as_ref()).await?;
        let found = crate::storage::session_binding_history::read_exact_attempt(
            &mut tx,
            crate::storage::session_binding_history::BindingAttemptKey {
                binding: expected,
                revision: expected.binding_revision,
            },
        )
        .await?
        .ok_or(ReliabilityError::WorkflowConflict)?;
        if found != *expected {
            return Err(ReliabilityError::WorkflowConflict);
        }
        let state: String=sqlx::query_scalar("SELECT state FROM agent_work_queue WHERE queue_id=? AND task_id=? AND delivery_id=? AND revision=? AND runtime_owner=? AND owner_fence=?")
            .bind(&context.identity.queue_id).bind(&expected.task_id).bind(&expected.delivery_id).bind(context.identity.queue_revision).bind(&context.lease_owner).bind(context.owner_fence).fetch_one(&mut *tx).await?;
        if !matches!(state.as_str(), "running" | "completed" | "recovery_needed") {
            return Err(ReliabilityError::WorkflowConflict);
        }
        released_current_slot(&mut tx, self.recovery.as_ref(), context, expected, &state).await?;
        for (table, key) in [
            ("agent_work_queue", context.identity.queue_id.as_str()),
            ("execution_leases", expected.resource_key.as_str()),
            ("runtime_instances", expected.runtime_instance.as_str()),
        ] {
            writer::require(
                &mut tx,
                self.recovery.as_ref(),
                &writer::text_identity(table, key)?,
            )
            .await?;
        }
        // Reaping never turns unfinished work into a replayable queue item.
        let mutation = writer::prepare_mutation(
            &mut tx,
            self.recovery.as_ref(),
            &writer::text_identity("session_owner_bindings", &expected.binding_id)?,
        )
        .await?;
        let changed=sqlx::query("UPDATE session_owner_bindings SET state='reaped',binding_revision=binding_revision+1,updated_at=? WHERE binding_id=? AND binding_revision=? AND state=?")
            .bind(now).bind(&expected.binding_id).bind(expected.binding_revision).bind(expected.state).execute(&mut *tx).await?;
        if changed.rows_affected() != 1 {
            return Err(ReliabilityError::WorkflowConflict);
        }
        writer::complete_mutation(&mut tx, self.recovery.as_ref(), mutation).await?;
        tx.commit().await?;
        Ok(())
    }
}

async fn released_current_slot(
    c: &mut sqlx::SqliteConnection,
    scope: Option<&crate::storage::recovery_eligibility::RecoveryScope>,
    context: &QueueLeaseContext,
    expected: &SessionOwnerBinding,
    state: &str,
) -> Result<(), ReliabilityError> {
    let current: bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM runtime_instances r JOIN runtime_owner_evidence e ON e.instance_token=r.instance_token WHERE r.instance_token=? AND r.state='active' AND e.is_current=1 AND e.runtime_generation=? AND e.state='live')")
            .bind(&expected.runtime_instance).bind(expected.runtime_generation).fetch_one(&mut *c).await?;
    let slot: Option<(String, String, i64, String)> = sqlx::query_as(
        "SELECT task_id,owner_token,fence,state FROM execution_leases WHERE resource_key=?",
    )
    .bind(&expected.resource_key)
    .fetch_optional(&mut *c)
    .await?;
    let Some((task, owner, fence, lease_state)) = slot else {
        return Err(ReliabilityError::WorkflowConflict);
    };
    if !current || lease_state != "released" {
        return Err(ReliabilityError::WorkflowConflict);
    }
    if fence == expected.owner_fence {
        if task != expected.task_id || owner != context.lease_owner {
            return Err(ReliabilityError::WorkflowConflict);
        }
    } else if fence > expected.owner_fence && state == "completed" {
        crate::storage::session_binding_history::settled_binding_history(c, expected, scope)
            .await?;
        let rows=sqlx::query("SELECT * FROM session_owner_bindings WHERE task_id=? AND resource_key=? AND owner_fence=? AND runtime_instance=? AND runtime_generation=?")
                .bind(&task).bind(&expected.resource_key).bind(fence).bind(&expected.runtime_instance).bind(expected.runtime_generation).fetch_all(&mut *c).await?;
        if rows.len() != 1 {
            return Err(ReliabilityError::WorkflowConflict);
        }
        crate::storage::session_binding_history::settled_binding_history(
            c,
            &SessionOwnerBinding::from_row(&rows[0])?,
            scope,
        )
        .await?;
    } else {
        return Err(ReliabilityError::WorkflowConflict);
    }
    Ok(())
}
