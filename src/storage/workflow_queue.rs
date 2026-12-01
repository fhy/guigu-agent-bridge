//! Exact workflow queue authority. All writes share the scoped transaction.
use super::{ReliabilityError, ReliabilityStore};
use crate::bus::{QueueLeaseContext, WorkflowQueueIdentity};
use crate::storage::recovery_eligibility::writer;
use sqlx::{Row, SqliteConnection};

impl ReliabilityStore {
    pub(crate) async fn claim_workflow_queue(
        &self,
        identity: &WorkflowQueueIdentity,
        lease: &crate::runtime::Lease,
        now: &str,
    ) -> Result<QueueLeaseContext, ReliabilityError> {
        if identity.task_id != lease.task_id {
            return Err(ReliabilityError::WorkflowConflict);
        }
        let mut tx = writer::begin(&self.pool, self.recovery.as_ref()).await?;
        let row = sqlx::query("SELECT a.runtime_instance,e.runtime_generation,l.expires_at FROM agent_work_queue q JOIN deliveries d ON d.delivery_id=q.delivery_id AND d.task_id=q.task_id JOIN task_admissions a ON a.task_id=q.task_id JOIN runtime_instances r ON r.instance_token=a.runtime_instance AND r.state='active' JOIN runtime_owner_evidence e ON e.instance_token=r.instance_token AND e.is_current=1 AND e.state='live' JOIN execution_leases l ON l.task_id=q.task_id WHERE q.queue_id=? AND q.task_id=? AND q.delivery_id=? AND d.attempt=? AND q.revision=? AND q.state='queued' AND q.send_started=0 AND q.runtime_owner IS NULL AND q.owner_fence IS NULL AND l.resource_key=? AND l.owner_token=? AND l.fence=? AND l.state='active' AND l.expires_at>?")
            .bind(&identity.queue_id).bind(identity.task_id.to_string()).bind(identity.delivery_id.to_string())
            .bind(i64::from(identity.attempt)).bind(identity.queue_revision)
            .bind(lease.resource.to_string()).bind(lease.owner.to_string()).bind(lease.fence as i64).bind(now)
            .fetch_optional(&mut *tx).await?.ok_or(ReliabilityError::WorkflowConflict)?;
        let mutation = writer::prepare_mutation(
            &mut tx,
            self.recovery.as_ref(),
            &writer::text_identity("agent_work_queue", &identity.queue_id)?,
        )
        .await?;
        let revision = sqlx::query_scalar("UPDATE agent_work_queue SET state='claimed',revision=revision+1,claimed_at=?,runtime_owner=?,owner_fence=?,updated_at=? WHERE queue_id=? AND revision=? AND state='queued' RETURNING revision")
            .bind(now).bind(lease.owner.to_string()).bind(lease.fence as i64).bind(now)
            .bind(&identity.queue_id).bind(identity.queue_revision).fetch_one(&mut *tx).await?;
        writer::complete_mutation(&mut tx, self.recovery.as_ref(), mutation).await?;
        let mut context = QueueLeaseContext {
            binding: std::sync::Arc::new(std::sync::OnceLock::new()),
            identity: identity.clone(),
            resource_key: lease.resource.to_string(),
            lease_owner: lease.owner.to_string(),
            owner_fence: lease.fence as i64,
            runtime_instance: row.try_get("runtime_instance")?,
            runtime_generation: row.try_get("runtime_generation")?,
            expires_at: row.try_get("expires_at")?,
        };
        context.identity.queue_revision = revision;
        tx.commit().await?;
        Ok(context)
    }

    pub(crate) async fn start_workflow_queue(
        &self,
        context: &QueueLeaseContext,
        now: &str,
    ) -> Result<QueueLeaseContext, ReliabilityError> {
        let mut tx = writer::begin(&self.pool, self.recovery.as_ref()).await?;
        validate_queue(&mut tx, context, "claimed", true, now).await?;
        let mutation = writer::prepare_mutation(
            &mut tx,
            self.recovery.as_ref(),
            &writer::text_identity("agent_work_queue", &context.identity.queue_id)?,
        )
        .await?;
        let revision = sqlx::query_scalar("UPDATE agent_work_queue SET state='running',send_started=1,revision=revision+1,updated_at=? WHERE queue_id=? AND revision=? AND state='claimed' AND send_started=0 RETURNING revision")
            .bind(now).bind(&context.identity.queue_id).bind(context.identity.queue_revision)
            .fetch_one(&mut *tx).await?;
        writer::complete_mutation(&mut tx, self.recovery.as_ref(), mutation).await?;
        let mut result = context.clone();
        result.identity.queue_revision = revision;
        tx.commit().await?;
        Ok(result)
    }

    pub(crate) async fn validate_workflow_delivery(
        &self,
        context: &QueueLeaseContext,
        now: &str,
    ) -> Result<(), ReliabilityError> {
        let mut tx = self.pool.begin().await?;
        validate_queue(&mut tx, context, "running", true, now).await?;
        let prepared: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM deliveries d JOIN delivery_dispositions p USING(delivery_id,task_id,attempt) WHERE d.delivery_id=? AND d.task_id=? AND d.attempt=? AND d.acknowledged_at IS NULL AND p.state='prepared')")
            .bind(context.identity.delivery_id.to_string()).bind(context.identity.task_id.to_string())
            .bind(i64::from(context.identity.attempt)).fetch_one(&mut *tx).await?;
        if !prepared {
            return Err(ReliabilityError::WorkflowConflict);
        }
        tx.commit().await?;
        Ok(())
    }
}

pub(crate) async fn validate_queue(
    conn: &mut SqliteConnection,
    context: &QueueLeaseContext,
    state: &str,
    live: bool,
    now: &str,
) -> Result<(), ReliabilityError> {
    let id = &context.identity;
    let exact: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM agent_work_queue q JOIN deliveries d ON d.delivery_id=q.delivery_id AND d.task_id=q.task_id JOIN execution_leases l ON l.task_id=q.task_id JOIN task_admissions a ON a.task_id=q.task_id JOIN runtime_instances r ON r.instance_token=a.runtime_instance JOIN runtime_owner_evidence e ON e.instance_token=r.instance_token AND e.is_current=1 WHERE q.queue_id=? AND q.task_id=? AND q.delivery_id=? AND d.attempt=? AND q.revision=? AND q.state=? AND q.send_started=CASE WHEN q.state='claimed' THEN 0 ELSE 1 END AND q.runtime_owner=? AND q.owner_fence=? AND l.resource_key=? AND l.owner_token=q.runtime_owner AND l.fence=q.owner_fence AND a.runtime_instance=? AND e.runtime_generation=? AND r.state IN ('active','stopping') AND e.state='live' AND (?=0 OR (l.state='active' AND l.expires_at>? AND r.state='active' AND e.state='live')))")
        .bind(&id.queue_id).bind(id.task_id.to_string()).bind(id.delivery_id.to_string())
        .bind(i64::from(id.attempt)).bind(id.queue_revision).bind(state)
        .bind(&context.lease_owner).bind(context.owner_fence).bind(&context.resource_key)
        .bind(&context.runtime_instance).bind(context.runtime_generation).bind(live).bind(now)
        .fetch_one(&mut *conn).await?;
    if !exact {
        return Err(ReliabilityError::WorkflowConflict);
    }
    if let Some((binding, _)) = context.binding.get() {
        let existing: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM session_owner_bindings WHERE binding_id=? AND task_id=? AND delivery_id=? AND attempt=? AND binding_revision=? AND state='bound')")
            .bind(&binding.binding_id).bind(&binding.task_id).bind(&binding.delivery_id).bind(binding.attempt).bind(binding.binding_revision).fetch_one(&mut *conn).await?;
        if live && !existing && sqlx::query_scalar::<_,i64>("SELECT count(*) FROM session_owner_bindings WHERE task_id=? AND delivery_id=? AND attempt=?")
            .bind(&binding.task_id).bind(&binding.delivery_id).bind(binding.attempt).fetch_one(&mut *conn).await?!=0 {return Err(ReliabilityError::WorkflowConflict)}
    }
    Ok(())
}

/// Called only inside the runtime's terminal transaction, after exact lease release.
pub(crate) async fn complete_terminal(
    c: &mut SqliteConnection,
    context: &QueueLeaseContext,
    scope: Option<&crate::storage::recovery_eligibility::RecoveryScope>,
    now: &str,
) -> Result<(), sqlx::Error> {
    let id = &context.identity;
    let exact: i64=sqlx::query_scalar("SELECT count(*) FROM agent_work_queue q JOIN deliveries d ON d.delivery_id=q.delivery_id AND d.task_id=q.task_id JOIN delivery_dispositions p ON p.delivery_id=d.delivery_id AND p.task_id=d.task_id AND p.attempt=d.attempt JOIN task_continuations t ON t.task_id=q.task_id AND t.delivery_id=q.delivery_id JOIN execution_leases l ON l.resource_key=t.resource_key AND l.task_id=t.task_id JOIN session_owner_bindings b ON b.task_id=d.task_id AND b.delivery_id=d.delivery_id AND b.attempt=d.attempt WHERE q.queue_id=? AND q.task_id=? AND q.delivery_id=? AND d.attempt=? AND q.revision=? AND q.state='running' AND q.send_started=1 AND q.runtime_owner=? AND q.owner_fence=? AND l.owner_token=q.runtime_owner AND l.fence=q.owner_fence AND l.resource_key=? AND l.state='released' AND p.state='terminal' AND t.state='terminal' AND b.state IN ('bound','reaped') AND b.runtime_instance=? AND b.runtime_generation=? AND b.owner_fence=q.owner_fence")
        .bind(&id.queue_id).bind(id.task_id.to_string()).bind(id.delivery_id.to_string()).bind(i64::from(id.attempt)).bind(id.queue_revision)
        .bind(&context.lease_owner).bind(context.owner_fence).bind(&context.resource_key).bind(&context.runtime_instance).bind(context.runtime_generation).fetch_one(&mut *c).await?;
    if exact != 1 {
        return Err(sqlx::Error::Protocol("workflow terminal conflict".into()));
    }
    let mutation = writer::prepare_mutation(
        c,
        scope,
        &writer::text_identity("agent_work_queue", &id.queue_id)?,
    )
    .await?;
    let changed=sqlx::query("UPDATE agent_work_queue SET state='completed',revision=revision+1,updated_at=? WHERE queue_id=? AND task_id=? AND delivery_id=? AND revision=? AND state='running' AND runtime_owner=? AND owner_fence=?")
        .bind(now).bind(&id.queue_id).bind(id.task_id.to_string()).bind(id.delivery_id.to_string()).bind(id.queue_revision).bind(&context.lease_owner).bind(context.owner_fence).execute(&mut *c).await?;
    if changed.rows_affected() != 1 {
        return Err(sqlx::Error::Protocol("workflow terminal fenced".into()));
    }
    writer::complete_mutation(c, scope, mutation).await
}

/// Exact read-only confirmation before the live queue predicate is evaluated.
pub(crate) async fn confirmed_terminal(
    c: &mut SqliteConnection,
    context: &QueueLeaseContext,
    event: &crate::models::TaskEvent,
    generation: &str,
    revision: u64,
    scope: Option<&crate::storage::recovery_eligibility::RecoveryScope>,
) -> Result<bool, sqlx::Error> {
    let Some((binding, _)) = context.binding.get() else {
        return Ok(false);
    };
    let payload =
        serde_json::to_string(&event.payload).map_err(|e| sqlx::Error::Protocol(e.to_string()))?;
    let exact: bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM agent_work_queue q JOIN deliveries d ON d.delivery_id=q.delivery_id AND d.task_id=q.task_id JOIN task_events e ON e.task_id=q.task_id JOIN task_continuations c ON c.task_id=q.task_id AND c.delivery_id=q.delivery_id WHERE q.queue_id=? AND q.task_id=? AND q.delivery_id=? AND d.attempt=? AND q.revision=? AND q.state='completed' AND q.runtime_owner=? AND q.owner_fence=? AND e.event_id=? AND e.seq=? AND e.payload=? AND c.runtime_generation=? AND c.revision=? AND c.state='terminal')")
        .bind(&context.identity.queue_id).bind(context.identity.task_id.to_string()).bind(context.identity.delivery_id.to_string()).bind(i64::from(context.identity.attempt)).bind(context.identity.queue_revision.checked_add(1))
        .bind(&context.lease_owner).bind(context.owner_fence).bind(event.id.to_string()).bind(i64::try_from(event.seq).ok()).bind(payload).bind(generation).bind(i64::try_from(revision).ok().and_then(|r|r.checked_add(1))).fetch_one(&mut *c).await?;
    if !exact || event.task_id != context.identity.task_id {
        return Ok(false);
    }
    let Some(actual) = crate::storage::session_binding_history::read_exact_attempt(
        c,
        crate::storage::session_binding_history::BindingAttemptKey {
            binding,
            revision: binding.binding_revision,
        },
    )
    .await?
    else {
        return Ok(false);
    };
    crate::storage::session_binding_history::settled_terminal(c, &actual, scope).await?;
    Ok(true)
}
