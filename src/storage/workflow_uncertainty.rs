use super::workflow_binding::{BindingCommit, binding_context, exact_ack};
use super::workflow_queue::validate_queue;
use super::{ReliabilityError, ReliabilityStore, SessionOwnerBinding};
use crate::{bus::QueueLeaseContext, storage::recovery_eligibility::writer};
use sqlx::Row;
impl ReliabilityStore {
    /// The sole unknown-commit writer. It never retries ACP or replaces identity.
    pub(crate) async fn record_unknown_binding_commit(
        &self,
        context: &QueueLeaseContext,
        session: &str,
        binding: &SessionOwnerBinding,
        now: &str,
    ) -> Result<BindingCommit, ReliabilityError> {
        self.record_binding_uncertainty(context, session, binding, now, true)
            .await
    }

    pub(crate) async fn mark_workflow_recovery(
        &self,
        context: &QueueLeaseContext,
        session: &str,
        binding: &SessionOwnerBinding,
        now: &str,
    ) -> Result<BindingCommit, ReliabilityError> {
        self.record_binding_uncertainty(context, session, binding, now, false)
            .await
    }

    async fn record_binding_uncertainty(
        &self,
        context: &QueueLeaseContext,
        session: &str,
        binding: &SessionOwnerBinding,
        now: &str,
        confirm_ack: bool,
    ) -> Result<BindingCommit, ReliabilityError> {
        binding_context(binding, context)?;
        if binding.session_id_digest != SessionOwnerBinding::digest(session) {
            return Err(ReliabilityError::WorkflowConflict);
        }
        let mut tx = writer::begin(&self.pool, self.recovery.as_ref()).await?;
        let existing = self.uncertain_image(&mut tx, binding).await?;
        if let Some(row) = &existing
            && row.try_get::<String, _>("state")? == "unknown"
        {
            let mut after = context.clone();
            after.identity.queue_revision = context
                .identity
                .queue_revision
                .checked_add(1)
                .ok_or(ReliabilityError::Malformed)?;
            validate_queue(&mut tx, &after, "recovery_needed", false, now).await?;
            let exact: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM delivery_dispositions p JOIN task_admissions a USING(task_id) JOIN execution_leases l ON l.task_id=p.task_id WHERE p.delivery_id=? AND p.state='outcome_unknown' AND a.state='recovery_needed' AND l.resource_key=? AND l.owner_token=? AND l.fence=? AND l.state='recovery_needed')")
                    .bind(&binding.delivery_id).bind(&context.resource_key).bind(&context.lease_owner).bind(context.owner_fence).fetch_one(&mut *tx).await?;
            if !exact {
                return Err(ReliabilityError::WorkflowConflict);
            }
            tx.commit().await?;
            return Ok(BindingCommit::UnknownRecorded);
        }
        validate_queue(&mut tx, context, "running", false, now).await?;
        if confirm_ack && existing.is_some() && exact_ack(&mut tx, binding, session).await? {
            tx.commit().await?;
            return Ok(BindingCommit::Committed);
        }
        self.uncertain_rows(&mut tx, context, binding, now).await?;
        self.uncertain_effects(&mut tx, context, binding, now)
            .await?;
        self.uncertain_binding(&mut tx, binding, existing, now)
            .await?;
        tx.commit().await?;
        Ok(BindingCommit::UnknownRecorded)
    }
    async fn uncertain_image(
        &self,
        c: &mut sqlx::SqliteConnection,
        binding: &SessionOwnerBinding,
    ) -> Result<Option<sqlx::sqlite::SqliteRow>, ReliabilityError> {
        let existing = sqlx::query("SELECT binding_revision,state FROM session_owner_bindings WHERE task_id=? AND delivery_id=? AND attempt=?")
            .bind(&binding.task_id).bind(&binding.delivery_id).bind(binding.attempt).fetch_optional(&mut *c).await?;
        if let Some(row) = &existing {
            let unknown = row.try_get::<String, _>("state")? == "unknown";
            let revision = if unknown && row.try_get::<i64, _>("binding_revision")? == 1 {
                1
            } else if unknown {
                binding
                    .binding_revision
                    .checked_add(1)
                    .ok_or(ReliabilityError::Malformed)?
            } else {
                binding.binding_revision
            };
            crate::storage::session_binding_history::read_exact_attempt(
                c,
                crate::storage::session_binding_history::BindingAttemptKey { binding, revision },
            )
            .await?
            .ok_or(ReliabilityError::WorkflowConflict)?;
        } else {
            let collisions: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM session_owner_bindings WHERE binding_id=?",
            )
            .bind(&binding.binding_id)
            .fetch_one(&mut *c)
            .await?;
            if collisions != 0 {
                return Err(ReliabilityError::WorkflowConflict);
            }
        }
        Ok(existing)
    }
    async fn uncertain_rows(
        &self,
        c: &mut sqlx::SqliteConnection,
        context: &QueueLeaseContext,
        binding: &SessionOwnerBinding,
        now: &str,
    ) -> Result<(), ReliabilityError> {
        // All identities are checked before the first mutation. SQL/classification
        // failure anywhere below rolls the complete transition back.
        for (table, key) in [
            ("delivery_dispositions", binding.delivery_id.as_str()),
            ("execution_leases", context.resource_key.as_str()),
            ("agent_work_queue", context.identity.queue_id.as_str()),
            ("task_admissions", binding.task_id.as_str()),
        ] {
            let mutation = writer::prepare_mutation(
                c,
                self.recovery.as_ref(),
                &writer::text_identity(table, key)?,
            )
            .await?;
            let changed = match table {
                "delivery_dispositions" => sqlx::query("UPDATE delivery_dispositions SET state='outcome_unknown',reason_code='binding_commit_unknown' WHERE delivery_id=? AND task_id=? AND attempt=? AND state IN ('prepared','acknowledged','outcome_unknown')")
                    .bind(key).bind(&binding.task_id).bind(binding.attempt).execute(&mut *c).await?,
                "execution_leases" => sqlx::query("UPDATE execution_leases SET state='recovery_needed' WHERE resource_key=? AND task_id=? AND owner_token=? AND fence=? AND state IN ('active','recovery_needed')")
                    .bind(key).bind(&binding.task_id).bind(&context.lease_owner).bind(context.owner_fence).execute(&mut *c).await?,
                "agent_work_queue" => sqlx::query("UPDATE agent_work_queue SET state='recovery_needed',reason='binding_commit_unknown',revision=revision+1,updated_at=? WHERE queue_id=? AND revision=? AND runtime_owner=? AND owner_fence=?")
                    .bind(now).bind(key).bind(context.identity.queue_revision).bind(&context.lease_owner).bind(context.owner_fence).execute(&mut *c).await?,
                _ => sqlx::query("UPDATE task_admissions SET state='recovery_needed',revision=revision+1,updated_at=? WHERE task_id=? AND runtime_instance=? AND state IN ('enqueued','dispatching','running','recovery_needed')")
                    .bind(now).bind(key).bind(&context.runtime_instance).execute(&mut *c).await?,
            };
            if changed.rows_affected() != 1 {
                return Err(ReliabilityError::WorkflowConflict);
            }
            writer::complete_mutation(c, self.recovery.as_ref(), mutation).await?;
        }
        Ok(())
    }
    async fn uncertain_effects(
        &self,
        c: &mut sqlx::SqliteConnection,
        context: &QueueLeaseContext,
        binding: &SessionOwnerBinding,
        now: &str,
    ) -> Result<(), ReliabilityError> {
        let continuation: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM task_continuations WHERE task_id=?)")
                .bind(&binding.task_id)
                .fetch_one(&mut *c)
                .await?;
        if continuation {
            let mutation = writer::prepare_mutation(
                c,
                self.recovery.as_ref(),
                &writer::text_identity("task_continuations", &binding.task_id)?,
            )
            .await?;
            let changed = sqlx::query("UPDATE task_continuations SET state='recovery_needed',revision=revision+1,heartbeat_at=? WHERE task_id=? AND delivery_id=? AND resource_key=? AND lease_fence=? AND state IN ('ready','in_flight','recovery_needed')")
                .bind(now).bind(&binding.task_id).bind(&binding.delivery_id).bind(&context.resource_key).bind(context.owner_fence).execute(&mut *c).await?;
            if changed.rows_affected() != 1 {
                return Err(ReliabilityError::WorkflowConflict);
            }
            writer::complete_mutation(c, self.recovery.as_ref(), mutation).await?;
        }
        let claims=sqlx::query("SELECT claim_id FROM workspace_claims WHERE task_id=? AND runtime_owner=? AND owner_fence=? AND state='active'")
            .bind(&binding.task_id).bind(&context.lease_owner).bind(context.owner_fence).fetch_all(&mut *c).await?;
        for claim in claims {
            let key: String = claim.try_get("claim_id")?;
            let mutation = writer::prepare_mutation(
                c,
                self.recovery.as_ref(),
                &writer::text_identity("workspace_claims", &key)?,
            )
            .await?;
            let changed=sqlx::query("UPDATE workspace_claims SET state='recovery_needed',revision=revision+1,updated_at=? WHERE claim_id=? AND task_id=? AND runtime_owner=? AND owner_fence=? AND state='active'")
                .bind(now).bind(&key).bind(&binding.task_id).bind(&context.lease_owner).bind(context.owner_fence).execute(&mut *c).await?;
            if changed.rows_affected() != 1 {
                return Err(ReliabilityError::WorkflowConflict);
            }
            writer::complete_mutation(c, self.recovery.as_ref(), mutation).await?;
        }
        Ok(())
    }
    async fn uncertain_binding(
        &self,
        c: &mut sqlx::SqliteConnection,
        binding: &SessionOwnerBinding,
        existing: Option<sqlx::sqlite::SqliteRow>,
        now: &str,
    ) -> Result<(), ReliabilityError> {
        if let Some(row) = existing {
            let revision: i64 = row.try_get("binding_revision")?;
            let mutation = writer::prepare_mutation(
                c,
                self.recovery.as_ref(),
                &writer::text_identity("session_owner_bindings", &binding.binding_id)?,
            )
            .await?;
            let changed = sqlx::query("UPDATE session_owner_bindings SET state='unknown',binding_revision=binding_revision+1,updated_at=? WHERE binding_id=? AND binding_revision=? AND state='bound'")
                .bind(now).bind(&binding.binding_id).bind(revision).execute(&mut *c).await?;
            if changed.rows_affected() != 1 {
                return Err(ReliabilityError::WorkflowConflict);
            }
            writer::complete_mutation(c, self.recovery.as_ref(), mutation).await?;
        } else {
            let mut unknown = binding.clone();
            unknown.state = "unknown";
            unknown.binding_revision = 1;
            unknown.insert_tx(c).await?;
            writer::inserted(
                c,
                self.recovery.as_ref(),
                &writer::text_identity("session_owner_bindings", &binding.binding_id)?,
            )
            .await?;
        }
        Ok(())
    }
}
