use super::workflow_queue::validate_queue;
use super::{ReliabilityError, ReliabilityStore, SessionOwnerBinding};
use crate::{bus::QueueLeaseContext, storage::recovery_eligibility::writer};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum BindingCommit {
    Committed,
    UnknownRecorded,
}

pub(super) fn binding_context(
    binding: &SessionOwnerBinding,
    context: &QueueLeaseContext,
) -> Result<(), ReliabilityError> {
    binding
        .validate_for_transaction()
        .map_err(|_| ReliabilityError::Malformed)?;
    if binding.task_id != context.identity.task_id.to_string()
        || binding.delivery_id != context.identity.delivery_id.to_string()
        || binding.attempt != i64::from(context.identity.attempt)
        || binding.runtime_instance != context.runtime_instance
        || binding.runtime_generation != context.runtime_generation
        || binding.resource_key != context.resource_key
        || binding.owner_fence != context.owner_fence
    {
        return Err(ReliabilityError::WorkflowConflict);
    }
    Ok(())
}

impl ReliabilityStore {
    pub(crate) async fn acknowledge_workflow_binding(
        &self,
        context: &QueueLeaseContext,
        session: &str,
        binding: &SessionOwnerBinding,
        now: &str,
    ) -> Result<bool, ReliabilityError> {
        #[cfg(test)]
        let fault = COMMIT_FAULTS.lock().unwrap().remove(&binding.task_id);
        #[cfg(test)]
        if fault == Some(false) {
            return Err(ReliabilityError::WorkflowConflict);
        }
        binding_context(binding, context)?;
        if binding.session_id_digest != SessionOwnerBinding::digest(session)
            || binding.state != "bound"
            || binding.binding_revision != 1
        {
            return Err(ReliabilityError::WorkflowConflict);
        }
        let mut tx = writer::begin(&self.pool, self.recovery.as_ref()).await?;
        validate_queue(&mut tx, context, "running", true, now).await?;
        if !exact_session(&mut tx, binding, session).await? {
            return Err(ReliabilityError::WorkflowConflict);
        }
        writer::require(
            &mut tx,
            self.recovery.as_ref(),
            &writer::composite_text_identity("sessions", &[session, &binding.endpoint_id])?,
        )
        .await?;

        check_association(&mut tx, self.recovery.as_ref(), context, binding, session).await?;
        let existing: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM session_owner_bindings WHERE task_id=? AND delivery_id=? AND attempt=?)")
            .bind(&binding.task_id).bind(&binding.delivery_id).bind(binding.attempt).fetch_one(&mut *tx).await?;
        if existing {
            if crate::storage::session_binding_history::read_exact_attempt(
                &mut tx,
                crate::storage::session_binding_history::BindingAttemptKey {
                    binding,
                    revision: binding.binding_revision,
                },
            )
            .await?
            .is_none()
                || !exact_ack(&mut tx, binding, session).await?
            {
                return Err(ReliabilityError::WorkflowConflict);
            }
            tx.commit().await?;
            return Ok(true);
        }
        write_ack(&mut tx, self.recovery.as_ref(), binding, session, now).await?;
        tx.commit().await?;
        #[cfg(test)]
        if fault == Some(true) {
            return Err(ReliabilityError::WorkflowConflict);
        }
        Ok(true)
    }
}

pub(super) async fn exact_ack(
    conn: &mut sqlx::SqliteConnection,
    binding: &SessionOwnerBinding,
    session: &str,
) -> Result<bool, ReliabilityError> {
    if !exact_session(conn, binding, session).await? {
        return Ok(false);
    }
    Ok(sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM deliveries d JOIN delivery_dispositions p USING(delivery_id,task_id,attempt) JOIN session_owner_bindings b USING(delivery_id,task_id,attempt) WHERE d.delivery_id=? AND d.acknowledged_at=b.created_at AND length(trim(d.acknowledged_at))>0 AND p.state='acknowledged' AND p.session_id=? AND b.binding_id=? AND b.state='bound' AND b.binding_revision=1)")
        .bind(&binding.delivery_id).bind(session).bind(&binding.binding_id).fetch_one(conn).await?)
}

impl ReliabilityStore {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn check_session_reuse(
        &self,
        endpoint: &str,
        session: &str,
        task: &str,
        delivery: &str,
        lease: Option<(&str, &str, i64)>,
    ) -> Result<(), ReliabilityError> {
        let mut tx = writer::begin(&self.pool, self.recovery.as_ref()).await?;
        crate::storage::session_binding_history::session_siblings(
            &mut tx,
            self.recovery.as_ref(),
            endpoint,
            session,
            task,
            delivery,
            lease,
        )
        .await?;
        tx.rollback().await?;
        Ok(())
    }
}

#[cfg(test)]
static COMMIT_FAULTS: std::sync::Mutex<std::collections::BTreeMap<String, bool>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());
#[cfg(test)]
impl ReliabilityStore {
    pub(crate) fn test_binding_commit_fault(task: &str, after_commit: bool) {
        COMMIT_FAULTS
            .lock()
            .unwrap()
            .insert(task.into(), after_commit);
    }
}

async fn exact_session(
    c: &mut sqlx::SqliteConnection,
    b: &SessionOwnerBinding,
    session: &str,
) -> Result<bool, ReliabilityError> {
    let row:Option<(String,String,String,String)>=sqlx::query_as("SELECT conversation_id,cwd,backend_id,state FROM sessions WHERE session_id=? AND endpoint_id=?")
        .bind(session).bind(&b.endpoint_id).fetch_optional(c).await?;
    Ok(row.is_some_and(|(conversation, cwd, backend, state)| {
        conversation == b.conversation_id
            && SessionOwnerBinding::digest(&cwd) == b.cwd_digest
            && backend == b.backend_id
            && state == "ready"
    }))
}

async fn check_association(
    c: &mut sqlx::SqliteConnection,
    scope: Option<&crate::storage::recovery_eligibility::RecoveryScope>,
    context: &QueueLeaseContext,
    binding: &SessionOwnerBinding,
    session: &str,
) -> Result<(), ReliabilityError> {
    let association: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM tasks t JOIN deliveries d ON d.task_id=t.task_id WHERE t.task_id=? AND d.delivery_id=? AND d.attempt=? AND d.target_endpoint_id=? AND t.conversation_id=?)")
            .bind(&binding.task_id).bind(&binding.delivery_id).bind(binding.attempt)
            .bind(&binding.endpoint_id).bind(&binding.conversation_id).fetch_one(&mut *c).await?;
    if !association {
        return Err(ReliabilityError::WorkflowConflict);
    }
    crate::storage::session_binding_history::session_siblings(
        c,
        scope,
        &binding.endpoint_id,
        session,
        &binding.task_id,
        &binding.delivery_id,
        Some((
            &context.resource_key,
            &context.lease_owner,
            context.owner_fence,
        )),
    )
    .await?;
    Ok(())
}

async fn write_ack(
    c: &mut sqlx::SqliteConnection,
    scope: Option<&crate::storage::recovery_eligibility::RecoveryScope>,
    binding: &SessionOwnerBinding,
    session: &str,
    now: &str,
) -> Result<(), ReliabilityError> {
    for table in ["deliveries", "delivery_dispositions"] {
        let mutation = writer::prepare_mutation(
            c,
            scope,
            &writer::text_identity(table, &binding.delivery_id)?,
        )
        .await?;
        let changed = if table == "deliveries" {
            sqlx::query("UPDATE deliveries SET acknowledged_at=? WHERE delivery_id=? AND task_id=? AND attempt=? AND acknowledged_at IS NULL")
                    .bind(now).bind(&binding.delivery_id).bind(&binding.task_id).bind(binding.attempt).execute(&mut *c).await?
        } else {
            sqlx::query("UPDATE delivery_dispositions SET state='acknowledged',session_id=? WHERE delivery_id=? AND task_id=? AND attempt=? AND state='prepared'")
                    .bind(session).bind(&binding.delivery_id).bind(&binding.task_id).bind(binding.attempt).execute(&mut *c).await?
        };
        if changed.rows_affected() != 1 {
            return Err(ReliabilityError::WorkflowConflict);
        }
        writer::complete_mutation(c, scope, mutation).await?;
    }
    binding.insert_tx(c).await?;
    writer::inserted(
        c,
        scope,
        &writer::text_identity("session_owner_bindings", &binding.binding_id)?,
    )
    .await?;
    Ok(())
}
