//! Workflow record checks. Never calls Contained, lease acquisition or live ACK.
use super::{
    AcpAttemptIdentity, ReadMode,
    inputs::{self, Inputs},
    workflow::{self, Association},
};
use crate::native_succession::state::{self, Owner};
use crate::storage::recovery_eligibility::{
    EffectDomain, EligibilityContext, require_lineage, writer,
};
use sqlx::SqliteConnection;

pub(crate) async fn context(c: &mut SqliteConnection) -> state::Result<EligibilityContext> {
    let (generation,revision,operation): (String,i64,String) = sqlx::query_as("SELECT generation,revision,compatibility_operation_id FROM runtime_eligibility_context WHERE singleton=1 AND state='ready' AND matrix_enabled=1")
        .fetch_one(c).await?;
    Ok(EligibilityContext::NonAdmin {
        generation,
        revision,
        matrix_enabled: true,
        matrix_operation: Some(operation),
    })
}

pub(crate) async fn lineage(c: &mut SqliteConnection, a: &Association) -> state::Result<()> {
    let context = context(c).await?;
    let id = &a.identity;
    let mut rows = vec![writer::composite_text_identity(
        "sessions",
        &[&a.session_id, &id.endpoint_id],
    )?];
    for (table, key) in [
        ("tasks", &id.task_id),
        ("task_admissions", &id.task_id),
        ("deliveries", &id.delivery_id),
        ("delivery_dispositions", &id.delivery_id),
        ("execution_leases", &id.resource_key),
    ] {
        rows.push(writer::text_identity(table, key)?);
    }
    for row in [&a.queue, &a.binding, &a.envelope]
        .into_iter()
        .chain(a.siblings.iter())
    {
        rows.push(crate::storage::recovery_eligibility::RowIdentity {
            table: row.table.clone(),
            key: row.key.clone(),
        });
    }
    for row in rows {
        require_lineage(c, &context, EffectDomain::Matrix, &row).await?;
    }
    Ok(())
}

pub(crate) fn transition(
    owner: &Owner,
    before: &Inputs,
    after: &Inputs,
    proof: &AcpAttemptIdentity,
) -> state::Result<()> {
    let (Some(b), Some(a)) = (&before.workflow, &after.workflow) else {
        return Err(state::refuse("workflow-transition"));
    };
    b.validate_image(ReadMode::Initial)?;
    a.validate_image(ReadMode::Containment)?;
    if &b.identity != proof
        || before.attempt.identity != *proof
        || after.attempt.identity != *proof
        || proof.runtime_instance != owner.token
        || proof.runtime_generation != owner.generation
        || proof.boot_id != owner.boot
    {
        return Err(state::refuse("workflow-transition"));
    }
    let mut expected = b.clone();
    expected.queue = a.queue.clone();
    if expected != *a
        || b.queue.integer("revision")?.checked_add(1) != Some(a.queue.integer("revision")?)
        || a.queue.text("state")?.as_deref() != Some("recovery_needed")
        || a.queue.text("reason")?.as_deref() != Some("native_containment_unknown")
    {
        return Err(state::refuse("workflow-transition"));
    }
    let mut columns = b.queue.columns.clone();
    for name in ["state", "reason", "revision", "updated_at"] {
        let value = a
            .queue
            .columns
            .get(name)
            .ok_or_else(|| state::refuse("workflow-transition"))?
            .clone();
        columns.insert(name.into(), value);
    }
    if columns != a.queue.columns || b.queue.key != a.queue.key || b.queue.table != a.queue.table {
        return Err(state::refuse("workflow-transition"));
    }
    let mut attempt = before.attempt.clone();
    attempt.admission_state = "recovery_needed".into();
    attempt.admission_revision = attempt
        .admission_revision
        .checked_add(1)
        .ok_or_else(|| state::refuse("workflow-transition"))?;
    attempt.disposition_state = "outcome_unknown".into();
    attempt.disposition_reason = Some("recovery_needed".into());
    attempt.lease_state = "released".into();
    attempt
        .lease_heartbeat_at
        .clone_from(&after.attempt.lease_heartbeat_at);
    attempt
        .lease_expires_at
        .clone_from(&after.attempt.lease_expires_at);
    if attempt != after.attempt
        || attempt.lease_heartbeat_at != attempt.lease_expires_at
        || chrono::DateTime::parse_from_rfc3339(&attempt.lease_heartbeat_at).is_err()
    {
        return Err(state::refuse("workflow-transition"));
    }
    Ok(())
}

pub(crate) async fn validate(
    c: &mut SqliteConnection,
    owner: &Owner,
    expected: &Inputs,
) -> state::Result<()> {
    let a = expected
        .workflow
        .as_ref()
        .ok_or_else(|| state::refuse("workflow-history"))?;
    let actual = workflow::read(c, owner, &a.identity.delivery_id, ReadMode::Containment).await?;
    if actual.as_ref() != Some(a) {
        return Err(state::refuse("workflow-history"));
    }
    lineage(c, a).await?;
    let core = super::check_core_impl(c, owner, &a.identity.delivery_id, Some(a)).await?;
    let e = &expected.attempt;
    if core.acknowledged_at != e.acknowledged_at
        || core.fingerprint != e.fingerprint
        || core.session_id != e.session_id
        || core.task_version != e.task_version
        || core.admission_state != e.admission_state
        || core.admission_revision != e.admission_revision
        || core.disposition_state != e.disposition_state
        || core.disposition_reason != e.disposition_reason
        || core.disposition_reap_status != e.disposition_reap_status
        || core.disposition_reap_at != e.disposition_reap_at
        || inputs::read_continuation(c, e).await? != expected.continuation
        || inputs::read_workspaces(c, e).await? != expected.workspaces
    {
        return Err(state::refuse("workflow-history"));
    }
    // Current output audit is independently checked by work_clear and output_spool.
    let terminals: i64=sqlx::query_scalar("SELECT count(*) FROM task_events WHERE task_id=? AND status IN ('completed','failed','cancelled','timed_out')")
        .bind(&a.identity.task_id).fetch_one(&mut *c).await?;
    if terminals != 0 {
        return Err(state::refuse("workflow-history-terminal"));
    }
    Ok(())
}
