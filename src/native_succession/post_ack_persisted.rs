//! Validate current facts for an already authenticated historical containment.
use super::{
    Attempt, Core,
    inputs::{self, Inputs},
};
use crate::native_succession::state::{self, Owner};
use sqlx::{Row, SqliteConnection};

async fn lease(connection: &mut SqliteConnection, expected: &Attempt) -> state::Result<()> {
    let id = &expected.identity;
    let rows = sqlx::query(
        "SELECT resource_key,task_id,owner_token,fence,state,acquired_at,heartbeat_at,expires_at FROM execution_leases WHERE resource_key=? OR task_id=? OR owner_token=? ORDER BY resource_key,task_id,owner_token,fence",
    ).bind(&id.resource_key).bind(&id.task_id).bind(&id.lease_owner)
        .fetch_all(connection).await?;
    if rows.len() != 1 {
        return Err(state::refuse("post-ack-persisted"));
    }
    let row = &rows[0];
    let resource: &str = row.try_get("resource_key")?;
    let task: &str = row.try_get("task_id")?;
    let owner: &str = row.try_get("owner_token")?;
    let fence: i64 = row.try_get("fence")?;
    let state: &str = row.try_get("state")?;
    let valid = if task == id.task_id {
        resource == id.resource_key
            && owner == id.lease_owner
            && fence == id.lease_fence
            && state == "released"
            && row.try_get::<&str, _>("acquired_at")? == expected.lease_acquired_at
            && row.try_get::<&str, _>("heartbeat_at")? == expected.lease_heartbeat_at
            && row.try_get::<&str, _>("expires_at")? == expected.lease_expires_at
    } else {
        resource == id.resource_key
            && !owner.is_empty()
            && owner != id.lease_owner
            && fence > id.lease_fence
            && matches!(state, "active" | "recovery_needed" | "released")
    };
    if !valid {
        return Err(state::refuse("post-ack-persisted"));
    }
    Ok(())
}

fn core_matches(core: &Core, expected: &Attempt) -> bool {
    core.fingerprint == expected.fingerprint
        && core.acknowledged_at == expected.acknowledged_at
        && core.session_id == expected.session_id
        && core.task_version == expected.task_version
        && core.admission_state == expected.admission_state
        && core.admission_revision == expected.admission_revision
        && core.disposition_state == expected.disposition_state
        && core.disposition_reason == expected.disposition_reason
        && core.disposition_reap_status == expected.disposition_reap_status
        && core.disposition_reap_at == expected.disposition_reap_at
}

async fn retired(connection: &mut SqliteConnection, owner: &Owner) -> state::Result<()> {
    let rows: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT r.state,e.state,e.barrier_state FROM runtime_owner_evidence e JOIN runtime_instances r USING(instance_token) WHERE e.instance_token=? AND e.is_current=1",
    ).bind(&owner.token).fetch_all(connection).await?;
    if rows.len() != 1 || rows[0] != ("stopped".into(), "observing".into(), "open".into()) {
        return Err(state::refuse("post-ack-persisted"));
    }
    Ok(())
}

fn expected_shape(expected: &Inputs) -> state::Result<()> {
    let a = &expected.attempt;
    if a.admission_state != "recovery_needed"
        || a.admission_revision < 2
        || a.disposition_state != "outcome_unknown"
        || a.disposition_reason.as_deref() != Some("recovery_needed")
        || a.lease_state != "released"
        || !expected.workspaces.is_empty()
        || expected
            .continuation
            .as_ref()
            .is_some_and(|c| c.state != "recovery_needed" || c.revision < 2)
    {
        return Err(state::refuse("post-ack-persisted"));
    }
    Ok(())
}

pub(crate) async fn validate(
    connection: &mut SqliteConnection,
    owner: &Owner,
    expected: &Inputs,
) -> state::Result<()> {
    expected_shape(expected)?;
    retired(connection, owner).await?;
    if expected.workflow.is_some() {
        super::workflow_persisted::validate(connection, owner, expected).await?;
        return lease(connection, &expected.attempt).await;
    }
    let core = super::check_core(connection, owner, &expected.attempt.identity.delivery_id).await?;
    let identity = super::check_evidence(connection, &core, owner).await?;
    super::check_session(connection, &core, &identity).await?;
    super::check_exclusions(connection, &core).await?;
    if identity != expected.attempt.identity || !core_matches(&core, &expected.attempt) {
        return Err(state::refuse("post-ack-persisted"));
    }
    if inputs::read_continuation(connection, &expected.attempt).await? != expected.continuation
        || inputs::read_workspaces(connection, &expected.attempt).await? != expected.workspaces
    {
        return Err(state::refuse("post-ack-persisted"));
    }
    lease(connection, &expected.attempt).await
}
