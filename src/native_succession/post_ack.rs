//! Read-only post-ACK association reader for one exact persisted ACP attempt.
//!
//! This module is deliberately not wired into `state::read` or publication yet;
//! a temporary module-level dead-code allowance is permitted until integration.
#![allow(dead_code)]

use crate::acp::AcpAttemptIdentity;
use crate::storage::session_owner_binding::SessionOwnerBinding;
use serde::{Deserialize, Serialize};
use sqlx::{Row, SqliteConnection};

use super::state::{self, Owner};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReadMode {
    Initial,
    Containment,
}

/// Owned typed result of reading one exact persisted post-ACK association.
/// These are private durable facts, not log payloads.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Attempt {
    pub identity: AcpAttemptIdentity,
    pub fingerprint: String,
    pub acknowledged_at: String,
    pub session_id: String,
    pub session_state: String,
    pub task_version: i64,
    pub admission_state: String,
    pub admission_revision: i64,
    pub disposition_state: String,
    pub disposition_reason: Option<String>,
    pub disposition_reap_status: Option<String>,
    pub disposition_reap_at: Option<String>,
    pub lease_state: String,
    pub lease_acquired_at: String,
    pub lease_heartbeat_at: String,
    pub lease_expires_at: String,
}

#[derive(Clone)]
struct Core {
    delivery_id: String,
    task_id: String,
    attempt: i64,
    endpoint_id: String,
    conversation_id: String,
    task_version: i64,
    acknowledged_at: String,
    fingerprint: String,
    session_id: String,
    disposition_state: String,
    disposition_reason: Option<String>,
    disposition_reap_status: Option<String>,
    disposition_reap_at: Option<String>,
    admission_state: String,
    admission_revision: i64,
}

async fn check_core_impl(
    connection: &mut SqliteConnection,
    owner: &Owner,
    delivery_id: &str,
    workflow: Option<&workflow::Association>,
) -> Result<Core, sqlx::Error> {
    let rows = sqlx::query(
        "SELECT d.delivery_id, d.task_id, d.attempt, d.target_endpoint_id, d.acknowledged_at,
         dd.state AS disp_state, dd.session_id, dd.child_fingerprint, dd.reason_code,
         dd.reap_status, dd.reap_at, dd.task_id AS disposition_task_id,
         dd.attempt AS disposition_attempt,
         t.to_agent, t.conversation_id, t.version,
         a.transport, ta.state AS adm_state, ta.revision AS adm_revision, ta.runtime_instance
         FROM deliveries d
         JOIN delivery_dispositions dd ON dd.delivery_id = d.delivery_id
         JOIN tasks t ON t.task_id = d.task_id
         JOIN agents a ON a.endpoint_id = d.target_endpoint_id
         JOIN task_admissions ta ON ta.task_id = d.task_id
         WHERE d.delivery_id = ?",
    )
    .bind(delivery_id)
    .fetch_all(&mut *connection)
    .await?;
    if rows.len() != 1 {
        return Err(state::refuse("post-ack-association"));
    }
    let row = &rows[0];
    let delivery_id: String = row.try_get("delivery_id")?;
    let task_id: String = row.try_get("task_id")?;
    let attempt: i64 = row.try_get("attempt")?;
    let endpoint_id: String = row.try_get("target_endpoint_id")?;
    let acknowledged_at: Option<String> = row.try_get("acknowledged_at")?;
    let disp_state: &str = row.try_get("disp_state")?;
    let session_id: Option<String> = row.try_get("session_id")?;
    let fingerprint: Option<String> = row.try_get("child_fingerprint")?;
    let reason_code: Option<String> = row.try_get("reason_code")?;
    let reap_status: Option<String> = row.try_get("reap_status")?;
    let reap_at: Option<String> = row.try_get("reap_at")?;
    let disposition_task_id: String = row.try_get("disposition_task_id")?;
    let disposition_attempt: i64 = row.try_get("disposition_attempt")?;
    let to_agent: String = row.try_get("to_agent")?;
    let conversation_id: String = row.try_get("conversation_id")?;
    let task_version: i64 = row.try_get("version")?;
    let transport: &str = row.try_get("transport")?;
    let adm_state: &str = row.try_get("adm_state")?;
    let adm_revision: i64 = row.try_get("adm_revision")?;
    let runtime_instance: Option<String> = row.try_get("runtime_instance")?;
    let delivery_count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM deliveries WHERE task_id = ?")
            .bind(&task_id)
            .fetch_one(&mut *connection)
            .await?;
    if delivery_count != 1 {
        return Err(state::refuse("post-ack-association"));
    }
    let acknowledged_at = if workflow.is_some() {
        acknowledged_at.unwrap_or_default()
    } else {
        acknowledged_at
            .filter(|v| !v.is_empty())
            .ok_or_else(|| state::refuse("post-ack-association"))?
    };
    if !matches!(disp_state, "acknowledged" | "outcome_unknown")
        || (workflow.is_none()
            && (session_id.as_deref().is_none_or(str::is_empty)
                || fingerprint.as_deref().is_none_or(str::is_empty)))
        || transport != "acp"
        || endpoint_id != to_agent
        || !matches!(adm_state, "dispatching" | "running" | "recovery_needed")
        || runtime_instance.as_deref() != Some(owner.token.as_str())
        || disposition_task_id != task_id
        || disposition_attempt != attempt
    {
        return Err(state::refuse("post-ack-association"));
    }
    let mut core = Core {
        delivery_id,
        task_id,
        attempt,
        endpoint_id,
        conversation_id,
        task_version,
        acknowledged_at,
        fingerprint: fingerprint.unwrap_or_default(),
        session_id: session_id.unwrap_or_default(),
        disposition_state: disp_state.to_owned(),
        disposition_reason: reason_code,
        disposition_reap_status: reap_status,
        disposition_reap_at: reap_at,
        admission_state: adm_state.to_owned(),
        admission_revision: adm_revision,
    };
    if let Some(a) = workflow {
        workflow::core(&mut core, a)?;
    }
    Ok(core)
}

async fn check_core(
    c: &mut SqliteConnection,
    owner: &Owner,
    delivery: &str,
) -> state::Result<Core> {
    check_core_impl(c, owner, delivery, None).await
}

async fn check_evidence(
    connection: &mut SqliteConnection,
    core: &Core,
    owner: &Owner,
) -> Result<AcpAttemptIdentity, sqlx::Error> {
    let identity = AcpAttemptIdentity::try_from(core.fingerprint.as_str())
        .map_err(|_| state::refuse("post-ack-identity"))?;
    if identity.task_id != core.task_id
        || identity.delivery_id != core.delivery_id
        || identity.attempt != core.attempt
        || identity.endpoint_id != core.endpoint_id
        || identity.runtime_instance != owner.token
        || identity.runtime_generation != owner.generation
        || identity.boot_id != owner.boot
    {
        return Err(state::refuse("post-ack-association"));
    }
    let rows = sqlx::query(
        "SELECT e.runtime_generation, e.evidence_revision, e.pid, e.proc_starttime,
         e.boot_id, e.process_fingerprint,
         r.state AS rt_state, r.process_fingerprint AS rt_fp
         FROM runtime_owner_evidence e
         JOIN runtime_instances r ON r.instance_token = e.instance_token
         WHERE e.instance_token = ? AND e.is_current = 1",
    )
    .bind(&owner.token)
    .fetch_all(&mut *connection)
    .await?;
    if rows.len() != 1 {
        return Err(state::refuse("post-ack-association"));
    }
    let row = &rows[0];
    let ev_generation: i64 = row.try_get("runtime_generation")?;
    let ev_revision: i64 = row.try_get("evidence_revision")?;
    let pid: i64 = row.try_get("pid")?;
    let proc_starttime: i64 = row.try_get("proc_starttime")?;
    let boot_id: String = row.try_get("boot_id")?;
    let process_fingerprint: String = row.try_get("process_fingerprint")?;
    let rt_state: &str = row.try_get("rt_state")?;
    let rt_fp: String = row.try_get("rt_fp")?;
    if !matches!(rt_state, "active" | "stopping" | "stopped")
        || ev_generation != owner.generation
        || ev_revision != owner.revision
        || pid != owner.pid
        || proc_starttime != owner.starttime
        || boot_id != owner.boot
        || process_fingerprint != owner.fingerprint
        || process_fingerprint != rt_fp
    {
        return Err(state::refuse("post-ack-association"));
    }
    Ok(identity)
}

async fn check_session(
    connection: &mut SqliteConnection,
    core: &Core,
    identity: &AcpAttemptIdentity,
) -> Result<(String, String), sqlx::Error> {
    let rows = sqlx::query(
        "SELECT session_id, state, conversation_id
         FROM sessions
         WHERE session_id = ? AND endpoint_id = ?",
    )
    .bind(&core.session_id)
    .bind(&core.endpoint_id)
    .fetch_all(&mut *connection)
    .await?;
    if rows.len() != 1 {
        return Err(state::refuse("post-ack-association"));
    }
    let row = &rows[0];
    let session_id: String = row.try_get("session_id")?;
    let state: &str = row.try_get("state")?;
    let conversation_id: String = row.try_get("conversation_id")?;
    if !matches!(state, "ready" | "prompting" | "closed")
        || conversation_id != core.conversation_id
        || SessionOwnerBinding::digest(&session_id) != identity.session_digest
    {
        return Err(state::refuse("post-ack-association"));
    }
    Ok((session_id, state.to_owned()))
}

async fn check_lease(
    connection: &mut SqliteConnection,
    core: &Core,
    identity: &AcpAttemptIdentity,
    mode: ReadMode,
) -> Result<(String, String, String, String), sqlx::Error> {
    let rows = sqlx::query(
        "SELECT resource_key, task_id, owner_token, fence, state,
         acquired_at, heartbeat_at, expires_at
         FROM execution_leases
         WHERE task_id = ?",
    )
    .bind(&core.task_id)
    .fetch_all(&mut *connection)
    .await?;
    if rows.len() != 1 {
        return Err(state::refuse("post-ack-association"));
    }
    let row = &rows[0];
    let resource_key: String = row.try_get("resource_key")?;
    let task_id: String = row.try_get("task_id")?;
    let owner_token: String = row.try_get("owner_token")?;
    let fence: i64 = row.try_get("fence")?;
    let state: &str = row.try_get("state")?;
    let acquired_at: String = row.try_get("acquired_at")?;
    let heartbeat_at: String = row.try_get("heartbeat_at")?;
    let expires_at: String = row.try_get("expires_at")?;
    let lease_state_ok = match mode {
        ReadMode::Initial => matches!(state, "active" | "recovery_needed"),
        ReadMode::Containment => matches!(state, "active" | "recovery_needed" | "released"),
    };
    if resource_key != identity.resource_key
        || task_id != core.task_id
        || owner_token != identity.lease_owner
        || fence != identity.lease_fence
        || !lease_state_ok
    {
        return Err(state::refuse("post-ack-association"));
    }
    Ok((state.to_owned(), acquired_at, heartbeat_at, expires_at))
}

async fn check_exclusions(
    connection: &mut SqliteConnection,
    core: &Core,
) -> Result<(), sqlx::Error> {
    let queue: i64 = sqlx::query_scalar("SELECT count(*) FROM agent_work_queue WHERE task_id=?")
        .bind(&core.task_id)
        .fetch_one(&mut *connection)
        .await?;
    let bindings: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM session_owner_bindings WHERE task_id=? OR delivery_id=?",
    )
    .bind(&core.task_id)
    .bind(&core.delivery_id)
    .fetch_one(&mut *connection)
    .await?;
    if queue != 0 || bindings != 0 {
        return Err(state::refuse("post-ack-association"));
    }
    Ok(())
}

pub(crate) async fn read_attempt(
    connection: &mut SqliteConnection,
    owner: &Owner,
    delivery_id: &str,
) -> super::state::Result<Attempt> {
    read_attempt_impl(connection, owner, delivery_id, ReadMode::Initial).await
}

pub(crate) async fn read_attempt_for_containment(
    connection: &mut SqliteConnection,
    owner: &Owner,
    delivery_id: &str,
) -> super::state::Result<Attempt> {
    read_attempt_impl(connection, owner, delivery_id, ReadMode::Containment).await
}

async fn read_attempt_impl(
    connection: &mut SqliteConnection,
    owner: &Owner,
    delivery_id: &str,
    mode: ReadMode,
) -> super::state::Result<Attempt> {
    let workflow = workflow::read(connection, owner, delivery_id, mode).await?;
    let core = check_core_impl(connection, owner, delivery_id, workflow.as_ref()).await?;
    let identity = if let Some(a) = &workflow {
        let evidence_core = Core {
            fingerprint: a
                .identity
                .serialize()
                .map_err(|_| state::refuse("workflow-identity"))?,
            ..core.clone()
        };
        check_evidence(connection, &evidence_core, owner).await?
    } else {
        check_evidence(connection, &core, owner).await?
    };
    let (session_id, session_state) = check_session(connection, &core, &identity).await?;
    let (lease_state, acquired_at, heartbeat_at, expires_at) =
        check_lease(connection, &core, &identity, mode).await?;
    if workflow.is_none() {
        check_exclusions(connection, &core).await?;
    }
    Ok(Attempt {
        identity,
        fingerprint: core.fingerprint,
        acknowledged_at: core.acknowledged_at,
        session_id,
        session_state,
        task_version: core.task_version,
        admission_state: core.admission_state,
        admission_revision: core.admission_revision,
        disposition_state: core.disposition_state,
        disposition_reason: core.disposition_reason,
        disposition_reap_status: core.disposition_reap_status,
        disposition_reap_at: core.disposition_reap_at,
        lease_state,
        lease_acquired_at: acquired_at,
        lease_heartbeat_at: heartbeat_at,
        lease_expires_at: expires_at,
    })
}

#[cfg(test)]
#[path = "post_ack_tests.rs"]
mod tests;

#[path = "post_ack_inputs.rs"]
pub(crate) mod inputs;

#[path = "post_ack_persisted.rs"]
pub(crate) mod persisted;

pub(crate) fn config_covers(
    inputs: &inputs::Inputs,
    config: &crate::config::Config,
) -> Result<(), sqlx::Error> {
    let paths = config
        .agents
        .values()
        .filter(|agent| agent.enabled && agent.transport == crate::models::TransportType::Acp)
        .flat_map(|agent| agent.workspace.iter().chain(&agent.additional_workspaces))
        .collect::<Vec<_>>();
    if inputs.workspaces.iter().any(|workspace| {
        !paths
            .iter()
            .any(|path| path.as_path() == std::path::Path::new(&workspace.canonical_path))
    }) {
        return Err(state::refuse("post-ack-workspace-exclusion"));
    }
    Ok(())
}

#[path = "workflow_containment.rs"]
pub(crate) mod workflow;

#[path = "workflow_containment_persisted.rs"]
pub(crate) mod workflow_persisted;
