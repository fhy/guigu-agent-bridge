//! Continuation and workspace inputs for atomic containment.
#![allow(dead_code)]

use serde::{Deserialize, Serialize};
use sqlx::{Row, SqliteConnection};

use super::state::{self, Owner};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Inputs {
    pub attempt: super::Attempt,
    pub continuation: Option<Continuation>,
    pub workspaces: Vec<Workspace>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow: Option<super::workflow::Association>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Continuation {
    pub revision: i64,
    pub state: String,
    pub runtime_generation: String,
    pub runtime_generation_version: i64,
    pub digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Workspace {
    pub claim_id: String,
    pub canonical_path: String,
    pub revision: i64,
    pub state: String,
    pub digest: String,
}

pub(crate) async fn read_inputs(
    connection: &mut SqliteConnection,
    owner: &Owner,
    delivery_id: &str,
) -> Result<Inputs, sqlx::Error> {
    read_inputs_impl(connection, owner, delivery_id, super::ReadMode::Initial).await
}

pub(crate) async fn read_inputs_for_containment(
    connection: &mut SqliteConnection,
    owner: &Owner,
    delivery_id: &str,
) -> Result<Inputs, sqlx::Error> {
    read_inputs_impl(connection, owner, delivery_id, super::ReadMode::Containment).await
}

async fn read_inputs_impl(
    connection: &mut SqliteConnection,
    owner: &Owner,
    delivery_id: &str,
    mode: super::ReadMode,
) -> Result<Inputs, sqlx::Error> {
    let attempt = match mode {
        super::ReadMode::Initial => super::read_attempt(connection, owner, delivery_id).await?,
        super::ReadMode::Containment => {
            super::read_attempt_for_containment(connection, owner, delivery_id).await?
        }
    };
    let continuation = read_continuation(connection, &attempt).await?;
    let workspaces = read_workspaces(connection, &attempt).await?;
    let workflow = super::workflow::read(connection, owner, delivery_id, mode).await?;
    Ok(Inputs {
        workflow,
        attempt,
        continuation,
        workspaces,
    })
}

pub(crate) async fn read_candidate(
    connection: &mut SqliteConnection,
    owner: &Owner,
) -> Result<Option<Inputs>, sqlx::Error> {
    read_candidate_impl(connection, owner, super::ReadMode::Initial).await
}

pub(crate) async fn read_candidate_for_containment(
    connection: &mut SqliteConnection,
    owner: &Owner,
) -> Result<Option<Inputs>, sqlx::Error> {
    read_candidate_impl(connection, owner, super::ReadMode::Containment).await
}

async fn read_candidate_impl(
    connection: &mut SqliteConnection,
    owner: &Owner,
    mode: super::ReadMode,
) -> Result<Option<Inputs>, sqlx::Error> {
    let rows = sqlx::query(
        "SELECT d.delivery_id
         FROM deliveries d
         JOIN delivery_dispositions dd ON dd.delivery_id = d.delivery_id
         JOIN tasks t ON t.task_id = d.task_id
         JOIN agents a ON a.endpoint_id = d.target_endpoint_id
         JOIN task_admissions ta ON ta.task_id = d.task_id
         WHERE ta.runtime_instance = ?
           AND ta.state IN ('dispatching', 'running', 'recovery_needed')
           AND ((d.acknowledged_at IS NOT NULL AND d.acknowledged_at != '')
             OR EXISTS(SELECT 1 FROM session_owner_bindings b WHERE b.delivery_id=d.delivery_id AND b.task_id=d.task_id AND b.attempt=d.attempt AND b.state='unknown'))
           AND dd.state IN ('acknowledged', 'outcome_unknown')
           AND a.transport = 'acp'
           AND d.target_endpoint_id = t.to_agent",
    )
    .bind(&owner.token)
    .fetch_all(&mut *connection)
    .await?;
    if rows.is_empty() {
        return Ok(None);
    }
    if rows.len() > 1 {
        return Err(state::refuse("post-ack-candidate"));
    }
    let delivery_id: String = rows[0].try_get("delivery_id")?;
    let inputs = read_inputs_impl(connection, owner, &delivery_id, mode).await?;
    Ok(Some(inputs))
}

pub(super) async fn read_continuation(
    connection: &mut SqliteConnection,
    attempt: &super::Attempt,
) -> Result<Option<Continuation>, sqlx::Error> {
    let rows = sqlx::query(
        "SELECT task_id, delivery_id, resource_key, lease_fence, revision, state,
         runtime_generation, runtime_generation_version
         FROM task_continuations
         WHERE task_id = ? OR delivery_id = ?",
    )
    .bind(&attempt.identity.task_id)
    .bind(&attempt.identity.delivery_id)
    .fetch_all(&mut *connection)
    .await?;
    if rows.is_empty() {
        return Ok(None);
    }
    if rows.len() != 1 {
        return Err(state::refuse("post-ack-continuation"));
    }
    let row = &rows[0];
    let task_id: String = row.try_get("task_id")?;
    let delivery_id: String = row.try_get("delivery_id")?;
    let resource_key: String = row.try_get("resource_key")?;
    let lease_fence: i64 = row.try_get("lease_fence")?;
    let revision: i64 = row.try_get("revision")?;
    let state: &str = row.try_get("state")?;
    let runtime_generation: String = row.try_get("runtime_generation")?;
    let runtime_generation_version: i64 = row.try_get("runtime_generation_version")?;
    if task_id != attempt.identity.task_id
        || delivery_id != attempt.identity.delivery_id
        || resource_key != attempt.identity.resource_key
        || lease_fence != attempt.identity.lease_fence
        || !matches!(state, "ready" | "in_flight" | "recovery_needed")
        || revision < 1
        || runtime_generation_version != 1
        || runtime_generation.is_empty()
    {
        return Err(state::refuse("post-ack-continuation"));
    }
    let identity = crate::storage::recovery_eligibility::writer::text_identity(
        "task_continuations",
        &task_id,
    )?;
    let snapshot =
        crate::storage::recovery_eligibility::inventory::snapshot(connection, &identity).await?;
    Ok(Some(Continuation {
        revision,
        state: state.to_owned(),
        runtime_generation,
        runtime_generation_version,
        digest: snapshot.digest,
    }))
}

pub(super) async fn read_workspaces(
    connection: &mut SqliteConnection,
    attempt: &super::Attempt,
) -> Result<Vec<Workspace>, sqlx::Error> {
    let rows = sqlx::query(
        "SELECT claim_id, canonical_path, revision, state
         FROM workspace_claims
         WHERE task_id = ?
         ORDER BY claim_id",
    )
    .bind(&attempt.identity.task_id)
    .fetch_all(&mut *connection)
    .await?;
    if rows.len() > 16 {
        return Err(state::refuse("post-ack-workspace"));
    }
    let mut workspaces = Vec::new();
    for row in &rows {
        let claim_id: String = row.try_get("claim_id")?;
        let canonical_path: String = row.try_get("canonical_path")?;
        let revision: i64 = row.try_get("revision")?;
        let state: &str = row.try_get("state")?;
        if canonical_path.is_empty()
            || !matches!(state, "active" | "recovery_needed")
            || revision < 0
        {
            return Err(state::refuse("post-ack-workspace"));
        }
        let owner_row: String =
            sqlx::query_scalar("SELECT runtime_owner FROM workspace_claims WHERE claim_id = ?")
                .bind(&claim_id)
                .fetch_one(&mut *connection)
                .await?;
        let fence: i64 =
            sqlx::query_scalar("SELECT owner_fence FROM workspace_claims WHERE claim_id = ?")
                .bind(&claim_id)
                .fetch_one(&mut *connection)
                .await?;
        if owner_row != attempt.identity.lease_owner || fence != attempt.identity.lease_fence {
            return Err(state::refuse("post-ack-workspace"));
        }
        let identity = crate::storage::recovery_eligibility::writer::text_identity(
            "workspace_claims",
            &claim_id,
        )?;
        let snapshot =
            crate::storage::recovery_eligibility::inventory::snapshot(connection, &identity)
                .await?;
        workspaces.push(Workspace {
            claim_id,
            canonical_path,
            revision,
            state: state.to_owned(),
            digest: snapshot.digest,
        });
    }
    Ok(workspaces)
}
