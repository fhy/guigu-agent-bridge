//! Atomic containment of one authenticated post-ACK candidate.
#![allow(dead_code)]

use crate::native_succession::post_ack::inputs::{self, Inputs};
use crate::native_succession::state::Owner;
use crate::storage::recovery_eligibility::writer::{
    RecoveryScope, inventory, text_identity, validate_scope,
};
use sqlx::SqliteConnection;

#[path = "post_ack_publication.rs"]
pub(crate) mod publication;

/// Return actual contained facts within the caller-owned transaction.
pub(crate) async fn contain_and_readback(
    connection: &mut SqliteConnection,
    scope: &RecoveryScope,
    owner: &Owner,
    expected: &Inputs,
    now: &str,
) -> Result<Inputs, sqlx::Error> {
    apply_containment_frozen(connection, scope, owner, expected, now).await?;
    let actual = inputs::read_inputs_for_containment(
        connection,
        owner,
        &expected.attempt.identity.delivery_id,
    )
    .await?;
    verify_contained_shape(&actual, owner)?;
    Ok(actual)
}

pub(crate) async fn contain_candidate(
    connection: &mut SqliteConnection,
    scope: &RecoveryScope,
    owner: &Owner,
    now: &str,
) -> Result<(), sqlx::Error> {
    validate_scope(connection, Some(scope)).await?;
    let candidate = inputs::read_candidate_for_containment(connection, owner).await?;
    let Some(inputs) = candidate else {
        return Err(refused());
    };
    apply_containment_frozen(connection, scope, owner, &inputs, now).await
}

#[cfg(test)]
pub(crate) async fn contain_candidate_frozen(
    connection: &mut SqliteConnection,
    scope: &RecoveryScope,
    owner: &Owner,
    expected: &Inputs,
    now: &str,
) -> Result<(), sqlx::Error> {
    apply_containment_frozen(connection, scope, owner, expected, now).await
}

async fn apply_containment_frozen(
    connection: &mut SqliteConnection,
    scope: &RecoveryScope,
    owner: &Owner,
    expected: &Inputs,
    now: &str,
) -> Result<(), sqlx::Error> {
    validate_scope(connection, Some(scope)).await?;
    let reread = inputs::read_candidate_for_containment(connection, owner).await?;
    let Some(reread_inputs) = reread else {
        return Err(refused());
    };
    if reread_inputs != *expected {
        return Err(refused());
    }
    match expected.attempt.lease_state.as_str() {
        "active" | "recovery_needed" => {
            apply_containment(connection, expected, owner, now).await
        }
        "released" => verify_contained_shape(expected, owner),
        _ => Err(refused()),
    }
}

fn verify_contained_shape(inputs: &Inputs, owner: &Owner) -> Result<(), sqlx::Error> {
    let attempt = &inputs.attempt;
    if attempt.admission_state != "recovery_needed" || attempt.admission_revision < 2 {
        return Err(refused());
    }
    if attempt.disposition_state != "outcome_unknown"
        || attempt.disposition_reason.as_deref() != Some("recovery_needed")
    {
        return Err(refused());
    }
    if attempt.lease_state != "released" {
        return Err(refused());
    }
    if let Some(cont) = &inputs.continuation {
        if cont.state != "recovery_needed" || cont.revision < 2 {
            return Err(refused());
        }
    }
    if !inputs.workspaces.is_empty() {
        return Err(refused());
    }
    if attempt.acknowledged_at.is_empty()
        || attempt.fingerprint.is_empty()
        || attempt.session_id.is_empty()
    {
        return Err(refused());
    }
    if attempt.identity.runtime_instance != owner.token {
        return Err(refused());
    }
    Ok(())
}

async fn apply_containment(
    connection: &mut SqliteConnection,
    inputs: &Inputs,
    owner: &Owner,
    now: &str,
) -> Result<(), sqlx::Error> {
    update_admission(connection, inputs, owner, now).await?;

    update_disposition(connection, inputs).await?;

    update_continuation(connection, inputs).await?;

    for ws in &inputs.workspaces {
        delete_workspace(connection, inputs, ws).await?;
    }

    release_lease(connection, inputs, now).await?;

    Ok(())
}

async fn update_admission(
    connection: &mut SqliteConnection,
    inputs: &Inputs,
    owner: &Owner,
    now: &str,
) -> Result<(), sqlx::Error> {
    let task_id = &inputs.attempt.identity.task_id;
    let result = sqlx::query(
        "UPDATE task_admissions SET state = 'recovery_needed', revision = revision + 1, updated_at = ? WHERE task_id = ? AND state = ? AND runtime_instance = ? AND revision = ?",
    )
    .bind(now)
    .bind(task_id)
    .bind(&inputs.attempt.admission_state)
    .bind(&owner.token)
    .bind(inputs.attempt.admission_revision)
    .execute(&mut *connection)
    .await?;
    if result.rows_affected() != 1 {
        return Err(refused());
    }

    Ok(())
}

async fn update_disposition(
    connection: &mut SqliteConnection,
    inputs: &Inputs,
) -> Result<(), sqlx::Error> {
    let identity = &inputs.attempt.identity;
    let task_id = &identity.task_id;
    let delivery_id = &identity.delivery_id;
    let attempt = identity.attempt;
    let result = sqlx::query(
        "UPDATE delivery_dispositions SET state = 'outcome_unknown', reason_code = 'recovery_needed' WHERE delivery_id = ? AND task_id = ? AND attempt = ? AND state = ? AND session_id = ? AND child_fingerprint = ?",
    )
    .bind(delivery_id)
    .bind(task_id)
    .bind(attempt)
    .bind(&inputs.attempt.disposition_state)
    .bind(&inputs.attempt.session_id)
    .bind(&inputs.attempt.fingerprint)
    .execute(&mut *connection)
    .await?;
    if result.rows_affected() != 1 {
        return Err(refused());
    }

    Ok(())
}

async fn update_continuation(
    connection: &mut SqliteConnection,
    inputs: &Inputs,
) -> Result<(), sqlx::Error> {
    let identity = &inputs.attempt.identity;
    let task_id = &identity.task_id;
    let delivery_id = &identity.delivery_id;
    let resource_key = &identity.resource_key;
    let lease_fence = identity.lease_fence;
    if let Some(cont) = &inputs.continuation {
        let cid = text_identity("task_continuations", task_id)?;
        let snapshot = inventory::snapshot(connection, &cid).await?;
        if snapshot.digest != cont.digest {
            return Err(refused());
        }
        let result = sqlx::query(
            "UPDATE task_continuations SET state = 'recovery_needed', revision = revision + 1 WHERE task_id = ? AND delivery_id = ? AND resource_key = ? AND lease_fence = ? AND revision = ? AND state = ?",
        )
        .bind(task_id)
        .bind(delivery_id)
        .bind(resource_key)
        .bind(lease_fence)
        .bind(cont.revision)
        .bind(&cont.state)
        .execute(&mut *connection)
    .await?;
        if result.rows_affected() != 1 {
            return Err(refused());
        }
    }

    Ok(())
}

async fn delete_workspace(
    connection: &mut SqliteConnection,
    inputs: &Inputs,
    ws: &inputs::Workspace,
) -> Result<(), sqlx::Error> {
    let identity = &inputs.attempt.identity;
    let task_id = &identity.task_id;
    let lease_owner = &identity.lease_owner;
    let lease_fence = identity.lease_fence;
    let wid = text_identity("workspace_claims", &ws.claim_id)?;
    let snapshot = inventory::snapshot(connection, &wid).await?;
    if snapshot.digest != ws.digest {
        return Err(refused());
    }
    let result = sqlx::query(
        "DELETE FROM workspace_claims WHERE claim_id = ? AND runtime_owner = ? AND task_id = ? AND owner_fence = ? AND revision = ? AND state = ?",
    )
    .bind(&ws.claim_id)
    .bind(lease_owner)
    .bind(task_id)
    .bind(lease_fence)
    .bind(ws.revision)
    .bind(&ws.state)
    .execute(&mut *connection)
    .await?;
    if result.rows_affected() != 1 {
        return Err(refused());
    }
    Ok(())
}

async fn release_lease(
    connection: &mut SqliteConnection,
    inputs: &Inputs,
    now: &str,
) -> Result<(), sqlx::Error> {
    let identity = &inputs.attempt.identity;
    let task_id = &identity.task_id;
    let resource_key = &identity.resource_key;
    let lease_owner = &identity.lease_owner;
    let lease_fence = identity.lease_fence;
    let result = sqlx::query(
        "UPDATE execution_leases SET state = 'released', heartbeat_at = ?, expires_at = ? WHERE resource_key = ? AND task_id = ? AND owner_token = ? AND fence = ? AND state = ?",
    )
    .bind(now)
    .bind(now)
    .bind(resource_key)
    .bind(task_id)
    .bind(lease_owner)
    .bind(lease_fence)
    .bind(&inputs.attempt.lease_state)
    .execute(&mut *connection)
    .await?;
    if result.rows_affected() != 1 {
        return Err(refused());
    }

    Ok(())
}

fn refused() -> sqlx::Error {
    sqlx::Error::Protocol("native-succession/post-ack-containment".to_owned())
}

#[cfg(test)]
#[path = "post_ack_transition_tests.rs"]
pub(super) mod transition_tests;
