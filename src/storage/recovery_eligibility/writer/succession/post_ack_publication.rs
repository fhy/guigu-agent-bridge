//! Classified containment inside the caller's publication transaction.
use super::super::lineage;
use super::*;
use crate::storage::recovery_eligibility::{EffectDomain, deletion, require_lineage};

async fn remove_workspaces(
    c: &mut SqliteConnection,
    s: &RecoveryScope,
    inputs: &Inputs,
) -> Result<(), sqlx::Error> {
    let id = &inputs.attempt.identity;
    for ws in &inputs.workspaces {
        let row = text_identity("workspace_claims", &ws.claim_id)?;
        require_lineage(c, &s.context(), EffectDomain::Matrix, &row).await?;
        if inventory::snapshot(c, &row).await?.digest != ws.digest {
            return Err(refused());
        }
        deletion::record(
            c,
            &s.context(),
            &row,
            deletion::ReleaseEvidence {
                owner: &id.lease_owner,
                task: &id.task_id,
                fence: id.lease_fence,
                authority: None,
            },
        )
        .await?;
        delete_workspace(c, inputs, ws).await?;
    }
    Ok(())
}

async fn transition(
    c: &mut SqliteConnection,
    s: &RecoveryScope,
    owner: &Owner,
    inputs: &Inputs,
    now: &str,
) -> Result<(), sqlx::Error> {
    let id = &inputs.attempt.identity;
    let admission = text_identity("task_admissions", &id.task_id)?;
    let mutation = lineage::prepare(c, s, &admission).await?;
    update_admission(c, inputs, owner, now).await?;
    lineage::complete(c, s, mutation).await?;
    let disposition = text_identity("delivery_dispositions", &id.delivery_id)?;
    let mutation = lineage::prepare(c, s, &disposition).await?;
    if inputs.workflow.is_some() {
        super::super::workflow::disposition(c, inputs).await?;
    } else {
        update_disposition(c, inputs).await?;
    }
    lineage::complete(c, s, mutation).await?;
    if inputs.continuation.is_some() {
        let continuation = text_identity("task_continuations", &id.task_id)?;
        let mutation = lineage::prepare(c, s, &continuation).await?;
        update_continuation(c, inputs).await?;
        lineage::complete(c, s, mutation).await?;
    }
    let lease = text_identity("execution_leases", &id.resource_key)?;
    let mutation = lineage::prepare(c, s, &lease).await?;
    release_lease(c, inputs, now).await?;
    lineage::complete(c, s, mutation).await?;
    remove_workspaces(c, s, inputs).await?;
    if inputs.workflow.is_some() {
        super::super::workflow::transition(c, s, inputs, now).await?;
    }
    Ok(())
}

async fn preflight(
    c: &mut SqliteConnection,
    s: &RecoveryScope,
    inputs: &Inputs,
) -> Result<(), sqlx::Error> {
    let id = &inputs.attempt.identity;
    let mut rows = vec![
        text_identity("task_admissions", &id.task_id)?,
        text_identity("delivery_dispositions", &id.delivery_id)?,
        text_identity("execution_leases", &id.resource_key)?,
    ];
    if inputs.continuation.is_some() {
        rows.push(text_identity("task_continuations", &id.task_id)?);
    }
    for ws in &inputs.workspaces {
        rows.push(text_identity("workspace_claims", &ws.claim_id)?);
    }
    for row in rows {
        require_lineage(c, &s.context(), EffectDomain::Matrix, &row).await?;
    }
    Ok(())
}

pub(crate) async fn contain_and_readback(
    connection: &mut SqliteConnection,
    scope: &RecoveryScope,
    owner: &Owner,
    expected: &Inputs,
    now: &str,
) -> Result<Inputs, sqlx::Error> {
    validate_scope(connection, Some(scope)).await?;
    let actual = inputs::read_candidate_for_containment(connection, owner).await?;
    if actual.as_ref() != Some(expected) {
        return Err(refused());
    }
    preflight(connection, scope, expected).await?;
    match expected.attempt.lease_state.as_str() {
        "active" | "recovery_needed" => {
            transition(connection, scope, owner, expected, now).await?;
        }
        "released" => verify_contained_shape(expected, owner)?,
        _ => return Err(refused()),
    }
    let actual = inputs::read_inputs_for_containment(
        connection,
        owner,
        &expected.attempt.identity.delivery_id,
    )
    .await?;
    if actual.workflow.is_some() {
        super::super::workflow::contained(&actual, owner)?;
    } else {
        verify_contained_shape(&actual, owner)?;
    }
    Ok(actual)
}
