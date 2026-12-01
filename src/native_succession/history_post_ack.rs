//! Pure consistency checks for recorded post-ACK containment, not recovery authority.
use crate::acp::AcpAttemptIdentity;
use crate::native_succession::{
    post_ack::{
        Attempt,
        inputs::{Continuation, Inputs, Workspace},
    },
    state::{Owner, Result, refuse},
};
use crate::storage::session_owner_binding::SessionOwnerBinding;

fn digest(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

fn continuation(before: Option<&Continuation>, after: Option<&Continuation>) -> Result<()> {
    let (before, after) = match (before, after) {
        (None, None) => return Ok(()),
        (Some(before), Some(after)) => (before, after),
        _ => return Err(refuse("history-post-ack-transition")),
    };
    if !matches!(
        before.state.as_str(),
        "ready" | "in_flight" | "recovery_needed"
    ) || before.revision < 1
        || before.runtime_generation.is_empty()
        || before.runtime_generation_version != 1
        || !digest(&before.digest)
        || after.state != "recovery_needed"
        || before.revision.checked_add(1) != Some(after.revision)
        || after.runtime_generation != before.runtime_generation
        || after.runtime_generation_version != before.runtime_generation_version
        || !digest(&after.digest)
        || after.digest == before.digest
    {
        return Err(refuse("history-post-ack-transition"));
    }
    Ok(())
}

fn workspaces(before: &[Workspace]) -> Result<()> {
    let mut seen = std::collections::BTreeSet::new();
    if before.len() > 16
        || before.iter().any(|w| {
            w.claim_id.is_empty()
                || !seen.insert(&w.claim_id)
                || w.canonical_path.is_empty()
                || !matches!(w.state.as_str(), "active" | "recovery_needed")
                || w.revision < 0
                || !digest(&w.digest)
        })
    {
        return Err(refuse("history-post-ack-transition"));
    }
    Ok(())
}

fn attempt(
    owner: &Owner,
    before: &Attempt,
    after: &Attempt,
    proof: &AcpAttemptIdentity,
) -> Result<()> {
    let id = AcpAttemptIdentity::try_from(before.fingerprint.as_str())
        .map_err(|_| refuse("history-post-ack-transition"))?;
    if id != before.identity
        || &id != proof
        || id.runtime_instance != owner.token
        || id.runtime_generation != owner.generation
        || id.boot_id != owner.boot
        || before.acknowledged_at.is_empty()
        || before.session_id.is_empty()
        || SessionOwnerBinding::digest(&before.session_id) != id.session_digest
        || !matches!(
            before.session_state.as_str(),
            "ready" | "prompting" | "closed"
        )
        || !matches!(
            before.admission_state.as_str(),
            "dispatching" | "running" | "recovery_needed"
        )
        || before.admission_revision < 1
        || !matches!(
            before.disposition_state.as_str(),
            "acknowledged" | "outcome_unknown"
        )
        || !matches!(before.lease_state.as_str(), "active" | "recovery_needed")
    {
        return Err(refuse("history-post-ack-transition"));
    }
    if after.lease_heartbeat_at != after.lease_expires_at
        || after.lease_heartbeat_at.is_empty()
        || chrono::DateTime::parse_from_rfc3339(&after.lease_heartbeat_at).is_err()
    {
        return Err(refuse("history-post-ack-transition"));
    }
    let mut expected = before.clone();
    expected.admission_state = "recovery_needed".into();
    expected.admission_revision = before
        .admission_revision
        .checked_add(1)
        .ok_or_else(|| refuse("history-post-ack-transition"))?;
    expected.disposition_state = "outcome_unknown".into();
    expected.disposition_reason = Some("recovery_needed".into());
    expected.lease_state = "released".into();
    expected
        .lease_heartbeat_at
        .clone_from(&after.lease_heartbeat_at);
    expected
        .lease_expires_at
        .clone_from(&after.lease_expires_at);
    if &expected != after {
        return Err(refuse("history-post-ack-transition"));
    }
    Ok(())
}

pub(super) fn validate(
    owner: &Owner,
    before: Option<&Inputs>,
    after: Option<&Inputs>,
    identity: Option<&AcpAttemptIdentity>,
) -> Result<()> {
    let (before, after, identity) = match (before, after, identity) {
        (None, None, None) => return Ok(()),
        (Some(before), Some(after), Some(identity)) => (before, after, identity),
        _ => return Err(refuse("history-post-ack-transition")),
    };
    if before.workflow.is_some() || after.workflow.is_some() {
        crate::native_succession::post_ack::workflow_persisted::transition(
            owner, before, after, identity,
        )?;
    } else {
        attempt(owner, &before.attempt, &after.attempt, identity)?;
    }
    if !after.workspaces.is_empty() {
        return Err(refuse("history-post-ack-transition"));
    }
    workspaces(&before.workspaces)?;
    continuation(before.continuation.as_ref(), after.continuation.as_ref())
}
