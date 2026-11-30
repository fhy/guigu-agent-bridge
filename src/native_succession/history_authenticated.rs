//! Authenticate one persisted containment record within a caller-owned read transaction.
use super::{EffectDomain, EligibilityContext, Owner, Result, Succession, refuse, writer};
use crate::native_succession::post_ack::{inputs::Inputs, persisted};
use sqlx::{Row, SqliteConnection, sqlite::SqliteRow};

fn current_owner(row: &SqliteRow) -> Result<Owner> {
    let owner = Owner {
        token: row.try_get("instance_token")?,
        generation: row.try_get("runtime_generation")?,
        revision: row.try_get("evidence_revision")?,
        pid: row.try_get("pid")?,
        starttime: row.try_get("proc_starttime")?,
        boot: row.try_get("boot_id")?,
        fingerprint: row.try_get("process_fingerprint")?,
    };
    if row.try_get::<&str, _>("runtime_state")? != "stopped"
        || row.try_get::<&str, _>("state")? != "observing"
        || row.try_get::<&str, _>("barrier_state")? != "open"
        || row.try_get::<&str, _>("runtime_fingerprint")? != owner.fingerprint
        || owner.fingerprint.is_empty() || owner.token.is_empty() || owner.boot.is_empty()
        || owner.generation <= 0 || owner.pid <= 0 || owner.starttime <= 0 || owner.revision < 2
    {
        return Err(refuse("history-post-ack-record"));
    }
    Ok(owner)
}

pub(crate) async fn read_contained(
    connection: &mut SqliteConnection,
    token: &str,
    context: &EligibilityContext,
) -> Result<Option<Inputs>> {
    let (generation, operation, revision) = match context {
        EligibilityContext::NonAdmin {
            generation, revision, matrix_enabled: true, matrix_operation: Some(operation),
        } if !token.is_empty() && !generation.is_empty() && *revision > 0 && !operation.is_empty()
            => (generation.as_str(), operation.as_str(), *revision),
        _ => return Err(refuse("history-post-ack-record")),
    };
    let scope = writer::RecoveryScope::new(context.clone(), EffectDomain::Local, None);
    writer::validate_scope(connection, Some(&scope)).await?;
    let rows = sqlx::query(
        "SELECT e.*,r.state AS runtime_state,r.process_fingerprint AS runtime_fingerprint FROM runtime_instances r JOIN runtime_owner_evidence e USING(instance_token) WHERE r.instance_token=? AND e.is_current=1",
    ).bind(token).fetch_all(&mut *connection).await?;
    if rows.len() != 1 {
        return Err(refuse("history-post-ack-record"));
    }
    let row = &rows[0];
    let owner = current_owner(row)?;
    super::succeeded(row, &owner, generation, operation, revision)?;
    super::lineage(connection, &owner, context).await?;
    let encoded: &str = row.try_get("child_snapshot")?;
    let record: Succession = serde_json::from_str(encoded)
        .map_err(|_| refuse("history-succession-record"))?;
    if let Some(after) = &record.post_ack_contained {
        persisted::validate(connection, &owner, after).await?;
    }
    Ok(record.post_ack_contained)
}
