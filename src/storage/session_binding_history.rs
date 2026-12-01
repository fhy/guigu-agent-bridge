//! Transaction-bound session history checks. A terminal turn is not a reaped child.
use super::recovery_eligibility::{RecoveryScope, RowIdentity, writer};
use super::session_owner_binding::SessionOwnerBinding;
use sqlx::{Row, SqliteConnection};

fn conflict() -> sqlx::Error {
    sqlx::Error::Protocol("workflow binding history conflict".into())
}

pub(crate) struct BindingAttemptKey<'a> {
    pub binding: &'a SessionOwnerBinding,
    pub revision: i64,
}

pub(crate) async fn read_exact_attempt(
    c: &mut SqliteConnection,
    key: BindingAttemptKey<'_>,
) -> Result<Option<SessionOwnerBinding>, sqlx::Error> {
    let b = key.binding;
    let rows = sqlx::query("SELECT * FROM session_owner_bindings WHERE binding_id=? OR (task_id=? AND delivery_id=? AND attempt=?)")
        .bind(&b.binding_id).bind(&b.task_id).bind(&b.delivery_id).bind(b.attempt)
        .fetch_all(&mut *c).await?;
    if rows.is_empty() {
        return Ok(None);
    }
    if rows.len() != 1 || !b.matches_identity(c).await? {
        return Err(conflict());
    }
    let found = SessionOwnerBinding::from_row(&rows[0])?;
    if found.binding_revision != key.revision {
        return Err(conflict());
    }
    Ok(Some(found))
}

async fn require(
    c: &mut SqliteConnection,
    scope: Option<&RecoveryScope>,
    table: &str,
    key: &str,
) -> Result<(), sqlx::Error> {
    writer::require(c, scope, &writer::text_identity(table, key)?).await
}

/// The immutable terminal queue/receipt is the release witness after slot reuse.
/// Lease-slot authorization is checked separately by the caller in this transaction.
pub(crate) async fn settled_binding_history(
    c: &mut SqliteConnection,
    b: &SessionOwnerBinding,
    scope: Option<&RecoveryScope>,
) -> Result<(), sqlx::Error> {
    settled_terminal(c, b, scope).await?;
    settled_effects(c, b, scope).await
}

pub(crate) async fn settled_terminal(
    c: &mut SqliteConnection,
    b: &SessionOwnerBinding,
    scope: Option<&RecoveryScope>,
) -> Result<(), sqlx::Error> {
    if !matches!(b.state, "bound" | "reaped") {
        return Err(conflict());
    }
    let rows = sqlx::query("SELECT q.queue_id,q.runtime_owner,c.revision,c.runtime_generation,e.event_id,e.seq,e.payload FROM agent_work_queue q JOIN deliveries d ON d.delivery_id=q.delivery_id AND d.task_id=q.task_id JOIN delivery_dispositions p ON p.delivery_id=d.delivery_id AND p.task_id=d.task_id AND p.attempt=d.attempt JOIN task_admissions a ON a.task_id=d.task_id JOIN tasks t ON t.task_id=d.task_id JOIN runtime_owner_evidence o ON o.instance_token=a.runtime_instance AND o.is_current=1 JOIN task_continuations c ON c.task_id=d.task_id AND c.delivery_id=d.delivery_id JOIN task_events e ON e.task_id=d.task_id AND e.seq=(SELECT max(seq) FROM task_events WHERE task_id=d.task_id) WHERE d.task_id=? AND d.delivery_id=? AND d.attempt=? AND d.target_endpoint_id=? AND t.conversation_id=? AND d.acknowledged_at IS NOT NULL AND p.state='terminal' AND a.state='terminal' AND a.runtime_instance=? AND q.state='completed' AND q.send_started=1 AND q.owner_fence=? AND q.runtime_owner IS NOT NULL AND q.revision>=3 AND c.state='terminal' AND c.resource_key=? AND c.lease_fence=? AND e.status IN ('completed','failed','timed_out','cancelled') AND t.version=e.seq-1 AND o.runtime_generation=? AND o.boot_id=?")
        .bind(&b.task_id).bind(&b.delivery_id).bind(b.attempt).bind(&b.endpoint_id)
        .bind(&b.conversation_id).bind(&b.runtime_instance).bind(b.owner_fence)
        .bind(&b.resource_key).bind(b.owner_fence).bind(b.runtime_generation).bind(&b.boot_id).fetch_all(&mut *c).await?;
    if rows.len() != 1 {
        return Err(conflict());
    }
    let row = &rows[0];
    let revision: i64 = row.try_get("revision")?;
    let event: String = row.try_get("event_id")?;
    let payload: String = row.try_get("payload")?;
    let receipt = format!(
        "{}:{}:{}:{}",
        b.task_id,
        event,
        b.owner_fence,
        revision.checked_sub(1).ok_or_else(conflict)?
    );
    let hash =
        uuid::Uuid::new_v5(&crate::runtime::OUTBOX_BODY_NAMESPACE, payload.as_bytes()).to_string();
    let exact: i64=sqlx::query_scalar("SELECT count(*) FROM continuation_response_receipts WHERE idempotency_key=? AND task_id=? AND delivery_id=? AND resource_key=? AND lease_fence=? AND continuation_revision=? AND runtime_generation=? AND response_hash=? AND outcome='structured'")
        .bind(&receipt).bind(&b.task_id).bind(&b.delivery_id).bind(&b.resource_key)
        .bind(b.owner_fence).bind(revision-1).bind(row.try_get::<String,_>("runtime_generation")?)
        .bind(hash).fetch_one(&mut *c).await?;
    if exact != 1 {
        return Err(conflict());
    }
    for (table, key) in [
        ("session_owner_bindings", b.binding_id.as_str()),
        ("tasks", b.task_id.as_str()),
        ("task_admissions", b.task_id.as_str()),
        ("deliveries", b.delivery_id.as_str()),
        ("delivery_dispositions", b.delivery_id.as_str()),
        ("task_continuations", b.task_id.as_str()),
        ("task_events", event.as_str()),
        ("continuation_response_receipts", receipt.as_str()),
        ("agent_work_queue", row.try_get::<&str, _>("queue_id")?),
    ] {
        require(c, scope, table, key).await?;
    }
    Ok(())
}
async fn settled_effects(
    c: &mut SqliteConnection,
    b: &SessionOwnerBinding,
    scope: Option<&RecoveryScope>,
) -> Result<(), sqlx::Error> {
    let unresolved: i64=sqlx::query_scalar("SELECT (SELECT count(*) FROM workspace_claims WHERE task_id=?)+(SELECT count(*) FROM acp_output_sets o WHERE o.task_id=? AND (o.state NOT IN ('delivered','cleaned','abandoned') OR (o.state!='delivered' AND EXISTS(SELECT 1 FROM acp_output_segments s WHERE s.set_id=o.set_id AND s.state!='cleaned'))))+(SELECT count(*) FROM delivery_dispositions WHERE task_id=? AND delivery_id!=? AND state!='terminal')")
        .bind(&b.task_id).bind(&b.task_id).bind(&b.task_id).bind(&b.delivery_id).fetch_one(&mut *c).await?;
    if unresolved != 0 {
        return Err(conflict());
    }
    let outputs: Vec<String> =
        sqlx::query_scalar("SELECT set_id FROM acp_output_sets WHERE task_id=?")
            .bind(&b.task_id)
            .fetch_all(&mut *c)
            .await?;
    for output in outputs {
        require(c, scope, "acp_output_sets", &output).await?;
        let segments: Vec<i64> =
            sqlx::query_scalar("SELECT segment_index FROM acp_output_segments WHERE set_id=?")
                .bind(&output)
                .fetch_all(&mut *c)
                .await?;
        for segment in segments {
            let text = writer::text_identity("acp_output_sets", &output)?;
            let mut keys: Vec<String> = serde_json::from_str(&text.key).map_err(|_| conflict())?;
            keys.push(format!(
                "integer:{}",
                segment
                    .to_string()
                    .as_bytes()
                    .iter()
                    .map(|v| format!("{v:02X}"))
                    .collect::<String>()
            ));
            writer::require(
                c,
                scope,
                &RowIdentity {
                    table: "acp_output_segments".into(),
                    key: serde_json::to_string(&keys).map_err(|_| conflict())?,
                },
            )
            .await?;
        }
    }
    writer::succession::require_workspace_history(c, scope).await?;
    let deleted=sqlx::query("SELECT canonical_pk,runtime_owner,owner_fence FROM offline_recovery_workspace_deletions WHERE task_id=?").bind(&b.task_id).fetch_all(&mut *c).await?;
    for claim in deleted {
        if claim.try_get::<String, _>("runtime_owner")?
            != sqlx::query_scalar::<_, String>(
                "SELECT runtime_owner FROM agent_work_queue WHERE task_id=? AND delivery_id=?",
            )
            .bind(&b.task_id)
            .bind(&b.delivery_id)
            .fetch_one(&mut *c)
            .await?
            || claim.try_get::<i64, _>("owner_fence")? != b.owner_fence
        {
            return Err(conflict());
        }
    }
    Ok(())
}

/// All generations are included. No LIMIT 1, session-wide update or reaped shortcut.
pub(crate) async fn session_siblings(
    c: &mut SqliteConnection,
    scope: Option<&RecoveryScope>,
    endpoint: &str,
    session: &str,
    current_task: &str,
    current_delivery: &str,
    lease: Option<(&str, &str, i64)>,
) -> Result<(), sqlx::Error> {
    let digest = SessionOwnerBinding::digest(session);
    let rows=sqlx::query("SELECT * FROM session_owner_bindings WHERE endpoint_id=? AND session_id_digest=? AND NOT(task_id=? AND delivery_id=?) ORDER BY binding_id")
        .bind(endpoint).bind(&digest).bind(current_task).bind(current_delivery).fetch_all(&mut *c).await?;
    let contained = contained(c, scope).await?;
    for row in rows {
        let b = SessionOwnerBinding::from_row(&row)?;
        if !contained.as_ref().is_some_and(|set| set.binding(&b)) {
            settled_binding_history(c, &b, scope).await?;
        }
        let (resource, owner, fence) = lease.ok_or_else(conflict)?;
        let matches: bool=sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM execution_leases WHERE resource_key=? AND task_id=? AND owner_token=? AND fence=? AND state='active')")
            .bind(resource).bind(current_task).bind(owner).bind(fence).fetch_one(&mut *c).await?;
        if !matches || b.resource_key != resource || fence <= b.owner_fence {
            return Err(conflict());
        }
    }
    // Cover session-associated/pre-binding work too; the current attempt alone is excluded.
    let pending: Vec<(String,String)>=sqlx::query_as("SELECT d.delivery_id,d.task_id FROM deliveries d JOIN tasks t ON t.task_id=d.task_id LEFT JOIN delivery_dispositions p ON p.delivery_id=d.delivery_id LEFT JOIN task_continuations c ON c.delivery_id=d.delivery_id LEFT JOIN agent_work_queue q ON q.delivery_id=d.delivery_id WHERE d.target_endpoint_id=? AND NOT(d.task_id=? AND d.delivery_id=?) AND (p.session_id=? OR (c.resource_key=? AND c.resource_key!='')) AND (COALESCE(p.state,'prepared')!='terminal' OR c.state IN ('in_flight','recovery_needed') OR q.state IN ('claimed','running','recovery_needed'))")
        .bind(endpoint).bind(current_task).bind(current_delivery).bind(session)
        .bind(lease.map(|v|v.0).unwrap_or("")).fetch_all(&mut *c).await?;
    if pending
        .iter()
        .any(|(d, t)| !contained.as_ref().is_some_and(|set| set.delivery(d, t)))
    {
        return Err(conflict());
    }
    Ok(())
}

pub(crate) async fn released_slot(
    c: &mut SqliteConnection,
    scope: Option<&RecoveryScope>,
    resource: &str,
) -> Result<(), sqlx::Error> {
    let rows = sqlx::query(
        "SELECT * FROM session_owner_bindings WHERE resource_key=? ORDER BY binding_id",
    )
    .bind(resource)
    .fetch_all(&mut *c)
    .await?;
    let contained = contained(c, scope).await?;
    for row in rows {
        let b = SessionOwnerBinding::from_row(&row)?;
        if !contained.as_ref().is_some_and(|set| set.binding(&b)) {
            settled_binding_history(c, &b, scope).await?;
        }
        let slot: Option<(String,String,i64)>=sqlx::query_as("SELECT task_id,owner_token,fence FROM execution_leases WHERE resource_key=? AND state='released'").bind(resource).fetch_optional(&mut *c).await?;
        let Some((task, owner, fence)) = slot else {
            return Err(conflict());
        };
        if fence < b.owner_fence || (fence == b.owner_fence && task != b.task_id) {
            return Err(conflict());
        }
        let exact: i64=sqlx::query_scalar("SELECT count(*) FROM agent_work_queue WHERE task_id=? AND runtime_owner=? AND owner_fence=? AND state='completed'").bind(&task).bind(&owner).bind(fence).fetch_one(&mut *c).await?;
        if exact != 1
            && !contained
                .as_ref()
                .is_some_and(|set| set.released(&task, &owner, resource, fence))
        {
            return Err(conflict());
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "session_binding_history_tests.rs"]
mod tests;

async fn contained(
    c: &mut SqliteConnection,
    scope: Option<&RecoveryScope>,
) -> Result<Option<crate::native_succession::contained::Contained>, sqlx::Error> {
    writer::contained_for_scope(c, scope).await
}
