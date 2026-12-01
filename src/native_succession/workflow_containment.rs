//! Exact queue/binding association; never a label-based startup exemption.
use super::{
    AcpAttemptIdentity, Core, ReadMode, SessionOwnerBinding,
    state::{self, Owner},
};
use crate::storage::recovery_eligibility::{inventory, writer};
use serde::{Deserialize, Serialize};
use sqlx::{Row, SqliteConnection};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RowImage {
    pub table: String,
    pub key: String,
    pub columns: BTreeMap<String, String>,
    pub digest: String,
}
impl RowImage {
    pub(crate) async fn read(
        c: &mut SqliteConnection,
        id: crate::storage::recovery_eligibility::RowIdentity,
    ) -> state::Result<Self> {
        let (names, values) = inventory::values(c, &id).await?;
        let digest = inventory::snapshot(c, &id).await?.digest;
        Ok(Self {
            table: id.table,
            key: id.key,
            columns: names.into_iter().zip(values).collect(),
            digest,
        })
    }
    pub(crate) fn text(&self, name: &str) -> state::Result<Option<String>> {
        let raw = self
            .columns
            .get(name)
            .ok_or_else(|| state::refuse("workflow-column"))?;
        if raw == "null:" {
            return Ok(None);
        }
        let hex = raw
            .strip_prefix("text:")
            .ok_or_else(|| state::refuse("workflow-column"))?;
        decode(hex).map(Some)
    }
    pub(crate) fn integer(&self, name: &str) -> state::Result<i64> {
        let raw = self
            .columns
            .get(name)
            .and_then(|v| v.strip_prefix("integer:"))
            .ok_or_else(|| state::refuse("workflow-column"))?;
        decode(raw)?
            .parse()
            .map_err(|_| state::refuse("workflow-column"))
    }
    pub(crate) async fn unchanged(&self, c: &mut SqliteConnection) -> state::Result<()> {
        if &Self::read(
            c,
            crate::storage::recovery_eligibility::RowIdentity {
                table: self.table.clone(),
                key: self.key.clone(),
            },
        )
        .await?
            != self
        {
            return Err(state::refuse("workflow-row-drift"));
        }
        Ok(())
    }
}
fn decode(hex: &str) -> state::Result<String> {
    if !hex.len().is_multiple_of(2) || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(state::refuse("workflow-column"));
    }
    let bytes = (0..hex.len())
        .step_by(2)
        .map(|n| u8::from_str_radix(&hex[n..n + 2], 16))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| state::refuse("workflow-column"))?;
    String::from_utf8(bytes).map_err(|_| state::refuse("workflow-column"))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Association {
    pub schema: String,
    pub queue: RowImage,
    pub binding: RowImage,
    pub envelope: RowImage,
    pub acknowledged_at: Option<String>,
    pub disposition_session: Option<String>,
    pub fingerprint: Option<String>,
    pub identity: AcpAttemptIdentity,
    pub session_id: String,
    pub siblings: Vec<RowImage>,
}
impl Association {
    pub(crate) fn queue_id(&self) -> state::Result<String> {
        self.queue
            .text("queue_id")?
            .ok_or_else(|| state::refuse("workflow-queue"))
    }
    pub(crate) fn validate_image(&self, mode: ReadMode) -> state::Result<()> {
        let queue_state = self.queue.text("state")?;
        let reason = self.queue.text("reason")?;
        let binding_state = self.binding.text("state")?;
        let revision = self.binding.integer("binding_revision")?;
        let ack = self.acknowledged_at.as_deref();
        let session = self.disposition_session.as_deref();
        let contained = mode == ReadMode::Containment
            && queue_state.as_deref() == Some("recovery_needed")
            && reason.as_deref() == Some("native_containment_unknown");
        let committed = binding_state.as_deref() == Some("bound")
            && revision == 1
            && ack.is_some_and(|a| !a.is_empty())
            && session == Some(self.session_id.as_str());
        let uncertain = binding_state.as_deref() == Some("unknown")
            && ((revision == 1 && ack.is_none() && session.is_none())
                || (revision == 2
                    && ack.is_some_and(|a| !a.is_empty())
                    && session == Some(self.session_id.as_str())));
        if self.schema != "workflow-startup-containment-v1"
            || !self.identity.validate()
            || self.queue.integer("send_started")? != 1
            || self.queue.integer("revision")? < 2
            || !(contained
                || (committed && queue_state.as_deref() == Some("running"))
                || (uncertain
                    && queue_state.as_deref() == Some("recovery_needed")
                    && reason.as_deref() == Some("binding_commit_unknown")))
            || (contained && !(committed || uncertain))
            || self
                .fingerprint
                .as_deref()
                .is_some_and(|s| AcpAttemptIdentity::try_from(s).as_ref() != Ok(&self.identity))
        {
            return Err(state::refuse("workflow-image"));
        }
        Ok(())
    }
}

pub(crate) async fn read(
    c: &mut SqliteConnection,
    owner: &Owner,
    delivery: &str,
    mode: ReadMode,
) -> state::Result<Option<Association>> {
    let queues = sqlx::query("SELECT q.* FROM agent_work_queue q JOIN deliveries d ON d.task_id=q.task_id AND d.delivery_id=q.delivery_id WHERE d.delivery_id=? OR q.delivery_id=?")
        .bind(delivery).bind(delivery).fetch_all(&mut *c).await?;
    let bindings = sqlx::query("SELECT b.* FROM session_owner_bindings b JOIN deliveries d ON d.task_id=b.task_id AND d.delivery_id=b.delivery_id AND d.attempt=b.attempt WHERE d.delivery_id=? OR b.delivery_id=?")
        .bind(delivery).bind(delivery).fetch_all(&mut *c).await?;
    if queues.is_empty() && bindings.is_empty() {
        return Ok(None);
    }
    if queues.len() != 1 || bindings.len() != 1 {
        return Err(state::refuse("workflow-association"));
    }
    let b = SessionOwnerBinding::from_row(&bindings[0])?;
    b.validate_for_transaction()
        .map_err(|_| state::refuse("workflow-binding"))?;
    let q = &queues[0];
    let lease_owner: String = q.try_get("runtime_owner")?;
    let id = AcpAttemptIdentity::new(
        b.task_id.clone(),
        b.delivery_id.clone(),
        b.attempt,
        b.endpoint_id.clone(),
        b.session_id_digest.clone(),
        b.runtime_instance.clone(),
        b.runtime_generation,
        b.resource_key.clone(),
        lease_owner,
        b.owner_fence,
        b.child_pid,
        b.child_starttime,
        b.boot_id.clone(),
        b.executable_fingerprint.clone(),
        b.domain_device,
        b.domain_inode,
    );
    if b.runtime_instance != owner.token
        || b.runtime_generation != owner.generation
        || b.boot_id != owner.boot
        || b.delivery_id != delivery
        || q.try_get::<&str, _>("task_id")? != b.task_id
        || q.try_get::<&str, _>("delivery_id")? != delivery
        || q.try_get::<&str, _>("target_endpoint_id")? != b.endpoint_id
        || q.try_get::<i64, _>("owner_fence")? != b.owner_fence
    {
        return Err(state::refuse("workflow-association"));
    }
    let session = session(c, &b).await?;
    let raw = sqlx::query("SELECT d.acknowledged_at,p.session_id,p.child_fingerprint FROM deliveries d JOIN delivery_dispositions p USING(delivery_id,task_id,attempt) WHERE d.delivery_id=?")
        .bind(delivery).fetch_one(&mut *c).await?;
    let queue = RowImage::read(
        c,
        writer::text_identity("agent_work_queue", q.try_get("queue_id")?)?,
    )
    .await?;
    let binding = RowImage::read(
        c,
        writer::text_identity("session_owner_bindings", &b.binding_id)?,
    )
    .await?;
    let envelope = envelope(c, &queue, &b).await?;
    let association = Association {
        schema: "workflow-startup-containment-v1".into(),
        queue,
        binding,
        envelope,
        acknowledged_at: raw.try_get("acknowledged_at")?,
        disposition_session: raw.try_get("session_id")?,
        fingerprint: raw.try_get("child_fingerprint")?,
        identity: id,
        session_id: session,
        siblings: Vec::new(),
    };
    association.validate_image(mode)?;
    super::workflow_persisted::lineage(c, &association).await?;
    Ok(Some(association))
}
async fn session(c: &mut SqliteConnection, b: &SessionOwnerBinding) -> state::Result<String> {
    let rows = sqlx::query("SELECT * FROM sessions WHERE endpoint_id=? AND conversation_id=?")
        .bind(&b.endpoint_id)
        .bind(&b.conversation_id)
        .fetch_all(&mut *c)
        .await?;
    let mut matches = Vec::new();
    for row in rows {
        let session: String = row.try_get("session_id")?;
        if SessionOwnerBinding::digest(&session) != b.session_id_digest {
            continue;
        }
        if SessionOwnerBinding::digest(row.try_get::<&str, _>("cwd")?) != b.cwd_digest
            || row.try_get::<&str, _>("backend_id")? != b.backend_id
        {
            return Err(state::refuse("workflow-session"));
        }
        matches.push(session);
    }
    if matches.len() != 1 {
        return Err(state::refuse("workflow-session"));
    }
    Ok(matches.remove(0))
}
async fn envelope(
    c: &mut SqliteConnection,
    q: &RowImage,
    b: &SessionOwnerBinding,
) -> state::Result<RowImage> {
    let rows = sqlx::query("SELECT * FROM workflow_envelopes WHERE task_id=?")
        .bind(&b.task_id)
        .fetch_all(&mut *c)
        .await?;
    if rows.len() != 1 {
        return Err(state::refuse("workflow-envelope"));
    }
    let row = &rows[0];
    for name in [
        "sender_endpoint_id",
        "target_endpoint_id",
        "idempotency_key",
        "body_hash",
    ] {
        if q.text(name)?.as_deref() != Some(row.try_get::<&str, _>(name)?) {
            return Err(state::refuse("workflow-envelope"));
        }
    }
    if row.try_get::<&str, _>("transport")? != "matrix-workflow"
        || row.try_get::<&str, _>("schema")? != "workflow.v1"
    {
        return Err(state::refuse("workflow-envelope"));
    }
    RowImage::read(
        c,
        writer::composite_text_identity(
            "workflow_envelopes",
            &["matrix-workflow", row.try_get("external_event_id")?],
        )?,
    )
    .await
}

pub(super) fn core(core: &mut Core, a: &Association) -> state::Result<()> {
    if core.delivery_id != a.identity.delivery_id
        || core.task_id != a.identity.task_id
        || core.attempt != a.identity.attempt
        || core.endpoint_id != a.identity.endpoint_id
        || a.binding.text("conversation_id")?.as_deref() != Some(core.conversation_id.as_str())
    {
        return Err(state::refuse("workflow-core"));
    }
    core.session_id.clone_from(&a.session_id);
    Ok(())
}
