//! Reuse G4's loopback fixture; workflow inputs use their actual durable keys.
use super::*;
use sqlx::Row;
pub(super) const ORIGINAL: &str = "018f0000-0000-7000-8000-000000000001";
pub(super) const SECOND: &str = "018f0000-0000-7000-8000-000000000002";
pub(super) const THIRD: &str = "018f0000-0000-7000-8000-000000000003";

pub(super) fn workflow_config(root: &Path, server: &str) -> Config {
    let mut config = config_at(root, server);
    let backend = mock_backend().display().to_string();
    config.agents.get_mut("worker").unwrap().command = Some(backend);
    let coordinator = config.agents["worker"].clone();
    config.agents.insert("coordinator".into(), coordinator);
    config
        .agents
        .get_mut("worker")
        .unwrap()
        .args
        .push(root.join("c1-prompts").display().to_string());
    config.transports.matrix.workflow_principals = vec![crate::config::WorkflowPrincipalConfig {
        user_id: "@user:example.test".into(),
        agent_id: "coordinator".into(),
        role: crate::models::WorkflowRole::Coordinator,
    }];
    config
}
pub(super) async fn start_workflow(
    root: &Path,
    server: &str,
    capture: &crate::test_diagnostics::Capture,
) -> Result<AppRuntime> {
    let result = Box::pin(
        AppRuntime::start_with_config_and_a2a_faults(
            root.join("bridge.toml"),
            workflow_config(root, server),
            Arc::new(crate::a2a::NoFault),
        )
        .with_subscriber(capture.subscriber()),
    )
    .await;
    eprintln!(
        "C1 startup result={}\n{}",
        if result.is_ok() { "Ok" } else { "Err" },
        capture.output()
    );
    Ok(result?)
}
pub(super) fn workflow_event(task: &str, label: &str) -> serde_json::Value {
    let envelope = crate::models::WorkflowEnvelope {
        schema: "workflow.v1".into(),
        kind: crate::models::WorkflowKind::Dispatch,
        message_id: format!("c1-{label}"),
        from: crate::bus::derive_endpoint_id("coordinator"),
        to: crate::bus::derive_endpoint_id("worker"),
        task_id: task.parse().unwrap(),
        correlation_id: "c1-same-session".into(),
        idempotency_key: format!("c1-key-{label}"),
        state: None,
        body: format!("complete task {label}"),
        mention: None,
    };
    event(
        &format!("$c1-{label}"),
        &serde_json::to_string(&envelope).unwrap(),
    )
}
pub(super) fn prompt_count(root: &Path) -> usize {
    std::fs::read_to_string(root.join("c1-prompts"))
        .unwrap_or_default()
        .lines()
        .count()
}
pub(super) async fn completed_workflow(
    pool: &sqlx::SqlitePool,
    server: &MockServer,
    task: &str,
    label: &str,
) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(65),async {
        loop {
            let count: i64=sqlx::query_scalar("SELECT count(*) FROM task_events e JOIN task_admissions a USING(task_id) JOIN agent_work_queue q USING(task_id) WHERE e.task_id=? AND e.status='completed' AND a.state='terminal' AND q.state='completed'").bind(task).fetch_one(pool).await?;
            let replies=replies(server).await;
            let n=replies.iter().filter(|(_,v)| v["m.relates_to"]["m.in_reply_to"]["event_id"]==format!("$c1-{label}") && v["body"].as_str().is_some_and(|s| s.contains("Hello, world"))).count();
            let pending: i64=sqlx::query_scalar("SELECT (SELECT count(*) FROM acp_output_sets WHERE task_id=? AND state!='cleaned')+(SELECT count(*) FROM workspace_claims WHERE task_id=?)+(SELECT count(*) FROM projection_outbox WHERE source_kind='task_event' AND source_id IN (SELECT event_id FROM task_events WHERE task_id=?) AND state IN ('pending','sending'))")
                .bind(task).bind(task).bind(task).fetch_one(pool).await?;
            if count==1 && n==1 && pending==0 { return Ok(()); }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await.map_err(|_| "workflow completion timeout")?
}
pub(super) async fn snapshot(pool: &sqlx::SqlitePool) -> Vec<String> {
    use crate::storage::recovery_eligibility::{inventory, writer};
    let mut c = pool.begin().await.unwrap();
    let identities = inventory::identities(&mut c).await.unwrap();
    let mut rows = Vec::new();
    for id in identities {
        if matches!(
            id.table.as_str(),
            "tasks"
                | "task_admissions"
                | "task_events"
                | "deliveries"
                | "delivery_dispositions"
                | "workflow_envelopes"
                | "agent_work_queue"
                | "session_owner_bindings"
                | "continuation_response_receipts"
                | "projection_outbox"
                | "acp_output_sets"
                | "acp_output_segments"
        ) {
            rows.push(format!(
                "{}:{}:{:?}",
                id.table,
                id.key,
                inventory::values(&mut c, &id).await.unwrap()
            ));
        }
    }
    let _ = writer::text_identity("tasks", ORIGINAL).unwrap();
    c.rollback().await.unwrap();
    rows
}

/// Diagnose the actual released-slot consumers within one stable transaction.
pub(super) async fn slot_readback(runtime: &AppRuntime, pool: &sqlx::SqlitePool) -> Result<()> {
    use crate::storage::{
        recovery_eligibility::writer, session_binding_history as history,
        session_owner_binding::SessionOwnerBinding,
    };
    let scope = runtime.test_recovery_scope();
    let mut tx = writer::begin(pool, Some(&scope)).await?;
    let bindings = sqlx::query("SELECT * FROM session_owner_bindings ORDER BY owner_fence")
        .fetch_all(&mut *tx)
        .await?;
    for row in bindings {
        let binding = SessionOwnerBinding::from_row(&row)?;
        history::released_slot(&mut tx, Some(&scope), &binding.resource_key).await?;
        let id = writer::text_identity("execution_leases", &binding.resource_key)?;
        writer::require(&mut tx, Some(&scope), &id).await?;
        if binding.task_id == SECOND {
            history::settled_binding_history(&mut tx, &binding, Some(&scope)).await?;
            deletion_refusals(&mut tx, &scope, &binding.resource_key).await?;
        }
        eprintln!(
            "C1 released-slot authenticated task={} fence={}",
            binding.task_id, binding.owner_fence
        );
    }
    tx.rollback().await?;
    Ok(())
}

async fn deletion_refusals(
    c: &mut sqlx::SqliteConnection,
    scope: &crate::storage::recovery_eligibility::RecoveryScope,
    resource: &str,
) -> Result<()> {
    use crate::storage::session_binding_history::released_slot;
    let before = all_rows(c).await;
    for (sql, reason) in [
        (
            "UPDATE offline_recovery_workspace_deletions SET receipt_digest=printf('%064d',0) WHERE task_id='018f0000-0000-7000-8000-000000000002'",
            "offline-recovery-deletion-update",
        ),
        (
            "DELETE FROM offline_recovery_workspace_deletions WHERE task_id='018f0000-0000-7000-8000-000000000002'",
            "offline-recovery-deletion-delete",
        ),
    ] {
        let result = sqlx::query(sql).execute(&mut *c).await;
        require(
            result
                .as_ref()
                .is_err_and(|e| e.to_string().contains(reason)),
            "immutable deletion receipt guard required",
        )?;
        require(
            all_rows(c).await == before,
            "receipt rejection changed rows",
        )?;
    }
    released_slot(c, Some(scope), resource).await?;
    eprintln!(
        "C1 settled deletion: immutable receipt update/delete refused with zero writes; exact receipt accepted"
    );
    Ok(())
}

pub(super) fn spool_files(root: &Path) -> std::collections::BTreeMap<std::path::PathBuf, Vec<u8>> {
    fn collect(path: &Path, out: &mut std::collections::BTreeMap<std::path::PathBuf, Vec<u8>>) {
        if !path.exists() {
            return;
        }
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            assert!(!entry.file_type().unwrap().is_symlink());
            if entry.file_type().unwrap().is_dir() {
                collect(&entry.path(), out);
            } else {
                out.insert(entry.path(), std::fs::read(entry.path()).unwrap());
            }
        }
    }
    let mut files = std::collections::BTreeMap::new();
    collect(&root.join("acp-output-spool-v1"), &mut files);
    files
}

pub(super) async fn all_rows(c: &mut sqlx::SqliteConnection) -> Vec<String> {
    let tables: Vec<String> = sqlx::query_scalar("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name").fetch_all(&mut *c).await.unwrap();
    let mut result = Vec::new();
    for table in tables {
        let cols = sqlx::query(sqlx::AssertSqlSafe(format!(
            "PRAGMA table_info(\"{table}\")"
        )))
        .fetch_all(&mut *c)
        .await
        .unwrap();
        let names = cols
            .iter()
            .map(|r| format!("quote(\"{}\")", r.get::<String, _>("name")))
            .collect::<Vec<_>>()
            .join(",");
        let values: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT json_array({names}) FROM \"{table}\" ORDER BY 1"
        )))
        .fetch_all(&mut *c)
        .await
        .unwrap();
        result.push(format!("{table}:{values:?}"));
    }
    result
}

pub(super) async fn old_owner_refusals(
    pool: &sqlx::SqlitePool,
    scope: &crate::storage::recovery_eligibility::RecoveryScope,
    s: &crate::native_succession::state::State,
) {
    use crate::{
        bus::{QueueLeaseContext, WorkflowQueueIdentity},
        runtime::{
            ExecutionResourceKey, Lease, ReleaseDisposition, SqliteRuntimeStore, WorkspaceId,
        },
    };
    let inputs = s.post_ack.as_ref().unwrap();
    let w = inputs.workflow.as_ref().unwrap();
    let id = &w.identity;
    let mut c = pool.acquire().await.unwrap();
    let row = sqlx::query("SELECT * FROM session_owner_bindings WHERE task_id=?")
        .bind(&id.task_id)
        .fetch_one(&mut *c)
        .await
        .unwrap();
    let binding =
        crate::storage::session_owner_binding::SessionOwnerBinding::from_row(&row).unwrap();
    let before = all_rows(&mut c).await;
    drop(c);
    let now = chrono::Utc::now();
    let context = QueueLeaseContext {
        binding: Arc::new(std::sync::OnceLock::from((binding, w.session_id.clone()))),
        resource_key: id.resource_key.clone(),
        lease_owner: id.lease_owner.clone(),
        runtime_instance: id.runtime_instance.clone(),
        runtime_generation: id.runtime_generation,
        identity: WorkflowQueueIdentity {
            task_id: id.task_id.parse().unwrap(),
            delivery_id: id.delivery_id.parse().unwrap(),
            attempt: id.attempt.try_into().unwrap(),
            queue_id: w.queue_id().unwrap(),
            queue_revision: w.queue.integer("revision").unwrap(),
        },
        owner_fence: id.lease_fence,
        expires_at: (now + chrono::Duration::minutes(1)).to_rfc3339(),
    };
    let resource = ExecutionResourceKey::new(
        id.endpoint_id.parse().unwrap(),
        WorkspaceId::from_canonical_path(&inputs.workspaces[0].canonical_path).unwrap(),
    );
    assert_eq!(resource.to_string(), id.resource_key);
    let lease = Lease {
        resource,
        task_id: id.task_id.parse().unwrap(),
        owner: id.lease_owner.parse().unwrap(),
        fence: id.lease_fence.try_into().unwrap(),
        expires_at: now + chrono::Duration::minutes(1),
    };
    let store =
        SqliteRuntimeStore::new_scoped(pool.clone(), Some(scope.clone())).with_queue(Some(context));
    assert!(
        store
            .renew(&lease, now, Duration::from_secs(30))
            .await
            .is_err()
    );
    for disposition in [
        ReleaseDisposition::Released,
        ReleaseDisposition::RecoveryNeeded,
    ] {
        assert!(store.release(&lease, disposition, now).await.is_err());
    }
    let mut c = pool.acquire().await.unwrap();
    assert_eq!(all_rows(&mut c).await, before);
    eprintln!(
        "C1 old owner: actual renew/release/cancellation recovery refused with zero durable writes"
    );
}

/// Produce the authenticated post-ACK unknown image through the live scoped writer.
pub(super) async fn mark_post_unknown(runtime: &AppRuntime, pool: &sqlx::SqlitePool) -> Result<()> {
    use crate::{
        bus::{QueueLeaseContext, WorkflowQueueIdentity},
        storage::{ReliabilityStore, session_owner_binding::SessionOwnerBinding},
    };
    let row=sqlx::query("SELECT b.*,q.queue_id,q.revision AS queue_revision,q.runtime_owner FROM session_owner_bindings b JOIN agent_work_queue q USING(task_id,delivery_id) WHERE b.task_id=?")
        .bind(ORIGINAL).fetch_one(pool).await?;
    let binding = SessionOwnerBinding::from_row(&row)?;
    let session: String = sqlx::query_scalar(
        "SELECT session_id FROM sessions WHERE endpoint_id=? AND conversation_id=?",
    )
    .bind(&binding.endpoint_id)
    .bind(&binding.conversation_id)
    .fetch_one(pool)
    .await?;
    let context = QueueLeaseContext {
        binding: Arc::new(std::sync::OnceLock::from((
            binding.clone(),
            session.clone(),
        ))),
        resource_key: binding.resource_key.clone(),
        lease_owner: row.try_get("runtime_owner")?,
        runtime_instance: binding.runtime_instance.clone(),
        runtime_generation: binding.runtime_generation,
        identity: WorkflowQueueIdentity {
            task_id: binding.task_id.parse()?,
            delivery_id: binding.delivery_id.parse()?,
            attempt: binding.attempt.try_into()?,
            queue_id: row.try_get("queue_id")?,
            queue_revision: row.try_get("queue_revision")?,
        },
        owner_fence: binding.owner_fence,
        expires_at: chrono::Utc::now().to_rfc3339(),
    };
    let outcome = ReliabilityStore::with_recovery(pool.clone(), runtime.test_recovery_scope())
        .mark_workflow_recovery(
            &context,
            &session,
            &binding,
            &chrono::Utc::now().to_rfc3339(),
        )
        .await?;
    require(
        outcome == crate::storage::BindingCommit::UnknownRecorded,
        "post-ACK uncertainty must be durable",
    )?;
    let actual: (String, i64) = sqlx::query_as(
        "SELECT state,binding_revision FROM session_owner_bindings WHERE binding_id=?",
    )
    .bind(&binding.binding_id)
    .fetch_one(pool)
    .await?;
    require(
        actual == ("unknown".into(), 2),
        "post-ACK uncertainty keeps revision2 and raw ACK",
    )?;
    eprintln!(
        "C1 scoped uncertainty writer: committed ACK -> unknown revision2; no authentication data rewritten by fixture"
    );
    Ok(())
}
