use super::*;

#[derive(PartialEq, Eq)]
pub(super) struct ReplayFacts {
    pub counts: String,
    pub prompts: usize,
    pub replies: Vec<(String, serde_json::Value)>,
    tasks: Vec<TaskFacts>,
}

pub(super) async fn replay_facts(pool: &sqlx::SqlitePool, server: &MockServer, root: &Path, completed: &[&str]) -> Result<ReplayFacts> {
    let counts = sqlx::query_scalar("SELECT json_array((SELECT count(*) FROM tasks),(SELECT count(*) FROM deliveries),(SELECT coalesce(sum(attempt),0) FROM deliveries))")
        .fetch_one(pool).await?;
    let mut tasks = vec![task_facts(pool, "$task-one").await?];
    for event in completed { tasks.push(task_facts(pool, event).await?); }
    Ok(ReplayFacts { counts, tasks, prompts: prompts(root)?, replies: reply_set(server).await })
}

pub(super) fn pair_identity(root: &Path, server: &str, mode: &str) -> Result<(Vec<u8>, String, Vec<(u64, u64)>)> {
    use std::os::unix::fs::MetadataExt;
    let config = config_for(root, server, mode);
    let mut dirs = Vec::new();
    for name in ["crypto", "sessions", "workspace"] {
        let meta = std::fs::metadata(root.join(name))?;
        dirs.push((meta.dev(), meta.ino()));
    }
    Ok((std::fs::read(root.join("bridge.toml"))?, format!("{:?}", config), dirs))
}

pub(super) async fn final_state(f: &Fixture, original: &TaskFacts) -> Result<()> {
    let pool = crate::storage::connect(f.root.path().join("state.db")).await?;
    let result = async {
        original_preserved(&pool, original).await?;
        let states: (i64, i64, i64, i64) = sqlx::query_as("SELECT (SELECT count(*) FROM runtime_instances WHERE state!='stopped'),(SELECT count(*) FROM execution_leases WHERE state!='released'),(SELECT count(*) FROM workspace_claims),(SELECT count(*) FROM runtime_owner_evidence WHERE is_current=1 AND state='observing' AND barrier_state='closed_joined')")
            .fetch_one(&pool).await?;
        require(states == (0, 0, 0, 2), "final owners/leases/workspaces not clean or two controlled stops missing")?;
        eprintln!("G15 final state: active_owners=0 active_leases=0 workspace_claims=0 closed_joined=2 original=unknown");
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    }.await;
    pool.close().await;
    result
}

pub(super) async fn completed_task(pool: &sqlx::SqlitePool, server: &MockServer, event: &str) -> Result<TaskFacts> {
    let task: String = sqlx::query_scalar("SELECT task_id FROM transport_receipts WHERE transport='matrix' AND external_event_id=? AND state='admitted'")
        .bind(event).fetch_one(pool).await?;
    tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            let state: Option<String> = sqlx::query_scalar("SELECT status FROM task_events WHERE task_id=? ORDER BY seq DESC LIMIT 1")
                .bind(&task).fetch_optional(pool).await?;
            if state.as_deref() == Some("completed") { return Ok::<_, sqlx::Error>(()); }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await.map_err(|_| format!("exact task terminal timeout: {event} task={task}"))??;
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let replies = reply_set(server).await;
            let own: Vec<_> = replies.iter().filter(|(_, v)| v["m.relates_to"]["m.in_reply_to"]["event_id"] == event).collect();
            let sent: Vec<String> = sqlx::query_scalar("SELECT d.stable_txn_id FROM acp_output_sets o JOIN acp_output_delivery_segments d USING(set_id) WHERE o.task_id=? AND o.reply_event_id=? AND o.state IN ('delivered','cleaned') AND o.segment_count=1 AND o.acknowledged_cursor=0 AND d.delivery_index=0")
                .bind(&task).bind(event).fetch_all(pool).await?;
            let pending: i64 = sqlx::query_scalar("SELECT (SELECT count(*) FROM projection_outbox o JOIN task_events e ON e.event_id=o.source_id WHERE e.task_id=? AND o.state NOT IN ('sent','abandoned'))+(SELECT count(*) FROM acp_output_sets WHERE task_id=? AND state NOT IN ('delivered','cleaned'))")
                .bind(&task).bind(&task).fetch_one(pool).await?;
            if own.len() == 1 && own[0].1["body"].as_str().is_some_and(|b| b.contains("Hello, world"))
                && sent.len() == 1 && own[0].0.rsplit('/').next() == Some(sent[0].as_str())
                && pending == 0 { return Ok::<_, sqlx::Error>(()); }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await.map_err(|_| format!("unique successful reply/durable sent timeout: {event} task={task}"))??;
    let facts = task_facts(pool, event).await?;
    require(facts.admission == "terminal" && facts.disposition == "terminal", "completed task admission/delivery must be terminal")?;
    let terminals: i64 = sqlx::query_scalar("SELECT count(*) FROM task_events WHERE task_id=? AND status IN ('completed','failed','timed_out','cancelled')")
        .bind(&task).fetch_one(pool).await?;
    require(terminals == 1, "task must have one terminal event")?;
    eprintln!("G15 completed event={event} task={} delivery={} fence={} terminal=completed successful_reply=1 durable_sent=1", facts.task, facts.delivery, facts.identity.lease_fence);
    Ok(facts)
}

pub(super) fn prompts(root: &Path) -> Result<usize> {
    let audit = std::fs::read_to_string(root.join("g15-prompts"))?;
    require(audit.lines().all(|line| line == "prompt"), "invalid prompt audit marker")?;
    Ok(audit.lines().count())
}

pub(super) async fn original_preserved(pool: &sqlx::SqlitePool, original: &TaskFacts) -> Result<()> {
    let current = task_facts(pool, "$task-one").await?;
    require(current.task == original.task && current.delivery == original.delivery
        && current.ack == original.ack && current.fingerprint == original.fingerprint
        && current.session == original.session && current.events == original.events,
        "original ACK/identity/session/events changed or replayed")?;
    require(current.admission == "recovery_needed" && current.disposition == "outcome_unknown",
        "original unknown outcome must be preserved")
}

pub(super) async fn checkpoint(pool: &sqlx::SqlitePool, expected: &str) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            let value: Option<String> = sqlx::query_scalar("SELECT watermark FROM matrix_recovery_control")
                .fetch_one(pool).await?;
            if value.as_deref() == Some(expected) { return Ok::<_, sqlx::Error>(()); }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await.map_err(|_| format!("committed checkpoint timeout: {expected}"))??;
    Ok(())
}

pub(super) async fn reply_set(server: &MockServer) -> Vec<(String, serde_json::Value)> {
    let mut rows: Vec<_> = replies(server).await.into_iter().filter(|(_, body)| {
        matches!(body["m.relates_to"]["m.in_reply_to"]["event_id"].as_str(),
            Some("$task-one" | "$task-two" | "$task-three"))
    }).collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TaskFacts {
    pub task: String,
    pub delivery: String,
    pub ack: String,
    pub fingerprint: String,
    pub identity: AcpAttemptIdentity,
    pub session: String,
    pub admission: String,
    pub disposition: String,
    pub events: Vec<String>,
    pub outputs: post_prompt::OutputFacts,
}

pub(super) async fn task_facts(pool: &sqlx::SqlitePool, event: &str) -> Result<TaskFacts> {
    let tasks: Vec<String> = sqlx::query_scalar("SELECT task_id FROM transport_receipts WHERE transport='matrix' AND external_event_id=? AND state='admitted'")
        .bind(event).fetch_all(pool).await?;
    require(tasks.len() == 1, "exact event receipt must map to one admitted task")?;
    let rows: Vec<(String, String, String, String, String, String, i64)> = sqlx::query_as("SELECT d.delivery_id,d.acknowledged_at,p.child_fingerprint,p.session_id,a.state,p.state,d.attempt FROM deliveries d JOIN delivery_dispositions p USING(delivery_id) JOIN task_admissions a ON a.task_id=d.task_id WHERE d.task_id=?")
        .bind(&tasks[0]).fetch_all(pool).await?;
    require(rows.len() == 1, "exact task must have exactly one acknowledged delivery")?;
    let (delivery, ack, fingerprint, session, admission, disposition, attempt) = rows[0].clone();
    let identity: AcpAttemptIdentity = serde_json::from_str(&fingerprint)?;
    require(identity.validate() && identity.task_id == tasks[0] && identity.delivery_id == delivery
        && identity.attempt == attempt, "typed ACK identity must bind receipt task/delivery/attempt")?;
    let events = sqlx::query_scalar("SELECT json_array(event_id,seq,status,timestamp,payload) FROM task_events WHERE task_id=? ORDER BY seq")
        .bind(&tasks[0]).fetch_all(pool).await?;
    let outputs = if event == "$task-one" { post_prompt::output_facts(pool, &tasks[0]).await? }
        else { post_prompt::OutputFacts::default() };
    Ok(TaskFacts { task: tasks[0].clone(), delivery, ack, fingerprint, identity,
        session, admission, disposition, events, outputs })
}
