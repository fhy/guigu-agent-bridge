//! Read-only evidence for the real post-prompt failure window.
use super::*;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct OutputFacts {
    pub sets: Vec<String>,
    pub segments: Vec<String>,
    pub deliveries: Vec<String>,
    pub classification: Vec<String>,
    pub abandonments: Vec<String>,
}

pub(crate) async fn output_facts(pool: &sqlx::SqlitePool, task: &str) -> Result<OutputFacts> {
    let mut tx = pool.begin().await?;
    let sets = sqlx::query_scalar("SELECT json_array(set_id,task_id,attempt,turn,runtime_fence,room_id,thread_root,reply_event_id,render_version,total_bytes,total_hash,segment_count,acknowledged_cursor,state,claim_owner,claim_revision,attempt_count,failure_class,created_at,updated_at) FROM acp_output_sets WHERE task_id=? ORDER BY set_id")
        .bind(task).fetch_all(&mut *tx).await?;
    let segments = sqlx::query_scalar("SELECT json_array(set_id,segment_index,byte_start,byte_end,byte_length,content_hash,relative_name,stable_txn_id,state,reservation_owner,revision,created_at,updated_at) FROM acp_output_segments WHERE set_id IN (SELECT set_id FROM acp_output_sets WHERE task_id=?) ORDER BY set_id,segment_index")
        .bind(task).fetch_all(&mut *tx).await?;
    let deliveries = sqlx::query_scalar("SELECT json_array(set_id,delivery_index,spool_index,byte_start,byte_end,content_hash,stable_txn_id) FROM acp_output_delivery_segments WHERE set_id IN (SELECT set_id FROM acp_output_sets WHERE task_id=?) ORDER BY set_id,delivery_index")
        .bind(task).fetch_all(&mut *tx).await?;
    let classification = sqlx::query_scalar("SELECT json_array(r.table_name,r.canonical_pk,r.disposition,r.original_revision,r.original_digest,r.parent_relations) FROM offline_recovery_rows r WHERE (r.table_name='acp_output_sets' AND r.canonical_pk IN (SELECT json_array('text:'||hex(set_id)) FROM acp_output_sets WHERE task_id=?)) OR (r.table_name IN ('acp_output_segments','acp_output_delivery_segments') AND json_extract(r.canonical_pk,'$[0]') IN (SELECT 'text:'||hex(set_id) FROM acp_output_sets WHERE task_id=?)) ORDER BY r.table_name,r.canonical_pk")
        .bind(task).bind(task).fetch_all(&mut *tx).await?;
    let abandonments = sqlx::query_scalar("SELECT json_array(decision_id,task_id,delivery_id,resource_key,owner_token,fence,before_task_version,before_admission_revision,before_continuation_revision,before_generation,post_continuation_revision,disposition,reason,policy_ref,authorization_ref,not_replayed,created_at,session_id_digest,before_state_digest,post_state_digest,abandonment_kind,termination_proven) FROM historical_unknown_abandonments WHERE task_id=? ORDER BY decision_id")
        .bind(task).fetch_all(&mut *tx).await?;
    tx.rollback().await?;
    Ok(OutputFacts { sets, segments, deliveries, classification, abandonments })
}

pub(crate) async fn observed_fault(pool: &sqlx::SqlitePool, root: &Path, capture: &crate::test_diagnostics::Capture) -> Result<()> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    loop {
        let prepared: i64 = sqlx::query_scalar("SELECT count(*) FROM acp_output_sets o JOIN transport_receipts r ON r.task_id=o.task_id WHERE r.external_event_id='$task-one' AND r.transport='matrix' AND o.state='prepared'")
            .fetch_one(pool).await?;
        if prepared == 1 {
            let original = task_facts(pool, "$task-one").await?;
            let log = capture.output();
            let fault = log.lines().find(|line| line.contains(&original.task)
                && line.contains("event-write") && line.contains("required worker stopped"));
            let unfinished: i64 = sqlx::query_scalar("SELECT count(*) FROM task_continuations WHERE task_id=? AND state!='terminal'")
                .bind(&original.task).fetch_one(pool).await?;
            let terminals: i64 = sqlx::query_scalar("SELECT count(*) FROM task_events WHERE task_id=? AND status IN ('completed','failed','cancelled','timed_out')")
                .bind(&original.task).fetch_one(pool).await?;
            if let Some(fault) = fault {
                require(prompts(root)? == 1 && !original.ack.is_empty() && !original.session.is_empty(), "post-prompt fault needs exactly one prompt and typed durable ACK/session")?;
                require(original.admission == "running" && unfinished == 1 && terminals == 0, "failed terminal write must leave running unfinished original without terminal")?;
                require(original.outputs.sets.len() == 1 && !original.outputs.segments.is_empty() && !original.outputs.classification.is_empty(), "prepared output and actual canonical classification required")?;
                eprintln!("G16 observed exact post-prompt SQL fault: {fault}\nG16 prompt=1 prepared=1 unfinished=1 terminal=0 original={original:?}");
                return Ok(());
            }
        }
        if tokio::time::Instant::now() >= deadline {
            eprintln!("G16 observed-fault deadline prepared={prepared}\n{}", capture.output());
            return Err("post-prompt prepared output/correlated event-write failure deadline".into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

pub(super) async fn recovered_output(pool: &sqlx::SqlitePool, root: &Path, original: &TaskFacts, mode: &str) -> Result<()> {
    if mode != "finalize" { return Ok(()); }
    let current = output_facts(pool, &original.task).await?;
    eprintln!("G16 recovered original output={current:?}");
    require(!original.outputs.sets.is_empty() && current.sets.len() == original.outputs.sets.len(), "prepared original output must not disappear")?;
    if current != original.outputs {
        let unfinished: i64 = sqlx::query_scalar("SELECT (SELECT count(*) FROM acp_output_sets WHERE task_id=? AND state!='abandoned')+(SELECT count(*) FROM acp_output_segments WHERE set_id IN (SELECT set_id FROM acp_output_sets WHERE task_id=?) AND state!='cleaned')")
            .bind(&original.task).bind(&original.task).fetch_one(pool).await?;
        require(unfinished == 0, "output changes require durable abandoned set and finished segment cleanup")?;
        for row in &original.outputs.segments {
            let row: serde_json::Value = serde_json::from_str(row)?;
            let path = root.join("acp-output-spool-v1/sets").join(row[0].as_str().ok_or("set ID missing")?)
                .join(row[6].as_str().ok_or("segment filename missing")?);
            require(!path.exists(), "abandoned output file cleanup must finish")?;
        }
    }
    Ok(())
}
