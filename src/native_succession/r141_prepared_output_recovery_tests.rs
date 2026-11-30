//! G16-R1: existing real-child fixture plus bounded output lifecycle controls.
use super::*;
use crate::storage::recovery_eligibility::{EffectDomain, RecoveryScope, writer};
use crate::acp::{output::DurableOutputSpool, output_policy::DurableOutputPolicy};

async fn phase_facts(pool: &sqlx::SqlitePool) -> Result<Vec<String>> {
    let original = task_facts(pool, "$task-one").await?;
    let quota: (i64, i64, i64) = sqlx::query_as("SELECT reserved_bytes,landed_bytes,revision FROM acp_output_quota").fetch_one(pool).await?;
    let lineage: Vec<String> = sqlx::query_scalar("SELECT json_array(table_name,canonical_pk,original_revision,original_digest,parent_relations,disposition,evidence_digest,context_generation,matrix_operation_id) FROM offline_recovery_rows ORDER BY table_name,canonical_pk").fetch_all(pool).await?;
    Ok(vec![format!("{original:?}"), format!("{quota:?}"), format!("{lineage:?}")])
}

#[allow(clippy::too_many_arguments)]
async fn finish_controls(
    pool: &sqlx::SqlitePool, spool: &DurableOutputSpool,
    state: &crate::native_succession::state::State, proof: &crate::native_succession::process::Exclusion,
    validate: &impl Fn() -> std::result::Result<(), sqlx::Error>, root: &Path, set: &str, retry: bool,
) -> Result<()> {
    let before = phase_facts(pool).await?;
    sqlx::query("CREATE TRIGGER r141_output_finish_fault AFTER UPDATE OF state ON acp_output_segments WHEN NEW.state='cleaned' BEGIN SELECT RAISE(ABORT,'r141-finish-late-fault'); END").execute(pool).await?;
    let result = spool.recover_native(state, proof, validate).await;
    sqlx::query("DROP TRIGGER r141_output_finish_fault").execute(pool).await?;
    require(result.is_err(), "late finish fault required")?;
    require(phase_facts(pool).await? == before, "finish phase must roll back quota/segments/lineage")?;
    require(!root.join("acp-output-spool-v1/sets").join(set).exists(), "file removal must precede finish failure")?;
    eprintln!("G16-R1 finish late fault: files removed, abandoned/landed and quota/lineage exactly retained");
    if retry {
        spool.recover_native(state, proof, validate).await?;
        let finished = phase_facts(pool).await?;
        spool.recover_native(state, proof, validate).await?;
        require(phase_facts(pool).await? == finished, "finished retry must perform zero writes")?;
        eprintln!("G16-R1 missing-file resume and finished retry: zero row/quota/lineage changes");
    }
    Ok(())
}

async fn refusal_controls(
    pool: &sqlx::SqlitePool, store: &crate::storage::OutputSpoolStore,
    state: &crate::native_succession::state::State, proof: &crate::native_succession::process::Exclusion,
    set: &str, validate: &impl Fn() -> std::result::Result<(), sqlx::Error>,
) -> Result<()> {
    let before = phase_facts(pool).await?;
    let mut wrong = proof.clone();
    wrong.boot = None;
    require(store.native_abandon(state, &wrong, set, validate).await.is_err(), "missing boot refuses")?;
    wrong = proof.clone(); wrong.post_ack = None;
    require(store.native_abandon(state, &wrong, set, validate).await.is_err(), "missing binding refuses")?;
    let mut drift = state.clone(); drift.revision += 1;
    require(store.native_abandon(&drift, proof, set, validate).await.is_err(), "context drift refuses")?;
    require(store.native_abandon(state, proof, "foreign-set", validate).await.is_err(), "foreign set refuses")?;
    sqlx::query("CREATE TRIGGER r141_output_lineage_fault AFTER UPDATE OF state ON acp_output_sets BEGIN UPDATE offline_recovery_rows SET original_digest='corrupt' WHERE table_name='acp_output_segments'; END").execute(pool).await?;
    let rejected = store.native_abandon(state, proof, set, validate).await;
    sqlx::query("DROP TRIGGER r141_output_lineage_fault").execute(pool).await?;
    require(rejected.is_err(), "late classification drift must roll back abandonment")?;
    require(phase_facts(pool).await? == before, "authority/classification failure changed rows or quota")?;
    eprintln!("G16-R1 proof/context/foreign refusals and late abandonment lineage fault: complete facts/quota rollback");
    Ok(())
}

pub(crate) async fn before(pool: &sqlx::SqlitePool, root: &Path, config: &Config, retry: bool) -> Result<()> {
    let mut c = pool.acquire().await?;
    let expected = crate::native_succession::state::read(&mut c).await?.ok_or("State missing")?;
    drop(c);
    let path = root.join("bridge.toml");
    let _maintenance = crate::offline_production_migration::acquire_runtime_lock(&root.join("state.db"))?;
    let guard = crate::runtime_admission::Guard::acquire(&root.join("state.db"), &path, "reconcile")?;
    let mut proof = crate::native_succession::process::capture(&expected.owner, config, &path)?;
    proof.bind_post_ack(&expected.post_ack.as_ref().unwrap().attempt.identity)?;
    let validate = || {
        guard.revalidate().map_err(|_| crate::native_succession::state::refuse("test-guard"))?;
        proof.revalidate(config, &path)
    };
    let policy = DurableOutputPolicy::derive(&root.join("state.db"), 4096)?;
    let context = crate::storage::recovery_eligibility::readback_nonadmin(pool, true).await?;
    let store = crate::storage::OutputSpoolStore::new_scoped(pool.clone(), policy.process_quota_bytes,
        Some(RecoveryScope::new(context, EffectDomain::Local, None)))?;
    let rows = store.native_outputs(&expected).await?;
    require(rows.len() == 1 && rows[0].state == "prepared", "exact prepared fixture required")?;
    let spool = DurableOutputSpool::new(policy, store.clone());
    refusal_controls(pool, &store, &expected, &proof, &rows[0].set_id, &validate).await?;
    let original = task_facts(pool, "$task-one").await?;
    for fault in ["task", "delivery", "owner", "fence"] {
        let mut wrong = expected.clone();
        let id = &mut wrong.post_ack.as_mut().unwrap().attempt.identity;
        match fault { "task" => id.task_id.push_str("-foreign"), "delivery" => id.delivery_id.push_str("-foreign"),
            "owner" => id.runtime_instance.push_str("-foreign"), _ => id.lease_fence += 1 }
        require(spool.recover_native(&wrong, &proof, &validate).await.is_err(), "mismatched input must refuse")?;
        require(task_facts(pool, "$task-one").await? == original, "refusal must preserve all task/output facts")?;
    }
    for segment in &rows[0].segments {
        require(root.join("acp-output-spool-v1/sets").join(&rows[0].set_id).join(&segment.relative_name).exists(), "refusal must not delete output")?;
    }
    eprintln!("G16-R1 task/delivery/owner/fence mismatch refusals: zero writes/cleanup; prepared files retained");
    let calls = std::cell::Cell::new(0);
    let interrupted = spool.recover_native(&expected, &proof, || {
        validate()?;
        calls.set(calls.get() + 1);
        if calls.get() == 6 { Err(sqlx::Error::Protocol("test interruption after durable abandon".into())) } else { Ok(()) }
    }).await;
    eprintln!("G16-R1 interruption probe callbacks={} result={interrupted:?}", calls.get());
    require(interrupted.is_err() && calls.get() == 6, "interrupt after durable abandon before file cleanup")?;
    let phases: (String,String) = sqlx::query_as("SELECT o.state,s.state FROM acp_output_sets o JOIN acp_output_segments s USING(set_id) WHERE o.task_id=?")
        .bind(&original.task).fetch_one(pool).await?;
    require(phases == ("abandoned".into(),"landed".into()), "interruption must preserve durable phase")?;
    require(root.join("acp-output-spool-v1/sets").join(&rows[0].set_id).join("segment-0.bin").exists(), "interrupted cleanup keeps file")?;
    eprintln!("G16-R1 interrupted after durable abandon: abandoned/landed and file retained; actual next startup must resume");
    finish_controls(pool, &spool, &expected, &proof, &validate, root, &rows[0].set_id, retry).await?;
    Ok(())
}

pub(crate) async fn complete(f: &Fixture, runtime: AppRuntime, original: TaskFacts) -> Result<()> {
    let shutdown = runtime.shutdown().await;
    eprintln!("G16-R1 focused runtime shutdown={shutdown:?}");
    let pool = crate::storage::connect(f.root.path().join("state.db")).await?;
    let result = after(&pool, f.root.path(), &original).await;
    if let Err(error) = &result { eprintln!("G16-R1 focused failure: {error}"); diagnostics(&pool).await; }
    pool.close().await;
    drop(pool);
    result?;
    shutdown?;
    Ok(())
}

async fn after(pool: &sqlx::SqlitePool, root: &Path, original: &TaskFacts) -> Result<()> {
    original_preserved(pool, original).await?;
    post_prompt::recovered_output(pool, root, original, "finalize").await?;
    let quota: (i64,i64) = sqlx::query_as("SELECT reserved_bytes,landed_bytes FROM acp_output_quota").fetch_one(pool).await?;
    require(quota == (0,0), "abandonment must release exact quota")?;
    let context = crate::storage::recovery_eligibility::readback_nonadmin(pool, true).await?;
    let scope = RecoveryScope::new(context, EffectDomain::Local, None);
    let (mut tx, contained) = writer::begin_contained_read(pool, Some(&scope)).await?;
    let contained = contained.ok_or("authenticated containment missing")?;
    require(crate::storage::owner_restart::guards::work_clear_contained(&mut tx, &contained).await?, "cleaned abandonment must clear")?;
    for query in [
        "UPDATE acp_output_sets SET state='prepared' WHERE reply_event_id='$task-one'",
        "UPDATE acp_output_segments SET state='landed'",
        "UPDATE acp_output_delivery_segments SET byte_end=byte_end+1",
        "UPDATE offline_recovery_rows SET original_digest='corrupt' WHERE table_name='acp_output_sets'",
        "UPDATE task_admissions SET runtime_instance=(SELECT instance_token FROM runtime_instances WHERE instance_token!=task_admissions.runtime_instance LIMIT 1) WHERE reply_event_id='$task-one'",
    ] {
        sqlx::query("SAVEPOINT invalid_output").execute(&mut *tx).await?;
        sqlx::query(query).execute(&mut *tx).await?;
        let result = crate::storage::owner_restart::guards::work_clear_contained(&mut tx, &contained).await;
        require(!matches!(result, Ok(true)), "corrupt/foreign output must remain blocked")?;
        sqlx::query("ROLLBACK TO invalid_output").execute(&mut *tx).await?;
        sqlx::query("RELEASE invalid_output").execute(&mut *tx).await?;
    }
    tx.rollback().await?;
    eprintln!("G16-R1 actual recovery: abandoned/cleaned, quota=0/0; prepared/landed/coverage/classification/foreign refusals retained");
    Ok(())
}

#[tokio::test]
async fn r141_g16r1_completed_prepared_still_activates() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_path_buf();
    let pool = crate::storage::connect(path.join("state.db")).await.unwrap();
    crate::storage::migrate(&pool).await.unwrap();
    sqlx::query("INSERT INTO conversations(conversation_id,participants_json) VALUES('conversation','[]')").execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO tasks(task_id,root_task_id,from_agent,to_agent,conversation_id,text,priority,depth,hops,version) VALUES('task','task','from','to','conversation','text',1,0,0,0)").execute(&pool).await.unwrap();
    let policy = DurableOutputPolicy::derive(&path.join("state.db"), 4096).unwrap();
    let store = crate::storage::OutputSpoolStore::new(pool.clone(), policy.process_quota_bytes).unwrap();
    store.create_set(&crate::storage::OutputSetInput { set_id:"completed-output",task_id:"task",attempt:1,turn:1,runtime_fence:"f",room_id:"!room:example.test",thread_root:None,reply_event_id:None,now:"n" }).await.unwrap();
    let spool = DurableOutputSpool::new(policy, store);
    spool.publish("completed-output", "owner", b"Hello, world", "n").await.unwrap();
    let payload = serde_json::to_string(&crate::models::TaskEventPayload::Completed { output:"Hello, world".into() }).unwrap();
    sqlx::query("INSERT INTO task_events(event_id,task_id,seq,status,timestamp,payload) VALUES('completed','task',1,'completed','n',?)").bind(payload).execute(&pool).await.unwrap();
    assert_eq!(spool.recover_assembling("successor").await.unwrap(),1);
    let state: String = sqlx::query_scalar("SELECT state FROM acp_output_sets").fetch_one(&pool).await.unwrap();
    assert_eq!(state,"sealed");
    assert!(path.join("acp-output-spool-v1/sets/completed-output/segment-0.bin").exists());
    assert_eq!(spool.recover_assembling("successor").await.unwrap(),0);
    pool.close().await;
    drop(spool); drop(pool); drop(root);
    assert!(!path.exists());
    eprintln!("G16-R1 completed activation: sealed, content retained, retry0; pool/root cleaned");
}
