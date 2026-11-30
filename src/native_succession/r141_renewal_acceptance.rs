//! G17 uses the existing child/loopback runner and actual scoped lease renewal.
use super::*;

pub(in super::super) async fn child(
    runtime: AppRuntime,
    pool: sqlx::SqlitePool,
    root: &Path,
    capture: &crate::test_diagnostics::Capture,
    mode: &str,
) -> ! {
    let sql = match mode {
        "renew-setup" => "CREATE TRIGGER r141_block_renewal BEFORE UPDATE OF expires_at ON execution_leases WHEN OLD.state='active' AND NEW.state='active' AND EXISTS(SELECT 1 FROM deliveries WHERE task_id=OLD.task_id AND acknowledged_at IS NOT NULL) AND NOT EXISTS(SELECT 1 FROM task_continuations WHERE task_id=OLD.task_id) BEGIN SELECT RAISE(ABORT,'r141-test-renewal'); END",
        "renew-execution" => "CREATE TRIGGER r141_block_renewal BEFORE UPDATE OF expires_at ON execution_leases WHEN OLD.state='active' AND NEW.state='active' AND EXISTS(SELECT 1 FROM task_continuations WHERE task_id=OLD.task_id AND state='in_flight') BEGIN SELECT RAISE(ABORT,'r141-test-renewal'); END",
        _ => panic!("unsupported renewal window"),
    };
    sqlx::query(sql).execute(&pool).await.unwrap();
    std::fs::write(root.join("r141-child-ready"), format!("pid={}\n", std::process::id())).unwrap();
    let stage = if mode == "renew-setup" { "delivery-lease" } else { "execution-renewal" };
    let observed = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let ack: i64 = sqlx::query_scalar("SELECT count(*) FROM deliveries WHERE acknowledged_at IS NOT NULL")
                .fetch_one(&pool).await.unwrap();
            let first = capture.output().lines().any(|line| {
                line.contains(&format!("stage=\"{stage}\"")) && line.contains("category=\"storage\"")
            });
            if ack == 1 && first { break; }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await;
    // Only fixed fields are exported; the capture can include unrelated SDK secrets.
    eprintln!("G17 first-cause stage={stage} operation=renew category=storage observed={}", observed.is_ok());
    let shutdown = runtime.shutdown().await;
    eprintln!("G17 child shutdown_ok={}", shutdown.is_ok());
    let pool = crate::storage::connect(root.join("state.db")).await;
    let valid = async {
        observed.map_err(|_| "actual renewal failure not observed")?;
        let pool = pool.as_ref().map_err(|error| format!("readback connection: {error}"))?;
        let original = task_facts(pool, "$task-one").await?;
        let count = prompts(root)?;
        eprintln!("G17 child readback window: mode={mode} prompts={count} expected={} admission={} disposition={}",
            usize::from(mode == "renew-execution"), original.admission, original.disposition);
        require(count == usize::from(mode == "renew-execution"), "renewal must occur in exact prompt window")?;
        let excluded: (i64, i64) = sqlx::query_as("SELECT (SELECT count(*) FROM agent_work_queue),(SELECT count(*) FROM session_owner_bindings)")
            .fetch_one(pool).await?;
        require(excluded == (0, 0), "G17 must use ordinary queue-free route")?;
        eprintln!("G17 durable task={} delivery={} attempt={} runtime={} owner={} fence={} admission={} disposition={} prompts={count} queue=0 bindings=0",
            original.task, original.delivery, original.identity.attempt, original.identity.runtime_instance,
            original.identity.lease_owner, original.identity.lease_fence, original.admission, original.disposition);
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    }.await;
    if let Ok(pool) = &pool {
        pool.close().await;
    }
    assert!(valid.is_ok(), "G17 child readback failed: {}", valid.err().map(|_| "readback-or-window" ).unwrap_or_default());
    eprintln!("R141 child completed-phase=shutdown-fault");
    std::process::exit(86);
}

async fn preserved(pool: &sqlx::SqlitePool, original: &TaskFacts) -> Result<()> {
    let current = task_facts(pool, "$task-one").await?;
    require(current.task == original.task && current.delivery == original.delivery
        && current.ack == original.ack && current.fingerprint == original.fingerprint
        && current.session == original.session && current.events == original.events,
        "original ACK/identity/events changed")?;
    require((current.admission == "recovery_needed" && current.disposition == "outcome_unknown")
        || (current.admission == "terminal" && current.disposition == "terminal"),
        "original must remain unknown or truthful terminal")
}

async fn cycle(f: &Fixture, server: &MockServer, stream: &Stream, runtime: &AppRuntime,
    pool: &sqlx::SqlitePool, original: &TaskFacts, prompt_count: usize) -> Result<()> {
    ready(runtime).await?;
    eprintln!("G17 runtime2 Ready");
    preserved(pool, original).await?;
    require(prompts(f.root.path())? == prompt_count, "restart repeated original prompt")?;
    *stream.0.lock().unwrap() = ("F".into(), vec![event("$task-two", "complete another test task")]);
    checkpoint(pool, "F").await?;
    let new = completed_task(pool, server, "$task-two").await?;
    successor(original, &new)?;
    require(new.identity.lease_owner != original.identity.lease_owner, "successor owner must differ")?;
    require(prompts(f.root.path())? == prompt_count + 1, "new task must prompt once")?;
    let before = replay_facts(pool, server, f.root.path(), &["$task-two"]).await?;
    *stream.0.lock().unwrap() = ("G".into(), vec![event("$task-one", "complete a test task")]);
    checkpoint(pool, "G").await?;
    *stream.0.lock().unwrap() = ("H".into(), vec![]);
    checkpoint(pool, "H").await?;
    preserved(pool, original).await?;
    let after = replay_facts(pool, server, f.root.path(), &["$task-two"]).await?;
    require(before == after, "original replay caused effects")?;
    eprintln!("G17 original redelivery: task/delivery/attempt/event/prompt/reply zero_deltas=true");
    Ok(())
}

pub(in super::super) async fn recover(f: Fixture, server: MockServer, stream: Stream, pool: sqlx::SqlitePool, mode: &str) {
    let original = task_facts(&pool, "$task-one").await.unwrap();
    let prompt_count = prompts(f.root.path()).unwrap();
    sqlx::query("DROP TRIGGER r141_block_renewal").execute(&pool).await.unwrap();
    // Existing application fixture expiry budget; never alter stored lease timestamps.
    tokio::time::sleep(Duration::from_secs(35)).await;
    pool.close().await;
    // Poll the large startup future on a Tokio worker stack. The parent test
    // thread also owns the restart orchestration; nesting startup inline can
    // overflow that small test stack before the authenticated recovery runs.
    let startup_path = f.root.path().join("bridge.toml");
    let startup_config = config_for(f.root.path(), &server.uri(), mode);
    let runtime = tokio::spawn(AppRuntime::start_with_config_and_a2a_faults(
        startup_path,
        startup_config,
        Arc::new(crate::a2a::NoFault),
    ))
    .await
    .expect("runtime startup task join")
    .unwrap();
    let pool = runtime.test_storage_pool();
    let health = runtime.health_state().snapshot().await;
    eprintln!("G17 startup readiness={:?} diagnostic={:?}", health.readiness, health.diagnostic);
    let result = cycle(&f, &server, &stream, &runtime, &pool, &original, prompt_count).await;
    if result.is_err() {
        let states: Vec<(String, String)> = sqlx::query_as("SELECT state,reason_code FROM delivery_dispositions")
            .fetch_all(&pool).await.unwrap_or_default();
        eprintln!("G17 failure disposition_states={states:?}");
    }
    let shutdown = runtime.shutdown().await;
    eprintln!("G17 runtime2 shutdown_ok={}", shutdown.is_ok());
    pool.close().await;
    let root = f.root.path().to_path_buf();
    drop(server);
    drop(f);
    assert!(!root.exists(), "G17 owned root cleanup");
    eprintln!("G17 cleanup: runtime shutdown attempted; pools/listener closed; root removed");
    result.unwrap();
    shutdown.unwrap();
}
