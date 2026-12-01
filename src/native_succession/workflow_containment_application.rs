//! Real workflow fault -> native startup -> successor -> zero-effect replay.
use super::*;
#[path = "workflow_containment_fixture.rs"]
mod fixture;
use fixture::*;
use std::sync::OnceLock;

fn mock_backend() -> std::path::PathBuf {
    static BACKEND: OnceLock<std::path::PathBuf> = OnceLock::new();
    BACKEND
        .get_or_init(|| {
            let mut path = std::env::current_exe().expect("test executable path");
            path.pop();
            path.pop();
            path.push("examples/acp-mock-backend");
            path.set_extension(std::env::consts::EXE_EXTENSION);
            if !path.is_file() {
                assert!(
                    std::env::var_os("R141_C1_ROOT").is_none(),
                    "parent must build mock"
                );
                let status = std::process::Command::new(env!("CARGO"))
                    .args([
                        "build",
                        "--locked",
                        "--offline",
                        "--example",
                        "acp-mock-backend",
                    ])
                    .args(["--features", "test-support"])
                    .env("CARGO_TARGET_DIR", path.ancestors().nth(3).unwrap())
                    .current_dir(env!("CARGO_MANIFEST_DIR"))
                    .status()
                    .expect("build acp-mock-backend");
                assert!(status.success(), "acp-mock-backend build failed: {status}");
            }
            assert!(
                path.is_file(),
                "acp-mock-backend was not produced at {path:?}"
            );
            path
        })
        .clone()
}

#[tokio::test]
async fn r141_g17qc1_application_finalize() {
    Box::pin(run(false)).await;
}
#[tokio::test]
async fn r141_g17qc1_application_ack_unknown() {
    Box::pin(run(true)).await;
}

#[tokio::test]
#[ignore = "owned child only"]
async fn workflow_fault_child() {
    let root = std::env::var("R141_C1_ROOT").expect("owned fixture root");
    let server = std::env::var("R141_C1_SERVER").unwrap();
    let unknown = std::env::var("R141_C1_UNKNOWN").unwrap() == "true";
    let after_commit = std::env::var("R141_C1_ACK_POST").as_deref() == Ok("true");
    let post_unknown = std::env::var("R141_C1_POST_UNKNOWN").as_deref() == Ok("true");
    let root = Path::new(&root);
    let capture = crate::test_diagnostics::Capture::default();
    let _ = tracing::subscriber::set_global_default(capture.subscriber());
    let runtime = Box::pin(start_workflow(root, &server, &capture))
        .await
        .unwrap();
    ready(&runtime).await.unwrap();
    let pool = runtime.test_storage_pool();
    watermark(&pool, "C").await;
    if unknown || after_commit {
        crate::storage::ReliabilityStore::test_binding_commit_fault(ORIGINAL, after_commit);
    }
    if !unknown {
        sqlx::query("CREATE TRIGGER c1_finalize BEFORE UPDATE ON task_admissions WHEN OLD.task_id='018f0000-0000-7000-8000-000000000001' AND OLD.state='running' AND NEW.state='terminal' BEGIN SELECT RAISE(ABORT,'c1-terminal-fault'); END").execute(&pool).await.unwrap();
    }
    std::fs::write(root.join("c1-ready"), std::process::id().to_string()).unwrap();
    let fault=tokio::time::timeout(Duration::from_secs(70),async {
        loop {
            let count: i64=if unknown {
                sqlx::query_scalar("SELECT count(*) FROM session_owner_bindings WHERE task_id=? AND state='unknown'").bind(ORIGINAL).fetch_one(&pool).await.unwrap()
            } else {
                sqlx::query_scalar("SELECT count(*) FROM acp_output_sets WHERE task_id=? AND state='prepared'").bind(ORIGINAL).fetch_one(&pool).await.unwrap()
            };
            let log=capture.output();
            if count==1 && (unknown || log.contains("event-write")) { break; }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }).await;
    eprintln!(
        "C1 fault observed={fault:?} unknown={unknown} prompts={}\n{}",
        prompt_count(root),
        capture.output()
    );
    let terminal: i64=sqlx::query_scalar("SELECT count(*) FROM task_events WHERE task_id=? AND status IN ('completed','failed','cancelled','timed_out')").bind(ORIGINAL).fetch_one(&pool).await.unwrap();
    if post_unknown {
        mark_post_unknown(&runtime, &pool).await.unwrap();
    }
    let before = snapshot(&pool).await;
    eprintln!("C1 pre-shutdown snapshot={before:?}");
    let shutdown = runtime.shutdown().await;
    eprintln!("C1 child shutdown={shutdown:?}\n{}", capture.output());
    pool.close().await;
    assert!(fault.is_ok());
    assert_eq!(terminal, 0);
    assert_eq!(prompt_count(root), if unknown { 0 } else { 1 });
    std::process::exit(86);
}

async fn fault_fixture(unknown: bool) -> (Fixture, MockServer, Stream) {
    Box::pin(fault_fixture_ack(unknown, false, false)).await
}

async fn fault_fixture_ack(
    unknown: bool,
    after_commit: bool,
    post_unknown: bool,
) -> (Fixture, MockServer, Stream) {
    let _backend = mock_backend();
    let (f, server, stream) = prepare().await;
    std::fs::write(f.root.path().join("c1-prompts"), "").unwrap();
    let unit = format!("r141-c1-{}", uuid::Uuid::now_v7());
    let _cleanup = UnitCleanup(unit.clone());
    let child_name = "native_succession::history_runtime::r141_post_ack_fault::acceptance::workflow::workflow_fault_child";
    let mut child = tokio::process::Command::new("systemd-run")
        .args([
            "--user",
            "--wait",
            "--pipe",
            "--collect",
            "--unit",
            &unit,
            "--property=RuntimeMaxSec=180",
        ])
        .arg(format!("--setenv=R141_C1_ROOT={}", f.root.path().display()))
        .arg(format!("--setenv=R141_C1_SERVER={}", server.uri()))
        .arg(format!("--setenv=R141_C1_UNKNOWN={unknown}"))
        .arg(format!("--setenv=R141_C1_ACK_POST={after_commit}"))
        .arg(format!("--setenv=R141_C1_POST_UNKNOWN={post_unknown}"))
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", child_name, "--ignored", "--nocapture"])
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let marker = f.root.path().join("c1-ready");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(100);
    while !marker.exists()
        && child.try_wait().unwrap().is_none()
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    if marker.exists() {
        *stream.0.lock().unwrap() = ("E".into(), vec![workflow_event(ORIGINAL, "one")]);
    }
    let output = tokio::time::timeout(Duration::from_secs(210), child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    eprintln!(
        "C1 child direct exit={:?}\n{}\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.status.code(), Some(86));
    let pid = std::fs::read_to_string(marker).unwrap();
    assert!(!Path::new(&format!("/proc/{pid}")).exists());
    let pool = crate::storage::connect(f.root.path().join("state.db"))
        .await
        .unwrap();
    let fault_snapshot = snapshot(&pool).await;
    eprintln!("C1 pre-restart snapshot={fault_snapshot:?}");
    if !unknown {
        sqlx::query("DROP TRIGGER c1_finalize")
            .execute(&pool)
            .await
            .unwrap();
    }
    pool.close().await;
    (f, server, stream)
}

async fn run(unknown: bool) {
    let (f, server, stream) = Box::pin(fault_fixture(unknown)).await;
    let capture = crate::test_diagnostics::Capture::default();
    let runtime = Box::pin(start_workflow(f.root.path(), &server.uri(), &capture))
        .await
        .unwrap();
    let pool = runtime.test_storage_pool();
    let result = cycle(
        &runtime,
        &pool,
        &server,
        &stream,
        f.root.path(),
        unknown,
        false,
    )
    .await;
    eprintln!(
        "C1 runtime2 result={result:?}\n{}\nsnapshot={:?}",
        capture.output(),
        snapshot(&pool).await
    );
    let stop = runtime.shutdown().await;
    pool.close().await;
    eprintln!("C1 runtime2 shutdown={stop:?}");
    if result.is_err() {
        eprintln!("C1 runtime2 failed cleanup shutdown={stop:?}");
    }
    result.unwrap();
    stop.unwrap();
    discovery_readback(f.root.path()).await;
    eprintln!(
        "C1 lock with closed external pool: {:?}",
        crate::offline_production_migration::acquire_runtime_lock(&f.root.path().join("state.db"))
            .map(|_| "ok")
    );
    drop(pool);
    eprintln!(
        "C1 lock after dropping external pool: {:?}",
        crate::offline_production_migration::acquire_runtime_lock(&f.root.path().join("state.db"))
            .map(|_| "ok")
    );
    stream.0.lock().unwrap().1.clear();
    let capture = crate::test_diagnostics::Capture::default();
    let runtime = Box::pin(start_workflow(f.root.path(), &server.uri(), &capture))
        .await
        .unwrap();
    let pool = runtime.test_storage_pool();
    let result = cycle(
        &runtime,
        &pool,
        &server,
        &stream,
        f.root.path(),
        unknown,
        true,
    )
    .await;
    eprintln!(
        "C1 runtime3 result={result:?}\n{}\nsnapshot={:?}",
        capture.output(),
        snapshot(&pool).await
    );
    let stop = runtime.shutdown().await;
    pool.close().await;
    result.unwrap();
    stop.unwrap();
    let root = f.root.path().to_path_buf();
    drop(server);
    drop(f);
    assert!(!root.exists());
    eprintln!(
        "C1 cleanup: runtime2/3 shutdown, child exited, pools/listener closed, root removed; unknown={unknown}"
    );
}

async fn discovery_readback(root: &Path) {
    use sqlx::{Connection, Row};
    let database = root.join("state.db");
    eprintln!(
        "C1 discovery before readback: {:?}",
        crate::offline_production_migration::check_runtime_discovery(&database)
    );
    let options = sqlx::sqlite::SqliteConnectOptions::new()
        .filename(&database)
        .read_only(true);
    let mut connection = sqlx::SqliteConnection::connect_with(&options)
        .await
        .unwrap();
    let mut tx = connection.begin().await.unwrap();
    for table in [
        "offline_recovery_binding",
        "session_owner_bindings",
        "runtime_eligibility_bootstrap",
        "runtime_eligibility_context",
        "matrix_recovery_control",
        "offline_recovery_rows",
    ] {
        let columns = sqlx::query(sqlx::AssertSqlSafe(format!("PRAGMA table_info({table})")))
            .fetch_all(&mut *tx)
            .await
            .unwrap()
            .iter()
            .map(|row| row.get::<String, _>("name"))
            .collect::<Vec<_>>();
        let rows: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT json_array({}) FROM {table}",
            columns.join(",")
        )))
        .fetch_all(&mut *tx)
        .await
        .unwrap();
        eprintln!("C1 discovery {table} columns={columns:?} rows={rows:?}");
    }
    tx.rollback().await.unwrap();
    connection.close().await.unwrap();
}

async fn cycle(
    runtime: &AppRuntime,
    pool: &sqlx::SqlitePool,
    server: &MockServer,
    stream: &Stream,
    root: &Path,
    unknown: bool,
    third: bool,
) -> Result<()> {
    ready(runtime).await?;
    slot_readback(runtime, pool).await?;
    let base = if unknown { 0 } else { 1 };
    require(
        prompt_count(root) == base + usize::from(third),
        "startup replayed original",
    )?;
    let (task, label, token, replay_token, empty) = if third {
        (THIRD, "three", "K", "L", "M")
    } else {
        (SECOND, "two", "F", "G", "H")
    };
    let original: (String,String,String,i64)=sqlx::query_as("SELECT a.state,p.state,q.state,q.owner_fence FROM task_admissions a JOIN deliveries d USING(task_id) JOIN delivery_dispositions p USING(delivery_id) JOIN agent_work_queue q USING(delivery_id) WHERE a.task_id=?")
        .bind(ORIGINAL).fetch_one(pool).await?;
    require(
        original.0 == "recovery_needed"
            && original.1 == "outcome_unknown"
            && original.2 == "recovery_needed",
        "truthful unknown containment required",
    )?;
    *stream.0.lock().unwrap() = (token.into(), vec![workflow_event(task, label)]);
    completed_workflow(pool, server, task, label).await?;
    let fence: i64 = sqlx::query_scalar("SELECT owner_fence FROM agent_work_queue WHERE task_id=?")
        .bind(task)
        .fetch_one(pool)
        .await?;
    require(fence > original.3, "successor fence must advance")?;
    require(
        prompt_count(root) == base + 1 + usize::from(third),
        "successor must prompt exactly once",
    )?;
    let before = snapshot(pool).await;
    let sends = replies(server).await;
    *stream.0.lock().unwrap() = (replay_token.into(), vec![workflow_event(ORIGINAL, "one")]);
    watermark(pool, replay_token).await;
    *stream.0.lock().unwrap() = (empty.into(), vec![]);
    watermark(pool, empty).await;
    let after = snapshot(pool).await;
    if after != before {
        for row in before.iter().filter(|r| !after.contains(r)) {
            eprintln!("C1 replay removed/changed: {row}");
        }
        for row in after.iter().filter(|r| !before.contains(r)) {
            eprintln!("C1 replay added/changed: {row}");
        }
    }
    require(
        after == before && replies(server).await == sends,
        "redelivery changed durable/reply facts",
    )?;
    require(
        prompt_count(root) == base + 1 + usize::from(third),
        "redelivery prompted",
    )?;
    eprintln!(
        "C1 Ready runtime={} successor={task} fence={fence} reply=1 actual replay zero effects",
        if third { 3 } else { 2 }
    );
    Ok(())
}

#[path = "workflow_containment_tests.rs"]
mod controls;
