//! Actual failed/reaped setup, failed controlled stop, native succession and new work.
use super::*;
use tracing::instrument::WithSubscriber;
#[path = "history_completion_support.rs"]
#[allow(dead_code)]
mod support;
use support::*;
#[path = "r143_terminal_workspace_controls.rs"]
mod controls;

fn runtime_config(root: &std::path::Path, server: &str, failing: bool) -> Config {
    let mut config = config_at(root, server);
    config.runtime.lease_ttl_seconds = if failing { 10 } else { 30 };
    config.agents.get_mut("worker").unwrap().args = if failing {
        vec![
            "gated-initialize".into(),
            root.join("r143-gate").display().to_string(),
        ]
    } else {
        vec![
            "basic".into(),
            root.join("r143-prompts").display().to_string(),
        ]
    };
    config
}
async fn boot(root: &std::path::Path, server: &str, failing: bool) -> AppRuntime {
    let capture = crate::test_diagnostics::Capture::default();
    let started = tokio::spawn(
        AppRuntime::start_with_config_and_a2a_faults(
            root.join("bridge.toml"),
            runtime_config(root, server, failing),
            Arc::new(crate::a2a::NoFault),
        )
        .with_subscriber(capture.subscriber()),
    )
    .await
    .unwrap();
    if started.is_err() {
        eprintln!("{}", capture.output());
    }
    let runtime = started.unwrap();
    let ready = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let health = runtime.health_state().snapshot().await;
            if health.readiness == crate::runtime::Readiness::Ready {
                return true;
            }
            if health.readiness == crate::runtime::Readiness::RecoveryBlocked {
                eprintln!(
                    "startup recovery blocked: {:?}\n{}",
                    health.diagnostic,
                    capture.output()
                );
                return false;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    if !matches!(ready, Ok(true)) {
        let stopped = runtime.shutdown().await;
        panic!("startup failed; shutdown={stopped:?}\n{}", capture.output());
    }
    runtime
}

#[tokio::test]
#[ignore = "only launched by r143_setup_residual_native_restart parent"]
async fn r143_residual_child() {
    let root = std::path::PathBuf::from(std::env::var("R143_RESIDUAL_ROOT").unwrap());
    let server = std::env::var("R143_RESIDUAL_SERVER").unwrap();
    let capture = crate::test_diagnostics::Capture::default();
    let _ = tracing::subscriber::set_global_default(capture.subscriber());
    let runtime = boot(&root, &server, true).await;
    let pool = runtime.test_storage_pool();
    watermark(&pool, "D").await;
    sqlx::query("CREATE TRIGGER r143_renew_fault BEFORE UPDATE OF expires_at ON execution_leases WHEN OLD.state='active' AND NEW.state='active' BEGIN SELECT RAISE(ABORT,'r143-renewal-fault'); END").execute(&pool).await.unwrap();
    std::fs::write(root.join("r143-ready"), std::process::id().to_string()).unwrap();
    let result = expire_and_wait(&root, &pool).await;
    let shutdown = runtime.shutdown().await;
    if result.is_err() {
        eprintln!("{}", capture.output());
    }
    result.unwrap();
    let pool = crate::storage::connect(root.join("state.db"))
        .await
        .unwrap();
    assert!(
        shutdown.is_err(),
        "historical missing workspace must block controlled stop"
    );
    let shape: (String,String,String,String,i64) = sqlx::query_as("SELECT a.state,c.state,d.state,l.state,(SELECT count(*) FROM workspace_claims) FROM task_admissions a JOIN task_continuations c USING(task_id) JOIN delivery_dispositions d USING(delivery_id,task_id) JOIN execution_leases l ON l.task_id=a.task_id WHERE EXISTS(SELECT 1 FROM task_events e WHERE e.task_id=a.task_id AND e.status='failed')").fetch_one(&pool).await.unwrap();
    assert_eq!(
        shape,
        (
            "terminal".into(),
            "terminal".into(),
            "terminal".into(),
            "released".into(),
            1
        )
    );
    assert!(capture.output().contains("reaped=true"));
    assert_eq!(prompt_count(&root), 1);
    assert_eq!(
        std::fs::read_to_string(root.join("r143-gate")).unwrap(),
        "release",
        "failed child received no prompt"
    );
    sqlx::query("DROP TRIGGER r143_renew_fault")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    eprintln!(
        "R143 residual: actual terminal/released/recovery_needed, real child reap, failed controlled stop, failed prompt=0; seed prompt=1; exit86"
    );
    std::process::exit(86);
}
async fn expire_and_wait(
    root: &std::path::Path,
    pool: &sqlx::SqlitePool,
) -> Result<(), tokio::time::error::Elapsed> {
    // Hold the real ACP handshake until the unrenewed lease has actually expired.
    // This is a disposable backend barrier, not a storage timestamp rewrite.
    tokio::time::timeout(Duration::from_secs(45), async {
        while !root.join("r143-gate.ready").exists() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let expiry: String =
            sqlx::query_scalar("SELECT expires_at FROM execution_leases WHERE state='active'")
                .fetch_one(pool)
                .await
                .unwrap();
        let expiry = chrono::DateTime::parse_from_rfc3339(&expiry).unwrap();
        while chrono::Utc::now() <= expiry {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        std::fs::write(root.join("r143-gate"), "release").unwrap();
    })
    .await
    .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let terminal: i64 =
                sqlx::query_scalar("SELECT count(*) FROM task_events WHERE status='failed'")
                    .fetch_one(pool)
                    .await
                    .unwrap();
            if terminal == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    if result.is_ok() {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let n: i64 = sqlx::query_scalar("SELECT count(*) FROM projection_outbox WHERE state NOT IN ('sent','abandoned')").fetch_one(pool).await.unwrap();
                if n == 0 { break; }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }).await.unwrap();
    }
    result
}

fn prompt_count(root: &std::path::Path) -> usize {
    std::fs::read_to_string(root.join("r143-prompts"))
        .unwrap_or_default()
        .lines()
        .count()
}
async fn business(pool: &sqlx::SqlitePool) -> Vec<String> {
    let mut rows = Vec::new();
    for query in [
        "SELECT json_array(task_id,version) FROM tasks ORDER BY task_id",
        "SELECT json_array(task_id,delivery_id,attempt,acknowledged_at) FROM deliveries ORDER BY delivery_id",
        "SELECT json_array(task_id,seq,status,payload) FROM task_events ORDER BY task_id,seq",
        "SELECT json_array(task_id,state,revision) FROM task_admissions ORDER BY task_id",
        "SELECT json_array(task_id,state,revision) FROM task_continuations ORDER BY task_id",
    ] {
        rows.extend(
            sqlx::query_scalar::<_, String>(query)
                .fetch_all(pool)
                .await
                .unwrap(),
        );
    }
    rows
}

async fn establish(f: &Fixture, server: &MockServer, stream: &Stream) {
    // Match the retained pair: an established session has a prior terminal
    // delivery. Use the real ingress and successful task, not seeded SQL.
    let warm = boot(f.root.path(), &server.uri(), false).await;
    let warm_pool = warm.test_storage_pool();
    watermark(&warm_pool, "C").await;
    *stream.0.lock().unwrap() = ("D".into(), vec![event("$r143-seed", "establish session")]);
    watermark(&warm_pool, "D").await;
    completed(&warm_pool, 1).await;
    successful_reply(&server, "$r143-seed").await;
    tokio::time::sleep(Duration::from_secs(4)).await;
    warm.shutdown().await.unwrap();
    warm_pool.close().await;
    drop(warm_pool);
    stream.0.lock().unwrap().1.clear();
}

async fn residual_child(f: &Fixture, server: &MockServer, stream: &Stream) {
    let unit = format!("r143-residual-{}", uuid::Uuid::now_v7());
    struct Cleanup(String);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::process::Command::new("systemctl")
                .args(["--user", "stop", &self.0])
                .output();
        }
    }
    let _cleanup = Cleanup(unit.clone());
    let mut child = tokio::process::Command::new("systemd-run")
        .args([
            "--user",
            "--wait",
            "--pipe",
            "--collect",
            "--unit",
            &unit,
            "--property=RuntimeMaxSec=150",
        ])
        .arg(format!(
            "--setenv=R143_RESIDUAL_ROOT={}",
            f.root.path().display()
        ))
        .arg(format!("--setenv=R143_RESIDUAL_SERVER={}", server.uri()))
        .arg("--setenv=R143_TEST_HISTORICAL_WORKSPACE_OMISSION=1")
        .arg(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "native_succession::history_runtime::r143_terminal_workspace::r143_residual_child",
            "--ignored",
            "--nocapture",
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let marker = f.root.path().join("r143-ready");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(100);
    while !marker.exists()
        && child.try_wait().unwrap().is_none()
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    if marker.exists() {
        *stream.0.lock().unwrap() = (
            "E".into(),
            vec![event("$r143-failed", "fail before prompt")],
        );
    }
    let output = tokio::time::timeout(Duration::from_secs(100), child.wait_with_output())
        .await
        .unwrap()
        .unwrap();
    eprintln!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.status.code(), Some(86));
    let pid = std::fs::read_to_string(&marker).unwrap();
    assert!(!std::path::Path::new(&format!("/proc/{pid}")).exists());
}

async fn new_work_and_replay(
    f: &Fixture,
    server: &MockServer,
    stream: &Stream,
    pool: &sqlx::SqlitePool,
) -> Vec<String> {
    *stream.0.lock().unwrap() = ("F".into(), vec![event("$r143-new", "complete a task")]);
    watermark(&pool, "F").await;
    completed(&pool, 2).await;
    successful_reply(&server, "$r143-new").await;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let pending: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM projection_outbox WHERE state NOT IN ('sent','abandoned')",
            )
            .fetch_one(pool)
            .await
            .unwrap();
            if pending == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    let before = business(pool).await;
    let sends = replies(&server).await;
    assert_eq!(prompt_count(f.root.path()), 2);
    *stream.0.lock().unwrap() = (
        "G".into(),
        vec![event("$r143-failed", "fail before prompt")],
    );
    watermark(&pool, "G").await;
    *stream.0.lock().unwrap() = ("H".into(), vec![]);
    watermark(&pool, "H").await;
    assert_eq!(before, business(pool).await);
    assert_eq!(sends, replies(&server).await);
    assert_eq!(prompt_count(f.root.path()), 2);
    before
}

#[tokio::test]
async fn r143_setup_residual_native_restart_new_work_and_no_replay() {
    let capture = crate::test_diagnostics::Capture::default();
    let _ = tracing::subscriber::set_global_default(capture.subscriber());
    let (f, server, stream) = prepare().await;
    establish(&f, &server, &stream).await;
    residual_child(&f, &server, &stream).await;
    let pool = crate::storage::connect(f.root.path().join("state.db"))
        .await
        .unwrap();
    let original = business(&pool).await;
    assert_eq!(prompt_count(f.root.path()), 1);
    let old_owner: String =
        sqlx::query_scalar("SELECT instance_token FROM runtime_instances WHERE state='stopping'")
            .fetch_one(&pool)
            .await
            .unwrap();
    pool.close().await;
    stream.0.lock().unwrap().1.clear();
    // Existing component lease budget; no stored timestamps are rewritten.
    tokio::time::sleep(Duration::from_secs(35)).await;
    controls::verify(f.root.path(), &server.uri()).await;
    let runtime = boot(f.root.path(), &server.uri(), false).await;
    let pool = runtime.test_storage_pool();
    assert_eq!(original, business(&pool).await);
    let retired: (String,i64,i64)=sqlx::query_as("SELECT state,(SELECT count(*) FROM workspace_claims),(SELECT count(*) FROM offline_recovery_workspace_deletions) FROM runtime_instances WHERE instance_token=?")
        .bind(&old_owner).fetch_one(&pool).await.unwrap();
    assert_eq!(retired, ("stopped".into(), 0, 2));
    let before = new_work_and_replay(&f, &server, &stream, &pool).await;
    let stopped = runtime.shutdown().await;
    if stopped.is_err() {
        eprintln!("{}", capture.output());
    }
    stopped.unwrap();
    pool.close().await;
    drop(pool);
    let runtime = boot(f.root.path(), &server.uri(), false).await;
    let pool = runtime.test_storage_pool();
    assert_eq!(before, business(&pool).await);
    runtime.shutdown().await.unwrap();
    pool.close().await;
    drop(pool);
    let root = f.root.path().to_path_buf();
    drop(server);
    drop(f);
    assert!(!root.exists());
    eprintln!(
        "R143 residual recovery: runtime2/runtime3 Ready, new completed task/prompt=1, original redelivery zero effects, joined shutdowns, root removed"
    );
}
