use super::*;
#[path = "startup_lifecycle_fixture.rs"]
pub(super) mod fixture;
use fixture::*;
use sqlx::Row;

#[tokio::test]
async fn r144_slow_recovery_heartbeats_then_work_restart_no_replay() {
    let f = Fixture::new().await;
    let mut control = StartupControl::default();
    control.recovery_delay = Duration::from_secs(35);
    let started = Instant::now();
    let runtime = f.start(control).await.unwrap();
    assert!(started.elapsed() >= Duration::from_secs(35));
    let pool = runtime.pool.as_ref().unwrap().clone();
    let rows = sqlx::query("SELECT * FROM runtime_owner_evidence ORDER BY evidence_revision")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert!(rows.len() >= 5, "heartbeat revisions={}", rows.len());
    let first = &rows[0];
    let mut previous =
        chrono::DateTime::parse_from_rfc3339(&first.get::<String, _>("captured_at")).unwrap();
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row.get::<i64, _>("evidence_revision"), i as i64 + 1);
        assert_eq!(row.get::<String, _>("state"), "live");
        for key in ["instance_token", "process_fingerprint", "boot_id"] {
            assert_eq!(row.get::<String, _>(key), first.get::<String, _>(key));
        }
        for key in [
            "pid",
            "proc_starttime",
            "runtime_generation",
            "max_age_seconds",
        ] {
            assert_eq!(row.get::<i64, _>(key), first.get::<i64, _>(key));
        }
        let at =
            chrono::DateTime::parse_from_rfc3339(&row.get::<String, _>("captured_at")).unwrap();
        assert!((at - previous).num_seconds() < 30);
        previous = at;
    }
    let first_at =
        chrono::DateTime::parse_from_rfc3339(&first.get::<String, _>("captured_at")).unwrap();
    assert!((previous - first_at).num_seconds() >= 30);
    assert_eq!(
        runtime.health_state.snapshot().await.readiness,
        crate::runtime::Readiness::Ready
    );
    let original = f.work(&runtime).await;
    assert_eq!(f.prompts(), 1);
    let alive = runtime.heartbeat.as_ref().unwrap().alive.clone();
    let gate = runtime.spawn_gate.as_ref().unwrap().clone();
    runtime.shutdown().await.unwrap();
    assert!(!alive.load(std::sync::atomic::Ordering::Acquire));
    assert!(gate.joined_children().is_some());
    assert!(pool.is_closed());
    drop(pool);
    let pool = f.pool().await;
    stopped(&pool).await;
    pool.close().await;
    let runtime = f.start(StartupControl::default()).await.unwrap();
    assert_eq!(f.prompts(), 1, "restart must not replay");
    f.work(&runtime).await;
    assert_eq!(f.prompts(), 2);
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM task_events WHERE task_id=? AND status='completed'",
    )
    .bind(original)
    .fetch_one(runtime.pool.as_ref().unwrap())
    .await
    .unwrap();
    assert_eq!(count, 1);
    runtime.shutdown().await.unwrap();
    let pool = f.pool().await;
    stopped(&pool).await;
    pool.close().await;
    eprintln!(
        "R144 slow recovery: >=35s, continuous exact live revisions, two generations/two tasks, original terminal once, joined heartbeat/spawn gate and closed pool"
    );
}

#[tokio::test]
async fn r144_delayed_recovery_failure_preserves_error_and_restarts() {
    let f = Fixture::new().await;
    let mut control = StartupControl::default();
    control.recovery_delay = Duration::from_secs(35);
    control.recovery_error = true;
    let error = f.start(control).await.err().expect("injected failure");
    assert!(matches!(
        error,
        AppError::Assembly("injected recovery failure")
    ));
    let pool = f.pool().await;
    stopped(&pool).await;
    no_work(&pool).await;
    pool.close().await;
    let runtime = f.start(StartupControl::default()).await.unwrap();
    f.work(&runtime).await;
    runtime.shutdown().await.unwrap();
    assert_eq!(f.prompts(), 1);
    eprintln!(
        "R144 delayed failure: first error retained, stopped evidence, no work before retry, fresh task completed"
    );
}

#[tokio::test]
async fn r144_shutdown_during_start_joins_owner_before_return() {
    let f = Fixture::new().await;
    let mut control = StartupControl::default();
    control.recovery_delay = Duration::from_secs(90);
    let observer = cancellation_observer(&f).await;
    let shutdown = shutdown_after_registration(observer, false);
    tokio::pin!(shutdown);
    let start = f.start(control.clone());
    let result = startup_control::start_or_shutdown(start, &mut shutdown, &control)
        .await
        .unwrap();
    assert!(result.is_none());
    let pool = f.pool().await;
    stopped(&pool).await;
    no_work(&pool).await;
    let revision: i64 =
        sqlx::query_scalar("SELECT max(evidence_revision) FROM runtime_owner_evidence")
            .fetch_one(&pool)
            .await
            .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        revision,
        sqlx::query_scalar::<_, i64>("SELECT max(evidence_revision) FROM runtime_owner_evidence")
            .fetch_one(&pool)
            .await
            .unwrap()
    );
    pool.close().await;
    let runtime = f.start(StartupControl::default()).await.unwrap();
    f.work(&runtime).await;
    runtime.shutdown().await.unwrap();
    eprintln!(
        "R144 startup cancellation: owned cleanup awaited; no ingress/task effect; same DB restart/new work succeeded"
    );
}

#[tokio::test]
async fn r144_cancellation_reports_failed_finalization() {
    let f = Fixture::new().await;
    let mut control = StartupControl::default();
    control.recovery_delay = Duration::from_secs(90);
    let observer = cancellation_observer(&f).await;
    let shutdown = shutdown_after_registration(observer, true);
    tokio::pin!(shutdown);
    let result =
        startup_control::start_or_shutdown(f.start(control.clone()), &mut shutdown, &control).await;
    assert!(matches!(result, Err(AppError::Runtime)));
    let pool = f.pool().await;
    let state: String = sqlx::query_scalar("SELECT state FROM runtime_instances")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(state, "stopping");
    no_work(&pool).await;
    pool.close().await;
    assert_eq!(f.prompts(), 0);
    eprintln!(
        "R144 cancelled startup: injected finalization failure propagates; owner truthfully stopping; no task effects"
    );
}
