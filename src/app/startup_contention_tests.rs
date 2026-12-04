use super::*;
use wiremock::{
    Mock, ResponseTemplate,
    matchers::{method, path_regex, query_param},
};

#[tokio::test]
async fn r143_start8_native_contention_cancel_recover_work_no_replay() {
    let f = Fixture::new().await;
    let (server, stream) = native::server(&f).await;
    let unit = format!("r143-start8-fixture-{}", uuid::Uuid::now_v7());
    let output = tokio::process::Command::new("systemd-run")
        .args(["--user", "--wait", "--pipe", "--collect", "--unit", &unit])
        .arg(format!(
            "--setenv=R144_FIXTURE_ROOT={}",
            f.root.path().display()
        ))
        .arg("--setenv=R143_HISTORY_REVISIONS=256")
        .arg(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "app::runtime::startup_evidence_tests::r144_expired_owner_child",
            "--ignored",
            "--nocapture",
        ])
        .kill_on_drop(true)
        .output()
        .await
        .unwrap();
    eprintln!(
        "R143_START8 supported expired producer direct={:?}\n{}\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.status.success());
    Mock::given(method("GET"))
        .and(path_regex("/_matrix/client/.*/sync"))
        .and(query_param("full_state", "true"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_secs(60))
                .set_body_json(serde_json::json!({"next_batch":"C","rooms":{"join":{}}})),
        )
        .with_priority(1)
        .up_to_n_times(1)
        .mount(&server)
        .await;
    let control = StartupControl::default();
    let cancel = async {
        loop {
            if server.received_requests().await.unwrap().iter().any(|r| {
                r.url
                    .query_pairs()
                    .any(|(k, v)| k == "full_state" && v == "true")
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        control.cancel();
    };
    let start = Box::pin(AppRuntime::start_config_inner(
        f.path.clone(),
        native::config(&f, &server.uri()),
        Arc::new(crate::a2a::NoFault),
        WorkerTime::default(),
        control.clone(),
    ));
    let capture = crate::test_diagnostics::Capture::default();
    use tracing::instrument::WithSubscriber;
    let (result, ()) = tokio::time::timeout(
        Duration::from_secs(90),
        async { tokio::join!(start, cancel) }.with_subscriber(capture.subscriber()),
    )
    .await
    .unwrap();
    assert!(matches!(
        result,
        Err(AppError::Assembly("startup cancelled"))
    ));
    eprintln!("{}", capture.output());
    // The delayed response matches only the cancelled request; later starts
    // use the normal stream without priority/scoped-guard index interaction.
    let pool = f.pool().await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM runtime_instances WHERE state!='stopped'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM matrix_component_leases WHERE state='active'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        0
    );
    no_work(&pool).await;
    pool.close().await;
    let runtime = native::start(&f, &server).await;
    let scope = runtime.test_recovery_scope();
    let pool = runtime.pool.as_ref().unwrap();
    let reliability = crate::storage::ReliabilityStore::with_recovery(pool.clone(), scope.clone());
    let token: String =
        sqlx::query_scalar("SELECT instance_token FROM runtime_instances WHERE state='active'")
            .fetch_one(pool)
            .await
            .unwrap();
    let fingerprint = crate::storage::RuntimeOwnerEvidence::fingerprint().unwrap();
    let reads = async {
        for _ in 0..3 {
            runtime.health_state().snapshot().await;
        }
    };
    let publications = async {
        for _ in 0..3 {
            assert_eq!(
                reliability
                    .publish_owner_heartbeat_live(&token, &fingerprint)
                    .await
                    .unwrap(),
                crate::storage::OwnerHeartbeatOutcome::Published
            );
        }
    };
    tokio::join!(reads, publications);
    // Pool options retain the runtime maintenance guard while a clone lives.
    // This diagnostic store must not outlive its owning runtime.
    drop(reliability);
    native::work(&runtime, &server, &stream, "C").await;
    assert_eq!(f.prompts(), 1);
    runtime.shutdown().await.unwrap();
    let runtime = native::start(&f, &server).await;
    let task_count: i64 = sqlx::query_scalar("SELECT count(*) FROM tasks")
        .fetch_one(runtime.pool.as_ref().unwrap())
        .await
        .unwrap();
    let reply_count = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.url.path().contains("/send/m.room.message/"))
        .count();
    // Redeliver the exact completed event under a new sync token.
    stream.0.lock().unwrap().0 = "C-redelivery".into();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let watermark: String =
                sqlx::query_scalar("SELECT watermark FROM matrix_recovery_control")
                    .fetch_one(runtime.pool.as_ref().unwrap())
                    .await
                    .unwrap();
            if watermark == "C-redelivery" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("duplicate response durably dispositioned");
    assert_eq!(f.prompts(), 1);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM tasks")
            .fetch_one(runtime.pool.as_ref().unwrap())
            .await
            .unwrap(),
        task_count
    );
    assert_eq!(
        server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.url.path().contains("/send/m.room.message/"))
            .count(),
        reply_count
    );
    native::work(&runtime, &server, &stream, "D").await;
    assert_eq!(f.prompts(), 2);
    runtime.shutdown().await.unwrap();
    let pool = f.pool().await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM runtime_instances WHERE state!='stopped'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM workspace_claims")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
    pool.close().await;
    eprintln!(
        "R143_START8 native history/expiry -> authenticated retirement -> rebuild cancel/qualified stop -> same DB Ready/live heartbeat/new task -> restart/redelivery zero prompts -> new task/qualified stop"
    );
}

#[tokio::test]
async fn r143_start8_cancel_completed_rebuild_before_owner_transfer() {
    let f = Fixture::new().await;
    let pool = f.pool().await;
    crate::storage::migrate(&pool).await.unwrap();
    assert!(matches!(
        crate::storage::MatrixCompatibilityStore::new(pool.clone())
            .gate(true, None)
            .await
            .unwrap(),
        crate::storage::CompatibilityGate::Native(_)
    ));
    pool.close().await;
    let (server, stream) = native::server(&f).await;
    let barrier = Arc::new(tokio::sync::Notify::new());
    let mut control = StartupControl::default();
    control.matrix_handoff = Some(barrier.clone());

    let mut start = Box::pin(AppRuntime::start_config_inner(
        f.path.clone(),
        native::config(&f, &server.uri()),
        Arc::new(crate::a2a::NoFault),
        WorkerTime::default(),
        control.clone(),
    ));
    let capture = crate::test_diagnostics::Capture::default();
    use tracing::instrument::WithSubscriber;
    let result = tokio::time::timeout(Duration::from_secs(90), async {
        tokio::select! {
            result = &mut start => {
                match result {
                    Ok(runtime) => {
                        let health = runtime.health_state().snapshot().await;
                        let cleanup = runtime.shutdown().await;
                        panic!("startup returned before handoff barrier: {:?}; cleanup={cleanup:?}", health.diagnostic);
                    }
                    Err(error) => panic!("startup failed before handoff barrier: {error:?}"),
                }
            }
            _ = barrier.notified() => {
                control.cancel();
                start.await
            }
        }
    }.with_subscriber(capture.subscriber())).await;
    eprintln!("{}", capture.output());
    let result = result.unwrap();
    assert!(matches!(
        result,
        Err(AppError::Assembly("startup cancelled"))
    ));
    let pool = f.pool().await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM matrix_component_leases WHERE state='active'"
        )
        .fetch_one(&pool)
        .await
        .unwrap(),
        0
    );
    super::super::startup_lifecycle_tests::fixture::stopped(&pool).await;
    no_work(&pool).await;
    pool.close().await;
    let runtime = native::start(&f, &server).await;
    native::work(&runtime, &server, &stream, "after-race").await;
    runtime.shutdown().await.unwrap();
    eprintln!(
        "R143_START8 completed rebuild/cancellation race: startup lease owned until exact release; same DB Ready/new work/qualified stop"
    );
}
