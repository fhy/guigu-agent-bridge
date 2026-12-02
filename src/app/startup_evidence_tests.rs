use super::startup_lifecycle_tests::fixture::{Fixture, no_work};
use super::*;
use sqlx::Row;
#[path = "startup_native_fixture.rs"]
mod native;

#[tokio::test]
#[ignore = "R144 owns and waits for this no-work producer"]
async fn r144_expired_owner_child() {
    use crate::storage::{
        CompatibilityGate, MatrixCompatibilityStore, MatrixRecoveryStore, ReliabilityStore,
        RuntimeOwnerEvidence,
        recovery_eligibility::{EffectDomain, RecoveryScope, bootstrap_nonadmin},
    };
    let root = PathBuf::from(std::env::var("R144_FIXTURE_ROOT").unwrap());
    let pool = crate::storage::connect(root.join("state.db"))
        .await
        .unwrap();
    crate::storage::migrate(&pool).await.unwrap();
    let CompatibilityGate::Native(operation) = MatrixCompatibilityStore::new(pool.clone())
        .gate(true, None)
        .await
        .unwrap()
    else {
        panic!("native")
    };
    let scope = RecoveryScope::new(
        bootstrap_nonadmin(&pool, true).await.unwrap(),
        EffectDomain::Local,
        None,
    );
    MatrixRecoveryStore::new_scoped(pool.clone(), Some(scope.clone()))
        .activate_cutover(&operation, "B", &Utc::now().to_rfc3339())
        .await
        .unwrap();
    let executable = crate::storage::owner_executable::RuntimeExecutable::capture()
        .await
        .unwrap();
    let store = ReliabilityStore::with_recovery(pool.clone(), scope)
        .with_runtime_executable(executable.clone())
        .unwrap();
    let token = uuid::Uuid::now_v7().to_string();
    assert!(
        store
            .begin_runtime_with_evidence(
                &token,
                executable.fingerprint(),
                &Utc::now().to_rfc3339(),
                &RuntimeOwnerEvidence::capture().unwrap()
            )
            .await
            .unwrap()
    );
    tokio::time::sleep(Duration::from_secs(31)).await;
    let outcome = store
        .publish_owner_heartbeat_diagnostic(
            &token,
            executable.fingerprint(),
            &Utc::now().to_rfc3339(),
            &RuntimeOwnerEvidence::capture().unwrap(),
        )
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        crate::storage::OwnerHeartbeatOutcome::EvidenceRefused("previous-capture-expired")
    ));
    let row=sqlx::query("SELECT r.state,e.state AS evidence,e.evidence_revision,e.barrier_state FROM runtime_instances r JOIN runtime_owner_evidence e USING(instance_token) WHERE e.is_current=1").fetch_one(&pool).await.unwrap();
    assert_eq!(row.get::<String, _>("state"), "active");
    assert_eq!(row.get::<String, _>("evidence"), "unknown");
    assert_eq!(row.get::<i64, _>("evidence_revision"), 2);
    assert_eq!(row.get::<String, _>("barrier_state"), "open");
    no_work(&pool).await;
    pool.close().await;
    eprintln!(
        "R144 real 31s expiry -> active/unknown revision2/open; no business writes, departing producer"
    );
}

#[tokio::test]
async fn r144_departed_unknown_native_recovery_and_new_work() {
    let f = Fixture::new().await;
    let (server, stream) = native::server(&f).await;
    let unit = format!("r144-fixture-{}", uuid::Uuid::now_v7());
    let output = tokio::process::Command::new("systemd-run")
        .args(["--user", "--wait", "--pipe", "--collect", "--unit", &unit])
        .arg(format!(
            "--setenv=R144_FIXTURE_ROOT={}",
            f.root.path().display()
        ))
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
        "R144 producer direct={:?}\n{}\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.status.success());
    let pool = f.pool().await;
    let before: (String,String,i64)=sqlx::query_as("SELECT r.state,e.state,e.evidence_revision FROM runtime_instances r JOIN runtime_owner_evidence e USING(instance_token) WHERE e.is_current=1").fetch_one(&pool).await.unwrap();
    assert_eq!(before, ("active".into(), "unknown".into(), 2));
    no_work(&pool).await;
    pool.close().await;
    let runtime = native::start(&f, &server).await;
    native::work(&runtime, &server, &stream, "C").await;
    assert_eq!(f.prompts(), 1);
    runtime.shutdown().await.unwrap();
    let runtime = native::start(&f, &server).await;
    assert_eq!(f.prompts(), 1);
    native::work(&runtime, &server, &stream, "D").await;
    assert_eq!(f.prompts(), 2);
    runtime.shutdown().await.unwrap();
    eprintln!(
        "R144 no-work departed unknown -> native succession -> Ready/new task once -> same DB Ready/new task once; original no-work image not replayed"
    );
}

#[tokio::test]
async fn r144_foreign_identity_cannot_be_renewed_or_finalized() {
    use crate::storage::{OwnerHeartbeatOutcome, ReliabilityStore, RuntimeOwnerEvidence};
    let f = Fixture::new().await;
    let pool = f.pool().await;
    crate::storage::migrate(&pool).await.unwrap();
    let executable = crate::storage::owner_executable::RuntimeExecutable::capture()
        .await
        .unwrap();
    let store = ReliabilityStore::new(pool.clone())
        .with_runtime_executable(executable.clone())
        .unwrap();
    let token = uuid::Uuid::now_v7().to_string();
    assert!(
        store
            .begin_runtime_with_evidence(
                &token,
                executable.fingerprint(),
                &Utc::now().to_rfc3339(),
                &RuntimeOwnerEvidence::capture().unwrap()
            )
            .await
            .unwrap()
    );
    let mut foreign = RuntimeOwnerEvidence::capture().unwrap();
    foreign.proc_starttime += 1;
    assert!(matches!(
        store
            .publish_owner_heartbeat_diagnostic(
                &token,
                executable.fingerprint(),
                &Utc::now().to_rfc3339(),
                &foreign
            )
            .await
            .unwrap(),
        OwnerHeartbeatOutcome::EvidenceRefused("process-identity")
    ));
    assert!(matches!(
        store
            .publish_owner_heartbeat_diagnostic(
                &token,
                executable.fingerprint(),
                &Utc::now().to_rfc3339(),
                &RuntimeOwnerEvidence::capture().unwrap()
            )
            .await
            .unwrap(),
        OwnerHeartbeatOutcome::NoOwner
    ));
    assert!(
        store
            .stopping_runtime(&token, &Utc::now().to_rfc3339())
            .await
            .unwrap()
    );
    let gate = crate::acp::AcpSpawnGate::for_generation(&token);
    gate.close_and_join().await;
    gate.reap_transports().await;
    assert!(
        !store
            .finish_controlled_stop(
                &token,
                &Utc::now().to_rfc3339(),
                &RuntimeOwnerEvidence::capture().unwrap(),
                &gate.joined_children().unwrap()
            )
            .await
            .unwrap()
    );
    let actual:(String,String)=sqlx::query_as("SELECT r.state,e.state FROM runtime_instances r JOIN runtime_owner_evidence e USING(instance_token) WHERE e.is_current=1").fetch_one(&pool).await.unwrap();
    assert_eq!(actual, ("stopping".into(), "unknown".into()));
    no_work(&pool).await;
    pool.close().await;
    eprintln!(
        "R144 foreign process refused, fresh recapture cannot renew unknown, joined gate cannot forge stopped evidence, business writes zero"
    );
}
