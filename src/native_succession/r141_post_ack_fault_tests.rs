//! R141: Post-ACK failure convergence with a real AppRuntime restart.
//! F1: the first-generation AppRuntime runs in a separate transient child process so
//! that its owner PID is genuinely dead when the second generation starts. This is the
//! real abnormal-recovery path: the first process exits (abruptly, after a failed
//! shutdown) and the second process must recover and run a new task to completion.
use super::*;
// Reuses the shared C4 loopback support module; this test only exercises a
// subset of its helpers, so the unused remainder is intentionally allowed.
#[path = "history_completion_support.rs"]
#[allow(dead_code)]
mod support;
use support::*;
use tracing::instrument::WithSubscriber;

#[path = "r141_application_acceptance.rs"]
mod acceptance;

#[path = "r141_ack_closeout_tests.rs"]
mod ack_closeout;

/// Child: runs only when launched by the parent transient unit (R141_FAULT_ROOT set).
/// Starts the first-generation AppRuntime on the shared root/config, installs the
/// finalization fault, writes a ready marker with its PID, follows the
/// running/fault/shutdown path, then exits 86 (abrupt, no clean shutdown) so its owner
/// PID becomes dead. It must not construct/delete a TempDir or overwrite the shared
/// config, database or crypto identity.
#[tokio::test]
#[ignore = "R141 F1 child: launched by the parent transient unit, not run in the normal suite"]
async fn r141_fault_child() {
    let Ok(root) = std::env::var("R141_FAULT_ROOT") else {
        return;
    };
    let server = std::env::var("R141_FAULT_SERVER").unwrap();
    let mode = std::env::var("R141_FAULT_MODE").unwrap_or_else(|_| "finalize".to_owned());
    let root = std::path::Path::new(&root);
    let capture = crate::test_diagnostics::Capture::default();
    let _ = tracing::subscriber::set_global_default(capture.subscriber());

    // 1. Start the first-generation AppRuntime on the shared root/config.
    let runtime = crate::app::AppRuntime::start_with_config_and_a2a_faults(
        root.join("bridge.toml"),
        acceptance::config_for(root, &server, &mode),
        std::sync::Arc::new(crate::a2a::NoFault),
    )
    .with_subscriber(capture.subscriber())
    .await
    .expect("child first runtime must start");
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if runtime.health_state().snapshot().await.readiness == crate::runtime::Readiness::Ready
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("child runtime ready");
    let pool = runtime.test_storage_pool();
    watermark(&pool, "C").await;

    if mode.starts_with("renew-") {
        acceptance::renewal::child(runtime, pool, root, &capture, &mode).await;
    }

    // 2. Install the selected fault trigger (constant SQL branches).
    //    finalize: block the running -> terminal admission update.
    //    continuation: block the post-ACK continuation INSERT.
    if mode == "continuation" {
        sqlx::query(
            "CREATE TRIGGER r141_block_continuation BEFORE INSERT ON task_continuations \
             BEGIN SELECT RAISE(ABORT, 'r141-test-continuation-fault'); END",
        )
        .execute(&pool)
        .await
        .unwrap();
    } else {
        sqlx::query(
            "CREATE TRIGGER r141_block_finalize BEFORE UPDATE ON task_admissions \
             WHEN OLD.state = 'running' \
             BEGIN SELECT RAISE(ABORT, 'r141-test-finalize-fault'); END",
        )
        .execute(&pool)
        .await
        .unwrap();
    }

    // 3. Write the ready marker with the child PID under the disposable root.
    let pid = std::process::id();
    std::fs::write(root.join("r141-child-ready"), format!("pid={pid}\n")).unwrap();
    eprintln!("R141 child ready pid={pid} mode={mode}");

    if mode == "continuation" {
        // 4c. Bounded 60s wait for BOTH the committed delivery ACK with its
        //     identity AND the correlated continuation-setup failure log line.
        //     Break only when both are observed in the same loop iteration.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        let mut ack_observed = false;
        let mut delivery_id = String::new();
        let mut identity_schema = String::new();
        let mut identity_delivery = String::new();
        let mut log_line_ok = false;
        loop {
            // Query the durable ACK: deliveries JOIN delivery_dispositions,
            // requiring a nonempty acknowledged_at and a parseable identity
            // whose delivery_id matches the row.
            let row: Option<(String, String, Option<String>)> = sqlx::query_as(
                "SELECT d.delivery_id, d.acknowledged_at, dd.child_fingerprint \
                 FROM deliveries d JOIN delivery_dispositions dd USING(delivery_id) \
                 WHERE d.acknowledged_at IS NOT NULL AND d.acknowledged_at != '' \
                   AND dd.child_fingerprint IS NOT NULL LIMIT 1",
            )
            .fetch_optional(&pool)
            .await
            .unwrap();
            if let Some((did, _ack_at, fp)) = row {
                if let Some(fp) = fp {
                    if let Ok(identity) = serde_json::from_str::<serde_json::Value>(&fp) {
                        let schema = identity["schema"].as_str().unwrap_or_default().to_owned();
                        let id_delivery = identity["delivery_id"].as_str().unwrap_or_default().to_owned();
                        if schema == "acp-attempt-identity-v1" && id_delivery == did {
                            delivery_id = did;
                            identity_schema = schema;
                            identity_delivery = id_delivery;
                            ack_observed = true;
                        }
                    }
                }
            }
            // In the SAME loop, check the capture for the correlated log line.
            if ack_observed {
                let output = capture.output();
                let has_line = output.lines().any(|line| {
                    line.contains("stage=\"continuation-setup\"")
                        && line.contains("acknowledged=true")
                        && line.contains(&delivery_id)
                });
                if has_line {
                    log_line_ok = true;
                    break;
                }
            }
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        eprintln!(
            "R141 child continuation: ack_observed={ack_observed} delivery_id={delivery_id} \
             identity_schema={identity_schema} identity_delivery={identity_delivery} \
             log_line_ok={log_line_ok}"
        );
        if !ack_observed || !log_line_ok {
            // Deadline failure: print actual observations, attempt owned runtime
            // shutdown with the trigger retained, record the result, then fail.
            eprintln!(
                "R141 child continuation deadline: ack_observed={ack_observed} \
                 log_line_ok={log_line_ok} delivery_id={delivery_id}"
            );
            drop(pool);
            let shutdown_result = runtime.shutdown().await;
            eprintln!("R141 child continuation deadline shutdown: {shutdown_result:?}");
            eprintln!("R141 child capture:\n{}", capture.output());
            panic!(
                "continuation deadline: ack_observed={ack_observed} log_line_ok={log_line_ok}"
            );
        }
        // Success: fall through to the shared shutdown/exit86 code below.
    } else {
        let observed = acceptance::post_prompt::observed_fault(&pool, root, &capture).await;
        if let Err(error) = observed {
            eprintln!("G16 child observation failed: {error}\n{}", capture.output());
            acceptance::diagnostics(&pool).await;
            drop(pool);
            let shutdown = runtime.shutdown().await;
            eprintln!("G16 failed observation shutdown={shutdown:?}");
            panic!("G16 post-prompt observation: {error}");
        }
    }

    // 6. Attempt shutdown (expected to fail with RequiredOwner event-write).
    drop(pool);
    let shutdown_result = runtime.shutdown().await;
    eprintln!("R141 child first shutdown: {shutdown_result:?}");

    // 7. Retain ACK/state evidence (readbacks) before exiting.
    let pool = crate::storage::connect(root.join("state.db"))
        .await
        .unwrap();
    let task_states: Vec<(String, String)> =
        sqlx::query_as("SELECT task_id, state FROM task_admissions")
            .fetch_all(&pool)
            .await
            .unwrap();
    let owner_states: Vec<(String, String, String)> =
        sqlx::query_as("SELECT instance_token, state, process_fingerprint FROM runtime_instances")
            .fetch_all(&pool)
            .await
            .unwrap();
    let owner_evidence: Vec<(String, String, String)> =
        sqlx::query_as("SELECT instance_token, state, barrier_state FROM runtime_owner_evidence WHERE is_current=1")
            .fetch_all(&pool)
            .await
            .unwrap();
    eprintln!("R141 child pre-exit: task_admissions={task_states:?}");
    eprintln!("R141 child pre-exit: runtime_instances={owner_states:?}");
    eprintln!("R141 child pre-exit: runtime_owner_evidence={owner_evidence:?}");
    pool.close().await;

    // 8. Print the completed-phase marker, flush diagnostics, and exit 86 (abrupt).
    eprintln!("R141 child completed-phase=shutdown-fault pid={pid}");
    eprintln!("R141 child capture:\n{}", capture.output());
    std::process::exit(86);
}

/// G2: reusable redacted snapshot of the interrupted task's full state tuple.
#[allow(clippy::type_complexity)]
async fn g2_snapshot(pool: &sqlx::SqlitePool, task_id: &str, label: &str) {
    eprintln!("=== R141 G2 snapshot [{label}] task={task_id} ===");
    let admission: Option<(String, String, i64)> = sqlx::query_as(
        "SELECT runtime_instance, state, revision FROM task_admissions WHERE task_id=?",
    )
    .bind(task_id)
    .fetch_optional(pool)
    .await
    .unwrap();
    eprintln!("  admission: {admission:?}");
    let delivery: Option<(String, i64, Option<String>)> = sqlx::query_as(
        "SELECT delivery_id, attempt, acknowledged_at FROM deliveries WHERE task_id=?",
    )
    .bind(task_id)
    .fetch_optional(pool)
    .await
    .unwrap();
    eprintln!("  delivery: {delivery:?}");
    let disposition: Option<(String, Option<String>, Option<String>, Option<String>, Option<String>)> =
        sqlx::query_as("SELECT state, reason_code, session_id, child_fingerprint, reap_status FROM delivery_dispositions WHERE task_id=?")
            .bind(task_id).fetch_optional(pool).await.unwrap();
    eprintln!("  disposition: {disposition:?}");
    let leases: Vec<(String, String, i64, String, String)> =
        sqlx::query_as("SELECT resource_key, owner_token, fence, state, expires_at FROM execution_leases WHERE task_id=?")
            .bind(task_id).fetch_all(pool).await.unwrap();
    eprintln!("  leases(count={}): {leases:?}", leases.len());
    let continuation: Option<(String, String, i64, i64, String)> =
        sqlx::query_as("SELECT delivery_id, resource_key, lease_fence, revision, state FROM task_continuations WHERE task_id=?")
            .bind(task_id).fetch_optional(pool).await.unwrap();
    eprintln!("  continuation: {continuation:?}");
    let bindings: Vec<(String, String, i64, String, i64, i64, i64, i64, String)> =
        sqlx::query_as("SELECT binding_id, delivery_id, attempt, runtime_instance, runtime_generation, resource_key, owner_fence, binding_revision, child_pid FROM session_owner_bindings WHERE task_id=?")
            .bind(task_id).fetch_all(pool).await.unwrap();
    eprintln!(
        "  session_owner_bindings(count={}): {bindings:?}",
        bindings.len()
    );
    let work_queue: Option<(String, i64, String)> = sqlx::query_as(
        "SELECT state, revision, target_endpoint_id FROM agent_work_queue WHERE task_id=?",
    )
    .bind(task_id)
    .fetch_optional(pool)
    .await
    .unwrap();
    eprintln!("  work_queue: {work_queue:?}");
    let workspace: Option<(String, i64, i64, String)> = sqlx::query_as(
        "SELECT runtime_owner, owner_fence, revision, state FROM workspace_claims WHERE task_id=?",
    )
    .bind(task_id)
    .fetch_optional(pool)
    .await
    .unwrap();
    eprintln!("  workspace: {workspace:?}");
    let output_sets: Vec<(String, i64, i64, String, String, i64, i64)> =
        sqlx::query_as("SELECT set_id, attempt, turn, runtime_fence, state, segment_count, acknowledged_cursor FROM acp_output_sets WHERE task_id=?")
            .bind(task_id).fetch_all(pool).await.unwrap();
    eprintln!(
        "  output_sets(count={}): {output_sets:?}",
        output_sets.len()
    );
    let segments: Vec<(String, i64, String, String)> =
        sqlx::query_as("SELECT set_id, segment_index, content_hash, state FROM acp_output_segments WHERE set_id IN (SELECT set_id FROM acp_output_sets WHERE task_id=?)")
            .bind(task_id).fetch_all(pool).await.unwrap();
    eprintln!("  segments(count={}): {segments:?}", segments.len());
    let delivery_segments: Vec<(String, i64, String)> =
        sqlx::query_as("SELECT set_id, delivery_index, stable_txn_id FROM acp_output_delivery_segments WHERE set_id IN (SELECT set_id FROM acp_output_sets WHERE task_id=?)")
            .bind(task_id).fetch_all(pool).await.unwrap();
    eprintln!(
        "  delivery_segments(count={}): {delivery_segments:?}",
        delivery_segments.len()
    );
    let outbox: Vec<(String, String, String, String)> =
        sqlx::query_as("SELECT source_kind, source_id, state, stable_txn_id FROM projection_outbox WHERE source_id=?")
            .bind(task_id).fetch_all(pool).await.unwrap();
    eprintln!("  outbox(count={}): {outbox:?}", outbox.len());
    let lineage: Vec<(String, String, String, String, String)> =
        sqlx::query_as("SELECT table_name, canonical_pk, disposition, original_revision, original_digest FROM offline_recovery_rows WHERE table_name IN ('execution_leases','delivery_dispositions','task_continuations','task_admissions') AND canonical_pk LIKE ?")
            .bind(format!("%{task_id}%")).fetch_all(pool).await.unwrap();
    eprintln!("  lineage(count={}): {lineage:?}", lineage.len());
    let owner: Option<(String, String)> =
        sqlx::query_as("SELECT instance_token, state FROM runtime_instances")
            .fetch_optional(pool)
            .await
            .unwrap();
    eprintln!("  owner: {owner:?}");
    let evidence: Vec<(String, String, String, i64, i64)> =
        sqlx::query_as("SELECT instance_token, state, barrier_state, evidence_revision, is_current FROM runtime_owner_evidence")
            .fetch_all(pool).await.unwrap();
    eprintln!("  evidence: {evidence:?}");
    eprintln!("=== R141 G2 snapshot [{label}] end ===");
}

/// Parent: drives the real process-restart regression (finalization fault).
#[tokio::test]
async fn r141_post_ack_sql_fault_restart_new_task_completes_no_replay() {
    // Keep the large shared application future out of Tokio's inline test wrapper.
    Box::pin(run_fault_restart("finalize", 0)).await;
}

/// G4a: the same real process-restart regression, but the child faults the
/// post-ACK continuation INSERT instead of the admission finalization.
#[tokio::test]
async fn r141_g4_continuation_sql_fault_restart_new_task() {
    Box::pin(run_fault_restart("continuation", 0)).await;
}

#[tokio::test]
async fn r141_g16r1_authenticated_prepared_recovery() {
    Box::pin(run_fault_restart("finalize", 1)).await;
}

#[tokio::test]
async fn r141_g16r1_finished_retry_is_readonly() {
    Box::pin(run_fault_restart("finalize", 2)).await;
}

#[tokio::test]
async fn r141_g17r1_execution_renewal_restart_no_replay() {
    Box::pin(run_fault_restart("renew-execution", 0)).await;
}

#[tokio::test]
async fn r141_g17r1_setup_renewal_restart_no_replay() {
    Box::pin(run_fault_restart("renew-setup", 0)).await;
}

#[tokio::test]
async fn r141_g17_cancellation_uncertain_reap_and_capability() {
    crate::runtime::lifecycle_tests::g17_cancellation_reap_controls().await;
}

#[tokio::test]
async fn r141_g17_stale_successor_and_ack_negative_controls() {
    crate::runtime::lifecycle_tests::g17_stale_owner_successor_controls().await;
    g3_ack_identity_sql_fault_rollback_and_conflict().await;
}

/// Shared parent body for the real process-restart regression. `mode` selects
/// the child's fault trigger: "finalize" (admission running -> terminal) or
/// "continuation" (post-ACK continuation INSERT).
async fn run_fault_restart(mode: &str, focused: u8) {
    let capture = crate::test_diagnostics::Capture::default();
    let _ = tracing::subscriber::set_global_default(capture.subscriber());

    // 1. Prepare the fixture; the parent retains the fresh Fixture, MockServer and Stream.
    let (f, server, stream) = prepare().await;

    std::fs::write(f.root.path().join("g15-prompts"), "").unwrap();
    let pair = acceptance::pair(f.root.path(), &server.uri(), mode).unwrap();
    // 2. Launch the first-generation AppRuntime in a separate transient child process.
    let unit = format!("r141-fault-{}", uuid::Uuid::now_v7());
    let _unit_cleanup = acceptance::UnitCleanup(unit.clone());
    if mode.starts_with("renew-") {
        eprintln!("G17 owned unit={unit}");
    } else {
        eprintln!("G15 owned unit={unit} fixture={}", f.root.path().display());
    }
    let mut child = tokio::process::Command::new("systemd-run")
        .args(["--user", "--wait", "--pipe", "--collect", "--unit", &unit])
        .arg("--property=RuntimeMaxSec=180")
        .arg(format!(
            "--setenv=R141_FAULT_ROOT={}",
            f.root.path().display()
        ))
        .arg(format!("--setenv=R141_FAULT_SERVER={}", server.uri()))
        .arg(format!("--setenv=R141_FAULT_MODE={mode}"))
        .arg(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "native_succession::history_runtime::r141_post_ack_fault::r141_fault_child",
            "--ignored",
            "--nocapture",
        ])
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn r141 fault child");

    // 3. Wait for the child ready marker (and detect early child exit).
    let marker = f.root.path().join("r141-child-ready");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(210);
    let mut early_exit = false;
    loop {
        if marker.exists() {
            break;
        }
        if let Ok(Some(_)) = child.try_wait() {
            early_exit = true;
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    if early_exit {
        let output = child.wait_with_output().await.unwrap();
        eprintln!(
            "R141 child exited early:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        panic!("R141 child exited before writing the ready marker");
    }

    // 4. The child is ready; submit the task via the Stream (exactly as D1).
    *stream.0.lock().unwrap() = ("E".into(), vec![event("$task-one", "complete a test task")]);

    // 5. Await the child's completion (it processes the task, fails finalize, exits 86).
    let output =
        match tokio::time::timeout(Duration::from_secs(210), child.wait_with_output()).await {
            Ok(output) => output.expect("wait child output"),
            Err(_) => {
                // Timeout: the future (owning `child`) was dropped, so `kill_on_drop`
                // killed the systemd-run process. Stop the unit explicitly.
                let _ = tokio::process::Command::new("systemctl")
                    .args(["--user", "stop", &unit])
                    .output()
                    .await;
                panic!("R141 child wait timed out after 210s");
            }
        };
    let stdout = String::from_utf8_lossy(&output.stdout).to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).to_string();
    eprintln!("R141 child stdout:\n{stdout}");
    eprintln!("R141 child stderr:\n{stderr}");
    assert_eq!(output.status.code(), Some(86), "child must exit 86");
    assert!(
        stdout.contains("completed-phase=shutdown-fault")
            || stderr.contains("completed-phase=shutdown-fault"),
        "child must print the completed-phase marker"
    );

    // 6. Verify the stored owner PID equals the child PID, differs from parent, and is absent.
    let child_pid: u32 = std::fs::read_to_string(&marker)
        .unwrap()
        .trim()
        .strip_prefix("pid=")
        .unwrap()
        .parse()
        .unwrap();
    let parent_pid = std::process::id();
    assert_ne!(
        child_pid, parent_pid,
        "child PID must differ from parent PID"
    );
    let pool = crate::storage::connect(f.root.path().join("state.db"))
        .await
        .unwrap();
    let owner_rows: Vec<(String, String, String)> =
        sqlx::query_as("SELECT instance_token, state, process_fingerprint FROM runtime_instances")
            .fetch_all(&pool)
            .await
            .unwrap();
    if !mode.starts_with("renew-") {
        eprintln!("R141 parent: runtime_instances={owner_rows:?}");
    }
    let stored_pid = owner_rows.iter().find_map(|(_, _, fp)| {
        fp.split("pid:")
            .nth(1)
            .and_then(|s| s.split(';').next())
            .and_then(|s| s.parse::<u32>().ok())
    });
    eprintln!("R141 owner pid stored={stored_pid:?} child={child_pid} parent={parent_pid}");
    assert_eq!(
        stored_pid,
        Some(child_pid),
        "stored owner PID must equal the child PID"
    );
    assert!(
        !std::path::Path::new(&format!("/proc/{child_pid}")).exists(),
        "child PID {child_pid} must be absent (process exited)"
    );

    if mode.starts_with("renew-") {
        acceptance::renewal::recover(f, server, stream, pool, mode).await;
        return;
    }

    // 7. Only now remove the selected injected trigger.
    assert_eq!(acceptance::pair(f.root.path(), &server.uri(), mode).unwrap(), pair);
    let original = Some(acceptance::before_restart(&pool, f.root.path(), &server, mode).await.unwrap());
    if focused != 0 {
        acceptance::prepared_tests::before(&pool, f.root.path(),
            &acceptance::config_for(f.root.path(), &server.uri(), mode), focused == 2).await.unwrap();
    }
    let drop_sql = if mode == "continuation" {
        "DROP TRIGGER r141_block_continuation"
    } else {
        "DROP TRIGGER r141_block_finalize"
    };
    sqlx::query(drop_sql)
        .execute(&pool)
        .await
        .unwrap();

    // 8. Retain the existing lease wait (35s) so the recovery path can engage.
    eprintln!("R141 waiting for lease expiry (35s)...");
    tokio::time::sleep(Duration::from_secs(35)).await;
    let lease_expired: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM execution_leases WHERE state='active' AND strftime('%s',expires_at)<=strftime('%s','now')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    eprintln!("R141 expired active leases: {lease_expired}");
    let g2_task_id: String = sqlx::query_scalar("SELECT task_id FROM task_admissions LIMIT 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    g2_snapshot(&pool, &g2_task_id, "pre-restart").await;
    pool.close().await;
    drop(pool);

    // 9. Second startup with the D1 unconditional log capture.
    let capture2 = crate::test_diagnostics::Capture::default();
    let result2 = crate::app::AppRuntime::start_with_config_and_a2a_faults(
        f.root.path().join("bridge.toml"),
        acceptance::config_for(f.root.path(), &server.uri(), mode),
        std::sync::Arc::new(crate::a2a::NoFault),
    )
    .with_subscriber(capture2.subscriber())
    .await;
    eprintln!(
        "R141 second runtime startup capture ({}):\n{}",
        if result2.is_err() { "Err" } else { "Ok" },
        capture2.output()
    );
    let runtime2 = result2.expect("second runtime must start");
    let pool2 = runtime2.test_storage_pool();

    // D1: record the initial health snapshot of the returned runtime.
    let initial_health = runtime2.health_state().snapshot().await;
    eprintln!(
        "R141 second runtime initial health: readiness={:?} diagnostic={:?}",
        initial_health.readiness, initial_health.diagnostic
    );

    if initial_health.readiness == crate::runtime::Readiness::RecoveryBlocked {
        // D1: the returned runtime is already held in RecoveryBlocked. Do not
        // watermark or submit new work to a held runtime. Record its health,
        // close the test pool, normally shut down the owned runtime, print the
        // shutdown result, then fail the existing readiness requirement.
        eprintln!(
            "R141 second runtime held in RecoveryBlocked at return; shutting down without new work"
        );
        g2_snapshot(&pool2, &g2_task_id, "post-refusal").await;
        acceptance::diagnostics(&pool2).await;
        eprintln!("G16 refusal outputs={:?}", acceptance::post_prompt::output_facts(&pool2, &g2_task_id).await);
        pool2.close().await;
        drop(pool2);
        let shutdown_result2 = runtime2.shutdown().await;
        eprintln!("R141 second runtime shutdown (held): {shutdown_result2:?}");
        {
            let root = f.root.path().to_path_buf();
            drop(server);
            drop(f);
            assert!(!root.exists(), "G15 held fixture removed");
            eprintln!("G15 cleanup: held runtime shutdown attempted, pool/listener closed, fixture removed");
        }
        assert_eq!(
            initial_health.readiness,
            crate::runtime::Readiness::Ready,
            "app must be Ready after restart (held in RecoveryBlocked)"
        );
    } else {
        // Normal path: poll for Ready, then submit a new independent task.
        for i in 0..12 {
            let h = runtime2.health_state().snapshot().await;
            if h.readiness == crate::runtime::Readiness::Ready {
                break;
            }
            eprintln!(
                "R141 second runtime poll {}: readiness={:?} diagnostic={:?}",
                i, h.readiness, h.diagnostic
            );
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        let health = runtime2.health_state().snapshot().await;
        eprintln!(
            "R141 second runtime final: readiness={:?} diagnostic={:?}",
            health.readiness, health.diagnostic
        );
        watermark(&pool2, "E").await;

        // Verify app is Ready after restart.
        assert_eq!(
            runtime2.health_state().snapshot().await.readiness,
            crate::runtime::Readiness::Ready,
            "app must be Ready after restart"
        );

        if let Some(original) = original {
            drop(pool2);
            let result = if focused != 0 {
                acceptance::prepared_tests::complete(&f, runtime2, original).await
            } else {
                acceptance::complete(&f, &server, &stream, runtime2, original, mode).await
            };
            eprintln!("G15 runtime2 final capture:\n{}", capture2.output());
            let root = f.root.path().to_path_buf();
            drop(server);
            drop(f);
            assert!(!root.exists(), "G15 disposable fixture removed");
            eprintln!("G15 cleanup: runtimes shut down, pool/listener closed, fixture removed");
            result.unwrap();
            return;
        }

        // Submit a new independent task.
        *stream.0.lock().unwrap() = (
            "F".into(),
            vec![event("$task-two", "complete another test task")],
        );
        watermark(&pool2, "F").await;

        // Verify the new task completes, bound to $task-two (not a global count).
        tokio::time::timeout(Duration::from_secs(120), async {
            loop {
                let r = replies(&server).await;
                let n: usize = r
                    .iter()
                    .filter(|(_, v)| v["m.relates_to"]["m.in_reply_to"]["event_id"] == "$task-two")
                    .count();
                if n == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("$task-two must produce exactly one reply");

        // Verify the original request is NOT replayed (no reply for $task-one).
        let replies = replies(&server).await;
        let task_one_replies: Vec<_> = replies
            .iter()
            .filter(|(_, v)| v["m.relates_to"]["m.in_reply_to"]["event_id"] == "$task-one")
            .collect();
        assert_eq!(
            task_one_replies.len(),
            0,
            "original request must NOT be replayed after restart"
        );

        drop(pool2);
        runtime2.shutdown().await.unwrap();
        println!("R141 post-ACK fault: restart ok, new task completed, no replay");
    }
}

/// G3: the ordinary leased ACP path commits each acknowledgement together with
/// its own immutable `acp-attempt-identity-v1` descriptor. Two successive tasks
/// on one conversation each get a distinct identity, with no queue row and no
/// `session_owner_bindings` row.
#[tokio::test]
async fn r141_g3_ordinary_leased_ack_identity_two_tasks_same_session() {
    let capture = crate::test_diagnostics::Capture::default();
    let _ = tracing::subscriber::set_global_default(capture.subscriber());
    let (f, server, stream) = prepare().await;
    let runtime = start(&f, &server).await;
    let pool = runtime.test_storage_pool();

    // Task one. Prove the successful terminal state and the successful reply
    // separately; a bare reply is not success.
    *stream.0.lock().unwrap() = (
        "D".into(),
        vec![event("$g3-task-one", "complete a test task")],
    );
    watermark(&pool, "D").await;
    completed(&pool, 1).await;
    successful_reply(&server, "$g3-task-one").await;

    // Task two, same conversation. Same separate success proof.
    *stream.0.lock().unwrap() = (
        "E".into(),
        vec![event("$g3-task-two", "complete another test task")],
    );
    watermark(&pool, "E").await;
    completed(&pool, 2).await;
    successful_reply(&server, "$g3-task-two").await;

    // Both acknowledgements carry their own immutable identity. The disposition
    // transitions to `terminal` once the turn completes, but the identity is
    // preserved in `child_fingerprint`, so match on that.
    let rows: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT d.task_id, d.delivery_id, d.child_fingerprint FROM delivery_dispositions d WHERE d.child_fingerprint IS NOT NULL AND d.state IN ('acknowledged','terminal') ORDER BY d.task_id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    eprintln!("R141 G3 acknowledged dispositions: {rows:?}");
    assert_eq!(
        rows.len(),
        2,
        "both tasks must be acknowledged with an identity"
    );
    let identity_one: serde_json::Value = serde_json::from_str(&rows[0].2).unwrap();
    let identity_two: serde_json::Value = serde_json::from_str(&rows[1].2).unwrap();
    assert_eq!(identity_one["schema"], "acp-attempt-identity-v1");
    assert_eq!(identity_two["schema"], "acp-attempt-identity-v1");
    assert_eq!(identity_one["task_id"], rows[0].0);
    assert_eq!(identity_two["task_id"], rows[1].0);
    assert_eq!(identity_one["delivery_id"], rows[0].1);
    assert_eq!(identity_two["delivery_id"], rows[1].1);
    assert_ne!(
        identity_one["delivery_id"], identity_two["delivery_id"],
        "each ACK has its own immutable identity"
    );
    assert_ne!(
        identity_one["lease_owner"], identity_two["lease_owner"],
        "each task acquires its own lease owner"
    );
    assert!(
        identity_one["runtime_instance"]
            .as_str()
            .is_some_and(|s| !s.is_empty())
    );
    assert!(
        identity_one["runtime_generation"]
            .as_i64()
            .is_some_and(|g| g >= 1)
    );
    assert!(identity_one["child_pid"].as_i64().is_some_and(|p| p >= 1));
    assert!(identity_one["lease_fence"].as_i64().is_some_and(|f| f >= 1));
    assert!(
        identity_one["session_digest"]
            .as_str()
            .is_some_and(|s| s.len() == 64)
    );
    // Both tasks reuse the same session and the same retained child process,
    // under the same runtime instance.
    assert_eq!(
        identity_one["session_digest"], identity_two["session_digest"],
        "both tasks reuse the same session"
    );
    assert_eq!(
        identity_one["child_pid"], identity_two["child_pid"],
        "both tasks reuse the same retained child"
    );
    assert_eq!(
        identity_one["runtime_instance"], identity_two["runtime_instance"],
        "both tasks run under the same runtime instance"
    );

    // The ordinary path writes no queue row and no session_owner_bindings row.
    let queue: i64 = sqlx::query_scalar("SELECT count(*) FROM agent_work_queue")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(queue, 0, "ordinary path must have no queue row");
    let bindings: i64 = sqlx::query_scalar("SELECT count(*) FROM session_owner_bindings")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        bindings, 0,
        "ordinary path must have no session_owner_bindings row"
    );

    drop(pool);
    runtime.shutdown().await.unwrap();
    println!("R141 G3: ordinary leased ACK identity persisted for two tasks on one session");
}

/// Build a valid `acp-attempt-identity-v1` descriptor for the writer tests. The
/// child facts are fixed valid values: the writer validates the durable
/// association, admission, generation and lease, not the child facts.
#[allow(clippy::too_many_arguments)]
fn g3_identity(
    task_id: &str,
    delivery_id: &str,
    endpoint: &str,
    runtime_instance: &str,
    resource: &str,
    lease_owner: &str,
    lease_fence: i64,
    session_id: &str,
) -> crate::acp::AcpAttemptIdentity {
    crate::acp::AcpAttemptIdentity::new(
        task_id.to_owned(),
        delivery_id.to_owned(),
        1,
        endpoint.to_owned(),
        crate::storage::session_owner_binding::SessionOwnerBinding::digest(session_id),
        runtime_instance.to_owned(),
        1,
        resource.to_owned(),
        lease_owner.to_owned(),
        lease_fence,
        12345,
        67890,
        "boot-g3".to_owned(),
        "/usr/bin/g3-mock".to_owned(),
        1,
        2,
    )
}

async fn g3_disposition(
    pool: &sqlx::SqlitePool,
    delivery_id: &str,
) -> (String, Option<String>, Option<String>) {
    sqlx::query_as("SELECT state, session_id, child_fingerprint FROM delivery_dispositions WHERE delivery_id=?")
        .bind(delivery_id).fetch_one(pool).await.unwrap()
}

async fn g3_acknowledged_at(pool: &sqlx::SqlitePool, delivery_id: &str) -> Option<String> {
    sqlx::query_scalar("SELECT acknowledged_at FROM deliveries WHERE delivery_id=?")
        .bind(delivery_id)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// G3a: the scoped atomic ACK writer commits the identity with the
/// acknowledgement through the real recovery lineage, is a read-only
/// confirmation on an exact duplicate (no lease re-check), refuses a
/// conflicting identity or a wrong lease fence, and rolls back every change on
/// a SQL fault.
#[tokio::test]
async fn r141_g3_ack_identity_sql_fault_rollback_and_conflict() {
    g3_ack_identity_sql_fault_rollback_and_conflict().await;
}

async fn g3_ack_identity_sql_fault_rollback_and_conflict() {
    // A real scoped writer: bootstrap the non-admin recovery scope on an empty
    // database, then insert and classify the durable rows inside a scoped
    // transaction so the ACK runs through the scoped lineage writer (not the
    // unscoped path).
    let f = Fixture::new();
    let pool = crate::storage::connect(f.root.path().join("state.db"))
        .await
        .unwrap();
    crate::storage::migrate(&pool).await.unwrap();
    let context = crate::storage::recovery_eligibility::bootstrap_nonadmin(&pool, false)
        .await
        .unwrap();
    let scope = crate::storage::recovery_eligibility::RecoveryScope::new(
        context,
        crate::storage::recovery_eligibility::EffectDomain::Local,
        None,
    );
    let runtime_instance = uuid::Uuid::now_v7().to_string();
    let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let endpoint = "00000000-0000-0000-0000-000000000001";
    let mut tx = crate::storage::recovery_eligibility::writer::begin(&pool, Some(&scope))
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO conversations(conversation_id,participants_json) VALUES('conversation','[]')",
    )
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query("INSERT INTO agents(endpoint_id,agent_id,transport,enabled,capabilities_json) VALUES(?,'g3-fixture','acp',1,'[]')")
        .bind(endpoint).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO runtime_instances(instance_token,started_at,heartbeat_at,state,process_fingerprint) VALUES(?,?,?,'active','pid:g3')")
        .bind(&runtime_instance).bind(&now).bind(&now).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO runtime_owner_evidence(instance_token,runtime_generation,evidence_revision,state,pid,proc_starttime,process_fingerprint,boot_id,boottime_ns,captured_at,barrier_epoch,barrier_state,in_flight_spawns,child_scan_state,child_snapshot,is_current,max_age_seconds) VALUES(?,1,1,'live',1,1,'pid:g3','boot-g3',1,?,0,'open',0,'inaccessible','{}',1,30)")
        .bind(&runtime_instance).bind(&now).execute(&mut *tx).await.unwrap();
    // Persisted sessions: the first ACK validates session ownership against these.
    // The live index is unique on (endpoint_id, conversation_id, cwd), so each
    // session needs its own cwd.
    for (index, session) in ["session-1", "session-2", "session-3"].iter().enumerate() {
        sqlx::query("INSERT INTO sessions(session_id,endpoint_id,conversation_id,cwd,backend_id,protocol_version,state,created_at,updated_at) VALUES(?,?,'conversation',?,'g3-fixture@1',1,'ready',?,?)")
            .bind(session).bind(endpoint).bind(format!("/g3/{index}")).bind(&now).bind(&now).execute(&mut *tx).await.unwrap();
    }
    // A second conversation and a session in it, on the same endpoint: the
    // first ACK must refuse a session that does not match the task's
    // conversation.
    sqlx::query("INSERT INTO conversations(conversation_id,participants_json) VALUES('other-conversation','[]')")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("INSERT INTO sessions(session_id,endpoint_id,conversation_id,cwd,backend_id,protocol_version,state,created_at,updated_at) VALUES('session-other',?,'other-conversation','/g3/other','g3-fixture@1',1,'ready',?,?)")
        .bind(endpoint).bind(&now).bind(&now).execute(&mut *tx).await.unwrap();
    // Four deliveries, each with its own task, admission, lease and disposition.
    let expires = (chrono::Utc::now() + chrono::Duration::hours(1))
        .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let (resource1, lease_owner) = ("g3-resource-1", uuid::Uuid::now_v7().to_string());
    let (resource2, lease_owner2) = ("g3-resource-2", uuid::Uuid::now_v7().to_string());
    let (resource3, lease_owner3) = ("g3-resource-3", uuid::Uuid::now_v7().to_string());
    let (resource4, lease_owner4) = ("g3-resource-4", uuid::Uuid::now_v7().to_string());
    for (task, delivery, resource, owner) in [
        ("task-1", "delivery-1", resource1, &lease_owner),
        ("task-2", "delivery-2", resource2, &lease_owner2),
        ("task-3", "delivery-3", resource3, &lease_owner3),
        ("task-4", "delivery-4", resource4, &lease_owner4),
    ] {
        sqlx::query("INSERT INTO tasks(task_id,root_task_id,from_agent,to_agent,conversation_id,text,priority,depth,hops,version) VALUES(?,?,'from','to','conversation','fixture',1,0,0,0)")
            .bind(task).bind(task).execute(&mut *tx).await.unwrap();
        sqlx::query("INSERT INTO task_admissions(task_id,state,revision,runtime_instance,created_at,updated_at) VALUES(?,'running',1,?,?,?)")
            .bind(task).bind(&runtime_instance).bind(&now).bind(&now).execute(&mut *tx).await.unwrap();
        sqlx::query("INSERT INTO deliveries(delivery_id,task_id,attempt,target_endpoint_id,dispatched_at,acknowledged_at) VALUES(?,?,1,?,?,NULL)")
            .bind(delivery).bind(task).bind(endpoint).bind(&now).execute(&mut *tx).await.unwrap();
        sqlx::query("INSERT INTO delivery_dispositions(delivery_id,task_id,attempt,state) VALUES(?,?,1,'prepared')")
            .bind(delivery).bind(task).execute(&mut *tx).await.unwrap();
        sqlx::query("INSERT INTO execution_leases(resource_key,task_id,owner_token,fence,state,acquired_at,heartbeat_at,expires_at) VALUES(?,?,?,1,'active',?,?,?)")
            .bind(resource).bind(task).bind(owner).bind(&now).bind(&now).bind(&expires).execute(&mut *tx).await.unwrap();
    }
    // Classify every durable row into the recovery lineage so the scoped writer
    // is actually exercised.
    let identities = crate::storage::recovery_eligibility::inventory::identities(&mut tx)
        .await
        .unwrap();
    for table in [
        "agents",
        "conversations",
        "runtime_instances",
        "runtime_owner_evidence",
        "sessions",
        "tasks",
        "task_events",
        "deliveries",
        "task_admissions",
        "execution_leases",
        "delivery_dispositions",
    ] {
        for identity in identities.iter().filter(|identity| identity.table == table) {
            crate::storage::recovery_eligibility::writer::inserted(&mut tx, Some(&scope), identity)
                .await
                .unwrap();
        }
    }
    tx.commit().await.unwrap();
    let store = crate::storage::ReliabilityStore::with_recovery(pool.clone(), scope);

    // delivery-1: matching commit, then read-only duplicate, then conflict.
    let identity = g3_identity(
        "task-1",
        "delivery-1",
        endpoint,
        &runtime_instance,
        resource1,
        &lease_owner,
        1,
        "session-1",
    );
    let lineage_before: String = g3_lineage_digest(&pool, "delivery-1").await;
    assert!(
        store
            .acknowledge_delivery_with_attempt_identity("delivery-1", "session-1", &now, &identity)
            .await
            .unwrap(),
        "matching identity must commit"
    );
    let (state, session, fingerprint) = g3_disposition(&pool, "delivery-1").await;
    assert_eq!(state, "acknowledged");
    assert_eq!(session.as_deref(), Some("session-1"));
    assert_eq!(
        fingerprint.as_deref(),
        Some(identity.serialize().unwrap().as_str())
    );
    assert!(g3_acknowledged_at(&pool, "delivery-1").await.is_some());
    // The scoped writer tracked the lineage and advanced it on commit.
    let lineage_after: String = g3_lineage_digest(&pool, "delivery-1").await;
    assert_ne!(
        lineage_before, lineage_after,
        "scoped writer must advance the lineage on commit"
    );
    // Expire the lease; the committed exact duplicate must still confirm as a
    // read-only check (it does not re-read the lease state). Capture the
    // timestamp, lineage, and successor-lease state first: the duplicate must
    // change none of them.
    let ack_before: String = g3_acknowledged_at(&pool, "delivery-1").await.unwrap();
    let lineage_dup_before: String = g3_lineage_digest(&pool, "delivery-1").await;
    sqlx::query("UPDATE execution_leases SET expires_at='2000-01-01T00:00:00Z' WHERE resource_key=? AND task_id=?")
        .bind(resource1).bind("task-1").execute(&pool).await.unwrap();
    let lease_before: (String, String) = g3_lease_state(&pool, resource1, "task-1").await;
    assert!(
        store
            .acknowledge_delivery_with_attempt_identity("delivery-1", "session-1", &now, &identity)
            .await
            .unwrap(),
        "exact duplicate must confirm without a live lease"
    );
    // The read-only duplicate changed no timestamp, lineage, or successor lease.
    assert_eq!(
        g3_acknowledged_at(&pool, "delivery-1").await,
        Some(ack_before.clone()),
        "duplicate must not change the delivery timestamp"
    );
    assert_eq!(
        g3_lineage_digest(&pool, "delivery-1").await,
        lineage_dup_before,
        "duplicate must not change the lineage"
    );
    assert_eq!(
        g3_lease_state(&pool, resource1, "task-1").await,
        lease_before,
        "duplicate must not change the successor lease"
    );
    // A conflicting identity (different lease owner) is refused.
    let conflicting = g3_identity(
        "task-1",
        "delivery-1",
        endpoint,
        &runtime_instance,
        resource1,
        &uuid::Uuid::now_v7().to_string(),
        1,
        "session-1",
    );
    assert!(
        store
            .acknowledge_delivery_with_attempt_identity(
                "delivery-1",
                "session-1",
                &now,
                &conflicting
            )
            .await
            .is_err(),
        "conflicting identity must be refused"
    );

    // delivery-2: a wrong lease fence is refused and leaves no partial change.
    let wrong_fence = g3_identity(
        "task-2",
        "delivery-2",
        endpoint,
        &runtime_instance,
        resource2,
        &lease_owner2,
        999,
        "session-2",
    );
    assert!(
        store
            .acknowledge_delivery_with_attempt_identity(
                "delivery-2",
                "session-2",
                &now,
                &wrong_fence
            )
            .await
            .is_err(),
        "wrong lease fence must be refused"
    );
    let (state, _session, fingerprint) = g3_disposition(&pool, "delivery-2").await;
    assert_eq!(
        state, "prepared",
        "refusal must leave the disposition prepared"
    );
    assert!(fingerprint.is_none());
    assert!(g3_acknowledged_at(&pool, "delivery-2").await.is_none());

    // delivery-3: a SQL fault during the disposition update rolls back the ACK.
    // Per-future Capture verifies the stage diagnostics: the log must record
    // the stage, the sanitized error category, and the commit result.
    sqlx::query("CREATE TRIGGER g3_fault BEFORE UPDATE ON delivery_dispositions WHEN NEW.delivery_id='delivery-3' BEGIN SELECT RAISE(ABORT, 'g3-test-fault'); END")
        .execute(&pool)
        .await
        .unwrap();
    let identity3 = g3_identity(
        "task-3",
        "delivery-3",
        endpoint,
        &runtime_instance,
        resource3,
        &lease_owner3,
        1,
        "session-3",
    );
    let capture = crate::test_diagnostics::Capture::default();
    let subscriber = capture.subscriber();
    let _default = tracing::subscriber::set_default(subscriber);
    let ack_result = store
        .acknowledge_delivery_with_attempt_identity("delivery-3", "session-3", &now, &identity3)
        .await;
    drop(_default);
    assert!(
        ack_result.is_err(),
        "SQL fault must fail the acknowledgement"
    );
    let output = capture.output();
    // The stage diagnostics must record the apply-ack stage, the sql error
    // category, and the commit-result-unknown result.
    assert!(
        output.contains("acp ack writer stage"),
        "the stage diagnostics log must be emitted"
    );
    assert!(
        output.contains("stage=\"apply-ack\""),
        "the log must record the apply-ack stage"
    );
    assert!(
        output.contains("error_category=\"sql\""),
        "the log must record the sanitized sql error category"
    );
    assert!(
        output.contains("result=\"commit-result-unknown\""),
        "the log must record the commit-result-unknown result"
    );
    // The log must carry the task, delivery, attempt, owner, and fence.
    assert!(
        output.contains("task_id=task-3"),
        "the log must carry the task id"
    );
    assert!(
        output.contains("delivery_id=delivery-3"),
        "the log must carry the delivery id"
    );
    assert!(
        output.contains("attempt=1"),
        "the log must carry the attempt"
    );
    assert!(
        output.contains("owner="),
        "the log must carry the lease owner"
    );
    assert!(
        output.contains("fence=1"),
        "the log must carry the lease fence"
    );
    // The nested sqlx error must never leak into the log.
    assert!(
        !output.contains("g3-test-fault"),
        "the nested sqlx error must not leak into the stage diagnostics"
    );
    let (state, _session, fingerprint) = g3_disposition(&pool, "delivery-3").await;
    assert_eq!(
        state, "prepared",
        "SQL fault must roll back the disposition"
    );
    assert!(fingerprint.is_none());
    assert!(
        g3_acknowledged_at(&pool, "delivery-3").await.is_none(),
        "SQL fault must roll back the delivery acknowledgement"
    );

    // delivery-4: a session from a different conversation on the same endpoint
    // is refused (the session must match the task's conversation).
    let cross_conversation = g3_identity(
        "task-4",
        "delivery-4",
        endpoint,
        &runtime_instance,
        resource4,
        &lease_owner4,
        1,
        "session-other",
    );
    assert!(
        store
            .acknowledge_delivery_with_attempt_identity(
                "delivery-4",
                "session-other",
                &now,
                &cross_conversation
            )
            .await
            .is_err(),
        "a session from a different conversation must be refused"
    );
    let (state, _session, fingerprint) = g3_disposition(&pool, "delivery-4").await;
    assert_eq!(
        state, "prepared",
        "cross-conversation refusal must leave the disposition prepared"
    );
    assert!(fingerprint.is_none());
    assert!(g3_acknowledged_at(&pool, "delivery-4").await.is_none());

    pool.close().await;
    println!(
        "R141 G3a: scoped ACK writer commit/lineage/read-only-duplicate/conflict/fence/rollback/cross-conversation verified"
    );
}

/// Read the successor lease state (state, expires_at) for a resource/task.
async fn g3_lease_state(
    pool: &sqlx::SqlitePool,
    resource: &str,
    task_id: &str,
) -> (String, String) {
    sqlx::query_as(
        "SELECT state,expires_at FROM execution_leases WHERE resource_key=? AND task_id=?",
    )
    .bind(resource)
    .bind(task_id)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// Read the recovery-lineage digest recorded for a delivery's disposition row.
async fn g3_lineage_digest(pool: &sqlx::SqlitePool, delivery_id: &str) -> String {
    let identity = crate::storage::recovery_eligibility::writer::text_identity(
        "delivery_dispositions",
        delivery_id,
    )
    .unwrap();
    sqlx::query_scalar("SELECT original_digest FROM offline_recovery_rows WHERE table_name='delivery_dispositions' AND canonical_pk=?")
        .bind(&identity.key)
        .fetch_one(pool)
        .await
        .unwrap()
}
