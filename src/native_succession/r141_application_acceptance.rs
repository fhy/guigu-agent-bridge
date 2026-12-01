//! G15 assertions on the existing G4 loopback application chain.
use super::*;
use crate::acp::AcpAttemptIdentity;
use std::path::Path;

#[path = "r141_application_facts.rs"]
mod facts;
#[path = "r141_post_prompt_facts.rs"]
pub(super) mod post_prompt;
#[path = "r141_prepared_output_recovery_tests.rs"]
pub(super) mod prepared_tests;
#[path = "r141_renewal_acceptance.rs"]
pub(super) mod renewal;
pub(super) use facts::TaskFacts;
use facts::*;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

async fn replay(
    f: &Fixture,
    server: &MockServer,
    stream: &Stream,
    pool: &sqlx::SqlitePool,
    original: &TaskFacts,
    completed: &[&str],
    tokens: (&str, &str),
) -> Result<()> {
    let before = replay_facts(pool, server, f.root.path(), completed).await?;
    require(
        !before
            .replies
            .iter()
            .any(|(_, v)| v["m.relates_to"]["m.in_reply_to"]["event_id"] == "$task-one"),
        "original must have no reply",
    )?;
    *stream.0.lock().unwrap() = (
        tokens.0.into(),
        vec![event("$task-one", "complete a test task")],
    );
    checkpoint(pool, tokens.0).await?;
    *stream.0.lock().unwrap() = (tokens.1.into(), vec![]);
    checkpoint(pool, tokens.1).await?;
    original_preserved(pool, original).await?;
    let after = replay_facts(pool, server, f.root.path(), completed).await?;
    require(
        after == before,
        "actual original-event redelivery produced task/delivery/attempt/prompt/event/reply effects",
    )?;
    eprintln!(
        "G15 redelivery checkpoint={} progress={} task/delivery/attempt={} prompts={} reply_transactions={} zero_deltas=true",
        tokens.0,
        tokens.1,
        after.counts,
        after.prompts,
        after.replies.len()
    );
    Ok(())
}

fn successor(before: &TaskFacts, after: &TaskFacts) -> Result<()> {
    require(
        before.task != after.task
            && before.delivery != after.delivery
            && before.identity.runtime_instance != after.identity.runtime_instance
            && before.identity.resource_key == after.identity.resource_key
            && after.identity.lease_fence > before.identity.lease_fence,
        "new task must bind distinct task/delivery/runtime on same resource with greater fence",
    )
}

async fn ready(runtime: &AppRuntime) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let health = runtime.health_state().snapshot().await;
            if health.readiness == crate::runtime::Readiness::Ready {
                return Ok(());
            }
            if health.readiness == crate::runtime::Readiness::RecoveryBlocked {
                return Err(format!("runtime3 RecoveryBlocked: {:?}", health.diagnostic).into());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .map_err(|_| "runtime3 Ready timeout")?
}

async fn second_cycle(
    f: &Fixture,
    server: &MockServer,
    stream: &Stream,
    pool: &sqlx::SqlitePool,
    original: &TaskFacts,
    mode: &str,
) -> Result<TaskFacts> {
    original_preserved(pool, original).await?;
    require(
        prompts(f.root.path())? == prompt_baseline(mode),
        "restart must not repeat original prompt",
    )?;
    post_prompt::recovered_output(pool, f.root.path(), original, mode).await?;
    *stream.0.lock().unwrap() = (
        "F".into(),
        vec![event("$task-two", "complete another test task")],
    );
    checkpoint(pool, "F").await?;
    let two = completed_task(pool, server, "$task-two").await?;
    successor(original, &two)?;
    require(
        prompts(f.root.path())? == prompt_baseline(mode) + 1,
        "task-two must add exactly one prompt",
    )?;
    original_preserved(pool, original).await?;
    replay(
        f,
        server,
        stream,
        pool,
        original,
        &["$task-two"],
        ("G", "H"),
    )
    .await?;
    Ok(two)
}

async fn third_cycle(
    f: &Fixture,
    server: &MockServer,
    stream: &Stream,
    runtime: &AppRuntime,
    pool: &sqlx::SqlitePool,
    original: &TaskFacts,
    two: &TaskFacts,
    mode: &str,
) -> Result<()> {
    ready(runtime).await?;
    eprintln!("G15 runtime3 Ready; same-store restart established");
    require(
        task_facts(pool, "$task-two").await? == *two,
        "task-two changed on third startup",
    )?;
    require(
        prompts(f.root.path())? == prompt_baseline(mode) + 1,
        "restart must not prompt",
    )?;
    post_prompt::recovered_output(pool, f.root.path(), original, mode).await?;
    original_preserved(pool, original).await?;
    replay(
        f,
        server,
        stream,
        pool,
        original,
        &["$task-two"],
        ("I", "J"),
    )
    .await?;
    *stream.0.lock().unwrap() = (
        "K".into(),
        vec![event("$task-three", "complete third test task")],
    );
    checkpoint(pool, "K").await?;
    let three = completed_task(pool, server, "$task-three").await?;
    successor(two, &three)?;
    require(
        prompts(f.root.path())? == prompt_baseline(mode) + 2,
        "task-three must add exactly one prompt",
    )?;
    original_preserved(pool, original).await?;
    Ok(())
}

pub(super) async fn complete(
    f: &Fixture,
    server: &MockServer,
    stream: &Stream,
    runtime2: AppRuntime,
    original: TaskFacts,
    mode: &str,
) -> Result<()> {
    let pair = pair_identity(f.root.path(), &server.uri(), mode)?;
    let pool = runtime2.test_storage_pool();
    let second = second_cycle(f, server, stream, &pool, &original, mode).await;
    if let Err(error) = &second {
        eprintln!("G15 runtime2 acceptance failed: {error}");
        g2_snapshot(&pool, &original.task, "G15-runtime2-failure").await;
        diagnostics(&pool).await;
    }
    let shutdown = runtime2.shutdown().await;
    eprintln!("G15 runtime2 shutdown={shutdown:?}");
    pool.close().await;
    drop(pool);
    let two = second?;
    shutdown?;
    require(
        pair_identity(f.root.path(), &server.uri(), mode)? == pair,
        "same config/device/store paths required",
    )?;
    stream.0.lock().unwrap().1.clear();
    let capture = crate::test_diagnostics::Capture::default();
    let started = AppRuntime::start_with_config_and_a2a_faults(
        f.root.path().join("bridge.toml"),
        config_for(f.root.path(), &server.uri(), mode),
        Arc::new(crate::a2a::NoFault),
    )
    .with_subscriber(capture.subscriber())
    .await;
    eprintln!(
        "G15 runtime3 startup ({}):\n{}",
        if started.is_ok() { "Ok" } else { "Err" },
        capture.output()
    );
    let runtime3 = started?;
    let pool = runtime3.test_storage_pool();
    let third = third_cycle(f, server, stream, &runtime3, &pool, &original, &two, mode).await;
    if let Err(error) = &third {
        eprintln!(
            "G15 runtime3 acceptance failed: {error}\n{}",
            capture.output()
        );
        g2_snapshot(&pool, &original.task, "G15-runtime3-failure").await;
        diagnostics(&pool).await;
    }
    let shutdown = runtime3.shutdown().await;
    eprintln!("G15 runtime3 shutdown={shutdown:?}");
    pool.close().await;
    drop(pool);
    third?;
    shutdown?;
    require(
        pair_identity(f.root.path(), &server.uri(), mode)? == pair,
        "pair identity changed",
    )?;
    final_state(f, &original).await?;
    eprintln!(
        "G15 acceptance: fresh fault/exit86 + two same-store restarts + completed new tasks + two actual zero-effect redeliveries PASS"
    );
    Ok(())
}

fn require(ok: bool, message: &str) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err(message.to_owned().into())
    }
}

pub(super) fn pair(
    root: &Path,
    server: &str,
    mode: &str,
) -> Result<(Vec<u8>, String, Vec<(u64, u64)>)> {
    pair_identity(root, server, mode)
}

pub(super) async fn diagnostics(pool: &sqlx::SqlitePool) {
    let lineage: std::result::Result<Vec<String>, _> = sqlx::query_scalar("SELECT json_array(table_name,canonical_pk,disposition,original_revision,original_digest,parent_relations) FROM offline_recovery_rows WHERE table_name IN ('task_admissions','execution_leases','delivery_dispositions','task_continuations','workspace_claims','runtime_instances','runtime_owner_evidence') ORDER BY table_name,canonical_pk")
        .fetch_all(pool).await;
    let context: std::result::Result<Vec<String>, _> = sqlx::query_scalar("SELECT json_array(generation,revision,state,matrix_phase,expected_b_digest) FROM runtime_eligibility_context")
        .fetch_all(pool).await;
    eprintln!("G15 failure actual canonical lineage={lineage:?}\nG15 failure context={context:?}");
}

pub(super) fn config_for(root: &Path, server: &str, mode: &str) -> Config {
    let mut config = config_at(root, server);
    if matches!(mode, "continuation" | "finalize") || mode.starts_with("renew-") {
        config
            .agents
            .get_mut("worker")
            .unwrap()
            .args
            .push(root.join("g15-prompts").display().to_string());
    }
    config
}

pub(super) struct UnitCleanup(pub(super) String);
impl Drop for UnitCleanup {
    fn drop(&mut self) {
        let stop = std::process::Command::new("systemctl")
            .args(["--user", "stop", &self.0])
            .output();
        let show = std::process::Command::new("systemctl")
            .args([
                "--user",
                "show",
                &self.0,
                "--property=LoadState,ActiveState,MainPID",
            ])
            .output();
        eprintln!(
            "G15 unit cleanup {} stop={:?} state={}",
            self.0,
            stop.as_ref().ok().and_then(|o| o.status.code()),
            show.as_ref()
                .map(|o| String::from_utf8_lossy(&o.stdout).into_owned())
                .unwrap_or_default()
        );
    }
}

fn prompt_baseline(mode: &str) -> usize {
    match mode {
        "continuation" => 0,
        "finalize" => 1,
        _ => panic!("unknown fault mode"),
    }
}

pub(super) async fn before_restart(
    pool: &sqlx::SqlitePool,
    root: &Path,
    server: &MockServer,
    mode: &str,
) -> Result<TaskFacts> {
    let original = task_facts(pool, "$task-one").await?;
    require(
        prompts(root)? == prompt_baseline(mode),
        "fault window must have exact prompt baseline",
    )?;
    require(!original.ack.is_empty(), "original durable ACK required")?;
    require(
        !reply_set(server)
            .await
            .iter()
            .any(|(_, v)| v["m.relates_to"]["m.in_reply_to"]["event_id"] == "$task-one"),
        "original must have no successful reply",
    )?;
    eprintln!(
        "G15 original ACK: task={} delivery={} attempt={} prompt={} facts={original:?}",
        original.task,
        original.delivery,
        original.identity.attempt,
        prompt_baseline(mode)
    );
    eprintln!(
        "G16 original outputs={:?}",
        post_prompt::output_facts(pool, &original.task).await?
    );
    Ok(original)
}

#[path = "workflow_containment_application.rs"]
mod workflow;
