//! One publisher owned from registration through runtime shutdown.
use super::*;
use std::sync::atomic::AtomicBool;
use tokio::sync::watch;

pub(super) struct OwnerHeartbeat {
    stop: watch::Sender<bool>,
    task: Option<tokio::task::JoinHandle<()>>,
    pub(super) alive: Arc<AtomicBool>,
}

impl OwnerHeartbeat {
    pub(super) fn start(
        store: crate::storage::ReliabilityStore,
        token: String,
        executable: crate::storage::owner_executable::RuntimeExecutable,
        interval: Duration,
        failure: Arc<Mutex<Option<RequiredOwnerFailure>>>,
    ) -> Self {
        let (stop, mut stopping) = watch::channel(false);
        let alive = Arc::new(AtomicBool::new(true));
        let deliberate = stop.subscribe();
        let owner =
            crate::app::required_owner::RequiredOwner::observed(alive.clone(), move |class| {
                if class != "unexpected-exit" || !*deliberate.borrow() {
                    retain_failure(
                        &failure,
                        RequiredOwnerFailure {
                            component: "owner-heartbeat",
                            class,
                        },
                    );
                }
            });
        let task = tokio::spawn(async move {
            let mut owner = owner;
            let mut tick = tokio::time::interval(interval);
            loop {
                tokio::select! {
                    biased;
                    _ = stopping.changed() => break,
                    _ = tick.tick() => {}
                }
                // Never cancel an in-flight publisher transaction on stop.
                if !publish(&store, &token, &executable).await {
                    owner.fail("persistence-refused");
                    break;
                }
            }
        });
        Self {
            stop,
            task: Some(task),
            alive,
        }
    }

    pub(super) async fn stop(mut self) {
        self.stop.send_replace(true);
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

async fn publish(
    store: &crate::storage::ReliabilityStore,
    token: &str,
    executable: &crate::storage::owner_executable::RuntimeExecutable,
) -> bool {
    let now = Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
    let evidence = crate::storage::RuntimeOwnerEvidence::capture().unwrap_or(
        crate::storage::RuntimeOwnerEvidence {
            pid: 0,
            proc_starttime: 0,
            boot_id: String::new(),
            boottime_ns: 0,
        },
    );
    let validation_started = Instant::now();
    let fingerprint = match executable.validate_with_reason().await {
        Ok(fingerprint) => fingerprint,
        Err(reason) => {
            emit_owner_heartbeat_diagnostic("validation", reason, validation_started.elapsed());
            String::new()
        }
    };
    let started = Instant::now();
    let reason = match store
        .publish_owner_heartbeat_diagnostic(token, &fingerprint, &now, &evidence)
        .await
    {
        Ok(crate::storage::OwnerHeartbeatOutcome::Published) => return true,
        Ok(crate::storage::OwnerHeartbeatOutcome::NoOwner) => "owner-missing",
        Ok(crate::storage::OwnerHeartbeatOutcome::EvidenceRefused(reason)) => reason,
        Err(crate::storage::ReliabilityError::Sql(ref error)) => {
            emit_owner_heartbeat_diagnostic(
                "sql",
                crate::storage::recovery_eligibility::diagnostics::class(error),
                started.elapsed(),
            );
            "sql-error"
        }
        Err(crate::storage::ReliabilityError::Malformed) => "malformed",
        Err(_) => "storage-error",
    };
    emit_owner_heartbeat_diagnostic("publication", reason, started.elapsed());
    false
}

// An unrelated caller dropping AppRuntime/start must not detach a publisher.
// Normal startup cancellation and shutdown always take the explicit joined path.
impl Drop for OwnerHeartbeat {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}
