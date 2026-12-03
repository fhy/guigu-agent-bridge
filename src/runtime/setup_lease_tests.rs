use super::*;

#[derive(Clone)]
struct ManualClock(
    Arc<Mutex<DateTime<Utc>>>,
    Arc<std::sync::atomic::AtomicUsize>,
);
impl RuntimeClock for ManualClock {
    fn now(&self) -> DateTime<Utc> {
        self.1.fetch_add(1, Ordering::SeqCst);
        *self.0.lock().unwrap()
    }
}
impl ManualClock {
    fn advance(&self, millis: i64) {
        *self.0.lock().unwrap() += chrono::Duration::milliseconds(millis);
    }
}

#[tokio::test]
async fn r143_setup_remaining_lifetime_and_awaited_renewal() {
    let (root, pool) = mechanism_diagnostic_fixture().await;
    let endpoint = derive_endpoint_id("worker");
    let (store, _, mut lease, _) = prepare_unstarted(&pool, root.path(), endpoint).await;
    let timer = Arc::new(ControlledTimer::default());
    let (_dispatcher_root, mut dispatcher) =
        build_production_leased(&pool, root.path(), timer.clone()).await;
    let now = Utc::now();
    lease = store
        .renew(&lease, now, Duration::from_secs(30))
        .await
        .unwrap();
    let clock = ManualClock(Arc::new(Mutex::new(now)), Arc::default());
    dispatcher.clock = Arc::new(clock.clone());
    clock.advance(17_760);
    assert_eq!(dispatcher.lease_delay(&lease), Duration::from_millis(6_120));
    let (done_tx, done_rx) = tokio::sync::oneshot::channel();
    // Hold the scoped writer while renewal is requested. The operation must
    // continue polling to release that very lock; a serial renewal await deadlocks.
    let tx = store.transaction().await.unwrap();
    let work = async {
        done_rx.await.unwrap();
        tx.commit().await.unwrap();
        7
    };
    let exercise = dispatcher.during_setup(&mut lease, work);
    let driver = async {
        tokio::task::yield_now().await;
        let before = clock.1.load(Ordering::SeqCst);
        clock.advance(6_120);
        timer.fire();
        while clock.1.load(Ordering::SeqCst) == before {
            tokio::task::yield_now().await;
        }
        clock.advance(8_000);
        done_tx.send(()).unwrap();
    };
    let ((value, result), ()) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(exercise, driver)
    })
    .await
    .unwrap();
    assert_eq!(value, 7);
    result.unwrap();
    assert!(dispatcher.lease_delay(&lease) < Duration::from_secs(15));
    assert!(clock.now() < lease.expires_at);
    dispatcher.shutdown().await;
    let after: String =
        sqlx::query_scalar("SELECT expires_at FROM execution_leases WHERE task_id=?")
            .bind(lease.task_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap();
    timer.fire();
    tokio::task::yield_now().await;
    assert_eq!(
        sqlx::query_scalar::<_, String>("SELECT expires_at FROM execution_leases WHERE task_id=?")
            .bind(lease.task_id.to_string())
            .fetch_one(&pool)
            .await
            .unwrap(),
        after,
        "no detached renewal after exit"
    );
    pool.close().await;
}

#[tokio::test]
async fn r143_setup_terminal_workspace_receipt_and_rollback() {
    let (root, pool) = mechanism_diagnostic_fixture().await;
    let (store, lease, delivery) = terminal_fixture(&pool, root.path()).await;
    let clock: Arc<dyn RuntimeClock> = Arc::new(ManualClock(
        Arc::new(Mutex::new(lease.expires_at + chrono::Duration::seconds(1))),
        Arc::default(),
    ));
    let event = TaskEvent {
        id: EventId::generate(),
        task_id: lease.task_id,
        seq: 3,
        status: TaskStatus::Failed,
        timestamp: clock.now(),
        payload: TaskEventPayload::Failed {
            error: "failed_before_prompt".into(),
        },
    };
    // A committed recovery-needed transition is retained if the subsequent
    // terminal transaction fails late, after receipt insertion and deletion.
    sqlx::query("CREATE TRIGGER r143_late AFTER DELETE ON workspace_claims BEGIN SELECT RAISE(ABORT,'late-terminal-delete'); END").execute(&pool).await.unwrap();
    assert!(
        finish_failed_setup_store(&store, &clock, &lease, delivery, "synthetic", &event)
            .await
            .is_err()
    );
    let state: (String, i64, String) = sqlx::query_as("SELECT w.state,(SELECT count(*) FROM offline_recovery_workspace_deletions),a.state FROM workspace_claims w JOIN task_admissions a USING(task_id)").fetch_one(&pool).await.unwrap();
    assert_eq!(state, ("recovery_needed".into(), 0, "dispatching".into()));
    sqlx::query("DROP TRIGGER r143_late")
        .execute(&pool)
        .await
        .unwrap();
    // The failed finalization left the committed in-flight continuation; retry
    // the exact terminal CAS rather than manufacture/reset its state.
    let continuation = store.continuation(lease.task_id).await.unwrap().unwrap();
    assert!(matches!(
        store
            .finalize_terminal_inner(
                &lease,
                continuation.revision,
                &continuation.runtime_generation,
                ContinuationState::Terminal,
                0,
                &event,
                clock.now(),
                true
            )
            .await
            .unwrap(),
        FinalizeResult::Committed
    ));
    let facts: (i64, i64, String) = sqlx::query_as("SELECT (SELECT count(*) FROM workspace_claims),(SELECT count(*) FROM offline_recovery_workspace_deletions),(SELECT state FROM execution_leases)").fetch_one(&pool).await.unwrap();
    assert_eq!(facts, (0, 1, "released".into()));
    bootstrap_nonadmin(&pool, true).await.unwrap();
    pool.close().await;
}

async fn terminal_fixture(
    pool: &SqlitePool,
    root: &Path,
) -> (SqliteRuntimeStore, Lease, DeliveryId) {
    let endpoint = derive_endpoint_id("worker");
    let scope = RecoveryScope::new(
        bootstrap_nonadmin(pool, true).await.unwrap(),
        EffectDomain::Local,
        None,
    );
    let task = insert_task(pool, &scope, endpoint).await;
    let delivery = DeliveryId::generate();
    let now = Utc::now();
    let mut tx = writer::begin(pool, Some(&scope)).await.unwrap();
    let queued = EventId::generate();
    sqlx::query("INSERT INTO task_events(event_id,task_id,seq,status,timestamp,payload) VALUES(?,?,1,'queued',?,'\"queued\"')")
        .bind(queued.to_string()).bind(task.to_string()).bind(ts(now)).execute(&mut *tx).await.unwrap();
    writer::inserted(
        &mut tx,
        Some(&scope),
        &writer::text_identity("task_events", &queued.to_string()).unwrap(),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    SqliteTaskLifecycle::new_scoped(pool.clone(), Some(scope.clone()))
        .transition(&TaskEvent {
            id: EventId::generate(),
            task_id: task,
            seq: 2,
            status: TaskStatus::Dispatched,
            timestamp: now,
            payload: TaskEventPayload::Dispatched {
                delivery_id: delivery,
                attempt: 1,
            },
        })
        .await
        .unwrap();
    ReliabilityStore::with_recovery(pool.clone(), scope.clone())
        .prepare_delivery(
            &delivery.to_string(),
            &task.to_string(),
            1,
            &endpoint.to_string(),
            &ts(now),
        )
        .await
        .unwrap();
    let store = SqliteRuntimeStore::new_scoped(pool.clone(), Some(scope));
    let AcquireOutcome::Acquired(lease) = store
        .acquire(
            ExecutionResourceKey::new(endpoint, WorkspaceId::from_canonical_path(root).unwrap()),
            task,
            now,
            Duration::from_secs(30),
        )
        .await
        .unwrap()
    else {
        panic!("acquire");
    };
    store
        .claim_workspaces(&lease, &[root.to_path_buf()])
        .await
        .unwrap();
    (store, lease, delivery)
}
