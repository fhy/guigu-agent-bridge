use super::*;
impl G17Workflow {
    pub(super) async fn configured(scoped: bool) -> Self {
        Self::with_worker_start(scoped, None).await
    }

    pub(super) async fn with_worker_start(
        scoped: bool,
        start: Option<tokio::sync::oneshot::Receiver<()>>,
    ) -> Self {
        Self::with_timing(scoped, start, None).await
    }

    pub(super) async fn with_timing(
        scoped: bool,
        start: Option<tokio::sync::oneshot::Receiver<()>>,
        timing: Option<(
            Arc<dyn crate::runtime::RuntimeClock>,
            Arc<dyn crate::runtime::RuntimeTimer>,
        )>,
    ) -> Self {
        let root = tempfile::tempdir().unwrap();
        let (registry, reload) = configured_principals(&root);
        let pool = connect(root.path().join("state.db")).await.unwrap();
        migrate(&pool).await.unwrap();
        let recovery = scope(&pool, scoped).await;
        let repository = match &recovery {
            Some(scope) => SqliteRepository::with_recovery(pool.clone(), scope.clone()),
            None => SqliteRepository::new(pool.clone()),
        };
        sync_agents(&repository, &registry).await.unwrap();
        let reliability = match &recovery {
            Some(scope) => ReliabilityStore::with_recovery(pool.clone(), scope.clone()),
            None => ReliabilityStore::new(pool.clone()),
        };
        let replies_sent = Arc::new(G17Replies::default());
        let outbox_store =
            crate::app::matrix_recovery::outbox_store(&pool, "fixture-outbox", recovery.clone())
                .await
                .unwrap();
        let outbox = crate::app::OutboxDrain::new(outbox_store, replies_sent.clone(), 32);
        let token = uuid::Uuid::now_v7().to_string();
        assert!(
            reliability
                .begin_runtime_with_evidence(
                    &token,
                    &RuntimeOwnerEvidence::fingerprint().unwrap(),
                    &Utc::now().to_rfc3339(),
                    &RuntimeOwnerEvidence::capture().unwrap()
                )
                .await
                .unwrap()
        );
        let (dispatcher, output) = output_dispatcher(
            &root,
            &pool,
            &recovery,
            &repository,
            &reliability,
            &token,
            replies_sent.clone(),
        );
        let leased = leased_dispatcher(&root, &pool, &recovery, &dispatcher, timing);
        let (bus, events, worker) = start_worker(
            &registry,
            &repository,
            &reliability,
            token,
            &pool,
            &recovery,
            &leased,
            start,
        );
        let reply_registry = Arc::new(crate::app::ReplyRegistry::default());
        let (input, ingress, dispositions) = start_ingress(
            repository,
            registry.clone(),
            bus.clone(),
            reload.clone(),
            reliability,
            reply_registry.clone(),
        );
        Self {
            root,
            pool,
            input,
            ingress,
            bus,
            events,
            dispositions,
            worker,
            dispatcher,
            leased,
            reload,
            registry,
            replies_sent,
            reply_registry,
            outbox,
            output,
        }
    }
}

fn configured_principals(
    root: &tempfile::TempDir,
) -> (Arc<EndpointRegistry>, Arc<crate::app::ReloadController>) {
    let backend = std::env::current_exe()
        .unwrap()
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("examples/acp-mock-backend");
    assert!(backend.is_file(), "build acp-mock-backend first");
    let config_text = format!(
        "[transports.matrix]\nworkflow_principals=[{{user_id='@coordinator:example.org',agent_id='coordinator',role='coordinator'}}]\n[agents.coordinator]\nenabled=true\ntransport='acp'\ncommand={}\nworkspace={}\n[agents.worker]\nenabled=true\ntransport='acp'\ncommand={}\nargs=['basic',{}]\nworkspace={}\n",
        serde_json::json!(backend),
        serde_json::json!(root.path()),
        serde_json::json!(backend),
        serde_json::json!(root.path().join("prompts")),
        serde_json::json!(root.path())
    );
    let config = crate::config::load_from_str(&config_text).unwrap();
    std::fs::write(root.path().join("config.toml"), config_text).unwrap();
    let registry = Arc::new(EndpointRegistry::from_config(&config));
    let reload = Arc::new(
        crate::app::ReloadController::new(
            config,
            Arc::new(crate::app::FileConfigSource::new(
                root.path().join("config.toml"),
            )),
        )
        .unwrap(),
    );
    (registry, reload)
}

async fn scope(
    pool: &sqlx::SqlitePool,
    scoped: bool,
) -> Option<crate::storage::recovery_eligibility::RecoveryScope> {
    let recovery = if scoped {
        use crate::storage::recovery_eligibility::{
            EffectDomain, LiveFence, RecoveryScope, bootstrap_nonadmin,
        };
        let crate::storage::CompatibilityGate::Native(operation) =
            crate::storage::MatrixCompatibilityStore::new(pool.clone())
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
        let control =
            crate::storage::MatrixRecoveryStore::new_scoped(pool.clone(), Some(scope.clone()));
        let now = Utc::now();
        control
            .activate_cutover(&operation, "B", &now.to_rfc3339())
            .await
            .unwrap();
        let epoch = control
            .acquire_component_lease(
                "MatrixSync",
                "workflow-fixture",
                &now.to_rfc3339(),
                &(now + chrono::Duration::minutes(10)).to_rfc3339(),
            )
            .await
            .unwrap();
        scope
            .install_matrix_fence(LiveFence {
                component: "MatrixSync".into(),
                owner: "workflow-fixture".into(),
                epoch,
            })
            .unwrap();
        Some(scope)
    } else {
        None
    };
    recovery
}

#[allow(clippy::too_many_arguments)]
fn output_dispatcher(
    root: &tempfile::TempDir,
    pool: &sqlx::SqlitePool,
    recovery: &Option<crate::storage::recovery_eligibility::RecoveryScope>,
    repository: &SqliteRepository,
    reliability: &ReliabilityStore,
    token: &str,
    replies_sent: Arc<G17Replies>,
) -> (AcpDispatcher, crate::app::output_drain::OutputSetDrain) {
    let policy =
        crate::acp::output_policy::DurableOutputPolicy::derive(&root.path().join("state.db"), 4096)
            .unwrap();
    let output_store = crate::storage::OutputSpoolStore::new_scoped(
        pool.clone(),
        policy.process_quota_bytes,
        recovery.clone(),
    )
    .unwrap();
    let spool = crate::acp::output::DurableOutputSpool::new(policy, output_store.clone());
    spool.prepare_root().unwrap();
    let output = crate::app::output_drain::OutputSetDrain::new(
        output_store,
        spool.clone(),
        replies_sent.clone(),
    );
    let dispatcher = AcpDispatcher::builder()
        .cwd(root.path())
        .clock(Clock::system())
        .sessions(SqliteSessionStore::new_scoped(
            pool.clone(),
            recovery.clone(),
        ))
        .repository(Arc::new(repository.clone()))
        .reliability(reliability.clone())
        .durable_output(spool, token.to_owned())
        .spawn_gate(AcpSpawnGate::for_generation(&token))
        .build()
        .unwrap();
    (dispatcher, output)
}

fn leased_dispatcher(
    root: &tempfile::TempDir,
    pool: &sqlx::SqlitePool,
    recovery: &Option<crate::storage::recovery_eligibility::RecoveryScope>,
    dispatcher: &AcpDispatcher,
    timing: Option<(
        Arc<dyn crate::runtime::RuntimeClock>,
        Arc<dyn crate::runtime::RuntimeTimer>,
    )>,
) -> Arc<LeasedAcpDispatcher> {
    let (clock, timer) =
        timing.unwrap_or_else(|| (Arc::new(SystemRuntimeClock), Arc::new(TokioRuntimeTimer)));
    let leased = Arc::new(LeasedAcpDispatcher::new(
        dispatcher.clone(),
        SqliteRuntimeStore::new_scoped(pool.clone(), recovery.clone()),
        WorkspaceId::from_canonical_path(root.path()).unwrap(),
        ContinuationPolicy {
            max_turns: 2,
            max_wall_time: std::time::Duration::from_secs(30),
            max_inactivity: std::time::Duration::from_secs(30),
            max_consecutive_no_progress: 2,
            max_observed_output_bytes: 4096,
            lease_ttl: std::time::Duration::from_secs(30),
        },
        clock,
        timer,
        Arc::new(RuntimeMetrics::default()),
    ));
    leased
}

type WorkerParts = (
    Arc<crate::app::PersistingBus>,
    tokio::sync::mpsc::Receiver<TaskEvent>,
    tokio::task::JoinHandle<Result<(), crate::bus::WorkerError>>,
);
#[allow(clippy::too_many_arguments)]
fn start_worker(
    registry: &Arc<EndpointRegistry>,
    repository: &SqliteRepository,
    reliability: &ReliabilityStore,
    token: String,
    pool: &sqlx::SqlitePool,
    recovery: &Option<crate::storage::recovery_eligibility::RecoveryScope>,
    leased: &Arc<LeasedAcpDispatcher>,
    start: Option<tokio::sync::oneshot::Receiver<()>>,
) -> WorkerParts {
    let (sink, events) = crate::bus::MpscEventSink::new(32);
    let sink: Arc<dyn crate::bus::EventSink> = Arc::new(sink);
    let (bus, tasks) = crate::app::PersistingBus::new(
        registry.clone(),
        4,
        sink.clone(),
        repository.clone(),
        Clock::system(),
    );
    let bus = Arc::new(bus.with_reliability(reliability.clone(), token));
    let worker = crate::bus::Worker::builder(
        registry.clone(),
        tasks,
        sink,
        Clock::system(),
        crate::bus::DispatcherRegistry::new(),
    )
    .with_dispatcher(crate::models::TransportType::Acp, leased.clone())
    .lifecycle(Arc::new(crate::runtime::SqliteTaskLifecycle::new_scoped(
        pool.clone(),
        recovery.clone(),
    )))
    .build();
    let worker = tokio::spawn(async move {
        if let Some(start) = start {
            let _ = start.await;
        }
        worker.run().await
    });
    (bus, events, worker)
}

type IngressParts = (
    tokio::sync::mpsc::Sender<crate::matrix::InboundMatrixEvent>,
    crate::app::MatrixIngressHandle,
    tokio::sync::mpsc::Receiver<Result<(), crate::matrix::MatrixError>>,
);
fn start_ingress(
    repository: SqliteRepository,
    registry: Arc<EndpointRegistry>,
    bus: Arc<crate::app::PersistingBus>,
    reload: Arc<crate::app::ReloadController>,
    reliability: ReliabilityStore,
    replies: Arc<crate::app::ReplyRegistry>,
) -> IngressParts {
    let (input, rx) = tokio::sync::mpsc::channel(4);
    let (disposition_tx, dispositions) = tokio::sync::mpsc::channel(16);
    let ingress = crate::app::MatrixIngress::new(
        rx,
        Arc::new(repository),
        registry.clone(),
        bus.clone(),
        Arc::new(G17NoReply),
        reload.clone(),
        crate::bus::Cancellation::new(),
        Arc::new(crate::matrix::CommandLedger::new(8)),
        replies,
        8,
    )
    .with_queue_control_store(Arc::new(reliability))
    .with_dispositions(disposition_tx)
    .with_workflow_bus(bus.clone())
    .start();
    (input, ingress, dispositions)
}
