use super::*;
mod controls;
mod duplicate;
mod isolation;
mod principal;
mod settled_reap;
mod setup;
mod setup_timing;
mod staged;
mod success;
mod uncertainty;
struct G17Workflow {
    root: tempfile::TempDir,
    pool: sqlx::SqlitePool,
    input: tokio::sync::mpsc::Sender<crate::matrix::InboundMatrixEvent>,
    ingress: crate::app::MatrixIngressHandle,
    bus: Arc<crate::app::PersistingBus>,
    events: tokio::sync::mpsc::Receiver<TaskEvent>,
    dispositions: tokio::sync::mpsc::Receiver<Result<(), crate::matrix::MatrixError>>,
    worker: tokio::task::JoinHandle<Result<(), crate::bus::WorkerError>>,
    dispatcher: AcpDispatcher,
    leased: Arc<LeasedAcpDispatcher>,
    reload: Arc<crate::app::ReloadController>,
    registry: Arc<EndpointRegistry>,
    replies_sent: Arc<G17Replies>,
    reply_registry: Arc<crate::app::ReplyRegistry>,
    outbox: crate::app::OutboxDrain,
    output: crate::app::output_drain::OutputSetDrain,
}
#[derive(Default)]
struct G17Replies(std::sync::Mutex<Vec<(String, String)>>);
impl crate::matrix::MatrixOutboxSender for G17Replies {
    fn send_stable<'a>(
        &'a self,
        _: &'a str,
        _: Option<&'a str>,
        event: Option<&'a str>,
        body: &'a str,
        _: &'a str,
    ) -> crate::matrix::ReplyFuture<'a> {
        Box::pin(async move {
            self.0
                .lock()
                .unwrap()
                .push((event.unwrap_or_default().into(), body.into()));
            Ok(())
        })
    }
}
impl crate::matrix::DurableMatrixSender for G17Replies {
    fn send_durable<'a>(
        &'a self,
        _: &'a str,
        _: Option<&'a str>,
        event: Option<&'a str>,
        body: &'a str,
        _: &'a str,
    ) -> crate::matrix::outbound::DurableSendFuture<'a> {
        Box::pin(async move {
            self.0
                .lock()
                .unwrap()
                .push((event.unwrap_or_default().into(), body.into()));
            Ok(())
        })
    }
}
struct G17NoReply;
impl crate::matrix::MatrixSender for G17NoReply {
    fn send_reply<'a>(
        &'a self,
        _: &'a crate::matrix::ReplyContext,
        _: &'a str,
    ) -> crate::matrix::ReplyFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}
impl G17Workflow {
    async fn new() -> Self {
        Self::configured(false).await
    }
    async fn submit(&self, label: &str) -> TaskId {
        let task = TaskId::generate();
        self.submit_task(label, task).await;
        task
    }
    async fn submit_task(&self, label: &str, task: TaskId) {
        self.input.send(Self::event(label, task)).await.unwrap();
    }
    fn event(label: &str, task: TaskId) -> crate::matrix::InboundMatrixEvent {
        let envelope = crate::models::WorkflowEnvelope {
            schema: "workflow.v1".into(),
            kind: crate::models::WorkflowKind::Dispatch,
            message_id: format!("message-{label}"),
            from: derive_endpoint_id("coordinator"),
            to: derive_endpoint_id("worker"),
            task_id: task,
            correlation_id: "same-conversation".into(),
            idempotency_key: format!("key-{label}"),
            state: None,
            body: format!("work {label}"),
            mention: None,
        };
        crate::matrix::InboundMatrixEvent {
            event_id: format!("${label}"),
            room_id: "!workflow:example.org".into(),
            thread_root: Some("$root".into()),
            sender: "@coordinator:example.org".into(),
            body: serde_json::to_string(&envelope).unwrap(),
        }
    }
    async fn terminal(&mut self, task: TaskId) -> TaskEvent {
        tokio::time::timeout(std::time::Duration::from_secs(20), async {
            loop {
                let event = self.events.recv().await.expect("worker events");
                if event.task_id == task
                    && matches!(
                        event.status,
                        TaskStatus::Completed
                            | TaskStatus::Failed
                            | TaskStatus::TimedOut
                            | TaskStatus::Cancelled
                    )
                {
                    return event;
                }
            }
        })
        .await
        .expect("workflow terminal timeout")
    }
    async fn snapshot(&self) -> Vec<String> {
        use sqlx::Row;
        let mut result = Vec::new();
        for table in [
            "conversations",
            "workflow_envelopes",
            "agent_queue_counters",
            "transport_receipts",
            "tasks",
            "deliveries",
            "delivery_dispositions",
            "task_admissions",
            "task_continuations",
            "task_events",
            "continuation_response_receipts",
            "execution_leases",
            "agent_work_queue",
            "session_owner_bindings",
            "workspace_claims",
            "acp_output_sets",
            "acp_output_segments",
            "sessions",
            "offline_recovery_rows",
            "offline_recovery_workspace_deletions",
        ] {
            let columns = sqlx::query(sqlx::AssertSqlSafe(format!("PRAGMA table_info({table})")))
                .fetch_all(&self.pool)
                .await
                .unwrap();
            let names = columns
                .iter()
                .map(|r| r.get::<String, _>("name"))
                .collect::<Vec<_>>()
                .join(",");
            let rows: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "SELECT json_array({names}) FROM {table} ORDER BY 1"
            )))
            .fetch_all(&self.pool)
            .await
            .unwrap();
            result.push(format!("{table} {rows:?}"));
        }
        result
    }
    async fn clean(self) -> Result<(), crate::bus::WorkerError> {
        self.ingress.shutdown().await;
        drop(self.input);
        drop(self.bus);
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), self.worker)
            .await
            .unwrap()
            .unwrap();
        self.leased.shutdown().await;
        self.dispatcher.shutdown_reaped().await;
        self.pool.close().await;
        let path = self.root.path().to_path_buf();
        drop(self.root);
        assert!(!path.exists());
        eprintln!(
            "G17Q workflow cleanup: ingress/worker joined, backend joined, pool closed, root removed"
        );
        result
    }
}
