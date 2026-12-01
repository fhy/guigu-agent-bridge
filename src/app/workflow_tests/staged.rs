use super::*;
impl G17Workflow {
    pub(super) async fn staged_ack(
        &self,
        label: &str,
    ) -> (
        crate::bus::QueueLeaseContext,
        crate::runtime::Lease,
        AgentTask,
    ) {
        use crate::bus::TaskLifecycle;
        let work = self.staged_work(label).await;
        let task = work.task.task_id;
        let (context, lease) = self.started_work(&work).await;
        let event = TaskEvent {
            id: EventId::generate(),
            task_id: task,
            seq: 2,
            status: TaskStatus::Dispatched,
            timestamp: Utc::now(),
            payload: TaskEventPayload::Dispatched {
                delivery_id: context.identity.delivery_id,
                attempt: context.identity.attempt,
            },
        };
        crate::runtime::SqliteTaskLifecycle::new(self.pool.clone())
            .transition(&event)
            .await
            .unwrap();
        let request = crate::bus::DispatchRequest {
            task: &work.task,
            target: self.registry.get(work.task.to_agent).unwrap(),
            delivery_id: context.identity.delivery_id,
            attempt: context.identity.attempt,
            queue_lease: Some(&context),
            workflow: Some(&context.identity),
        };
        let identity = crate::acp::LeaseDeliveryIdentity {
            resource: lease.resource.to_string(),
            owner: lease.owner.to_string(),
            fence: lease.fence,
        };
        let result = self
            .dispatcher
            .deliver_with_lease_identity(&request, &identity)
            .await;
        if result.is_err() {
            eprintln!(
                "staged ACK context: {context:?}; rows: {:#?}",
                self.snapshot().await
            );
        }
        result.unwrap();
        (context, lease, work.task)
    }
}

impl G17Workflow {
    async fn staged_work(&self, label: &str) -> crate::bus::PreAdmittedWorkflow {
        use crate::bus::Bus;
        let conversation = crate::matrix::resolve_conversation(
            &SqliteRepository::new(self.pool.clone()),
            "!workflow:example.org",
            Some("$root"),
        )
        .await
        .unwrap();
        let task = TaskId::generate();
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
        let store = ReliabilityStore::new(self.pool.clone());
        let (sink, _events) = crate::bus::MpscEventSink::new(8);
        let (bus, mut rx) = crate::app::PersistingBus::new(
            self.registry.clone(),
            1,
            Arc::new(sink),
            SqliteRepository::new(self.pool.clone()),
            Clock::system(),
        );
        let bus = bus.with_reliability(
            store.clone(),
            self.bus.workflow_runtime_instance().unwrap().into(),
        );
        crate::matrix::router::route_workflow_with_context(
            &envelope,
            conversation.id,
            &self.registry,
            &store,
            &bus,
            self.reload
                .snapshot()
                .hot
                .workflow
                .principal("@coordinator:example.org")
                .unwrap(),
            crate::bus::AdmissionContext {
                transport: "matrix-workflow".into(),
                external_event_id: format!("${label}"),
                room_id: "!workflow:example.org".into(),
                thread_root: Some("$root".into()),
                reply_event_id: format!("${label}"),
                monitor_room: None,
                monitor_generation: 1,
            },
        )
        .await
        .unwrap();
        let crate::bus::QueueWorkItem::Workflow(work) = rx.recv().await.unwrap() else {
            panic!("typed workflow required")
        };
        assert_eq!(work.identity.task_id, task);
        assert_eq!(work.identity.queue_revision, 0);
        *work
    }
}

impl G17Workflow {
    async fn started_work(
        &self,
        work: &crate::bus::PreAdmittedWorkflow,
    ) -> (crate::bus::QueueLeaseContext, crate::runtime::Lease) {
        let task = work.task.task_id;
        let store = ReliabilityStore::new(self.pool.clone());
        let runtime = SqliteRuntimeStore::new(self.pool.clone());
        let resource = crate::runtime::ExecutionResourceKey::new(
            work.task.to_agent,
            WorkspaceId::from_canonical_path(self.root.path()).unwrap(),
        );
        let before = self.snapshot().await;
        // Claim cannot precede a real lease.
        let invented = crate::runtime::Lease {
            resource,
            task_id: task,
            owner: uuid::Uuid::now_v7(),
            fence: 1,
            expires_at: Utc::now() + chrono::Duration::minutes(1),
        };
        assert!(
            store
                .claim_workflow_queue(&work.identity, &invented, &Utc::now().to_rfc3339())
                .await
                .is_err()
        );
        assert_eq!(before, self.snapshot().await);
        let crate::runtime::AcquireOutcome::Acquired(lease) = runtime
            .acquire(
                resource,
                task,
                Utc::now(),
                std::time::Duration::from_secs(120),
            )
            .await
            .unwrap()
        else {
            panic!("lease acquire")
        };
        let claimed = store
            .claim_workflow_queue(&work.identity, &lease, &Utc::now().to_rfc3339())
            .await
            .unwrap();
        let context = store
            .start_workflow_queue(&claimed, &Utc::now().to_rfc3339())
            .await
            .unwrap();
        (context, lease)
    }
}
