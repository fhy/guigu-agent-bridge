use super::*;

#[tokio::test]
async fn r141_g17q_channel_full_closed_zero_writes() {
    use crate::bus::{Bus, BusError, PreAdmittedWorkflow, QueueWorkItem};
    let f = G17Workflow::new().await;
    let (context, _, task) = f.staged_ack("channel").await;
    let work = PreAdmittedWorkflow {
        task: task.clone(),
        identity: context.identity.clone(),
        queued_event: TaskEvent {
            id: EventId::generate(),
            task_id: task.task_id,
            seq: 1,
            status: TaskStatus::Queued,
            timestamp: Utc::now(),
            payload: TaskEventPayload::Queued,
        },
        admission_context: crate::bus::AdmissionContext {
            transport: "matrix-workflow".into(),
            external_event_id: "$channel".into(),
            room_id: "!workflow:example.org".into(),
            thread_root: Some("$root".into()),
            reply_event_id: "$channel".into(),
            monitor_room: None,
            monitor_generation: 1,
        },
    };
    let (sink, mut events) = crate::bus::MpscEventSink::new(4);
    let (bus, mut rx) = crate::app::PersistingBus::new(
        f.registry.clone(),
        1,
        Arc::new(sink),
        SqliteRepository::new(f.pool.clone()),
        Clock::system(),
    );
    let before = f.snapshot().await;
    bus.enqueue_admitted_workflow(work.clone()).await.unwrap();
    assert!(matches!(
        bus.enqueue_admitted_workflow(work.clone()).await,
        Err(BusError::QueueFull)
    ));
    assert_eq!(before, f.snapshot().await);
    let QueueWorkItem::Workflow(received) = rx.recv().await.unwrap() else {
        panic!("ordinary fallback")
    };
    assert_eq!(received.identity, work.identity);
    assert_eq!(received.task, work.task);
    drop(rx);
    assert!(matches!(
        bus.enqueue_admitted_workflow(work).await,
        Err(BusError::TaskChannelClosed)
    ));
    assert_eq!(before, f.snapshot().await);
    assert!(events.try_recv().is_ok());
    assert!(events.try_recv().is_err());
    f.clean().await.unwrap();
}

#[tokio::test]
async fn r141_g17q_history_unresolved_and_foreign_successor() {
    let mut f = G17Workflow::new().await;
    let first = f.submit("history-first").await;
    assert_eq!(f.terminal(first).await.status, TaskStatus::Completed);
    let row = sqlx::query("SELECT * FROM session_owner_bindings WHERE task_id=?")
        .bind(first.to_string())
        .fetch_one(&f.pool)
        .await
        .unwrap();
    let binding =
        crate::storage::session_owner_binding::SessionOwnerBinding::from_row(&row).unwrap();
    let runtime = SqliteRuntimeStore::new(f.pool.clone());
    let resource: crate::runtime::ExecutionResourceKey = crate::runtime::ExecutionResourceKey::new(
        derive_endpoint_id("worker"),
        WorkspaceId::from_canonical_path(f.root.path()).unwrap(),
    );
    let before = f.snapshot().await;
    assert!(
        runtime
            .acquire(
                resource,
                TaskId::generate(),
                Utc::now(),
                std::time::Duration::from_secs(120)
            )
            .await
            .is_err()
    );
    assert_eq!(before, f.snapshot().await);
    assert_eq!(f.output.drain_once().await.unwrap(), 1);
    let (context, _, _) = f.staged_ack("history-second").await;
    let store = ReliabilityStore::new(f.pool.clone());
    let (_, session) = context.binding.get().unwrap();
    let before = f.snapshot().await;
    for (owner, fence) in [
        (context.lease_owner.as_str(), binding.owner_fence),
        (context.lease_owner.as_str(), binding.owner_fence - 1),
        ("foreign", context.owner_fence),
    ] {
        assert!(
            store
                .check_session_reuse(
                    &binding.endpoint_id,
                    session,
                    &context.identity.task_id.to_string(),
                    &context.identity.delivery_id.to_string(),
                    Some((&context.resource_key, owner, fence))
                )
                .await
                .is_err()
        );
        assert_eq!(before, f.snapshot().await);
    }
    corrupted_history(&f, first, &before).await;
    // The older completed delivery cannot mutate an active greater-fence successor.
    let proof = f.dispatcher.reap_workflow_binding(&binding).await.unwrap();
    let mut old = context.clone();
    old.identity.task_id = first;
    old.identity.delivery_id = binding.delivery_id.parse().unwrap();
    old.owner_fence = binding.owner_fence;
    assert!(
        store
            .reap_workflow_binding(&old, &binding, &proof, &Utc::now().to_rfc3339())
            .await
            .is_err()
    );
    assert_eq!(before, f.snapshot().await);
    f.clean().await.unwrap();
}

async fn corrupted_history(f: &G17Workflow, first: TaskId, before: &[String]) {
    for sql in [
        "UPDATE session_owner_bindings SET state='unknown' WHERE task_id=?",
        "UPDATE session_owner_bindings SET runtime_generation=runtime_generation+1 WHERE task_id=?",
        "UPDATE continuation_response_receipts SET response_hash='drifted' WHERE task_id=?",
    ] {
        let mut tx = f.pool.begin().await.unwrap();
        sqlx::query(sql)
            .bind(first.to_string())
            .execute(&mut *tx)
            .await
            .unwrap();
        let row = sqlx::query("SELECT * FROM session_owner_bindings WHERE task_id=?")
            .bind(first.to_string())
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        let changed =
            crate::storage::session_owner_binding::SessionOwnerBinding::from_row(&row).unwrap();
        assert!(
            crate::storage::session_binding_history::settled_binding_history(
                &mut tx, &changed, None
            )
            .await
            .is_err()
        );
        tx.rollback().await.unwrap();
        assert_eq!(before, f.snapshot().await);
    }
}
