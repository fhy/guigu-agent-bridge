use super::*;
#[tokio::test]
async fn r141_g17q_binding_terminal_atomicity() {
    use crate::bus::TaskLifecycle;
    let f = G17Workflow::new().await;
    let (context, lease, task) = f.staged_ack("terminal").await;
    let store = SqliteRuntimeStore::new(f.pool.clone()).with_queue(Some(context.clone()));
    store
        .begin_continuation(&lease, context.identity.delivery_id, &task.text, Utc::now())
        .await
        .unwrap();
    let continuation = store.continuation(task.task_id).await.unwrap().unwrap();
    let event = TaskEvent {
        id: EventId::generate(),
        task_id: task.task_id,
        seq: 3,
        status: TaskStatus::Running,
        timestamp: Utc::now(),
        payload: TaskEventPayload::Running {
            started_at: Utc::now(),
        },
    };
    crate::runtime::SqliteTaskLifecycle::new(f.pool.clone())
        .transition(&event)
        .await
        .unwrap();
    let turn = store
        .claim_turn_with_generation(
            &lease,
            continuation.revision,
            &continuation.runtime_generation,
            Utc::now(),
        )
        .await
        .unwrap();
    let event = TaskEvent {
        id: EventId::generate(),
        task_id: task.task_id,
        seq: 4,
        status: TaskStatus::Completed,
        timestamp: Utc::now(),
        payload: TaskEventPayload::Completed {
            output: "transaction fixture".into(),
        },
    };
    let before = f.snapshot().await;
    sqlx::query("CREATE TRIGGER g17q_terminal_tail BEFORE UPDATE ON agent_work_queue WHEN NEW.state='completed' BEGIN SELECT RAISE(ABORT,'g17q-terminal-tail'); END").execute(&f.pool).await.unwrap();
    assert!(finish(&store, &lease, &turn, &event).await.is_err());
    assert_eq!(before, f.snapshot().await);
    sqlx::query("DROP TRIGGER g17q_terminal_tail")
        .execute(&f.pool)
        .await
        .unwrap();
    assert!(matches!(
        finish(&store, &lease, &turn, &event).await.unwrap(),
        crate::bus::FinalizeResult::Committed
    ));
    let after = f.snapshot().await;
    assert!(matches!(
        finish(&store, &lease, &turn, &event).await.unwrap(),
        crate::bus::FinalizeResult::AlreadyTerminal
    ));
    assert_eq!(after, f.snapshot().await);
    f.clean().await.unwrap();
}

#[tokio::test]
async fn r141_g17q_binding_reap_exact_child_and_revision() {
    let f = G17Workflow::new().await;
    let (context, lease, _) = f.staged_ack("reap").await;
    let (binding, _) = context.binding.get().unwrap();
    let store = ReliabilityStore::new(f.pool.clone());
    let before = f.snapshot().await;
    for kind in 0..4 {
        let mut foreign = binding.clone();
        match kind {
            0 => foreign.child_pid += 1,
            1 => foreign.child_starttime += 1,
            2 => foreign.boot_id = "foreign".into(),
            _ => foreign.domain_inode += 1,
        };
        assert!(f.dispatcher.reap_workflow_binding(&foreign).await.is_none());
        assert_eq!(before, f.snapshot().await);
    }
    let proof = f.dispatcher.reap_workflow_binding(binding).await.unwrap();
    // A joined child does not itself authorize lease release or a database reap.
    assert!(
        store
            .reap_workflow_binding(&context, binding, &proof, &Utc::now().to_rfc3339())
            .await
            .is_err()
    );
    assert_eq!(before, f.snapshot().await);
    let runtime = SqliteRuntimeStore::new(f.pool.clone()).with_queue(Some(context.clone()));
    runtime
        .release(
            &lease,
            crate::runtime::ReleaseDisposition::Released,
            Utc::now(),
        )
        .await
        .unwrap();
    let released = f.snapshot().await;
    let mut stale = context.clone();
    stale.identity.queue_revision += 1;
    assert!(
        store
            .reap_workflow_binding(&stale, binding, &proof, &Utc::now().to_rfc3339())
            .await
            .is_err()
    );
    assert_eq!(released, f.snapshot().await);
    store
        .reap_workflow_binding(&context, binding, &proof, &Utc::now().to_rfc3339())
        .await
        .unwrap();
    let actual: (String, i64) = sqlx::query_as(
        "SELECT state,binding_revision FROM session_owner_bindings WHERE binding_id=?",
    )
    .bind(&binding.binding_id)
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(actual, ("reaped".into(), 2));
    assert_eq!(
        store
            .pause_task_after_reap(
                &binding.task_id,
                &context.resource_key,
                &context.lease_owner,
                context.owner_fence,
                &Utc::now().to_rfc3339()
            )
            .await
            .unwrap(),
        "recovery_needed"
    );
    assert_eq!(
        store
            .resume_task(&binding.task_id, &Utc::now().to_rfc3339())
            .await
            .unwrap(),
        0
    );
    f.clean().await.unwrap();
}

async fn finish(
    store: &SqliteRuntimeStore,
    lease: &crate::runtime::Lease,
    turn: &crate::runtime::Continuation,
    event: &TaskEvent,
) -> Result<crate::bus::FinalizeResult, crate::runtime::RuntimeError> {
    store
        .finalize_terminal(
            lease,
            turn.revision,
            &turn.runtime_generation,
            crate::runtime::ContinuationState::Terminal,
            0,
            event,
            Utc::now(),
        )
        .await
}
