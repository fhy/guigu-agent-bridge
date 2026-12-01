use super::*;
#[tokio::test]
async fn r141_g17q_binding_second_ack_unknown() {
    for after in [false, true] {
        let mut f = G17Workflow::new().await;
        let first = f.submit("first").await;
        assert_eq!(f.terminal(first).await.status, TaskStatus::Completed);
        assert_eq!(f.output.drain_once().await.unwrap(), 1);
        let before:Vec<String>=sqlx::query_scalar("SELECT json_array(binding_id,state,binding_revision,task_id,delivery_id,created_at,updated_at) FROM session_owner_bindings ORDER BY binding_id").fetch_all(&f.pool).await.unwrap();
        let second = TaskId::generate();
        ReliabilityStore::test_binding_commit_fault(&second.to_string(), after);
        f.submit_task("second", second).await;
        if after {
            assert_eq!(f.terminal(second).await.status, TaskStatus::Completed);
        } else {
            tokio::time::timeout(std::time::Duration::from_secs(20), async {
                while !f.worker.is_finished() {
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap();
        }
        let binding: (String, i64) = sqlx::query_as(
            "SELECT state,binding_revision FROM session_owner_bindings WHERE task_id=?",
        )
        .bind(second.to_string())
        .fetch_one(&f.pool)
        .await
        .unwrap();
        let facts:(String,String,String)=sqlx::query_as("SELECT q.state,l.state,p.state FROM agent_work_queue q JOIN execution_leases l ON l.task_id=q.task_id JOIN delivery_dispositions p ON p.delivery_id=q.delivery_id WHERE q.task_id=?").bind(second.to_string()).fetch_one(&f.pool).await.unwrap();
        let preserved:Vec<String>=sqlx::query_scalar("SELECT json_array(binding_id,state,binding_revision,task_id,delivery_id,created_at,updated_at) FROM session_owner_bindings WHERE task_id=? ORDER BY binding_id").bind(first.to_string()).fetch_all(&f.pool).await.unwrap();
        let outcome = f.clean().await;
        assert_eq!(preserved, before);
        assert_eq!(binding, (if after { "bound" } else { "unknown" }.into(), 1));
        if after {
            outcome.unwrap();
            assert_eq!(
                facts,
                ("completed".into(), "released".into(), "terminal".into())
            );
        } else {
            assert!(outcome.is_err());
            assert_eq!(
                facts,
                (
                    "recovery_needed".into(),
                    "recovery_needed".into(),
                    "outcome_unknown".into()
                )
            );
        }
    }
}

#[tokio::test]
async fn r141_g17q_binding_exact_cas_rollback() {
    let mut f = G17Workflow::new().await;
    let first = f.submit("cas-first").await;
    assert_eq!(f.terminal(first).await.status, TaskStatus::Completed);
    assert_eq!(f.output.drain_once().await.unwrap(), 1);
    let (context, _lease, _task) = f.staged_ack("cas-second").await;
    let first_binding: String=sqlx::query_scalar("SELECT json_array(binding_id,state,binding_revision,task_id,delivery_id,created_at,updated_at) FROM session_owner_bindings WHERE task_id=?").bind(first.to_string()).fetch_one(&f.pool).await.unwrap();
    let (binding, session) = context.binding.get().unwrap();
    let store = ReliabilityStore::new(f.pool.clone());
    let before = f.snapshot().await;
    assert_eq!(
        store
            .record_unknown_binding_commit(&context, session, binding, &Utc::now().to_rfc3339())
            .await
            .unwrap(),
        crate::storage::BindingCommit::Committed
    );
    assert_eq!(before, f.snapshot().await);
    stale_contexts(&f, &context, session, binding, &before).await;
    sqlx::query("CREATE TRIGGER g17q_tail BEFORE UPDATE ON task_admissions WHEN NEW.state='recovery_needed' BEGIN SELECT RAISE(ABORT,'g17q-tail'); END").execute(&f.pool).await.unwrap();
    assert!(
        store
            .mark_workflow_recovery(&context, session, binding, &Utc::now().to_rfc3339())
            .await
            .is_err()
    );
    assert_eq!(before, f.snapshot().await);
    sqlx::query("DROP TRIGGER g17q_tail")
        .execute(&f.pool)
        .await
        .unwrap();
    // Lost partial ACK is a modeled commit fault, not an authentication bypass.
    sqlx::query("UPDATE deliveries SET acknowledged_at=NULL WHERE delivery_id=?")
        .bind(&binding.delivery_id)
        .execute(&f.pool)
        .await
        .unwrap();
    assert_eq!(
        store
            .record_unknown_binding_commit(&context, session, binding, &Utc::now().to_rfc3339())
            .await
            .unwrap(),
        crate::storage::BindingCommit::UnknownRecorded
    );
    let unknown = f.snapshot().await;
    assert_eq!(
        store
            .record_unknown_binding_commit(&context, session, binding, &Utc::now().to_rfc3339())
            .await
            .unwrap(),
        crate::storage::BindingCommit::UnknownRecorded
    );
    assert_eq!(unknown, f.snapshot().await);
    let actual: (String, i64) = sqlx::query_as(
        "SELECT state,binding_revision FROM session_owner_bindings WHERE binding_id=?",
    )
    .bind(&binding.binding_id)
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(actual, ("unknown".into(), 2));
    let preserved: String=sqlx::query_scalar("SELECT json_array(binding_id,state,binding_revision,task_id,delivery_id,created_at,updated_at) FROM session_owner_bindings WHERE task_id=?").bind(first.to_string()).fetch_one(&f.pool).await.unwrap();
    assert_eq!(first_binding, preserved);
    f.clean().await.unwrap();
}

async fn stale_contexts(
    f: &G17Workflow,
    context: &crate::bus::QueueLeaseContext,
    session: &str,
    binding: &crate::storage::session_owner_binding::SessionOwnerBinding,
    before: &[String],
) {
    let store = ReliabilityStore::new(f.pool.clone());
    for variant in 0..8 {
        let mut stale = context.clone();
        match variant {
            0 => stale.identity.queue_revision += 1,
            1 => stale.identity.queue_id = "foreign".into(),
            2 => stale.lease_owner = uuid::Uuid::now_v7().to_string(),
            3 => stale.runtime_instance = uuid::Uuid::now_v7().to_string(),
            4 => stale.runtime_generation += 1,
            5 => stale.owner_fence += 1,
            6 => stale.identity.attempt += 1,
            _ => stale.identity.delivery_id = DeliveryId::generate(),
        };
        assert!(
            store
                .mark_workflow_recovery(&stale, session, binding, &Utc::now().to_rfc3339())
                .await
                .is_err(),
            "variant {variant}"
        );
        assert_eq!(before, f.snapshot().await, "variant {variant}");
    }
}
