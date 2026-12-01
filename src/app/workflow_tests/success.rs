use super::*;
#[tokio::test]
async fn r141_g17q_binding_settled_bound_reuse() {
    let mut f = G17Workflow::new().await;
    let first = f.submit("first").await;
    let first_event = f.terminal(first).await;
    let before: Vec<String>=sqlx::query_scalar("SELECT json_array(binding_id,task_id,delivery_id,state,binding_revision,created_at,updated_at) FROM session_owner_bindings ORDER BY binding_id").fetch_all(&f.pool).await.unwrap();
    let first_snapshot = f.snapshot().await;
    assert_eq!(f.output.drain_once().await.unwrap(), 1);
    f.outbox.drain_once().await.unwrap();
    let second = f.submit("second").await;
    let second_event = f.terminal(second).await;
    let bindings:Vec<(String,String,String,i64)>=sqlx::query_as("SELECT binding_id,session_id_digest,state,binding_revision FROM session_owner_bindings ORDER BY created_at,binding_id").fetch_all(&f.pool).await.unwrap();
    let preserved: Vec<String>=sqlx::query_scalar("SELECT json_array(binding_id,task_id,delivery_id,state,binding_revision,created_at,updated_at) FROM session_owner_bindings WHERE task_id=? ORDER BY binding_id").bind(first.to_string()).fetch_all(&f.pool).await.unwrap();
    let queues: Vec<(String, i64)> =
        sqlx::query_as("SELECT state,revision FROM agent_work_queue ORDER BY sequence")
            .fetch_all(&f.pool)
            .await
            .unwrap();
    if second_event.status != TaskStatus::Completed {
        eprintln!("first-state: {first_snapshot:#?}");
    }
    f.outbox.drain_once().await.unwrap();
    let delivered_second = f.output.drain_once().await.unwrap();
    let replies = f.replies_sent.0.lock().unwrap().clone();
    let prompts = std::fs::read_to_string(f.root.path().join("prompts")).unwrap_or_default();
    let before_replay = f.snapshot().await;
    f.submit_task("first", first).await;
    // Consume both original admission dispositions and the actual replay disposition.
    for _ in 0..3 {
        tokio::time::timeout(std::time::Duration::from_secs(5), f.dispositions.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    assert_eq!(f.outbox.drain_once().await.unwrap(), 0);
    assert_eq!(before_replay, f.snapshot().await);
    assert_eq!(
        prompts,
        std::fs::read_to_string(f.root.path().join("prompts")).unwrap_or_default()
    );
    assert_eq!(replies, *f.replies_sent.0.lock().unwrap());
    assert!(
        replies
            .iter()
            .all(|(_, body)| body.contains("Hello, world")),
        "{replies:?}"
    );
    assert_eq!(
        replies
            .iter()
            .map(|(event, _)| event.as_str())
            .collect::<Vec<_>>(),
        vec!["$first", "$second"]
    );
    super::settled_reap::reap_settled_history(&f, first, second).await;
    f.clean().await.unwrap();
    assert_eq!(delivered_second, 1);
    assert_eq!(replies.len(), 2, "{replies:?}");
    assert_eq!(prompts.lines().count(), 2);
    assert_eq!(first_event.status, TaskStatus::Completed, "{first_event:?}");
    assert_eq!(
        second_event.status,
        TaskStatus::Completed,
        "{second_event:?}"
    );
    assert_eq!(bindings.len(), 2);
    assert_ne!(bindings[0].0, bindings[1].0);
    assert_eq!(bindings[0].1, bindings[1].1);
    assert!(bindings.iter().all(|b| b.2 == "bound" && b.3 == 1));
    assert_eq!(before, preserved);
    assert!(queues.iter().all(|q| q.0 == "completed"));
}

#[tokio::test]
async fn r141_g17q_binding_scoped_delivery() {
    let mut f = G17Workflow::configured(true).await;
    for name in ["classified-first", "classified-second"] {
        let task = f.submit(name).await;
        let disposition =
            tokio::time::timeout(std::time::Duration::from_secs(10), f.dispositions.recv())
                .await
                .unwrap()
                .unwrap();
        if disposition.is_err() {
            let facts = f.snapshot().await;
            f.clean().await.unwrap();
            panic!("scoped ingress {disposition:?}; {facts:#?}");
        }
        let event = f.terminal(task).await;
        if event.status != TaskStatus::Completed {
            eprintln!("scoped facts: {:#?}", f.snapshot().await);
        }
        assert_eq!(event.status, TaskStatus::Completed, "{event:?}");
        assert_eq!(f.output.drain_once().await.unwrap(), 1);
    }
    let rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM offline_recovery_rows WHERE table_name='session_owner_bindings'",
    )
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(rows, 2);
    assert_eq!(f.replies_sent.0.lock().unwrap().len(), 2);
    f.clean().await.unwrap();
}
