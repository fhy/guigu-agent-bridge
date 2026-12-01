use super::*;
#[tokio::test]
async fn r141_g17q_principals_real_ingress_and_reload() {
    let mut f = G17Workflow::new().await;
    let original = std::fs::read_to_string(f.root.path().join("config.toml")).unwrap();
    invalid_reloads(&f, &original).await;
    let envelope = crate::models::WorkflowEnvelope {
        schema: "workflow.v1".into(),
        kind: crate::models::WorkflowKind::Dispatch,
        message_id: "denied".into(),
        from: derive_endpoint_id("worker"),
        to: derive_endpoint_id("coordinator"),
        task_id: TaskId::generate(),
        correlation_id: "same".into(),
        idempotency_key: "denied".into(),
        state: None,
        body: "not admitted".into(),
        mention: None,
    };
    for sender in ["@coordinator:example.org", "@admin:example.org"] {
        f.input
            .send(crate::matrix::InboundMatrixEvent {
                event_id: format!("$deny-{sender}"),
                room_id: "!workflow:example.org".into(),
                thread_root: None,
                sender: sender.into(),
                body: serde_json::to_string(&envelope).unwrap(),
            })
            .await
            .unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), f.dispositions.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM tasks")
            .fetch_one(&f.pool)
            .await
            .unwrap(),
        0
    );
    let denied_config=original.replace("workflow_principals=[{user_id='@coordinator:example.org',agent_id='coordinator',role='coordinator'}]","workflow_principals=[]\nallowed_users=['@coordinator:example.org']\nadmin_users=['@coordinator:example.org']");
    std::fs::write(f.root.path().join("config.toml"), denied_config).unwrap();
    f.reload.reload().await.unwrap();
    let task = f.submit("default-deny").await;
    tokio::time::timeout(std::time::Duration::from_secs(5), f.dispositions.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        f.reload
            .snapshot()
            .hot
            .workflow
            .principal("@coordinator:example.org")
            .is_none()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM tasks WHERE task_id=?")
            .bind(task.to_string())
            .fetch_one(&f.pool)
            .await
            .unwrap(),
        0
    );
    std::fs::write(f.root.path().join("config.toml"), original).unwrap();
    f.reload.reload().await.unwrap();
    let task = f.submit("allowed").await;
    let event = f.terminal(task).await;
    assert!(f.registry.get(derive_endpoint_id("worker")).is_some());
    f.clean().await.unwrap();
    assert_eq!(event.status, TaskStatus::Completed, "{event:?}");
}

async fn invalid_reloads(f: &G17Workflow, original: &str) {
    let snapshot = f.reload.snapshot();
    assert_eq!(
        snapshot
            .hot
            .workflow
            .principal("@coordinator:example.org")
            .unwrap()
            .endpoint,
        derive_endpoint_id("coordinator")
    );
    assert!(
        snapshot
            .hot
            .workflow
            .principal("@Coordinator:example.org")
            .is_none()
    );
    for candidate in [
        original.replace("agent_id='coordinator'","agent_id='missing'"),
        original.replace("role='coordinator'","role='administrator'"),
        original.replace("@coordinator:example.org","not-a-matrix-id"),
        original.replace("workflow_principals=[","workflow_principals=[{user_id='@other:example.org',agent_id='coordinator',role='coordinator'},"),
    ] {
        std::fs::write(f.root.path().join("config.toml"),candidate).unwrap();
        assert!(f.reload.reload().await.is_err());assert!(Arc::ptr_eq(&snapshot,&f.reload.snapshot()));
    }
}
