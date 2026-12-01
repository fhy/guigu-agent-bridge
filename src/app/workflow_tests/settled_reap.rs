use super::*;

pub(super) async fn reap_settled_history(f: &G17Workflow, first: TaskId, second: TaskId) {
    let binding = crate::storage::session_owner_binding::SessionOwnerBinding::from_row(
        &sqlx::query("SELECT * FROM session_owner_bindings WHERE task_id=?")
            .bind(first.to_string())
            .fetch_one(&f.pool)
            .await
            .unwrap(),
    )
    .unwrap();
    let (queue_id, revision, owner): (String, i64, String) = sqlx::query_as(
        "SELECT queue_id,revision,runtime_owner FROM agent_work_queue WHERE task_id=?",
    )
    .bind(first.to_string())
    .fetch_one(&f.pool)
    .await
    .unwrap();
    let context = crate::bus::QueueLeaseContext {
        identity: crate::bus::WorkflowQueueIdentity {
            task_id: first,
            delivery_id: binding.delivery_id.parse().unwrap(),
            attempt: binding.attempt.try_into().unwrap(),
            queue_id,
            queue_revision: revision,
        },
        binding: Arc::new(std::sync::OnceLock::new()),
        resource_key: binding.resource_key.clone(),
        lease_owner: owner,
        owner_fence: binding.owner_fence,
        runtime_instance: binding.runtime_instance.clone(),
        runtime_generation: binding.runtime_generation,
        expires_at: String::new(),
    };
    let successor:String=sqlx::query_scalar("SELECT json_array(binding_id,state,binding_revision,task_id,delivery_id,created_at,updated_at) FROM session_owner_bindings WHERE task_id=?").bind(second.to_string()).fetch_one(&f.pool).await.unwrap();
    let before = f.snapshot().await;
    let proof = f.dispatcher.reap_workflow_binding(&binding).await.unwrap();
    assert_eq!(
        before,
        f.snapshot().await,
        "child join alone writes no history"
    );
    ReliabilityStore::new(f.pool.clone())
        .reap_workflow_binding(&context, &binding, &proof, &Utc::now().to_rfc3339())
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
    let after:String=sqlx::query_scalar("SELECT json_array(binding_id,state,binding_revision,task_id,delivery_id,created_at,updated_at) FROM session_owner_bindings WHERE task_id=?").bind(second.to_string()).fetch_one(&f.pool).await.unwrap();
    assert_eq!(
        successor, after,
        "positive reap affects only the exact historical attempt"
    );
}
