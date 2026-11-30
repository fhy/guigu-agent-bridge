use super::*;

pub(super) async fn identity_refusals(
    f: &tests::Fixture, store: &ReliabilityStore, token: &str, gate: &AcpSpawnGate,
) {
    let baseline = pool_snapshot(f).await;
    let wrong = AcpSpawnGate::for_generation("wrong-generation");
    wrong.close_and_join().await;
    wrong.reap_transports().await;
    assert!(!finish(store, token, &wrong).await.unwrap());
    assert_eq!(pool_snapshot(f).await, baseline);
    let mut evidence = RuntimeOwnerEvidence::capture().unwrap();
    evidence.proc_starttime += 1;
    assert!(!store.finish_controlled_stop(token, &chrono::Utc::now().to_rfc3339(),
        &evidence, &gate.joined_children().unwrap()).await.unwrap());
    assert_eq!(pool_snapshot(f).await, baseline);
    let record: String = sqlx::query_scalar("SELECT child_snapshot FROM runtime_owner_evidence WHERE instance_token='owner' AND is_current=1")
        .fetch_one(&f.pool).await.unwrap();
    sqlx::query("UPDATE runtime_owner_evidence SET child_snapshot='{' WHERE instance_token='owner' AND is_current=1")
        .execute(&f.pool).await.unwrap();
    let injected = pool_snapshot(f).await;
    assert!(finish(store, token, gate).await.is_err());
    assert_eq!(pool_snapshot(f).await, injected);
    sqlx::query("UPDATE runtime_owner_evidence SET child_snapshot=? WHERE instance_token='owner' AND is_current=1")
        .bind(record).execute(&f.pool).await.unwrap();
    assert_eq!(pool_snapshot(f).await, baseline);
    assert!(wrong.reserve().is_none() && wrong.joined_children().is_some());
}

pub(super) async fn strict_prepare_refuses(
    f: &tests::Fixture, store: &ReliabilityStore, scope: &RecoveryScope,
    token: &str, gate: &AcpSpawnGate,
) {
    let fingerprint = RuntimeOwnerEvidence::fingerprint().unwrap();
    let evidence = RuntimeOwnerEvidence::capture().unwrap();
    let now = chrono::Utc::now().to_rfc3339();
    let mut tx = writer::begin(&f.pool, Some(scope)).await.unwrap();
    let before = snapshot(&mut tx).await;
    let count = changes(&mut tx).await;
    let set = writer::contained_for_scope(&mut tx, Some(scope)).await.unwrap().unwrap();
    assert!(owner_restart::guards::work_clear_contained(&mut tx, &set).await.unwrap());
    assert!(store.prepare_controlled_stop(&mut tx, token, &now, &evidence,
        &gate.joined_children().unwrap(), &fingerprint).await.unwrap().is_none());
    assert_eq!(changes(&mut tx).await, count);
    assert_eq!(snapshot(&mut tx).await, before);
    tx.rollback().await.unwrap();
}

pub(super) async fn foreign_refusal(
    f: &tests::Fixture, store: &ReliabilityStore, token: &str, gate: &AcpSpawnGate, case: u8,
) {
    let baseline = pool_snapshot(f).await;
    let lease: (String, String, i64, String) = sqlx::query_as("SELECT task_id,owner_token,fence,state FROM execution_leases WHERE resource_key='resource-g10c'")
        .fetch_one(&f.pool).await.unwrap();
    let mut tx = f.pool.begin().await.unwrap();
    sqlx::query("INSERT INTO tasks(task_id,root_task_id,from_agent,to_agent,conversation_id,text,priority,depth,hops,version) SELECT 'g14c-foreign','g14c-foreign',from_agent,to_agent,conversation_id,'foreign',1,0,0,0 FROM tasks WHERE task_id='task-g10c'")
        .execute(&mut *tx).await.unwrap();
    let inject = match case {
        0 => "INSERT INTO execution_leases(resource_key,task_id,owner_token,fence,state,acquired_at,heartbeat_at,expires_at) VALUES('g14c-resource','g14c-foreign','foreign-owner',1,'active','t','t','t')",
        1 => "UPDATE execution_leases SET task_id='g14c-foreign',owner_token='foreign-owner',fence=fence+1,state='active' WHERE resource_key='resource-g10c'",
        2 => "INSERT INTO deliveries(delivery_id,task_id,attempt,target_endpoint_id,dispatched_at) VALUES('g14c-delivery','g14c-foreign',1,'endpoint-g10c','t')",
        _ => "INSERT INTO acp_output_sets(set_id,task_id,attempt,turn,runtime_fence,room_id,render_version,state,created_at,updated_at) VALUES('g14c-output','g14c-foreign',1,1,'foreign-owner','!room:test','v1','assembling','t','t')",
    };
    sqlx::query(inject).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    let injected = pool_snapshot(f).await;
    assert!(!finish(store, token, gate).await.unwrap(), "foreign case={case}");
    assert_eq!(pool_snapshot(f).await, injected);
    let mut tx = f.pool.begin().await.unwrap();
    if case == 1 {
        sqlx::query("UPDATE execution_leases SET task_id=?,owner_token=?,fence=?,state=? WHERE resource_key='resource-g10c'")
            .bind(lease.0).bind(lease.1).bind(lease.2).bind(lease.3).execute(&mut *tx).await.unwrap();
    } else {
        let restore = match case {
            0 => "DELETE FROM execution_leases WHERE resource_key='g14c-resource'",
            2 => "DELETE FROM deliveries WHERE delivery_id='g14c-delivery'",
            _ => "DELETE FROM acp_output_sets WHERE set_id='g14c-output'",
        };
        sqlx::query(restore).execute(&mut *tx).await.unwrap();
    }
    sqlx::query("DELETE FROM tasks WHERE task_id='g14c-foreign'").execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(pool_snapshot(f).await, baseline);
    eprintln!("G14c foreign case={case}: real finish false, no writes, exact baseline restored");
}

pub(super) async fn assert_original(f: &tests::Fixture, original: &Snapshot) {
    let after = pool_snapshot(f).await;
    for row in original {
        assert!(after.contains(row), "original row changed: {} {}", row.0, row.1);
    }
}

pub(super) async fn assert_no_live(f: &tests::Fixture) {
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM runtime_instances WHERE state IN ('active','stopping')")
        .fetch_one(&f.pool).await.unwrap(), 0);
}

pub(super) async fn assert_stopped(
    f: &tests::Fixture, store: &ReliabilityStore, scope: &RecoveryScope,
    token: &str, gate: &AcpSpawnGate, mode: u8,
) {
    let before = pool_snapshot(f).await;
    assert!(finish(store, token, gate).await.unwrap());
    assert_eq!(pool_snapshot(f).await, before);
    let mut tx = writer::begin(&f.pool, Some(scope)).await.unwrap();
    let count = changes(&mut tx).await;
    let set = writer::contained_for_scope(&mut tx, Some(scope)).await.unwrap().unwrap();
    let current: (String, String, String, i64) = sqlx::query_as("SELECT r.state,e.state,e.barrier_state,e.evidence_revision FROM runtime_instances r JOIN runtime_owner_evidence e USING(instance_token) WHERE r.instance_token=? AND e.is_current=1")
        .bind(token).fetch_one(&mut *tx).await.unwrap();
    assert_eq!(current, ("stopped".into(), "observing".into(), "closed_joined".into(), 3));
    let chain: Vec<(i64, String, i64)> = sqlx::query_as("SELECT evidence_revision,state,is_current FROM runtime_owner_evidence WHERE instance_token=? ORDER BY evidence_revision")
        .bind(token).fetch_all(&mut *tx).await.unwrap();
    assert_eq!(chain, vec![(1, "live".into(), 0), (2, "scan_pending".into(), 0), (3, "observing".into(), 1)]);
    assert_eq!(owner_restart::restart_eligible(&mut tx, token).await.unwrap(), mode == 0);
    assert!(owner_restart::restart_eligible_contained(&mut tx, token, &set).await.unwrap());
    assert!(!owner_restart::restart_eligible(&mut tx, "owner").await.unwrap());
    assert!(!owner_restart::restart_eligible_contained(&mut tx, "owner", &set).await.unwrap());
    readback::inventory(&mut tx, &scope.context()).await.unwrap();
    assert_eq!(changes(&mut tx).await, count);
    tx.rollback().await.unwrap();
    assert_eq!(pool_snapshot(f).await, before);
}

pub(super) async fn store(f: &tests::Fixture) -> (ReliabilityStore, RecoveryScope) {
    let context = crate::storage::recovery_eligibility::readback_nonadmin(&f.pool, true)
        .await.unwrap();
    let scope = RecoveryScope::new(context, EffectDomain::Local, None);
    (ReliabilityStore::with_recovery(f.pool.clone(), scope.clone()), scope)
}

pub(super) async fn stopping(store: &ReliabilityStore, token: &str) -> AcpSpawnGate {
    let fingerprint = RuntimeOwnerEvidence::fingerprint().unwrap();
    let evidence = RuntimeOwnerEvidence::capture().unwrap();
    assert!(store.begin_runtime_with_evidence(token, &fingerprint,
        &chrono::Utc::now().to_rfc3339(), &evidence).await.unwrap());
    assert!(store.stopping_runtime(token, &chrono::Utc::now().to_rfc3339()).await.unwrap());
    let gate = AcpSpawnGate::for_generation(token);
    gate.close_and_join().await;
    gate.reap_transports().await;
    assert!(gate.joined_children().is_some());
    assert!(gate.reserve().is_none());
    gate
}

pub(super) async fn finish(
    store: &ReliabilityStore, token: &str, gate: &AcpSpawnGate,
) -> Result<bool, ReliabilityError> {
    let evidence = RuntimeOwnerEvidence::capture().unwrap();
    store.finish_controlled_stop(token, &chrono::Utc::now().to_rfc3339(),
        &evidence, &gate.joined_children().unwrap()).await
}
