use super::*;

pub(super) async fn corrupt_and_restore(f: &tests::Fixture, scope: &RecoveryScope) {
    let before = pool_snapshot(f).await;
    let record: String = sqlx::query_scalar("SELECT child_snapshot FROM runtime_owner_evidence WHERE instance_token='owner' AND is_current=1")
        .fetch_one(&f.pool).await.unwrap();
    let watermark: String = sqlx::query_scalar("SELECT watermark FROM matrix_recovery_control WHERE control_id=1")
        .fetch_one(&f.pool).await.unwrap();
    for (corrupt, restore, value) in [
        ("UPDATE runtime_owner_evidence SET child_snapshot='{' WHERE instance_token='owner' AND is_current=1",
         "UPDATE runtime_owner_evidence SET child_snapshot=? WHERE instance_token='owner' AND is_current=1", Some(&record)),
        ("UPDATE task_admissions SET revision=revision+1",
         "UPDATE task_admissions SET revision=revision-1", None),
        ("UPDATE matrix_recovery_control SET watermark='context-mismatch' WHERE control_id=1",
         "UPDATE matrix_recovery_control SET watermark=? WHERE control_id=1", Some(&watermark)),
    ] {
        sqlx::query(corrupt).execute(&f.pool).await.unwrap();
        assert_errors(f, scope.clone()).await;
        if let Some(value) = value {
            sqlx::query(restore).bind(value).execute(&f.pool).await.unwrap();
        } else {
            sqlx::query(restore).execute(&f.pool).await.unwrap();
        }
        assert_eq!(pool_snapshot(f).await, before);
        assert_reads(f, Some(scope.clone()), true, true).await;
        eprintln!("G14b committed corruption refused by all three readers and baseline restored: {corrupt}");
    }
}

pub(super) async fn assert_errors(f: &tests::Fixture, scope: RecoveryScope) {
    let baseline = pool_snapshot(f).await;
    let reliability = ReliabilityStore::with_recovery(f.pool.clone(), scope.clone());
    let runtime = SqliteRuntimeStore::new_scoped(f.pool.clone(), Some(scope));
    assert!(reliability.classify_admissions(1).await.is_err());
    assert!(runtime.counts_at(chrono::Utc::now()).await.is_err());
    assert!(runtime.recovery_snapshot(chrono::Utc::now(), 1).await.is_err());
    assert_eq!(pool_snapshot(f).await, baseline);
}

pub(super) async fn foreign_work(f: &tests::Fixture) {
    let mut tx = f.pool.begin().await.unwrap();
    for (task, delivery, resource, admission, continuation, lease) in [
        (FOREIGN, "20000000-0000-4000-8000-000000000002", "resource-foreign", "dispatching", "recovery_needed", "recovery_needed"),
        (READY, "30000000-0000-4000-8000-000000000002", "resource-ready", "ready", "ready", "active"),
    ] {
        sqlx::query("INSERT INTO tasks(task_id,root_task_id,from_agent,to_agent,conversation_id,text,priority,depth,hops,version) SELECT ?,?,from_agent,to_agent,conversation_id,text,priority,depth,hops,version FROM tasks WHERE task_id=?")
            .bind(task).bind(task).bind(TASK).execute(&mut *tx).await.unwrap();
        sqlx::query("INSERT INTO deliveries(delivery_id,task_id,attempt,target_endpoint_id,dispatched_at,acknowledged_at) SELECT ?,?,1,target_endpoint_id,dispatched_at,acknowledged_at FROM deliveries WHERE delivery_id=?")
            .bind(delivery).bind(task).bind(DELIVERY).execute(&mut *tx).await.unwrap();
        sqlx::query("INSERT INTO task_admissions(task_id,state,revision,runtime_instance,created_at,updated_at) SELECT ?,?,1,NULL,created_at,updated_at FROM task_admissions WHERE task_id=?")
            .bind(task).bind(admission).bind(TASK).execute(&mut *tx).await.unwrap();
        sqlx::query("INSERT INTO execution_leases(resource_key,task_id,owner_token,fence,state,acquired_at,heartbeat_at,expires_at) SELECT ?,?,'foreign-lease-owner',1,?,acquired_at,heartbeat_at,'2999-01-01T00:00:00Z' FROM execution_leases WHERE resource_key=?")
            .bind(resource).bind(task).bind(lease).bind(RESOURCE).execute(&mut *tx).await.unwrap();
        sqlx::query("INSERT INTO task_continuations(task_id,resource_key,delivery_id,lease_fence,revision,state,next_turn,completed_turns,consecutive_no_progress,next_prompt,started_at,heartbeat_at,last_progress_at,observed_output_bytes) SELECT ?,?,?,1,1,?,next_turn,completed_turns,consecutive_no_progress,next_prompt,started_at,heartbeat_at,last_progress_at,observed_output_bytes FROM task_continuations WHERE task_id=?")
            .bind(task).bind(resource).bind(delivery).bind(continuation).bind(TASK)
            .execute(&mut *tx).await.unwrap();
    }
    tx.commit().await.unwrap();
}

pub(super) async fn check_read_helper(f: &tests::Fixture, scope: &RecoveryScope) {
    let expected: Snapshot = pool_snapshot(f).await.into_iter()
        .filter(|row| row.0 != "runtime_eligibility_context").collect();
    // A fresh one-connection pool makes total_changes comparable across helper calls.
    let pool = sqlx::sqlite::SqlitePoolOptions::new().max_connections(1)
        .connect_with(sqlx::sqlite::SqliteConnectOptions::new()
            .filename(f.root.path().join("state.db")).foreign_keys(true)).await.unwrap();
    let before: i64 = sqlx::query_scalar("SELECT total_changes()")
        .fetch_one(&pool).await.unwrap();
    let (mut tx, contained) = writer::begin_contained_read(&pool, Some(scope)).await.unwrap();
    assert!(contained.unwrap().task(TASK));
    assert_eq!(classified::snapshot(&mut tx).await, expected);
    assert_eq!(changes(&mut tx).await, before);
    tx.rollback().await.unwrap();
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT total_changes()")
        .fetch_one(&pool).await.unwrap(), before);
    pool.close().await;
}

pub(super) async fn assert_reads(
    f: &tests::Fixture, scope: Option<RecoveryScope>, optional: bool, covered: bool,
) {
    let reliability = match &scope {
        Some(scope) => ReliabilityStore::with_recovery(f.pool.clone(), scope.clone()),
        None => ReliabilityStore::new(f.pool.clone()),
    };
    let runtime = SqliteRuntimeStore::new_scoped(f.pool.clone(), scope);
    let before = pool_snapshot(f).await;
    let admissions = reliability.classify_admissions(1).await.unwrap();
    assert!(!admissions.blocked && admissions.eligible.is_empty());
    assert_eq!(admissions.covered, if covered { vec![TASK.to_owned()] } else { vec![] });
    let expected = u64::from(optional && !covered);
    assert_eq!(runtime.counts().await.unwrap(), RuntimeCounts {
        recovery_backlog: expected, ..RuntimeCounts::default()
    });
    let snapshot = runtime.recovery_snapshot(chrono::Utc::now(), 1).await.unwrap();
    assert!(snapshot.ready.is_empty());
    assert_eq!(snapshot.ambiguous, if expected == 1 { vec![TASK.parse().unwrap()] } else { vec![] });
    assert_eq!(pool_snapshot(f).await, before);
}

async fn seed_entities(c: &mut SqliteConnection, at: &str) {
    sqlx::query("INSERT INTO conversations(conversation_id,participants_json) VALUES(?,'[]')")
        .bind("10000000-0000-4000-8000-000000000004").execute(&mut *c).await.unwrap();
    sqlx::query("INSERT INTO agents(endpoint_id,agent_id,transport,enabled,capabilities_json) VALUES(?,'agent-g14b','acp',1,'[]')")
        .bind(ENDPOINT).execute(&mut *c).await.unwrap();
    sqlx::query("INSERT INTO sessions(session_id,endpoint_id,conversation_id,cwd,backend_id,protocol_version,state,created_at,updated_at) VALUES(?,?,?,?,'g14b@1',1,'ready',?,?)")
        .bind(SESSION).bind(ENDPOINT).bind("10000000-0000-4000-8000-000000000004")
        .bind("/synthetic/g14b").bind(at).bind(at).execute(&mut *c).await.unwrap();
    sqlx::query("INSERT INTO tasks(task_id,root_task_id,from_agent,to_agent,conversation_id,text,priority,depth,hops,version) VALUES(?,?,?,?,'10000000-0000-4000-8000-000000000004','fixture',1,0,0,0)")
        .bind(TASK).bind(TASK).bind(ENDPOINT).bind(ENDPOINT)
        .execute(&mut *c).await.unwrap();
}

pub(super) async fn seed_ack(c: &mut SqliteConnection, owner: &Owner) -> AcpAttemptIdentity {
    let at = chrono::Utc::now().to_rfc3339();
    let expires = (chrono::Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
    seed_entities(c, &at).await;
    let identity = AcpAttemptIdentity::new(
        TASK.into(), DELIVERY.into(), 1, ENDPOINT.into(), SessionOwnerBinding::digest(SESSION),
        owner.token.clone(), owner.generation, RESOURCE.into(), "lease-owner-g14b".into(),
        1, 20, 110, owner.boot.clone(), "child-executable-g14b".into(), 0, 0,
    );
    sqlx::query("INSERT INTO task_admissions(task_id,state,revision,runtime_instance,created_at,updated_at) VALUES(?,'dispatching',1,?,?,?)")
        .bind(TASK).bind(&owner.token).bind(&at).bind(&at)
        .execute(&mut *c).await.unwrap();
    sqlx::query("INSERT INTO deliveries(delivery_id,task_id,attempt,target_endpoint_id,dispatched_at,acknowledged_at) VALUES(?,?,1,?,?,?)")
        .bind(DELIVERY).bind(TASK).bind(ENDPOINT).bind(&at).bind(&at)
        .execute(&mut *c).await.unwrap();
    sqlx::query("INSERT INTO delivery_dispositions(delivery_id,task_id,attempt,state,session_id,child_fingerprint) VALUES(?,?,1,'acknowledged',?,?)")
        .bind(DELIVERY).bind(TASK).bind(SESSION).bind(identity.serialize().unwrap())
        .execute(&mut *c).await.unwrap();
    sqlx::query("INSERT INTO execution_leases(resource_key,task_id,owner_token,fence,state,acquired_at,heartbeat_at,expires_at) VALUES(?,?,?,1,'recovery_needed',?,?,?)")
        .bind(RESOURCE).bind(TASK).bind("lease-owner-g14b").bind(&at).bind(&at).bind(&expires)
        .execute(&mut *c).await.unwrap();
    identity
}
