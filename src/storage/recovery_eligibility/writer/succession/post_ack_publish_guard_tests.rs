use super::*;
use crate::storage::owner_restart::guards;

async fn output_publish_refuses() {
    let (f, state, proof) = source(2).await;
    let s = RecoveryScope::new(scope(&state).context(), EffectDomain::Matrix,
        Some(crate::storage::recovery_eligibility::LiveFence {
            component: "MatrixSync".into(), owner: "owner".into(), epoch: f.epoch,
        }));
    let mut tx = writer::begin(&f.pool, Some(&s)).await.unwrap();
    sqlx::query(output_sql()).execute(&mut *tx).await.unwrap();
    writer::inserted(&mut tx, Some(&s), &text_identity("acp_output_sets", "g13b-output").unwrap())
        .await.unwrap();
    readback::inventory(&mut tx, &s.context()).await.unwrap();
    tx.commit().await.unwrap();
    let before = pool_snapshot(&f).await;
    let calls = Cell::new(0);
    let error = publish(&f.pool, &state, &proof, &[], || {
        calls.set(calls.get() + 1);
        Ok(())
    }).await.unwrap_err();
    assert_eq!(calls.get(), 1);
    assert!(matches!(&error, sqlx::Error::Protocol(s) if s == "native-succession/business-effects"), "{error}");
    assert_eq!(pool_snapshot(&f).await, before);
    assert!(!confirmed(&f.root.path().join("state.db"), &state, &proof).await.unwrap());
    let mut c = f.pool.acquire().await.unwrap();
    assert_eq!(state::read(&mut c).await.unwrap().unwrap(), state);
    readback::inventory(&mut c, &s.context()).await.unwrap();
    drop(c);
    cleanup(f, "G13b classified output: final business-effects refusal and full rollback").await;
}

fn output_sql() -> &'static str {
    "INSERT INTO acp_output_sets(set_id,task_id,attempt,turn,runtime_fence,room_id,render_version,state,created_at,updated_at) VALUES('g13b-output','task-g10c',1,1,'owner','!room:test','v1','assembling','t','t')"
}

async fn inject(c: &mut SqliteConnection, case: u8) {
    let query = match case {
        0 => "INSERT INTO execution_leases(resource_key,task_id,owner_token,fence,state,acquired_at,heartbeat_at,expires_at) VALUES('foreign-resource','foreign-task','foreign-owner',1,'active','t','t','t')",
        1 => "UPDATE execution_leases SET task_id='foreign-task',owner_token='successor-owner',fence=fence+1,state='active' WHERE resource_key='resource-g10c'",
        2 => "INSERT INTO agent_work_queue(queue_id,task_id,delivery_id,target_endpoint_id,room_id,sender_endpoint_id,idempotency_key,body_hash,lane,state,sequence,revision,created_at,updated_at) VALUES('foreign-queue','foreign-task','foreign-delivery','endpoint-g10c','!room:test','sender','foreign-key','hash','ordinary','queued',1,0,'t','t')",
        3 => output_sql(),
        4 => "INSERT INTO sessions(session_id,endpoint_id,conversation_id,cwd,backend_id,protocol_version,state,created_at,updated_at) VALUES('foreign-session','endpoint-g10c','conversation-g10c','/foreign','backend',1,'ready','t','t')",
        _ => "INSERT INTO deliveries(delivery_id,task_id,attempt,target_endpoint_id,dispatched_at,acknowledged_at) VALUES('shared-delivery','foreign-task',2,'endpoint-g10c','t','t')",
    };
    sqlx::query(query).execute(&mut *c).await.unwrap();
    if case == 5 {
        sqlx::query("INSERT INTO delivery_dispositions(delivery_id,task_id,attempt,state,session_id) VALUES('shared-delivery','foreign-task',2,'outcome_unknown','session-g10c')")
            .execute(&mut *c).await.unwrap();
    }
}

async fn foreign_rows(c: &mut SqliteConnection) {
    for query in [
        "INSERT INTO tasks(task_id,root_task_id,from_agent,to_agent,conversation_id,text,priority,depth,hops,version) SELECT 'foreign-task','foreign-task',from_agent,to_agent,conversation_id,'foreign',1,0,0,0 FROM tasks WHERE task_id='task-g10c'",
        "INSERT INTO task_events(event_id,task_id,seq,status,timestamp,payload) VALUES('foreign-event','foreign-task',1,'completed','t','{}')",
        "INSERT INTO deliveries(delivery_id,task_id,attempt,target_endpoint_id,dispatched_at,acknowledged_at) VALUES('foreign-delivery','foreign-task',1,'endpoint-g10c','t','t')",
        "INSERT INTO delivery_dispositions(delivery_id,task_id,attempt,state,session_id) VALUES('foreign-delivery','foreign-task',1,'terminal','session-g10c')",
    ] {
        sqlx::query(query).execute(&mut *c).await.unwrap();
    }
}

#[tokio::test]
async fn r141_g13b_remaining_work_refuses() {
    let (f, state, _) = committed(2).await;
    let context = crate::storage::recovery_eligibility::readback_nonadmin(&f.pool, true)
        .await.unwrap();
    let mut c = f.pool.acquire().await.unwrap();
    sqlx::query("BEGIN IMMEDIATE").execute(&mut *c).await.unwrap();
    let base = snapshot(&mut c).await;
    let set = contained::read(&mut c, &context).await.unwrap();
    assert!(set.owner(&state.owner.token).is_some());
    assert!(!guards::work_clear(&mut c).await.unwrap());
    assert!(rows::invocations_clear(&mut c).await.is_err());
    assert!(guards::work_clear_contained(&mut c, &set).await.unwrap());
    rows::invocations_clear_contained(&mut c, &set).await.unwrap();
    for case in 0..6 {
        sqlx::query("SAVEPOINT remaining").execute(&mut *c).await.unwrap();
        foreign_rows(&mut c).await;
        inject(&mut c, case).await;
        let before = snapshot(&mut c).await;
        let count = changes(&mut c).await;
        let set = contained::read(&mut c, &context).await.unwrap();
        if case < 4 {
            assert!(!guards::work_clear_contained(&mut c, &set).await.unwrap(), "case={case}");
        } else {
            let error = rows::invocations_clear_contained(&mut c, &set).await.unwrap_err();
            assert!(matches!(&error, sqlx::Error::Protocol(s) if s == "native-succession/unresolved-invocation-or-effect"), "{error}");
        }
        assert_eq!(changes(&mut c).await, count);
        assert_eq!(snapshot(&mut c).await, before);
        sqlx::query("ROLLBACK TO remaining").execute(&mut *c).await.unwrap();
        sqlx::query("RELEASE remaining").execute(&mut *c).await.unwrap();
        assert_eq!(snapshot(&mut c).await, base);
    }
    sqlx::query("ROLLBACK").execute(&mut *c).await.unwrap();
    drop(c);
    cleanup(f, "G13b six remaining-work/session cases: zero writes, savepoints restored").await;
    output_publish_refuses().await;
}
