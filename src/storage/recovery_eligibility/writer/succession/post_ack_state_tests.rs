use super::*;
use crate::storage::owner_restart::guards;

async fn corrupt_authentication(c: &mut SqliteConnection, case: u8) {
    if case == 3 {
        let id = text_identity("runtime_instances", "owner").unwrap();
        assert_eq!(sqlx::query("UPDATE offline_recovery_rows SET original_digest='drifted' WHERE table_name=? AND canonical_pk=?")
            .bind(&id.table).bind(&id.key).execute(c).await.unwrap().rows_affected(), 1);
        return;
    }
    let query = match case {
        0 => "UPDATE runtime_owner_evidence SET child_snapshot='{' WHERE instance_token='owner' AND is_current=1",
        1 => "UPDATE runtime_owner_evidence SET child_snapshot=json_set(child_snapshot,'$.exclusion.observed_at','tampered') WHERE instance_token='owner' AND is_current=1",
        2 => "UPDATE task_admissions SET revision=revision+1 WHERE task_id='task-g10c'",
        4 => "UPDATE runtime_eligibility_context SET revision=revision+1,expected_b_digest='wrong' WHERE singleton=1",
        _ => "UPDATE runtime_eligibility_context SET revision=revision+1,state='held' WHERE singleton=1",
    };
    assert_eq!(sqlx::query(query).execute(c).await.unwrap().rows_affected(), 1);
}

#[tokio::test]
async fn r141_g14a_history_authentication_refuses() {
    let (f, _, _) = committed(2).await;
    let mut tx = f.pool.begin().await.unwrap();
    let baseline = snapshot(&mut tx).await;
    assert_read(&mut tx, None).await;
    for case in 0..6 {
        sqlx::query("SAVEPOINT corrupt").execute(&mut *tx).await.unwrap();
        corrupt_authentication(&mut tx, case).await;
        assert_read(&mut tx, Some("")).await;
        sqlx::query("ROLLBACK TO corrupt").execute(&mut *tx).await.unwrap();
        sqlx::query("RELEASE corrupt").execute(&mut *tx).await.unwrap();
        assert_eq!(snapshot(&mut tx).await, baseline);
        assert_read(&mut tx, None).await;
        eprintln!("G14a authentication case={case}: refused without writes, restored None");
    }
    tx.rollback().await.unwrap();
    assert_eq!(pool_snapshot(&f).await, baseline);
    cleanup(f, "G14a six authentication corruptions: rollback restored valid history").await;
}

#[tokio::test]
async fn r141_g14a_remaining_effects_refuse() {
    let (f, _, _) = committed(2).await;
    let context = crate::storage::recovery_eligibility::readback_nonadmin(&f.pool, true)
        .await.unwrap();
    let mut tx = f.pool.begin().await.unwrap();
    let baseline = snapshot(&mut tx).await;
    assert_read(&mut tx, None).await;
    for case in 0..5 {
        sqlx::query("SAVEPOINT effects").execute(&mut *tx).await.unwrap();
        foreign_parents(&mut tx).await;
        assert_read(&mut tx, None).await;
        inject_effect(&mut tx, case).await;
        // Exact old-task authentication remains valid; this is a remaining-work refusal.
        let set = contained::read(&mut tx, &context).await.unwrap();
        assert!(set.owner("owner").is_some());
        assert_read(&mut tx, Some("native-succession/history-unresolved-effect")).await;
        sqlx::query("ROLLBACK TO effects").execute(&mut *tx).await.unwrap();
        sqlx::query("RELEASE effects").execute(&mut *tx).await.unwrap();
        assert_eq!(snapshot(&mut tx).await, baseline);
        assert_read(&mut tx, None).await;
        eprintln!("G14a remaining case={case}: valid authentication, exact effect refusal, restored None");
    }
    assert_eq!(sqlx::query_scalar::<_, i64>("PRAGMA foreign_keys")
        .fetch_one(&mut *tx).await.unwrap(), 1);
    tx.rollback().await.unwrap();
    assert_eq!(pool_snapshot(&f).await, baseline);
    cleanup(f, "G14a five remaining effects: all savepoints restored, no read writes").await;
}

async fn inject_effect(c: &mut SqliteConnection, case: u8) {
    if case < 2 {
        sqlx::query("INSERT INTO task_admissions(task_id,state,revision,runtime_instance,reply_room,reply_event_id,render_version,created_at,updated_at) VALUES('foreign-task',?,1,'owner','!room:test','$request','v1','t','t')")
            .bind(if case == 0 { "recovery_needed" } else { "terminal" })
            .execute(&mut *c).await.unwrap();
    }
    let query = match case {
        0 => return,
        1 => "UPDATE delivery_dispositions SET state='outcome_unknown' WHERE delivery_id='foreign-delivery'",
        2 => "UPDATE execution_leases SET task_id='foreign-task',owner_token='successor-owner',fence=fence+1,state='active' WHERE resource_key='resource-g10c'",
        3 => "INSERT INTO agent_work_queue(queue_id,task_id,delivery_id,target_endpoint_id,room_id,sender_endpoint_id,idempotency_key,body_hash,lane,state,sequence,revision,created_at,updated_at) VALUES('foreign-queue','foreign-task','foreign-delivery','endpoint-g10c','!room:test','sender','foreign-key','hash','ordinary','queued',1,0,'t','t')",
        _ => "INSERT INTO acp_output_sets(set_id,task_id,attempt,turn,runtime_fence,room_id,render_version,state,created_at,updated_at) VALUES('foreign-output','foreign-task',1,1,'foreign-owner','!room:test','v1','assembling','t','t')",
    };
    sqlx::query(query).execute(c).await.unwrap();
}

async fn foreign_parents(c: &mut SqliteConnection) {
    for query in [
        "INSERT INTO tasks(task_id,root_task_id,from_agent,to_agent,conversation_id,text,priority,depth,hops,version) SELECT 'foreign-task','foreign-task',from_agent,to_agent,conversation_id,'foreign',1,0,0,0 FROM tasks WHERE task_id='task-g10c'",
        "INSERT INTO task_events(event_id,task_id,seq,status,timestamp,payload) VALUES('foreign-event','foreign-task',1,'completed','t','{}')",
        "INSERT INTO deliveries(delivery_id,task_id,attempt,target_endpoint_id,dispatched_at,acknowledged_at) VALUES('foreign-delivery','foreign-task',1,'endpoint-g10c','t','t')",
        "INSERT INTO delivery_dispositions(delivery_id,task_id,attempt,state) VALUES('foreign-delivery','foreign-task',1,'terminal')",
    ] {
        sqlx::query(query).execute(&mut *c).await.unwrap();
    }
}

#[tokio::test]
async fn r141_g14a_completed_history_reads() {
    for mode in 0..3 {
        let (f, source, proof) = committed(mode).await;
        let context = crate::storage::recovery_eligibility::readback_nonadmin(&f.pool, true)
            .await.unwrap();
        let before = pool_snapshot(&f).await;
        for _ in 0..2 {
            let mut tx = f.pool.begin().await.unwrap();
            assert_read(&mut tx, None).await;
            if let Some(expected) = &source.post_ack {
                assert!(!guards::work_clear(&mut tx).await.unwrap());
                let actual = history::read_contained(&mut tx, &source.owner.token, &context)
                    .await.unwrap().unwrap();
                assert_eq!(actual.attempt.identity, expected.attempt.identity);
                assert_eq!(actual.attempt.fingerprint, expected.attempt.fingerprint);
                assert_eq!(actual.attempt.acknowledged_at, expected.attempt.acknowledged_at);
                assert_eq!(actual.attempt.admission_state, "recovery_needed");
                assert_eq!(actual.attempt.disposition_state, "outcome_unknown");
                assert_eq!(actual.attempt.disposition_reason.as_deref(), Some("recovery_needed"));
            }
            tx.rollback().await.unwrap();
            assert!(confirmed(&f.root.path().join("state.db"), &source, &proof).await.unwrap());
            assert_eq!(pool_snapshot(&f).await, before);
        }
        cleanup(f, &format!("G14a history mode={mode}: two stable reads None, no writes, confirmed")).await;
    }
}

async fn assert_read(c: &mut SqliteConnection, expected: Option<&str>) {
    let before = snapshot(c).await;
    let count = changes(c).await;
    let result = state::read(c).await;
    match expected {
        None => assert_eq!(result.unwrap(), None),
        Some(reason) => {
            let error = result.unwrap_err();
            assert!(matches!(&error, sqlx::Error::Protocol(actual)
                if reason.is_empty() || actual == reason), "{error}");
            eprintln!("G14a State refusal: {error}");
        }
    }
    assert_eq!(changes(c).await, count);
    assert_eq!(snapshot(c).await, before);
}
