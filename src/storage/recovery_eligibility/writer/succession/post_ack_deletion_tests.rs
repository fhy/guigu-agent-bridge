use super::*;

async fn receipt(c: &mut SqliteConnection, original: &(Vec<String>, Vec<String>)) {
    let stored: String = sqlx::query_scalar("SELECT snapshot_json FROM offline_recovery_workspace_deletions WHERE table_name='workspace_claims'")
        .fetch_one(&mut *c).await.unwrap();
    assert_eq!(stored, serde_json::to_string(original).unwrap());
    let value = |name: &str| &original.1[original.0.iter().position(|n| n == name).unwrap()];
    assert_eq!(value("state"), "text:7265636F766572795F6E6565646564");
    assert_eq!(value("revision"), "integer:32");
}

async fn rollback_fault(f: &tests::Fixture, state: &State) {
    let s = scope(state);
    let mut tx = writer::begin(&f.pool, Some(&s)).await.unwrap();
    let before = snapshot(&mut tx).await;
    let id = text_identity("workspace_claims", "claim-g11a").unwrap();
    let original = inventory::values(&mut tx, &id).await.unwrap();
    sqlx::query("CREATE TRIGGER g15r1_fault BEFORE DELETE ON workspace_claims WHEN OLD.claim_id='claim-g11a' BEGIN SELECT RAISE(ABORT,'g15r1-after-receipt'); END")
        .execute(&mut *tx).await.unwrap();
    let count = changes(&mut tx).await;
    let error = contain_and_readback(&mut tx, &s, &state.owner, state.post_ack.as_ref().unwrap(), NOW)
        .await.unwrap_err();
    assert_eq!(error.as_database_error().unwrap().message(), "g15r1-after-receipt");
    assert!(changes(&mut tx).await > count);
    receipt(&mut tx, &original).await;
    assert_eq!(inventory::values(&mut tx, &id).await.unwrap(), original);
    for (query, expected) in [
        ("SELECT state FROM execution_leases WHERE resource_key='resource-g10c'", "released"),
        ("SELECT state FROM task_admissions WHERE task_id='task-g10c'", "recovery_needed"),
        ("SELECT state FROM delivery_dispositions WHERE delivery_id='delivery-g10c'", "outcome_unknown"),
    ] { assert_eq!(sqlx::query_scalar::<_, String>(query).fetch_one(&mut *tx).await.unwrap(), expected); }
    assert_untouched(&before, &snapshot(&mut tx).await);
    tx.rollback().await.unwrap();
    let mut c = f.pool.acquire().await.unwrap();
    assert_eq!(snapshot(&mut c).await, before);
    assert_eq!(state::read(&mut c).await.unwrap().unwrap(), *state);
    readback::inventory(&mut c, &s.context()).await.unwrap();
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM sqlite_schema WHERE name='g15r1_fault'")
        .fetch_one(&mut *c).await.unwrap(), 0);
    eprintln!("G15-R1 actual fault shape: receipt/prior changes observed before DELETE error; full business/classification/receipt/context rollback");
}

async fn commit_history(f: &tests::Fixture, state: &State) {
    let s = scope(state);
    let expected = state.post_ack.as_ref().unwrap();
    assert_eq!(expected.attempt.lease_state, "recovery_needed");
    let mut tx = writer::begin(&f.pool, Some(&s)).await.unwrap();
    let mutation = writer::prepare_control(&mut tx, Some(&s)).await.unwrap();
    let before = snapshot(&mut tx).await;
    let id = text_identity("workspace_claims", "claim-g11a").unwrap();
    let original = inventory::values(&mut tx, &id).await.unwrap();
    let after = contain_and_readback(&mut tx, &s, &state.owner, expected, NOW).await.unwrap();
    assert_transition(expected, &after);
    receipt(&mut tx, &original).await;
    readback::inventory(&mut tx, &s.context()).await.unwrap();
    let contained = snapshot(&mut tx).await;
    assert_untouched(&before, &contained);
    let count = changes(&mut tx).await;
    assert_eq!(contain_and_readback(&mut tx, &s, &state.owner, &after, NOW).await.unwrap(), after);
    assert_eq!(changes(&mut tx).await, count);
    assert_eq!(snapshot(&mut tx).await, contained);
    let encoded = record(state, &modeled_proof(state), Some(&after)).unwrap();
    rows::retire_owner(&mut tx, &s, state, &encoded, NOW).await.unwrap();
    writer::complete_control(&mut tx, Some(&s), mutation).await.unwrap();
    tx.commit().await.unwrap();
    let mut c = f.pool.acquire().await.unwrap();
    sqlx::query("BEGIN").execute(&mut *c).await.unwrap();
    readback::inventory(&mut c, &s.context()).await.unwrap();
    assert_eq!(history::read_contained(&mut c, &state.owner.token, &s.context()).await.unwrap(), Some(after));
    receipt(&mut c, &original).await;
    assert_untouched(&before, &snapshot(&mut c).await);
    sqlx::query("COMMIT").execute(&mut *c).await.unwrap();
    eprintln!("G15-R1 continuation={}: exact ACK retained; truthful revision2 receipt, released lease, deleted workspace, owner/control commit, authenticated history, zero-write repetition", expected.continuation.is_some());
}

#[tokio::test]
async fn r141_g15r1_classified_fault_shape_and_history() {
    for continuation in [false, true] {
        let (f, state) = fixture::seeded_shape(continuation, Some(("recovery_needed", 2)), true).await;
        let expected = state.post_ack.as_ref().unwrap();
        assert_eq!(expected.continuation.is_some(), continuation);
        assert_eq!(expected.workspaces.len(), 1);
        if !continuation { rollback_fault(&f, &state).await; }
        commit_history(&f, &state).await;
        cleanup(f, &format!("G15-R1 classified continuation={continuation}")).await;
    }
}
