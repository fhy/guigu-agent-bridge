use super::*;
use crate::acp::AcpSpawnGate;
use crate::storage::{ReliabilityError, ReliabilityStore, RuntimeOwnerEvidence, owner_restart};

#[path = "post_ack_stop_fixture.rs"]
mod stop_fixture;
use stop_fixture::*;

#[tokio::test]
async fn r141_g14c_late_stop_fault_rolls_back() {
    let (f, _, _) = committed(2).await;
    let original = pool_snapshot(&f).await;
    let (store, scope) = store(&f).await;
    let gate = stopping(&store, "g14c-late").await;
    sqlx::query("CREATE TRIGGER g14c_late BEFORE UPDATE ON runtime_instances WHEN NEW.instance_token='g14c-late' AND OLD.state='stopping' AND NEW.state='stopped' AND EXISTS(SELECT 1 FROM runtime_owner_evidence WHERE instance_token=NEW.instance_token AND evidence_revision=3 AND state='observing' AND barrier_state='closed_joined' AND is_current=1) AND EXISTS(SELECT 1 FROM runtime_owner_evidence WHERE instance_token=NEW.instance_token AND evidence_revision=2 AND state='scan_pending' AND is_current=0) BEGIN SELECT RAISE(ABORT,'g14c-late-stop'); END")
        .execute(&f.pool).await.unwrap();
    let before = pool_snapshot(&f).await;
    let error = finish(&store, "g14c-late", &gate).await.unwrap_err();
    assert!(matches!(&error, ReliabilityError::Sql(sqlx::Error::Database(e))
        if e.message() == "g14c-late-stop"), "{error:?}");
    assert_eq!(pool_snapshot(&f).await, before);
    assert_original(&f, &original).await;
    sqlx::query("DROP TRIGGER g14c_late").execute(&f.pool).await.unwrap();
    assert!(finish(&store, "g14c-late", &gate).await.unwrap());
    assert_stopped(&f, &store, &scope, "g14c-late", &gate, 2).await;
    assert_original(&f, &original).await;
    assert_no_live(&f).await;
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM sqlite_schema WHERE type='trigger' AND name='g14c_late'")
        .fetch_one(&f.pool).await.unwrap(), 0);
    drop(gate);
    cleanup(f, "G14c late evidence/owner/classification rollback exact; trigger removed, gate joined, stop confirmed").await;
}

#[tokio::test]
async fn r141_g14c_stop_refuses_foreign_effects() {
    let (f, _, _) = committed(2).await;
    let original = pool_snapshot(&f).await;
    let (store, scope) = store(&f).await;
    for case in 0..4 {
        let token = format!("g14c-foreign-check-{case}");
        let gate = stopping(&store, &token).await;
        foreign_refusal(&f, &store, &token, &gate, case).await;
        strict_prepare_refuses(&f, &store, &scope, &token, &gate).await;
        assert!(finish(&store, &token, &gate).await.unwrap());
        assert_stopped(&f, &store, &scope, &token, &gate, 2).await;
        assert_original(&f, &original).await;
    }
    let gate = stopping(&store, "g14c-identity-check").await;
    identity_refusals(&f, &store, "g14c-identity-check", &gate).await;
    assert!(finish(&store, "g14c-identity-check", &gate).await.unwrap());
    assert_stopped(&f, &store, &scope, "g14c-identity-check", &gate, 2).await;
    assert_original(&f, &original).await;
    assert_no_live(&f).await;
    drop(gate);
    cleanup(f, "G14c four foreign effects, wrong join/starttime and malformed history restored; all gates joined and owners stopped").await;
}

#[tokio::test]
async fn r141_g14c_successor_stops_and_bootstraps() {
    for mode in 0..3 {
        let (f, _, _) = committed(mode).await;
        let original = pool_snapshot(&f).await;
        let (store, scope) = store(&f).await;
        let gate = stopping(&store, "g14c-successor").await;
        assert!(finish(&store, "g14c-successor", &gate).await.unwrap());
        assert_stopped(&f, &store, &scope, "g14c-successor", &gate, mode).await;
        let before = pool_snapshot(&f).await;
        let context = crate::storage::recovery_eligibility::bootstrap_nonadmin(&f.pool, true)
            .await.unwrap();
        assert_eq!(pool_snapshot(&f).await, before);
        let mut tx = writer::begin(&f.pool, Some(&scope)).await.unwrap();
        let count = changes(&mut tx).await;
        assert!(state::read(&mut tx).await.unwrap().is_none());
        assert_eq!(changes(&mut tx).await, count);
        tx.rollback().await.unwrap();
        let next_scope = RecoveryScope::new(context, EffectDomain::Local, None);
        let next_store = ReliabilityStore::with_recovery(f.pool.clone(), next_scope.clone());
        let next_gate = stopping(&next_store, "g14c-next").await;
        assert!(finish(&next_store, "g14c-next", &next_gate).await.unwrap());
        assert_stopped(&f, &next_store, &next_scope, "g14c-next", &next_gate, mode).await;
        assert_original(&f, &original).await;
        assert_no_live(&f).await;
        drop((gate, next_gate));
        cleanup(f, &format!("G14c mode={mode}: successor and next owner joined/stopped, full bootstrap unchanged")).await;
    }
}
