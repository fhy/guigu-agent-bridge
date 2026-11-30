use super::*;
use super::post_ack::transition_tests::{scope, seed_optional};
use super::post_ack_record_tests::modeled_proof;
use super::post_ack_startup_tests::seed_ack;
use crate::native_succession::{contained, history};
use crate::storage::recovery_eligibility::{bootstrap::readback, inventory, writer};
use std::cell::Cell;

#[path = "post_ack_stop_tests.rs"]
mod stop_tests;

#[path = "post_ack_recovery_tests.rs"]
mod recovery_tests;

#[cfg(test)]
#[path = "post_ack_state_tests.rs"]
mod state_tests;

#[path = "post_ack_classified_fixture.rs"]
mod fixture;
#[path = "post_ack_publish_guard_tests.rs"]
mod guard_tests;
use fixture::{changes, cleanup, seeded};
type Snapshot = Vec<(String, String, String)>;

async fn assert_confirmation_refused(f: &tests::Fixture, state: &State, proof: &Exclusion) {
    let before = pool_snapshot(f).await;
    assert!(!matches!(confirmed(&f.root.path().join("state.db"), state, proof).await, Ok(true)));
    assert_eq!(pool_snapshot(f).await, before);
}

#[tokio::test]
async fn r141_g13b_confirmation_refuses_drift() {
    let (f, state, proof) = committed(2).await;
    let good = pool_snapshot(&f).await;
    let mut wrong_proof = proof.clone();
    wrong_proof.account.push_str("-wrong");
    assert_confirmation_refused(&f, &state, &wrong_proof).await;
    let mut wrong_source = state.clone();
    wrong_source.post_ack.as_mut().unwrap().attempt.acknowledged_at.push_str("-wrong");
    assert_confirmation_refused(&f, &wrong_source, &proof).await;
    assert_eq!(pool_snapshot(&f).await, good);
    let original: String = sqlx::query_scalar("SELECT child_snapshot FROM runtime_owner_evidence WHERE instance_token='owner' AND is_current=1")
        .fetch_one(&f.pool).await.unwrap();
    for query in [
        "UPDATE runtime_owner_evidence SET child_snapshot='{' WHERE instance_token='owner' AND is_current=1",
        "UPDATE runtime_owner_evidence SET child_snapshot=json_set(child_snapshot,'$.exclusion.observed_at','tampered') WHERE instance_token='owner' AND is_current=1",
    ] {
        sqlx::query(query).execute(&f.pool).await.unwrap();
        assert_confirmation_refused(&f, &state, &proof).await;
        sqlx::query("UPDATE runtime_owner_evidence SET child_snapshot=? WHERE instance_token='owner' AND is_current=1")
            .bind(&original).execute(&f.pool).await.unwrap();
        assert_eq!(pool_snapshot(&f).await, good);
    }
    sqlx::query("UPDATE task_admissions SET revision=revision+1 WHERE task_id='task-g10c'")
        .execute(&f.pool).await.unwrap();
    assert_confirmation_refused(&f, &state, &proof).await;
    cleanup(f, "G13b committed record/business drift and wrong proof/source: confirmation refused").await;
}

#[tokio::test]
async fn r141_g13b_late_failures_rollback() {
    let (f, state, proof) = source(2).await;
    let before = pool_snapshot(&f).await;
    for sql_fault in [false, true] {
        if sql_fault {
            sqlx::query("CREATE TRIGGER g13b_context_fault BEFORE UPDATE OF revision ON runtime_eligibility_context WHEN NEW.revision=OLD.revision+1 AND EXISTS(SELECT 1 FROM runtime_owner_evidence e JOIN runtime_instances r USING(instance_token) WHERE e.instance_token='owner' AND e.is_current=1 AND e.state='observing' AND r.state='stopped' AND json_extract(e.child_snapshot,'$.post_ack_contained.attempt.lease_state')='released') AND EXISTS(SELECT 1 FROM task_admissions WHERE task_id='task-g10c' AND state='recovery_needed' AND revision=2) AND EXISTS(SELECT 1 FROM delivery_dispositions WHERE delivery_id='delivery-g10c' AND state='outcome_unknown') AND EXISTS(SELECT 1 FROM execution_leases WHERE resource_key='resource-g10c' AND state='released') AND EXISTS(SELECT 1 FROM offline_recovery_workspace_deletions) AND NOT EXISTS(SELECT 1 FROM workspace_claims WHERE claim_id='claim-g11a') BEGIN SELECT RAISE(ABORT,'g13b-context-late'); END")
                .execute(&f.pool).await.unwrap();
        }
        let calls = Cell::new(0);
        let error = publish(&f.pool, &state, &proof, &[], || {
            calls.set(calls.get() + 1);
            if calls.get() == 2 { Err(sqlx::Error::Protocol("g13b-final-callback".into())) }
            else { Ok(()) }
        }).await.unwrap_err();
        if sql_fault {
            assert_eq!(calls.get(), 1);
            assert!(matches!(&error, sqlx::Error::Database(e) if e.message() == "g13b-context-late"), "{error}");
        } else {
            assert_eq!(calls.get(), 2);
            assert!(matches!(&error, sqlx::Error::Protocol(s) if s == "g13b-final-callback"), "{error}");
        }
        assert_eq!(pool_snapshot(&f).await, before);
        assert!(!confirmed(&f.root.path().join("state.db"), &state, &proof).await.unwrap());
        let mut c = f.pool.acquire().await.unwrap();
        assert_eq!(state::read(&mut c).await.unwrap().unwrap(), state);
        readback::inventory(&mut c, &scope(&state).context()).await.unwrap();
        if sql_fault {
            sqlx::query("DROP TRIGGER g13b_context_fault").execute(&mut *c).await.unwrap();
        }
        eprintln!("G13b late failure sql_fault={sql_fault}: boundary reached, complete data/context restored");
    }
    assert_eq!(pool_snapshot(&f).await, before);
    cleanup(f, "G13b final-callback/context faults: rolled back, trigger removed").await;
}

async fn assert_published(f: &tests::Fixture, state: &State, proof: &Exclusion) {
    let context = crate::storage::recovery_eligibility::readback_nonadmin(&f.pool, true)
        .await.unwrap();
    let EligibilityContext::NonAdmin { revision, .. } = &context else { panic!("native") };
    assert_eq!(*revision, state.revision + 1);
    let mut c = f.pool.acquire().await.unwrap();
    sqlx::query("BEGIN").execute(&mut *c).await.unwrap();
    readback::inventory(&mut c, &context).await.unwrap();
    let after = history::read_contained(&mut c, &state.owner.token, &context).await.unwrap();
    assert_eq!(after.is_some(), state.post_ack.is_some());
    if let Some(after) = &after {
        let before = state.post_ack.as_ref().unwrap();
        assert_eq!(after.attempt.identity, before.attempt.identity);
        assert_eq!(after.attempt.acknowledged_at, before.attempt.acknowledged_at);
        assert_eq!(after.attempt.fingerprint, before.attempt.fingerprint);
        assert_eq!(after.attempt.lease_state, "released");
        assert!(after.workspaces.is_empty());
    }
    let evidence: Vec<(i64, i64, String)> = sqlx::query_as("SELECT evidence_revision,is_current,child_snapshot FROM runtime_owner_evidence WHERE instance_token=? ORDER BY evidence_revision")
        .bind(&state.owner.token).fetch_all(&mut *c).await.unwrap();
    let current = evidence.last().unwrap();
    assert_eq!((current.0, current.1), (state.owner.revision + 1, 1));
    assert!(evidence.iter().any(|row| row.0 == state.owner.revision && row.1 == 0));
    assert_eq!(current.2, record(state, proof, after.as_ref()).unwrap());
    sqlx::query("ROLLBACK").execute(&mut *c).await.unwrap();
}

fn assert_untouched(before: &Snapshot, after: &Snapshot) {
    let keep = |rows: &Snapshot| rows.iter().filter(|row| matches!(row.0.as_str(),
        "tasks" | "task_events" | "deliveries" | "sessions" | "projection_outbox"
        | "acp_output_sets" | "acp_output_segments" | "acp_output_delivery_segments"))
        .cloned().collect::<Vec<_>>();
    assert_eq!(keep(before), keep(after));
}

#[tokio::test]
async fn r141_g13b_publishes_and_confirms() {
    for mode in 0..3 {
        let (f, state, proof) = source(mode).await;
        let before = pool_snapshot(&f).await;
        let calls = Cell::new(0);
        publish(&f.pool, &state, &proof, &[], || {
            calls.set(calls.get() + 1);
            Ok(())
        }).await.unwrap();
        assert_eq!(calls.get(), 2);
        let after = pool_snapshot(&f).await;
        assert_untouched(&before, &after);
        for _ in 0..2 {
            assert!(confirmed(&f.root.path().join("state.db"), &state, &proof).await.unwrap());
            assert_eq!(pool_snapshot(&f).await, after);
        }
        assert_published(&f, &state, &proof).await;
        assert!(publish(&f.pool, &state, &proof, &[], || Ok(())).await.is_err());
        assert_eq!(pool_snapshot(&f).await, after);
        cleanup(f, &format!("G13b publication mode={mode}: two confirmations, duplicate refused")).await;
    }
}

async fn committed(mode: u8) -> (tests::Fixture, State, Exclusion) {
    let (f, state, proof) = source(mode).await;
    let calls = Cell::new(0);
    publish(&f.pool, &state, &proof, &[], || {
        calls.set(calls.get() + 1);
        Ok(())
    }).await.unwrap();
    assert_eq!(calls.get(), 2);
    (f, state, proof)
}

async fn source(mode: u8) -> (tests::Fixture, State, Exclusion) {
    let (f, state) = if mode == 0 {
        let f = tests::fixture(false).await;
        let state = {
            let mut c = f.pool.acquire().await.unwrap();
            state::read(&mut c).await.unwrap().unwrap()
        };
        (f, state)
    } else {
        seeded(mode == 2, true).await
    };
    let proof = if mode == 0 { Exclusion::modeled(state.owner.clone()) }
        else { modeled_proof(&state) };
    (f, state, proof)
}

async fn pool_snapshot(f: &tests::Fixture) -> Snapshot {
    let mut c = f.pool.acquire().await.unwrap();
    snapshot(&mut c).await
}

async fn snapshot(c: &mut SqliteConnection) -> Snapshot {
    let mut rows = fixture::snapshot(c).await;
    let context: String = sqlx::query_scalar("SELECT json_array(singleton,generation,bootstrap_nonce,provenance_kind,compatibility_operation_id,compatibility_source_digest,matrix_phase,matrix_enabled,expected_b_digest,state,revision,created_at,bootstrap_inventory_digest) FROM runtime_eligibility_context")
        .fetch_one(c).await.unwrap();
    rows.push(("runtime_eligibility_context".into(), "1".into(), context));
    rows
}
