use super::*;
use super::post_ack::publication::contain_and_readback;
use super::post_ack::transition_tests::{scope, seed_optional};
use super::post_ack_record_tests::modeled_proof;
use super::post_ack_startup_tests::seed_ack;
use crate::native_succession::{history, post_ack::inputs::{self, Inputs}};
use crate::storage::recovery_eligibility::{bootstrap::readback, inventory, writer};

#[path = "post_ack_classified_fixture.rs"]
mod fixture;
use fixture::{changes, cleanup, seeded, snapshot};

const NOW: &str = "2026-11-30T19:00:00+00:00";

#[path = "post_ack_deletion_tests.rs"]
mod deletion_tests;

async fn assert_partial(c: &mut SqliteConnection, s: &RecoveryScope, legacy: bool) {
    let lease: String = sqlx::query_scalar("SELECT state FROM execution_leases WHERE resource_key='resource-g10c'")
        .fetch_one(&mut *c).await.unwrap();
    assert_eq!(lease, if legacy { "recovery_needed" } else { "released" });
    for query in [
        "SELECT state FROM task_admissions WHERE task_id='task-g10c'",
        "SELECT state FROM task_continuations WHERE task_id='task-g10c'",
    ] {
        assert_eq!(sqlx::query_scalar::<_, String>(query).fetch_one(&mut *c).await.unwrap(), "recovery_needed");
    }
    assert_eq!(sqlx::query_scalar::<_, String>("SELECT state FROM delivery_dispositions WHERE delivery_id='delivery-g10c'")
        .fetch_one(&mut *c).await.unwrap(), "outcome_unknown");
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM workspace_claims WHERE claim_id='claim-g11a'")
        .fetch_one(&mut *c).await.unwrap(), i64::from(!legacy));
    assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM offline_recovery_workspace_deletions")
        .fetch_one(&mut *c).await.unwrap(), i64::from(!legacy));
    if !legacy {
        for (table, key) in [
            ("task_admissions", "task-g10c"), ("delivery_dispositions", "delivery-g10c"),
            ("task_continuations", "task-g10c"), ("execution_leases", "resource-g10c"),
        ] {
            crate::storage::recovery_eligibility::require_lineage(c, &s.context(),
                EffectDomain::Matrix, &text_identity(table, key).unwrap()).await.unwrap();
        }
        // The receipt fences this workspace immediately, before the failing DELETE.
        let id = text_identity("workspace_claims", "claim-g11a").unwrap();
        assert!(crate::storage::recovery_eligibility::require_lineage(c, &s.context(),
            EffectDomain::Matrix, &id).await.is_err());
        let receipt: (String, String) = sqlx::query_as("SELECT classification_json,snapshot_json FROM offline_recovery_workspace_deletions WHERE table_name=? AND canonical_pk=?")
            .bind(&id.table).bind(&id.key).fetch_one(&mut *c).await.unwrap();
        let class: String = sqlx::query_scalar("SELECT json_array(table_name,canonical_pk,origin_generation,original_revision,original_digest,parent_relations,disposition,evidence_digest,context_kind,context_generation,admin_operation_id,plan_digest,matrix_operation_id) FROM offline_recovery_rows WHERE table_name=? AND canonical_pk=?")
            .bind(&id.table).bind(&id.key).fetch_one(&mut *c).await.unwrap();
        assert_eq!(receipt.0, class);
        assert_eq!(receipt.1, serde_json::to_string(&inventory::values(c, &id).await.unwrap()).unwrap());
    }
}

#[tokio::test]
async fn r141_g13a_classified_late_fault_rolls_back() {
    let (f, state) = seeded(true, true).await;
    let s = scope(&state);
    let expected = state.post_ack.as_ref().unwrap();
    for legacy in [false, true] {
        let mut tx = writer::begin(&f.pool, Some(&s)).await.unwrap();
        let before = snapshot(&mut tx).await;
        let trigger = if legacy {
            "CREATE TRIGGER g13a_fault BEFORE UPDATE ON execution_leases WHEN NEW.resource_key='resource-g10c' BEGIN SELECT RAISE(ABORT,'g13a-late-lease'); END"
        } else {
            "CREATE TRIGGER g13a_fault BEFORE DELETE ON workspace_claims WHEN OLD.claim_id='claim-g11a' BEGIN SELECT RAISE(ABORT,'g13a-late-workspace'); END"
        };
        sqlx::query(trigger).execute(&mut *tx).await.unwrap();
        let count = changes(&mut tx).await;
        let error = if legacy {
            post_ack::contain_and_readback(&mut tx, &s, &state.owner, expected, NOW).await
        } else {
            contain_and_readback(&mut tx, &s, &state.owner, expected, NOW).await
        }.unwrap_err();
        let sentinel = if legacy { "g13a-late-lease" } else { "g13a-late-workspace" };
        assert!(matches!(&error, sqlx::Error::Database(e) if e.message() == sentinel), "{error}");
        if legacy {
            assert_eq!(changes(&mut tx).await, count + 4);
        } else {
            assert!(changes(&mut tx).await > count + 4);
        }
        let partial = snapshot(&mut tx).await;
        assert_ne!(partial, before);
        assert_untouched(&before, &partial);
        assert_partial(&mut tx, &s, legacy).await;
        tx.rollback().await.unwrap();
        let mut c = f.pool.acquire().await.unwrap();
        assert_eq!(snapshot(&mut c).await, before);
        assert_eq!(state::read(&mut c).await.unwrap().unwrap(), state);
        assert_eq!(inputs::read_inputs(&mut c, &state.owner, &expected.attempt.identity.delivery_id)
            .await.unwrap(), *expected);
        readback::inventory(&mut c, &s.context()).await.unwrap();
        assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM sqlite_schema WHERE name='g13a_fault'")
            .fetch_one(&mut *c).await.unwrap(), 0);
        eprintln!("G13a late-fault legacy={legacy}: partial ordering verified, complete snapshot/State/ACK restored, inventory passed");
    }
    cleanup(f, "classified workspace fault and legacy lease fault: full rollback").await;
}

async fn corrupt_classification(
    c: &mut SqliteConnection, state: &State, s: &RecoveryScope,
    table: &str, key: &str, case: u8,
) {
    let id = text_identity(table, key).unwrap();
    let trigger: String = sqlx::query_scalar("SELECT sql FROM sqlite_schema WHERE type='trigger' AND name='offline_recovery_row_no_delete'")
        .fetch_one(&mut *c).await.unwrap();
    sqlx::query("SAVEPOINT corrupt").execute(&mut *c).await.unwrap();
    let query = match case {
        0 => {
            sqlx::query("DROP TRIGGER offline_recovery_row_no_delete")
                .execute(&mut *c).await.unwrap();
            "DELETE FROM offline_recovery_rows WHERE table_name=? AND canonical_pk=?"
        }
        1 => "UPDATE offline_recovery_rows SET original_digest='drifted' WHERE table_name=? AND canonical_pk=?",
        _ => "UPDATE offline_recovery_rows SET disposition='uncertain_hold' WHERE table_name=? AND canonical_pk=?",
    };
    assert_eq!(sqlx::query(query).bind(&id.table).bind(&id.key)
        .execute(&mut *c).await.unwrap().rows_affected(), 1);
    assert_refusal(c, state, s).await;
    sqlx::query("ROLLBACK TO corrupt").execute(&mut *c).await.unwrap();
    sqlx::query("RELEASE corrupt").execute(&mut *c).await.unwrap();
    let restored: String = sqlx::query_scalar("SELECT sql FROM sqlite_schema WHERE type='trigger' AND name='offline_recovery_row_no_delete'")
        .fetch_one(&mut *c).await.unwrap();
    assert_eq!(restored, trigger);
}

async fn assert_refusal(c: &mut SqliteConnection, state: &State, s: &RecoveryScope) {
    let before = snapshot(c).await;
    let count = changes(c).await;
    let error = contain_and_readback(c, s, &state.owner, state.post_ack.as_ref().unwrap(), NOW)
        .await.unwrap_err();
    assert!(matches!(error, sqlx::Error::Protocol(_)), "{error}");
    assert_eq!(changes(c).await, count);
    assert_eq!(snapshot(c).await, before);
}

#[tokio::test]
async fn r141_g13a_classification_refuses_before_writes() {
    let (raw, raw_state) = seeded(true, false).await;
    let mut c = raw.pool.acquire().await.unwrap();
    sqlx::query("BEGIN IMMEDIATE").execute(&mut *c).await.unwrap();
    assert_refusal(&mut c, &raw_state, &scope(&raw_state)).await;
    sqlx::query("ROLLBACK").execute(&mut *c).await.unwrap();
    drop(c);
    cleanup(raw, "unclassified: rejected with zero writes").await;
    let (f, state) = seeded(true, true).await;
    let s = scope(&state);
    let mut tx = writer::begin(&f.pool, Some(&s)).await.unwrap();
    let before = snapshot(&mut tx).await;
    for (table, key) in [
        ("task_admissions", "task-g10c"), ("execution_leases", "resource-g10c"),
        ("delivery_dispositions", "delivery-g10c"),
        ("task_continuations", "task-g10c"), ("workspace_claims", "claim-g11a"),
    ] {
        for case in 0..3 {
            corrupt_classification(&mut tx, &state, &s, table, key, case).await;
            assert_eq!(snapshot(&mut tx).await, before);
        }
    }
    sqlx::query("SAVEPOINT frozen").execute(&mut *tx).await.unwrap();
    sqlx::query("UPDATE task_admissions SET revision=revision+1 WHERE task_id='task-g10c'")
        .execute(&mut *tx).await.unwrap();
    assert_refusal(&mut tx, &state, &s).await;
    sqlx::query("ROLLBACK TO frozen").execute(&mut *tx).await.unwrap();
    sqlx::query("RELEASE frozen").execute(&mut *tx).await.unwrap();
    let mut wrong = s.context();
    if let EligibilityContext::NonAdmin { matrix_operation, .. } = &mut wrong {
        *matrix_operation = Some("wrong-context".into());
    }
    assert_refusal(&mut tx, &state, &RecoveryScope::new(wrong, EffectDomain::Local, None)).await;
    assert_eq!(snapshot(&mut tx).await, before);
    tx.rollback().await.unwrap();
    let mut c = f.pool.acquire().await.unwrap();
    readback::inventory(&mut c, &s.context()).await.unwrap();
    assert_eq!(state::read(&mut c).await.unwrap().unwrap(), state);
    drop(c);
    cleanup(f, "15 classification corruptions, frozen drift, wrong context: zero writes, rolled back").await;
}

fn assert_untouched(before: &[(String, String, String)], after: &[(String, String, String)]) {
    let keep = |rows: &[(String, String, String)]| rows.iter().filter(|row|
        matches!(row.0.as_str(), "deliveries" | "tasks" | "task_events" | "sessions"
            | "projection_outbox" | "acp_output_sets" | "acp_output_chunks"))
        .cloned().collect::<Vec<_>>();
    assert_eq!(keep(before), keep(after));
}

fn assert_transition(before: &Inputs, after: &Inputs) {
    assert_eq!(before.attempt.identity, after.attempt.identity);
    assert_eq!(before.attempt.acknowledged_at, after.attempt.acknowledged_at);
    assert_eq!(before.attempt.fingerprint, after.attempt.fingerprint);
    assert_eq!(after.attempt.admission_state, "recovery_needed");
    assert_eq!(after.attempt.admission_revision, before.attempt.admission_revision + 1);
    assert_eq!(after.attempt.disposition_state, "outcome_unknown");
    assert_eq!(after.attempt.disposition_reason.as_deref(), Some("recovery_needed"));
    assert_eq!(after.attempt.lease_state, "released");
    assert!(after.workspaces.is_empty());
    match (&before.continuation, &after.continuation) {
        (Some(b), Some(a)) => {
            assert_eq!(a.state, "recovery_needed");
            assert_eq!(a.revision, b.revision + 1);
            assert_ne!(a.digest, b.digest);
        }
        (None, None) => (),
        _ => panic!("continuation presence changed"),
    }
}

#[tokio::test]
async fn r141_g13a_classified_transition_and_record() {
    for optional in [false, true] {
        let (f, state) = seeded(optional, true).await;
        let s = scope(&state);
        let expected = state.post_ack.as_ref().unwrap();
        let mut tx = writer::begin(&f.pool, Some(&s)).await.unwrap();
        let mutation = writer::prepare_control(&mut tx, Some(&s)).await.unwrap();
        let before = snapshot(&mut tx).await;
        let after = contain_and_readback(&mut tx, &s, &state.owner, expected, NOW)
            .await.unwrap();
        readback::inventory(&mut tx, &s.context()).await.unwrap();
        assert_transition(expected, &after);
        let contained = snapshot(&mut tx).await;
        assert_untouched(&before, &contained);
        assert_eq!(contained.iter().filter(|row|
            row.0 == "offline_recovery_workspace_deletions").count(), usize::from(optional));
        let count = changes(&mut tx).await;
        assert_eq!(contain_and_readback(&mut tx, &s, &state.owner, &after, NOW)
            .await.unwrap(), after);
        assert_eq!(changes(&mut tx).await, count);
        assert_eq!(snapshot(&mut tx).await, contained);
        let proof = modeled_proof(&state);
        let encoded = record(&state, &proof, Some(&after)).unwrap();
        rows::retire_owner(&mut tx, &s, &state, &encoded, NOW).await.unwrap();
        writer::complete_control(&mut tx, Some(&s), mutation).await.unwrap();
        tx.commit().await.unwrap();
        let context = s.context();
        let EligibilityContext::NonAdmin { revision, .. } = &context else { panic!("native") };
        assert_eq!(*revision, state.revision + 1);
        let mut c = f.pool.acquire().await.unwrap();
        sqlx::query("BEGIN").execute(&mut *c).await.unwrap();
        readback::inventory(&mut c, &context).await.unwrap();
        assert_eq!(history::read_contained(&mut c, &state.owner.token, &context)
            .await.unwrap(), Some(after));
        assert_untouched(&before, &snapshot(&mut c).await);
        sqlx::query("COMMIT").execute(&mut *c).await.unwrap();
        drop(c);
        cleanup(f, &format!("transition optional={optional}: committed, inventory verified")).await;
    }
}
