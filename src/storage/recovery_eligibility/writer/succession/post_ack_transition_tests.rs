use super::*;
use super::super::{post_ack_startup_tests::seed_ack, tests};
use crate::acp::AcpAttemptIdentity;
use crate::native_succession::state::{self, State};
use crate::storage::recovery_eligibility::writer::{EffectDomain, EligibilityContext};

const NOW: &str = "2026-11-30T12:00:00+00:00";
const LATER: &str = "2026-11-30T13:00:00+00:00";

#[tokio::test]
async fn r141_g11a_returns_committed_after_image() {
    for optional in [false, true] {
        let f = tests::fixture(false).await;
        let root = f.root.path().to_path_buf();
        let mut c = f.pool.acquire().await.unwrap();
        let initial = state::read(&mut c).await.unwrap().unwrap();
        let scope = scope(&initial);
        let owner = initial.owner;
        let id = seed_ack(&mut c, &owner).await;
        if optional {
            seed_optional(&mut c, &id).await;
        }
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *c).await.unwrap();
        let before = inputs::read_inputs(&mut c, &owner, &id.delivery_id).await.unwrap();
        let after = contain_and_readback(&mut c, &scope, &owner, &before, NOW)
            .await.unwrap();
        assert_after(&before, &after);
        sqlx::query("COMMIT").execute(&mut *c).await.unwrap();
        drop(c);
        let mut c = f.pool.acquire().await.unwrap();
        let persisted = inputs::read_inputs_for_containment(&mut c, &owner, &id.delivery_id)
            .await.unwrap();
        assert_eq!(persisted, after);
        let encoded = serde_json::to_string(&persisted).unwrap();
        assert_eq!(serde_json::from_str::<Inputs>(&encoded).unwrap(), after);
        assert_idempotent(&mut c, &scope, &owner, &persisted).await;
        drop(c);
        f.pool.close().await;
        drop(f);
        assert!(!root.exists(), "fixture directory removed");
        eprintln!("G11a after-image optional={optional}: pool closed, TempDir removed");
    }
}

fn assert_after(before: &Inputs, after: &Inputs) {
    let a = &after.attempt;
    let b = &before.attempt;
    assert_eq!(a.identity, b.identity);
    assert_eq!(a.fingerprint, b.fingerprint);
    assert_eq!(a.acknowledged_at, b.acknowledged_at);
    assert_eq!(a.session_id, b.session_id);
    assert_eq!(a.session_state, b.session_state);
    assert_eq!(a.task_version, b.task_version);
    assert_eq!(a.disposition_reap_status, b.disposition_reap_status);
    assert_eq!(a.disposition_reap_at, b.disposition_reap_at);
    assert_eq!(a.admission_state, "recovery_needed");
    assert_eq!(a.admission_revision, b.admission_revision + 1);
    assert_eq!(a.disposition_state, "outcome_unknown");
    assert_eq!(a.disposition_reason.as_deref(), Some("recovery_needed"));
    assert_eq!(a.lease_state, "released");
    assert_eq!(a.lease_acquired_at, b.lease_acquired_at);
    assert_eq!(a.lease_heartbeat_at, NOW);
    assert_eq!(a.lease_expires_at, NOW);
    assert!(after.workspaces.is_empty());
    match (&before.continuation, &after.continuation) {
        (None, None) => assert!(before.workspaces.is_empty()),
        (Some(b), Some(a)) => {
            assert_eq!(before.workspaces.len(), 1);
            assert_eq!(b.state, "in_flight");
            assert_eq!(a.state, "recovery_needed");
            assert_eq!(a.revision, b.revision + 1);
            assert_eq!(a.runtime_generation, b.runtime_generation);
            assert_eq!(a.runtime_generation_version, b.runtime_generation_version);
            assert_ne!(a.digest, b.digest);
        }
        _ => panic!("continuation presence changed"),
    }
}

#[tokio::test]
async fn r141_g11a_frozen_or_late_fault_rolls_back() {
    for late_fault in [false, true] {
        let f = tests::fixture(false).await;
        let root = f.root.path().to_path_buf();
        let mut c = f.pool.acquire().await.unwrap();
        let initial = state::read(&mut c).await.unwrap().unwrap();
        let scope = scope(&initial);
        let owner = initial.owner;
        let id = seed_ack(&mut c, &owner).await;
        seed_optional(&mut c, &id).await;
        if late_fault {
            sqlx::query("CREATE TRIGGER g11a_fault BEFORE UPDATE ON execution_leases FOR EACH ROW WHEN NEW.resource_key='resource-g10c' BEGIN SELECT RAISE(ABORT,'g11a-late-fault'); END")
                .execute(&mut *c).await.unwrap();
        }
        let rows = snapshot(&mut c).await;
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *c).await.unwrap();
        let frozen = inputs::read_inputs(&mut c, &owner, &id.delivery_id).await.unwrap();
        if !late_fault {
            sqlx::query("UPDATE task_admissions SET revision=revision+1 WHERE task_id=?")
                .bind(&id.task_id).execute(&mut *c).await.unwrap();
        }
        let before_call = snapshot(&mut c).await;
        let count = changes(&mut c).await;
        let error = contain_and_readback(&mut c, &scope, &owner, &frozen, NOW)
            .await.unwrap_err();
        if late_fault {
            assert!(matches!(&error, sqlx::Error::Database(e)
                if e.message().contains("g11a-late-fault")), "{error}");
            assert_eq!(changes(&mut c).await, count + 4);
            assert_ne!(snapshot(&mut c).await, before_call);
        } else {
            assert!(matches!(&error, sqlx::Error::Protocol(reason)
                if reason == "native-succession/post-ack-containment"), "{error}");
            assert_eq!(changes(&mut c).await, count);
            assert_eq!(snapshot(&mut c).await, before_call);
        }
        sqlx::query("ROLLBACK").execute(&mut *c).await.unwrap();
        assert_eq!(snapshot(&mut c).await, rows);
        assert_eq!(inputs::read_inputs(&mut c, &owner, &id.delivery_id).await.unwrap(), frozen);
        drop(c);
        f.pool.close().await;
        drop(f);
        assert!(!root.exists(), "fixture directory removed");
        eprintln!("G11a rollback late_fault={late_fault}: rolled back, pool closed, TempDir removed");
    }
}

async fn assert_idempotent(
    c: &mut SqliteConnection,
    scope: &RecoveryScope,
    owner: &Owner,
    persisted: &Inputs,
) {
    sqlx::query("BEGIN IMMEDIATE").execute(&mut *c).await.unwrap();
    let rows = snapshot(c).await;
    let count = changes(c).await;
    let repeated = contain_and_readback(c, scope, owner, persisted, LATER).await.unwrap();
    assert_eq!(&repeated, persisted);
    assert_eq!(changes(c).await, count);
    assert_eq!(snapshot(c).await, rows);
    sqlx::query("COMMIT").execute(&mut *c).await.unwrap();
}

async fn changes(c: &mut SqliteConnection) -> i64 {
    sqlx::query_scalar("SELECT total_changes()")
        .fetch_one(c).await.unwrap()
}

pub(in super::super) async fn snapshot(c: &mut SqliteConnection) -> Vec<(String, String, String)> {
    let mut rows = Vec::new();
    for id in inventory::identities(c).await.unwrap() {
        let row = inventory::snapshot(c, &id).await.unwrap();
        rows.push((id.table, id.key, row.digest));
    }
    rows.sort();
    rows
}

pub(in super::super) async fn seed_optional(c: &mut SqliteConnection, id: &AcpAttemptIdentity) {
    sqlx::query("INSERT INTO task_continuations(task_id,resource_key,delivery_id,lease_fence,revision,state,next_turn,completed_turns,consecutive_no_progress,next_prompt,started_at,heartbeat_at,last_progress_at,observed_output_bytes) VALUES(?,?,?,?,1,'in_flight',1,0,0,'prompt',?,?,?,0)")
        .bind(&id.task_id).bind(&id.resource_key).bind(&id.delivery_id)
        .bind(id.lease_fence).bind(NOW).bind(NOW).bind(NOW)
        .execute(&mut *c).await.unwrap();
    sqlx::query("INSERT INTO workspace_claims(claim_id,runtime_owner,task_id,canonical_path,path_components_json,owner_fence,revision,state,created_at,updated_at) VALUES('claim-g11a',?,?,?,'[]',?,1,'active',?,?)")
        .bind(&id.lease_owner).bind(&id.task_id).bind("/g11a/work")
        .bind(id.lease_fence).bind(NOW).bind(NOW)
        .execute(&mut *c).await.unwrap();
}

pub(in super::super) fn scope(state: &State) -> RecoveryScope {
    RecoveryScope::new(
        EligibilityContext::NonAdmin {
            generation: state.native_generation.clone(),
            revision: state.revision,
            matrix_enabled: true,
            matrix_operation: Some(state.operation.clone()),
        },
        EffectDomain::Local,
        None,
    )
}
