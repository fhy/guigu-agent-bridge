use super::*;
use super::post_ack::transition_tests::{scope, seed_optional, snapshot};
use super::post_ack_startup_tests::seed_ack;
use crate::native_succession::post_ack::inputs::{self, Inputs};
use crate::storage::recovery_eligibility::{inventory, require_lineage};

const NOW: &str = "2026-11-30T14:00:00+00:00";

#[tokio::test]
async fn r141_g11b_owner_record_commits_actual_after() {
    for optional in [false, true] {
        let f = tests::fixture(false).await;
        let root = f.root.path().to_path_buf();
        let mut c = f.pool.acquire().await.unwrap();
        let legacy = state::read(&mut c).await.unwrap().unwrap();
        let id = seed_ack(&mut c, &legacy.owner).await;
        if optional {
            seed_optional(&mut c, &id).await;
        }
        let state = state::read(&mut c).await.unwrap().unwrap();
        let expected = state.post_ack.as_ref().unwrap();
        let proof = modeled_proof(&state);
        let scope = scope(&state);
        let ack_before: Vec<_> = snapshot(&mut c).await.into_iter()
            .filter(|(table, _, _)| table == "deliveries").collect();
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *c).await.unwrap();
        let actual = post_ack::contain_and_readback(&mut c, &scope, &state.owner, expected, NOW)
            .await.unwrap();
        assert_eq!(actual.attempt.identity, expected.attempt.identity);
        assert_eq!(actual.attempt.acknowledged_at, expected.attempt.acknowledged_at);
        assert_eq!(actual.attempt.fingerprint, expected.attempt.fingerprint);
        assert_encoding(&mut c, &legacy, &state, &proof, &actual).await;
        let encoded = record(&state, &proof, Some(&actual)).unwrap();
        let before_retirement = business_rows(&snapshot(&mut c).await);
        rows::retire_owner(&mut c, &scope, &state, &encoded, NOW).await.unwrap();
        sqlx::query("COMMIT").execute(&mut *c).await.unwrap();
        drop(c);
        let mut c = f.pool.acquire().await.unwrap();
        assert_record(&mut c, &state, &proof, &actual).await;
        assert_lineage(&mut c, &state, &scope).await;
        let after = snapshot(&mut c).await;
        assert_eq!(business_rows(&after), before_retirement);
        let ack_after: Vec<_> = after.into_iter().filter(|(table, _, _)| table == "deliveries").collect();
        assert_eq!(ack_after, ack_before);
        drop(c);
        f.pool.close().await;
        drop(f);
        assert!(!root.exists(), "fixture directory removed");
        eprintln!("G11b commit optional={optional}: pool closed, TempDir removed");
    }
}

async fn assert_record(
    c: &mut SqliteConnection,
    state: &State,
    proof: &Exclusion,
    actual: &Inputs,
) {
    let owner = &state.owner;
    let evidence: Vec<(i64, i64, String, String, String)> = sqlx::query_as(
        "SELECT evidence_revision,is_current,state,barrier_state,child_snapshot FROM runtime_owner_evidence WHERE instance_token=? AND evidence_revision IN (?,?) ORDER BY evidence_revision",
    ).bind(&owner.token).bind(owner.revision).bind(owner.revision + 1)
        .fetch_all(&mut *c).await.unwrap();
    assert_eq!(evidence.len(), 2);
    assert_eq!(evidence[0].0, owner.revision);
    assert_eq!(evidence[0].1, 0);
    assert_eq!(evidence[1].0, owner.revision + 1);
    assert_eq!(evidence[1].1, 1);
    assert_eq!(evidence[1].2, "observing");
    assert_ne!(evidence[1].3, "closed_joined");
    let value: Value = serde_json::from_str(&evidence[1].4).unwrap();
    assert_eq!(value["kind"], "safe-succession-v1");
    assert_eq!(value["historical_joined"], false);
    assert_eq!(serde_json::from_value::<State>(value["source"].clone()).unwrap(), *state);
    let decoded: Exclusion = serde_json::from_value(value["exclusion"].clone()).unwrap();
    assert_eq!(serde_json::to_value(decoded).unwrap(), serde_json::to_value(proof).unwrap());
    assert_eq!(serde_json::from_value::<Inputs>(value["post_ack_contained"].clone()).unwrap(), *actual);
    assert_eq!(value.as_object().unwrap().len(), 5);
    let status: String = sqlx::query_scalar("SELECT state FROM runtime_instances WHERE instance_token=?")
        .bind(&owner.token).fetch_one(&mut *c).await.unwrap();
    assert_eq!(status, "stopped");
}

#[tokio::test]
async fn r141_g11b_owner_record_fault_rolls_back() {
    let f = tests::fixture(false).await;
    let root = f.root.path().to_path_buf();
    let mut c = f.pool.acquire().await.unwrap();
    let initial = state::read(&mut c).await.unwrap().unwrap();
    let id = seed_ack(&mut c, &initial.owner).await;
    seed_optional(&mut c, &id).await;
    let state = state::read(&mut c).await.unwrap().unwrap();
    assert_eq!(state.owner.token, "owner");
    let expected = state.post_ack.as_ref().unwrap();
    let proof = modeled_proof(&state);
    let scope = scope(&state);
    sqlx::query("CREATE TRIGGER g11b_fault BEFORE INSERT ON runtime_owner_evidence FOR EACH ROW WHEN NEW.instance_token='owner' AND NEW.evidence_revision=(SELECT MAX(evidence_revision)+1 FROM runtime_owner_evidence WHERE instance_token='owner') BEGIN SELECT RAISE(ABORT,'g11b-owner-record-fault'); END")
        .execute(&mut *c).await.unwrap();
    let before = snapshot(&mut c).await;
    sqlx::query("BEGIN IMMEDIATE").execute(&mut *c).await.unwrap();
    let actual = post_ack::contain_and_readback(&mut c, &scope, &state.owner, expected, NOW)
        .await.unwrap();
    let encoded = record(&state, &proof, Some(&actual)).unwrap();
    let error = rows::retire_owner(&mut c, &scope, &state, &encoded, NOW).await.unwrap_err();
    assert!(matches!(&error, sqlx::Error::Database(e)
        if e.message() == "g11b-owner-record-fault"), "{error}");
    assert_ne!(business_rows(&snapshot(&mut c).await), business_rows(&before));
    let old_current: i64 = sqlx::query_scalar("SELECT is_current FROM runtime_owner_evidence WHERE instance_token=? AND evidence_revision=?")
        .bind(&state.owner.token).bind(state.owner.revision).fetch_one(&mut *c).await.unwrap();
    assert_eq!(old_current, 0);
    let inserted: i64 = sqlx::query_scalar("SELECT count(*) FROM runtime_owner_evidence WHERE instance_token=? AND evidence_revision=?")
        .bind(&state.owner.token).bind(state.owner.revision + 1).fetch_one(&mut *c).await.unwrap();
    assert_eq!(inserted, 0);
    sqlx::query("ROLLBACK").execute(&mut *c).await.unwrap();
    assert_eq!(snapshot(&mut c).await, before);
    assert_eq!(inputs::read_inputs(&mut c, &state.owner, &id.delivery_id).await.unwrap(), *expected);
    assert_eq!(state::read(&mut c).await.unwrap().unwrap(), state);
    drop(c);
    f.pool.close().await;
    drop(f);
    assert!(!root.exists(), "fixture directory removed");
    eprintln!("G11b owner-record fault: rolled back, pool closed, TempDir removed");
}

async fn assert_lineage(c: &mut SqliteConnection, state: &State, scope: &RecoveryScope) {
    let runtime = text_identity("runtime_instances", &state.owner.token).unwrap();
    require_lineage(c, &scope.context(), EffectDomain::Matrix, &runtime).await.unwrap();
    for revision in [state.owner.revision, state.owner.revision + 1] {
        let key = sqlx::query_scalar("SELECT json_array('text:'||hex(CAST(instance_token AS BLOB)),'integer:'||hex(CAST(runtime_generation AS BLOB)),'integer:'||hex(CAST(evidence_revision AS BLOB))) FROM runtime_owner_evidence WHERE instance_token=? AND evidence_revision=?")
            .bind(&state.owner.token).bind(revision).fetch_one(&mut *c).await.unwrap();
        let id = inventory::RowIdentity { table: "runtime_owner_evidence".into(), key };
        require_lineage(c, &scope.context(), EffectDomain::Matrix, &id).await.unwrap();
    }
}

fn business_rows(rows: &[(String, String, String)]) -> Vec<(String, String, String)> {
    rows.iter().filter(|(table, _, _)| matches!(table.as_str(),
        "task_admissions" | "delivery_dispositions" | "execution_leases"
        | "task_continuations" | "workspace_claims"
    )).cloned().collect()
}

async fn assert_encoding(
    c: &mut SqliteConnection,
    legacy: &State,
    state: &State,
    proof: &Exclusion,
    actual: &Inputs,
) {
    let before = snapshot(c).await;
    let count: i64 = sqlx::query_scalar("SELECT total_changes()").fetch_one(&mut *c).await.unwrap();
    let legacy_proof = Exclusion::modeled(legacy.owner.clone());
    let old = serde_json::to_string(&json!({"kind":"safe-succession-v1","source":legacy,"exclusion":legacy_proof,"historical_joined":false})).unwrap();
    assert_eq!(record(legacy, &legacy_proof, None).unwrap(), old);
    for error in [
        record(state, proof, None).unwrap_err(),
        record(legacy, &legacy_proof, Some(actual)).unwrap_err(),
    ] {
        assert_eq!(error.to_string(), refused().to_string());
    }
    let after: i64 = sqlx::query_scalar("SELECT total_changes()").fetch_one(&mut *c).await.unwrap();
    assert_eq!(after, count);
    assert_eq!(snapshot(c).await, before);
}

pub(super) fn modeled_proof(state: &State) -> Exclusion {
    let mut proof = Exclusion::modeled(state.owner.clone());
    proof.kind = "current-scoped-exclusion-v2".into();
    proof.post_ack = Some(state.post_ack.as_ref().unwrap().attempt.identity.clone());
    proof.boot = serde_json::from_value(json!({
        "current": state.owner.boot, "absence": "same-boot-pid-absent"
    })).unwrap();
    assert!(proof.boot.as_ref().unwrap().valid_for(&state.owner));
    proof
}
