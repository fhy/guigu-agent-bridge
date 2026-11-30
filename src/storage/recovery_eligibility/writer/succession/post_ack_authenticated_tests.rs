use super::*;
use super::post_ack::transition_tests::{scope, seed_optional, snapshot};
use super::post_ack_record_tests::modeled_proof;
use super::post_ack_startup_tests::seed_ack;
use crate::native_succession::{history, post_ack::inputs::Inputs};
use crate::storage::recovery_eligibility::writer;

const NOW: &str = "2026-11-30T18:00:00+00:00";
const RECORD: &str = "native-succession/history-post-ack-record";
const AUTHORITY: &str = "offline-recovery-eligibility-refused";

fn history_drifts() -> Vec<(&'static str, &'static str)> {
    vec![
        ("UPDATE runtime_instances SET state='stopping' WHERE instance_token='owner'", RECORD),
        ("UPDATE runtime_instances SET process_fingerprint='changed' WHERE instance_token='owner'", RECORD),
        ("UPDATE runtime_owner_evidence SET child_snapshot=json_set(child_snapshot,'$.exclusion.observed_at','changed') WHERE instance_token='owner' AND is_current=1", "native-succession/history-classification"),
        ("DELETE FROM offline_recovery_rows WHERE table_name='runtime_owner_evidence' AND canonical_pk=(SELECT json_array('text:'||hex(CAST(instance_token AS BLOB)),'integer:'||hex(CAST(runtime_generation AS BLOB)),'integer:'||hex(CAST(evidence_revision AS BLOB))) FROM runtime_owner_evidence WHERE instance_token='owner' AND evidence_revision=(SELECT json_extract(child_snapshot,'$.source.owner.revision') FROM runtime_owner_evidence WHERE instance_token='owner' AND is_current=1))", "native-succession/history-classification"),
        ("DELETE FROM offline_recovery_rows WHERE table_name='runtime_owner_evidence' AND canonical_pk=(SELECT json_array('text:'||hex(CAST(instance_token AS BLOB)),'integer:'||hex(CAST(runtime_generation AS BLOB)),'integer:'||hex(CAST(evidence_revision AS BLOB))) FROM runtime_owner_evidence WHERE instance_token='owner' AND is_current=1)", "native-succession/history-classification"),
        ("UPDATE runtime_owner_evidence SET pid=pid+1 WHERE instance_token='owner' AND is_current=0", "native-succession/history-lineage"),
        ("UPDATE runtime_owner_evidence SET child_snapshot='{' WHERE instance_token='owner' AND is_current=1", "native-succession/history-succession-record"),
        ("UPDATE runtime_owner_evidence SET child_snapshot=json_remove(child_snapshot,'$.post_ack_contained') WHERE instance_token='owner' AND is_current=1", "native-succession/history-post-ack-transition"),
        ("UPDATE task_admissions SET revision=revision+1 WHERE task_id='task-g10c'", "native-succession/post-ack-persisted"),
        ("UPDATE task_continuations SET next_prompt='changed' WHERE task_id='task-g10c'", "native-succession/post-ack-persisted"),
    ]
}

fn bad_contexts(context: &EligibilityContext) -> Vec<(EligibilityContext, &'static str)> {
    let mut cases = Vec::new();
    for case in 0..8 {
        let mut bad = context.clone();
        let EligibilityContext::NonAdmin {
            generation, revision, matrix_enabled, matrix_operation,
        } = &mut bad else { panic!("native context") };
        match case {
            0 => *generation = "wrong".into(),
            1 => *matrix_operation = Some("wrong".into()),
            2 => *revision += 1,
            3 => *matrix_enabled = false,
            4 => *matrix_operation = None,
            5 => generation.clear(),
            6 => *revision = 0,
            _ => *matrix_operation = Some(String::new()),
        }
        cases.push((bad, if case < 3 { AUTHORITY } else { RECORD }));
    }
    cases.push((EligibilityContext::Admin {
        generation: "generation".into(), root: "root".into(), operation: "admin".into(),
        plan: "plan".into(), revision: 1, matrix_enabled: true, matrix_operation: "matrix".into(),
    }, RECORD));
    cases
}

#[tokio::test]
async fn r141_g12c_authenticates_record_and_live_facts() {
    for mode in [0, 1, 2] {
        let (f, stale, context, expected) = committed(mode).await;
        let root = f.root.path().to_path_buf();
        let mut c = f.pool.acquire().await.unwrap();
        let before = snapshot(&mut c).await;
        sqlx::query("BEGIN").execute(&mut *c).await.unwrap();
        let stored: String = sqlx::query_scalar("SELECT child_snapshot FROM runtime_owner_evidence WHERE instance_token=? AND is_current=1")
            .bind("owner").fetch_one(&mut *c).await.unwrap();
        let value: Value = serde_json::from_str(&stored).unwrap();
        let persisted: Option<Inputs> = value.get("post_ack_contained")
            .map(|after| serde_json::from_value(after.clone()).unwrap());
        assert_eq!(persisted, expected);
        check(&mut c, "owner", &context, Ok(expected.as_ref())).await;
        check(&mut c, "owner", &stale, Err(AUTHORITY)).await;
        sqlx::query("ROLLBACK").execute(&mut *c).await.unwrap();
        assert_eq!(snapshot(&mut c).await, before);
        drop(c);
        f.pool.close().await;
        drop(f);
        assert!(!root.exists(), "fixture directory removed");
        eprintln!("G12c authenticated mode={mode}: read rolled back, pool closed, TempDir removed");
    }
}

async fn check(
    c: &mut SqliteConnection,
    token: &str,
    context: &EligibilityContext,
    expected: Result<Option<&Inputs>, &str>,
) {
    let before = snapshot(c).await;
    let count: i64 = sqlx::query_scalar("SELECT total_changes()").fetch_one(&mut *c).await.unwrap();
    let result = history::read_contained(c, token, context).await;
    match expected {
        Ok(expected) => assert_eq!(result.unwrap().as_ref(), expected),
        Err(expected) => {
            let error = result.err().expect("authentication must refuse");
            assert!(matches!(&error, sqlx::Error::Protocol(reason) if reason == expected),
                "unexpected authentication boundary: {error}");
        }
    }
    let after: i64 = sqlx::query_scalar("SELECT total_changes()").fetch_one(&mut *c).await.unwrap();
    assert_eq!(after, count);
    assert_eq!(snapshot(c).await, before);
}

async fn committed(mode: u8) -> (tests::Fixture, EligibilityContext, EligibilityContext, Option<Inputs>) {
    let f = tests::fixture(false).await;
    let mut c = f.pool.acquire().await.unwrap();
    let initial = state::read(&mut c).await.unwrap().unwrap();
    if mode != 0 {
        let id = seed_ack(&mut c, &initial.owner).await;
        if mode == 2 {
            seed_optional(&mut c, &id).await;
        }
    }
    let state = state::read(&mut c).await.unwrap().unwrap();
    assert_eq!(state.owner.token, "owner");
    drop(c);
    let scope = scope(&state);
    let stale = scope.context();
    let mut tx = writer::begin(&f.pool, Some(&scope)).await.unwrap();
    let mutation = writer::prepare_control(&mut tx, Some(&scope)).await.unwrap();
    let after = match &state.post_ack {
        Some(before) => Some(post_ack::contain_and_readback(&mut tx, &scope, &state.owner, before, NOW)
            .await.unwrap()),
        None => None,
    };
    let proof = if after.is_some() { modeled_proof(&state) } else { Exclusion::modeled(state.owner.clone()) };
    let encoded = record(&state, &proof, after.as_ref()).unwrap();
    rows::retire_owner(&mut tx, &scope, &state, &encoded, NOW).await.unwrap();
    writer::complete_control(&mut tx, Some(&scope), mutation).await.unwrap();
    tx.commit().await.unwrap();
    let context = scope.context();
    let EligibilityContext::NonAdmin { revision, .. } = &context else { panic!("native context") };
    assert_eq!(*revision, state.revision + 1);
    (f, stale, context, after)
}

#[tokio::test]
async fn r141_g12c_refuses_untrusted_history() {
    let (f, _, context, expected) = committed(2).await;
    let root = f.root.path().to_path_buf();
    let mut c = f.pool.acquire().await.unwrap();
    sqlx::query("BEGIN IMMEDIATE").execute(&mut *c).await.unwrap();
    let before = snapshot(&mut c).await;
    check(&mut c, "owner", &context, Ok(expected.as_ref())).await;
    for (bad, reason) in bad_contexts(&context) {
        check(&mut c, "owner", &bad, Err(reason)).await;
    }
    for token in ["", "missing-owner"] {
        check(&mut c, token, &context, Err(RECORD)).await;
    }
    let trigger: String = sqlx::query_scalar("SELECT sql FROM sqlite_schema WHERE type='trigger' AND name='offline_recovery_row_no_delete'")
        .fetch_one(&mut *c).await.unwrap();
    for (query, reason) in history_drifts() {
        sqlx::query("SAVEPOINT drift").execute(&mut *c).await.unwrap();
        if query.starts_with("DELETE FROM offline_recovery_rows") {
            // Inject missing classification only within this rollback-only corruption case.
            sqlx::query("DROP TRIGGER offline_recovery_row_no_delete").execute(&mut *c).await.unwrap();
        }
        sqlx::query(query).execute(&mut *c).await.unwrap();
        check(&mut c, "owner", &context, Err(reason)).await;
        sqlx::query("ROLLBACK TO drift").execute(&mut *c).await.unwrap();
        sqlx::query("RELEASE drift").execute(&mut *c).await.unwrap();
        assert_eq!(snapshot(&mut c).await, before);
        let restored: String = sqlx::query_scalar("SELECT sql FROM sqlite_schema WHERE type='trigger' AND name='offline_recovery_row_no_delete'")
            .fetch_one(&mut *c).await.unwrap();
        assert_eq!(restored, trigger, "classification protection restored");
    }
    sqlx::query("ROLLBACK").execute(&mut *c).await.unwrap();
    assert_eq!(snapshot(&mut c).await, before);
    drop(c);
    f.pool.close().await;
    drop(f);
    assert!(!root.exists(), "fixture directory removed");
    eprintln!("G12c untrusted history: 9 context, 2 token, 10 SQL cases; rolled back, pool closed, TempDir removed");
}
