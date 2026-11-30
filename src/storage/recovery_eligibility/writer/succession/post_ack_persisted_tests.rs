use super::*;
use super::post_ack::transition_tests::{scope, seed_optional, snapshot};
use super::post_ack_record_tests::modeled_proof;
use super::post_ack_startup_tests::seed_ack;
use crate::native_succession::{post_ack::{inputs::{self, Inputs}, persisted}, state::Owner};

const NOW: &str = "2026-11-30T16:00:00+00:00";

fn fact_drifts() -> Vec<(&'static str, &'static str)> {
    vec![
        ("UPDATE runtime_instances SET state='stopping' WHERE instance_token='owner'", "post-ack-persisted"),
        ("UPDATE task_admissions SET revision=revision+1 WHERE task_id='task-g10c'", "post-ack-persisted"),
        ("UPDATE deliveries SET acknowledged_at='changed' WHERE delivery_id='delivery-g10c'", "post-ack-persisted"),
        ("UPDATE delivery_dispositions SET child_fingerprint='malformed' WHERE delivery_id='delivery-g10c'", "post-ack-identity"),
        ("UPDATE sessions SET conversation_id='conversation-g12b-other' WHERE session_id='session-g10c'", "post-ack-association"),
        ("UPDATE tasks SET version=version+1 WHERE task_id='task-g10c'", "post-ack-persisted"),
        ("UPDATE delivery_dispositions SET reason_code='changed' WHERE delivery_id='delivery-g10c'", "post-ack-persisted"),
        ("UPDATE task_continuations SET next_prompt='changed' WHERE task_id='task-g10c'", "post-ack-persisted"),
        ("DELETE FROM task_continuations WHERE task_id='task-g10c'", "post-ack-persisted"),
        ("INSERT INTO workspace_claims(claim_id,runtime_owner,task_id,canonical_path,path_components_json,owner_fence,revision,state,created_at,updated_at) VALUES('claim-g12b-drift','lease-owner-g10c','task-g10c','/g12b/work','[]',1,1,'active','now','now')", "post-ack-persisted"),
    ]
}

fn lease_drifts() -> Vec<&'static str> {
    vec![
        "UPDATE execution_leases SET state='active' WHERE resource_key='resource-g10c'",
        "UPDATE execution_leases SET owner_token='foreign' WHERE resource_key='resource-g10c'",
        "UPDATE execution_leases SET fence=fence+1 WHERE resource_key='resource-g10c'",
        "UPDATE execution_leases SET acquired_at='changed' WHERE resource_key='resource-g10c'",
        "UPDATE execution_leases SET heartbeat_at='changed' WHERE resource_key='resource-g10c'",
        "UPDATE execution_leases SET expires_at='changed' WHERE resource_key='resource-g10c'",
        "UPDATE execution_leases SET task_id='task-g12b-next',fence=fence+1 WHERE resource_key='resource-g10c'",
        "UPDATE execution_leases SET task_id='task-g12b-next',owner_token='owner-g12b-next' WHERE resource_key='resource-g10c'",
        "INSERT INTO execution_leases(resource_key,task_id,owner_token,fence,state,acquired_at,heartbeat_at,expires_at) VALUES('resource-g12b-extra','task-g10c','other-owner',1,'released','now','now','now')",
    ]
}

#[tokio::test]
async fn r141_g12b_persisted_facts_and_slot_reuse() {
    for optional in [false, true] {
        let (f, owner, expected) = contained(optional).await;
        let root = f.root.path().to_path_buf();
        let mut c = f.pool.acquire().await.unwrap();
        let before = snapshot(&mut c).await;
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *c).await.unwrap();
        check(&mut c, &owner, &expected, None).await;
        for status in ["prompting", "closed"] {
            sqlx::query("UPDATE sessions SET state=? WHERE session_id=?")
                .bind(status).bind(&expected.attempt.session_id).execute(&mut *c).await.unwrap();
            check(&mut c, &owner, &expected, None).await;
        }
        if optional {
            successor_reuse(&mut c, &owner, &expected).await;
        }
        assert_eq!(old_business(&snapshot(&mut c).await), old_business(&before));
        sqlx::query("ROLLBACK").execute(&mut *c).await.unwrap();
        assert_eq!(snapshot(&mut c).await, before);
        drop(c);
        f.pool.close().await;
        drop(f);
        assert!(!root.exists(), "fixture directory removed");
        eprintln!("G12b persisted optional={optional}: rolled back, pool closed, TempDir removed");
    }
}

fn old_business(rows: &[(String, String, String)]) -> Vec<(String, String, String)> {
    rows.iter().filter(|(table, _, _)| matches!(table.as_str(),
        "deliveries" | "task_admissions" | "delivery_dispositions" | "task_continuations"
    )).cloned().collect()
}

async fn successor_reuse(c: &mut SqliteConnection, owner: &Owner, expected: &Inputs) {
    seed_successor(c, expected).await;
    sqlx::query("UPDATE execution_leases SET task_id='task-g12b-next',owner_token='owner-g12b-next',fence=fence+1,state='active',acquired_at='2026-11-30T17:00:00Z',heartbeat_at='2026-11-30T17:00:00Z',expires_at='2026-11-30T18:00:00Z' WHERE resource_key=?")
        .bind(&expected.attempt.identity.resource_key).execute(&mut *c).await.unwrap();
    check(c, owner, expected, None).await;
    let before = snapshot(c).await;
    let count: i64 = sqlx::query_scalar("SELECT total_changes()").fetch_one(&mut *c).await.unwrap();
    let active: i64 = sqlx::query_scalar("SELECT count(*) FROM execution_leases WHERE state='active'")
        .fetch_one(&mut *c).await.unwrap();
    assert_eq!(active, 1);
    assert!(!crate::storage::owner_restart::guards::work_clear(c).await.unwrap());
    let result = inputs::read_inputs_for_containment(c, owner, &expected.attempt.identity.delivery_id).await;
    assert!(matches!(result, Err(sqlx::Error::Protocol(ref reason))
        if reason == "native-succession/post-ack-association"));
    let after: i64 = sqlx::query_scalar("SELECT total_changes()").fetch_one(&mut *c).await.unwrap();
    assert_eq!(after, count);
    assert_eq!(snapshot(c).await, before);
    sqlx::query("UPDATE execution_leases SET state='released' WHERE resource_key=?")
        .bind(&expected.attempt.identity.resource_key).execute(&mut *c).await.unwrap();
    check(c, owner, expected, None).await;
}

async fn seed_successor(c: &mut SqliteConnection, expected: &Inputs) {
    sqlx::query("INSERT INTO conversations(conversation_id,participants_json) VALUES('conversation-g12b-other','[]')")
        .execute(&mut *c).await.unwrap();
    sqlx::query("INSERT INTO tasks(task_id,root_task_id,from_agent,to_agent,conversation_id,text,priority,depth,hops,version) SELECT 'task-g12b-next','task-g12b-next',from_agent,to_agent,conversation_id,'next',1,0,0,0 FROM tasks WHERE task_id=?")
        .bind(&expected.attempt.identity.task_id).execute(&mut *c).await.unwrap();
}

async fn check(c: &mut SqliteConnection, owner: &Owner, expected: &Inputs, reason: Option<&str>) {
    let before = snapshot(c).await;
    let count: i64 = sqlx::query_scalar("SELECT total_changes()").fetch_one(&mut *c).await.unwrap();
    let result = persisted::validate(c, owner, expected).await;
    match reason {
        None => result.unwrap(),
        Some(reason) => assert!(matches!(result, Err(sqlx::Error::Protocol(ref actual))
            if actual == &format!("native-succession/{reason}")), "unexpected validator result"),
    }
    let after: i64 = sqlx::query_scalar("SELECT total_changes()").fetch_one(&mut *c).await.unwrap();
    assert_eq!(after, count);
    assert_eq!(snapshot(c).await, before);
}

async fn contained(optional: bool) -> (tests::Fixture, Owner, Inputs) {
    let f = tests::fixture(false).await;
    let mut c = f.pool.acquire().await.unwrap();
    let initial = state::read(&mut c).await.unwrap().unwrap();
    let id = seed_ack(&mut c, &initial.owner).await;
    if optional {
        seed_optional(&mut c, &id).await;
    }
    let state = state::read(&mut c).await.unwrap().unwrap();
    let scope = scope(&state);
    sqlx::query("BEGIN IMMEDIATE").execute(&mut *c).await.unwrap();
    let actual = post_ack::contain_and_readback(&mut c, &scope, &state.owner,
        state.post_ack.as_ref().unwrap(), NOW).await.unwrap();
    let record = record(&state, &modeled_proof(&state), Some(&actual)).unwrap();
    rows::retire_owner(&mut c, &scope, &state, &record, NOW).await.unwrap();
    sqlx::query("COMMIT").execute(&mut *c).await.unwrap();
    let mut owner = state.owner;
    owner.revision += 1;
    drop(c);
    (f, owner, actual)
}

#[tokio::test]
async fn r141_g12b_persisted_facts_refuse_drift() {
    for optional in [false, true] {
        let (f, owner, expected) = contained(optional).await;
        let root = f.root.path().to_path_buf();
        let mut c = f.pool.acquire().await.unwrap();
        let original = snapshot(&mut c).await;
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *c).await.unwrap();
        seed_successor(&mut c, &expected).await;
        check(&mut c, &owner, &expected, None).await;
        let mut wrong = owner.clone();
        wrong.revision -= 1;
        check(&mut c, &wrong, &expected, Some("post-ack-association")).await;
        let before = snapshot(&mut c).await;
        let cases = if optional {
            let mut cases = fact_drifts();
            cases.extend(lease_drifts().into_iter().map(|query| (query, "post-ack-persisted")));
            cases
        } else {
            // A present continuation references its lease resource; use the real absent case.
            vec![("DELETE FROM execution_leases WHERE resource_key='resource-g10c'", "post-ack-persisted")]
        };
        let count = cases.len();
        for (query, reason) in cases {
            sqlx::query("SAVEPOINT drift").execute(&mut *c).await.unwrap();
            sqlx::query(query).execute(&mut *c).await.unwrap();
            check(&mut c, &owner, &expected, Some(reason)).await;
            sqlx::query("ROLLBACK TO drift").execute(&mut *c).await.unwrap();
            sqlx::query("RELEASE drift").execute(&mut *c).await.unwrap();
            assert_eq!(snapshot(&mut c).await, before);
        }
        sqlx::query("ROLLBACK").execute(&mut *c).await.unwrap();
        assert_eq!(snapshot(&mut c).await, original);
        drop(c);
        f.pool.close().await;
        drop(f);
        assert!(!root.exists(), "fixture directory removed");
        eprintln!("G12b drift optional={optional}: {count} SQL cases + wrong Owner; rolled back, pool closed, TempDir removed");
    }
}
