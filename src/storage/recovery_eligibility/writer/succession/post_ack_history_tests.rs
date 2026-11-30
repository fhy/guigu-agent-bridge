use super::*;
use super::post_ack::transition_tests::{scope, seed_optional, snapshot};
use super::post_ack_record_tests::modeled_proof;
use super::post_ack_startup_tests::seed_ack;
use crate::native_succession::history;

const NOW: &str = "2026-11-30T15:00:00+00:00";
const TRANSITION: &str = "native-succession/history-post-ack-transition";
const IDENTITY: &str = "native-succession/history-succession-identity";

fn changed(base: &Value, path: &str, value: Value) -> Value {
    let mut changed = base.clone();
    *changed.pointer_mut(path).expect("existing test field") = value;
    changed
}

fn after_cases(base: &Value) -> Vec<Value> {
    [
        ("acknowledged_at", json!("changed")), ("session_id", json!("changed")),
        ("session_state", json!("closed")), ("task_version", json!(1)),
        ("admission_state", json!("running")), ("admission_revision", json!(9)),
        ("disposition_state", json!("acknowledged")), ("disposition_reason", json!("changed")),
        ("disposition_reap_status", json!("reaped")), ("disposition_reap_at", json!(NOW)),
        ("lease_state", json!("active")), ("lease_expires_at", json!("2026-11-30T16:00:00Z")),
        ("lease_acquired_at", json!("changed")), ("fingerprint", json!("changed")),
    ].into_iter().map(|(key, value)| {
        changed(base, &format!("/post_ack_contained/attempt/{key}"), value)
    }).collect()
}

fn before_cases(base: &Value) -> Vec<Value> {
    let mut cases: Vec<_> = [
        ("acknowledged_at", json!("")), ("session_id", json!("")),
        ("session_state", json!("invalid")), ("admission_state", json!("terminal")),
        ("admission_revision", json!(0)), ("admission_revision", json!(i64::MAX)),
        ("disposition_state", json!("terminal")), ("lease_state", json!("released")),
        ("fingerprint", json!("not-json")),
    ].into_iter().map(|(key, value)| {
        changed(base, &format!("/source/post_ack/attempt/{key}"), value)
    }).collect();
    for path in ["/source/post_ack", "/post_ack_contained", "/exclusion/post_ack"] {
        cases.push(changed(base, path, Value::Null));
    }
    for time in ["", "not-a-time"] {
        let mut value = changed(base, "/post_ack_contained/attempt/lease_heartbeat_at", json!(time));
        value["post_ack_contained"]["attempt"]["lease_expires_at"] = json!(time);
        cases.push(value);
    }
    cases
}

fn continuation_cases(base: &Value) -> Vec<Value> {
    let mut cases = vec![
        changed(base, "/post_ack_contained/continuation", Value::Null),
        changed(base, "/source/post_ack/continuation", Value::Null),
    ];
    for (side, key, value) in [
        ("source/post_ack", "state", json!("invalid")),
        ("source/post_ack", "revision", json!(0)),
        ("source/post_ack", "revision", json!(i64::MAX)),
        ("source/post_ack", "runtime_generation", json!("")),
        ("source/post_ack", "runtime_generation_version", json!(2)),
        ("source/post_ack", "digest", json!("z".repeat(64))),
        ("post_ack_contained", "state", json!("in_flight")),
        ("post_ack_contained", "revision", json!(9)),
        ("post_ack_contained", "runtime_generation", json!("changed")),
        ("post_ack_contained", "runtime_generation_version", json!(2)),
        ("post_ack_contained", "digest", json!("bad")),
        ("post_ack_contained", "digest", base["source"]["post_ack"]["continuation"]["digest"].clone()),
    ] {
        cases.push(changed(base, &format!("/{side}/continuation/{key}"), value));
    }
    cases
}

fn workspace_cases(base: &Value) -> Vec<Value> {
    let workspaces = &base["source"]["post_ack"]["workspaces"];
    let mut cases = vec![changed(base, "/post_ack_contained/workspaces", workspaces.clone())];
    for (key, value) in [
        ("claim_id", json!("")), ("canonical_path", json!("")), ("state", json!("released")),
        ("revision", json!(-1)), ("digest", json!("")), ("digest", json!("é".repeat(32))),
    ] {
        cases.push(changed(base, &format!("/source/post_ack/workspaces/0/{key}"), value));
    }
    cases.push(changed(base, "/source/post_ack/workspaces", json!([workspaces[0], workspaces[0]])));
    let mut many = Vec::new();
    for i in 0..17 {
        let mut workspace = workspaces[0].clone();
        workspace["claim_id"] = json!(format!("claim-{i}"));
        many.push(workspace);
    }
    cases.push(changed(base, "/source/post_ack/workspaces", json!(many)));
    cases
}

fn identity_cases(base: &Value) -> Vec<Value> {
    let mut cases = vec![
        changed(base, "/exclusion/post_ack/delivery_id", json!("other")),
        changed(base, "/source/post_ack/attempt/identity/delivery_id", json!("other")),
        changed(base, "/post_ack_contained/attempt/identity/delivery_id", json!("other")),
    ];
    for (key, replacement) in [
        ("runtime_instance", json!("foreign")), ("runtime_generation", json!(99)),
        ("boot_id", json!("11111111-1111-4111-8111-111111111111")),
        ("child_starttime", json!(0)), ("session_digest", json!("a".repeat(64))),
    ] {
        let mut value = base.clone();
        let mut id = value["exclusion"]["post_ack"].clone();
        id[key] = replacement;
        value["exclusion"]["post_ack"] = id.clone();
        for path in ["/source/post_ack/attempt", "/post_ack_contained/attempt"] {
            let attempt = value.pointer_mut(path).unwrap();
            attempt["identity"] = id.clone();
            attempt["fingerprint"] = json!(id.to_string());
        }
        cases.push(value);
    }
    cases
}

#[tokio::test]
async fn r141_g12a_record_transition_accepts_real_output() {
    for optional in [false, true] {
        let f = tests::fixture(false).await;
        let root = f.root.path().to_path_buf();
        let mut c = f.pool.acquire().await.unwrap();
        let initial = state::read(&mut c).await.unwrap().unwrap();
        let id = seed_ack(&mut c, &initial.owner).await;
        if optional {
            seed_optional(&mut c, &id).await;
        }
        let state = state::read(&mut c).await.unwrap().unwrap();
        let before = snapshot(&mut c).await;
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *c).await.unwrap();
        let actual = post_ack::contain_and_readback(&mut c, &scope(&state), &state.owner,
            state.post_ack.as_ref().unwrap(), NOW).await.unwrap();
        let encoded = record(&state, &modeled_proof(&state), Some(&actual)).unwrap();
        check(&mut c, &state, &encoded, None).await;
        let legacy = json!({"kind":"safe-succession-v1", "historical_joined":false,
            "source":{"owner":state.owner, "native_generation":state.native_generation,
                "operation":state.operation, "revision":state.revision},
            "exclusion":{"kind":"current-scoped-exclusion-v1", "owner":state.owner}});
        check(&mut c, &state, &legacy.to_string(), None).await;
        sqlx::query("ROLLBACK").execute(&mut *c).await.unwrap();
        assert_eq!(snapshot(&mut c).await, before);
        drop(c);
        f.pool.close().await;
        drop(f);
        assert!(!root.exists(), "fixture directory removed");
        eprintln!("G12a real output optional={optional}: rolled back, pool closed, TempDir removed");
    }
}

async fn check(c: &mut SqliteConnection, state: &State, encoded: &str, reason: Option<&str>) {
    let before = snapshot(c).await;
    let count: i64 = sqlx::query_scalar("SELECT total_changes()").fetch_one(&mut *c).await.unwrap();
    let row = sqlx::query("SELECT ? AS child_snapshot").bind(encoded)
        .fetch_one(&mut *c).await.unwrap();
    let mut next = state.owner.clone();
    next.revision += 1;
    let result = history::succeeded(&row, &next, &state.native_generation,
        &state.operation, state.revision + 1);
    match reason {
        None => result.unwrap(),
        Some(expected) => assert!(matches!(result, Err(sqlx::Error::Protocol(ref reason))
            if reason == expected), "unexpected history validation result"),
    }
    let after: i64 = sqlx::query_scalar("SELECT total_changes()").fetch_one(&mut *c).await.unwrap();
    assert_eq!(after, count);
    assert_eq!(snapshot(c).await, before);
}

#[tokio::test]
async fn r141_g12a_record_transition_refuses_drift() {
    let f = tests::fixture(false).await;
    let root = f.root.path().to_path_buf();
    let mut c = f.pool.acquire().await.unwrap();
    let initial = state::read(&mut c).await.unwrap().unwrap();
    let id = seed_ack(&mut c, &initial.owner).await;
    seed_optional(&mut c, &id).await;
    let state = state::read(&mut c).await.unwrap().unwrap();
    let before = snapshot(&mut c).await;
    sqlx::query("BEGIN IMMEDIATE").execute(&mut *c).await.unwrap();
    let actual = post_ack::contain_and_readback(&mut c, &scope(&state), &state.owner,
        state.post_ack.as_ref().unwrap(), NOW).await.unwrap();
    let encoded = record(&state, &modeled_proof(&state), Some(&actual)).unwrap();
    check(&mut c, &state, &encoded, None).await;
    let base: Value = serde_json::from_str(&encoded).unwrap();
    let cases = [after_cases(&base), before_cases(&base), continuation_cases(&base),
        workspace_cases(&base), identity_cases(&base)];
    let count: usize = cases.iter().map(Vec::len).sum();
    for value in cases.into_iter().flatten() {
        check(&mut c, &state, &value.to_string(), Some(TRANSITION)).await;
    }
    for (path, value) in [
        ("/exclusion/boot", Value::Null), ("/source/owner/token", json!("foreign")),
        ("/source/native_generation", json!("wrong")), ("/source/operation", json!("wrong")),
        ("/source/revision", json!(state.revision + 1)),
    ] {
        check(&mut c, &state, &changed(&base, path, value).to_string(), Some(IDENTITY)).await;
    }
    let mut v1 = changed(&base, "/exclusion/kind", json!("current-scoped-exclusion-v1"));
    v1["exclusion"].as_object_mut().unwrap().remove("boot");
    check(&mut c, &state, &v1.to_string(), Some(IDENTITY)).await;
    check(&mut c, &state, "{", Some("native-succession/history-succession-record")).await;
    sqlx::query("ROLLBACK").execute(&mut *c).await.unwrap();
    assert_eq!(snapshot(&mut c).await, before);
    drop(c);
    f.pool.close().await;
    drop(f);
    assert!(!root.exists(), "fixture directory removed");
    eprintln!("G12a drift: {count} transition cases + 7 existing-reason cases; rolled back, pool closed, TempDir removed");
}
