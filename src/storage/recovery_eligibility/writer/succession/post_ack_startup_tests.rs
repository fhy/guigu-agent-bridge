use super::{pre_accept_tests, tests};
use crate::acp::AcpAttemptIdentity;
use crate::native_succession::{
    post_ack, pre_accept,
    state::{self, Owner, State},
};
use crate::storage::session_owner_binding::SessionOwnerBinding;
use sqlx::SqliteConnection;

const TASK: &str = "task-g10c";
const DELIVERY: &str = "delivery-g10c";
const ENDPOINT: &str = "endpoint-g10c";
const SESSION: &str = "session-g10c";
const RESOURCE: &str = "resource-g10c";
const LEASE_OWNER: &str = "lease-owner-g10c";

#[tokio::test]
async fn r141_g10c_state_selects_ack() {
    let f = tests::fixture(false).await;
    let root = f.root.path().to_path_buf();
    let mut c = f.pool.acquire().await.unwrap();
    let initial = read_unchanged(&mut c).await.unwrap().unwrap();
    assert!(initial.post_ack.is_none());
    assert!(initial.pre_accept.is_none());
    let identity = seed_ack(&mut c, &initial.owner).await;
    let before = changes(&mut c).await;
    let inputs = post_ack::inputs::read_inputs(&mut c, &initial.owner, DELIVERY)
        .await
        .unwrap();
    assert_eq!(inputs.attempt.identity, identity);
    let selected = read_unchanged(&mut c).await.unwrap().unwrap();
    assert_eq!(selected.post_ack.as_ref(), Some(&inputs));
    assert!(selected.pre_accept.is_none());
    assert_eq!(selected.owner, initial.owner);
    let encoded = serde_json::to_string(&selected).unwrap();
    assert_eq!(serde_json::from_str::<State>(&encoded).unwrap(), selected);
    assert_eq!(changes(&mut c).await, before);
    drop(c);
    f.pool.close().await;
    drop(f);
    assert!(!root.exists(), "fixture directory removed");
}

#[tokio::test]
async fn r141_g10c_state_refuses_invalid_ack() {
    let f = tests::fixture(false).await;
    let root = f.root.path().to_path_buf();
    let mut c = f.pool.acquire().await.unwrap();
    let owner = read_unchanged(&mut c).await.unwrap().unwrap().owner;
    seed_ack(&mut c, &owner).await;
    for (query, reason) in [
        ("UPDATE delivery_dispositions SET child_fingerprint='malformed' WHERE delivery_id='delivery-g10c'", "post-ack-identity"),
        ("UPDATE execution_leases SET owner_token='foreign' WHERE resource_key='resource-g10c'", "post-ack-association"),
        ("UPDATE execution_leases SET state='released' WHERE resource_key='resource-g10c'", "post-ack-association"),
    ] {
        sqlx::query("SAVEPOINT fault").execute(&mut *c).await.unwrap();
        sqlx::query(query).execute(&mut *c).await.unwrap();
        assert_refusal(read_unchanged(&mut c).await, reason);
        sqlx::query("ROLLBACK TO fault").execute(&mut *c).await.unwrap();
        sqlx::query("RELEASE fault").execute(&mut *c).await.unwrap();
    }
    let before = changes(&mut c).await;
    let inputs = post_ack::inputs::read_inputs(&mut c, &owner, DELIVERY).await.unwrap();
    let foreign_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM task_admissions WHERE runtime_instance=? AND state='dispatching'",
    ).bind("foreign-owner").fetch_one(&mut *c).await.unwrap();
    assert_eq!(foreign_count, 0);
    assert_refusal(
        pre_accept::read_excluding(&mut c, "foreign-owner", Some(&inputs)).await,
        "pre-acceptance-exclusion-owner",
    );
    assert_eq!(changes(&mut c).await, before);
    let mut empty_task = inputs;
    empty_task.attempt.identity.task_id.clear();
    assert_refusal(
        pre_accept::read_excluding(&mut c, &owner.token, Some(&empty_task)).await,
        "pre-acceptance-exclusion-owner",
    );
    assert_eq!(changes(&mut c).await, before);
    assert!(read_unchanged(&mut c).await.unwrap().unwrap().post_ack.is_some());
    drop(c);
    f.pool.close().await;
    drop(f);
    assert!(!root.exists(), "fixture directory removed");
}

#[tokio::test]
async fn r141_g10c_state_preserves_legacy_and_rejects_mixed() {
    let f = pre_accept_tests::seeded().await;
    let root = f.root.path().to_path_buf();
    let mut c = f.pool.acquire().await.unwrap();
    let initial = read_unchanged(&mut c).await.unwrap().unwrap();
    let legacy = initial.pre_accept.as_ref().expect("legacy selected");
    assert!(initial.post_ack.is_none());
    let before = changes(&mut c).await;
    assert_eq!(pre_accept::read(&mut c, &initial.owner.token).await.unwrap().as_ref(), Some(legacy));
    assert_eq!(changes(&mut c).await, before);
    let identity = seed_ack(&mut c, &initial.owner).await;
    assert_ne!(identity.task_id, legacy.task);
    assert_ne!(identity.delivery_id, legacy.delivery);
    let before = changes(&mut c).await;
    let inputs = post_ack::inputs::read_inputs(&mut c, &initial.owner, DELIVERY)
        .await
        .unwrap();
    assert_eq!(inputs.attempt.identity, identity);
    assert_refusal(read_unchanged(&mut c).await, "mixed-delivery-inputs");
    assert_eq!(changes(&mut c).await, before);
    sqlx::query("UPDATE delivery_dispositions SET state='acknowledged' WHERE delivery_id=?")
        .bind(&legacy.delivery)
        .execute(&mut *c).await.unwrap();
    assert_refusal(read_unchanged(&mut c).await, "pre-acceptance-shape");
    drop(c);
    f.pool.close().await;
    drop(f);
    assert!(!root.exists(), "fixture directory removed");
}

async fn changes(c: &mut SqliteConnection) -> i64 {
    sqlx::query_scalar("SELECT total_changes()")
        .fetch_one(c)
        .await
        .unwrap()
}

async fn read_unchanged(c: &mut SqliteConnection) -> Result<Option<State>, sqlx::Error> {
    let before = changes(c).await;
    let result = state::read(c).await;
    assert_eq!(changes(c).await, before, "State reader must not write");
    result
}

fn assert_refusal<T: std::fmt::Debug>(result: Result<T, sqlx::Error>, expected: &str) {
    let error = result.unwrap_err();
    assert!(
        matches!(&error, sqlx::Error::Protocol(reason)
            if reason == &format!("native-succession/{expected}")),
        "{error}"
    );
}

fn identity(owner: &Owner) -> AcpAttemptIdentity {
    AcpAttemptIdentity::new(
        TASK.into(),
        DELIVERY.into(),
        1,
        ENDPOINT.into(),
        SessionOwnerBinding::digest(SESSION),
        owner.token.clone(),
        owner.generation,
        RESOURCE.into(),
        LEASE_OWNER.into(),
        1,
        20,
        110,
        owner.boot.clone(),
        "child-executable-g10c".into(),
        0,
        0,
    )
}

pub(super) async fn seed_ack(c: &mut SqliteConnection, owner: &Owner) -> AcpAttemptIdentity {
    let at = chrono::Utc::now().to_rfc3339();
    let expires = (chrono::Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
    seed_entities(c, &at).await;
    let identity = identity(owner);
    sqlx::query("INSERT INTO task_admissions(task_id,state,revision,runtime_instance,created_at,updated_at) VALUES(?,'dispatching',1,?,?,?)")
        .bind(TASK).bind(&owner.token).bind(&at).bind(&at)
        .execute(&mut *c).await.unwrap();
    sqlx::query("INSERT INTO deliveries(delivery_id,task_id,attempt,target_endpoint_id,dispatched_at,acknowledged_at) VALUES(?,?,1,?,?,?)")
        .bind(DELIVERY).bind(TASK).bind(ENDPOINT).bind(&at).bind(&at)
        .execute(&mut *c).await.unwrap();
    sqlx::query("INSERT INTO delivery_dispositions(delivery_id,task_id,attempt,state,session_id,child_fingerprint) VALUES(?,?,1,'acknowledged',?,?)")
        .bind(DELIVERY).bind(TASK).bind(SESSION).bind(identity.serialize().unwrap())
        .execute(&mut *c).await.unwrap();
    sqlx::query("INSERT INTO execution_leases(resource_key,task_id,owner_token,fence,state,acquired_at,heartbeat_at,expires_at) VALUES(?,?,?,1,'recovery_needed',?,?,?)")
        .bind(RESOURCE).bind(TASK).bind(LEASE_OWNER).bind(&at).bind(&at).bind(&expires)
        .execute(&mut *c).await.unwrap();
    identity
}

async fn seed_entities(c: &mut SqliteConnection, at: &str) {
    sqlx::query("INSERT INTO conversations(conversation_id,participants_json) VALUES(?,'[]')")
        .bind("conversation-g10c")
        .execute(&mut *c).await.unwrap();
    sqlx::query("INSERT INTO agents(endpoint_id,agent_id,transport,enabled,capabilities_json) VALUES(?,'agent-g10c','acp',1,'[]')")
        .bind(ENDPOINT)
        .execute(&mut *c).await.unwrap();
    sqlx::query("INSERT INTO sessions(session_id,endpoint_id,conversation_id,cwd,backend_id,protocol_version,state,created_at,updated_at) VALUES(?,?,?,?,'g10c@1',1,'ready',?,?)")
        .bind(SESSION).bind(ENDPOINT).bind("conversation-g10c")
        .bind("/synthetic/g10c").bind(at).bind(at)
        .execute(&mut *c).await.unwrap();
    sqlx::query("INSERT INTO tasks(task_id,root_task_id,from_agent,to_agent,conversation_id,text,priority,depth,hops,version) VALUES(?,?,?,?,'conversation-g10c','fixture',1,0,0,0)")
        .bind(TASK).bind(TASK).bind("from-g10c").bind(ENDPOINT)
        .execute(&mut *c).await.unwrap();
}

async fn publication_snapshot(pool: &sqlx::SqlitePool) -> (State, Vec<(String, String, String)>) {
    use crate::storage::recovery_eligibility::inventory;
    let mut c = pool.acquire().await.unwrap();
    let state = read_unchanged(&mut c).await.unwrap().unwrap();
    let mut rows = Vec::new();
    for identity in inventory::identities(&mut c).await.unwrap() {
        let snapshot = inventory::snapshot(&mut c, &identity).await.unwrap();
        rows.push((identity.table, identity.key, snapshot.digest));
    }
    rows.sort();
    (state, rows)
}

#[tokio::test]
async fn r141_g10d_publication_refuses_unbound_or_invalid_boot() {
    let f = tests::fixture(false).await;
    let root = f.root.path().to_path_buf();
    let mut c = f.pool.acquire().await.unwrap();
    let owner = read_unchanged(&mut c).await.unwrap().unwrap().owner;
    let identity = seed_ack(&mut c, &owner).await;
    drop(c);
    let before = publication_snapshot(&f.pool).await;
    let base = super::Exclusion::modeled(owner.clone());
    for case in 0..6 {
        let mut proof = base.clone();
        proof.post_ack = Some(identity.clone());
        proof.boot = serde_json::from_value(serde_json::json!({
            "current": owner.boot, "absence": "same-boot-pid-absent"
        })).unwrap();
        match case {
            0 => proof.post_ack = None,
            1 => proof.post_ack.as_mut().unwrap().delivery_id = "different-delivery".into(),
            2 => proof.boot = None,
            3 => proof.boot = serde_json::from_value(serde_json::json!({
                "current": owner.boot, "absence": "invalid"
            })).unwrap(),
            4 => proof.boot = serde_json::from_value(serde_json::json!({
                "current": owner.boot, "absence": "different-boot"
            })).unwrap(),
            _ => proof.boot = serde_json::from_value(serde_json::json!({
                "current": "malformed", "absence": "different-boot"
            })).unwrap(),
        }
        let calls = std::cell::Cell::new(0);
        let error = super::publish(&f.pool, &before.0, &proof, &[], || {
            calls.set(calls.get() + 1);
            Err(sqlx::Error::Protocol("g10d-unexpected-revalidation".into()))
        }).await.unwrap_err();
        assert_eq!(error.to_string(), super::refused().to_string(), "case {case}");
        assert_eq!(calls.get(), 0, "case {case}");
        assert!(publication_snapshot(&f.pool).await == before, "case {case}: unchanged");
    }
    f.pool.close().await;
    drop(f);
    assert!(!root.exists(), "fixture directory removed");
}

#[tokio::test]
async fn r141_g10d_publication_binding_reaches_revalidation() {
    let f = tests::fixture(false).await;
    let root = f.root.path().to_path_buf();
    let initial = publication_snapshot(&f.pool).await;
    assert!(initial.0.post_ack.is_none());
    for with_ack in [false, true] {
        if with_ack {
            let mut c = f.pool.acquire().await.unwrap();
            seed_ack(&mut c, &initial.0.owner).await;
        }
        let before = publication_snapshot(&f.pool).await;
        let mut proof = super::Exclusion::modeled(before.0.owner.clone());
        if let Some(inputs) = &before.0.post_ack {
            proof.post_ack = Some(inputs.attempt.identity.clone());
            proof.boot = serde_json::from_value(serde_json::json!({
                "current": before.0.owner.boot, "absence": "same-boot-pid-absent"
            })).unwrap();
        } else {
            assert!(!with_ack);
            assert!(proof.post_ack.is_none() && proof.boot.is_none());
        }
        let calls = std::cell::Cell::new(0);
        let sentinel = "g10d-first-revalidation-boundary";
        let error = super::publish(&f.pool, &before.0, &proof, &[], || {
            calls.set(calls.get() + 1);
            Err(sqlx::Error::Protocol(sentinel.into()))
        }).await.unwrap_err();
        assert!(matches!(error, sqlx::Error::Protocol(reason) if reason == sentinel));
        assert_eq!(calls.get(), 1, "ACK={with_ack}");
        assert!(publication_snapshot(&f.pool).await == before, "ACK={with_ack}: unchanged");
    }
    f.pool.close().await;
    drop(f);
    assert!(!root.exists(), "fixture directory removed");
}
