//! Real-schema tests for the post-ACK association reader.
#![allow(dead_code)]

use crate::acp::AcpAttemptIdentity;
use crate::native_succession::post_ack::read_attempt;
use crate::native_succession::state::Owner;
use crate::storage::recovery_eligibility::{
    EffectDomain, RecoveryScope, bootstrap_nonadmin, inventory,
};
use crate::storage::session_owner_binding::SessionOwnerBinding;
use sqlx::SqliteConnection;

struct Fixture {
    _dir: tempfile::TempDir,
    pool: sqlx::SqlitePool,
    endpoint: String,
    task_id: String,
    delivery_id: String,
    session_id: String,
    runtime_token: String,
    lease_owner: String,
    resource_key: String,
    owner: Owner,
    identity: AcpAttemptIdentity,
    now: String,
    expires: String,
    scope: RecoveryScope,
}

impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::TempDir::new().unwrap();
        let pool = crate::storage::connect(dir.path().join("state.db"))
            .await
            .unwrap();
        crate::storage::migrate(&pool).await.unwrap();
        let scope = RecoveryScope::new(
            bootstrap_nonadmin(&pool, false).await.unwrap(),
            EffectDomain::Local,
            None,
        );
        let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
        let expires = (chrono::Utc::now() + chrono::Duration::hours(1))
            .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
        let endpoint = "00000000-0000-0000-0000-000000000001";
        let task_id = "task-g6b";
        let delivery_id = "delivery-g6b";
        let session_id = "session-g6b";
        let runtime_token = "runtime-g6b";
        let lease_owner = "lease-owner-g6b";
        let resource_key = "resource-g6b";
        let boot = "boot-g6b";
        let fingerprint = "pid:g6b";
        let mut conn = pool.acquire().await.unwrap();
        sqlx::query(
            "INSERT INTO conversations(conversation_id,participants_json) VALUES('conv-g6b','[]')",
        )
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO agents(endpoint_id,agent_id,transport,enabled,capabilities_json) VALUES(?,'g6b','acp',1,'[]')",
        )
        .bind(&endpoint)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO runtime_instances(instance_token,started_at,heartbeat_at,state,process_fingerprint) VALUES(?,?,?,'stopping',?)",
        )
        .bind(runtime_token)
        .bind(&now)
        .bind(&now)
        .bind(fingerprint)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO runtime_owner_evidence(instance_token,runtime_generation,evidence_revision,state,pid,proc_starttime,process_fingerprint,boot_id,boottime_ns,captured_at,barrier_epoch,barrier_state,in_flight_spawns,child_scan_state,child_snapshot,is_current) VALUES(?,1,1,'scan_pending',1,1,?,?,1,?,0,'open',0,'inaccessible','{}',1)",
        )
        .bind(runtime_token)
        .bind(fingerprint)
        .bind(boot)
        .bind(&now)
        .execute(&mut *conn)
        .await
        .unwrap();
        let session_digest = SessionOwnerBinding::digest(session_id);
        sqlx::query(
            "INSERT INTO sessions(session_id,endpoint_id,conversation_id,cwd,backend_id,protocol_version,state,created_at,updated_at) VALUES(?,?,?,?,'g6b@1',1,'ready',?,?)",
        )
        .bind(session_id)
        .bind(&endpoint)
        .bind("conv-g6b")
        .bind("/g6b/0")
        .bind(&now)
        .bind(&now)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO tasks(task_id,root_task_id,from_agent,to_agent,conversation_id,text,priority,depth,hops,version) VALUES(?,?,?,?,'conv-g6b','fixture',1,0,0,0)",
        )
        .bind(task_id)
        .bind(task_id)
        .bind("from")
        .bind(&endpoint)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO task_admissions(task_id,state,revision,runtime_instance,created_at,updated_at) VALUES(?,'dispatching',1,?,?,?)",
        )
        .bind(task_id)
        .bind(runtime_token)
        .bind(&now)
        .bind(&now)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO deliveries(delivery_id,task_id,attempt,target_endpoint_id,dispatched_at,acknowledged_at) VALUES(?,?,1,?,?,?)",
        )
        .bind(delivery_id)
        .bind(task_id)
        .bind(&endpoint)
        .bind(&now)
        .bind(&now)
        .execute(&mut *conn)
        .await
        .unwrap();
        let identity = AcpAttemptIdentity::new(
            task_id.to_owned(),
            delivery_id.to_owned(),
            1,
            endpoint.to_owned(),
            session_digest.clone(),
            runtime_token.to_owned(),
            1,
            resource_key.to_owned(),
            lease_owner.to_owned(),
            1,
            1,
            1,
            boot.to_owned(),
            fingerprint.to_owned(),
            0,
            0,
        );
        let fingerprint_json = identity.serialize().unwrap();
        sqlx::query(
            "INSERT INTO delivery_dispositions(delivery_id,task_id,attempt,state,session_id,child_fingerprint) VALUES(?,?,1,'acknowledged',?,?)",
        )
        .bind(delivery_id)
        .bind(task_id)
        .bind(session_id)
        .bind(&fingerprint_json)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO execution_leases(resource_key,task_id,owner_token,fence,state,acquired_at,heartbeat_at,expires_at) VALUES(?,?,?,1,'recovery_needed',?,?,?)",
        )
        .bind(resource_key)
        .bind(task_id)
        .bind(lease_owner)
        .bind(&now)
        .bind(&now)
        .bind(&expires)
        .execute(&mut *conn)
        .await
        .unwrap();
        drop(conn);
        let owner = Owner {
            token: runtime_token.to_owned(),
            generation: 1,
            revision: 1,
            pid: 1,
            starttime: 1,
            boot: boot.to_owned(),
            fingerprint: fingerprint.to_owned(),
        };
        Self {
            _dir: dir,
            pool,
            endpoint: endpoint.to_owned(),
            task_id: task_id.to_owned(),
            delivery_id: delivery_id.to_owned(),
            session_id: session_id.to_owned(),
            runtime_token: runtime_token.to_owned(),
            lease_owner: lease_owner.to_owned(),
            resource_key: resource_key.to_owned(),
            owner,
            identity,
            now: now.clone(),
            expires,
            scope,
        }
    }

    async fn finish(self) {
        self.pool.close().await;
    }

    async fn conn(&self) -> impl std::ops::DerefMut<Target = SqliteConnection> {
        self.pool.acquire().await.unwrap()
    }

    async fn total_changes(&self, conn: &mut SqliteConnection) -> i64 {
        sqlx::query_scalar("SELECT total_changes()")
            .fetch_one(&mut *conn)
            .await
            .unwrap()
    }
}

async fn snapshot_rows(
    conn: &mut SqliteConnection,
    table: &str,
    key_val: &str,
) -> String {
    let identity = crate::storage::recovery_eligibility::writer::text_identity(table, key_val)
        .unwrap();
    let snap = inventory::snapshot(conn, &identity).await.unwrap();
    snap.digest
}

async fn snapshot_all(
    conn: &mut SqliteConnection,
    f: &Fixture,
) -> (String, String, String, String, Option<String>, Option<String>) {
    let adm = snapshot_rows(conn, "task_admissions", &f.task_id).await;
    let disp = snapshot_rows(conn, "delivery_dispositions", &f.delivery_id).await;
    let lease = snapshot_rows(conn, "execution_leases", &f.resource_key).await;
    let deliv = snapshot_rows(conn, "deliveries", &f.delivery_id).await;
    let cont = snapshot_rows_opt(conn, "task_continuations", &f.task_id).await;
    let ws = snapshot_rows_opt(conn, "workspace_claims", "claim-g9").await;
    (adm, disp, lease, deliv, cont, ws)
}

async fn snapshot_rows_opt(
    conn: &mut SqliteConnection,
    table: &str,
    key_val: &str,
) -> Option<String> {
    let identity = crate::storage::recovery_eligibility::writer::text_identity(table, key_val)
        .unwrap();
    match inventory::snapshot(conn, &identity).await {
        Ok(snap) => Some(snap.digest),
        Err(_) => None,
    }
}

#[tokio::test]
async fn r141_g6b_reads_observed_states() {
    let f = Fixture::new().await;
    let mut conn = f.conn().await;
    let before = f.total_changes(&mut conn).await;
    let attempt = read_attempt(&mut conn, &f.owner, &f.delivery_id)
        .await
        .expect("read_attempt should succeed");
    let after = f.total_changes(&mut conn).await;
    assert_eq!(before, after, "read_attempt must not write");
    assert_eq!(attempt.identity, f.identity);
    assert_eq!(attempt.fingerprint, f.identity.serialize().unwrap());
    assert_eq!(attempt.session_id, f.session_id);
    assert_eq!(attempt.session_state, "ready");
    assert_eq!(attempt.task_version, 0);
    assert_eq!(attempt.admission_state, "dispatching");
    assert_eq!(attempt.admission_revision, 1);
    assert_eq!(attempt.disposition_state, "acknowledged");
    assert_eq!(attempt.lease_state, "recovery_needed");
    assert_eq!(attempt.acknowledged_at, f.now);
    assert_eq!(attempt.lease_acquired_at, f.now);
    assert_eq!(attempt.lease_heartbeat_at, f.now);
    assert_eq!(attempt.lease_expires_at, f.expires);
    drop(conn);
    let mut conn = f.conn().await;
    sqlx::query(
        "UPDATE task_admissions SET state='running' WHERE task_id=?",
    )
    .bind(&f.task_id)
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE execution_leases SET state='active' WHERE task_id=?",
    )
    .bind(&f.task_id)
    .execute(&mut *conn)
    .await
    .unwrap();
    let before = f.total_changes(&mut conn).await;
    let attempt = read_attempt(&mut conn, &f.owner, &f.delivery_id)
        .await
        .expect("read_attempt should succeed with running admission and active lease");
    let after = f.total_changes(&mut conn).await;
    assert_eq!(before, after);
    assert_eq!(attempt.admission_state, "running");
    assert_eq!(attempt.lease_state, "active");
    assert_eq!(attempt.acknowledged_at, f.now);
    assert_eq!(attempt.lease_acquired_at, f.now);
    assert_eq!(attempt.lease_heartbeat_at, f.now);
    assert_eq!(attempt.lease_expires_at, f.expires);
    drop(conn);
    let mut conn = f.conn().await;
    sqlx::query(
        "UPDATE delivery_dispositions SET state='outcome_unknown' WHERE delivery_id=?",
    )
    .bind(&f.delivery_id)
    .execute(&mut *conn)
    .await
    .unwrap();
    let before = f.total_changes(&mut conn).await;
    let attempt = read_attempt(&mut conn, &f.owner, &f.delivery_id)
        .await
        .expect("read_attempt should succeed with outcome_unknown");
    let after = f.total_changes(&mut conn).await;
    assert_eq!(before, after);
    assert_eq!(attempt.disposition_state, "outcome_unknown");
    drop(conn);
    f.finish().await;
}

#[tokio::test]
async fn r141_g6b_refuses_association_drift() {
    {
        let f = Fixture::new().await;
        let mut conn = f.conn().await;
        sqlx::query(
            "INSERT INTO tasks(task_id,root_task_id,from_agent,to_agent,conversation_id,text,priority,depth,hops,version) VALUES('other-task','other-task','from','from','conv-g6b','fixture',1,0,0,0)",
        )
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE delivery_dispositions SET task_id='other-task' WHERE delivery_id=?",
        )
        .bind(&f.delivery_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = read_attempt(&mut conn, &f.owner, &f.delivery_id)
            .await
            .expect_err("disposition task mismatch: should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after, "disposition task mismatch: read_attempt must not write");
        assert!(err.to_string().contains("post-ack-association"));
    }
    {
        let f = Fixture::new().await;
        let mut conn = f.conn().await;
        sqlx::query(
            "UPDATE delivery_dispositions SET attempt=2 WHERE delivery_id=?",
        )
        .bind(&f.delivery_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = read_attempt(&mut conn, &f.owner, &f.delivery_id)
            .await
            .expect_err("disposition attempt mismatch: should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after);
        assert!(err.to_string().contains("post-ack-association"));
    }
    {
        let f = Fixture::new().await;
        let mut conn = f.conn().await;
        sqlx::query(
            "INSERT INTO deliveries(delivery_id,task_id,attempt,target_endpoint_id,dispatched_at,acknowledged_at) VALUES('delivery-g6b-2',?,2,?,?,?)",
        )
        .bind(&f.task_id)
        .bind(&f.endpoint)
        .bind("2026-01-01T00:00:00.000000000Z")
        .bind("2026-01-01T00:00:00.000000000Z")
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = read_attempt(&mut conn, &f.owner, &f.delivery_id)
            .await
            .expect_err("second delivery: should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after);
        assert!(err.to_string().contains("post-ack-association"));
    }
    {
        let f = Fixture::new().await;
        let mut conn = f.conn().await;
        sqlx::query(
            "UPDATE runtime_owner_evidence SET runtime_generation=2 WHERE instance_token=?",
        )
        .bind(&f.runtime_token)
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = read_attempt(&mut conn, &f.owner, &f.delivery_id)
            .await
            .expect_err("evidence generation mismatch: should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after);
        assert!(err.to_string().contains("post-ack-association"));
    }
    {
        let f = Fixture::new().await;
        let mut conn = f.conn().await;
        sqlx::query(
            "UPDATE runtime_owner_evidence SET evidence_revision=2 WHERE instance_token=?",
        )
        .bind(&f.runtime_token)
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = read_attempt(&mut conn, &f.owner, &f.delivery_id)
            .await
            .expect_err("evidence revision mismatch: should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after);
        assert!(err.to_string().contains("post-ack-association"));
    }
    {
        let f = Fixture::new().await;
        let mut conn = f.conn().await;
        sqlx::query(
            "UPDATE execution_leases SET owner_token='other-owner' WHERE task_id=?",
        )
        .bind(&f.task_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = read_attempt(&mut conn, &f.owner, &f.delivery_id)
            .await
            .expect_err("wrong lease owner: should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after);
        assert!(err.to_string().contains("post-ack-association"));
    }
    {
        let f = Fixture::new().await;
        let mut conn = f.conn().await;
        sqlx::query("UPDATE execution_leases SET fence=2 WHERE task_id=?")
            .bind(&f.task_id)
            .execute(&mut *conn)
            .await
            .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = read_attempt(&mut conn, &f.owner, &f.delivery_id)
            .await
            .expect_err("wrong lease fence: should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after);
        assert!(err.to_string().contains("post-ack-association"));
    }
    {
        let f = Fixture::new().await;
        let mut conn = f.conn().await;
        sqlx::query(
            "INSERT INTO conversations(conversation_id,participants_json) VALUES('other-conv','[]')",
        )
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE sessions SET conversation_id='other-conv' WHERE session_id=?",
        )
        .bind(&f.session_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = read_attempt(&mut conn, &f.owner, &f.delivery_id)
            .await
            .expect_err("session in another conversation: should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after);
        assert!(err.to_string().contains("post-ack-association"));
    }
}

#[tokio::test]
async fn r141_g7_captures_absent_and_present_inputs() {
    use crate::native_succession::post_ack::inputs::read_inputs;
    let f = Fixture::new().await;
    let mut conn = f.conn().await;
    sqlx::query("BEGIN").execute(&mut *conn).await.unwrap();
    let before = f.total_changes(&mut conn).await;
    let inputs = read_inputs(&mut conn, &f.owner, &f.delivery_id)
        .await
        .expect("read_inputs should succeed with no continuation/workspace");
    let after = f.total_changes(&mut conn).await;
    assert_eq!(before, after);
    assert!(inputs.continuation.is_none());
    assert!(inputs.workspaces.is_empty());
    sqlx::query(
        "INSERT INTO workspace_claims(claim_id,runtime_owner,task_id,canonical_path,path_components_json,owner_fence,revision,state,created_at,updated_at) VALUES('claim-g7',?,?,?, '[]',?,1,'active',?,?)",
    )
    .bind(&f.lease_owner)
    .bind(&f.task_id)
    .bind("/g7/work")
    .bind(f.identity.lease_fence)
    .bind(&f.now)
    .bind(&f.now)
    .execute(&mut *conn)
    .await
    .unwrap();
    let before = f.total_changes(&mut conn).await;
    let inputs = read_inputs(&mut conn, &f.owner, &f.delivery_id)
        .await
        .expect("read_inputs should succeed with workspace");
    let after = f.total_changes(&mut conn).await;
    assert_eq!(before, after);
    assert!(inputs.continuation.is_none());
    assert_eq!(inputs.workspaces.len(), 1);
    assert_eq!(inputs.workspaces[0].claim_id, "claim-g7");
    assert_eq!(inputs.workspaces[0].canonical_path, "/g7/work");
    assert_eq!(inputs.workspaces[0].revision, 1);
    assert_eq!(inputs.workspaces[0].state, "active");
    assert!(!inputs.workspaces[0].digest.is_empty());
    sqlx::query(
        "UPDATE task_admissions SET state='running' WHERE task_id=?",
    )
    .bind(&f.task_id)
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO task_continuations(task_id,resource_key,delivery_id,lease_fence,revision,state,next_turn,completed_turns,consecutive_no_progress,next_prompt,started_at,heartbeat_at,last_progress_at,observed_output_bytes) VALUES(?,?,?,?,1,'in_flight',1,0,0,'prompt',?,?,?,0)",
    )
    .bind(&f.task_id)
    .bind(&f.resource_key)
    .bind(&f.delivery_id)
    .bind(f.identity.lease_fence)
    .bind(&f.now)
    .bind(&f.now)
    .bind(&f.now)
    .execute(&mut *conn)
    .await
    .unwrap();
    let before = f.total_changes(&mut conn).await;
    let inputs = read_inputs(&mut conn, &f.owner, &f.delivery_id)
        .await
        .expect("read_inputs should succeed with continuation and workspace");
    let after = f.total_changes(&mut conn).await;
    assert_eq!(before, after);
    let cont = inputs.continuation.as_ref().expect("continuation present");
    assert_eq!(cont.revision, 1);
    assert_eq!(cont.state, "in_flight");
    assert_eq!(cont.runtime_generation_version, 1);
    assert!(!cont.runtime_generation.is_empty());
    assert!(!cont.digest.is_empty());
    assert_eq!(inputs.workspaces.len(), 1);
    let json = serde_json::to_string(&inputs).unwrap();
    assert!(!json.contains("prompt"));
    let round_trip: crate::native_succession::post_ack::inputs::Inputs =
        serde_json::from_str(&json).unwrap();
    assert_eq!(inputs, round_trip);
    sqlx::query(
        "UPDATE task_continuations SET next_prompt='changed' WHERE task_id=?",
    )
    .bind(&f.task_id)
    .execute(&mut *conn)
    .await
    .unwrap();
    let before = f.total_changes(&mut conn).await;
    let inputs2 = read_inputs(&mut conn, &f.owner, &f.delivery_id)
        .await
        .expect("reread after prompt change");
    let after = f.total_changes(&mut conn).await;
    assert_eq!(before, after);
    let cont2 = inputs2.continuation.as_ref().expect("continuation present");
    assert_ne!(cont.digest, cont2.digest, "digest must change with prompt");
    assert_eq!(cont.revision, cont2.revision, "revision unchanged");
    sqlx::query("ROLLBACK").execute(&mut *conn).await.unwrap();
    drop(conn);
    f.finish().await;
}

#[tokio::test]
async fn r141_g7_refuses_foreign_inputs() {
    use crate::native_succession::post_ack::inputs::read_inputs;
    let f = Fixture::new().await;
    let mut conn = f.conn().await;
    sqlx::query("BEGIN").execute(&mut *conn).await.unwrap();
    sqlx::query(
        "INSERT INTO task_continuations(task_id,resource_key,delivery_id,lease_fence,revision,state,next_turn,completed_turns,consecutive_no_progress,next_prompt,started_at,heartbeat_at,last_progress_at,observed_output_bytes) VALUES(?,?,?,?,1,'in_flight',1,0,0,'prompt',?,?,?,0)",
    )
    .bind(&f.task_id)
    .bind(&f.resource_key)
    .bind(&f.delivery_id)
    .bind(f.identity.lease_fence)
    .bind(&f.now)
    .bind(&f.now)
    .bind(&f.now)
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO workspace_claims(claim_id,runtime_owner,task_id,canonical_path,path_components_json,owner_fence,revision,state,created_at,updated_at) VALUES('claim-g7',?,?,?, '[]',?,1,'active',?,?)",
    )
    .bind(&f.lease_owner)
    .bind(&f.task_id)
    .bind("/g7/work")
    .bind(f.identity.lease_fence)
    .bind(&f.now)
    .bind(&f.now)
    .execute(&mut *conn)
    .await
    .unwrap();
    {
        sqlx::query("SAVEPOINT sp1").execute(&mut *conn).await.unwrap();
        sqlx::query(
            "UPDATE task_continuations SET lease_fence=2 WHERE task_id=?",
        )
        .bind(&f.task_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = read_inputs(&mut conn, &f.owner, &f.delivery_id)
            .await
            .expect_err("continuation fence mismatch");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after);
        assert!(err.to_string().contains("post-ack-continuation"));
        sqlx::query("ROLLBACK TO sp1").execute(&mut *conn).await.unwrap();
    }
    {
        sqlx::query("SAVEPOINT sp2").execute(&mut *conn).await.unwrap();
        sqlx::query(
            "UPDATE task_continuations SET state='terminal' WHERE task_id=?",
        )
        .bind(&f.task_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = read_inputs(&mut conn, &f.owner, &f.delivery_id)
            .await
            .expect_err("continuation terminal state");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after);
        assert!(err.to_string().contains("post-ack-continuation"));
        sqlx::query("ROLLBACK TO sp2").execute(&mut *conn).await.unwrap();
    }
    {
        sqlx::query("SAVEPOINT sp3").execute(&mut *conn).await.unwrap();
        sqlx::query(
            "UPDATE task_continuations SET runtime_generation_version=2 WHERE task_id=?",
        )
        .bind(&f.task_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = read_inputs(&mut conn, &f.owner, &f.delivery_id)
            .await
            .expect_err("continuation generation_version mismatch");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after);
        assert!(err.to_string().contains("post-ack-continuation"));
        sqlx::query("ROLLBACK TO sp3").execute(&mut *conn).await.unwrap();
    }
    {
        sqlx::query("SAVEPOINT sp4").execute(&mut *conn).await.unwrap();
        sqlx::query(
            "UPDATE workspace_claims SET runtime_owner=? WHERE claim_id='claim-g7'",
        )
        .bind(&f.runtime_token)
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = read_inputs(&mut conn, &f.owner, &f.delivery_id)
            .await
            .expect_err("workspace owner mismatch");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after);
        assert!(err.to_string().contains("post-ack-workspace"));
        sqlx::query("ROLLBACK TO sp4").execute(&mut *conn).await.unwrap();
    }
    {
        sqlx::query("SAVEPOINT sp5").execute(&mut *conn).await.unwrap();
        sqlx::query(
            "UPDATE workspace_claims SET owner_fence=2 WHERE claim_id='claim-g7'",
        )
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = read_inputs(&mut conn, &f.owner, &f.delivery_id)
            .await
            .expect_err("workspace fence mismatch");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after);
        assert!(err.to_string().contains("post-ack-workspace"));
        sqlx::query("ROLLBACK TO sp5").execute(&mut *conn).await.unwrap();
    }
    sqlx::query("ROLLBACK").execute(&mut *conn).await.unwrap();
    drop(conn);
    f.finish().await;
}

#[tokio::test]
async fn r141_g8_candidate_selection_and_refusal() {
    use crate::native_succession::post_ack::inputs::read_candidate;
    {
        let f = Fixture::new().await;
        let mut conn = f.conn().await;
        let before = f.total_changes(&mut conn).await;
        let result = read_candidate(&mut conn, &f.owner).await;
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after);
        let inputs = result.expect("read_candidate should succeed").expect("candidate present");
        assert_eq!(inputs.attempt.identity, f.identity);
        assert!(inputs.continuation.is_none());
        drop(conn);
        f.finish().await;
    }
    {
        let f = Fixture::new().await;
        let mut conn = f.conn().await;
        sqlx::query(
            "UPDATE execution_leases SET owner_token='other-owner' WHERE task_id=?",
        )
        .bind(&f.task_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = read_candidate(&mut conn, &f.owner)
            .await
            .expect_err("foreign lease owner should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after);
        assert!(err.to_string().contains("post-ack-association"));
        drop(conn);
        f.finish().await;
    }
    {
        let f = Fixture::new().await;
        let mut conn = f.conn().await;
        sqlx::query(
            "UPDATE delivery_dispositions SET child_fingerprint='malformed' WHERE delivery_id=?",
        )
        .bind(&f.delivery_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = read_candidate(&mut conn, &f.owner)
            .await
            .expect_err("malformed identity should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after);
        assert!(err.to_string().contains("post-ack-identity"));
        drop(conn);
        f.finish().await;
    }
    {
        let f = Fixture::new().await;
        let mut conn = f.conn().await;
        sqlx::query(
            "INSERT INTO agent_work_queue(queue_id,task_id,delivery_id,target_endpoint_id,room_id,sender_endpoint_id,idempotency_key,body_hash,lane,state,sequence,revision,created_at,updated_at) VALUES('q1',?,?,?, 'room','sender','idem','hash','ordinary','queued',1,0,?,?)",
        )
        .bind(&f.task_id)
        .bind(&f.delivery_id)
        .bind(&f.endpoint)
        .bind(&f.now)
        .bind(&f.now)
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = read_candidate(&mut conn, &f.owner)
            .await
            .expect_err("queue row should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after);
        assert!(err.to_string().contains("post-ack-association"));
        drop(conn);
        f.finish().await;
    }
    {
        let f = Fixture::new().await;
        let mut conn = f.conn().await;
        let now2 = "2026-12-31T23:59:59.999999999Z";
        sqlx::query(
            "INSERT INTO tasks(task_id,root_task_id,from_agent,to_agent,conversation_id,text,priority,depth,hops,version) VALUES('task-g8-2','task-g8-2','from',?,'conv-g6b','fixture',1,0,0,0)",
        )
        .bind(&f.endpoint)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO task_admissions(task_id,state,revision,runtime_instance,created_at,updated_at) VALUES('task-g8-2','running',1,?,?,?)",
        )
        .bind(&f.runtime_token)
        .bind(&f.now)
        .bind(&f.now)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO deliveries(delivery_id,task_id,attempt,target_endpoint_id,dispatched_at,acknowledged_at) VALUES('delivery-g8-2','task-g8-2',1,?,?,?)",
        )
        .bind(&f.endpoint)
        .bind(&f.now)
        .bind(now2)
        .execute(&mut *conn)
        .await
        .unwrap();
        let identity2 = AcpAttemptIdentity::new(
            "task-g8-2".to_owned(),
            "delivery-g8-2".to_owned(),
            1,
            f.endpoint.clone(),
            SessionOwnerBinding::digest("session-g8-2"),
            f.runtime_token.clone(),
            1,
            "resource-g8-2".to_owned(),
            "lease-owner-g8-2".to_owned(),
            1,
            1,
            1,
            f.owner.boot.clone(),
            f.owner.fingerprint.clone(),
            0,
            0,
        );
        let fp2 = identity2.serialize().unwrap();
        sqlx::query(
            "INSERT INTO delivery_dispositions(delivery_id,task_id,attempt,state,session_id,child_fingerprint) VALUES('delivery-g8-2','task-g8-2',1,'acknowledged','session-g8-2',?)",
        )
        .bind(&fp2)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO sessions(session_id,endpoint_id,conversation_id,cwd,backend_id,protocol_version,state,created_at,updated_at) VALUES('session-g8-2',?,'conv-g6b','/g8/2','g6b@1',1,'ready',?,?)",
        )
        .bind(&f.endpoint)
        .bind(&f.now)
        .bind(&f.now)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO execution_leases(resource_key,task_id,owner_token,fence,state,acquired_at,heartbeat_at,expires_at) VALUES('resource-g8-2','task-g8-2','lease-owner-g8-2',1,'active',?,?,?)",
        )
        .bind(&f.now)
        .bind(&f.now)
        .bind(&f.expires)
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = read_candidate(&mut conn, &f.owner)
            .await
            .expect_err("two candidates should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after);
        assert!(err.to_string().contains("post-ack-candidate"));
        drop(conn);
        f.finish().await;
    }
}

async fn g9_fixture() -> Fixture {
    Fixture::new().await
}

#[tokio::test]
async fn r141_g9_containment_absent_continuation() {
    use crate::storage::recovery_eligibility::writer::succession::post_ack::contain_candidate;
    let f = g9_fixture().await;
    let mut conn = f.conn().await;
    sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.unwrap();
    let before = f.total_changes(&mut conn).await;
    contain_candidate(&mut conn, &f.scope, &f.owner, &f.now)
        .await
        .expect("containment should succeed");
    let after = f.total_changes(&mut conn).await;
    assert!(after > before, "containment must write");
    let admission: (String, i64) = sqlx::query_as(
        "SELECT state, revision FROM task_admissions WHERE task_id = ?",
    )
    .bind(&f.task_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(admission.0, "recovery_needed");
    assert_eq!(admission.1, 2);
    let disposition: (String, Option<String>) = sqlx::query_as(
        "SELECT state, reason_code FROM delivery_dispositions WHERE delivery_id = ?",
    )
    .bind(&f.delivery_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(disposition.0, "outcome_unknown");
    assert_eq!(disposition.1, Some("recovery_needed".to_owned()));
    let lease: (String,) = sqlx::query_as(
        "SELECT state FROM execution_leases WHERE task_id = ?",
    )
    .bind(&f.task_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(lease.0, "released");
    let ack: Option<String> = sqlx::query_scalar(
        "SELECT acknowledged_at FROM deliveries WHERE delivery_id = ?",
    )
    .bind(&f.delivery_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(ack, Some(f.now.clone()));
    let cont_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM task_continuations WHERE task_id = ?",
    )
    .bind(&f.task_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(cont_count, 0);
    let ws_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM workspace_claims WHERE task_id = ?",
    )
    .bind(&f.task_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(ws_count, 0);
    let events: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM task_events WHERE task_id = ?",
    )
    .bind(&f.task_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(events, 0);
    sqlx::query("COMMIT").execute(&mut *conn).await.unwrap();
    drop(conn);
    f.finish().await;
}

#[tokio::test]
async fn r141_g9_containment_with_continuation_workspace() {
    use crate::storage::recovery_eligibility::writer::succession::post_ack::contain_candidate;
    let f = g9_fixture().await;
    let mut conn = f.conn().await;
    sqlx::query(
        "INSERT INTO task_continuations(task_id,resource_key,delivery_id,lease_fence,revision,state,next_turn,completed_turns,consecutive_no_progress,next_prompt,started_at,heartbeat_at,last_progress_at,observed_output_bytes) VALUES(?,?,?,?,1,'in_flight',1,0,0,'prompt',?,?,?,0)",
    )
    .bind(&f.task_id)
    .bind(&f.resource_key)
    .bind(&f.delivery_id)
    .bind(f.identity.lease_fence)
    .bind(&f.now)
    .bind(&f.now)
    .bind(&f.now)
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO workspace_claims(claim_id,runtime_owner,task_id,canonical_path,path_components_json,owner_fence,revision,state,created_at,updated_at) VALUES('claim-g9',?,?,?, '[]',?,1,'active',?,?)",
    )
    .bind(&f.lease_owner)
    .bind(&f.task_id)
    .bind("/g9/work")
    .bind(f.identity.lease_fence)
    .bind(&f.now)
    .bind(&f.now)
    .execute(&mut *conn)
    .await
    .unwrap();
    sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.unwrap();
    contain_candidate(&mut conn, &f.scope, &f.owner, &f.now)
        .await
        .expect("containment should succeed");
    let cont: (String, i64) = sqlx::query_as(
        "SELECT state, revision FROM task_continuations WHERE task_id = ?",
    )
    .bind(&f.task_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(cont.0, "recovery_needed");
    assert_eq!(cont.1, 2);
    let ws_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM workspace_claims WHERE task_id = ?",
    )
    .bind(&f.task_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(ws_count, 0);
    let lease: (String, String, i64) = sqlx::query_as(
        "SELECT state, owner_token, fence FROM execution_leases WHERE task_id = ?",
    )
    .bind(&f.task_id)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(lease.0, "released");
    assert_eq!(lease.1, f.lease_owner);
    assert_eq!(lease.2, f.identity.lease_fence);
    sqlx::query("COMMIT").execute(&mut *conn).await.unwrap();
    drop(conn);
    f.finish().await;
}

#[tokio::test]
async fn r141_g9_idempotent_duplicate() {
    use crate::storage::recovery_eligibility::writer::succession::post_ack::contain_candidate;
    let now2 = "2026-12-31T23:59:59.999999999Z";
    {
        let f = g9_fixture().await;
        let mut conn = f.conn().await;
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.unwrap();
        contain_candidate(&mut conn, &f.scope, &f.owner, &f.now)
            .await
            .expect("first containment");
        let snap = snapshot_all(&mut conn, &f).await;
        sqlx::query("COMMIT").execute(&mut *conn).await.unwrap();
        drop(conn);
        let mut conn = f.conn().await;
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.unwrap();
        let before = f.total_changes(&mut conn).await;
        contain_candidate(&mut conn, &f.scope, &f.owner, now2)
            .await
            .expect("duplicate containment is read-only");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after, "duplicate must not write");
        let snap2 = snapshot_all(&mut conn, &f).await;
        assert_eq!(snap, snap2, "full-row snapshots unchanged on duplicate");
        sqlx::query("COMMIT").execute(&mut *conn).await.unwrap();
        drop(conn);
        f.finish().await;
    }
    {
        let f = g9_fixture().await;
        let mut conn = f.conn().await;
        sqlx::query(
            "INSERT INTO task_continuations(task_id,resource_key,delivery_id,lease_fence,revision,state,next_turn,completed_turns,consecutive_no_progress,next_prompt,started_at,heartbeat_at,last_progress_at,observed_output_bytes) VALUES(?,?,?,?,1,'in_flight',1,0,0,'prompt',?,?,?,0)",
        )
        .bind(&f.task_id)
        .bind(&f.resource_key)
        .bind(&f.delivery_id)
        .bind(f.identity.lease_fence)
        .bind(&f.now)
        .bind(&f.now)
        .bind(&f.now)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO workspace_claims(claim_id,runtime_owner,task_id,canonical_path,path_components_json,owner_fence,revision,state,created_at,updated_at) VALUES('claim-g9',?,?,?, '[]',?,1,'active',?,?)",
        )
        .bind(&f.lease_owner)
        .bind(&f.task_id)
        .bind("/g9/work")
        .bind(f.identity.lease_fence)
        .bind(&f.now)
        .bind(&f.now)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.unwrap();
        contain_candidate(&mut conn, &f.scope, &f.owner, &f.now)
            .await
            .expect("first containment with continuation/workspace");
        let ws_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM workspace_claims WHERE task_id = ?",
        )
        .bind(&f.task_id)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        assert_eq!(ws_count, 0, "workspace deleted by first containment");
        let snap = snapshot_all(&mut conn, &f).await;
        sqlx::query("COMMIT").execute(&mut *conn).await.unwrap();
        drop(conn);
        let mut conn = f.conn().await;
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.unwrap();
        let before = f.total_changes(&mut conn).await;
        contain_candidate(&mut conn, &f.scope, &f.owner, now2)
            .await
            .expect("duplicate containment with continuation is read-only");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after, "duplicate must not write");
        let snap2 = snapshot_all(&mut conn, &f).await;
        assert_eq!(snap, snap2, "full-row snapshots unchanged on duplicate");
        let ws_count2: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM workspace_claims WHERE task_id = ?",
        )
        .bind(&f.task_id)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        assert_eq!(ws_count2, 0, "workspace still absent on duplicate");
        sqlx::query("COMMIT").execute(&mut *conn).await.unwrap();
        drop(conn);
        f.finish().await;
    }
}

#[tokio::test]
async fn r141_g9_refuses_drift() {
    use crate::storage::recovery_eligibility::writer::succession::post_ack::contain_candidate;
    {
        let f = g9_fixture().await;
        let mut conn = f.conn().await;
        sqlx::query(
            "UPDATE execution_leases SET owner_token='other' WHERE task_id=?",
        )
        .bind(&f.task_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.unwrap();
        let err = contain_candidate(&mut conn, &f.scope, &f.owner, &f.now)
            .await
            .expect_err("foreign lease owner should refuse");
        assert!(err.to_string().contains("post-ack-association"));
        sqlx::query("ROLLBACK").execute(&mut *conn).await.unwrap();
        drop(conn);
        f.finish().await;
    }
    {
        let f = g9_fixture().await;
        let mut conn = f.conn().await;
        sqlx::query(
            "UPDATE task_admissions SET state='terminal' WHERE task_id=?",
        )
        .bind(&f.task_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.unwrap();
        let err = contain_candidate(&mut conn, &f.scope, &f.owner, &f.now)
            .await
            .expect_err("terminal admission should refuse");
        assert!(err.to_string().contains("post-ack-containment"));
        sqlx::query("ROLLBACK").execute(&mut *conn).await.unwrap();
        drop(conn);
        f.finish().await;
    }
}

#[tokio::test]
async fn r141_g9_rollback_on_sql_fault() {
    use crate::storage::recovery_eligibility::writer::succession::post_ack::contain_candidate;
    {
        let f = g9_fixture().await;
        let mut conn = f.conn().await;
        let snap = snapshot_all(&mut conn, &f).await;
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.unwrap();
        sqlx::query(
            "CREATE TRIGGER fault AFTER UPDATE ON delivery_dispositions FOR EACH ROW BEGIN SELECT RAISE(ABORT, 'injected'); END",
        )
        .execute(&mut *conn)
        .await
        .unwrap();
        let result = contain_candidate(&mut conn, &f.scope, &f.owner, &f.now).await;
        assert!(result.is_err(), "trigger should cause failure");
        sqlx::query("ROLLBACK").execute(&mut *conn).await.unwrap();
        let snap2 = snapshot_all(&mut conn, &f).await;
        assert_eq!(snap, snap2, "all rows unchanged after rollback");
        let events: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM task_events WHERE task_id = ?",
        )
        .bind(&f.task_id)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        assert_eq!(events, 0, "no events fabricated after rollback");
        drop(conn);
        f.finish().await;
    }
    {
        let f = g9_fixture().await;
        let mut conn = f.conn().await;
        sqlx::query(
            "INSERT INTO task_continuations(task_id,resource_key,delivery_id,lease_fence,revision,state,next_turn,completed_turns,consecutive_no_progress,next_prompt,started_at,heartbeat_at,last_progress_at,observed_output_bytes) VALUES(?,?,?,?,1,'in_flight',1,0,0,'prompt',?,?,?,0)",
        )
        .bind(&f.task_id)
        .bind(&f.resource_key)
        .bind(&f.delivery_id)
        .bind(f.identity.lease_fence)
        .bind(&f.now)
        .bind(&f.now)
        .bind(&f.now)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO workspace_claims(claim_id,runtime_owner,task_id,canonical_path,path_components_json,owner_fence,revision,state,created_at,updated_at) VALUES('claim-g9',?,?,?, '[]',?,1,'active',?,?)",
        )
        .bind(&f.lease_owner)
        .bind(&f.task_id)
        .bind("/g9/work")
        .bind(f.identity.lease_fence)
        .bind(&f.now)
        .bind(&f.now)
        .execute(&mut *conn)
        .await
        .unwrap();
        let snap = snapshot_all(&mut conn, &f).await;
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.unwrap();
        let trigger_sql = format!(
            "CREATE TRIGGER fault BEFORE UPDATE ON execution_leases FOR EACH ROW WHEN NEW.state = 'released' AND NEW.resource_key = '{}' BEGIN SELECT RAISE(ABORT, 'injected'); END",
            f.resource_key
        );
        sqlx::raw_sql(sqlx::AssertSqlSafe(trigger_sql))
            .execute(&mut *conn)
            .await
            .unwrap();
        let result = contain_candidate(&mut conn, &f.scope, &f.owner, &f.now).await;
        assert!(result.is_err(), "trigger should cause failure at lease step");
        let err_str = result.unwrap_err().to_string();
        assert!(err_str.contains("injected"), "error must be the injected fault, got: {}", err_str);
        let adm: (String, i64) = sqlx::query_as(
            "SELECT state, revision FROM task_admissions WHERE task_id = ?",
        )
        .bind(&f.task_id)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        assert_eq!(adm.0, "recovery_needed", "admission changed before fault");
        assert_eq!(adm.1, 2, "admission revision incremented before fault");
        let disp: (String, Option<String>) = sqlx::query_as(
            "SELECT state, reason_code FROM delivery_dispositions WHERE delivery_id = ?",
        )
        .bind(&f.delivery_id)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        assert_eq!(disp.0, "outcome_unknown", "disposition changed before fault");
        let cont: (String, i64) = sqlx::query_as(
            "SELECT state, revision FROM task_continuations WHERE task_id = ?",
        )
        .bind(&f.task_id)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        assert_eq!(cont.0, "recovery_needed", "continuation changed before fault");
        assert_eq!(cont.1, 2, "continuation revision incremented before fault");
        let ws_count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM workspace_claims WHERE task_id = ?",
        )
        .bind(&f.task_id)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        assert_eq!(ws_count, 0, "workspace deleted before fault");
        let lease: (String,) = sqlx::query_as(
            "SELECT state FROM execution_leases WHERE task_id = ?",
        )
        .bind(&f.task_id)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        assert_eq!(lease.0, "recovery_needed", "lease unchanged before fault");
        let ack: Option<String> = sqlx::query_scalar(
            "SELECT acknowledged_at FROM deliveries WHERE delivery_id = ?",
        )
        .bind(&f.delivery_id)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        assert_eq!(ack, Some(f.now.clone()), "ACK unchanged before fault");
        sqlx::query("ROLLBACK").execute(&mut *conn).await.unwrap();
        let snap2 = snapshot_all(&mut conn, &f).await;
        assert_eq!(snap, snap2, "all rows restored after rollback");
        let ws_count2: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM workspace_claims WHERE task_id = ?",
        )
        .bind(&f.task_id)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        assert_eq!(ws_count2, 1, "workspace restored after rollback");
        let cont2: (String, i64) = sqlx::query_as(
            "SELECT state, revision FROM task_continuations WHERE task_id = ?",
        )
        .bind(&f.task_id)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        assert_eq!(cont2.0, "in_flight", "continuation state restored");
        assert_eq!(cont2.1, 1, "continuation revision restored");
        let events: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM task_events WHERE task_id = ?",
        )
        .bind(&f.task_id)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        assert_eq!(events, 0, "no events fabricated after rollback");
        drop(conn);
        f.finish().await;
    }
}

async fn g9_contained_fixture() -> Fixture {
    use crate::storage::recovery_eligibility::writer::succession::post_ack::contain_candidate;
    let f = g9_fixture().await;
    let mut conn = f.conn().await;
    sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.unwrap();
    contain_candidate(&mut conn, &f.scope, &f.owner, &f.now)
        .await
        .expect("first containment for negative fixture");
    sqlx::query("COMMIT").execute(&mut *conn).await.unwrap();
    drop(conn);
    f
}

#[tokio::test]
async fn r141_g9_containment_negative_cases() {
    use crate::storage::recovery_eligibility::writer::succession::post_ack::contain_candidate;
    {
        let f = g9_contained_fixture().await;
        let mut conn = f.conn().await;
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.unwrap();
        sqlx::query("SAVEPOINT sp1").execute(&mut *conn).await.unwrap();
        sqlx::query(
            "UPDATE sessions SET state='closed' WHERE session_id=?",
        )
        .bind(&f.session_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE delivery_dispositions SET session_id='other-session' WHERE delivery_id=?",
        )
        .bind(&f.delivery_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = contain_candidate(&mut conn, &f.scope, &f.owner, &f.now)
            .await
            .expect_err("wrong session should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after, "wrong session: no writes");
        assert!(err.to_string().contains("post-ack-association"));
        sqlx::query("ROLLBACK TO sp1").execute(&mut *conn).await.unwrap();
        sqlx::query("ROLLBACK").execute(&mut *conn).await.unwrap();
        drop(conn);
        f.finish().await;
    }
    {
        let f = g9_contained_fixture().await;
        let mut conn = f.conn().await;
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.unwrap();
        sqlx::query("SAVEPOINT sp2").execute(&mut *conn).await.unwrap();
        sqlx::query(
            "UPDATE runtime_owner_evidence SET runtime_generation=2 WHERE instance_token=?",
        )
        .bind(&f.runtime_token)
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = contain_candidate(&mut conn, &f.scope, &f.owner, &f.now)
            .await
            .expect_err("conflicting identity generation should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after, "conflicting identity: no writes");
        assert!(err.to_string().contains("post-ack-association"));
        sqlx::query("ROLLBACK TO sp2").execute(&mut *conn).await.unwrap();
        sqlx::query("ROLLBACK").execute(&mut *conn).await.unwrap();
        drop(conn);
        f.finish().await;
    }
    {
        let f = g9_contained_fixture().await;
        let mut conn = f.conn().await;
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.unwrap();
        sqlx::query("SAVEPOINT sp3").execute(&mut *conn).await.unwrap();
        sqlx::query(
            "UPDATE execution_leases SET owner_token='other-owner' WHERE task_id=?",
        )
        .bind(&f.task_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = contain_candidate(&mut conn, &f.scope, &f.owner, &f.now)
            .await
            .expect_err("wrong lease owner should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after, "wrong lease owner: no writes");
        assert!(err.to_string().contains("post-ack-association"));
        sqlx::query("ROLLBACK TO sp3").execute(&mut *conn).await.unwrap();
        sqlx::query("ROLLBACK").execute(&mut *conn).await.unwrap();
        drop(conn);
        f.finish().await;
    }
    {
        let f = g9_contained_fixture().await;
        let mut conn = f.conn().await;
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.unwrap();
        sqlx::query("SAVEPOINT sp4").execute(&mut *conn).await.unwrap();
        sqlx::query(
            "UPDATE execution_leases SET fence=2 WHERE task_id=?",
        )
        .bind(&f.task_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = contain_candidate(&mut conn, &f.scope, &f.owner, &f.now)
            .await
            .expect_err("wrong lease fence should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after, "wrong lease fence: no writes");
        assert!(err.to_string().contains("post-ack-association"));
        sqlx::query("ROLLBACK TO sp4").execute(&mut *conn).await.unwrap();
        sqlx::query("ROLLBACK").execute(&mut *conn).await.unwrap();
        drop(conn);
        f.finish().await;
    }
    {
        let f = g9_contained_fixture().await;
        let mut conn = f.conn().await;
        sqlx::query(
            "INSERT INTO task_continuations(task_id,resource_key,delivery_id,lease_fence,revision,state,next_turn,completed_turns,consecutive_no_progress,next_prompt,started_at,heartbeat_at,last_progress_at,observed_output_bytes) VALUES(?,?,?,?,1,'in_flight',1,0,0,'prompt',?,?,?,0)",
        )
        .bind(&f.task_id)
        .bind(&f.resource_key)
        .bind(&f.delivery_id)
        .bind(f.identity.lease_fence)
        .bind(&f.now)
        .bind(&f.now)
        .bind(&f.now)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = contain_candidate(&mut conn, &f.scope, &f.owner, &f.now)
            .await
            .expect_err("continuation in_flight should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after, "continuation in_flight: no writes");
        assert!(err.to_string().contains("post-ack-containment"));
        sqlx::query("ROLLBACK").execute(&mut *conn).await.unwrap();
        drop(conn);
        f.finish().await;
    }
    {
        let f = g9_contained_fixture().await;
        let mut conn = f.conn().await;
        sqlx::query(
            "INSERT INTO workspace_claims(claim_id,runtime_owner,task_id,canonical_path,path_components_json,owner_fence,revision,state,created_at,updated_at) VALUES('claim-neg',?,?,?, '[]',?,1,'active',?,?)",
        )
        .bind(&f.lease_owner)
        .bind(&f.task_id)
        .bind("/neg/work")
        .bind(f.identity.lease_fence)
        .bind(&f.now)
        .bind(&f.now)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.unwrap();
        let before = f.total_changes(&mut conn).await;
        let err = contain_candidate(&mut conn, &f.scope, &f.owner, &f.now)
            .await
            .expect_err("unexpected workspace should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after, "unexpected workspace: no writes");
        assert!(err.to_string().contains("post-ack-containment"));
        sqlx::query("ROLLBACK").execute(&mut *conn).await.unwrap();
        drop(conn);
        f.finish().await;
    }
}

#[tokio::test]
async fn r141_g9_strict_reader_rejects_released() {
    use crate::native_succession::post_ack::read_attempt;
    use crate::native_succession::post_ack::inputs::read_candidate;
    let f = g9_contained_fixture().await;
    let mut conn = f.conn().await;
    let before = f.total_changes(&mut conn).await;
    let err = read_attempt(&mut conn, &f.owner, &f.delivery_id)
        .await
        .expect_err("strict read_attempt must reject released lease");
    let after = f.total_changes(&mut conn).await;
    assert_eq!(before, after, "strict read_attempt must not write");
    assert!(err.to_string().contains("post-ack-association"));
    drop(conn);
    let mut conn = f.conn().await;
    let before = f.total_changes(&mut conn).await;
    let err = read_candidate(&mut conn, &f.owner)
        .await
        .expect_err("strict read_candidate must reject released lease");
    let after = f.total_changes(&mut conn).await;
    assert_eq!(before, after, "strict read_candidate must not write");
    assert!(err.to_string().contains("post-ack-association"));
    drop(conn);
    f.finish().await;
}

#[tokio::test]
async fn r141_g9_frozen_inputs_refuse_drift() {
    use crate::native_succession::post_ack::inputs::read_candidate_for_containment;
    use crate::storage::recovery_eligibility::writer::succession::post_ack::contain_candidate_frozen;
    {
        let f = g9_fixture().await;
        let mut conn = f.conn().await;
        sqlx::query(
            "INSERT INTO task_continuations(task_id,resource_key,delivery_id,lease_fence,revision,state,next_turn,completed_turns,consecutive_no_progress,next_prompt,started_at,heartbeat_at,last_progress_at,observed_output_bytes) VALUES(?,?,?,?,1,'in_flight',1,0,0,'prompt',?,?,?,0)",
        )
        .bind(&f.task_id)
        .bind(&f.resource_key)
        .bind(&f.delivery_id)
        .bind(f.identity.lease_fence)
        .bind(&f.now)
        .bind(&f.now)
        .bind(&f.now)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO workspace_claims(claim_id,runtime_owner,task_id,canonical_path,path_components_json,owner_fence,revision,state,created_at,updated_at) VALUES('claim-g9',?,?,?, '[]',?,1,'active',?,?)",
        )
        .bind(&f.lease_owner)
        .bind(&f.task_id)
        .bind("/g9/work")
        .bind(f.identity.lease_fence)
        .bind(&f.now)
        .bind(&f.now)
        .execute(&mut *conn)
        .await
        .unwrap();
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.unwrap();
        let expected = read_candidate_for_containment(&mut conn, &f.owner)
            .await
            .unwrap()
            .expect("frozen inputs present");

        sqlx::query("SAVEPOINT sp1").execute(&mut *conn).await.unwrap();
        sqlx::query(
            "UPDATE task_admissions SET revision = 99 WHERE task_id = ?",
        )
        .bind(&f.task_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        let snap_mutated = snapshot_all(&mut conn, &f).await;
        let before = f.total_changes(&mut conn).await;
        let err = contain_candidate_frozen(&mut conn, &f.scope, &f.owner, &expected, &f.now)
            .await
            .expect_err("admission revision drift should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after, "admission drift: no writes");
        assert!(err.to_string().contains("post-ack-containment"));
        let snap2 = snapshot_all(&mut conn, &f).await;
        assert_eq!(snap_mutated, snap2, "admission drift: no further writes");
        sqlx::query("ROLLBACK TO sp1").execute(&mut *conn).await.unwrap();

        sqlx::query("SAVEPOINT sp2").execute(&mut *conn).await.unwrap();
        sqlx::query(
            "UPDATE task_continuations SET next_prompt = 'drifted' WHERE task_id = ?",
        )
        .bind(&f.task_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        let snap_mutated = snapshot_all(&mut conn, &f).await;
        let before = f.total_changes(&mut conn).await;
        let err = contain_candidate_frozen(&mut conn, &f.scope, &f.owner, &expected, &f.now)
            .await
            .expect_err("continuation prompt drift should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after, "continuation drift: no writes");
        assert!(err.to_string().contains("post-ack-containment"));
        let snap2 = snapshot_all(&mut conn, &f).await;
        assert_eq!(snap_mutated, snap2, "continuation drift: no further writes");
        sqlx::query("ROLLBACK TO sp2").execute(&mut *conn).await.unwrap();

        sqlx::query("SAVEPOINT sp3").execute(&mut *conn).await.unwrap();
        sqlx::query(
            "UPDATE workspace_claims SET path_components_json = '[\"drifted\"]' WHERE claim_id = 'claim-g9'",
        )
        .execute(&mut *conn)
        .await
        .unwrap();
        let snap_mutated = snapshot_all(&mut conn, &f).await;
        let before = f.total_changes(&mut conn).await;
        let err = contain_candidate_frozen(&mut conn, &f.scope, &f.owner, &expected, &f.now)
            .await
            .expect_err("workspace path drift should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after, "workspace drift: no writes");
        assert!(err.to_string().contains("post-ack-containment"));
        let snap2 = snapshot_all(&mut conn, &f).await;
        assert_eq!(snap_mutated, snap2, "workspace drift: no further writes");
        sqlx::query("ROLLBACK TO sp3").execute(&mut *conn).await.unwrap();

        sqlx::query("SAVEPOINT sp4").execute(&mut *conn).await.unwrap();
        sqlx::query(
            "UPDATE execution_leases SET owner_token = 'other' WHERE task_id = ?",
        )
        .bind(&f.task_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        let snap_mutated = snapshot_all(&mut conn, &f).await;
        let before = f.total_changes(&mut conn).await;
        let err = contain_candidate_frozen(&mut conn, &f.scope, &f.owner, &expected, &f.now)
            .await
            .expect_err("lease owner drift should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after, "lease owner drift: no writes");
        assert!(err.to_string().contains("post-ack-association"));
        let snap2 = snapshot_all(&mut conn, &f).await;
        assert_eq!(snap_mutated, snap2, "lease owner drift: no further writes");
        sqlx::query("ROLLBACK TO sp4").execute(&mut *conn).await.unwrap();

        sqlx::query("SAVEPOINT sp5").execute(&mut *conn).await.unwrap();
        sqlx::query(
            "UPDATE execution_leases SET fence = 2 WHERE task_id = ?",
        )
        .bind(&f.task_id)
        .execute(&mut *conn)
        .await
        .unwrap();
        let snap_mutated = snapshot_all(&mut conn, &f).await;
        let before = f.total_changes(&mut conn).await;
        let err = contain_candidate_frozen(&mut conn, &f.scope, &f.owner, &expected, &f.now)
            .await
            .expect_err("lease fence drift should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after, "lease fence drift: no writes");
        assert!(err.to_string().contains("post-ack-association"));
        let snap2 = snapshot_all(&mut conn, &f).await;
        assert_eq!(snap_mutated, snap2, "lease fence drift: no further writes");
        sqlx::query("ROLLBACK TO sp5").execute(&mut *conn).await.unwrap();

        sqlx::query("SAVEPOINT sp6").execute(&mut *conn).await.unwrap();
        sqlx::query(
            "INSERT INTO workspace_claims(claim_id,runtime_owner,task_id,canonical_path,path_components_json,owner_fence,revision,state,created_at,updated_at) VALUES('claim-g9-2',?,?,?, '[]',?,1,'active',?,?)",
        )
        .bind(&f.lease_owner)
        .bind(&f.task_id)
        .bind("/g9/work2")
        .bind(f.identity.lease_fence)
        .bind(&f.now)
        .bind(&f.now)
        .execute(&mut *conn)
        .await
        .unwrap();
        let snap_mutated = snapshot_all(&mut conn, &f).await;
        let before = f.total_changes(&mut conn).await;
        let err = contain_candidate_frozen(&mut conn, &f.scope, &f.owner, &expected, &f.now)
            .await
            .expect_err("workspace membership drift should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after, "workspace membership drift: no writes");
        assert!(err.to_string().contains("post-ack-containment"));
        let snap2 = snapshot_all(&mut conn, &f).await;
        assert_eq!(snap_mutated, snap2, "workspace membership drift: no further writes");
        sqlx::query("ROLLBACK TO sp6").execute(&mut *conn).await.unwrap();

        sqlx::query("ROLLBACK").execute(&mut *conn).await.unwrap();
        drop(conn);
        f.finish().await;
    }
    {
        let f = g9_fixture().await;
        let mut conn = f.conn().await;
        sqlx::query("BEGIN IMMEDIATE").execute(&mut *conn).await.unwrap();
        let expected = read_candidate_for_containment(&mut conn, &f.owner)
            .await
            .unwrap()
            .expect("frozen inputs present");
        assert!(expected.continuation.is_none(), "no continuation in frozen inputs");
        sqlx::query(
            "INSERT INTO task_continuations(task_id,resource_key,delivery_id,lease_fence,revision,state,next_turn,completed_turns,consecutive_no_progress,next_prompt,started_at,heartbeat_at,last_progress_at,observed_output_bytes) VALUES(?,?,?,?,1,'in_flight',1,0,0,'prompt',?,?,?,0)",
        )
        .bind(&f.task_id)
        .bind(&f.resource_key)
        .bind(&f.delivery_id)
        .bind(f.identity.lease_fence)
        .bind(&f.now)
        .bind(&f.now)
        .bind(&f.now)
        .execute(&mut *conn)
        .await
        .unwrap();
        let snap_mutated = snapshot_all(&mut conn, &f).await;
        let before = f.total_changes(&mut conn).await;
        let err = contain_candidate_frozen(&mut conn, &f.scope, &f.owner, &expected, &f.now)
            .await
            .expect_err("continuation insertion after frozen None should refuse");
        let after = f.total_changes(&mut conn).await;
        assert_eq!(before, after, "continuation insertion: no writes");
        assert!(err.to_string().contains("post-ack-containment"));
        let snap2 = snapshot_all(&mut conn, &f).await;
        assert_eq!(snap_mutated, snap2, "continuation insertion: no further writes");
        sqlx::query("ROLLBACK").execute(&mut *conn).await.unwrap();
        drop(conn);
        f.finish().await;
    }
}

#[tokio::test]
async fn r141_g10b_empty_workspace_config_coverage() {
    let fixture = Fixture::new().await;
    let mut conn = fixture.conn().await;
    let inputs = super::inputs::read_inputs(&mut conn, &fixture.owner, &fixture.delivery_id)
        .await
        .unwrap();
    drop(conn);
    assert!(inputs.workspaces.is_empty());
    let config = crate::config::load_from_str_with_env(
        &format!(
            "[bridge]\ndatabase = {:?}\nsession_root = {:?}",
            fixture._dir.path().join("state.db"),
            fixture._dir.path().join("sessions"),
        ),
        &Default::default(),
    )
    .unwrap();
    assert!(config.agents.is_empty());
    super::config_covers(&inputs, &config).unwrap();
    fixture.finish().await;
}

#[tokio::test]
async fn r141_g10b_uncovered_workspace_refuses() {
    let fixture = Fixture::new().await;
    let mut conn = fixture.conn().await;
    let mut inputs = super::inputs::read_inputs(&mut conn, &fixture.owner, &fixture.delivery_id)
        .await
        .unwrap();
    drop(conn);
    inputs.workspaces.push(super::inputs::Workspace {
        claim_id: "claim-g10b".into(),
        canonical_path: "/synthetic/g10b/workspace".into(),
        revision: 1,
        state: "active".into(),
        digest: "a".repeat(64),
    });
    let config = crate::config::load_from_str_with_env(
        &format!(
            "[bridge]\ndatabase = {:?}\nsession_root = {:?}",
            fixture._dir.path().join("state.db"),
            fixture._dir.path().join("sessions"),
        ),
        &Default::default(),
    )
    .unwrap();
    assert!(matches!(
        super::config_covers(&inputs, &config),
        Err(sqlx::Error::Protocol(reason))
            if reason == "native-succession/post-ack-workspace-exclusion"
    ));
    fixture.finish().await;
}
