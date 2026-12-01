//! G18 scoped ordinary ACK refusal and immutable duplicate confirmation.
use crate::acp::AcpAttemptIdentity;
use crate::bus::derive_endpoint_id;
use crate::models::DeliveryId;
use crate::runtime::{
    AcquireOutcome, ExecutionResourceKey, Lease, ReleaseDisposition, SqliteRuntimeStore,
    WorkspaceId,
};
use crate::storage::{
    ReliabilityStore,
    recovery_eligibility::{EffectDomain, RecoveryScope, bootstrap_nonadmin, writer},
};
use chrono::Utc;
use sqlx::{AssertSqlSafe, SqlitePool};
use std::{collections::BTreeMap, time::Duration};

struct AckFixture {
    root: tempfile::TempDir,
    pool: SqlitePool,
    scope: RecoveryScope,
    store: ReliabilityStore,
    runtime: SqliteRuntimeStore,
    lease: Lease,
    identity: AcpAttemptIdentity,
}
impl AckFixture {
    async fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let pool = crate::storage::connect(root.path().join("state.db"))
            .await
            .unwrap();
        crate::storage::migrate(&pool).await.unwrap();
        let scope = RecoveryScope::new(
            bootstrap_nonadmin(&pool, false).await.unwrap(),
            EffectDomain::Local,
            None,
        );
        let endpoint = derive_endpoint_id("worker");
        let task = crate::models::TaskId::generate();
        let owner = uuid::Uuid::now_v7().to_string();
        seed_owner_session(
            &pool,
            &scope,
            &owner,
            &endpoint.to_string(),
            &task.to_string(),
        )
        .await;
        let runtime = SqliteRuntimeStore::new_scoped(pool.clone(), Some(scope.clone()));
        let resource = ExecutionResourceKey::new(
            endpoint,
            WorkspaceId::from_canonical_path(root.path()).unwrap(),
        );
        let AcquireOutcome::Acquired(lease) = runtime
            .acquire(resource, task, Utc::now(), Duration::from_secs(120))
            .await
            .unwrap()
        else {
            panic!("initial lease refused")
        };
        let delivery = DeliveryId::generate().to_string();
        let store = ReliabilityStore::with_recovery(pool.clone(), scope.clone());
        store
            .prepare_delivery(
                &delivery,
                &task.to_string(),
                1,
                &endpoint.to_string(),
                &Utc::now().to_rfc3339(),
            )
            .await
            .unwrap();
        let identity = super::g3_identity(
            &task.to_string(),
            &delivery,
            &endpoint.to_string(),
            &owner,
            &resource.to_string(),
            &runtime.lease_for_task(task).await.unwrap().unwrap().1,
            i64::try_from(lease.fence).unwrap(),
            "g18-session",
        );
        Self {
            root,
            pool,
            scope,
            store,
            runtime,
            lease,
            identity,
        }
    }
    async fn ack(&self, now: &str) -> Result<bool, crate::storage::ReliabilityError> {
        self.store
            .acknowledge_delivery_with_attempt_identity(
                &self.identity.delivery_id,
                "g18-session",
                now,
                &self.identity,
            )
            .await
    }
    async fn successor(&self) -> Lease {
        // Same real scoped release/acquire path as the G17 successor control.
        self.runtime
            .release(&self.lease, ReleaseDisposition::Released, Utc::now())
            .await
            .unwrap();
        let task = crate::runtime::lifecycle_tests::insert_task(
            &self.pool,
            &self.scope,
            derive_endpoint_id("worker"),
        )
        .await;
        let AcquireOutcome::Acquired(successor) = self
            .runtime
            .acquire(
                self.lease.resource,
                task,
                Utc::now(),
                Duration::from_secs(120),
            )
            .await
            .unwrap()
        else {
            panic!("successor refused")
        };
        assert!(successor.fence > self.lease.fence);
        assert_ne!(
            self.runtime
                .lease_for_task(successor.task_id)
                .await
                .unwrap()
                .unwrap()
                .1,
            self.identity.lease_owner
        );
        successor
    }
    async fn cleanup(self, active: &Lease) {
        self.runtime
            .release(active, ReleaseDisposition::Released, Utc::now())
            .await
            .unwrap();
        self.pool.close().await;
        let path = self.root.path().to_owned();
        self.root.close().unwrap();
        assert!(!path.exists());
        eprintln!(
            "G18 ACK cleanup: released lease, closed pool, removed owned fixture; no child/unit"
        );
    }
}

async fn seed_owner_session(
    pool: &SqlitePool,
    scope: &RecoveryScope,
    owner: &str,
    endpoint: &str,
    task: &str,
) {
    let now = Utc::now().to_rfc3339();
    let mut tx = writer::begin(pool, Some(scope)).await.unwrap();
    sqlx::query("INSERT INTO agents(endpoint_id,agent_id,transport,enabled,capabilities_json) VALUES(?,'lifecycle-worker','acp',1,'[]')").bind(endpoint).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO conversations(conversation_id,participants_json) VALUES('lifecycle-local','[]'),('g18-other','[]')").execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO tasks(task_id,root_task_id,from_agent,to_agent,conversation_id,text,priority,depth,hops,version) VALUES(?,?,?,?,'lifecycle-local','fixture',5,0,0,0)").bind(task).bind(task).bind(endpoint).bind(endpoint).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO runtime_instances(instance_token,started_at,heartbeat_at,state,process_fingerprint) VALUES(?,?,?,'active','pid:g18')")
        .bind(owner).bind(&now).bind(&now).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO task_admissions(task_id,state,revision,runtime_instance,created_at,updated_at) VALUES(?,'running',1,?,?,?)").bind(task).bind(owner).bind(&now).bind(&now).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO runtime_owner_evidence(instance_token,runtime_generation,evidence_revision,state,pid,proc_starttime,process_fingerprint,boot_id,boottime_ns,captured_at,barrier_epoch,barrier_state,in_flight_spawns,child_scan_state,child_snapshot,is_current,max_age_seconds) VALUES(?,1,1,'live',1,1,'pid:g18','boot-g3',1,?,0,'open',0,'inaccessible','{}',1,30)")
        .bind(owner).bind(&now).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO sessions(session_id,endpoint_id,conversation_id,cwd,backend_id,protocol_version,state,created_at,updated_at) VALUES('g18-session',?,'lifecycle-local','/g18','g18@1',1,'ready',?,?)")
        .bind(endpoint).bind(&now).bind(&now).execute(&mut *tx).await.unwrap();
    let identities = crate::storage::recovery_eligibility::inventory::identities(&mut tx)
        .await
        .unwrap();
    // Seed each association before classification, as in the existing G3 fixture.
    // Reparenting an already classified admission would correctly be refused.
    for table in [
        "agents",
        "conversations",
        "runtime_instances",
        "runtime_owner_evidence",
        "sessions",
        "tasks",
        "task_admissions",
    ] {
        for id in identities.iter().filter(|id| id.table == table) {
            writer::inserted(&mut tx, Some(scope), id).await.unwrap();
        }
    }
    tx.commit().await.unwrap();
}

// Full logical durable snapshot, including schema ledger, classification and lineage.
async fn snapshot(pool: &SqlitePool) -> BTreeMap<String, Vec<String>> {
    let mut tx = pool.begin().await.unwrap();
    let tables: Vec<String> = sqlx::query_scalar("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name").fetch_all(&mut *tx).await.unwrap();
    let mut result = BTreeMap::new();
    for table in tables {
        let columns: Vec<String> =
            sqlx::query_scalar("SELECT name FROM pragma_table_info(?) ORDER BY cid")
                .bind(&table)
                .fetch_all(&mut *tx)
                .await
                .unwrap();
        let fields = columns
            .iter()
            .map(|col| format!("quote(\"{}\")", col.replace('"', "\"\"")))
            .collect::<Vec<_>>()
            .join(",");
        let query = format!(
            "SELECT json_array({fields}) AS image FROM \"{}\" ORDER BY image",
            table.replace('"', "\"\"")
        );
        let rows: Vec<String> = sqlx::query_scalar(AssertSqlSafe(query))
            .fetch_all(&mut *tx)
            .await
            .unwrap();
        result.insert(table, rows);
    }
    tx.rollback().await.unwrap();
    result
}

#[tokio::test]
async fn r141_g18_stopping_owner_ack_refuses() {
    let f = AckFixture::new().await;
    assert!(
        f.store
            .stopping_runtime(&f.identity.runtime_instance, &Utc::now().to_rfc3339())
            .await
            .unwrap()
    );
    let before = snapshot(&f.pool).await;
    assert!(f.ack(&Utc::now().to_rfc3339()).await.is_err());
    assert_eq!(snapshot(&f.pool).await, before);
    eprintln!("G18 stopping first ACK: refused, all durable rows/lineage unchanged");
    let lease = f.lease.clone();
    f.cleanup(&lease).await;
}

fn corruption_cases(originals: &(String, String, String)) -> [(&str, &str, &str, &str); 8] {
    [
        (
            "empty ACK",
            "UPDATE deliveries SET acknowledged_at='',dispatched_at='' WHERE delivery_id=?",
            "UPDATE deliveries SET acknowledged_at=json_extract(?1,'$.ack'),dispatched_at=json_extract(?1,'$.dispatch') WHERE delivery_id=?2",
            originals.0.as_str(),
        ),
        (
            "missing ACK",
            "UPDATE deliveries SET acknowledged_at=NULL WHERE delivery_id=?",
            "UPDATE deliveries SET acknowledged_at=json_extract(?1,'$.ack'),dispatched_at=json_extract(?1,'$.dispatch') WHERE delivery_id=?2",
            originals.0.as_str(),
        ),
        (
            "fingerprint",
            "UPDATE delivery_dispositions SET child_fingerprint='{}' WHERE delivery_id=?",
            "UPDATE delivery_dispositions SET child_fingerprint=? WHERE delivery_id=?",
            originals.1.as_str(),
        ),
        (
            "disposition session",
            "UPDATE delivery_dispositions SET session_id=NULL WHERE delivery_id=?",
            "UPDATE delivery_dispositions SET session_id=? WHERE delivery_id=?",
            "g18-session",
        ),
        (
            "delivery attempt",
            "UPDATE deliveries SET attempt=2 WHERE delivery_id=?",
            "UPDATE deliveries SET attempt=? WHERE delivery_id=?",
            "1",
        ),
        (
            "disposition attempt",
            "UPDATE delivery_dispositions SET attempt=2 WHERE delivery_id=?",
            "UPDATE delivery_dispositions SET attempt=? WHERE delivery_id=?",
            "1",
        ),
        (
            "delivery task",
            "UPDATE deliveries SET task_id=(SELECT task_id FROM tasks WHERE task_id != deliveries.task_id LIMIT 1) WHERE delivery_id=?",
            "UPDATE deliveries SET task_id=? WHERE delivery_id=?",
            originals.2.as_str(),
        ),
        (
            "disposition task",
            "UPDATE delivery_dispositions SET task_id=(SELECT task_id FROM tasks WHERE task_id != delivery_dispositions.task_id LIMIT 1) WHERE delivery_id=?",
            "UPDATE delivery_dispositions SET task_id=? WHERE delivery_id=?",
            originals.2.as_str(),
        ),
    ]
}

async fn corruptions(f: &AckFixture) {
    let originals: (String, String, String) = sqlx::query_as("SELECT json_object('ack',dl.acknowledged_at,'dispatch',dl.dispatched_at),dd.child_fingerprint,dd.task_id FROM deliveries dl JOIN delivery_dispositions dd USING(delivery_id) WHERE dl.delivery_id=?")
        .bind(&f.identity.delivery_id).fetch_one(&f.pool).await.unwrap();
    let pristine = snapshot(&f.pool).await;
    let mut accepted = Vec::new();
    for (name, corrupt, restore, value) in corruption_cases(&originals) {
        sqlx::query(AssertSqlSafe(corrupt))
            .bind(&f.identity.delivery_id)
            .execute(&f.pool)
            .await
            .unwrap();
        let before = snapshot(&f.pool).await;
        if f.ack(&Utc::now().to_rfc3339()).await.is_ok() {
            accepted.push(name);
        }
        assert_eq!(snapshot(&f.pool).await, before, "mutation on {name}");
        sqlx::query(AssertSqlSafe(restore))
            .bind(value)
            .bind(&f.identity.delivery_id)
            .execute(&f.pool)
            .await
            .unwrap();
        assert_eq!(
            snapshot(&f.pool).await,
            pristine,
            "independent restore: {name}"
        );
        assert!(f.ack(&Utc::now().to_rfc3339()).await.unwrap());
        eprintln!("G18 duplicate {name}: checked refusal/read-only and restored independently");
    }
    // Persisted session ownership must still agree, not merely its ID in disposition.
    sqlx::query("UPDATE sessions SET conversation_id='g18-other' WHERE session_id='g18-session'")
        .execute(&f.pool)
        .await
        .unwrap();
    let before = snapshot(&f.pool).await;
    if f.ack(&Utc::now().to_rfc3339()).await.is_ok() {
        accepted.push("persisted session conversation");
    }
    assert_eq!(snapshot(&f.pool).await, before);
    sqlx::query(
        "UPDATE sessions SET conversation_id='lifecycle-local' WHERE session_id='g18-session'",
    )
    .execute(&f.pool)
    .await
    .unwrap();
    assert_eq!(snapshot(&f.pool).await, pristine);
    assert!(
        accepted.is_empty(),
        "corrupt duplicate incorrectly confirmed: {accepted:?}"
    );
}

#[tokio::test]
async fn r141_g18_corrupt_duplicate_ack_refuses() {
    let f = AckFixture::new().await;
    assert!(f.ack(&Utc::now().to_rfc3339()).await.unwrap());
    let before = snapshot(&f.pool).await;
    let future = (Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
    assert!(
        f.ack(&future).await.unwrap(),
        "exact duplicate after expiry"
    );
    assert_eq!(snapshot(&f.pool).await, before);
    let successor = f.successor().await;
    let before = snapshot(&f.pool).await;
    assert!(f.ack(&Utc::now().to_rfc3339()).await.unwrap());
    assert_eq!(
        snapshot(&f.pool).await,
        before,
        "successor must remain untouched"
    );
    corruptions(&f).await;
    assert!(
        f.runtime
            .release(&f.lease, ReleaseDisposition::Released, Utc::now())
            .await
            .is_err(),
        "duplicate did not regrant old execution authority"
    );
    assert_eq!(snapshot(&f.pool).await, before);
    f.cleanup(&successor).await;
}
