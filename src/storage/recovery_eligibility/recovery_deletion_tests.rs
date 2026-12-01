use super::*;
use super::super::{bootstrap::readback, deletion};
use sqlx::{SqliteConnection, sqlite::SqliteRow};

async fn cleanup(f: Fixture, label: &str) {
    let root = f.root.path().to_path_buf();
    f.pool.close().await;
    drop(f);
    assert!(!root.exists());
    eprintln!("G15-R1 {label}: pool closed, root removed");
}

async fn claim(f: &Fixture, state: &str) -> super::super::RowIdentity {
    let mut tx = writer::begin(&f.pool, Some(&f.scope)).await.unwrap();
    sqlx::query("INSERT INTO workspace_claims(claim_id,runtime_owner,task_id,canonical_path,path_components_json,owner_fence,revision,state,created_at,updated_at) VALUES('claim','lease-owner',?,'/synthetic','[\"synthetic\"]',4,2,?,'t','t')")
        .bind(&f.task).bind(state).execute(&mut *tx).await.unwrap();
    let id = writer::text_identity("workspace_claims", "claim").unwrap();
    writer::inserted(&mut tx, Some(&f.scope), &id).await.unwrap();
    tx.commit().await.unwrap();
    id
}

async fn record(c: &mut SqliteConnection, f: &Fixture, id: &super::super::RowIdentity, context: &super::super::EligibilityContext) -> Result<(), sqlx::Error> {
    deletion::record(c, context, id, deletion::ReleaseEvidence {
        owner: "lease-owner", task: &f.task, fence: 4, authority: None,
    }).await
}

async fn all_rows(pool: &SqlitePool) -> serde_json::Value {
    let business = snapshot(pool).await;
    let receipts: Vec<String> = sqlx::query_scalar("SELECT json_array(table_name,canonical_pk,classification_json,snapshot_json,context_json,authority_fence_json,receipt_digest,runtime_owner,task_id,owner_fence) FROM offline_recovery_workspace_deletions ORDER BY canonical_pk")
        .fetch_all(pool).await.unwrap();
    serde_json::json!([business, receipts])
}

async fn raw_record(c: &mut SqliteConnection, row: &SqliteRow, key: &str, owner: &str, task: &str, fence: i64) -> Result<(), sqlx::Error> {
    sqlx::query("INSERT INTO offline_recovery_workspace_deletions(table_name,canonical_pk,classification_json,snapshot_json,context_json,authority_fence_json,receipt_digest,runtime_owner,task_id,owner_fence) VALUES('workspace_claims',?,?,?,?,?,?,?,?,?)")
        .bind(key).bind(row.get::<String, _>("classification_json"))
        .bind(row.get::<String, _>("snapshot_json")).bind(row.get::<String, _>("context_json"))
        .bind(row.get::<String, _>("authority_fence_json")).bind(row.get::<String, _>("receipt_digest"))
        .bind(owner).bind(task).bind(fence).execute(c).await.map(|_| ())
}

async fn negatives(f: &Fixture, id: &super::super::RowIdentity) {
    let context = super::super::readback_nonadmin(&f.pool, false).await.unwrap();
    let mut tx = writer::begin(&f.pool, Some(&f.scope)).await.unwrap();
    sqlx::query("SAVEPOINT sample").execute(&mut *tx).await.unwrap();
    record(&mut tx, f, id, &context).await.unwrap();
    let sample = sqlx::query("SELECT * FROM offline_recovery_workspace_deletions")
        .fetch_one(&mut *tx).await.unwrap();
    sqlx::query("ROLLBACK TO sample").execute(&mut *tx).await.unwrap();
    sqlx::query("RELEASE sample").execute(&mut *tx).await.unwrap();
    for case in ["missing", "owner", "task", "fence", "unreleased"] {
        sqlx::query("SAVEPOINT negative").execute(&mut *tx).await.unwrap();
        if case == "unreleased" {
            sqlx::query("UPDATE execution_leases SET state='recovery_needed' WHERE resource_key='resource'")
                .execute(&mut *tx).await.unwrap();
            assert!(record(&mut tx, f, id, &context).await.is_err());
        }
        let count: i64 = sqlx::query_scalar("SELECT total_changes()").fetch_one(&mut *tx).await.unwrap();
        let error = raw_record(&mut tx, &sample,
            if case == "missing" { "[\"text:6D697373696E67\"]" } else { &id.key },
            if case == "owner" { "wrong-owner" } else { "lease-owner" },
            if case == "task" { "wrong-task" } else { &f.task },
            if case == "fence" { 5 } else { 4 }).await.unwrap_err();
        assert_eq!(error.as_database_error().unwrap().message(), "offline-recovery-deletion-without-claim");
        assert_eq!(sqlx::query_scalar::<_, i64>("SELECT total_changes()")
            .fetch_one(&mut *tx).await.unwrap(), count);
        assert_eq!(sqlx::query_scalar::<_, i64>("SELECT count(*) FROM offline_recovery_workspace_deletions")
            .fetch_one(&mut *tx).await.unwrap(), 0);
        sqlx::query("ROLLBACK TO negative").execute(&mut *tx).await.unwrap();
        sqlx::query("RELEASE negative").execute(&mut *tx).await.unwrap();
        eprintln!("G15-R1 negative {case}: trigger refused, zero writes");
    }
    tx.rollback().await.unwrap();
}

async fn commit_receipt(f: &Fixture, id: &super::super::RowIdentity, state: &str) {
    let context = super::super::readback_nonadmin(&f.pool, false).await.unwrap();
    let mut tx = writer::begin(&f.pool, Some(&f.scope)).await.unwrap();
    let original = inventory::values(&mut tx, id).await.unwrap();
    record(&mut tx, f, id, &context).await.unwrap();
    let stored: String = sqlx::query_scalar("SELECT snapshot_json FROM offline_recovery_workspace_deletions")
        .fetch_one(&mut *tx).await.unwrap();
    assert_eq!(stored, serde_json::to_string(&original).unwrap());
    let encoded = format!("text:{}", state.bytes().map(|b| format!("{b:02X}")).collect::<String>());
    assert_eq!(original.1[original.0.iter().position(|n| n == "state").unwrap()], encoded);
    sqlx::query("DELETE FROM workspace_claims WHERE claim_id='claim'")
        .execute(&mut *tx).await.unwrap();
    readback::inventory(&mut tx, &context).await.unwrap();
    tx.commit().await.unwrap();
    bootstrap_nonadmin(&f.pool, false).await.unwrap();
    eprintln!("G15-R1 {state}: truthful receipt committed, full inventory/bootstrap accepted");
}

async fn immutable(f: &Fixture) {
    let before = all_rows(&f.pool).await;
    let mut tx = f.pool.begin().await.unwrap();
    for query in [
        "UPDATE offline_recovery_workspace_deletions SET snapshot_json='[]'",
        "UPDATE offline_recovery_workspace_deletions SET receipt_digest=printf('%064d',0)",
        "DELETE FROM offline_recovery_workspace_deletions",
        "UPDATE offline_recovery_rows SET original_digest='corrupt' WHERE table_name='workspace_claims'",
        "UPDATE offline_recovery_rows SET original_revision='integer:33' WHERE table_name='workspace_claims'",
    ] {
        assert!(sqlx::query(query).execute(&mut *tx).await.is_err(), "{query}");
    }
    assert!(sqlx::query("INSERT INTO workspace_claims(claim_id,runtime_owner,task_id,canonical_path,path_components_json,owner_fence,revision,state,created_at,updated_at) VALUES('claim','lease-owner',?,'/synthetic','[]',4,2,'active','t','t')")
        .bind(&f.task).execute(&mut *tx).await.is_err());
    tx.rollback().await.unwrap();
    assert_eq!(all_rows(&f.pool).await, before);
    bootstrap_nonadmin(&f.pool, false).await.unwrap();
}

#[tokio::test]
async fn r141_g15r1_receipt_exact_release_contract() {
    for state in ["active", "recovery_needed"] {
        let f = fixture().await;
        close(&f, Some(&f.scope)).await.unwrap();
        let id = claim(&f, state).await;
        let before = all_rows(&f.pool).await;
        if state == "recovery_needed" { negatives(&f, &id).await; }
        assert_eq!(all_rows(&f.pool).await, before);
        commit_receipt(&f, &id, state).await;
        immutable(&f).await;
        cleanup(f, state).await;
    }
}

async fn schema26() -> Fixture {
    let root = tempfile::tempdir().unwrap();
    let pool = crate::storage::connect(root.path().join("state.db")).await.unwrap();
    let embedded = sqlx::migrate!("./migrations");
    let old = sqlx::migrate::Migrator {
        migrations: std::borrow::Cow::Owned(embedded.iter().filter(|m| m.version <= 26).cloned().collect()),
        ..sqlx::migrate::Migrator::DEFAULT
    };
    old.run(&pool).await.unwrap();
    let scope = RecoveryScope::new(bootstrap_nonadmin(&pool, false).await.unwrap(), EffectDomain::Local, None);
    let mut tx = writer::begin(&pool, Some(&scope)).await.unwrap();
    for query in [
        "INSERT INTO agents(endpoint_id,agent_id,transport,enabled,capabilities_json) VALUES('ep','worker','acp',1,'[]')",
        "INSERT INTO conversations(conversation_id,participants_json) VALUES('local','[]')",
        "INSERT INTO tasks(task_id,root_task_id,from_agent,to_agent,conversation_id,text,priority,depth,hops,version) VALUES('upgrade-task','upgrade-task','ep','ep','local','synthetic',5,0,0,1)",
        "INSERT INTO execution_leases(resource_key,task_id,owner_token,fence,state,acquired_at,heartbeat_at,expires_at) VALUES('resource','upgrade-task','lease-owner',4,'released','t','t','t')",
    ] { sqlx::query(query).execute(&mut *tx).await.unwrap(); }
    let ids = inventory::identities(&mut tx).await.unwrap();
    for table in ["agents", "conversations", "tasks", "execution_leases"] {
        for id in ids.iter().filter(|id| id.table == table) {
            writer::inserted(&mut tx, Some(&scope), id).await.unwrap();
        }
    }
    tx.commit().await.unwrap();
    Fixture { root, pool, scope, task: "upgrade-task".into(), delivery: String::new() }
}

async fn schema(pool: &SqlitePool) -> Vec<(String, String, Option<String>)> {
    sqlx::query_as("SELECT type,name,sql FROM sqlite_schema WHERE name!='offline_recovery_workspace_deletion_requires_live_claim' ORDER BY type,name")
        .fetch_all(pool).await.unwrap()
}

async fn checksums(pool: &SqlitePool) -> Vec<(i64, Vec<u8>)> {
    sqlx::query_as("SELECT version,checksum FROM _sqlx_migrations WHERE version<=26 ORDER BY version")
        .fetch_all(pool).await.unwrap()
}

#[tokio::test]
async fn r141_g15r1_forward_migration_preserves_receipt() {
    let f = schema26().await;
    let id = claim(&f, "active").await;
    commit_receipt(&f, &id, "active").await;
    let before = all_rows(&f.pool).await;
    let old_schema = schema(&f.pool).await;
    let sums = checksums(&f.pool).await;
    let embedded = sqlx::migrate!("./migrations");
    assert_eq!(sums.len(), embedded.iter().filter(|m| m.version <= 26).count());
    for (version, checksum) in &sums {
        assert_eq!(checksum.as_slice(), embedded.iter().find(|m| m.version == *version).unwrap().checksum.as_ref());
    }
    through_27(&f.pool).await;
    for pass in 0..2 {
        assert_eq!(all_rows(&f.pool).await, before);
        assert_eq!(schema(&f.pool).await, old_schema);
        assert_eq!(checksums(&f.pool).await, sums);
        assert_eq!(sqlx::query_scalar::<_, i64>("SELECT max(version) FROM _sqlx_migrations")
            .fetch_one(&f.pool).await.unwrap(), 27);
        let guard: String = sqlx::query_scalar("SELECT sql FROM sqlite_schema WHERE name='offline_recovery_workspace_deletion_requires_live_claim'")
            .fetch_one(&f.pool).await.unwrap();
        assert!(guard.contains("claim.state='recovery_needed'") && guard.contains("lease.state='released'"));
        bootstrap_nonadmin(&f.pool, false).await.unwrap();
        if pass == 0 {
            through_27(&f.pool).await;
        }
    }
    cleanup(f, "schema26->27 and repeated migrate: data/checksums/other schema unchanged").await;
    let fresh = fixture().await;
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT max(version) FROM _sqlx_migrations")
            .fetch_one(&fresh.pool)
            .await
            .unwrap(),
        crate::storage::pool::migration_contract().len() as i64
    );
    bootstrap_nonadmin(&fresh.pool, false).await.unwrap();
    cleanup(fresh, "fresh complete embedded schema").await;
}

async fn through_27(pool: &SqlitePool) {
    sqlx::migrate::Migrator {
        migrations: std::borrow::Cow::Owned(
            sqlx::migrate!("./migrations")
                .iter()
                .filter(|m| m.version <= 27)
                .cloned()
                .collect(),
        ),
        ..sqlx::migrate::Migrator::DEFAULT
    }
    .run(pool)
    .await
    .unwrap();
}
