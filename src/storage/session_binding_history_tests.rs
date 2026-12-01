use super::*;
use crate::storage::recovery_eligibility::{EffectDomain, bootstrap_nonadmin, inventory};
use sqlx::{SqlSafeStr, SqlitePool, migrate::Migrator};
use std::borrow::Cow;

fn through(version: i64) -> Migrator {
    let all = sqlx::migrate!("./migrations");
    Migrator {
        migrations: Cow::Owned(
            all.iter()
                .filter(|m| m.version <= version)
                .cloned()
                .collect(),
        ),
        ..Migrator::DEFAULT
    }
}
struct Fixture {
    root: tempfile::TempDir,
    pool: SqlitePool,
    scope: RecoveryScope,
}
impl Fixture {
    async fn new(version: i64) -> Self {
        let root = tempfile::tempdir().unwrap();
        let pool = crate::storage::connect(root.path().join("state.db"))
            .await
            .unwrap();
        through(version).run(&pool).await.unwrap();
        let scope = RecoveryScope::new(
            bootstrap_nonadmin(&pool, false).await.unwrap(),
            EffectDomain::Local,
            None,
        );
        let mut tx = writer::begin(&pool, Some(&scope)).await.unwrap();
        for sql in [
            "INSERT INTO agents(endpoint_id,agent_id,transport,enabled,capabilities_json) VALUES('ep','worker','acp',1,'[]')",
            "INSERT INTO conversations(conversation_id,participants_json) VALUES('conversation','[]')",
            "INSERT INTO runtime_instances(instance_token,started_at,heartbeat_at,state,process_fingerprint) VALUES('runtime','t','t','active','fixture')",
        ] {
            sqlx::query(sql).execute(&mut *tx).await.unwrap();
        }
        for i in 0..3 {
            let task = format!("task-{i}");
            let delivery = format!("delivery-{i}");
            sqlx::query("INSERT INTO tasks(task_id,root_task_id,from_agent,to_agent,conversation_id,text,priority,depth,hops,version) VALUES(?,?,'ep','ep','conversation','fixture',0,0,0,0)").bind(&task).bind(&task).execute(&mut *tx).await.unwrap();
            sqlx::query("INSERT INTO deliveries(delivery_id,task_id,attempt,target_endpoint_id,dispatched_at) VALUES(?,?,1,'ep','t')").bind(delivery).bind(task).execute(&mut *tx).await.unwrap();
        }
        let ids = inventory::identities(&mut tx).await.unwrap();
        for table in [
            "agents",
            "conversations",
            "runtime_instances",
            "tasks",
            "deliveries",
        ] {
            for id in ids.iter().filter(|id| id.table == table) {
                writer::inserted(&mut tx, Some(&scope), id).await.unwrap();
            }
        }
        for (i, state) in ["bound", "unknown", "reaped"].iter().enumerate() {
            let b = binding(i, state);
            b.insert_tx(&mut tx).await.unwrap();
            writer::inserted(
                &mut tx,
                Some(&scope),
                &writer::text_identity("session_owner_bindings", &b.binding_id).unwrap(),
            )
            .await
            .unwrap();
        }
        tx.commit().await.unwrap();
        Self { root, pool, scope }
    }
    async fn clean(self) {
        let path = self.root.path().to_path_buf();
        self.pool.close().await;
        drop(self);
        assert!(!path.exists());
        eprintln!("G17Q cleanup: pool closed, owned fixture removed");
    }
}
fn binding(i: usize, state: &'static str) -> SessionOwnerBinding {
    SessionOwnerBinding {
        binding_id: format!("binding-{i}"),
        task_id: format!("task-{i}"),
        delivery_id: format!("delivery-{i}"),
        attempt: 1,
        session_id_digest: SessionOwnerBinding::digest(&format!("session-{i}")),
        endpoint_id: "ep".into(),
        conversation_id: "conversation".into(),
        cwd_digest: SessionOwnerBinding::digest("workspace"),
        backend_id: "mock@1".into(),
        runtime_instance: "runtime".into(),
        runtime_generation: 1,
        resource_key: "resource".into(),
        owner_fence: 1,
        child_pid: 1,
        child_starttime: 1,
        executable_fingerprint: "fixture".into(),
        boot_id: "boot".into(),
        domain_device: 1,
        domain_inode: 2,
        binding_revision: 1,
        state,
        created_at: "t".into(),
        updated_at: "t".into(),
    }
}
async fn snapshot(pool: &SqlitePool) -> Vec<String> {
    let mut c = pool.acquire().await.unwrap();
    let mut rows: Vec<String> = sqlx::query_scalar(
        "SELECT json_array(type,name,tbl_name,sql) FROM sqlite_schema ORDER BY type,name",
    )
    .fetch_all(&mut *c)
    .await
    .unwrap();
    for table in [
        "session_owner_bindings",
        "offline_recovery_rows",
        "_sqlx_migrations",
    ] {
        let columns = sqlx::query(sqlx::AssertSqlSafe(format!("PRAGMA table_info({table})")))
            .fetch_all(&mut *c)
            .await
            .unwrap();
        let names = columns
            .iter()
            .map(|r| r.get::<String, _>("name"))
            .collect::<Vec<_>>()
            .join(",");
        let query = format!(
            "SELECT json_array({}) FROM {} ORDER BY 1",
            if table == "_sqlx_migrations" {
                names.replace("checksum", "hex(checksum)")
            } else {
                names
            },
            table
        );
        rows.extend(
            sqlx::query_scalar::<_, String>(sqlx::AssertSqlSafe(query))
                .fetch_all(&mut *c)
                .await
                .unwrap(),
        );
    }
    rows
}
#[tokio::test]
async fn r141_g17q_binding_upgrade_preserves_history() {
    let f = Fixture::new(27).await;
    let mut tx = writer::begin(&f.pool, Some(&f.scope)).await.unwrap();
    let ids = inventory::identities(&mut tx)
        .await
        .unwrap()
        .into_iter()
        .filter(|id| id.table == "session_owner_bindings")
        .collect::<Vec<_>>();
    let mut before = Vec::new();
    for id in &ids {
        let s = inventory::snapshot(&mut tx, id).await.unwrap();
        before.push((s.revision, s.digest, s.parents));
    }
    let lineage:Vec<String>=sqlx::query_scalar("SELECT json_array(canonical_pk,original_revision,original_digest,parent_relations,evidence_digest) FROM offline_recovery_rows ORDER BY table_name,canonical_pk").fetch_all(&mut *tx).await.unwrap();
    tx.rollback().await.unwrap();
    crate::storage::migrate(&f.pool).await.unwrap();
    let mut tx = writer::begin(&f.pool, Some(&f.scope)).await.unwrap();
    for (id, expected) in ids.iter().zip(before) {
        let s = inventory::snapshot(&mut tx, id).await.unwrap();
        assert_eq!((s.revision, s.digest, s.parents), expected);
        writer::require(&mut tx, Some(&f.scope), id).await.unwrap();
    }
    let after:Vec<String>=sqlx::query_scalar("SELECT json_array(canonical_pk,original_revision,original_digest,parent_relations,evidence_digest) FROM offline_recovery_rows ORDER BY table_name,canonical_pk").fetch_all(&mut *tx).await.unwrap();
    assert_eq!(lineage, after);
    tx.rollback().await.unwrap();
    let stable = snapshot(&f.pool).await;
    crate::storage::migrate(&f.pool).await.unwrap();
    assert_eq!(snapshot(&f.pool).await, stable);
    assert!(through(27).run(&f.pool).await.is_err());
    assert_eq!(snapshot(&f.pool).await, stable);
    let fresh = Fixture::new(28).await;
    let schema = |pool: SqlitePool| async move {
        sqlx::query_as::<_,(String,String,Option<String>)>("SELECT type,name,sql FROM sqlite_schema WHERE name!='_sqlx_migrations' ORDER BY type,name").fetch_all(&pool).await.unwrap()
    };
    assert_eq!(
        schema(f.pool.clone()).await,
        schema(fresh.pool.clone()).await
    );
    fresh.clean().await;
    f.clean().await;
}
#[tokio::test]
async fn r141_g17q_binding_migration_rolls_back() {
    for fault in ["copy", "rename", "ledger"] {
        let f = Fixture::new(27).await;
        if fault == "ledger" {
            sqlx::query("CREATE TRIGGER fail_28 BEFORE INSERT ON _sqlx_migrations WHEN NEW.version=28 BEGIN SELECT RAISE(ABORT,'test ledger fault'); END").execute(&f.pool).await.unwrap();
        }
        let before = snapshot(&f.pool).await;
        let mut migration = through(28);
        if fault != "ledger" {
            let m = migration.migrations.to_mut().last_mut().unwrap();
            m.sql=sqlx::AssertSqlSafe(if fault=="copy" {m.sql.as_str().replace("DROP TABLE session_owner_bindings;","SELECT * FROM r141_injected_missing_table;\nDROP TABLE session_owner_bindings;")}
                else {format!("{}\nSELECT * FROM r141_injected_missing_table;",m.sql.as_str())}).into_sql_str();
        }
        assert!(migration.run(&f.pool).await.is_err(), "{fault}");
        assert_eq!(snapshot(&f.pool).await, before, "{fault}");
        assert_eq!(
            sqlx::query_scalar::<_, i64>("PRAGMA foreign_keys")
                .fetch_one(&f.pool)
                .await
                .unwrap(),
            1
        );
        let reopened = crate::storage::connect(f.root.path().join("state.db"))
            .await
            .unwrap();
        assert_eq!(snapshot(&reopened).await, before);
        reopened.close().await;
        if fault == "ledger" {
            sqlx::query("DROP TRIGGER fail_28")
                .execute(&f.pool)
                .await
                .unwrap();
        }
        crate::storage::migrate(&f.pool).await.unwrap();
        eprintln!("G17Q migration {fault}: exact rollback and retry");
        f.clean().await;
    }
}
#[tokio::test]
async fn r141_g17q_binding_uniqueness_and_constraints() {
    let f = Fixture::new(28).await;
    let mut c = f.pool.acquire().await.unwrap();
    // Both bound and unknown share a session with the retained first bound history.
    for i in 1..3 {
        sqlx::query("UPDATE session_owner_bindings SET session_id_digest=? WHERE binding_id=?")
            .bind(SessionOwnerBinding::digest("session-0"))
            .bind(format!("binding-{i}"))
            .execute(&mut *c)
            .await
            .unwrap();
    }
    for field in ["pk", "attempt", "fk", "check"] {
        let mut b = binding(0, "bound");
        match field {
            "pk" => b.delivery_id = "delivery-1".into(),
            "attempt" => b.binding_id = "new".into(),
            "fk" => {
                b.binding_id = "new".into();
                b.task_id = "absent".into();
            }
            _ => {
                b.binding_id = "new".into();
                b.attempt = 0;
            }
        }
        assert!(b.insert_tx(&mut c).await.is_err(), "{field}");
    }
    drop(c);
    f.clean().await;
    let f = Fixture::new(27).await;
    sqlx::query("CREATE INDEX custom_binding ON session_owner_bindings(state)")
        .execute(&f.pool)
        .await
        .unwrap();
    let before = snapshot(&f.pool).await;
    assert!(crate::storage::migrate(&f.pool).await.is_err());
    assert_eq!(snapshot(&f.pool).await, before);
    f.clean().await;
}
