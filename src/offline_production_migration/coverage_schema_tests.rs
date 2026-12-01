use crate::storage;

async fn facts(pool: &sqlx::SqlitePool) -> Vec<(String, Vec<String>)> {
    let mut facts = vec![("schema".into(), sqlx::query_scalar::<_, String>(
        "SELECT json_array(type,name,tbl_name,sql) FROM sqlite_schema ORDER BY type,name",
    ).fetch_all(pool).await.unwrap())];
    let tables: Vec<String> = sqlx::query_scalar("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
        .fetch_all(pool).await.unwrap();
    for table in tables {
        let columns: Vec<String> = sqlx::query_scalar("SELECT name FROM pragma_table_info(?) ORDER BY cid")
            .bind(&table).fetch_all(pool).await.unwrap();
        let quoted = |value: &str| format!("\"{}\"", value.replace('"', "\"\""));
        let args = columns.iter().map(|name| format!("quote({})", quoted(name))).collect::<Vec<_>>().join(",");
        let query = sqlx::AssertSqlSafe(format!("SELECT json_array({args}) FROM {} ORDER BY 1", quoted(&table)));
        facts.push((table, sqlx::query_scalar(query).fetch_all(pool).await.unwrap()));
    }
    facts
}

async fn discovery_unchanged(pool: &sqlx::SqlitePool, db: &std::path::Path, accepted: bool) {
    let before = facts(pool).await;
    assert_eq!(super::check_runtime_discovery(db).is_ok(), accepted);
    assert_eq!(facts(pool).await, before, "discovery must not mutate ledger/schema/data");
}

type Ledger = Vec<(i64, String, String, i64, Vec<u8>, i64)>;

async fn restore(pool: &sqlx::SqlitePool, rows: &Ledger) {
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("DELETE FROM _sqlx_migrations").execute(&mut *tx).await.unwrap();
    for (version, description, installed, success, checksum, duration) in rows {
        sqlx::query("INSERT INTO _sqlx_migrations(version,description,installed_on,success,checksum,execution_time) VALUES(?,?,?,?,?,?)")
            .bind(version).bind(description).bind(installed).bind(success).bind(checksum).bind(duration)
            .execute(&mut *tx).await.unwrap();
    }
    tx.commit().await.unwrap();
}

async fn ledger_negatives(pool: &sqlx::SqlitePool, db: &std::path::Path) {
    let original: Ledger = sqlx::query_as("SELECT version,description,CAST(installed_on AS TEXT),success,checksum,execution_time FROM _sqlx_migrations ORDER BY version")
        .fetch_all(pool).await.unwrap();
    let before = facts(pool).await;
    for (label, query) in [
        ("unknown future", "INSERT INTO _sqlx_migrations(version,description,success,checksum,execution_time) SELECT max(version)+1,'future',1,x'00',0 FROM _sqlx_migrations"),
        ("missing middle", "DELETE FROM _sqlx_migrations WHERE version=13"),
        ("changed latest version", "UPDATE _sqlx_migrations SET version=version+1 WHERE version=(SELECT max(version) FROM _sqlx_migrations)"),
        ("changed latest description", "UPDATE _sqlx_migrations SET description='corrupt' WHERE version=(SELECT max(version) FROM _sqlx_migrations)"),
        ("changed latest success", "UPDATE _sqlx_migrations SET success=0 WHERE version=(SELECT max(version) FROM _sqlx_migrations)"),
        ("changed latest checksum", "UPDATE _sqlx_migrations SET checksum=x'00' WHERE version=(SELECT max(version) FROM _sqlx_migrations)"),
        ("empty ledger", "DELETE FROM _sqlx_migrations"),
    ] {
        let mut tx = pool.begin().await.unwrap();
        sqlx::query(query).execute(&mut *tx).await.unwrap();
        tx.commit().await.unwrap();
        discovery_unchanged(pool, db, false).await;
        restore(pool, &original).await;
        assert_eq!(facts(pool).await, before);
        discovery_unchanged(pool, db, true).await;
        eprintln!("G15-R2 {label}: committed corruption refused; read-only; restored discovery accepted");
    }
}

#[tokio::test]
async fn r141_g15r2_runtime_discovery_ledger_contract() {
    for upgrade in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let db = root.path().join("state.db");
        let pool = storage::connect(&db).await.unwrap();
        if upgrade {
            super::verification::embedded_through(26).run(&pool).await.unwrap();
            discovery_unchanged(&pool, &db, true).await;
        }
        storage::migrate(&pool).await.unwrap();
        let latest = storage::migration_contract().last().unwrap().0;
        assert_eq!(sqlx::query_scalar::<_, i64>("SELECT max(version) FROM _sqlx_migrations")
            .fetch_one(&pool).await.unwrap(), latest);
        discovery_unchanged(&pool, &db, true).await;
        if upgrade { ledger_negatives(&pool, &db).await; }
        pool.close().await;
        let path = root.path().to_path_buf();
        drop(root);
        assert!(!path.exists());
        eprintln!("G15-R2 upgrade={upgrade} current={latest}: discovery accepted; pool closed, root removed");
    }
}
#[tokio::test]
async fn coverage_schema_additive_new_discovery_and_old_binary_refusal() {
    let root = tempfile::tempdir().unwrap();
    let db = root.path().join("state.db");
    let pool = storage::connect(&db).await.unwrap();
    let old = super::verification::embedded_through(25);
    old.run(&pool).await.unwrap();
    assert!(super::check_runtime_discovery(&db).is_ok());
    let before:Vec<(String,String)>=sqlx::query_as("SELECT name,sql FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name").fetch_all(&pool).await.unwrap();
    super::verification::embedded_through(26)
        .run(&pool)
        .await
        .unwrap();
    assert!(super::check_runtime_discovery(&db).is_ok());
    let after:Vec<(String,String)>=sqlx::query_as("SELECT name,sql FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' AND name!='matrix_recovery_coverage' ORDER BY name").fetch_all(&pool).await.unwrap();
    assert_eq!(before, after);
    assert!(
        old.run(&pool).await.is_err(),
        "schema25 binary cannot open migrated ledger"
    );
    sqlx::query("UPDATE _sqlx_migrations SET checksum=x'00' WHERE version=26")
        .execute(&pool)
        .await
        .unwrap();
    assert!(super::check_runtime_discovery(&db).is_err());
    pool.close().await;
    let path = root.path().to_path_buf();
    drop(root);
    assert!(!path.exists());
    eprintln!("G15-R2 coverage upgrade/checksum: pool closed, root removed");
}
