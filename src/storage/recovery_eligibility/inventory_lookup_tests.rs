use super::*;
use sqlx::Connection;

async fn database() -> SqliteConnection {
    let mut c = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    // Use the production schema and constraints, without touching any retained data.
    sqlx::query("CREATE TABLE runtime_instances(instance_token TEXT PRIMARY KEY)")
        .execute(&mut c)
        .await
        .unwrap();
    sqlx::raw_sql(include_str!(
        "../../../migrations/0017_runtime_owner_evidence.sql"
    ))
    .execute(&mut c)
    .await
    .unwrap();
    sqlx::query("INSERT INTO runtime_instances VALUES('owner'),('other'),('nul'||char(0)||'尾')")
        .execute(&mut c)
        .await
        .unwrap();
    sqlx::query("INSERT INTO runtime_owner_evidence VALUES('owner',31,2,'live',1,1,'fp','boot',1,'t',0,'open',0,'inaccessible','{}',0),('other',32,3,'live',1,1,'fp','boot',1,'t',0,'open',0,'inaccessible','{}',0),('nul'||char(0)||'尾',9223372036854775807,9223372036854775807,'live',1,1,'fp','boot',1,'t',0,'open',0,'inaccessible','{}',0)")
        .execute(&mut c).await.unwrap();
    c
}

fn identity(keys: &[&str]) -> RowIdentity {
    RowIdentity {
        table: "runtime_owner_evidence".into(),
        key: serde_json::to_string(keys).unwrap(),
    }
}

async fn encoded_rows(c: &mut SqliteConnection) -> Vec<String> {
    sqlx::query_scalar("SELECT json_array(instance_token,runtime_generation,evidence_revision,state,child_snapshot) FROM runtime_owner_evidence ORDER BY instance_token,runtime_generation,evidence_revision")
        .fetch_all(c).await.unwrap()
}

#[tokio::test]
async fn r143_lookup_exact_types_and_canonical_refusals() {
    let mut c = database().await;
    let before = encoded_rows(&mut c).await;
    let changes: i64 = sqlx::query_scalar("SELECT total_changes()")
        .fetch_one(&mut c)
        .await
        .unwrap();
    let valid = identity(&["text:6F776E6572", "integer:3331", "integer:32"]);
    let (names, row) = values(&mut c, &valid).await.unwrap();
    assert_eq!(
        &names[..3],
        &["instance_token", "runtime_generation", "evidence_revision"]
    );
    assert_eq!(
        &row[..3],
        &["text:6F776E6572", "integer:3331", "integer:32"]
    );
    let unusual: String = sqlx::query_scalar("SELECT json_array(typeof(instance_token)||':'||hex(CAST(instance_token AS BLOB)),typeof(runtime_generation)||':'||hex(CAST(runtime_generation AS BLOB)),typeof(evidence_revision)||':'||hex(CAST(evidence_revision AS BLOB))) FROM runtime_owner_evidence WHERE runtime_generation=9223372036854775807")
        .fetch_one(&mut c).await.unwrap();
    values(
        &mut c,
        &RowIdentity {
            table: valid.table.clone(),
            key: unusual,
        },
    )
    .await
    .unwrap();
    for (column, bad) in [
        (0, "blob:6F776E6572"),
        (0, "text:6f776e6572"),
        (0, "text:FF"),
        (0, "text:6"),
        (0, "text:GG"),
        (0, "text:"),
        (0, "text:6F74686572"),
        (1, "text:3331"),
        (1, "real:3331"),
        (1, "integer:"),
        (1, "integer:FF"),
        (1, "integer:3"),
        (1, "integer:GG"),
        (1, "integer:303331"),
        (1, "integer:2B3331"),
        (1, "integer:203331"),
        (1, "integer:333100"),
        (1, "integer:33312E30"),
        (1, "integer:39323233333732303336383534373735383038"),
        (1, "integer:2D39323233333732303336383534373735383039"),
        (1, "integer:3332"),
        (2, "integer:33"),
        (2, "null:"),
    ] {
        let mut keys = ["text:6F776E6572", "integer:3331", "integer:32"];
        keys[column] = bad;
        assert!(
            values(&mut c, &identity(&keys)).await.is_err(),
            "{column} {bad}"
        );
    }
    for key in [
        "{",
        "[]",
        "[null]",
        "[\"text:6F776E6572\", \"integer:3331\",\"integer:32\"]",
        "[\"text:6F776E6572\",\"integer:3331\"]",
    ] {
        assert!(
            values(
                &mut c,
                &RowIdentity {
                    table: valid.table.clone(),
                    key: key.into()
                }
            )
            .await
            .is_err()
        );
    }
    assert_eq!(encoded_rows(&mut c).await, before);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT total_changes()")
            .fetch_one(&mut c)
            .await
            .unwrap(),
        changes
    );
    c.close().await.unwrap();
    eprintln!(
        "R143 exact typed/canonical/overflow/composite refusals: zero writes; memory DB closed"
    );
}

// Inspect the statement that values actually executed, not a separately reconstructed
// optimistic query. The SQLx handle lock excludes its worker during SQLite inspection.
async fn work(c: &mut SqliteConnection) -> (String, i32, i32) {
    let mut handle = c.lock_handle().await.unwrap();
    unsafe {
        let db = handle.as_raw_handle().as_ptr();
        let mut stmt = libsqlite3_sys::sqlite3_next_stmt(db, std::ptr::null_mut());
        while !stmt.is_null() {
            let sql = std::ffi::CStr::from_ptr(libsqlite3_sys::sqlite3_sql(stmt))
                .to_str()
                .unwrap();
            if sql.starts_with("SELECT typeof(\"instance_token\")")
                && sql.contains("FROM \"runtime_owner_evidence\"")
            {
                return (
                    sql.into(),
                    libsqlite3_sys::sqlite3_stmt_status(
                        stmt,
                        libsqlite3_sys::SQLITE_STMTSTATUS_FULLSCAN_STEP,
                        1,
                    ),
                    libsqlite3_sys::sqlite3_stmt_status(
                        stmt,
                        libsqlite3_sys::SQLITE_STMTSTATUS_VM_STEP,
                        1,
                    ),
                );
            }
            stmt = libsqlite3_sys::sqlite3_next_stmt(db, stmt);
        }
    }
    panic!("values statement missing");
}

#[tokio::test]
async fn r143_lookup_scaled_plan_and_work() {
    let mut c = database().await;
    let id = identity(&["text:6F776E6572", "integer:3331", "integer:32"]);
    let baseline = values(&mut c, &id).await.unwrap();
    let (_, small_scans, small_steps) = work(&mut c).await;
    sqlx::query("WITH RECURSIVE revisions(n) AS (SELECT 4 UNION ALL SELECT n+1 FROM revisions WHERE n<5181) INSERT INTO runtime_owner_evidence SELECT instance_token,runtime_generation,n,state,pid,proc_starttime,process_fingerprint,boot_id,boottime_ns,captured_at,barrier_epoch,barrier_state,in_flight_spawns,child_scan_state,child_snapshot,0 FROM runtime_owner_evidence JOIN revisions WHERE instance_token='owner' AND evidence_revision=2")
        .execute(&mut c).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM runtime_owner_evidence")
            .fetch_one(&mut c)
            .await
            .unwrap(),
        5181
    );
    assert_eq!(values(&mut c, &id).await.unwrap(), baseline);
    let (sql, scans, steps) = work(&mut c).await;
    assert_eq!((small_scans, scans), (0, 0));
    assert!(
        steps <= small_steps + 10 && steps < 250,
        "small={small_steps} scaled={steps}"
    );
    let keys: Vec<String> = serde_json::from_str(&id.key).unwrap();
    let plan: Vec<(i64, i64, i64, String)> =
        sqlx::query_as(AssertSqlSafe(format!("EXPLAIN QUERY PLAN {sql}")))
            .bind(&keys[0])
            .bind(&keys[1])
            .bind(&keys[2])
            .bind("owner")
            .bind(31i64)
            .bind(2i64)
            .fetch_all(&mut c)
            .await
            .unwrap();
    assert!(
        plan.iter().any(|p| p.3.contains(
            "SEARCH runtime_owner_evidence USING INDEX sqlite_autoindex_runtime_owner_evidence_1"
        ) && p
            .3
            .contains("instance_token=? AND runtime_generation=? AND evidence_revision=?")),
        "{plan:?}"
    );
    // Differential reference retains exactly the old encoded-only selection.
    let original = sql.split(" AND \"instance_token\"=?").next().unwrap();
    assert_ne!(original, sql);
    let row = sqlx::query(AssertSqlSafe(original.to_owned()))
        .bind(&keys[0])
        .bind(&keys[1])
        .bind(&keys[2])
        .fetch_one(&mut c)
        .await
        .unwrap();
    assert_eq!(
        (0..row.len())
            .map(|i| row.get::<String, _>(i))
            .collect::<Vec<_>>(),
        baseline.1
    );
    eprintln!(
        "R143 actual values SQL plan={plan:?}; rows=5181; FULLSCAN_STEP={scans}; VM_STEP small={small_steps} scaled={steps}; encoded-only result identical"
    );
    c.close().await.unwrap();
}

#[tokio::test]
async fn r143_lookup_receipt_text_index_is_unchanged() {
    let mut c = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    sqlx::query("CREATE TABLE matrix_recovery_receipts(account_id TEXT,room_id TEXT,event_id TEXT,cutover_operation_id TEXT,PRIMARY KEY(account_id,room_id,event_id,cutover_operation_id)) STRICT")
        .execute(&mut c).await.unwrap();
    sqlx::query("INSERT INTO matrix_recovery_receipts VALUES('a','r','e','o')")
        .execute(&mut c)
        .await
        .unwrap();
    let mut id = RowIdentity {
        table: "matrix_recovery_receipts".into(),
        key: serde_json::to_string(&["text:61", "text:72", "text:65", "text:6F"]).unwrap(),
    };
    let (_, row) = values(&mut c, &id).await.unwrap();
    assert_eq!(row, ["text:61", "text:72", "text:65", "text:6F"]);
    id.key = id.key.replace("text:6F", "text:6f");
    assert!(values(&mut c, &id).await.is_err());
    c.close().await.unwrap();
}
