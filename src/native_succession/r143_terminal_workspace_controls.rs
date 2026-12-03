//! Negative controls on the real product-created terminal residue. All mutations
//! here are rolled back; none seeds a successful recovery image.
use super::*;
use crate::storage::recovery_eligibility::writer;
use sqlx::Row;

async fn rows(c: &mut sqlx::SqliteConnection) -> Vec<String> {
    let tables: Vec<String> = sqlx::query_scalar("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name").fetch_all(&mut *c).await.unwrap();
    let mut result = Vec::new();
    for table in tables {
        let cols = sqlx::query(sqlx::AssertSqlSafe(format!(
            "PRAGMA table_info(\"{table}\")"
        )))
        .fetch_all(&mut *c)
        .await
        .unwrap();
        let names = cols
            .iter()
            .map(|r| format!("quote(\"{}\")", r.get::<String, _>("name")))
            .collect::<Vec<_>>()
            .join(",");
        let values: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT json_array({names}) FROM \"{table}\" ORDER BY 1"
        )))
        .fetch_all(&mut *c)
        .await
        .unwrap();
        result.push(format!("{table}:{values:?}"));
    }
    result
}

async fn refusals(pool: &sqlx::SqlitePool) {
    let mut c = pool.acquire().await.unwrap();
    let original = rows(&mut c).await;
    let (claim, task, owner, fence): (String, String, String, i64) =
        sqlx::query_as("SELECT claim_id,task_id,runtime_owner,owner_fence FROM workspace_claims")
            .fetch_one(&mut *c)
            .await
            .unwrap();
    drop(c);
    for (name, mutation, wrong_owner, wrong_fence) in [
        ("foreign owner", None, true, false),
        ("stale fence", None, false, true),
        (
            "unknown",
            Some("UPDATE delivery_dispositions SET state='outcome_unknown' WHERE task_id=?"),
            false,
            false,
        ),
        (
            "unreaped",
            Some("UPDATE delivery_dispositions SET reap_status='unknown' WHERE task_id=?"),
            false,
            false,
        ),
        (
            "successor",
            Some(
                "UPDATE execution_leases SET owner_token='foreign-successor',fence=fence+1,state='active' WHERE task_id=?",
            ),
            false,
            false,
        ),
    ] {
        let mut tx = pool.begin_with("BEGIN IMMEDIATE").await.unwrap();
        if let Some(query) = mutation {
            sqlx::query(query)
                .bind(&task)
                .execute(&mut *tx)
                .await
                .unwrap();
        }
        let before = rows(&mut tx).await;
        assert!(
            writer::delete_workspace(
                &mut tx,
                None,
                &claim,
                if wrong_owner { "foreign" } else { &owner },
                &task,
                fence + i64::from(wrong_fence)
            )
            .await
            .is_err(),
            "{name}"
        );
        assert_eq!(rows(&mut tx).await, before, "{name}: zero writes");
        tx.rollback().await.unwrap();
        let mut c = pool.acquire().await.unwrap();
        assert_eq!(rows(&mut c).await, original);
    }
    eprintln!(
        "R143 terminal controls: foreign/stale/unknown/unreaped/successor refused with zero writes"
    );
}

pub(super) async fn verify(root: &std::path::Path, server: &str) {
    let pool = crate::storage::connect(root.join("state.db"))
        .await
        .unwrap();
    refusals(&pool).await;
    let mut c = pool.acquire().await.unwrap();
    let before = rows(&mut c).await;
    let expected = crate::native_succession::state::read(&mut c)
        .await
        .unwrap()
        .unwrap();
    assert!(expected.post_ack.is_none());
    drop(c);
    let config = runtime_config(root, server, false);
    let proof = crate::native_succession::process::capture(
        &expected.owner,
        &config,
        &root.join("bridge.toml"),
    )
    .unwrap();
    let calls = std::cell::Cell::new(0);
    let result = writer::succession::publish(&pool, &expected, &proof, &[], || {
        calls.set(calls.get() + 1);
        if calls.get() == 2 {
            Err(sqlx::Error::Protocol("r143-late-publication".into()))
        } else {
            proof.revalidate(&config, &root.join("bridge.toml"))
        }
    })
    .await;
    assert!(
        matches!(result, Err(sqlx::Error::Protocol(ref e)) if e == "r143-late-publication"),
        "{result:?}"
    );
    assert_eq!(
        calls.get(),
        2,
        "reached final callback after deletion and owner retirement"
    );
    let mut c = pool.acquire().await.unwrap();
    assert_eq!(rows(&mut c).await, before, "full publication rollback");
    drop(c);
    pool.close().await;
    eprintln!(
        "R143 native late publication fault: every table restored; original terminal residual retained"
    );
}
