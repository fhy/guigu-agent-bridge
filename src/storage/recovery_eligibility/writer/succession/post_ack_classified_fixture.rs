use super::*;

pub(super) async fn cleanup(f: tests::Fixture, label: &str) {
    let root = f.root.path().to_path_buf();
    f.pool.close().await;
    drop(f);
    assert!(!root.exists(), "fixture directory removed");
    eprintln!("G13a {label}: pool closed, TempDir removed");
}

pub(super) async fn changes(c: &mut SqliteConnection) -> i64 {
    sqlx::query_scalar("SELECT total_changes()").fetch_one(c).await.unwrap()
}

pub(super) async fn snapshot(c: &mut SqliteConnection) -> Vec<(String, String, String)> {
    let mut result = Vec::new();
    for id in inventory::identities(c).await.unwrap() {
        let values = inventory::values(c, &id).await.unwrap();
        result.push((id.table, id.key, serde_json::to_string(&values).unwrap()));
    }
    for (table, query) in [
        ("offline_recovery_rows", "SELECT canonical_pk,json_array(table_name,canonical_pk,origin_generation,original_revision,original_digest,parent_relations,disposition,evidence_digest,context_kind,context_generation,admin_operation_id,plan_digest,matrix_operation_id) FROM offline_recovery_rows ORDER BY table_name,canonical_pk"),
        ("offline_recovery_workspace_deletions", "SELECT canonical_pk,json_array(table_name,canonical_pk,classification_json,snapshot_json,context_json,authority_fence_json,receipt_digest,runtime_owner,task_id,owner_fence) FROM offline_recovery_workspace_deletions ORDER BY table_name,canonical_pk"),
    ] {
        let rows: Vec<(String, String)> = sqlx::query_as(query)
            .fetch_all(&mut *c).await.unwrap();
        result.extend(rows.into_iter().map(|(key, value)| (table.into(), key, value)));
    }
    result.sort();
    result
}

pub(super) async fn seeded(optional: bool, classified: bool) -> (tests::Fixture, State) {
    seeded_shape(optional, optional.then_some(("active", 1)), classified).await
}

pub(super) async fn seeded_shape(
    continuation: bool, workspace: Option<(&str, i64)>, classified: bool,
) -> (tests::Fixture, State) {
    let f = tests::fixture(false).await;
    let context = crate::storage::recovery_eligibility::readback_nonadmin(&f.pool, true)
        .await.unwrap();
    let s = RecoveryScope::new(context, EffectDomain::Matrix,
        Some(crate::storage::recovery_eligibility::LiveFence {
            component: "MatrixSync".into(), owner: "owner".into(), epoch: f.epoch,
        }));
    let mut tx = writer::begin(&f.pool, Some(&s)).await.unwrap();
    let owner = state::read(&mut tx).await.unwrap().unwrap().owner;
    let before = inventory::identities(&mut tx).await.unwrap();
    let id = seed_ack(&mut tx, &owner).await;
    if continuation || workspace.is_some() {
        seed_optional(&mut tx, &id).await;
        if !continuation {
            sqlx::query("DELETE FROM task_continuations WHERE task_id=?")
                .bind(&id.task_id).execute(&mut *tx).await.unwrap();
        }
        if let Some((state, revision)) = workspace {
            sqlx::query("UPDATE workspace_claims SET state=?,revision=? WHERE claim_id='claim-g11a'")
                .bind(state).bind(revision).execute(&mut *tx).await.unwrap();
        } else {
            sqlx::query("DELETE FROM workspace_claims WHERE claim_id='claim-g11a'")
                .execute(&mut *tx).await.unwrap();
        }
    }
    let new: Vec<_> = inventory::identities(&mut tx).await.unwrap().into_iter()
        .filter(|id| !before.contains(id)).collect();
    if classified {
        let mut count = 0;
        for table in ["agents", "conversations", "tasks", "sessions", "deliveries",
            "task_admissions", "execution_leases", "delivery_dispositions",
            "task_continuations", "workspace_claims"] {
            for id in new.iter().filter(|id| id.table == table) {
                writer::inserted(&mut tx, Some(&s), id).await
                    .unwrap_or_else(|e| panic!("insert classification {}: {e}", id.table));
                count += 1;
            }
        }
        assert_eq!(count, new.len());
        readback::inventory(&mut tx, &s.context()).await.unwrap();
    }
    tx.commit().await.unwrap();
    let mut c = f.pool.acquire().await.unwrap();
    assert_eq!(sqlx::query_scalar::<_, i64>("PRAGMA foreign_keys")
        .fetch_one(&mut *c).await.unwrap(), 1);
    if classified {
        readback::inventory(&mut c, &s.context()).await.unwrap();
    }
    let state = state::read(&mut c).await.unwrap().unwrap();
    assert_eq!(state.post_ack.as_ref().unwrap().attempt.identity, id);
    drop(c);
    (f, state)
}
