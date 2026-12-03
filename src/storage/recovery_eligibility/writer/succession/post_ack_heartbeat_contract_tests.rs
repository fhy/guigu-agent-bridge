use super::*;

#[tokio::test]
async fn scoped_heartbeat_advances_evidence_without_rewriting_owner_timestamp() {
    use crate::storage::RuntimeOwnerEvidence;

    let f = tests::fixture_with_options(false, false).await;
    let context = crate::storage::recovery_eligibility::readback_nonadmin(&f.pool, true)
        .await
        .unwrap();
    let scope = RecoveryScope::new(context, EffectDomain::Local, None);
    let store = ReliabilityStore::with_recovery(f.pool.clone(), scope);
    let before: String = sqlx::query_scalar(
        "SELECT heartbeat_at FROM runtime_instances WHERE instance_token='owner'",
    )
    .fetch_one(&f.pool)
    .await
    .unwrap();

    assert!(
        store
            .publish_owner_heartbeat(
                "owner",
                &RuntimeOwnerEvidence::fingerprint().unwrap(),
                &chrono::Utc::now().to_rfc3339(),
                &RuntimeOwnerEvidence::capture().unwrap(),
            )
            .await
            .unwrap()
    );

    let after: String = sqlx::query_scalar(
        "SELECT heartbeat_at FROM runtime_instances WHERE instance_token='owner'",
    )
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(
        after, before,
        "scoped liveness must use authenticated evidence"
    );
    let revision: i64 = sqlx::query_scalar(
        "SELECT evidence_revision FROM runtime_owner_evidence WHERE instance_token='owner' AND is_current=1",
    )
    .fetch_one(&f.pool)
    .await
    .unwrap();
    assert_eq!(revision, 2, "the evidence row, not heartbeat_at, advances");

    cleanup(f, "scoped heartbeat timestamp/evidence contract").await;
}
