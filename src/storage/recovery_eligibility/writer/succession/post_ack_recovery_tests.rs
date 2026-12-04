use super::*;
use crate::acp::AcpAttemptIdentity;
use crate::native_succession::state::Owner;
use crate::runtime::{RecoverySnapshot, RuntimeCounts, SqliteRuntimeStore};
use crate::storage::session_owner_binding::SessionOwnerBinding;
use crate::storage::{ReliabilityStore, SqliteRepository, plan_recovery};

#[path = "post_ack_recovery_fixture.rs"]
mod recovery_fixture;
use recovery_fixture::{
    assert_errors, assert_reads, check_read_helper, corrupt_and_restore, foreign_work, seed_ack,
};
#[path = "post_ack_classified_fixture.rs"]
mod classified;
use classified::{changes, cleanup};

#[path = "post_ack_heartbeat_contract_tests.rs"]
mod heartbeat_contract;

const TASK: &str = "10000000-0000-4000-8000-000000000001";
const DELIVERY: &str = "10000000-0000-4000-8000-000000000002";
const ENDPOINT: &str = "10000000-0000-4000-8000-000000000003";
const FOREIGN: &str = "20000000-0000-4000-8000-000000000001";
const READY: &str = "30000000-0000-4000-8000-000000000001";
const SESSION: &str = "session-g14b";
const RESOURCE: &str = "resource-g14b";

#[tokio::test]
async fn r141_g14b_authentication_and_scope_boundaries() {
    let (f, _, scope) = committed(true).await;
    corrupt_and_restore(&f, &scope).await;
    let context = scope.context();
    let admin = EligibilityContext::Admin {
        generation: "admin".into(),
        root: "root".into(),
        operation: "operation".into(),
        plan: "plan".into(),
        revision: 1,
        matrix_enabled: true,
        matrix_operation: "matrix".into(),
    };
    let mut disabled = context.clone();
    let mut no_operation = context.clone();
    if let EligibilityContext::NonAdmin { matrix_enabled, .. } = &mut disabled {
        *matrix_enabled = false;
    }
    if let EligibilityContext::NonAdmin {
        matrix_operation, ..
    } = &mut no_operation
    {
        *matrix_operation = None;
    }
    for raw in [
        None,
        Some(RecoveryScope::new(admin, EffectDomain::Local, None)),
        Some(RecoveryScope::new(
            context.clone(),
            EffectDomain::LocalHold,
            None,
        )),
        Some(RecoveryScope::new(disabled, EffectDomain::Local, None)),
        Some(RecoveryScope::new(no_operation, EffectDomain::Local, None)),
    ] {
        assert_reads(&f, raw, true, false).await;
    }
    let mut wrong = context;
    if let EligibilityContext::NonAdmin { generation, .. } = &mut wrong {
        generation.push_str("-wrong");
    }
    assert_errors(&f, RecoveryScope::new(wrong, EffectDomain::Local, None)).await;
    let previous = scope.context();
    let mut tx = writer::begin(&f.pool, Some(&scope)).await.unwrap();
    let mutation = writer::prepare_control(&mut tx, Some(&scope))
        .await
        .unwrap();
    writer::complete_control(&mut tx, Some(&scope), mutation)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    if let (
        EligibilityContext::NonAdmin { revision: old, .. },
        EligibilityContext::NonAdmin { revision: new, .. },
    ) = (previous, scope.context())
    {
        assert_eq!(new, old + 1);
    } else {
        panic!("native contexts");
    }
    for _ in 0..2 {
        assert_reads(&f, Some(scope.clone()), true, true).await;
        check_read_helper(&f, &scope).await;
    }
    cleanup(
        f,
        "G14b corruption restored, raw scopes preserved, shared revision advanced",
    )
    .await;
}

#[tokio::test]
async fn r141_g14b_foreign_work_visible() {
    let (f, _, scope) = committed(true).await;
    foreign_work(&f).await;
    let runtime = SqliteRuntimeStore::new_scoped(f.pool.clone(), Some(scope.clone()));
    let reliability = ReliabilityStore::with_recovery(f.pool.clone(), scope);
    let now = chrono::Utc::now();
    for successor in [false, true] {
        if successor {
            sqlx::query("UPDATE execution_leases SET task_id=?,owner_token='successor-owner',fence=fence+1,state='active',expires_at='2000-01-01T00:00:00Z' WHERE resource_key=?")
                .bind(FOREIGN).bind(RESOURCE).execute(&f.pool).await.unwrap();
        }
        let before = pool_snapshot(&f).await;
        assert_eq!(
            runtime.recovery_snapshot(now, 0).await.unwrap(),
            RecoverySnapshot::default()
        );
        let recovery = runtime.recovery_snapshot(now, 1).await.unwrap();
        assert_eq!(recovery.ambiguous, vec![FOREIGN.parse().unwrap()]);
        assert_eq!(recovery.ready, vec![READY.parse().unwrap()]);
        assert_eq!(
            runtime.counts_at(now).await.unwrap(),
            RuntimeCounts {
                active_leases: 1 + u64::from(successor),
                expired_leases: u64::from(successor),
                recovery_needed_leases: 1,
                ready_turns: 1,
                in_flight_turns: 0,
                recovery_backlog: 1,
            }
        );
        let admissions = reliability.classify_admissions(1).await.unwrap();
        assert!(admissions.blocked);
        assert!(admissions.covered.contains(&TASK.to_owned()));
        assert_eq!(admissions.eligible, vec![(READY.to_owned(), 1)]);
        assert_eq!(admissions.covered.len(), 3);
        assert_eq!(pool_snapshot(&f).await, before);
    }
    cleanup(
        f,
        "G14b foreign work and newer expired active successor stay visible",
    )
    .await;
}

async fn committed(optional: bool) -> (tests::Fixture, State, RecoveryScope) {
    let (f, state) = classified::seeded(optional, true).await;
    publish(&f.pool, &state, &modeled_proof(&state), &[], || Ok(()))
        .await
        .unwrap();
    let context = crate::storage::recovery_eligibility::readback_nonadmin(&f.pool, true)
        .await
        .unwrap();
    let scope = RecoveryScope::new(context, EffectDomain::Local, None);
    (f, state, scope)
}

#[tokio::test]
async fn r141_g14b_contained_not_actionable() {
    for optional in [false, true] {
        let (f, state, scope) = committed(optional).await;
        let baseline = pool_snapshot(&f).await;
        for _ in 0..2 {
            assert_reads(&f, Some(scope.clone()), optional, true).await;
            assert_reads(&f, None, optional, false).await;
            let plan = plan_recovery(&SqliteRepository::new(f.pool.clone()))
                .await
                .unwrap();
            assert_eq!(plan.unfinished, vec![TASK.parse().unwrap()]);
            assert!(plan.unacknowledged.is_empty());
            assert_eq!(plan.awaiting_outcome.len(), 1);
            assert_eq!(plan.awaiting_outcome[0].task_id().to_string(), TASK);
            assert_eq!(plan.awaiting_outcome[0].delivery_id().to_string(), DELIVERY);
            assert_eq!(pool_snapshot(&f).await, baseline);
        }
        let mut tx = f.pool.begin().await.unwrap();
        let after = history::read_contained(&mut tx, &state.owner.token, &scope.context())
            .await
            .unwrap()
            .unwrap();
        let before = &state.post_ack.as_ref().unwrap().attempt;
        assert_eq!(after.attempt.identity, before.identity);
        assert_eq!(after.attempt.fingerprint, before.fingerprint);
        assert_eq!(after.attempt.acknowledged_at, before.acknowledged_at);
        assert_eq!(after.attempt.disposition_state, "outcome_unknown");
        assert_eq!(after.attempt.admission_state, "recovery_needed");
        tx.rollback().await.unwrap();
        check_read_helper(&f, &scope).await;
        assert_eq!(pool_snapshot(&f).await, baseline);
        cleanup(
            f,
            &format!("G14b contained optional={optional}: raw plan preserved, reads unchanged"),
        )
        .await;
    }
}

#[tokio::test]
async fn r143_scaled_history_publication_and_consumers() {
    use crate::storage::RuntimeOwnerEvidence;
    let f = tests::fixture_with_options(false, false).await;
    let context = crate::storage::recovery_eligibility::readback_nonadmin(&f.pool, true)
        .await
        .unwrap();
    let local = RecoveryScope::new(context.clone(), EffectDomain::Local, None);
    let store = ReliabilityStore::with_recovery(f.pool.clone(), local);
    // Generate a real contiguous owner history through the scoped producer. No
    // forged classifications, migration edits, or retained database copies.
    let fingerprint = RuntimeOwnerEvidence::fingerprint().unwrap();
    for revision in 0..1023 {
        // Keep the fixture's live component authority valid while constructing
        // history; do not extend or bypass the production lease deadline.
        if revision % 16 == 0 {
            for component in ["MatrixSync", "OutboxDrain"] {
                f.store
                    .renew_component_lease(
                        component,
                        "owner",
                        f.epoch,
                        &chrono::Utc::now().to_rfc3339(),
                    )
                    .await
                    .unwrap();
            }
        }
        assert!(
            store
                .publish_owner_heartbeat(
                    "owner",
                    &fingerprint,
                    &chrono::Utc::now().to_rfc3339(),
                    &RuntimeOwnerEvidence::capture().unwrap(),
                )
                .await
                .unwrap()
        );
    }
    assert!(
        store
            .stopping_runtime("owner", &chrono::Utc::now().to_rfc3339())
            .await
            .unwrap()
    );
    let scope = RecoveryScope::new(
        context,
        EffectDomain::Matrix,
        Some(crate::storage::recovery_eligibility::LiveFence {
            component: "MatrixSync".into(),
            owner: "owner".into(),
            epoch: f.epoch,
        }),
    );
    let mut tx = writer::begin(&f.pool, Some(&scope)).await.unwrap();
    let owner = state::read(&mut tx).await.unwrap().unwrap().owner;
    assert_eq!(owner.revision, 1025);
    let before = inventory::identities(&mut tx).await.unwrap();
    let id = seed_ack(&mut tx, &owner).await;
    seed_optional(&mut tx, &id).await;
    let new: Vec<_> = inventory::identities(&mut tx)
        .await
        .unwrap()
        .into_iter()
        .filter(|id| !before.contains(id))
        .collect();
    for table in [
        "agents",
        "conversations",
        "tasks",
        "sessions",
        "deliveries",
        "task_admissions",
        "execution_leases",
        "delivery_dispositions",
        "task_continuations",
        "workspace_claims",
    ] {
        for id in new.iter().filter(|id| id.table == table) {
            writer::inserted(&mut tx, Some(&scope), id).await.unwrap();
        }
    }
    readback::inventory(&mut tx, &scope.context())
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let mut tx = f.pool.begin().await.unwrap();
    let frozen = state::read(&mut tx).await.unwrap().unwrap();
    tx.rollback().await.unwrap();
    let proof = modeled_proof(&frozen);
    let baseline = pool_snapshot(&f).await;
    let calls = Cell::new(0);
    let error = publish(&f.pool, &frozen, &proof, &[], || {
        calls.set(calls.get() + 1);
        if calls.get() == 2 {
            Err(state::refuse("r143-late-rollback"))
        } else {
            Ok(())
        }
    })
    .await
    .unwrap_err();
    assert!(error.to_string().contains("r143-late-rollback"), "{error}");
    assert_eq!(calls.get(), 2);
    assert_eq!(pool_snapshot(&f).await, baseline);
    assert!(
        !confirmed(&f.root.path().join("state.db"), &frozen, &proof)
            .await
            .unwrap()
    );
    publish(&f.pool, &frozen, &proof, &[], || Ok(()))
        .await
        .unwrap();
    assert!(
        confirmed(&f.root.path().join("state.db"), &frozen, &proof)
            .await
            .unwrap()
    );
    let context = crate::storage::recovery_eligibility::readback_nonadmin(&f.pool, true)
        .await
        .unwrap();
    let scope = RecoveryScope::new(context, EffectDomain::Local, None);
    let baseline = pool_snapshot(&f).await;
    let began = std::time::Instant::now();
    let reader = async {
        let (tx, set) = writer::begin_contained_read(&f.pool, Some(&scope))
            .await
            .unwrap();
        assert!(set.unwrap().task(TASK));
        let elapsed = began.elapsed();
        // Simulate a health consumer still reading its stable snapshot.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        tx.rollback().await.unwrap();
        elapsed
    };
    let competitor = async {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        let queued = std::time::Instant::now();
        let tx = writer::begin(&f.pool, Some(&scope)).await.unwrap();
        let elapsed = queued.elapsed();
        tx.rollback().await.unwrap();
        elapsed
    };
    use tracing::instrument::WithSubscriber;
    let capture = crate::test_diagnostics::Capture::default();
    let (read, wait) = async { tokio::join!(reader, competitor) }
        .with_subscriber(capture.subscriber())
        .await;
    eprintln!("{}", capture.output());
    assert!(
        wait < read,
        "writer must progress while history is authenticated: {wait:?} vs {read:?}"
    );
    eprintln!(
        "R143_START8 history_revisions=1026 containment_us={} competing_writer_us={}",
        read.as_micros(),
        wait.as_micros()
    );
    for _ in 0..2 {
        let mut tx = f.pool.begin().await.unwrap();
        assert!(state::read(&mut tx).await.unwrap().is_none());
        let after = history::read_contained(&mut tx, "owner", &scope.context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.attempt.identity, id);
        assert_eq!(after.attempt.disposition_state, "outcome_unknown");
        tx.rollback().await.unwrap();
        assert_reads(&f, Some(scope.clone()), true, true).await;
        assert_reads(&f, None, true, false).await;
        assert!(
            confirmed(&f.root.path().join("state.db"), &frozen, &proof)
                .await
                .unwrap()
        );
        assert_eq!(pool_snapshot(&f).await, baseline);
    }
    // A single historical revision's digest drift must still block all readers.
    sqlx::query("UPDATE runtime_owner_evidence SET child_snapshot='tampered' WHERE instance_token='owner' AND evidence_revision=512")
        .execute(&f.pool).await.unwrap();
    let corrupted = pool_snapshot(&f).await;
    let mut tx = f.pool.begin().await.unwrap();
    assert!(state::read(&mut tx).await.is_err());
    tx.rollback().await.unwrap();
    assert!(!matches!(
        confirmed(&f.root.path().join("state.db"), &frozen, &proof).await,
        Ok(true)
    ));
    assert_errors(&f, scope).await;
    assert_eq!(pool_snapshot(&f).await, corrupted);
    cleanup(f,"R143 1026 revisions: State/history/publish/confirmed/admission/runtime, late rollback, repeated reads and old-revision tamper refusal").await;
}

#[path = "post_ack_read_progress_tests.rs"]
mod read_progress;
