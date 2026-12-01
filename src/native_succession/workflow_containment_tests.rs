//! Controls use the same real producer/fault fixture as application acceptance.
use super::fixture::all_rows as rows;
use super::*;
use crate::native_succession::{self as native, post_ack, process, state};
use crate::storage::recovery_eligibility::{
    EffectDomain, EligibilityContext, RecoveryScope, writer::succession,
};
use std::cell::Cell;

async fn frozen(
    pool: &sqlx::SqlitePool,
    root: &Path,
    server: &str,
) -> (state::State, process::Exclusion) {
    let mut tx = pool.begin().await.unwrap();
    let expected = state::read(&mut tx).await.unwrap().unwrap();
    tx.rollback().await.unwrap();
    let config = workflow_config(root, server);
    let mut proof = process::capture(&expected.owner, &config, &root.join("bridge.toml")).unwrap();
    proof
        .bind_post_ack(&expected.post_ack.as_ref().unwrap().attempt.identity)
        .unwrap();
    (expected, proof)
}

fn context(s: &state::State, revision: i64) -> EligibilityContext {
    EligibilityContext::NonAdmin {
        generation: s.native_generation.clone(),
        revision,
        matrix_enabled: true,
        matrix_operation: Some(s.operation.clone()),
    }
}

async fn database(pool: &sqlx::SqlitePool) -> Vec<String> {
    let mut tx = pool.begin().await.unwrap();
    let result = rows(&mut tx).await;
    tx.rollback().await.unwrap();
    result
}
async fn cleanup(f: Fixture, pool: sqlx::SqlitePool, server: MockServer) {
    pool.close().await;
    drop(pool);
    drop(server);
    let root = f.root.path().to_owned();
    drop(f);
    assert!(!root.exists());
    eprintln!("C1 control cleanup: child exited, pool/listener closed, root removed");
}

#[tokio::test]
async fn r141_g17qc1_association_images() {
    for (unknown, after_commit, post_unknown) in [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (false, false, true),
    ] {
        let (f, server, _stream) =
            Box::pin(fault_fixture_ack(unknown, after_commit, post_unknown)).await;
        let pool = crate::storage::connect(f.root.path().join("state.db"))
            .await
            .unwrap();
        let (s, _) = frozen(&pool, f.root.path(), &server.uri()).await;
        let inputs = s.post_ack.as_ref().unwrap();
        let a = inputs.workflow.as_ref().unwrap();
        assert_eq!(a.acknowledged_at.is_none(), unknown);
        assert_eq!(a.disposition_session.is_none(), unknown);
        assert!(a.fingerprint.is_none());
        assert_eq!(
            a.binding.text("state").unwrap().as_deref(),
            Some(if unknown || post_unknown {
                "unknown"
            } else {
                "bound"
            })
        );
        eprintln!(
            "C1 real ACK image: missing_ack={unknown} post_commit_loss={after_commit} post_unknown={post_unknown} revision={}",
            a.binding.integer("binding_revision").unwrap()
        );
        let mut c = pool.acquire().await.unwrap();
        let before = rows(&mut c).await;
        let files = spool_files(f.root.path());
        assert_eq!(
            post_ack::inputs::read_inputs(&mut c, &s.owner, &inputs.attempt.identity.delivery_id)
                .await
                .unwrap(),
            *inputs
        );
        assert_eq!(rows(&mut c).await, before);
        for sql in [
            "UPDATE deliveries SET acknowledged_at='mixed-ack' WHERE task_id='018f0000-0000-7000-8000-000000000001'",
            "UPDATE delivery_dispositions SET session_id='foreign-session'",
            "UPDATE session_owner_bindings SET binding_revision=binding_revision+1",
            "DELETE FROM session_owner_bindings",
        ] {
            sqlx::query("SAVEPOINT bad").execute(&mut *c).await.unwrap();
            sqlx::query(sql).execute(&mut *c).await.unwrap();
            let bad = rows(&mut c).await;
            assert!(
                post_ack::inputs::read_inputs(
                    &mut c,
                    &s.owner,
                    &inputs.attempt.identity.delivery_id
                )
                .await
                .is_err(),
                "{sql}"
            );
            assert_eq!(rows(&mut c).await, bad);
            sqlx::query("ROLLBACK TO bad")
                .execute(&mut *c)
                .await
                .unwrap();
            sqlx::query("RELEASE bad").execute(&mut *c).await.unwrap();
        }
        assert_eq!(rows(&mut c).await, before);
        assert_eq!(spool_files(f.root.path()), files);
        drop(c);
        cleanup(f, pool, server).await;
    }
}

#[tokio::test]
async fn r141_g17qc1_authority_refusals() {
    let (f, server, _stream) = Box::pin(fault_fixture(true)).await;
    let pool = crate::storage::connect(f.root.path().join("state.db"))
        .await
        .unwrap();
    let (s, proof) = frozen(&pool, f.root.path(), &server.uri()).await;
    let before = database(&pool).await;
    let files = spool_files(f.root.path());
    for n in 0..5 {
        let mut bad = proof.clone();
        match n {
            0 => bad.owner.token.push_str("foreign"),
            1 => bad
                .post_ack
                .as_mut()
                .unwrap()
                .lease_owner
                .push_str("foreign"),
            2 => bad.post_ack.as_mut().unwrap().lease_fence += 1,
            3 => bad.post_ack.as_mut().unwrap().child_starttime += 1,
            _ => bad.boot = None,
        }
        let calls = Cell::new(0);
        assert!(
            succession::publish(&pool, &s, &bad, &[], || {
                calls.set(calls.get() + 1);
                Ok(())
            })
            .await
            .is_err()
        );
        assert_eq!(calls.get(), 0);
        assert_eq!(database(&pool).await, before);
        assert_eq!(spool_files(f.root.path()), files);
    }
    let mut c = pool.acquire().await.unwrap();
    for sql in [
        "UPDATE agent_work_queue SET runtime_owner='foreign'",
        "UPDATE agent_work_queue SET owner_fence=owner_fence+1",
        "UPDATE session_owner_bindings SET runtime_generation=runtime_generation+1",
        "UPDATE session_owner_bindings SET boot_id='foreign'",
        "UPDATE offline_recovery_rows SET original_digest='drift' WHERE table_name='agent_work_queue'",
        "UPDATE agent_work_queue SET state='claimed'",
    ] {
        sqlx::query("SAVEPOINT bad").execute(&mut *c).await.unwrap();
        sqlx::query(sql).execute(&mut *c).await.unwrap();
        let bad = rows(&mut c).await;
        assert!(state::read(&mut c).await.is_err(), "{sql}");
        assert_eq!(rows(&mut c).await, bad);
        sqlx::query("ROLLBACK TO bad")
            .execute(&mut *c)
            .await
            .unwrap();
        sqlx::query("RELEASE bad").execute(&mut *c).await.unwrap();
    }
    drop(c);
    assert_eq!(database(&pool).await, before);
    cleanup(f, pool, server).await;
}

#[tokio::test]
async fn r141_g17qc1_atomic_publication() {
    let (f, server, _stream) = Box::pin(fault_fixture(true)).await;
    let pool = crate::storage::connect(f.root.path().join("state.db"))
        .await
        .unwrap();
    let (s, proof) = frozen(&pool, f.root.path(), &server.uri()).await;
    let before = database(&pool).await;
    sqlx::query("CREATE TRIGGER c1_publication_tail BEFORE UPDATE OF revision ON runtime_eligibility_context BEGIN SELECT RAISE(ABORT,'c1-publication-tail'); END").execute(&pool).await.unwrap();
    let error = succession::publish(&pool, &s, &proof, &[], || Ok(()))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("c1-publication-tail"), "{error}");
    sqlx::query("DROP TRIGGER c1_publication_tail")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(database(&pool).await, before);
    assert!(
        !succession::confirmed(&f.root.path().join("state.db"), &s, &proof)
            .await
            .unwrap()
    );
    let calls = Cell::new(0);
    assert!(
        succession::publish(&pool, &s, &proof, &[], || {
            calls.set(calls.get() + 1);
            if calls.get() == 2 {
                Err(state::refuse("c1-final-callback"))
            } else {
                Ok(())
            }
        })
        .await
        .is_err()
    );
    assert_eq!(calls.get(), 2);
    assert_eq!(database(&pool).await, before);
    succession::publish(&pool, &s, &proof, &[], || Ok(()))
        .await
        .unwrap();
    let committed = database(&pool).await;
    for _ in 0..2 {
        assert!(
            succession::confirmed(&f.root.path().join("state.db"), &s, &proof)
                .await
                .unwrap()
        );
        assert_eq!(database(&pool).await, committed);
    }
    assert!(
        succession::publish(&pool, &s, &proof, &[], || Ok(()))
            .await
            .is_err()
    );
    assert_eq!(database(&pool).await, committed);
    eprintln!(
        "C1 publication: SQL-tail/callback rolled back; independent confirmation establishes ignored commit result; repeat zero writes"
    );
    cleanup(f, pool, server).await;
}

#[tokio::test]
async fn r141_g17qc1_output_resume() {
    let (f, server, _stream) = Box::pin(fault_fixture_ack(false, false, true)).await;
    let pool = crate::storage::connect(f.root.path().join("state.db"))
        .await
        .unwrap();
    let (s, proof) = frozen(&pool, f.root.path(), &server.uri()).await;
    let (store, spool) = output_spool(&pool, &s, f.root.path());
    let set: String = sqlx::query_scalar("SELECT set_id FROM acp_output_sets WHERE task_id=?")
        .bind(ORIGINAL)
        .fetch_one(&pool)
        .await
        .unwrap();
    let before = database(&pool).await;
    let files = spool_files(f.root.path());
    assert!(!files.is_empty());
    assert!(
        store
            .native_abandon(&s, &proof, &set, || Err(state::refuse("c1-before-abandon")))
            .await
            .is_err()
    );
    assert_eq!(database(&pool).await, before);
    assert_eq!(spool_files(f.root.path()), files);
    let abandoned = store
        .native_abandon(&s, &proof, &set, || Ok(()))
        .await
        .unwrap();
    assert_eq!(abandoned.state, "abandoned");
    assert_eq!(spool_files(f.root.path()), files);
    let after = database(&pool).await;
    assert_eq!(
        store
            .native_abandon(&s, &proof, &set, || Ok(()))
            .await
            .unwrap(),
        abandoned
    );
    assert_eq!(database(&pool).await, after);
    spool.cleanup_files(&set, &abandoned.segments).unwrap();
    assert!(spool_files(f.root.path()).is_empty());
    let calls = Cell::new(0);
    assert!(
        store
            .native_finish_abandon(&s, &proof, &set, || {
                calls.set(calls.get() + 1);
                if calls.get() >= 2 {
                    Err(state::refuse("c1-cleanup-tail"))
                } else {
                    Ok(())
                }
            })
            .await
            .is_err()
    );
    assert_eq!(database(&pool).await, after);
    Box::pin(spool.recover_native(&s, &proof, || Ok(())))
        .await
        .unwrap();
    let finished = database(&pool).await;
    Box::pin(spool.recover_native(&s, &proof, || Ok(())))
        .await
        .unwrap();
    assert_eq!(database(&pool).await, finished);
    assert!(spool_files(f.root.path()).is_empty());
    assert_eq!(prompt_count(f.root.path()), 1);
    let states: Vec<String> = sqlx::query_scalar("SELECT state FROM acp_output_segments")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert!(states.iter().all(|v| v == "cleaned"));
    drop(spool);
    drop(store);
    cleanup(f, pool, server).await;
}

#[tokio::test]
async fn r141_g17qc1_successor_history() {
    let (f, server, _stream) = Box::pin(fault_fixture(true)).await;
    let pool = crate::storage::connect(f.root.path().join("state.db"))
        .await
        .unwrap();
    let (s, proof) = frozen(&pool, f.root.path(), &server.uri()).await;
    succession::publish(&pool, &s, &proof, &[], || Ok(()))
        .await
        .unwrap();
    let ctx = context(&s, s.revision + 1);
    let scope = RecoveryScope::new(ctx.clone(), EffectDomain::Local, None);
    let resource = &s.post_ack.as_ref().unwrap().attempt.identity.resource_key;
    let before = database(&pool).await;
    let mut c = pool.acquire().await.unwrap();
    for _ in 0..2 {
        assert!(state::read(&mut c).await.unwrap().is_none());
        let contained = native::contained::read(&mut c, &ctx).await.unwrap();
        assert!(contained.task(ORIGINAL));
        crate::storage::session_binding_history::released_slot(&mut c, Some(&scope), resource)
            .await
            .unwrap();
    }
    assert_eq!(rows(&mut c).await, before);
    for sql in [
        "UPDATE execution_leases SET fence=fence+1",
        "UPDATE execution_leases SET owner_token='foreign'",
        "UPDATE agent_work_queue SET revision=revision+1",
        "UPDATE session_owner_bindings SET state='reaped',binding_revision=binding_revision+1",
    ] {
        sqlx::query("SAVEPOINT bad").execute(&mut *c).await.unwrap();
        sqlx::query(sql).execute(&mut *c).await.unwrap();
        let bad = rows(&mut c).await;
        assert!(
            crate::storage::session_binding_history::released_slot(&mut c, Some(&scope), resource)
                .await
                .is_err(),
            "{sql}"
        );
        assert_eq!(rows(&mut c).await, bad);
        sqlx::query("ROLLBACK TO bad")
            .execute(&mut *c)
            .await
            .unwrap();
        sqlx::query("RELEASE bad").execute(&mut *c).await.unwrap();
    }
    drop(c);
    old_owner_refusals(&pool, &scope, &s).await;
    cleanup(f, pool, server).await;
}

fn output_spool(
    pool: &sqlx::SqlitePool,
    s: &state::State,
    root: &Path,
) -> (
    crate::storage::OutputSpoolStore,
    crate::acp::output::DurableOutputSpool,
) {
    let policy =
        crate::acp::output_policy::DurableOutputPolicy::derive(&root.join("state.db"), 4096)
            .unwrap();
    let store = crate::storage::OutputSpoolStore::new_scoped(
        pool.clone(),
        policy.process_quota_bytes,
        Some(RecoveryScope::new(
            context(s, s.revision),
            EffectDomain::Local,
            None,
        )),
    )
    .unwrap();
    let spool = crate::acp::output::DurableOutputSpool::new(policy, store.clone());
    (store, spool)
}
