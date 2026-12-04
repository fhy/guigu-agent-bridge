use super::*;

#[tokio::test]
async fn r143_start8_read_snapshot_revision_and_rollback() {
    let (f, _, scope) = committed(true).await;
    {
        let (mut read, contained) = writer::begin_contained_read(&f.pool, Some(&scope))
            .await
            .unwrap();
        assert!(contained.unwrap().task(TASK));
        let old: i64 = sqlx::query_scalar("SELECT revision FROM runtime_eligibility_context")
            .fetch_one(&mut *read)
            .await
            .unwrap();
        let queued_read = writer::begin_contained_read(&f.pool, Some(&scope));
        tokio::pin!(queued_read);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), &mut queued_read)
                .await
                .is_err()
        );
        let mut write = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            writer::begin(&f.pool, Some(&scope)),
        )
        .await
        .unwrap()
        .unwrap();
        let mutation = writer::prepare_control(&mut write, Some(&scope))
            .await
            .unwrap();
        writer::complete_control(&mut write, Some(&scope), mutation)
            .await
            .unwrap();
        write.commit().await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT revision FROM runtime_eligibility_context")
                .fetch_one(&mut *read)
                .await
                .unwrap(),
            old
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT revision FROM runtime_eligibility_context")
                .fetch_one(&f.pool)
                .await
                .unwrap(),
            old + 1
        );
        // A stale read cannot be promoted to a writer after a competing commit.
        assert!(
            sqlx::query("UPDATE runtime_eligibility_context SET revision=revision+1")
                .execute(&mut *read)
                .await
                .is_err()
        );
        read.rollback().await.unwrap();
        let (mut next_read, next_set) = queued_read.await.unwrap();
        assert!(next_set.unwrap().task(TASK));
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT revision FROM runtime_eligibility_context")
                .fetch_one(&mut *next_read)
                .await
                .unwrap(),
            old + 1
        );
        next_read.rollback().await.unwrap();
    }
    assert_reads(&f, Some(scope.clone()), true, true).await;
    let mut tx = writer::begin(&f.pool, Some(&scope)).await.unwrap();
    let mutation = writer::prepare_control(&mut tx, Some(&scope))
        .await
        .unwrap();
    writer::complete_control(&mut tx, Some(&scope), mutation)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert_reads(&f, Some(scope.clone()), true, true).await;
    {
        let (prepared, reached) = tokio::sync::oneshot::channel();
        let staged = async {
            let mut tx = writer::begin(&f.pool, Some(&scope)).await.unwrap();
            let mutation = writer::prepare_control(&mut tx, Some(&scope))
                .await
                .unwrap();
            writer::complete_control(&mut tx, Some(&scope), mutation)
                .await
                .unwrap();
            prepared.send(()).unwrap();
            std::future::pending::<()>().await;
            tx.commit().await.unwrap();
        };
        tokio::pin!(staged);
        tokio::select! {
            _ = &mut staged => panic!("transaction must remain pending"),
            result = tokio::time::timeout(std::time::Duration::from_secs(5), reached) => { result.unwrap().unwrap(); }
        }
    } // Drop the exact pending future only after its mutation is staged.
    // Acquiring a fresh writer waits for SQLx's owned rollback to resolve; the
    // staged context revision must not escape a cancelled transaction.
    writer::begin(&f.pool, Some(&scope))
        .await
        .unwrap()
        .rollback()
        .await
        .unwrap();
    assert_reads(&f, Some(scope.clone()), true, true).await;
    corrupt_and_restore(&f, &scope).await;
    cleanup(f, "R143_START8 pinned read snapshot/revision, concurrent write, snapshot promotion refusal, explicit rollback and tamper refusal").await;
}
