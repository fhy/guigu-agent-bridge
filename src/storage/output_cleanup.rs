use super::{
    output_spool::{OutputSegment, OutputSpoolStore, OutputStoreError, decode_segment},
    recovery_eligibility::writer,
};

// Authorization and transaction ownership remain with each caller.
pub(super) async fn abandon_rows(
    c: &mut sqlx::SqliteConnection, set_id: &str, now: &str,
) -> Result<Vec<OutputSegment>, OutputStoreError> {
    let rows = sqlx::query("SELECT set_id,segment_index,byte_start,byte_end,content_hash,relative_name,stable_txn_id,reservation_owner,state,revision FROM acp_output_segments WHERE set_id=? AND state IN ('reserved','landed') ORDER BY segment_index")
        .bind(set_id).fetch_all(&mut *c).await?;
    let segments = rows.into_iter().map(decode_segment).collect::<Result<Vec<_>, _>>()?;
    let bytes: i64 = sqlx::query_scalar("SELECT COALESCE(SUM(byte_length),0) FROM acp_output_segments WHERE set_id=? AND state IN ('reserved','landed')")
        .bind(set_id).fetch_one(&mut *c).await?;
    let changed = sqlx::query("UPDATE acp_output_sets SET state='abandoned',total_bytes=?,total_hash='',segment_count=?,updated_at=? WHERE set_id=? AND state IN ('assembling','prepared')")
        .bind(bytes).bind(segments.len() as i64).bind(now).bind(set_id).execute(c).await?;
    if changed.rows_affected() != 1 { return Err(OutputStoreError::Conflict); }
    Ok(segments)
}

pub(super) async fn abandon_quota(
    c: &mut sqlx::SqliteConnection, set_id: &str,
) -> Result<(), OutputStoreError> {
    let reserved: i64 = sqlx::query_scalar("SELECT COALESCE(SUM(byte_length),0) FROM acp_output_segments WHERE set_id=? AND state='reserved'").bind(set_id).fetch_one(&mut *c).await?;
    let landed: i64 = sqlx::query_scalar("SELECT COALESCE(SUM(byte_length),0) FROM acp_output_segments WHERE set_id=? AND state='landed'").bind(set_id).fetch_one(&mut *c).await?;
    let quota = sqlx::query("UPDATE acp_output_quota SET reserved_bytes=reserved_bytes-?,landed_bytes=landed_bytes-?,revision=revision+1 WHERE singleton=1 AND reserved_bytes>=? AND landed_bytes>=?")
        .bind(reserved).bind(landed).bind(reserved).bind(landed).execute(c).await?;
    if quota.rows_affected() != 1 { return Err(OutputStoreError::Conflict); }
    Ok(())
}

pub(super) async fn abandon_segment(
    c: &mut sqlx::SqliteConnection, set_id: &str, index: i64, now: &str,
) -> Result<(), OutputStoreError> {
    let changed = sqlx::query("UPDATE acp_output_segments SET state='cleaned',revision=revision+1,updated_at=? WHERE set_id=? AND segment_index=? AND state IN ('reserved','landed')")
        .bind(now).bind(set_id).bind(index).execute(c).await?;
    if changed.rows_affected() != 1 { return Err(OutputStoreError::Conflict); }
    Ok(())
}

impl OutputSpoolStore {
    pub(crate) async fn abandon(
        &self,
        set_id: &str,
        now: &str,
    ) -> Result<Vec<OutputSegment>, OutputStoreError> {
        let mut tx = self.transaction().await?;
        let set_change = self
            .prepare_row(&mut tx, "acp_output_sets", set_id, None)
            .await?;
        let segment_changes = self.prepare_segments(&mut tx, set_id).await?;
        let segments = abandon_rows(&mut tx, set_id, now).await?;
        self.finish_segments(&mut tx, segment_changes).await?;
        self.finish_row(&mut tx, set_change).await?;
        tx.commit().await?;
        Ok(segments)
    }

    pub(crate) async fn abandoned_sets(&self) -> Result<Vec<String>, OutputStoreError> {
        Ok(sqlx::query_scalar("SELECT set_id FROM acp_output_sets WHERE state='abandoned' AND EXISTS(SELECT 1 FROM acp_output_segments WHERE acp_output_segments.set_id=acp_output_sets.set_id AND state IN ('reserved','landed')) ORDER BY created_at")
            .fetch_all(&self.pool).await?)
    }

    pub(crate) async fn cleanup_is_local(&self, set_id: &str) -> Result<bool, OutputStoreError> {
        if self.recovery.is_none() {
            return Ok(true);
        }
        let identity = super::output_recovery::identity("acp_output_sets", set_id, None)?;
        let matrix: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM offline_recovery_rows WHERE table_name=? AND canonical_pk=? AND matrix_operation_id IS NOT NULL)")
            .bind(identity.table).bind(identity.key).fetch_one(&self.pool).await?;
        Ok(!matrix)
    }

    pub(crate) async fn abandoned_segments(
        &self,
        set_id: &str,
    ) -> Result<Vec<OutputSegment>, OutputStoreError> {
        sqlx::query("SELECT set_id,segment_index,byte_start,byte_end,content_hash,relative_name,stable_txn_id,reservation_owner,state,revision FROM acp_output_segments WHERE set_id=? AND state IN ('reserved','landed') ORDER BY segment_index")
            .bind(set_id).fetch_all(&self.pool).await?.into_iter().map(decode_segment).collect()
    }

    pub(crate) async fn finish_abandon(
        &self,
        set_id: &str,
        now: &str,
    ) -> Result<(), OutputStoreError> {
        let mut tx = self.transaction().await?;
        let set_change = self
            .prepare_row(&mut tx, "acp_output_sets", set_id, None)
            .await?;
        let segment_changes = self.prepare_segments(&mut tx, set_id).await?;
        abandon_quota(&mut tx, set_id).await?;
        let indices: Vec<i64> = sqlx::query_scalar("SELECT segment_index FROM acp_output_segments WHERE set_id=? AND state IN ('reserved','landed') ORDER BY segment_index")
            .bind(set_id).fetch_all(&mut *tx).await?;
        for index in indices {
            abandon_segment(&mut tx, set_id, index, now).await?;
        }
        self.finish_segments(&mut tx, segment_changes).await?;
        self.finish_row(&mut tx, set_change).await?;
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn cleanup_sets(&self) -> Result<Vec<String>, OutputStoreError> {
        Ok(sqlx::query_scalar("SELECT set_id FROM acp_output_sets WHERE state IN ('delivered','cleaning') ORDER BY created_at")
            .fetch_all(&self.pool).await?)
    }

    pub(crate) async fn begin_cleanup(
        &self,
        set_id: &str,
        now: &str,
    ) -> Result<Vec<OutputSegment>, OutputStoreError> {
        let mut tx = self.transaction().await?;
        let set_change = self
            .prepare_row(&mut tx, "acp_output_sets", set_id, None)
            .await?;
        self.prepare_segments(&mut tx, set_id).await?;
        let changed=sqlx::query("UPDATE acp_output_sets SET state='cleaning',claim_revision=claim_revision+1,updated_at=? WHERE set_id=? AND state IN ('delivered','cleaning')")
            .bind(now).bind(set_id).execute(&mut *tx).await?;
        if changed.rows_affected() != 1 {
            tx.rollback().await?;
            return Err(OutputStoreError::Conflict);
        }
        let rows=sqlx::query("SELECT set_id,segment_index,byte_start,byte_end,content_hash,relative_name,stable_txn_id,reservation_owner,state,revision FROM acp_output_segments WHERE set_id=? AND state='landed' ORDER BY segment_index")
            .bind(set_id).fetch_all(&mut *tx).await?;
        let result = rows
            .into_iter()
            .map(decode_segment)
            .collect::<Result<Vec<_>, _>>()?;
        self.finish_row(&mut tx, set_change).await?;
        tx.commit().await?;
        Ok(result)
    }

    pub(crate) async fn finish_cleanup(
        &self,
        set_id: &str,
        now: &str,
    ) -> Result<(), OutputStoreError> {
        let mut tx = self.transaction().await?;
        let set_change = self
            .prepare_row(&mut tx, "acp_output_sets", set_id, None)
            .await?;
        let segment_changes = self.prepare_segments(&mut tx, set_id).await?;
        let bytes: i64=sqlx::query_scalar("SELECT COALESCE(SUM(byte_length),0) FROM acp_output_segments WHERE set_id=? AND state='landed'").bind(set_id).fetch_one(&mut *tx).await?;
        if let Err(e) = sqlx::query("UPDATE acp_output_segments SET state='cleaned',revision=revision+1,updated_at=? WHERE set_id=? AND state='landed'").bind(now).bind(set_id).execute(&mut *tx).await {
            return Self::deferred_or_fatal(tx, e).await;
        }
        let quota=match sqlx::query("UPDATE acp_output_quota SET landed_bytes=landed_bytes-?,revision=revision+1 WHERE singleton=1 AND landed_bytes>=?").bind(bytes).bind(bytes).execute(&mut *tx).await {
            Ok(q) => q,
            Err(e) => return Self::deferred_or_fatal(tx, e).await,
        };
        if quota.rows_affected() != 1 {
            tx.rollback().await?;
            return Err(OutputStoreError::Conflict);
        }
        self.finish_segments(&mut tx, segment_changes).await?;
        let set=match sqlx::query("UPDATE acp_output_sets SET state='cleaned',claim_owner=NULL,updated_at=? WHERE set_id=? AND state='cleaning'").bind(now).bind(set_id).execute(&mut *tx).await {
            Ok(s) => s,
            Err(e) => return Self::deferred_or_fatal(tx, e).await,
        };
        if set.rows_affected() != 1 {
            return Err(OutputStoreError::Conflict);
        }
        self.finish_row(&mut tx, set_change).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn deferred_or_fatal(
        tx: writer::ScopedTransaction<'_>,
        error: sqlx::Error,
    ) -> Result<(), OutputStoreError> {
        match tx.rollback().await {
            Ok(()) => Err(OutputStoreError::CleanupDeferred),
            Err(_) => Err(OutputStoreError::Sql(error)),
        }
    }
}
