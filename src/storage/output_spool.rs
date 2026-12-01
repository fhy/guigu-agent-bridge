use crate::acp::output::NativeOutput;
use sqlx::{Row, SqlitePool};
use thiserror::Error;

#[derive(Debug, Error)]
pub(crate) enum OutputStoreError {
    #[error("durable output storage failed")]
    Sql(#[from] sqlx::Error),
    #[error("durable output quota exhausted")]
    Quota,
    #[error("durable output compare-and-swap failed")]
    Conflict,
    #[error("durable output row is malformed")]
    Malformed,
    #[error("durable output cleanup deferred after successful ACK")]
    CleanupDeferred,
}
#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OutputSetInput<'a> {
    pub set_id: &'a str,
    pub task_id: &'a str,
    pub attempt: i64,
    pub turn: i64,
    pub runtime_fence: &'a str,
    pub room_id: &'a str,
    pub thread_root: Option<&'a str>,
    pub reply_event_id: Option<&'a str>,
    pub now: &'a str,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OutputSegment {
    pub set_id: String,
    pub index: i64,
    pub byte_start: i64,
    pub byte_end: i64,
    pub content_hash: String,
    pub relative_name: String,
    pub reservation_owner: String,
    pub state: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeliveryPart {
    pub(crate) index: i64,
    pub(crate) spool_index: i64,
    pub(crate) byte_start: i64,
    pub(crate) byte_end: i64,
    pub(crate) content_hash: String,
    pub(crate) stable_txn_id: String,
}

pub(crate) struct PendingDelivery {
    pub(crate) part: DeliveryPart,
    pub(crate) spool: OutputSegment,
    pub(crate) total_bytes: i64,
    pub(crate) total_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ClaimedOutputSet {
    pub set_id: String,
    pub room_id: String,
    pub thread_root: Option<String>,
    pub reply_event_id: Option<String>,
    pub acknowledged_cursor: i64,
    pub segment_count: i64,
    pub claim_owner: String,
    pub claim_revision: i64,
    pub attempt_count: i64,
}

pub(crate) struct AssemblingOutput {
    pub(crate) set_id: String,
    pub(crate) state: String,
    pub(crate) payload: String,
    pub(crate) created_at: String,
}

impl OutputSpoolStore {
    pub(crate) async fn native_outputs(
        &self,
        expected: &crate::native_succession::state::State,
    ) -> Result<Vec<NativeOutput>, OutputStoreError> {
        use super::recovery_eligibility::{EffectDomain, EligibilityContext, bootstrap};
        let mut tx = self.transaction().await?;
        if crate::native_succession::state::read(&mut tx)
            .await?
            .as_ref()
            != Some(expected)
        {
            return Err(OutputStoreError::Conflict);
        }
        let inputs = expected
            .post_ack
            .as_ref()
            .ok_or(OutputStoreError::Malformed)?;
        let context = EligibilityContext::NonAdmin {
            generation: expected.native_generation.clone(),
            revision: expected.revision,
            matrix_enabled: true,
            matrix_operation: Some(expected.operation.clone()),
        };
        bootstrap::readback::inventory(&mut tx, &context).await?;
        super::recovery_eligibility::require_lineage(
            &mut tx,
            &context,
            EffectDomain::Matrix,
            &super::recovery_eligibility::writer::text_identity(
                "delivery_dispositions",
                &inputs.attempt.identity.delivery_id,
            )?,
        )
        .await?;
        let ids: Vec<String> = sqlx::query_scalar("SELECT set_id FROM acp_output_sets WHERE task_id=? AND state NOT IN ('delivered','cleaned') ORDER BY set_id")
            .bind(&inputs.attempt.identity.task_id).fetch_all(&mut *tx).await?;
        let mut result = Vec::new();
        for id in ids {
            result
                .push(Box::pin(authenticated_native_output(&mut tx, &context, inputs, &id)).await?);
        }
        tx.rollback().await?;
        Ok(result)
    }
}

#[derive(Clone)]
pub(crate) struct OutputSpoolStore {
    pub(super) pool: SqlitePool,
    pub(super) quota_limit: i64,
    pub(super) recovery: Option<super::recovery_eligibility::RecoveryScope>,
}

impl OutputSpoolStore {
    #[cfg(test)]
    pub(crate) fn new(pool: SqlitePool, quota_limit: u64) -> Result<Self, OutputStoreError> {
        Self::new_scoped(pool, quota_limit, None)
    }

    pub(crate) fn new_scoped(
        pool: SqlitePool,
        quota_limit: u64,
        recovery: Option<super::recovery_eligibility::RecoveryScope>,
    ) -> Result<Self, OutputStoreError> {
        let quota_limit = i64::try_from(quota_limit).map_err(|_| OutputStoreError::Malformed)?;
        Ok(Self {
            pool,
            quota_limit,
            recovery,
        })
    }

    pub(crate) async fn assembling_outputs(
        &self,
    ) -> Result<Vec<AssemblingOutput>, OutputStoreError> {
        let rows=sqlx::query("SELECT s.set_id,s.state,e.payload,s.created_at FROM acp_output_sets s JOIN task_events e ON e.task_id=s.task_id WHERE s.state IN ('assembling','prepared') AND e.seq=(SELECT MAX(e2.seq) FROM task_events e2 WHERE e2.task_id=s.task_id) ORDER BY s.created_at")
            .fetch_all(&self.pool).await?;
        rows.into_iter()
            .map(|row| {
                Ok(AssemblingOutput {
                    set_id: row.try_get("set_id")?,
                    state: row.try_get("state")?,
                    payload: row.try_get("payload")?,
                    created_at: row.try_get("created_at")?,
                })
            })
            .collect()
    }

    pub(crate) async fn segment(
        &self,
        set_id: &str,
        index: i64,
    ) -> Result<Option<OutputSegment>, OutputStoreError> {
        let row=sqlx::query("SELECT set_id,segment_index,byte_start,byte_end,content_hash,relative_name,stable_txn_id,reservation_owner,state,revision FROM acp_output_segments WHERE set_id=? AND segment_index=?")
            .bind(set_id).bind(index).fetch_optional(&self.pool).await?;
        row.map(decode_segment).transpose()
    }

    pub(crate) async fn release_reserved(
        &self,
        set_id: &str,
        index: i64,
        owner: &str,
    ) -> Result<(), OutputStoreError> {
        let mut tx = self.transaction().await?;
        self.prepare_row(&mut tx, "acp_output_sets", set_id, None)
            .await?;
        let segment_change = self
            .prepare_row(&mut tx, "acp_output_segments", set_id, Some(index))
            .await?;
        let statement = if self.recovery.is_some() {
            "UPDATE acp_output_segments SET state='cleaned',revision=revision+1 WHERE set_id=? AND segment_index=? AND state='reserved' AND reservation_owner=? RETURNING byte_length"
        } else {
            "DELETE FROM acp_output_segments WHERE set_id=? AND segment_index=? AND state='reserved' AND reservation_owner=? RETURNING byte_length"
        };
        let row = sqlx::query(statement)
            .bind(set_id)
            .bind(index)
            .bind(owner)
            .fetch_optional(&mut *tx)
            .await?;
        let Some(row) = row else {
            tx.rollback().await?;
            return Err(OutputStoreError::Conflict);
        };
        let bytes: i64 = row.try_get("byte_length")?;
        let changed=sqlx::query("UPDATE acp_output_quota SET reserved_bytes=reserved_bytes-?,revision=revision+1 WHERE singleton=1 AND reserved_bytes>=?")
            .bind(bytes).bind(bytes).execute(&mut *tx).await?;
        if changed.rows_affected() != 1 {
            tx.rollback().await?;
            return Err(OutputStoreError::Conflict);
        }
        self.finish_row(&mut tx, segment_change).await?;
        tx.commit().await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn reserve_segment(
        &self,
        set_id: &str,
        index: i64,
        start: i64,
        bytes: i64,
        hash: &str,
        name: &str,
        owner: &str,
        now: &str,
    ) -> Result<(), OutputStoreError> {
        if bytes < 0 {
            return Err(OutputStoreError::Malformed);
        }
        let mut tx = self.transaction().await?;
        self.prepare_row(&mut tx, "acp_output_sets", set_id, None)
            .await?;
        let reused = self.prepare_reuse(&mut tx, set_id, index).await?;
        let quota=sqlx::query("UPDATE acp_output_quota SET reserved_bytes=reserved_bytes+?,revision=revision+1 WHERE singleton=1 AND reserved_bytes+landed_bytes+?<=? RETURNING revision")
            .bind(bytes).bind(bytes).bind(self.quota_limit).fetch_optional(&mut *tx).await?;
        if quota.is_none() {
            tx.rollback().await?;
            return Err(OutputStoreError::Quota);
        }
        let inserted=sqlx::query("INSERT INTO acp_output_segments(set_id,segment_index,byte_start,byte_end,byte_length,content_hash,relative_name,state,reservation_owner,created_at,updated_at) SELECT ?,?,?,?,?,?,?,'reserved',?,?,? WHERE EXISTS(SELECT 1 FROM acp_output_sets WHERE set_id=? AND state='assembling') ON CONFLICT(set_id,segment_index) DO UPDATE SET byte_start=excluded.byte_start,byte_end=excluded.byte_end,byte_length=excluded.byte_length,content_hash=excluded.content_hash,relative_name=excluded.relative_name,state='reserved',reservation_owner=excluded.reservation_owner,revision=acp_output_segments.revision+1,updated_at=excluded.updated_at WHERE acp_output_segments.state='cleaned' AND ?=1")
            .bind(set_id).bind(index).bind(start).bind(start + bytes).bind(bytes).bind(hash)
            .bind(name).bind(owner).bind(now).bind(now).bind(set_id).bind(i64::from(reused.is_some())).execute(&mut *tx).await?;
        if inserted.rows_affected() != 1 {
            tx.rollback().await?;
            return Err(OutputStoreError::Conflict);
        }
        if let Some(change) = reused {
            self.finish_row(&mut tx, Some(change)).await?;
        } else {
            self.insert_row(&mut tx, "acp_output_segments", set_id, Some(index))
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn land_segment(
        &self,
        set_id: &str,
        index: i64,
        owner: &str,
        now: &str,
    ) -> Result<(), OutputStoreError> {
        let mut tx = self.transaction().await?;
        self.prepare_row(&mut tx, "acp_output_sets", set_id, None)
            .await?;
        let change = self
            .prepare_row(&mut tx, "acp_output_segments", set_id, Some(index))
            .await?;
        let row=sqlx::query("UPDATE acp_output_segments SET state='landed',revision=revision+1,updated_at=? WHERE set_id=? AND segment_index=? AND state='reserved' AND reservation_owner=? RETURNING byte_length")
            .bind(now).bind(set_id).bind(index).bind(owner).fetch_optional(&mut *tx).await?;
        let Some(row) = row else {
            tx.rollback().await?;
            return Err(OutputStoreError::Conflict);
        };
        let bytes: i64 = row.try_get("byte_length")?;
        let changed=sqlx::query("UPDATE acp_output_quota SET reserved_bytes=reserved_bytes-?,landed_bytes=landed_bytes+?,revision=revision+1 WHERE singleton=1 AND reserved_bytes>=?")
            .bind(bytes).bind(bytes).bind(bytes).execute(&mut *tx).await?;
        if changed.rows_affected() != 1 {
            tx.rollback().await?;
            return Err(OutputStoreError::Conflict);
        }
        self.finish_row(&mut tx, change).await?;
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn seal_set(
        &self,
        set_id: &str,
        total_bytes: i64,
        total_hash: &str,
        count: i64,
        deliveries: &[DeliveryPart],
        now: &str,
    ) -> Result<(), OutputStoreError> {
        if count < 0 || usize::try_from(count).ok() != Some(deliveries.len()) {
            return Err(OutputStoreError::Malformed);
        }
        let mut tx = self.transaction().await?;
        let change = self
            .prepare_row(&mut tx, "acp_output_sets", set_id, None)
            .await?;
        self.prepare_segments(&mut tx, set_id).await?;
        validate_segments(&mut tx, set_id, total_bytes).await?;
        let mut end = 0_i64;
        for (expected, part) in deliveries.iter().enumerate() {
            if part.index != expected as i64
                || part.byte_start != end
                || part.byte_end < part.byte_start
            {
                tx.rollback().await?;
                return Err(OutputStoreError::Malformed);
            }
            let covered=sqlx::query_scalar::<_,i64>("SELECT COUNT(*) FROM acp_output_segments WHERE set_id=? AND segment_index=? AND byte_start<=? AND byte_end>=?")
                .bind(set_id).bind(part.spool_index).bind(part.byte_start).bind(part.byte_end).fetch_one(&mut *tx).await?;
            if covered != 1 {
                tx.rollback().await?;
                return Err(OutputStoreError::Malformed);
            }
            sqlx::query("INSERT INTO acp_output_delivery_segments(set_id,delivery_index,spool_index,byte_start,byte_end,content_hash,stable_txn_id) VALUES(?,?,?,?,?,?,?)")
                .bind(set_id).bind(part.index).bind(part.spool_index).bind(part.byte_start)
                .bind(part.byte_end).bind(&part.content_hash).bind(&part.stable_txn_id).execute(&mut *tx).await?;
            self.insert_row(
                &mut tx,
                "acp_output_delivery_segments",
                set_id,
                Some(part.index),
            )
            .await?;
            end = part.byte_end;
        }
        if end != total_bytes {
            tx.rollback().await?;
            return Err(OutputStoreError::Malformed);
        }
        let changed=sqlx::query("UPDATE acp_output_sets SET state='prepared',total_bytes=?,total_hash=?,segment_count=?,updated_at=? WHERE set_id=? AND state='assembling'")
            .bind(total_bytes).bind(total_hash).bind(count).bind(now).bind(set_id).execute(&mut *tx).await?;
        if changed.rows_affected() != 1 {
            tx.rollback().await?;
            return Err(OutputStoreError::Conflict);
        }
        self.finish_row(&mut tx, change).await?;
        tx.commit().await?;
        Ok(())
    }
}

async fn validate_segments(
    tx: &mut super::recovery_eligibility::writer::ScopedTransaction<'_>,
    set_id: &str,
    total: i64,
) -> Result<(), OutputStoreError> {
    let rows=sqlx::query("SELECT segment_index,byte_start,byte_end,state FROM acp_output_segments WHERE set_id=? ORDER BY segment_index")
        .bind(set_id).fetch_all(&mut **tx).await?;
    let mut end = 0_i64;
    for (expected, row) in rows.iter().enumerate() {
        if row.try_get::<i64, _>("segment_index")? != expected as i64
            || row.try_get::<i64, _>("byte_start")? != end
            || row.try_get::<String, _>("state")? != "landed"
        {
            return Err(OutputStoreError::Malformed);
        }
        end = row.try_get("byte_end")?;
    }
    if end != total {
        return Err(OutputStoreError::Malformed);
    }
    Ok(())
}

pub(crate) async fn authenticated_native_output(
    c: &mut sqlx::SqliteConnection,
    context: &super::recovery_eligibility::EligibilityContext,
    inputs: &crate::native_succession::post_ack::inputs::Inputs,
    set_id: &str,
) -> Result<NativeOutput, sqlx::Error> {
    use crate::native_succession::state::refuse;
    let id = &inputs.attempt.identity;
    let row = sqlx::query("SELECT o.*,c.completed_turns,c.runtime_generation,a.reply_room,a.reply_thread_root,a.reply_event_id AS admission_event,COALESCE(a.render_version,'v1') AS admission_render FROM acp_output_sets o JOIN task_continuations c USING(task_id) JOIN task_admissions a USING(task_id) WHERE o.set_id=? AND o.task_id=?")
        .bind(set_id).bind(&id.task_id).fetch_optional(&mut *c).await?
        .ok_or_else(|| refuse("output-association"))?;
    let turn: i64 = row.try_get("turn")?;
    let state: String = row.try_get("state")?;
    let expected_set = uuid::Uuid::new_v5(
        &uuid::Uuid::from_u128(0x64c52b8d_26ef_57a0_a0c1_6d460bb30dca),
        format!("{}\0{}\0{turn}", id.task_id, id.attempt).as_bytes(),
    )
    .to_string();
    let terminal: i64 = sqlx::query_scalar("SELECT count(*) FROM task_events WHERE task_id=? AND status IN ('completed','failed','cancelled','timed_out')")
        .bind(&id.task_id).fetch_one(&mut *c).await?;
    let attempt = row.try_get::<i64, _>("attempt")?;
    let completed_turns = row.try_get::<i64, _>("completed_turns")?;
    let runtime_fence = row.try_get::<String, _>("runtime_fence")?;
    let row_generation = row.try_get::<String, _>("runtime_generation")?;
    let continuation_generation = inputs
        .continuation
        .as_ref()
        .map(|v| v.runtime_generation.as_str());
    let room_id = row.try_get::<String, _>("room_id")?;
    let reply_room = row.try_get::<Option<String>, _>("reply_room")?;
    let thread_root = row.try_get::<Option<String>, _>("thread_root")?;
    let reply_thread_root = row.try_get::<Option<String>, _>("reply_thread_root")?;
    let reply_event_id = row.try_get::<Option<String>, _>("reply_event_id")?;
    let admission_event = row.try_get::<Option<String>, _>("admission_event")?;
    let render_version = row.try_get::<String, _>("render_version")?;
    let admission_render = row.try_get::<String, _>("admission_render")?;
    let cursor = row.try_get::<i64, _>("acknowledged_cursor")?;
    let claim_owner = row.try_get::<Option<String>, _>("claim_owner")?;
    let attempt_count = row.try_get::<i64, _>("attempt_count")?;
    let recovery_turn = matches!(state.as_str(), "prepared" | "abandoned")
        && inputs.attempt.disposition_state == "outcome_unknown"
        && (inputs.attempt.disposition_reason.as_deref() == Some("recovery_needed")
            || (inputs.attempt.disposition_reason.as_deref() == Some("binding_commit_unknown")
                && inputs.workflow.as_ref().is_some_and(|w| {
                    w.validate_image(crate::native_succession::post_ack::ReadMode::Initial)
                        .is_ok()
                })));
    let turn_ok =
        completed_turns.checked_add(1) == Some(turn) || (recovery_turn && completed_turns == turn);
    let reason = if !id.validate() {
        Some("identity")
    } else if expected_set != set_id {
        Some("set")
    } else if terminal != 0 {
        Some("terminal")
    } else if !matches!(state.as_str(), "prepared" | "abandoned") {
        Some("state")
    } else if attempt != id.attempt {
        Some("attempt")
    } else if !turn_ok {
        Some("turn")
    } else if continuation_generation.is_some_and(|generation| runtime_fence != generation) {
        Some("continuation-generation")
    } else if runtime_fence != row_generation {
        Some("row-generation")
    } else if Some(room_id) != reply_room {
        Some("room")
    } else if thread_root != reply_thread_root {
        Some("thread")
    } else if reply_event_id != admission_event {
        Some("event")
    } else if render_version != admission_render {
        Some("render")
    } else if cursor != -1 {
        Some("cursor")
    } else if claim_owner.is_some() {
        Some("claim")
    } else if attempt_count != 0 {
        Some("attempt-count")
    } else {
        None
    };
    if let Some(reason) = reason {
        tracing::warn!(phase = "native-output-association", reason, set_id, turn, attempt,
            completed_turns, runtime_fence = %runtime_fence, row_generation = %row_generation,
            continuation_generation = ?continuation_generation, "authenticated output association refused");
        return Err(refuse("output-association"));
    }
    let total_bytes = row.try_get("total_bytes")?;
    let total_hash: String = row.try_get("total_hash")?;
    if state == "abandoned" && !total_hash.is_empty() {
        return Err(refuse("output-abandonment"));
    }
    let (segments, deliveries) = Box::pin(native_output_parts(
        c,
        context,
        inputs,
        set_id,
        &state,
        total_bytes,
    ))
    .await?;
    let count = if state == "abandoned" {
        segments.len()
    } else {
        deliveries.len()
    };
    if row.try_get::<i64, _>("segment_count")? != count as i64 {
        return Err(refuse("output-count"));
    }
    Ok(NativeOutput {
        set_id: set_id.into(),
        state,
        total_bytes,
        total_hash,
        segments,
        deliveries,
    })
}

async fn native_output_parts(
    c: &mut sqlx::SqliteConnection,
    context: &super::recovery_eligibility::EligibilityContext,
    inputs: &crate::native_succession::post_ack::inputs::Inputs,
    set_id: &str,
    state: &str,
    total: i64,
) -> Result<(Vec<OutputSegment>, Vec<DeliveryPart>), sqlx::Error> {
    use super::recovery_eligibility::{EffectDomain, require_lineage};
    use crate::native_succession::state::refuse;
    require_lineage(
        c,
        context,
        EffectDomain::Matrix,
        &super::output_recovery::identity("acp_output_sets", set_id, None)?,
    )
    .await?;
    let rows =
        sqlx::query("SELECT * FROM acp_output_segments WHERE set_id=? ORDER BY segment_index")
            .bind(set_id)
            .fetch_all(&mut *c)
            .await?;
    let mut segments = Vec::new();
    let mut end = 0;
    for (index, row) in rows.into_iter().enumerate() {
        require_lineage(
            c,
            context,
            EffectDomain::Matrix,
            &super::output_recovery::identity("acp_output_segments", set_id, Some(index as i64))?,
        )
        .await?;
        let segment = decode_segment(row).map_err(|_| refuse("output-segment"))?;
        if segment.index != index as i64
            || segment.byte_start != end
            || segment.byte_end <= end
            || segment.relative_name != format!("segment-{index}.bin")
            || segment.reservation_owner != inputs.attempt.identity.runtime_instance
            || !(segment.state == "landed" || state == "abandoned" && segment.state == "cleaned")
        {
            return Err(refuse("output-segment"));
        }
        end = segment.byte_end;
        segments.push(segment);
    }
    if end != total || segments.is_empty() || segments.iter().any(|s| s.state != segments[0].state)
    {
        return Err(refuse("output-segment-coverage"));
    }
    let rows = sqlx::query(
        "SELECT * FROM acp_output_delivery_segments WHERE set_id=? ORDER BY delivery_index",
    )
    .bind(set_id)
    .fetch_all(&mut *c)
    .await?;
    let mut deliveries = Vec::new();
    end = 0;
    for (index, row) in rows.into_iter().enumerate() {
        require_lineage(
            c,
            context,
            EffectDomain::Matrix,
            &super::output_recovery::identity(
                "acp_output_delivery_segments",
                set_id,
                Some(index as i64),
            )?,
        )
        .await?;
        let part = DeliveryPart {
            index: row.try_get("delivery_index")?,
            spool_index: row.try_get("spool_index")?,
            byte_start: row.try_get("byte_start")?,
            byte_end: row.try_get("byte_end")?,
            content_hash: row.try_get("content_hash")?,
            stable_txn_id: row.try_get("stable_txn_id")?,
        };
        let segment = usize::try_from(part.spool_index)
            .ok()
            .and_then(|i| segments.get(i))
            .ok_or_else(|| refuse("output-delivery"))?;
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        hash.update(b"guigu-acp-output-v1\0");
        hash.update(set_id);
        hash.update(part.index.to_be_bytes());
        hash.update(part.content_hash.as_bytes());
        let txn = format!("t051-{:x}", hash.finalize());
        if part.index != index as i64
            || part.byte_start != end
            || part.byte_end <= end
            || part.byte_start < segment.byte_start
            || part.byte_end > segment.byte_end
            || part.stable_txn_id != txn
        {
            return Err(refuse("output-delivery"));
        }
        end = part.byte_end;
        deliveries.push(part);
    }
    if end != total {
        return Err(refuse("output-delivery-coverage"));
    }
    Ok((segments, deliveries))
}

pub(super) fn decode_segment(
    row: sqlx::sqlite::SqliteRow,
) -> Result<OutputSegment, OutputStoreError> {
    Ok(OutputSegment {
        set_id: row.try_get("set_id")?,
        index: row.try_get("segment_index")?,
        byte_start: row.try_get("byte_start")?,
        byte_end: row.try_get("byte_end")?,
        content_hash: row.try_get("content_hash")?,
        relative_name: row.try_get("relative_name")?,
        reservation_owner: row.try_get("reservation_owner")?,
        state: row.try_get("state")?,
    })
}
