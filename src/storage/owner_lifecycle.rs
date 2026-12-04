use super::*;
use crate::storage::owner_observation::{FinalObservation, fresh_timestamp};
use crate::storage::recovery_eligibility::{RowIdentity, writer};
use chrono::Utc;
use std::time::Instant;

pub(super) async fn evidence_identity(
    connection: &mut sqlx::SqliteConnection,
    token: &str,
    revision: i64,
) -> Result<RowIdentity, sqlx::Error> {
    let key = sqlx::query_scalar("SELECT json_array('text:'||hex(CAST(instance_token AS BLOB)),'integer:'||hex(CAST(runtime_generation AS BLOB)),'integer:'||hex(CAST(evidence_revision AS BLOB))) FROM runtime_owner_evidence WHERE instance_token=? AND evidence_revision=?")
        .bind(token).bind(revision).fetch_one(connection).await?;
    Ok(RowIdentity {
        table: "runtime_owner_evidence".into(),
        key,
    })
}

#[cfg(test)]
#[path = "owner_lifecycle_tests.rs"]
mod tests;

impl ReliabilityStore {
    pub(crate) async fn finish_runtime_stop(
        &self,
        token: &str,
        now: &str,
        final_owner: Option<(&RuntimeOwnerEvidence, &FinalObservation)>,
    ) -> Result<bool, ReliabilityError> {
        if let Some((evidence, observation)) = final_owner
            && self
                .verify_final_owner(token, now, evidence, observation)
                .await?
        {
            return Ok(true);
        }
        if let Some((evidence, observation)) = final_owner
            && self
                .finalize_owner(token, now, evidence, observation)
                .await?
        {
            return self
                .verify_final_owner(token, now, evidence, observation)
                .await;
        }
        tracing::warn!(
            phase = "owner-finalize",
            owner = token,
            reason = "final-observation-unqualified",
            impact = "owner-remains-unresolved",
            "runtime cleanup did not establish final owner evidence"
        );
        Ok(false)
    }

    pub async fn begin_runtime_with_evidence(
        &self,
        token: &str,
        fingerprint: &str,
        now: &str,
        evidence: &RuntimeOwnerEvidence,
    ) -> Result<bool, ReliabilityError> {
        if !valid_owner_clock(evidence, now) || fingerprint.trim().is_empty() {
            return Ok(false);
        }
        let mut transaction = writer::begin(&self.pool, self.recovery.as_ref()).await?;
        let inserted = sqlx::query("INSERT INTO runtime_instances(instance_token,started_at,heartbeat_at,state,process_fingerprint) SELECT ?,?,?,'active',? WHERE NOT EXISTS (SELECT 1 FROM runtime_instances WHERE state IN ('active','stopping')) ON CONFLICT DO NOTHING")
            .bind(token).bind(now).bind(now).bind(fingerprint).execute(&mut *transaction).await?;
        if inserted.rows_affected() != 1 {
            transaction.rollback().await?;
            return Ok(false);
        }
        let owner_identity = writer::text_identity("runtime_instances", token)?;
        writer::inserted(&mut transaction, self.recovery.as_ref(), &owner_identity).await?;
        sqlx::query("INSERT INTO runtime_owner_evidence(instance_token,runtime_generation,evidence_revision,state,pid,proc_starttime,process_fingerprint,boot_id,boottime_ns,captured_at,barrier_epoch,barrier_state,in_flight_spawns,child_scan_state,child_snapshot,is_current,max_age_seconds) VALUES(?,1,1,'live',?,?,?,?,?,?,0,'open',0,'inaccessible',?,1,?)")
            .bind(token).bind(evidence.pid).bind(evidence.proc_starttime).bind(fingerprint)
            .bind(&evidence.boot_id).bind(evidence.boottime_ns).bind(now).bind("{}").bind(self.owner_evidence_max_age)
            .execute(&mut *transaction).await?;
        let identity = evidence_identity(&mut transaction, token, 1).await?;
        writer::inserted(&mut transaction, self.recovery.as_ref(), &identity).await?;
        transaction.commit().await?;
        Ok(true)
    }

    pub async fn stop_runtime(&self, token: &str, now: &str) -> Result<bool, ReliabilityError> {
        let mut transaction = writer::begin(&self.pool, self.recovery.as_ref()).await?;
        let identity = writer::text_identity("runtime_instances", token)?;
        let mutation =
            writer::prepare_mutation(&mut transaction, self.recovery.as_ref(), &identity).await?;
        let result = sqlx::query("UPDATE runtime_instances SET state='stopped',heartbeat_at=? WHERE instance_token=? AND state IN ('active','stopping')")
            .bind(now).bind(token).execute(&mut *transaction).await?;
        if result.rows_affected() == 1 {
            writer::complete_mutation(&mut transaction, self.recovery.as_ref(), mutation).await?;
        }
        transaction.commit().await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn publish_owner_heartbeat(
        &self,
        token: &str,
        fingerprint: &str,
        now: &str,
        evidence: &RuntimeOwnerEvidence,
    ) -> Result<bool, ReliabilityError> {
        Ok(matches!(
            self.publish_owner_heartbeat_diagnostic(token, fingerprint, now, evidence)
                .await?,
            super::OwnerHeartbeatOutcome::Published
        ))
    }

    /// Publish a heartbeat using a sample taken after all asynchronous
    /// validation and writer-lock waits. The caller has already authenticated
    /// the executable fingerprint; this method only refreshes process evidence
    /// at the transaction boundary and keeps the existing clock/fence/CAS
    /// predicates unchanged.
    #[tracing::instrument(skip_all)]
    pub(crate) async fn publish_owner_heartbeat_live(
        &self,
        token: &str,
        fingerprint: &str,
    ) -> Result<super::OwnerHeartbeatOutcome, ReliabilityError> {
        let writer_started = Instant::now();
        let mut transaction = writer::begin(&self.pool, self.recovery.as_ref()).await?;
        tracing::debug!(
            component = "owner-heartbeat",
            phase = "writer-acquisition",
            elapsed_ms = writer_started.elapsed().as_millis() as u64,
            "owner heartbeat writer acquired"
        );
        let transaction_started = Instant::now();
        let outcome = self
            .publish_owner_heartbeat_in_transaction(&mut transaction, token, fingerprint, None)
            .await?;
        tracing::debug!(
            component = "owner-heartbeat",
            phase = "transaction",
            elapsed_ms = transaction_started.elapsed().as_millis() as u64,
            "owner heartbeat transaction prepared"
        );
        let commit_started = Instant::now();
        transaction.commit().await?;
        tracing::debug!(
            component = "owner-heartbeat",
            phase = "commit",
            elapsed_ms = commit_started.elapsed().as_millis() as u64,
            "owner heartbeat transaction committed"
        );
        Ok(outcome)
    }

    pub(crate) async fn publish_owner_heartbeat_diagnostic(
        &self,
        token: &str,
        fingerprint: &str,
        now: &str,
        evidence: &RuntimeOwnerEvidence,
    ) -> Result<super::OwnerHeartbeatOutcome, ReliabilityError> {
        let mut transaction = writer::begin(&self.pool, self.recovery.as_ref()).await?;
        let outcome = self
            .publish_owner_heartbeat_in_transaction(
                &mut transaction,
                token,
                fingerprint,
                Some((now, evidence)),
            )
            .await?;
        transaction.commit().await?;
        Ok(outcome)
    }

    async fn publish_owner_heartbeat_in_transaction(
        &self,
        transaction: &mut writer::ScopedTransaction<'_>,
        token: &str,
        fingerprint: &str,
        supplied: Option<(&str, &RuntimeOwnerEvidence)>,
    ) -> Result<super::OwnerHeartbeatOutcome, ReliabilityError> {
        let current = sqlx::query("SELECT e.* FROM runtime_owner_evidence e JOIN runtime_instances r USING(instance_token) WHERE e.instance_token=? AND e.is_current=1 AND e.state='live' AND r.state='active'")
            .bind(token).fetch_optional(&mut **transaction).await?;
        let Some(current) = current else {
            return Ok(super::OwnerHeartbeatOutcome::NoOwner);
        };
        let revision = current
            .get::<i64, _>("evidence_revision")
            .checked_add(1)
            .ok_or(ReliabilityError::Malformed)?;
        let (now, evidence) = supplied.map_or_else(
            || {
                (
                    Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
                    RuntimeOwnerEvidence::capture().unwrap_or(RuntimeOwnerEvidence {
                        pid: 0,
                        proc_starttime: 0,
                        boot_id: String::new(),
                        boottime_ns: 0,
                    }),
                )
            },
            |(now, evidence)| (now.to_owned(), evidence.clone()),
        );
        let same_capture = chrono::DateTime::parse_from_rfc3339(&now)
            .ok()
            .zip(
                chrono::DateTime::parse_from_rfc3339(&current.get::<String, _>("captured_at")).ok(),
            )
            .is_some_and(|(now, previous)| now == previous);
        let refusal = self
            .clock_refusal(&current, fingerprint, &now, &evidence)
            .or(same_capture.then_some("duplicate-capture"));
        let valid = refusal.is_none();
        let owner_identity = writer::text_identity("runtime_instances", token)?;
        let owner_mutation =
            writer::prepare_mutation(transaction, self.recovery.as_ref(), &owner_identity).await?;
        let identity = evidence_identity(transaction, token, revision - 1).await?;
        let mutation =
            writer::prepare_mutation(transaction, self.recovery.as_ref(), &identity).await?;
        sqlx::query("UPDATE runtime_owner_evidence SET is_current=0 WHERE instance_token=? AND is_current=1")
            .bind(token).execute(&mut **transaction).await?;
        writer::complete_mutation(transaction, self.recovery.as_ref(), mutation).await?;
        sqlx::query("INSERT INTO runtime_owner_evidence(instance_token,runtime_generation,evidence_revision,state,pid,proc_starttime,process_fingerprint,boot_id,boottime_ns,captured_at,barrier_epoch,barrier_state,in_flight_spawns,child_scan_state,child_snapshot,is_current,max_age_seconds) SELECT instance_token,runtime_generation,?,?,pid,proc_starttime,process_fingerprint,boot_id,?, ?,barrier_epoch,barrier_state,in_flight_spawns,child_scan_state,child_snapshot,1,max_age_seconds FROM runtime_owner_evidence WHERE instance_token=? AND evidence_revision=?")
            .bind(revision).bind(if valid { "live" } else { "unknown" })
            .bind(if valid { evidence.boottime_ns } else { current.get("boottime_ns") })
            .bind(&now).bind(token).bind(revision - 1).execute(&mut **transaction).await?;
        let identity = evidence_identity(transaction, token, revision).await?;
        writer::inserted(transaction, self.recovery.as_ref(), &identity).await?;
        if valid && self.recovery.is_none() {
            // In a scoped Matrix recovery generation, owner evidence is the
            // liveness source of truth. Do not rewrite runtime_instances' audit
            // heartbeat_at field: that metadata is part of its legacy lineage
            // digest, and changing it would force every historical evidence
            // parent through the expensive refresh path on every tick. The
            // owner row was still authenticated by prepare_mutation above;
            // ordinary (unscoped) generations retain the historical heartbeat
            // update and full lineage completion.
            sqlx::query("UPDATE runtime_instances SET heartbeat_at=? WHERE instance_token=? AND state='active'")
                .bind(&now).bind(token).execute(&mut **transaction).await?;
            writer::complete_mutation(transaction, self.recovery.as_ref(), owner_mutation).await?;
        }
        Ok(match refusal {
            None => super::OwnerHeartbeatOutcome::Published,
            Some(reason) => super::OwnerHeartbeatOutcome::EvidenceRefused(reason),
        })
    }

    pub(super) fn matches_clock(
        &self,
        row: &sqlx::sqlite::SqliteRow,
        fingerprint: &str,
        now: &str,
        evidence: &RuntimeOwnerEvidence,
    ) -> bool {
        self.clock_refusal(row, fingerprint, now, evidence)
            .is_none()
    }

    fn clock_refusal(
        &self,
        row: &sqlx::sqlite::SqliteRow,
        fingerprint: &str,
        now: &str,
        evidence: &RuntimeOwnerEvidence,
    ) -> Option<&'static str> {
        if !valid_owner_clock(evidence, now) {
            return Some("capture-clock");
        }
        if !fresh_timestamp(
            &row.get::<String, _>("captured_at"),
            now,
            self.owner_evidence_max_age,
        ) {
            return Some("previous-capture-expired");
        }
        if !boot_identity_matches(&row.get::<String, _>("boot_id"), &evidence.boot_id) {
            return Some("boot-identity");
        }
        let previous = row.get::<i64, _>("boottime_ns");
        if !boottime_monotonic(previous, evidence.boottime_ns) {
            return Some("boottime-regressed");
        }
        if evidence.boottime_ns - previous > self.owner_evidence_max_age * 1_000_000_000 {
            return Some("boottime-expired");
        }
        if row.get::<i64, _>("pid") != evidence.pid
            || row.get::<i64, _>("proc_starttime") != evidence.proc_starttime
        {
            return Some("process-identity");
        }
        if row.get::<String, _>("process_fingerprint") != fingerprint {
            return Some("fingerprint");
        }
        if row.get::<i64, _>("max_age_seconds") != self.owner_evidence_max_age {
            return Some("age-policy");
        }
        None
    }

    pub async fn publish_runtime_reaped(
        &self,
        _token: &str,
        _now: &str,
        _barrier_epoch: i64,
        _child_snapshot: &str,
    ) -> Result<bool, ReliabilityError> {
        Ok(false)
    }

    pub(crate) async fn finalize_owner(
        &self,
        token: &str,
        now: &str,
        evidence: &RuntimeOwnerEvidence,
        observation: &FinalObservation,
    ) -> Result<bool, ReliabilityError> {
        let mut transaction = writer::begin(&self.pool, self.recovery.as_ref()).await?;
        let row = sqlx::query("SELECT e.* FROM runtime_owner_evidence e JOIN runtime_instances r USING(instance_token) WHERE e.instance_token=? AND e.is_current=1 AND e.state='scan_pending' AND r.state='stopping'")
            .bind(token).fetch_optional(&mut *transaction).await?;
        let Some(row) = row else {
            return Ok(false);
        };
        let fingerprint: String = row.get("process_fingerprint");
        let revision: i64 = row.get("evidence_revision");
        let chain: (i64, i64, i64) = sqlx::query_as("SELECT count(*),min(evidence_revision),max(evidence_revision) FROM runtime_owner_evidence WHERE instance_token=? AND runtime_generation=?")
            .bind(token).bind(row.get::<i64, _>("runtime_generation")).fetch_one(&mut *transaction).await?;
        if !observation.qualifies(observation.epoch)
            || !observation.bound_to(token)
            || !self.matches_clock(&row, &fingerprint, now, evidence)
            || chain != (revision, 1, revision)
        {
            return Ok(false);
        }
        let next_revision = revision.checked_add(1).ok_or(ReliabilityError::Malformed)?;
        let snapshot =
            serde_json::to_string(observation).map_err(|_| ReliabilityError::Malformed)?;
        let owner_identity = writer::text_identity("runtime_instances", token)?;
        let owner_mutation =
            writer::prepare_mutation(&mut transaction, self.recovery.as_ref(), &owner_identity)
                .await?;
        let identity = evidence_identity(&mut transaction, token, revision).await?;
        let mutation =
            writer::prepare_mutation(&mut transaction, self.recovery.as_ref(), &identity).await?;
        sqlx::query("UPDATE runtime_owner_evidence SET is_current=0 WHERE instance_token=? AND is_current=1")
            .bind(token).execute(&mut *transaction).await?;
        writer::complete_mutation(&mut transaction, self.recovery.as_ref(), mutation).await?;
        sqlx::query("INSERT INTO runtime_owner_evidence(instance_token,runtime_generation,evidence_revision,state,pid,proc_starttime,process_fingerprint,boot_id,boottime_ns,captured_at,barrier_epoch,barrier_state,in_flight_spawns,child_scan_state,child_snapshot,is_current,max_age_seconds) SELECT instance_token,runtime_generation,?,'reaped',pid,proc_starttime,process_fingerprint,boot_id,?,?,?,'closed_joined',0,'complete_zero_escaped',?,1,max_age_seconds FROM runtime_owner_evidence WHERE instance_token=? AND evidence_revision=?")
            .bind(next_revision).bind(evidence.boottime_ns).bind(now).bind(observation.epoch).bind(snapshot).bind(token).bind(revision)
            .execute(&mut *transaction).await?;
        let identity = evidence_identity(&mut transaction, token, next_revision).await?;
        writer::inserted(&mut transaction, self.recovery.as_ref(), &identity).await?;
        let stopped = sqlx::query("UPDATE runtime_instances SET state='stopped',heartbeat_at=? WHERE instance_token=? AND state='stopping'")
            .bind(now).bind(token).execute(&mut *transaction).await?;
        if stopped.rows_affected() != 1 {
            return Ok(false);
        }
        writer::complete_mutation(&mut transaction, self.recovery.as_ref(), owner_mutation).await?;
        transaction.commit().await?;
        Ok(true)
    }

    pub(crate) async fn verify_final_owner(
        &self,
        token: &str,
        now: &str,
        evidence: &RuntimeOwnerEvidence,
        observation: &FinalObservation,
    ) -> Result<bool, ReliabilityError> {
        if !observation.qualifies(observation.epoch) || !observation.bound_to(token) {
            return Ok(false);
        }
        let mut transaction = self.pool.begin().await?;
        let row = sqlx::query("SELECT e.* FROM runtime_owner_evidence e JOIN runtime_instances r USING(instance_token) WHERE e.instance_token=? AND e.is_current=1 AND e.state='reaped' AND r.state='stopped' AND e.barrier_state='closed_joined' AND e.in_flight_spawns=0 AND e.child_scan_state='complete_zero_escaped'")
            .bind(token).fetch_optional(&mut *transaction).await?;
        let Some(row) = row else {
            return Ok(false);
        };
        let fingerprint: String = row.get("process_fingerprint");
        let revision: i64 = row.get("evidence_revision");
        let chain: (i64, i64, i64) = sqlx::query_as("SELECT count(*),min(evidence_revision),max(evidence_revision) FROM runtime_owner_evidence WHERE instance_token=? AND runtime_generation=?")
            .bind(token).bind(row.get::<i64, _>("runtime_generation")).fetch_one(&mut *transaction).await?;
        Ok(self.matches_clock(&row, &fingerprint, now, evidence)
            && chain == (revision, 1, revision)
            && row.get::<i64, _>("barrier_epoch") == observation.epoch
            && row.get::<String, _>("child_snapshot")
                == serde_json::to_string(observation).map_err(|_| ReliabilityError::Malformed)?)
    }

    #[allow(dead_code, clippy::too_many_arguments)]
    pub(crate) async fn verify_final_owner_for_binding(
        &self,
        token: &str,
        binding_id: &str,
        owner_fence: i64,
        binding_revision: i64,
        now: &str,
        evidence: &RuntimeOwnerEvidence,
        observation: &FinalObservation,
    ) -> Result<bool, ReliabilityError> {
        let binding = sqlx::query("SELECT b.runtime_instance,b.runtime_generation,b.owner_fence,b.binding_revision,b.state FROM session_owner_bindings b JOIN runtime_owner_evidence e ON e.instance_token=b.runtime_instance AND e.runtime_generation=b.runtime_generation AND e.is_current=1 WHERE b.binding_id=?")
            .bind(binding_id).fetch_optional(&self.pool).await?;
        let Some(binding) = binding else {
            return Ok(false);
        };
        if binding.get::<String, _>("runtime_instance") != token
            || binding.get::<i64, _>("owner_fence") != owner_fence
            || binding.get::<i64, _>("binding_revision") != binding_revision
            || binding.get::<String, _>("state") != "bound"
        {
            return Ok(false);
        }
        self.verify_final_owner(token, now, evidence, observation)
            .await
    }
}
