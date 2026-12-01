//! T018 durable idempotency facts.  This store is intentionally additive: the
//! event log remains the task-status authority while receipts are replay keys.

use super::recovery_eligibility::writer;
#[cfg(test)]
use chrono::Utc;
use sqlx::{Row, SqlitePool};
use thiserror::Error;
use uuid::Uuid;

#[path = "owner_lifecycle.rs"]
mod owner_lifecycle;
#[path = "owner_restart.rs"]
pub(crate) mod owner_restart;
#[path = "reliability_projection.rs"]
mod projections;
#[path = "queue_control.rs"]
mod queue_control;
#[path = "workflow_binding.rs"]
pub(crate) mod workflow_binding;
#[path = "workflow_queue.rs"]
pub(crate) mod workflow_queue;
#[path = "workflow_reap.rs"]
mod workflow_reap;
#[path = "workflow_uncertainty.rs"]
mod workflow_uncertainty;
#[cfg(test)]
#[path = "workflow_writer_tests.rs"]
mod workflow_writer_tests;

pub const OWNER_EVIDENCE_MAX_AGE_SECS: i64 = 30;

use super::session_owner_binding::SessionOwnerBinding;
use crate::{
    bus::AdmissionContext,
    models::{AgentTask, TaskEvent, WorkflowRole},
};

#[derive(Debug, Clone, Copy)]
pub struct WorkflowAdmission<'a> {
    pub transport: &'a str,
    pub external_event_id: &'a str,
    pub sender_endpoint_id: &'a str,
    pub target_endpoint_id: &'a str,
    pub task_id: &'a str,
    pub correlation_id: &'a str,
    pub idempotency_key: &'a str,
    pub kind: &'a str,
    pub body_hash: &'a str,
    pub now: &'a str,
    pub task: &'a AgentTask,
    pub delivery_id: &'a str,
    pub authorization: Option<WorkflowAuthorization<'a>>,
}

#[derive(Debug, Clone, Copy)]
pub struct WorkflowAuthorization<'a> {
    pub endpoint: &'a str,
    pub role: WorkflowRole,
    pub expected_revision: i64,
}

#[derive(Debug, Clone)]
pub struct RuntimeOwnerEvidence {
    pub pid: i64,
    pub proc_starttime: i64,
    pub boot_id: String,
    pub boottime_ns: i64,
}

fn valid_owner_clock(evidence: &RuntimeOwnerEvidence, now: &str) -> bool {
    if evidence.boot_id.trim().is_empty()
        || evidence.boottime_ns <= 0
        || evidence.pid <= 0
        || evidence.proc_starttime <= 0
    {
        return false;
    }
    super::owner_observation::current_timestamp(now)
}

fn boot_identity_matches(expected: &str, observed: &str) -> bool {
    !expected.is_empty() && expected == observed
}

fn boottime_monotonic(previous: i64, observed: i64) -> bool {
    previous > 0 && observed >= previous
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueReservation {
    pub queue_id: String,
    pub sequence: i64,
    pub state: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueClaim {
    pub queue_id: String,
    pub task_id: String,
    pub revision: i64,
    pub owner_fence: i64,
}

const OUTBOX_BODY_NAMESPACE: Uuid = Uuid::from_u128(0x7297ec04_1338_57b4_9bc4_f0ff9f84fa5a);

#[derive(Debug, Error)]
pub enum ReliabilityError {
    #[error("reliability storage failed")]
    Sql(#[from] sqlx::Error),
    #[error("reliability row is malformed")]
    Malformed,
    #[error("retry source is not terminal")]
    NotTerminal,
    #[error("retry input does not match the immutable source task")]
    SourceMismatch,
    #[error("workflow envelope conflicts with immutable winner")]
    WorkflowConflict,
    #[error("workflow authorization does not match durable task state")]
    WorkflowUnauthorized,
    #[error("agent queue is full")]
    QueueFull,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OwnerHeartbeatOutcome {
    Published,
    NoOwner,
    EvidenceRefused(&'static str),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReceiptOutcome {
    Inserted,
    Replay {
        task_id: Option<String>,
        result_code: String,
    },
}

#[derive(Debug, Clone)]
pub struct RetryTaskInput<'a> {
    pub transport: &'a str,
    pub external_event_id: &'a str,
    pub room_id: &'a str,
    pub thread_root: Option<&'a str>,
    pub reply_event_id: &'a str,
    pub admin_actor: &'a str,
    pub source_task_id: &'a str,
    pub task_id: &'a str,
    pub from_agent: &'a str,
    pub to_agent: &'a str,
    pub conversation_id: &'a str,
    pub text: &'a str,
    pub priority: i64,
    pub deadline: Option<&'a str>,
    pub timestamp: &'a str,
    pub event_id: &'a str,
    pub body: &'a str,
    pub stable_txn_id: &'a str,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingProjection {
    pub source_kind: String,
    pub source_id: String,
    pub projection: String,
    pub stable_txn_id: String,
    pub room_id: String,
    pub thread_root: Option<String>,
    pub reply_event_id: Option<String>,
    pub body: String,
    pub claim_owner: String,
    pub claim_revision: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdmissionRecovery {
    pub eligible: Vec<(String, i64)>,
    pub covered: Vec<String>,
    pub blocked: bool,
}

#[derive(Clone)]
pub struct ReliabilityStore {
    pool: SqlitePool,
    owner_evidence_max_age: i64,
    recovery: Option<super::recovery_eligibility::RecoveryScope>,
    executable: Option<super::owner_executable::RuntimeExecutable>,
}

impl ReliabilityStore {
    #[cfg(test)]
    pub(crate) fn test_recovery_scope(&self) -> Option<super::recovery_eligibility::RecoveryScope> {
        self.recovery.clone()
    }

    pub(crate) async fn release_outbox_component(&self) -> Result<(), ReliabilityError> {
        let Some(scope) = self.recovery.as_ref() else {
            return Ok(());
        };
        scope.require_matrix_component("OutboxDrain")?;
        let fence = scope.component_fence().ok_or(ReliabilityError::Malformed)?;
        let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
        super::MatrixRecoveryStore::new_scoped(self.pool.clone(), Some(scope.clone()))
            .release_component_lease("OutboxDrain", &fence.owner, fence.epoch, &now)
            .await?;
        Ok(())
    }

    pub(crate) async fn renew_outbox_component(&self, now: &str) -> Result<(), ReliabilityError> {
        let Some(scope) = self.recovery.as_ref() else {
            return Ok(());
        };
        scope.require_matrix_component("OutboxDrain")?;
        let fence = scope.component_fence().ok_or(ReliabilityError::Malformed)?;
        super::MatrixRecoveryStore::new_scoped(self.pool.clone(), Some(scope.clone()))
            .renew_component_lease("OutboxDrain", &fence.owner, fence.epoch, now)
            .await?;
        Ok(())
    }

    pub(crate) async fn runtime_generation(
        &self,
        instance_token: &str,
    ) -> Result<Option<i64>, ReliabilityError> {
        Ok(sqlx::query_scalar("SELECT runtime_generation FROM runtime_owner_evidence WHERE instance_token=? AND is_current=1")
            .bind(instance_token).fetch_optional(&self.pool).await?)
    }
    pub fn new(pool: SqlitePool) -> Self {
        Self {
            pool,
            owner_evidence_max_age: OWNER_EVIDENCE_MAX_AGE_SECS,
            recovery: None,
            executable: None,
        }
    }

    pub fn with_recovery(
        pool: SqlitePool,
        recovery: super::recovery_eligibility::RecoveryScope,
    ) -> Self {
        Self {
            pool,
            owner_evidence_max_age: OWNER_EVIDENCE_MAX_AGE_SECS,
            recovery: Some(recovery),
            executable: None,
        }
    }

    pub(crate) fn with_owner_evidence_window(
        pool: SqlitePool,
        seconds: i64,
    ) -> Result<Self, ReliabilityError> {
        if !(1..=300).contains(&seconds) {
            return Err(ReliabilityError::Malformed);
        }
        Ok(Self {
            pool,
            owner_evidence_max_age: seconds,
            recovery: None,
            executable: None,
        })
    }

    /// Atomically reserves a bounded queue row after T025 admission has committed.
    /// This is the concrete queue-side transaction boundary; callers must not await
    /// external I/O while it is open.
    #[allow(clippy::too_many_arguments)]
    pub async fn reserve_queue(
        &self,
        task_id: &str,
        delivery_id: &str,
        target_endpoint_id: &str,
        room_id: &str,
        thread_root: Option<&str>,
        sender_endpoint_id: &str,
        idempotency_key: &str,
        body_hash: &str,
        capacity: i64,
        now: &str,
    ) -> Result<QueueReservation, ReliabilityError> {
        // This legacy split admission API has no classified queue contract.
        // Reject classified stores before any mutation; production uses atomic admission.
        let mut conn = writer::begin(&self.pool, None).await?;
        let result = self
            .reserve_queue_inner(
                &mut conn,
                task_id,
                delivery_id,
                target_endpoint_id,
                room_id,
                thread_root,
                sender_endpoint_id,
                idempotency_key,
                body_hash,
                capacity,
                now,
            )
            .await;
        match result {
            Ok(value) => {
                conn.commit().await?;
                Ok(value)
            }
            Err(error) => {
                conn.rollback().await?;
                Err(error)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn reserve_queue_inner(
        &self,
        conn: &mut writer::ScopedTransaction<'_>,
        task_id: &str,
        delivery_id: &str,
        target_endpoint_id: &str,
        room_id: &str,
        thread_root: Option<&str>,
        sender_endpoint_id: &str,
        idempotency_key: &str,
        body_hash: &str,
        capacity: i64,
        now: &str,
    ) -> Result<QueueReservation, ReliabilityError> {
        sqlx::query("INSERT INTO agent_queue_counters(target_endpoint_id,next_sequence,capacity,updated_at) VALUES(?,1,?,?) ON CONFLICT(target_endpoint_id) DO UPDATE SET capacity=excluded.capacity,updated_at=excluded.updated_at")
            .bind(target_endpoint_id).bind(capacity).bind(now).execute(&mut **conn).await?;
        let existing = sqlx::query("SELECT queue_id,sequence,state FROM agent_work_queue WHERE target_endpoint_id=? AND idempotency_key=?")
            .bind(target_endpoint_id).bind(idempotency_key).fetch_optional(&mut **conn).await?;
        if let Some(row) = existing {
            return Ok(QueueReservation {
                queue_id: row.try_get("queue_id")?,
                sequence: row.try_get("sequence")?,
                state: row.try_get("state")?,
            });
        }
        let active: i64 = sqlx::query_scalar("SELECT count(*) FROM agent_work_queue WHERE target_endpoint_id=? AND lane='ordinary' AND state IN ('queued','claimed','running','paused')")
            .bind(target_endpoint_id).fetch_one(&mut **conn).await?;
        if active >= capacity {
            return Err(ReliabilityError::QueueFull);
        }
        let sequence: i64 = sqlx::query_scalar(
            "SELECT next_sequence FROM agent_queue_counters WHERE target_endpoint_id=?",
        )
        .bind(target_endpoint_id)
        .fetch_one(&mut **conn)
        .await?;
        let queue_id = Uuid::now_v7().to_string();
        sqlx::query("UPDATE agent_queue_counters SET next_sequence=next_sequence+1,updated_at=? WHERE target_endpoint_id=?")
            .bind(now).bind(target_endpoint_id).execute(&mut **conn).await?;
        sqlx::query("INSERT INTO agent_work_queue(queue_id,task_id,delivery_id,target_endpoint_id,room_id,thread_root,sender_endpoint_id,idempotency_key,body_hash,lane,state,sequence,revision,send_started,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,'ordinary','queued',?,0,0,?,?)")
            .bind(&queue_id).bind(task_id).bind(delivery_id).bind(target_endpoint_id).bind(room_id).bind(thread_root).bind(sender_endpoint_id).bind(idempotency_key).bind(body_hash).bind(sequence).bind(now).bind(now).execute(&mut **conn).await?;
        Ok(QueueReservation {
            queue_id,
            sequence,
            state: "queued".into(),
        })
    }

    /// Startup recovery entrypoint. Each row is classified independently so a
    /// malformed/stale row cannot cause a bulk requeue of another owner's work.
    pub async fn recover_orphaned_queues(&self, now: &str) -> Result<u64, ReliabilityError> {
        let rows = sqlx::query("SELECT queue_id,revision FROM agent_work_queue WHERE state IN ('claimed','running') ORDER BY sequence")
            .fetch_all(&self.pool).await?;
        let mut recovered = 0;
        for row in rows {
            let id: String = row.try_get("queue_id")?;
            let revision: i64 = row.try_get("revision")?;
            if self.recover_queue(&id, revision, now).await.is_ok() {
                recovered += 1;
            }
        }
        Ok(recovered)
    }

    pub async fn workflow_revision(&self, task_id: &str) -> Result<Option<i64>, ReliabilityError> {
        let row = sqlx::query("SELECT revision FROM task_admissions WHERE task_id=?")
            .bind(task_id)
            .fetch_optional(&self.pool)
            .await?;
        row.map(|row| row.try_get("revision"))
            .transpose()
            .map_err(Into::into)
    }

    /// T025-compatible wrapper for callers that do not reserve a queue row.
    pub async fn admit_workflow(
        &self,
        input: WorkflowAdmission<'_>,
    ) -> Result<ReceiptOutcome, ReliabilityError> {
        let mut tx =
            super::recovery_eligibility::writer::begin(&self.pool, self.recovery.as_ref()).await?;
        let result = self.admit_workflow_tx(&mut tx, input, None).await;
        match result {
            Ok(value) => {
                tx.commit().await?;
                Ok(value)
            }
            Err(error) => {
                tx.rollback().await?;
                Err(error)
            }
        }
    }

    async fn admit_workflow_tx(
        &self,
        tx: &mut super::recovery_eligibility::writer::ScopedTransaction<'_>,
        input: WorkflowAdmission<'_>,
        metadata: Option<(&AdmissionContext, Option<&str>)>,
    ) -> Result<ReceiptOutcome, ReliabilityError> {
        if let Some(auth) = &input.authorization {
            let task_row = sqlx::query("SELECT from_agent,to_agent FROM tasks WHERE task_id=?")
                .bind(input.task_id)
                .fetch_optional(&mut **tx)
                .await?;
            let Some(task_row) = task_row else {
                return Err(ReliabilityError::WorkflowUnauthorized);
            };
            let from_agent: String = task_row.try_get("from_agent")?;
            let to_agent: String = task_row.try_get("to_agent")?;
            let owner_allowed = match auth.role {
                WorkflowRole::Coordinator => true,
                WorkflowRole::Developer => to_agent == auth.endpoint,
                WorkflowRole::Reviewer => {
                    to_agent == auth.endpoint && input.correlation_id.starts_with("review:")
                }
                WorkflowRole::Observer => false,
            };
            if from_agent.is_empty() || !owner_allowed {
                return Err(ReliabilityError::WorkflowUnauthorized);
            }
            let admission =
                sqlx::query("SELECT state,revision FROM task_admissions WHERE task_id=?")
                    .bind(input.task_id)
                    .fetch_optional(&mut **tx)
                    .await?;
            let Some(admission) = admission else {
                return Err(ReliabilityError::WorkflowUnauthorized);
            };
            let revision: i64 = admission.try_get("revision")?;
            let state: String = admission.try_get("state")?;
            if revision != auth.expected_revision {
                return Err(ReliabilityError::WorkflowConflict);
            }
            if state == "terminal" || state == "recovery_needed" {
                return Err(ReliabilityError::WorkflowUnauthorized);
            }
        }
        let inserted = sqlx::query("INSERT INTO workflow_envelopes(transport,external_event_id,sender_endpoint_id,target_endpoint_id,task_id,correlation_id,idempotency_key,schema,kind,state,outcome,body_hash,created_at,updated_at) VALUES(?,?,?,?,?,?,?,'workflow.v1',?,'reserved',NULL,?,?,?) ON CONFLICT(transport,external_event_id) DO NOTHING")
            .bind(input.transport).bind(input.external_event_id).bind(input.sender_endpoint_id)
            .bind(input.target_endpoint_id).bind(input.task_id).bind(input.correlation_id)
            .bind(input.idempotency_key).bind(input.kind).bind(input.body_hash)
            .bind(input.now).bind(input.now).execute(&mut **tx).await;
        let inserted = match inserted {
            Ok(result) => result,
            Err(error) => {
                let row = sqlx::query("SELECT task_id,outcome,body_hash,sender_endpoint_id,target_endpoint_id,correlation_id,idempotency_key,schema,kind FROM workflow_envelopes WHERE sender_endpoint_id=? AND idempotency_key=?")
                    .bind(input.sender_endpoint_id).bind(input.idempotency_key).fetch_optional(&mut **tx).await?;
                let Some(row) = row else {
                    return Err(ReliabilityError::Sql(error));
                };
                let same = row.try_get::<String, _>("schema")? == "workflow.v1"
                    && row.try_get::<String, _>("kind")? == input.kind
                    && row.try_get::<String, _>("task_id")? == input.task_id
                    && row.try_get::<String, _>("body_hash")? == input.body_hash
                    && row.try_get::<String, _>("target_endpoint_id")? == input.target_endpoint_id
                    && row.try_get::<String, _>("correlation_id")? == input.correlation_id;
                if !same {
                    return Err(ReliabilityError::WorkflowConflict);
                }
                return Ok(ReceiptOutcome::Replay {
                    task_id: Some(row.try_get("task_id")?),
                    result_code: row
                        .try_get::<Option<String>, _>("outcome")?
                        .unwrap_or_else(|| "reserved".into()),
                });
            }
        };
        if inserted.rows_affected() == 0 {
            let row = sqlx::query("SELECT task_id,outcome,body_hash,sender_endpoint_id,target_endpoint_id,correlation_id,idempotency_key,schema,kind FROM workflow_envelopes WHERE transport=? AND external_event_id=?")
                .bind(input.transport).bind(input.external_event_id).fetch_one(&mut **tx).await?;
            let same = row.try_get::<String, _>("schema")? == "workflow.v1"
                && row.try_get::<String, _>("kind")? == input.kind
                && row.try_get::<String, _>("task_id")? == input.task_id
                && row.try_get::<String, _>("body_hash")? == input.body_hash
                && row.try_get::<String, _>("sender_endpoint_id")? == input.sender_endpoint_id
                && row.try_get::<String, _>("target_endpoint_id")? == input.target_endpoint_id
                && row.try_get::<String, _>("correlation_id")? == input.correlation_id
                && row.try_get::<String, _>("idempotency_key")? == input.idempotency_key;
            if !same {
                return Err(ReliabilityError::WorkflowConflict);
            }
            return Ok(ReceiptOutcome::Replay {
                task_id: Some(row.try_get("task_id")?),
                result_code: row
                    .try_get::<Option<String>, _>("outcome")?
                    .unwrap_or_else(|| "reserved".into()),
            });
        }
        let envelope = writer::composite_text_identity(
            "workflow_envelopes",
            &[input.transport, input.external_event_id],
        )?;
        // Parents must exist before the envelope classification is published.
        if input.authorization.is_none() {
            sqlx::query("INSERT INTO tasks(task_id,root_task_id,parent_task_id,from_agent,to_agent,conversation_id,reply_to,text,priority,depth,hops,deadline,version) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)")
            .bind(input.task.task_id.to_string()).bind(input.task.root_task_id.to_string())
            .bind(input.task.parent_task_id.map(|value| value.to_string()))
            .bind(input.task.from_agent.to_string()).bind(input.task.to_agent.to_string())
            .bind(input.task.conversation_id.to_string()).bind(input.task.reply_to.map(|value| value.to_string()))
            .bind(&input.task.text).bind(i64::from(input.task.priority.value()))
            .bind(i64::from(input.task.depth)).bind(i64::from(input.task.hops))
            .bind(input.task.deadline.map(|value| value.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)))
            .bind(i64::try_from(input.task.version).map_err(|_| ReliabilityError::Malformed)?)
            .execute(&mut **tx).await?;
            writer::inserted(
                tx,
                self.recovery.as_ref(),
                &writer::text_identity("tasks", input.task_id)?,
            )
            .await?;
            let event_id = Uuid::now_v7().to_string();
            sqlx::query("INSERT INTO task_events(event_id,task_id,seq,status,timestamp,payload) VALUES(?,?,1,'queued',?,?)")
            .bind(&event_id).bind(input.task.task_id.to_string()).bind(input.now).bind("\"queued\"")
            .execute(&mut **tx).await?;
            // Freeze the complete admission before publishing its classification.
            // Adding the runtime FK afterwards changes the authenticated parent set.
            sqlx::query("INSERT INTO task_admissions(task_id,state,revision,runtime_instance,reply_room,reply_thread_root,reply_event_id,monitor_room,monitor_generation,render_version,created_at,updated_at) VALUES(?,'enqueued',0,?,?,?,?,?,?,'v1',?,?)")
            .bind(input.task.task_id.to_string()).bind(metadata.and_then(|(_,runtime)|runtime))
            .bind(metadata.map(|(context,_)|context.room_id.as_str()))
            .bind(metadata.map_or(Some(input.external_event_id),|(context,_)|context.thread_root.as_deref()))
            .bind(metadata.map_or(input.external_event_id,|(context,_)|context.reply_event_id.as_str()))
            .bind(metadata.and_then(|(context,_)|context.monitor_room.as_deref()))
            .bind(metadata.map_or(0,|(context,_)|context.monitor_generation as i64))
            .bind(input.now).bind(input.now).execute(&mut **tx).await?;
            for (table, key) in [
                ("task_events", event_id.as_str()),
                ("task_admissions", input.task_id),
            ] {
                writer::inserted(
                    tx,
                    self.recovery.as_ref(),
                    &writer::text_identity(table, key)?,
                )
                .await?;
            }
        } else if let Some(auth) = &input.authorization {
            let mutation = writer::prepare_mutation(
                tx,
                self.recovery.as_ref(),
                &writer::text_identity("task_admissions", input.task_id)?,
            )
            .await?;
            let result = sqlx::query("UPDATE task_admissions SET revision=revision+1,updated_at=? WHERE task_id=? AND revision=?")
                .bind(input.now).bind(input.task_id).bind(auth.expected_revision)
                .execute(&mut **tx).await?;
            if result.rows_affected() != 1 {
                return Err(ReliabilityError::WorkflowConflict);
            }
            writer::complete_mutation(tx, self.recovery.as_ref(), mutation).await?;
        }
        let attempt = input
            .authorization
            .map_or(1, |auth| auth.expected_revision + 2);
        sqlx::query("INSERT INTO deliveries(delivery_id,task_id,attempt,target_endpoint_id,dispatched_at,acknowledged_at) VALUES(?,?,?,?,?,NULL)")
            .bind(input.delivery_id).bind(input.task.task_id.to_string()).bind(attempt).bind(input.target_endpoint_id).bind(input.now)
            .execute(&mut **tx).await?;
        sqlx::query("INSERT INTO delivery_dispositions(delivery_id,task_id,attempt,state) VALUES(?,?,?,'prepared')")
            .bind(input.delivery_id).bind(input.task.task_id.to_string()).bind(attempt).execute(&mut **tx).await?;
        for table in ["deliveries", "delivery_dispositions"] {
            writer::inserted(
                tx,
                self.recovery.as_ref(),
                &writer::text_identity(table, input.delivery_id)?,
            )
            .await?;
        }
        writer::inserted(tx, self.recovery.as_ref(), &envelope).await?;
        Ok(ReceiptOutcome::Inserted)
    }

    /// Atomically admits T025 facts and reserves the bounded T022 queue row.
    /// The transaction is intentionally single-owner: no queue reservation may
    /// be appended after an admission commit.
    #[allow(clippy::too_many_arguments)]
    pub async fn admit_queued_workflow(
        &self,
        input: WorkflowAdmission<'_>,
        room_id: &str,
        thread_root: Option<&str>,
        capacity: i64,
    ) -> Result<QueueReservation, ReliabilityError> {
        let mut tx =
            super::recovery_eligibility::writer::begin(&self.pool, self.recovery.as_ref()).await?;
        let (value, _) = self
            .admit_queued_workflow_tx(&mut tx, input, room_id, thread_root, capacity, None)
            .await?;
        tx.commit().await?;
        Ok(value)
    }

    #[allow(clippy::too_many_arguments)]
    async fn admit_queued_workflow_tx(
        &self,
        tx: &mut writer::ScopedTransaction<'_>,
        input: WorkflowAdmission<'_>,
        room_id: &str,
        thread_root: Option<&str>,
        capacity: i64,
        metadata: Option<(&AdmissionContext, Option<&str>)>,
    ) -> Result<(QueueReservation, bool), ReliabilityError> {
        let admission = self.admit_workflow_tx(tx, input, metadata).await;
        let inserted = matches!(&admission, Ok(ReceiptOutcome::Inserted));
        let result = match admission {
            Ok(ReceiptOutcome::Replay { .. }) => {
                sqlx::query("SELECT queue_id,sequence,state FROM agent_work_queue WHERE target_endpoint_id=? AND idempotency_key=?")
                    .bind(input.target_endpoint_id).bind(input.idempotency_key)
                    .fetch_optional(&mut **tx).await?
                    .map(|row| Ok(QueueReservation { queue_id: row.try_get("queue_id")?, sequence: row.try_get("sequence")?, state: row.try_get("state")? }))
                    .unwrap_or(Err(ReliabilityError::WorkflowConflict))
            }
            Ok(ReceiptOutcome::Inserted) => {
                let active: i64 = sqlx::query_scalar("SELECT count(*) FROM agent_work_queue WHERE target_endpoint_id=? AND lane='ordinary' AND state IN ('queued','claimed','running','paused')")
                    .bind(input.target_endpoint_id).fetch_one(&mut **tx).await?;
                if active >= capacity { Err(ReliabilityError::QueueFull) } else {
                    let counter = writer::text_identity("agent_queue_counters", input.target_endpoint_id)?;
                    let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM agent_queue_counters WHERE target_endpoint_id=?)")
                        .bind(input.target_endpoint_id).fetch_one(&mut **tx).await?;
                    let mutation = if exists { writer::prepare_mutation(tx, self.recovery.as_ref(), &counter).await? } else { None };
                    sqlx::query("INSERT INTO agent_queue_counters(target_endpoint_id,next_sequence,capacity,updated_at) VALUES(?,1,?,?) ON CONFLICT(target_endpoint_id) DO UPDATE SET capacity=excluded.capacity,updated_at=excluded.updated_at")
                        .bind(input.target_endpoint_id).bind(capacity).bind(input.now).execute(&mut **tx).await?;
                    let sequence: i64 = sqlx::query_scalar("SELECT next_sequence FROM agent_queue_counters WHERE target_endpoint_id=?")
                        .bind(input.target_endpoint_id).fetch_one(&mut **tx).await?;
                    let queue_id = Uuid::now_v7().to_string();
                    sqlx::query("UPDATE agent_queue_counters SET next_sequence=next_sequence+1,updated_at=? WHERE target_endpoint_id=?")
                        .bind(input.now).bind(input.target_endpoint_id).execute(&mut **tx).await?;
                    sqlx::query("INSERT INTO agent_work_queue(queue_id,task_id,delivery_id,target_endpoint_id,room_id,thread_root,sender_endpoint_id,idempotency_key,body_hash,lane,state,sequence,revision,send_started,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,'ordinary','queued',?,0,0,?,?)")
                        .bind(&queue_id).bind(input.task_id).bind(input.delivery_id).bind(input.target_endpoint_id).bind(room_id).bind(thread_root).bind(input.sender_endpoint_id).bind(input.idempotency_key).bind(input.body_hash).bind(sequence).bind(input.now).bind(input.now).execute(&mut **tx).await?;
                    if exists { writer::complete_mutation(tx, self.recovery.as_ref(), mutation).await?; }
                    else { writer::inserted(tx, self.recovery.as_ref(), &counter).await?; }
                    writer::inserted(tx, self.recovery.as_ref(), &writer::text_identity("agent_work_queue", &queue_id)?).await?;
                    Ok(QueueReservation { queue_id, sequence, state: "queued".into() })
                }
            }
            Err(error) => Err(error),
        };
        result.map(|value| (value, inserted))
    }

    /// Read the committed winner in the admission transaction, never reconstruct
    /// delivery identity from the caller's proposed UUID.
    pub async fn admit_workflow_item(
        &self,
        input: WorkflowAdmission<'_>,
        context: crate::bus::AdmissionContext,
        runtime_instance: Option<&str>,
        capacity: i64,
    ) -> Result<(crate::bus::PreAdmittedWorkflow, bool), ReliabilityError> {
        let mut tx = writer::begin(&self.pool, self.recovery.as_ref()).await?;
        let (reservation, inserted) = self
            .admit_queued_workflow_tx(
                &mut tx,
                input,
                &context.room_id,
                context.thread_root.as_deref(),
                capacity,
                Some((&context, runtime_instance)),
            )
            .await?;
        let row = sqlx::query("SELECT q.task_id,q.delivery_id,q.revision,d.attempt,e.event_id,e.timestamp FROM agent_work_queue q JOIN deliveries d ON d.delivery_id=q.delivery_id AND d.task_id=q.task_id JOIN task_events e ON e.task_id=q.task_id AND e.seq=1 WHERE q.queue_id=?")
            .bind(&reservation.queue_id).fetch_one(&mut *tx).await?;
        let identity = crate::bus::WorkflowQueueIdentity {
            task_id: row
                .try_get::<String, _>("task_id")?
                .parse()
                .map_err(|_| ReliabilityError::Malformed)?,
            delivery_id: row
                .try_get::<String, _>("delivery_id")?
                .parse()
                .map_err(|_| ReliabilityError::Malformed)?,
            attempt: u32::try_from(row.try_get::<i64, _>("attempt")?)
                .map_err(|_| ReliabilityError::Malformed)?,
            queue_id: reservation.queue_id,
            queue_revision: row.try_get("revision")?,
        };
        let queued_event = TaskEvent {
            id: row
                .try_get::<String, _>("event_id")?
                .parse()
                .map_err(|_| ReliabilityError::Malformed)?,
            task_id: identity.task_id,
            seq: 1,
            status: crate::models::TaskStatus::Queued,
            timestamp: row
                .try_get::<String, _>("timestamp")?
                .parse()
                .map_err(|_| ReliabilityError::Malformed)?,
            payload: crate::models::TaskEventPayload::Queued,
        };
        let work = crate::bus::PreAdmittedWorkflow {
            task: input.task.clone(),
            identity,
            queued_event,
            admission_context: context,
        };
        tx.commit().await?;
        Ok((work, inserted))
    }

    /// Persist queue admission before making the reserved in-memory slot visible.
    pub async fn admit_task(
        &self,
        task: &AgentTask,
        event: &TaskEvent,
        runtime_instance: &str,
        context: Option<&AdmissionContext>,
    ) -> Result<ReceiptOutcome, ReliabilityError> {
        let mut tx =
            super::recovery_eligibility::writer::begin(&self.pool, self.recovery.as_ref()).await?;
        if let Some(context) = context {
            let inserted = sqlx::query("INSERT INTO transport_receipts(transport,external_event_id,room_id,thread_ref,reply_event_id,conversation_id,selected_endpoint_id,task_id,receipt_kind,route_kind,state,result_code,created_at,updated_at) VALUES(?,?,?,?,?,?,?,NULL,'ordinary','message','reserved','reserved',?,?) ON CONFLICT(transport,external_event_id) DO NOTHING")
                .bind(&context.transport).bind(&context.external_event_id).bind(&context.room_id)
                .bind(&context.thread_root).bind(&context.reply_event_id)
                .bind(task.conversation_id.to_string()).bind(task.to_agent.to_string())
                .bind(event.timestamp.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true))
                .bind(event.timestamp.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true))
                .execute(&mut *tx).await?;
            if inserted.rows_affected() == 0 {
                let row = sqlx::query("SELECT task_id,result_code,receipt_kind FROM transport_receipts WHERE transport=? AND external_event_id=?")
                    .bind(&context.transport).bind(&context.external_event_id)
                    .fetch_one(&mut *tx).await?;
                if row.try_get::<String, _>("receipt_kind")? != "ordinary" {
                    return Err(ReliabilityError::Malformed);
                }
                return Ok(ReceiptOutcome::Replay {
                    task_id: row.try_get("task_id")?,
                    result_code: row.try_get("result_code")?,
                });
            }
        }
        sqlx::query("INSERT INTO tasks(task_id,root_task_id,parent_task_id,from_agent,to_agent,conversation_id,reply_to,text,priority,depth,hops,deadline,version) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)")
            .bind(task.task_id.to_string()).bind(task.root_task_id.to_string())
            .bind(task.parent_task_id.map(|value| value.to_string()))
            .bind(task.from_agent.to_string()).bind(task.to_agent.to_string())
            .bind(task.conversation_id.to_string()).bind(task.reply_to.map(|value| value.to_string()))
            .bind(&task.text).bind(i64::from(task.priority.value())).bind(i64::from(task.depth))
            .bind(i64::from(task.hops))
            .bind(task.deadline.map(|value| value.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)))
            .bind(i64::try_from(task.version).map_err(|_| ReliabilityError::Malformed)?)
            .execute(&mut *tx).await?;
        let payload =
            serde_json::to_string(&event.payload).map_err(|_| ReliabilityError::Malformed)?;
        let at = event
            .timestamp
            .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
        sqlx::query("INSERT INTO task_events(event_id,task_id,seq,status,timestamp,payload) VALUES(?,?,1,'queued',?,?)")
            .bind(event.id.to_string()).bind(task.task_id.to_string()).bind(&at).bind(payload)
            .execute(&mut *tx).await?;
        // A2A context IDs are transport receipt identities, not Matrix rooms.
        // Keep the receipt intact without creating cross-transport projections.
        let matrix_context = context
            .filter(|value| matches!(value.transport.as_str(), "matrix" | "matrix-workflow"));
        sqlx::query("INSERT INTO task_admissions(task_id,state,revision,runtime_instance,reply_room,reply_thread_root,reply_event_id,monitor_room,monitor_generation,render_version,created_at,updated_at) VALUES(?,'enqueued',0,?,?,?,?,?,?,'v1',?,?)")
            .bind(task.task_id.to_string()).bind(runtime_instance)
            .bind(matrix_context.map(|value| value.room_id.as_str()))
            .bind(matrix_context.and_then(|value| value.thread_root.as_deref()))
            .bind(matrix_context.map(|value| value.reply_event_id.as_str()))
            .bind(matrix_context.and_then(|value| value.monitor_room.as_deref()))
            .bind(matrix_context.map(|value| i64::try_from(value.monitor_generation).unwrap_or(i64::MAX)))
            .bind(&at).bind(&at)
            .execute(&mut *tx).await?;
        if let Some(context) = context {
            let receipt = sqlx::query("UPDATE transport_receipts SET task_id=?,state='admitted',result_code='admitted',updated_at=? WHERE transport=? AND external_event_id=? AND state='reserved' AND task_id IS NULL")
                .bind(task.task_id.to_string()).bind(&at).bind(&context.transport)
                .bind(&context.external_event_id).execute(&mut *tx).await?;
            if receipt.rows_affected() != 1 {
                return Err(ReliabilityError::Malformed);
            }
        }
        if let Some(scope) = self.recovery.as_ref() {
            for (table, key) in [
                ("tasks", task.task_id.to_string()),
                ("task_events", event.id.to_string()),
                ("task_admissions", task.task_id.to_string()),
            ] {
                let identity = super::recovery_eligibility::writer::text_identity(table, &key)?;
                super::recovery_eligibility::writer::inserted(&mut tx, Some(scope), &identity)
                    .await?;
            }
            if let Some(context) = context {
                let identity = super::recovery_eligibility::writer::composite_text_identity(
                    "transport_receipts",
                    &[&context.transport, &context.external_event_id],
                )?;
                super::recovery_eligibility::writer::inserted(&mut tx, Some(scope), &identity)
                    .await?;
            }
        }
        tx.commit().await?;
        Ok(ReceiptOutcome::Inserted)
    }

    pub async fn ordinary_receipt_task(
        &self,
        transport: &str,
        external_event_id: &str,
    ) -> Result<Option<String>, ReliabilityError> {
        let row = sqlx::query("SELECT task_id,receipt_kind,state FROM transport_receipts WHERE transport=? AND external_event_id=?")
            .bind(transport).bind(external_event_id).fetch_optional(&self.pool).await?;
        match row {
            None => Ok(None),
            Some(row)
                if row.try_get::<String, _>("receipt_kind")? == "ordinary"
                    && row.try_get::<String, _>("state")? == "admitted" =>
            {
                Ok(row.try_get("task_id")?)
            }
            Some(_) => Err(ReliabilityError::Malformed),
        }
    }

    pub async fn prepare_delivery(
        &self,
        delivery_id: &str,
        task_id: &str,
        attempt: u32,
        target_endpoint: &str,
        now: &str,
    ) -> Result<(), ReliabilityError> {
        let mut tx =
            super::recovery_eligibility::writer::begin(&self.pool, self.recovery.as_ref()).await?;
        sqlx::query("INSERT INTO deliveries(delivery_id,task_id,attempt,target_endpoint_id,dispatched_at,acknowledged_at) VALUES(?,?,?,?,?,NULL)")
            .bind(delivery_id).bind(task_id).bind(i64::from(attempt)).bind(target_endpoint).bind(now)
            .execute(&mut *tx).await?;
        sqlx::query("INSERT INTO delivery_dispositions(delivery_id,task_id,attempt,state) VALUES(?,?,?,'prepared')")
            .bind(delivery_id).bind(task_id).bind(i64::from(attempt)).execute(&mut *tx).await?;
        for table in ["deliveries", "delivery_dispositions"] {
            let identity = super::recovery_eligibility::writer::text_identity(table, delivery_id)?;
            super::recovery_eligibility::writer::inserted(
                &mut tx,
                self.recovery.as_ref(),
                &identity,
            )
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn acknowledge_delivery(
        &self,
        delivery_id: &str,
        session_id: &str,
        now: &str,
    ) -> Result<bool, ReliabilityError> {
        let mut tx =
            super::recovery_eligibility::writer::begin(&self.pool, self.recovery.as_ref()).await?;
        let identity =
            super::recovery_eligibility::writer::text_identity("deliveries", delivery_id)?;
        let mutation = super::recovery_eligibility::writer::prepare_mutation(
            &mut tx,
            self.recovery.as_ref(),
            &identity,
        )
        .await?;
        let delivery = sqlx::query("UPDATE deliveries SET acknowledged_at=? WHERE delivery_id=? AND acknowledged_at IS NULL")
            .bind(now).bind(delivery_id).execute(&mut *tx).await?;
        super::recovery_eligibility::writer::complete_mutation(
            &mut tx,
            self.recovery.as_ref(),
            mutation,
        )
        .await?;
        let identity = super::recovery_eligibility::writer::text_identity(
            "delivery_dispositions",
            delivery_id,
        )?;
        let mutation = super::recovery_eligibility::writer::prepare_mutation(
            &mut tx,
            self.recovery.as_ref(),
            &identity,
        )
        .await?;
        let disposition = sqlx::query("UPDATE delivery_dispositions SET state='acknowledged',session_id=? WHERE delivery_id=? AND state='prepared'")
            .bind(session_id).bind(delivery_id).execute(&mut *tx).await?;
        if delivery.rows_affected() != disposition.rows_affected() {
            return Err(ReliabilityError::Malformed);
        }
        super::recovery_eligibility::writer::complete_mutation(
            &mut tx,
            self.recovery.as_ref(),
            mutation,
        )
        .await?;
        if delivery.rows_affected() == 0 {
            let acknowledged: Option<i64> = sqlx::query_scalar("SELECT 1 FROM delivery_dispositions WHERE delivery_id=? AND state='acknowledged' AND session_id=?")
                .bind(delivery_id).bind(session_id).fetch_optional(&mut *tx).await?;
            return Ok(acknowledged.is_some());
        }
        tx.commit().await?;
        Ok(true)
    }

    #[allow(dead_code)]
    pub(crate) async fn acknowledge_delivery_with_binding(
        &self,
        delivery_id: &str,
        session_id: &str,
        now: &str,
        binding: &SessionOwnerBinding,
    ) -> Result<bool, ReliabilityError> {
        if binding.delivery_id != delivery_id
            || binding.session_id_digest != SessionOwnerBinding::digest(session_id)
        {
            return Err(ReliabilityError::Malformed);
        }
        let mut tx =
            super::recovery_eligibility::writer::begin(&self.pool, self.recovery.as_ref()).await?;
        let workflow: i64 =
            sqlx::query_scalar("SELECT count(*) FROM agent_work_queue WHERE delivery_id=?")
                .bind(delivery_id)
                .fetch_one(&mut *tx)
                .await?;
        if workflow != 0 {
            return Err(ReliabilityError::WorkflowConflict);
        }
        let identity =
            super::recovery_eligibility::writer::text_identity("deliveries", delivery_id)?;
        let mutation = super::recovery_eligibility::writer::prepare_mutation(
            &mut tx,
            self.recovery.as_ref(),
            &identity,
        )
        .await?;
        let delivery = sqlx::query("UPDATE deliveries SET acknowledged_at=? WHERE delivery_id=? AND acknowledged_at IS NULL")
            .bind(now).bind(delivery_id).execute(&mut *tx).await?;
        super::recovery_eligibility::writer::complete_mutation(
            &mut tx,
            self.recovery.as_ref(),
            mutation,
        )
        .await?;
        let identity = super::recovery_eligibility::writer::text_identity(
            "delivery_dispositions",
            delivery_id,
        )?;
        let mutation = super::recovery_eligibility::writer::prepare_mutation(
            &mut tx,
            self.recovery.as_ref(),
            &identity,
        )
        .await?;
        let disposition = sqlx::query("UPDATE delivery_dispositions SET state='acknowledged',session_id=? WHERE delivery_id=? AND state='prepared'")
            .bind(session_id).bind(delivery_id).execute(&mut *tx).await?;
        if delivery.rows_affected() != disposition.rows_affected() {
            return Err(ReliabilityError::Malformed);
        }
        super::recovery_eligibility::writer::complete_mutation(
            &mut tx,
            self.recovery.as_ref(),
            mutation,
        )
        .await?;
        if delivery.rows_affected() == 0 {
            let acknowledged: Option<i64> = sqlx::query_scalar("SELECT 1 FROM delivery_dispositions WHERE delivery_id=? AND state='acknowledged' AND session_id=?")
                .bind(delivery_id).bind(session_id).fetch_optional(&mut *tx).await?;
            return Ok(acknowledged.is_some());
        }
        binding
            .validate_for_transaction()
            .map_err(|_| ReliabilityError::Malformed)?;
        sqlx::query("INSERT INTO session_owner_bindings (binding_id,task_id,delivery_id,attempt,session_id_digest,endpoint_id,conversation_id,cwd_digest,backend_id,runtime_instance,runtime_generation,resource_key,owner_fence,child_pid,child_starttime,executable_fingerprint,boot_id,domain_device,domain_inode,binding_revision,state,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")
            .bind(&binding.binding_id).bind(&binding.task_id).bind(&binding.delivery_id).bind(binding.attempt)
            .bind(&binding.session_id_digest).bind(&binding.endpoint_id).bind(&binding.conversation_id).bind(&binding.cwd_digest)
            .bind(&binding.backend_id).bind(&binding.runtime_instance).bind(binding.runtime_generation).bind(&binding.resource_key)
            .bind(binding.owner_fence).bind(binding.child_pid).bind(binding.child_starttime).bind(&binding.executable_fingerprint)
            .bind(&binding.boot_id).bind(binding.domain_device).bind(binding.domain_inode).bind(binding.binding_revision)
            .bind(binding.state).bind(&binding.created_at).bind(&binding.updated_at).execute(&mut *tx).await?;
        let identity = super::recovery_eligibility::writer::text_identity(
            "session_owner_bindings",
            &binding.binding_id,
        )?;
        super::recovery_eligibility::writer::inserted(&mut tx, self.recovery.as_ref(), &identity)
            .await?;
        tx.commit().await?;
        Ok(true)
    }

    /// Atomically acknowledges an ordinary leased ACP delivery together with
    /// its `acp-attempt-identity-v1` descriptor. The first acknowledgement
    /// validates the durable association, the admission runtime instance, the
    /// active (live and active) runtime with its current live generation, the
    /// persisted session ownership (endpoint and the task's conversation), and
    /// the exact active unexpired execution lease before any mutation; a
    /// missing or conflicting fact, or a SQL failure, rolls back the whole
    /// transaction. A committed exact duplicate is a read-only confirmation
    /// that verifies the persisted session, the non-empty delivery ACK, and the
    /// associated fields; it does not re-check the lease, grants no execution
    /// authority, and changes no timestamp, lineage, or successor lease. A
    /// conflicting identity or a pre-existing unbound acknowledgement is
    /// refused, never silently upgraded.
    pub(crate) async fn acknowledge_delivery_with_attempt_identity(
        &self,
        delivery_id: &str,
        session_id: &str,
        now: &str,
        identity: &crate::acp::AcpAttemptIdentity,
    ) -> Result<bool, ReliabilityError> {
        let stage = |stage: &str, result: &str, error_category: Option<&str>| {
            tracing::warn!(
                stage,
                result,
                error_category,
                task_id = %identity.task_id,
                delivery_id = %delivery_id,
                attempt = identity.attempt,
                owner = %identity.lease_owner,
                fence = identity.lease_fence,
                "acp ack writer stage"
            );
        };
        if !identity.validate()
            || identity.delivery_id != delivery_id
            || identity.session_digest != SessionOwnerBinding::digest(session_id)
        {
            stage(
                "validate-identity",
                "commit-result-unknown",
                Some("malformed"),
            );
            return Err(ReliabilityError::Malformed);
        }
        let fingerprint = identity.serialize().map_err(|_| {
            stage(
                "serialize-identity",
                "commit-result-unknown",
                Some("malformed"),
            );
            ReliabilityError::Malformed
        })?;
        let mut tx = writer::begin(&self.pool, self.recovery.as_ref())
            .await
            .map_err(|error| {
                stage("begin-transaction", "commit-result-unknown", Some("sql"));
                ReliabilityError::Sql(error)
            })?;
        // Read the disposition first. A committed exact duplicate is a read-only
        // confirmation: it does not re-check the (now possibly expired) lease and
        // grants no execution authority. Only a prepared disposition takes the
        // full validation and mutation path below.
        let existing: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT state,child_fingerprint FROM delivery_dispositions WHERE delivery_id=?",
        )
        .bind(delivery_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|error| {
            stage("read-disposition", "commit-result-unknown", Some("sql"));
            ReliabilityError::Sql(error)
        })?;
        let existing = existing.ok_or_else(|| {
            stage(
                "read-disposition",
                "commit-result-unknown",
                Some("malformed"),
            );
            ReliabilityError::Malformed
        })?;
        if existing.0 == "acknowledged" {
            // Committed. A read-only confirmation: verify the persisted
            // session, the non-empty delivery ACK, and the associated fields
            // before confirming. A conflicting identity or a pre-existing
            // unbound ACK is refused and never silently upgraded. No lease or
            // execution authority is read, and no timestamp, lineage, or
            // successor lease is changed.
            let committed: (
                Option<String>,
                Option<String>,
                String,
                i64,
                Option<String>,
                String,
            ) = sqlx::query_as(
                "SELECT d.session_id, d.child_fingerprint, d.task_id, d.attempt, \
                 dl.acknowledged_at, dl.target_endpoint_id \
                 FROM delivery_dispositions d \
                 JOIN deliveries dl ON dl.delivery_id = d.delivery_id \
                    AND dl.task_id = d.task_id AND dl.attempt = d.attempt \
                 JOIN tasks t ON t.task_id = d.task_id \
                 JOIN sessions s ON s.session_id = d.session_id \
                    AND s.endpoint_id = dl.target_endpoint_id \
                    AND s.conversation_id = t.conversation_id \
                 WHERE d.delivery_id=?",
            )
            .bind(delivery_id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or(ReliabilityError::Malformed)?;
            if committed.1.as_deref() != Some(fingerprint.as_str())
                || committed.0.as_deref() != Some(session_id)
                || committed.2 != identity.task_id
                || committed.3 != identity.attempt
                || committed.4.as_deref().is_none_or(str::is_empty)
                || committed.5 != identity.endpoint_id
            {
                stage(
                    "confirm-existing",
                    "commit-result-unknown",
                    Some("malformed"),
                );
                return Err(ReliabilityError::Malformed);
            }
            stage("confirm-existing", "confirmed-existing", None);
            return Ok(true);
        }
        if existing.0 != "prepared" {
            stage(
                "read-disposition",
                "commit-result-unknown",
                Some("malformed"),
            );
            return Err(ReliabilityError::Malformed);
        }
        // First ACK: validate the durable association, admission, the active
        // runtime, the persisted session ownership, and the exact active
        // unexpired lease before any mutation.
        let delivery_row = sqlx::query(
            "SELECT task_id,attempt,target_endpoint_id FROM deliveries WHERE delivery_id=?",
        )
        .bind(delivery_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|error| {
            stage("validate-association", "commit-result-unknown", Some("sql"));
            ReliabilityError::Sql(error)
        })?
        .ok_or_else(|| {
            stage(
                "validate-association",
                "commit-result-unknown",
                Some("malformed"),
            );
            ReliabilityError::Malformed
        })?;
        if delivery_row.try_get::<String, _>("task_id")? != identity.task_id
            || delivery_row.try_get::<i64, _>("attempt")? != identity.attempt
            || delivery_row.try_get::<String, _>("target_endpoint_id")? != identity.endpoint_id
        {
            stage(
                "validate-association",
                "commit-result-unknown",
                Some("malformed"),
            );
            return Err(ReliabilityError::Malformed);
        }
        // Validate the admission runtime instance.
        let admission: Option<String> =
            sqlx::query_scalar("SELECT runtime_instance FROM task_admissions WHERE task_id=?")
                .bind(&identity.task_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|error| {
                    stage("validate-admission", "commit-result-unknown", Some("sql"));
                    ReliabilityError::Sql(error)
                })?;
        if admission.as_deref() != Some(identity.runtime_instance.as_str()) {
            stage(
                "validate-admission",
                "commit-result-unknown",
                Some("malformed"),
            );
            return Err(ReliabilityError::Malformed);
        }
        // The runtime must be live and active, and the generation must be the
        // current live one. A stopped or fenced runtime cannot acknowledge.
        let generation: Option<i64> = sqlx::query_scalar(
            "SELECT e.runtime_generation FROM runtime_owner_evidence e \
             JOIN runtime_instances r USING(instance_token) \
             WHERE e.instance_token=? AND e.is_current=1 AND e.state='live' AND r.state='active'",
        )
        .bind(&identity.runtime_instance)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|error| {
            stage("validate-runtime", "commit-result-unknown", Some("sql"));
            ReliabilityError::Sql(error)
        })?;
        if generation != Some(identity.runtime_generation) {
            stage(
                "validate-runtime",
                "commit-result-unknown",
                Some("malformed"),
            );
            return Err(ReliabilityError::Malformed);
        }
        // The session must be persisted, owned by the delivery's endpoint, and
        // bound to the task's conversation. A session from a different
        // conversation on the same endpoint is refused.
        let session_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM sessions s \
             JOIN tasks t ON t.conversation_id = s.conversation_id \
             WHERE s.session_id=? AND s.endpoint_id=? AND t.task_id=?",
        )
        .bind(session_id)
        .bind(&identity.endpoint_id)
        .bind(&identity.task_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|error| {
            stage("validate-session", "commit-result-unknown", Some("sql"));
            ReliabilityError::Sql(error)
        })?;
        if session_rows != 1 {
            stage(
                "validate-session",
                "commit-result-unknown",
                Some("malformed"),
            );
            return Err(ReliabilityError::Malformed);
        }
        // Validate the exact active unexpired execution lease.
        let lease: i64 = sqlx::query_scalar("SELECT count(*) FROM execution_leases WHERE resource_key=? AND task_id=? AND owner_token=? AND fence=? AND state='active' AND expires_at>?")
            .bind(&identity.resource_key).bind(&identity.task_id).bind(&identity.lease_owner).bind(identity.lease_fence).bind(now)
            .fetch_one(&mut *tx).await
            .map_err(|error| {
                stage("validate-lease", "commit-result-unknown", Some("sql"));
                ReliabilityError::Sql(error)
            })?;
        if lease != 1 {
            stage("validate-lease", "commit-result-unknown", Some("malformed"));
            return Err(ReliabilityError::Malformed);
        }
        // Apply the ACK, session and child_fingerprint atomically with lineage.
        let identity_row = writer::text_identity("deliveries", delivery_id).inspect_err(|_| {
            stage("apply-ack", "commit-result-unknown", Some("malformed"));
        })?;
        let mutation = writer::prepare_mutation(&mut tx, self.recovery.as_ref(), &identity_row)
            .await
            .map_err(|error| {
                stage("apply-ack", "commit-result-unknown", Some("sql"));
                ReliabilityError::Sql(error)
            })?;
        let delivery = sqlx::query("UPDATE deliveries SET acknowledged_at=? WHERE delivery_id=? AND acknowledged_at IS NULL")
            .bind(now).bind(delivery_id).execute(&mut *tx).await
            .map_err(|error| {
                stage("apply-ack", "commit-result-unknown", Some("sql"));
                ReliabilityError::Sql(error)
            })?;
        writer::complete_mutation(&mut tx, self.recovery.as_ref(), mutation).await.map_err(|error| {
            stage("apply-ack", "commit-result-unknown", Some("sql"));
            ReliabilityError::Sql(error)
        })?;
        let identity_row = writer::text_identity("delivery_dispositions", delivery_id).inspect_err(|_| {
            stage("apply-ack", "commit-result-unknown", Some("malformed"));
        })?;
        let mutation =
            writer::prepare_mutation(&mut tx, self.recovery.as_ref(), &identity_row).await.map_err(|error| {
                stage("apply-ack", "commit-result-unknown", Some("sql"));
                ReliabilityError::Sql(error)
            })?;
        let disposition = sqlx::query("UPDATE delivery_dispositions SET state='acknowledged',session_id=?,child_fingerprint=? WHERE delivery_id=? AND state='prepared'")
            .bind(session_id).bind(&fingerprint).bind(delivery_id).execute(&mut *tx).await
            .map_err(|error| {
                stage("apply-ack", "commit-result-unknown", Some("sql"));
                ReliabilityError::Sql(error)
            })?;
        if delivery.rows_affected() != disposition.rows_affected() {
            stage("apply-ack", "commit-result-unknown", Some("malformed"));
            return Err(ReliabilityError::Malformed);
        }
        writer::complete_mutation(&mut tx, self.recovery.as_ref(), mutation)
            .await
            .map_err(|error| {
                stage("apply-ack", "commit-result-unknown", Some("sql"));
                ReliabilityError::Sql(error)
            })?;
        if delivery.rows_affected() == 0 {
            stage("apply-ack", "commit-result-unknown", Some("malformed"));
            return Err(ReliabilityError::Malformed);
        }
        tx.commit().await.map_err(|error| {
            stage("commit", "commit-result-unknown", Some("sql"));
            ReliabilityError::Sql(error)
        })?;
        stage("commit", "committed", None);
        Ok(true)
    }

    /// Reserve an external event exactly once. A duplicate returns the
    /// immutable winner and never changes routing or admission facts.
    pub async fn reserve_receipt(
        &self,
        transport: &str,
        external_event_id: &str,
        room_id: &str,
        receipt_kind: &str,
        route_kind: &str,
        now: &str,
    ) -> Result<ReceiptOutcome, ReliabilityError> {
        let mut tx =
            super::recovery_eligibility::writer::begin(&self.pool, self.recovery.as_ref()).await?;
        let result = sqlx::query(
            "INSERT INTO transport_receipts
             (transport,external_event_id,room_id,receipt_kind,route_kind,state,result_code,created_at,updated_at)
             VALUES (?,?,?,? ,?,'reserved','reserved',?,?)
             ON CONFLICT(transport,external_event_id) DO NOTHING",
        )
        .bind(transport)
        .bind(external_event_id)
        .bind(room_id)
        .bind(receipt_kind)
        .bind(route_kind)
        .bind(now)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        if result.rows_affected() == 1 {
            if let Some(scope) = self.recovery.as_ref() {
                let identity = super::recovery_eligibility::writer::composite_text_identity(
                    "transport_receipts",
                    &[transport, external_event_id],
                )?;
                super::recovery_eligibility::writer::inserted(&mut tx, Some(scope), &identity)
                    .await?;
            }
            tx.commit().await?;
            return Ok(ReceiptOutcome::Inserted);
        }
        let row = sqlx::query(
            "SELECT task_id,result_code FROM transport_receipts
             WHERE transport=? AND external_event_id=?",
        )
        .bind(transport)
        .bind(external_event_id)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(ReceiptOutcome::Replay {
            task_id: row.try_get("task_id")?,
            result_code: row.try_get("result_code")?,
        })
    }

    pub async fn update_receipt(
        &self,
        transport: &str,
        external_event_id: &str,
        state: &str,
        result_code: &str,
        task_id: Option<&str>,
        now: &str,
    ) -> Result<bool, ReliabilityError> {
        let mut tx =
            super::recovery_eligibility::writer::begin(&self.pool, self.recovery.as_ref()).await?;
        let mutation = if let Some(scope) = self.recovery.as_ref() {
            let identity = super::recovery_eligibility::writer::composite_text_identity(
                "transport_receipts",
                &[transport, external_event_id],
            )?;
            super::recovery_eligibility::writer::prepare_mutation(&mut tx, Some(scope), &identity)
                .await?
        } else {
            None
        };
        let result = sqlx::query(
            "UPDATE transport_receipts SET state=?,result_code=?,task_id=?,updated_at=?
             WHERE transport=? AND external_event_id=? AND state='reserved'",
        )
        .bind(state)
        .bind(result_code)
        .bind(task_id)
        .bind(now)
        .bind(transport)
        .bind(external_event_id)
        .execute(&mut *tx)
        .await?;
        if result.rows_affected() == 1 {
            super::recovery_eligibility::writer::complete_mutation(
                &mut tx,
                self.recovery.as_ref(),
                mutation,
            )
            .await?;
        }
        tx.commit().await?;
        Ok(result.rows_affected() == 1)
    }

    /// Atomically admits one authorized terminal-task retry and its command
    /// reply projection. Callers must supply fields copied from the immutable
    /// source task; this method never parses or accepts free-form command text.
    pub async fn admit_retry(
        &self,
        input: RetryTaskInput<'_>,
    ) -> Result<ReceiptOutcome, ReliabilityError> {
        let mut tx =
            super::recovery_eligibility::writer::begin(&self.pool, self.recovery.as_ref()).await?;
        let existing = sqlx::query("SELECT task_id,result_code FROM transport_receipts WHERE transport=? AND external_event_id=?")
            .bind(input.transport).bind(input.external_event_id).fetch_optional(&mut *tx).await?;
        if let Some(row) = existing {
            return Ok(ReceiptOutcome::Replay {
                task_id: row.try_get("task_id")?,
                result_code: row.try_get("result_code")?,
            });
        }
        let source = sqlx::query(
            "SELECT t.from_agent,t.to_agent,t.conversation_id,t.text,t.priority,
                    (SELECT status FROM task_events WHERE task_id=t.task_id ORDER BY seq DESC LIMIT 1) AS status
             FROM tasks t WHERE t.task_id=?",
        )
        .bind(input.source_task_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(ReliabilityError::NotTerminal)?;
        let status: Option<String> = source.try_get("status")?;
        if !matches!(
            status.as_deref(),
            Some("completed" | "failed" | "timed_out" | "cancelled")
        ) {
            return Err(ReliabilityError::NotTerminal);
        }
        let matches = source.try_get::<String, _>("from_agent")? == input.from_agent
            && source.try_get::<String, _>("to_agent")? == input.to_agent
            && source.try_get::<String, _>("conversation_id")? == input.conversation_id
            && source.try_get::<String, _>("text")? == input.text
            && source.try_get::<i64, _>("priority")? == input.priority;
        if !matches {
            return Err(ReliabilityError::SourceMismatch);
        }
        sqlx::query("INSERT INTO transport_receipts (transport,external_event_id,room_id,thread_ref,reply_event_id,conversation_id,task_id,source_task_id,retry_task_id,receipt_kind,route_kind,state,result_code,admin_actor,command_reply_body,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")
            .bind(input.transport).bind(input.external_event_id).bind(input.room_id)
            .bind(input.thread_root).bind(input.reply_event_id).bind(input.conversation_id)
            .bind(None::<String>).bind(input.source_task_id).bind(None::<String>)
            .bind("admin").bind("retry").bind("admitted")
            .bind("admitted").bind(input.admin_actor).bind(input.body)
            .bind(input.timestamp).bind(input.timestamp).execute(&mut *tx).await?;
        sqlx::query("INSERT INTO tasks (task_id,root_task_id,parent_task_id,from_agent,to_agent,conversation_id,reply_to,text,priority,depth,hops,deadline,version) VALUES (?,?,NULL,?,?,?,NULL,?,?,0,0,?,0)")
            .bind(input.task_id).bind(input.task_id).bind(input.from_agent).bind(input.to_agent)
            .bind(input.conversation_id).bind(input.text).bind(input.priority).bind(input.deadline)
            .execute(&mut *tx).await?;
        sqlx::query("UPDATE transport_receipts SET task_id=?,retry_task_id=? WHERE transport=? AND external_event_id=?")
            .bind(input.task_id).bind(input.task_id).bind(input.transport).bind(input.external_event_id)
            .execute(&mut *tx).await?;
        sqlx::query("INSERT INTO task_events (event_id,task_id,seq,status,timestamp,payload) VALUES (?,?,1,'queued',?,?)")
            .bind(input.event_id).bind(input.task_id).bind(input.timestamp).bind("{\"kind\":\"queued\"}").execute(&mut *tx).await?;
        sqlx::query("INSERT INTO task_admissions (task_id,state,revision,created_at,updated_at) VALUES (?,'ready',0,?,?)")
            .bind(input.task_id).bind(input.timestamp).bind(input.timestamp).execute(&mut *tx).await?;
        sqlx::query("INSERT INTO projection_outbox (source_kind,source_id,projection,transport,stable_txn_id,room_id,thread_root,reply_event_id,render_version,body,body_hash,state,attempt_count,created_at,updated_at) VALUES ('transport_receipt',?,?,?,?,?,?,?,'v1',?,?,'pending',0,?,?)")
            .bind(format!("{}:{}", input.transport, input.external_event_id)).bind("command_reply")
            .bind(input.transport).bind(input.stable_txn_id).bind(input.room_id)
            .bind(input.thread_root).bind(input.reply_event_id)
            .bind(input.body)
            .bind(Uuid::new_v5(&OUTBOX_BODY_NAMESPACE, input.body.as_bytes()).to_string())
            .bind(input.timestamp).bind(input.timestamp).execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(ReceiptOutcome::Inserted)
    }

    pub async fn claim_admission(
        &self,
        task_id: &str,
        revision: i64,
        runtime_instance: Option<&str>,
        now: &str,
    ) -> Result<bool, ReliabilityError> {
        let result=sqlx::query("UPDATE task_admissions SET state='enqueued',revision=revision+1,runtime_instance=?,updated_at=? WHERE task_id=? AND state='ready' AND revision=?")
            .bind(runtime_instance).bind(now).bind(task_id).bind(revision).execute(&self.pool).await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn reclaim_stopped_admission(
        &self,
        task_id: &str,
        revision: i64,
        runtime_instance: &str,
        now: &str,
    ) -> Result<bool, ReliabilityError> {
        let result=sqlx::query("UPDATE task_admissions SET revision=revision+1,runtime_instance=?,updated_at=? WHERE task_id=? AND state='enqueued' AND revision=? AND runtime_instance IN (SELECT instance_token FROM runtime_instances WHERE state='stopped')")
            .bind(runtime_instance).bind(now).bind(task_id).bind(revision).execute(&self.pool).await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn release_admission(
        &self,
        task_id: &str,
        revision: i64,
        now: &str,
    ) -> Result<bool, ReliabilityError> {
        let result=sqlx::query("UPDATE task_admissions SET state='ready',revision=revision+1,updated_at=? WHERE task_id=? AND state='enqueued' AND revision=?")
            .bind(now).bind(task_id).bind(revision).execute(&self.pool).await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn ready_admissions(
        &self,
        limit: u32,
    ) -> Result<Vec<(String, i64)>, ReliabilityError> {
        let rows = sqlx::query(
            "SELECT task_id,revision FROM task_admissions WHERE state='ready' ORDER BY created_at LIMIT ?",
        )
        .bind(i64::from(limit))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| Ok((row.try_get("task_id")?, row.try_get("revision")?)))
            .collect()
    }

    pub async fn begin_runtime(
        &self,
        token: &str,
        fingerprint: &str,
        now: &str,
    ) -> Result<bool, ReliabilityError> {
        let mut transaction =
            super::recovery_eligibility::writer::begin(&self.pool, self.recovery.as_ref()).await?;
        let result=sqlx::query("INSERT INTO runtime_instances(instance_token,started_at,heartbeat_at,state,process_fingerprint) SELECT ?,?,?,'active',? WHERE NOT EXISTS (SELECT 1 FROM runtime_instances WHERE state IN ('active','stopping')) ON CONFLICT DO NOTHING")
            .bind(token).bind(now).bind(now).bind(fingerprint).execute(&mut *transaction).await?;
        if result.rows_affected() == 1 {
            let identity =
                super::recovery_eligibility::writer::text_identity("runtime_instances", token)?;
            super::recovery_eligibility::writer::inserted(
                &mut transaction,
                self.recovery.as_ref(),
                &identity,
            )
            .await?;
        }
        transaction.commit().await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn stopping_runtime(&self, token: &str, now: &str) -> Result<bool, ReliabilityError> {
        if super::recovery_eligibility::writer::is_refused(&self.pool).await? {
            return super::recovery_eligibility::writer::stopping_runtime(
                &self.pool,
                self.recovery.as_ref(),
                token,
                now,
            )
            .await
            .map_err(Into::into);
        }
        let mut transaction =
            super::recovery_eligibility::writer::begin(&self.pool, self.recovery.as_ref()).await?;
        let identity =
            super::recovery_eligibility::writer::text_identity("runtime_instances", token)?;
        let mutation = super::recovery_eligibility::writer::prepare_mutation(
            &mut transaction,
            self.recovery.as_ref(),
            &identity,
        )
        .await?;
        let result=sqlx::query("UPDATE runtime_instances SET state='stopping',heartbeat_at=? WHERE instance_token=? AND state='active'")
            .bind(now).bind(token).execute(&mut *transaction).await?;
        if result.rows_affected() != 1 {
            return Ok(false);
        }
        super::recovery_eligibility::writer::complete_mutation(
            &mut transaction,
            self.recovery.as_ref(),
            mutation,
        )
        .await?;
        let current: Option<i64> = sqlx::query_scalar("SELECT evidence_revision FROM runtime_owner_evidence WHERE instance_token=? AND is_current=1 AND state='live'")
            .bind(token).fetch_optional(&mut *transaction).await?;
        if let Some(revision) = current {
            let next = revision.checked_add(1).ok_or(ReliabilityError::Malformed)?;
            let identity =
                owner_lifecycle::evidence_identity(&mut transaction, token, revision).await?;
            let mutation = super::recovery_eligibility::writer::prepare_mutation(
                &mut transaction,
                self.recovery.as_ref(),
                &identity,
            )
            .await?;
            sqlx::query("UPDATE runtime_owner_evidence SET is_current=0 WHERE instance_token=? AND is_current=1")
                .bind(token).execute(&mut *transaction).await?;
            super::recovery_eligibility::writer::complete_mutation(
                &mut transaction,
                self.recovery.as_ref(),
                mutation,
            )
            .await?;
            sqlx::query("INSERT INTO runtime_owner_evidence(instance_token,runtime_generation,evidence_revision,state,pid,proc_starttime,process_fingerprint,boot_id,boottime_ns,captured_at,barrier_epoch,barrier_state,in_flight_spawns,child_scan_state,child_snapshot,is_current,max_age_seconds) SELECT instance_token,runtime_generation,?,'scan_pending',pid,proc_starttime,process_fingerprint,boot_id,boottime_ns,captured_at,barrier_epoch,barrier_state,in_flight_spawns,child_scan_state,child_snapshot,1,max_age_seconds FROM runtime_owner_evidence WHERE instance_token=? AND evidence_revision=?")
                .bind(next).bind(token).bind(revision).execute(&mut *transaction).await?;
            let identity =
                owner_lifecycle::evidence_identity(&mut transaction, token, next).await?;
            super::recovery_eligibility::writer::inserted(
                &mut transaction,
                self.recovery.as_ref(),
                &identity,
            )
            .await?;
        }
        transaction.commit().await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn classify_admissions(
        &self,
        _limit: u32,
    ) -> Result<AdmissionRecovery, ReliabilityError> {
        let (mut transaction, contained) =
            super::recovery_eligibility::writer::begin_contained_read(
                &self.pool,
                self.recovery.as_ref(),
            )
            .await?;
        let result = async {
            let rows=sqlx::query("SELECT a.task_id,a.revision,a.state,r.state AS owner_state,EXISTS(SELECT 1 FROM transport_receipts receipt WHERE receipt.transport='offline-admission-hold' AND receipt.external_event_id=a.task_id AND receipt.task_id=a.task_id AND receipt.receipt_kind='admin' AND receipt.route_kind='unknown-dispatch-hold-v1' AND receipt.state='rejected' AND receipt.result_code='unknown-preserved:'||a.runtime_instance||':'||a.revision) AS explicit_hold FROM task_admissions a LEFT JOIN runtime_instances r ON r.instance_token=a.runtime_instance WHERE a.state!='terminal' ORDER BY a.created_at")
                .fetch_all(&mut *transaction).await?;
            let mut result = AdmissionRecovery {
                eligible: Vec::new(),
                covered: Vec::new(),
                blocked: false,
            };
            for row in rows {
                let task: String = row.try_get("task_id")?;
                let revision: i64 = row.try_get("revision")?;
                let state: String = row.try_get("state")?;
                let owner: Option<String> = row.try_get("owner_state")?;
                if state == "recovery_needed" {
                    if contained.as_ref().is_some_and(|set| set.task(&task))
                        || (row.try_get::<bool, _>("explicit_hold")? && owner.as_deref() == Some("stopped")) {
                        result.covered.push(task);
                    }
                    continue;
                }
                result.covered.push(task.clone());
                if state == "ready" || (state == "enqueued" && owner.as_deref() == Some("stopped")) {
                    result.eligible.push((task, revision));
                } else {
                    tracing::error!(task_id = %task, stage = "admission-recovery", category = "unresolved-admission", state, revision, owner_state = owner.as_deref().unwrap_or("missing"), replay = false, "startup blocked; preserve unknown work and use exact-scope recovery");
                    result.blocked = true;
                }
            }
            Ok::<_, ReliabilityError>(result)
        }.await;
        transaction.rollback().await?;
        result
    }
}

#[cfg(test)]
mod reap_pause_tests {
    use super::*;
    use crate::storage::{connect, migrate};

    async fn fixture() -> (
        ReliabilityStore,
        SqlitePool,
        String,
        String,
        String,
        std::path::PathBuf,
    ) {
        let path = std::env::temp_dir().join(format!("t022-reap-{}.db", Uuid::now_v7()));
        let pool = connect(path.clone()).await.unwrap();
        migrate(&pool).await.unwrap();
        let endpoint = Uuid::now_v7().to_string();
        let conversation = Uuid::now_v7().to_string();
        let task = Uuid::now_v7().to_string();
        sqlx::query("INSERT INTO agents(endpoint_id,agent_id,transport,enabled,address_json,capabilities_json) VALUES(?,?,'acp',1,NULL,'[]')").bind(&endpoint).bind(&endpoint).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO conversations(conversation_id,transport,external_id,thread_ref,participants_json) VALUES (?,NULL,NULL,NULL,'[]')").bind(&conversation).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO tasks(task_id,root_task_id,from_agent,to_agent,conversation_id,text,priority,depth,hops,version) VALUES (?,?,?, ?,?,'x',5,0,0,0)").bind(&task).bind(&task).bind(&endpoint).bind(&endpoint).bind(&conversation).execute(&pool).await.unwrap();
        let delivery = Uuid::now_v7().to_string();
        sqlx::query("INSERT INTO deliveries(delivery_id,task_id,attempt,target_endpoint_id,dispatched_at) VALUES(?,?,1,?,?)").bind(&delivery).bind(&task).bind(&endpoint).bind("2026-09-20T00:00:00Z").execute(&pool).await.unwrap();
        (
            ReliabilityStore::new(pool.clone()),
            pool,
            task,
            delivery,
            endpoint,
            path,
        )
    }

    #[tokio::test]
    async fn forged_resource_binding_is_rejected() {
        let (store, pool, task, delivery, endpoint, _) = fixture().await;
        let q = store
            .reserve_queue(
                &task,
                &delivery,
                &endpoint,
                "room",
                None,
                &endpoint,
                "i",
                "h",
                2,
                "2026-09-20T00:00:00Z",
            )
            .await
            .unwrap();
        sqlx::query("UPDATE agent_work_queue SET state='running',runtime_owner='owner',owner_fence=7,send_started=1 WHERE queue_id=?").bind(&q.queue_id).execute(&pool).await.unwrap();
        assert!(matches!(
            store
                .pause_task_after_reap(&task, "forged", "owner", 7, "2026-09-20T00:00:01Z")
                .await,
            Err(ReliabilityError::WorkflowConflict)
        ));
    }

    #[tokio::test]
    async fn released_lease_allows_running_pause() {
        let (store, pool, task, delivery, endpoint, _) = fixture().await;
        let q = store
            .reserve_queue(
                &task,
                &delivery,
                &endpoint,
                "room",
                None,
                &endpoint,
                "i2",
                "h",
                2,
                "2026-09-20T00:00:00Z",
            )
            .await
            .unwrap();
        sqlx::query("UPDATE agent_work_queue SET state='running',runtime_owner='owner',owner_fence=7,send_started=1 WHERE queue_id=?").bind(&q.queue_id).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO execution_leases(resource_key,task_id,owner_token,fence,state,acquired_at,heartbeat_at,expires_at) VALUES('resource',?,?,7,'released',?,?,?)").bind(&task).bind("owner").bind("x").bind("x").bind("x").execute(&pool).await.unwrap();
        assert_eq!(
            store
                .pause_task_after_reap(&task, "resource", "owner", 7, "2026-09-20T00:00:01Z")
                .await
                .unwrap(),
            "paused"
        );
    }

    #[tokio::test]
    async fn acknowledge_binding_rolls_back_on_insert_failure_after_reopen() {
        let (store, pool, task, delivery, endpoint, path) = fixture().await;
        let conversation: String =
            sqlx::query_scalar("SELECT conversation_id FROM tasks WHERE task_id=?")
                .bind(&task)
                .fetch_one(&pool)
                .await
                .unwrap();
        let runtime = Uuid::now_v7().to_string();
        sqlx::query("INSERT INTO runtime_instances(instance_token,started_at,heartbeat_at,state,process_fingerprint) VALUES(?,?,?,'stopped','fp')")
            .bind(&runtime).bind("2026-09-20T00:00:00Z").bind("2026-09-20T00:00:01Z")
            .execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO delivery_dispositions(delivery_id,task_id,attempt,state) VALUES(?,?,1,'prepared')")
            .bind(&delivery).bind(&task).execute(&pool).await.unwrap();
        sqlx::query("CREATE TRIGGER fail_session_owner_binding BEFORE INSERT ON session_owner_bindings BEGIN SELECT RAISE(ABORT, 'injected binding failure'); END")
            .execute(&pool).await.unwrap();

        let binding = SessionOwnerBinding {
            binding_id: Uuid::now_v7().to_string(),
            task_id: task.clone(),
            delivery_id: delivery.clone(),
            attempt: 1,
            session_id_digest: SessionOwnerBinding::digest("session"),
            endpoint_id: endpoint.clone(),
            conversation_id: conversation,
            cwd_digest: "c".repeat(64),
            backend_id: "backend".into(),
            runtime_instance: runtime,
            runtime_generation: 1,
            resource_key: "resource".into(),
            owner_fence: 1,
            child_pid: 1,
            child_starttime: 1,
            executable_fingerprint: "exe".into(),
            boot_id: "boot".into(),
            domain_device: 1,
            domain_inode: 1,
            binding_revision: 1,
            state: "bound",
            created_at: "now".into(),
            updated_at: "now".into(),
        };
        assert!(
            store
                .acknowledge_delivery_with_binding(&delivery, "session", "now", &binding)
                .await
                .is_err()
        );
        pool.close().await;

        let reopened = connect(path.clone()).await.unwrap();
        let acknowledged: Option<String> =
            sqlx::query_scalar("SELECT acknowledged_at FROM deliveries WHERE delivery_id=?")
                .bind(&delivery)
                .fetch_one(&reopened)
                .await
                .unwrap();
        let disposition: String =
            sqlx::query_scalar("SELECT state FROM delivery_dispositions WHERE delivery_id=?")
                .bind(&delivery)
                .fetch_one(&reopened)
                .await
                .unwrap();
        let binding_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM session_owner_bindings WHERE delivery_id=?")
                .bind(&delivery)
                .fetch_one(&reopened)
                .await
                .unwrap();
        assert!(acknowledged.is_none());
        assert_eq!(disposition, "prepared");
        assert_eq!(binding_count, 0);
        reopened.close().await;
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn owner_evidence_start_heartbeat_and_finalizer_path() {
        let path = std::env::temp_dir().join(format!("t096-owner-{}.db", Uuid::now_v7()));
        let pool = connect(path.clone()).await.unwrap();
        migrate(&pool).await.unwrap();
        let store = ReliabilityStore::new(pool.clone());
        let token = Uuid::now_v7().to_string();
        let now = Utc::now().to_rfc3339();
        let evidence = RuntimeOwnerEvidence {
            pid: 1,
            proc_starttime: 1,
            boot_id: "boot".into(),
            boottime_ns: 1,
        };
        assert!(
            store
                .begin_runtime_with_evidence(&token, "fp", &now, &evidence)
                .await
                .unwrap()
        );
        let later = Utc::now().to_rfc3339();
        assert!(
            store
                .publish_owner_heartbeat(
                    &token,
                    "fp",
                    &later,
                    &RuntimeOwnerEvidence {
                        boottime_ns: 2,
                        ..evidence
                    }
                )
                .await
                .unwrap()
        );
        sqlx::query("UPDATE runtime_owner_evidence SET barrier_state='closed_joined' WHERE instance_token=? AND is_current=1").bind(&token).execute(&pool).await.unwrap();
        sqlx::query("UPDATE runtime_instances SET state='stopping' WHERE instance_token=?")
            .bind(&token)
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            !store
                .publish_runtime_reaped(
                    &token,
                    &later,
                    0,
                    "{\"outcome\":\"complete\",\"children\":[]}"
                )
                .await
                .unwrap()
        );
        let state: String =
            sqlx::query_scalar("SELECT state FROM runtime_instances WHERE instance_token=?")
                .bind(&token)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(state, "stopping");
        pool.close().await;
        let _ = std::fs::remove_file(path);
    }

    #[test]
    fn owner_clock_rejects_missing_boot_or_monotonic_sample() {
        let evidence = RuntimeOwnerEvidence {
            pid: 1,
            proc_starttime: 1,
            boot_id: String::new(),
            boottime_ns: 0,
        };
        assert!(!valid_owner_clock(&evidence, "2026-10-19T00:00:00Z"));
    }

    #[test]
    fn owner_clock_rejects_malformed_timestamp() {
        let evidence = RuntimeOwnerEvidence {
            pid: 1,
            proc_starttime: 1,
            boot_id: "boot".into(),
            boottime_ns: 1,
        };
        assert!(!valid_owner_clock(&evidence, "not-a-timestamp"));
    }

    #[test]
    fn owner_clock_rejects_future_skew_and_boot_mismatch() {
        let evidence = RuntimeOwnerEvidence {
            pid: 1,
            proc_starttime: 1,
            boot_id: "boot".into(),
            boottime_ns: 1,
        };
        assert!(!valid_owner_clock(
            &evidence,
            &(Utc::now() + chrono::Duration::seconds(30)).to_rfc3339()
        ));
        assert!(!boot_identity_matches("boot-a", "boot-b"));
    }

    #[test]
    fn owner_clock_rejects_monotonic_rollback() {
        assert!(!boottime_monotonic(20, 19));
        assert!(boottime_monotonic(20, 20));
    }
}
