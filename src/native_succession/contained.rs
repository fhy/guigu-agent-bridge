//! Authenticated containment facts; read and use within one stable transaction.
use super::{history, post_ack::inputs::Inputs, state};
use crate::storage::recovery_eligibility::{EffectDomain, EligibilityContext, writer};
use sqlx::SqliteConnection;

pub(crate) struct Contained {
    entries: Vec<Inputs>,
}

impl Contained {
    pub(crate) fn queue(&self, queue: &str, task: &str, delivery: &str, revision: i64) -> bool {
        self.entries.iter().any(|entry| {
            entry.workflow.as_ref().is_some_and(|w| {
                w.queue_id().ok().as_deref() == Some(queue)
                    && w.identity.task_id == task
                    && w.identity.delivery_id == delivery
                    && w.queue.integer("revision").ok() == Some(revision)
            })
        })
    }
    pub(crate) fn binding(
        &self,
        b: &crate::storage::session_owner_binding::SessionOwnerBinding,
    ) -> bool {
        self.entries.iter().any(|entry| {
            entry.workflow.as_ref().is_some_and(|w| {
                w.binding.text("binding_id").ok().flatten().as_deref()
                    == Some(b.binding_id.as_str())
                    && w.binding.integer("binding_revision").ok() == Some(b.binding_revision)
                    && w.identity.task_id == b.task_id
                    && w.identity.delivery_id == b.delivery_id
                    && w.identity.attempt == b.attempt
            })
        })
    }
    pub(crate) fn released(&self, task: &str, owner: &str, resource: &str, fence: i64) -> bool {
        self.entries.iter().any(|entry| {
            entry.workflow.is_some()
                && entry.attempt.identity.task_id == task
                && entry.attempt.identity.lease_owner == owner
                && entry.attempt.identity.resource_key == resource
                && entry.attempt.identity.lease_fence == fence
        })
    }

    pub(crate) fn owner(&self, token: &str) -> Option<&Inputs> {
        self.entries
            .iter()
            .find(|entry| entry.attempt.identity.runtime_instance == token)
    }

    pub(crate) fn session(&self, session: &str) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.attempt.session_id == session)
    }

    pub(crate) fn delivery(&self, delivery: &str, task: &str) -> bool {
        self.entries.iter().any(|entry| {
            entry.attempt.identity.delivery_id == delivery && entry.attempt.identity.task_id == task
        })
    }

    pub(crate) fn task(&self, task: &str) -> bool {
        self.entries
            .iter()
            .any(|entry| entry.attempt.identity.task_id == task)
    }
}

pub(crate) async fn read(
    c: &mut SqliteConnection,
    context: &EligibilityContext,
) -> state::Result<Contained> {
    if !matches!(context, EligibilityContext::NonAdmin {
        generation, matrix_enabled: true, matrix_operation: Some(operation), ..
    } if !generation.is_empty() && !operation.is_empty())
    {
        return Err(state::refuse("post-ack-contained-set"));
    }
    let scope = writer::RecoveryScope::new(context.clone(), EffectDomain::Local, None);
    writer::validate_scope(c, Some(&scope)).await?;
    let tokens: Vec<String> = sqlx::query_scalar("SELECT r.instance_token FROM runtime_instances r JOIN runtime_owner_evidence e USING(instance_token) WHERE r.state='stopped' AND e.is_current=1 AND e.state='observing' AND e.barrier_state='open' ORDER BY r.instance_token")
        .fetch_all(&mut *c).await?;
    let mut entries: Vec<Inputs> = Vec::new();
    for token in tokens {
        if let Some(after) = history::read_contained(c, &token, context).await? {
            let id = &after.attempt.identity;
            if entries.iter().any(|entry| {
                entry.attempt.identity.task_id == id.task_id
                    || entry.attempt.identity.delivery_id == id.delivery_id
            }) {
                return Err(state::refuse("post-ack-contained-set"));
            }
            entries.push(after);
        }
    }
    Ok(Contained { entries })
}
