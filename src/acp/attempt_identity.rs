//! The typed identity record persisted with an ordinary leased ACP
//! acknowledgement.
//!
//! `acp-attempt-identity-v1` binds one delivery attempt to the exact runtime
//! instance, execution lease and spawned child that accepted it. It is identity
//! only: it never proves reap, containment, or an external outcome, and it is
//! never a substitute for the queue-path `session_owner_bindings` row.

use serde::{Deserialize, Serialize};

/// The immutable execution-lease facts captured from the acquired lease before
/// the ACP delivery entry. The lease owner is an independently generated token
/// and is deliberately kept distinct from the runtime instance token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LeaseDeliveryIdentity {
    pub resource: String,
    pub owner: String,
    pub fence: u64,
}

/// `acp-attempt-identity-v1`: the typed descriptor stored in
/// `delivery_dispositions.child_fingerprint` for an ordinary leased ACP
/// acknowledgement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct AcpAttemptIdentity {
    schema: &'static str,
    pub(crate) task_id: String,
    pub(crate) delivery_id: String,
    pub(crate) attempt: i64,
    pub(crate) endpoint_id: String,
    pub(crate) session_digest: String,
    pub(crate) runtime_instance: String,
    pub(crate) runtime_generation: i64,
    pub(crate) resource_key: String,
    pub(crate) lease_owner: String,
    pub(crate) lease_fence: i64,
    pub(crate) child_pid: i64,
    pub(crate) child_starttime: i64,
    pub(crate) boot_id: String,
    pub(crate) executable_fingerprint: String,
    pub(crate) domain_device: i64,
    pub(crate) domain_inode: i64,
}

impl AcpAttemptIdentity {
    pub(crate) const SCHEMA: &'static str = "acp-attempt-identity-v1";

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        task_id: String,
        delivery_id: String,
        attempt: i64,
        endpoint_id: String,
        session_digest: String,
        runtime_instance: String,
        runtime_generation: i64,
        resource_key: String,
        lease_owner: String,
        lease_fence: i64,
        child_pid: i64,
        child_starttime: i64,
        boot_id: String,
        executable_fingerprint: String,
        domain_device: i64,
        domain_inode: i64,
    ) -> Self {
        Self {
            schema: Self::SCHEMA,
            task_id,
            delivery_id,
            attempt,
            endpoint_id,
            session_digest,
            runtime_instance,
            runtime_generation,
            resource_key,
            lease_owner,
            lease_fence,
            child_pid,
            child_starttime,
            boot_id,
            executable_fingerprint,
            domain_device,
            domain_inode,
        }
    }

    /// Structural validation only. The writer re-checks every fact against the
    /// durable rows; this guard rejects a descriptor that could never match.
    pub(crate) fn validate(&self) -> bool {
        self.schema == Self::SCHEMA
            && !self.task_id.is_empty()
            && !self.delivery_id.is_empty()
            && self.attempt >= 1
            && !self.endpoint_id.is_empty()
            && self.session_digest.len() == 64
            && !self.runtime_instance.is_empty()
            && self.runtime_generation >= 1
            && !self.resource_key.is_empty()
            && !self.lease_owner.is_empty()
            && self.lease_fence >= 1
            && self.child_pid >= 1
            && !self.boot_id.is_empty()
            && !self.executable_fingerprint.is_empty()
            && self.domain_device >= 0
            && self.domain_inode >= 0
    }

    pub(crate) fn serialize(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }
}
