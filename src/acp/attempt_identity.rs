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
    schema: String,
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
            schema: Self::SCHEMA.to_owned(),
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

impl TryFrom<&str> for AcpAttemptIdentity {
    type Error = &'static str;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        let identity: Self = serde_json::from_str(value).map_err(|_| Self::ERROR)?;
        if !identity.validate()
            || identity.child_starttime <= 0
            || !identity
                .session_digest
                .bytes()
                .all(|b| b.is_ascii_hexdigit())
        {
            return Err(Self::ERROR);
        }
        Ok(identity)
    }
}

impl AcpAttemptIdentity {
    const ERROR: &'static str = "invalid-acp-attempt-identity";
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_identity() -> AcpAttemptIdentity {
        AcpAttemptIdentity::new(
            "task-1".to_owned(),
            "delivery-1".to_owned(),
            1,
            "endpoint-1".to_owned(),
            "a".repeat(64),
            "runtime-instance-1".to_owned(),
            1,
            "resource-1".to_owned(),
            "lease-owner-1".to_owned(),
            1,
            100,
            1,
            "boot-1".to_owned(),
            "exec-fp-1".to_owned(),
            0,
            0,
        )
    }

    #[test]
    fn r141_g5_identity_owned_round_trip() {
        let original = valid_identity();
        let serialized = original.serialize().expect("serialize");
        let input = serialized.clone();
        let decoded = AcpAttemptIdentity::try_from(input.as_str())
            .expect("owned decode");
        drop(input);
        assert_eq!(decoded, original);
        let reserialized = decoded.serialize().expect("reserialize");
        assert_eq!(reserialized, serialized);
    }

    #[test]
    fn r141_g5_identity_invalid_records() {
        let err = AcpAttemptIdentity::ERROR;

        // Malformed JSON
        assert_eq!(
            AcpAttemptIdentity::try_from("not json"),
            Err(err)
        );

        // Wrong schema
        let mut json = valid_identity().serialize().unwrap();
        json = json.replace("acp-attempt-identity-v1", "wrong-schema");
        assert_eq!(AcpAttemptIdentity::try_from(json.as_str()), Err(err));

        // Missing required lease_owner
        let json = valid_identity().serialize().unwrap();
        let json = json.replace("\"lease_owner\":\"lease-owner-1\"", "");
        assert_eq!(AcpAttemptIdentity::try_from(json.as_str()), Err(err));

        // Duplicate schema field
        let json = valid_identity().serialize().unwrap();
        let json = json.replace(
            "\"schema\":\"acp-attempt-identity-v1\"",
            "\"schema\":\"acp-attempt-identity-v1\",\"schema\":\"acp-attempt-identity-v1\"",
        );
        assert_eq!(AcpAttemptIdentity::try_from(json.as_str()), Err(err));

        // Wrong field type (attempt as string)
        let json = valid_identity().serialize().unwrap();
        let json = json.replace("\"attempt\":1", "\"attempt\":\"1\"");
        assert_eq!(AcpAttemptIdentity::try_from(json.as_str()), Err(err));

        // Non-hex 64-byte digest
        let mut id = valid_identity();
        id.session_digest = "g".repeat(64);
        let json = id.serialize().unwrap();
        assert_eq!(AcpAttemptIdentity::try_from(json.as_str()), Err(err));

        // Zero child_starttime
        let mut id = valid_identity();
        id.child_starttime = 0;
        let json = id.serialize().unwrap();
        assert_eq!(AcpAttemptIdentity::try_from(json.as_str()), Err(err));

        // Negative child_starttime
        let mut id = valid_identity();
        id.child_starttime = -1;
        let json = id.serialize().unwrap();
        assert_eq!(AcpAttemptIdentity::try_from(json.as_str()), Err(err));

        // Zero fence
        let mut id = valid_identity();
        id.lease_fence = 0;
        let json = id.serialize().unwrap();
        assert_eq!(AcpAttemptIdentity::try_from(json.as_str()), Err(err));

        // Zero generation
        let mut id = valid_identity();
        id.runtime_generation = 0;
        let json = id.serialize().unwrap();
        assert_eq!(AcpAttemptIdentity::try_from(json.as_str()), Err(err));

        // Zero attempt
        let mut id = valid_identity();
        id.attempt = 0;
        let json = id.serialize().unwrap();
        assert_eq!(AcpAttemptIdentity::try_from(json.as_str()), Err(err));

        // Zero PID
        let mut id = valid_identity();
        id.child_pid = 0;
        let json = id.serialize().unwrap();
        assert_eq!(AcpAttemptIdentity::try_from(json.as_str()), Err(err));

        // Empty runtime instance
        let mut id = valid_identity();
        id.runtime_instance = String::new();
        let json = id.serialize().unwrap();
        assert_eq!(AcpAttemptIdentity::try_from(json.as_str()), Err(err));

        // Empty lease owner
        let mut id = valid_identity();
        id.lease_owner = String::new();
        let json = id.serialize().unwrap();
        assert_eq!(AcpAttemptIdentity::try_from(json.as_str()), Err(err));

        // Empty boot_id
        let mut id = valid_identity();
        id.boot_id = String::new();
        let json = id.serialize().unwrap();
        assert_eq!(AcpAttemptIdentity::try_from(json.as_str()), Err(err));

        // Empty executable fingerprint
        let mut id = valid_identity();
        id.executable_fingerprint = String::new();
        let json = id.serialize().unwrap();
        assert_eq!(AcpAttemptIdentity::try_from(json.as_str()), Err(err));

        // Negative domain device
        let mut id = valid_identity();
        id.domain_device = -1;
        let json = id.serialize().unwrap();
        assert_eq!(AcpAttemptIdentity::try_from(json.as_str()), Err(err));

        // Negative domain inode
        let mut id = valid_identity();
        id.domain_inode = -1;
        let json = id.serialize().unwrap();
        assert_eq!(AcpAttemptIdentity::try_from(json.as_str()), Err(err));
    }
}
