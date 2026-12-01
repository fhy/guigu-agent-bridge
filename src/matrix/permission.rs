use std::collections::BTreeMap;

use crate::models::EndpointId;

#[derive(Debug, Clone, Default)]
pub struct PermissionPolicy {
    users: BTreeMap<String, Option<EndpointId>>,
}

impl PermissionPolicy {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn allow_user(mut self, user_id: impl Into<String>) -> Self {
        self.users.insert(user_id.into(), None);
        self
    }
    pub fn allow_user_for(mut self, user_id: impl Into<String>, target: EndpointId) -> Self {
        self.users.insert(user_id.into(), Some(target));
        self
    }
    pub fn permits(&self, user_id: &str, target: EndpointId) -> bool {
        self.users
            .get(user_id)
            .is_some_and(|allowed| allowed.is_none_or(|id| id == target))
    }

    pub(crate) fn permits_unrouted(&self, user_id: &str) -> bool {
        matches!(self.users.get(user_id), Some(None))
    }
}

/// Workflow authority is explicitly configured, never inferred from chat/admin access.
#[derive(Debug, Clone, Default)]
pub struct WorkflowPrincipalPolicy {
    principals: BTreeMap<String, crate::models::AuthenticatedWorkflowIngress>,
}

impl WorkflowPrincipalPolicy {
    pub(crate) fn build(
        entries: &[crate::config::WorkflowPrincipalConfig],
        registry: &crate::bus::EndpointRegistry,
    ) -> Result<Self, ()> {
        let mut policy = Self::default();
        let mut endpoints = std::collections::HashSet::new();
        for entry in entries {
            matrix_sdk::ruma::UserId::parse(&entry.user_id).map_err(|_| ())?;
            let endpoint = registry.get_by_agent_id(&entry.agent_id).ok_or(())?;
            if !endpoint.is_enabled() || !endpoints.insert(endpoint.id()) {
                return Err(());
            }
            let principal = crate::models::AuthenticatedWorkflowIngress {
                endpoint: endpoint.id(),
                role: entry.role,
            };
            if policy
                .principals
                .insert(entry.user_id.clone(), principal)
                .is_some()
            {
                return Err(());
            }
        }
        Ok(policy)
    }

    pub fn principal(&self, sender: &str) -> Option<crate::models::AuthenticatedWorkflowIngress> {
        self.principals.get(sender).copied()
    }
}
