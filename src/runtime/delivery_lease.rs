use super::*;

impl LeasedAcpDispatcher {
    pub(super) async fn renew_execution_lease(
        &self,
        request: &DispatchRequest<'_>,
        lease: &Lease,
        now: DateTime<Utc>,
    ) -> Result<Lease, DispatchError> {
        self.store
            .renew(lease, now, self.policy.lease_ttl)
            .await
            .map_err(|error| {
                tracing::error!(task_id = %request.task.task_id, delivery_id = %request.delivery_id,
                    attempt = request.attempt, owner = %lease.owner, fence = lease.fence,
                    stage = "execution-renewal", operation = "renew", category = renewal_category(&error),
                    "execution lease renewal failed; preserving the first cause before cleanup");
                Self::execution_error(error)
            })
    }
    pub(super) async fn deliver_with_renewal(
        &self,
        request: DispatchRequest<'_>,
        lease: &mut Lease,
    ) -> Result<(), DispatchError> {
        // The resource, owner and fence are immutable across renewals, so the
        // identity is captured once from the acquired lease. The owner is the
        // independently generated lease token, never the runtime instance.
        let identity = crate::acp::LeaseDeliveryIdentity {
            resource: lease.resource.to_string(),
            owner: lease.owner.to_string(),
            fence: lease.fence,
        };
        let delivery = self
            .dispatcher
            .deliver_with_lease_identity(&request, &identity);
        tokio::pin!(delivery);
        let heartbeat = (self.policy.lease_ttl / 2).max(Duration::from_millis(1));
        loop {
            let previous = lease.clone();
            let renewal = async {
                self.timer.sleep(heartbeat).await;
                self.renew_lease(&previous).await
            };
            tokio::select! {
                biased;
                result = renewal => {
                    match result {
                        Ok(renewed) => {
                            *lease = renewed;
                            tracing::debug!(task_id = %request.task.task_id, stage = "delivery-lease", fence = lease.fence, acknowledged = false, "execution lease renewed during bounded session setup");
                        }
                        Err(error) => {
                            tracing::error!(task_id = %request.task.task_id, stage = "delivery-lease", fence = lease.fence, category = renewal_category(&error), "lease renewal failed; retaining bounded setup before backend reap");
                            let _ = delivery.await;
                            return self.reap_setup_lease(lease).await;
                        }
                    }
                }
                result = &mut delivery => {
                    result?;
                    match self.renew_lease(lease).await {
                        Ok(renewed) => {
                            *lease = renewed;
                            tracing::debug!(task_id = %request.task.task_id, stage = "delivery-lease", fence = lease.fence, acknowledged = true, "session setup completed with a renewed execution lease");
                            return Ok(());
                        }
                        Err(error) => {
                            tracing::error!(task_id = %request.task.task_id, stage = "delivery-lease", fence = lease.fence, category = renewal_category(&error), acknowledged = true, "post-setup lease refresh failed before any task prompt");
                            return self.reap_setup_lease(lease).await;
                        }
                    }
                }
            }
        }
    }

    async fn renew_lease(&self, lease: &Lease) -> Result<Lease, RuntimeError> {
        if self.renewal_fault.swap(false, Ordering::SeqCst) {
            return Err(RuntimeError::Expired);
        }
        self.store
            .renew(lease, self.clock.now(), self.policy.lease_ttl)
            .await
    }

    async fn reap_setup_lease(&self, lease: &Lease) -> Result<(), DispatchError> {
        let reaped = self.shutdown_reaped().await;
        tracing::error!(task_id = %lease.task_id, stage = "delivery-lease", fence = lease.fence, category = "lease-lost-before-prompt", reaped, "setup ownership was lost; no task prompt or automatic replay permitted");
        Err(DispatchError::RecoveryNeeded)
    }
}

fn renewal_category(error: &RuntimeError) -> &'static str {
    match error {
        RuntimeError::Expired => "lease-expired",
        RuntimeError::Fenced => "owner-fenced",
        RuntimeError::Storage(_) => "storage",
        _ => "runtime",
    }
}
