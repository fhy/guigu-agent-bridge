use super::*;

impl LeasedAcpDispatcher {
    pub(super) fn lease_delay(&self, lease: &Lease) -> Duration {
        let remaining = lease
            .expires_at
            .signed_duration_since(self.clock.now())
            .to_std()
            .unwrap_or(Duration::ZERO);
        (remaining / 2)
            .min(self.policy.lease_ttl / 2)
            .max(Duration::from_millis(1))
            .min(remaining)
    }

    // Keep polling the operation while renewal waits for the database writer.
    // Neither future may be dropped after it has started a possible commit.
    // On loss, finish the bounded operation and let its caller reap/close it.
    pub(super) async fn during_setup<T>(
        &self,
        lease: &mut Lease,
        operation: impl Future<Output = T>,
    ) -> (T, Result<(), RuntimeError>) {
        tokio::pin!(operation);
        loop {
            let delay = self.lease_delay(lease);
            tokio::select! {
                biased;
                _ = self.timer.sleep(delay) => {},
                result = &mut operation => {
                    let valid = if self.clock.now() < lease.expires_at { Ok(()) } else { Err(RuntimeError::Expired) };
                    return (result, valid);
                }
            }
            let previous = lease.clone();
            let renewal = self.renew_lease(&previous);
            tokio::pin!(renewal);
            let (renewed, completed) = tokio::select! {
                result = &mut renewal => (result, None),
                result = &mut operation => (renewal.await, Some(result)),
            };
            match renewed {
                Ok(next) if self.clock.now() < next.expires_at => {
                    // Drop the future's borrow before replacing the owned image.
                    *lease = next;
                    if let Some(result) = completed {
                        return (result, Ok(()));
                    }
                }
                result => {
                    let error = result.err().unwrap_or(RuntimeError::Expired);
                    return (
                        match completed {
                            Some(value) => value,
                            None => operation.await,
                        },
                        Err(error),
                    );
                }
            }
        }
    }
    pub(super) async fn renew_execution_lease(
        &self,
        request: &DispatchRequest<'_>,
        lease: &Lease,
    ) -> Result<Lease, DispatchError> {
        self.store
            .renew(lease, self.clock.now(), self.policy.lease_ttl)
            .await
            .and_then(|next| {
                if self.clock.now() < next.expires_at { Ok(next) }
                else { Err(RuntimeError::Expired) }
            })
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
        if self.clock.now() >= lease.expires_at {
            return self.reap_setup_lease(lease).await;
        }
        let identity = crate::acp::LeaseDeliveryIdentity {
            resource: lease.resource.to_string(),
            owner: lease.owner.to_string(),
            fence: lease.fence,
        };
        let delivery = self
            .dispatcher
            .deliver_with_lease_identity(&request, &identity);
        tokio::pin!(delivery);
        let (result, ownership) = self.during_setup(lease, &mut delivery).await;
        if let Err(error) = ownership {
            tracing::error!(task_id = %request.task.task_id, stage = "delivery-lease", fence = lease.fence, category = renewal_category(&error), "lease renewal failed during bounded setup; reaping before prompt");
            return self.reap_setup_lease(lease).await;
        }
        result?;
        match self.renew_lease(lease).await {
            Ok(renewed) if self.clock.now() < renewed.expires_at => {
                *lease = renewed;
                Ok(())
            }
            result => {
                let error = result.err().unwrap_or(RuntimeError::Expired);
                tracing::error!(task_id = %request.task.task_id, stage = "delivery-lease", category = renewal_category(&error), "post-setup lease refresh failed before prompt");
                self.reap_setup_lease(lease).await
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
