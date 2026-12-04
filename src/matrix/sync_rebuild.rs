//! Startup owns both futures; neither renewal nor network work is detached.
use super::*;
use crate::matrix::rebuild_gap::{self, Failure};
use matrix_sdk::sync::SyncResponse;

impl MatrixSync {
    pub(crate) fn startup_lease(&self) -> Option<MatrixSyncLease> {
        self.recovery.clone().map(MatrixSyncLease::new)
    }

    #[cfg(test)]
    pub(crate) async fn rebuild_state(&self) -> Result<(), MatrixError> {
        let (_sender, cancelled) = tokio::sync::watch::channel(false);
        self.rebuild_state_cancellable(cancelled).await.map(|_| ())
    }

    pub(crate) async fn rebuild_state_cancellable(
        &self,
        mut cancelled: tokio::sync::watch::Receiver<bool>,
    ) -> Result<bool, MatrixError> {
        let recovery = self.recovery.as_ref().ok_or(MatrixError::Configuration)?;
        // SDK sync mutates its local response cache even when Bridge refuses the
        // response. Reusing that client can elide an identical next_batch. A
        // failed/cancelled attempt must be retried with a fresh startup owner.
        if self.rebuild_started.swap(true, Ordering::AcqRel) {
            return Err(Failure::new("rebuild-retry-refused").reported());
        }
        let token = self
            .tokens
            .load()
            .await?
            .ok_or(MatrixError::CutoverRefused)?;
        let result =
            guarded_cancellable(recovery, self.rebuild_response(&token), &mut cancelled).await;
        let result = match result {
            Guarded::Cancelled => {
                MatrixSyncLease::new(recovery.clone()).release().await?;
                return Ok(false);
            }
            Guarded::Lost(failure) => return Err(failure.reported()),
            Guarded::Finished(result) => result,
        };
        if let Err(failure) = &result {
            failure.report();
        }
        // Completion racing a lease change must not hand over a response. This
        // also establishes a fresh fence before the refusal/teardown transition.
        if renew(recovery).await.is_err() {
            tracing::error!(
                stage = "rebuild-state",
                predicate = "final-lease-renewal",
                committed = false,
                "rebuild result not admitted; lease confirmation failed"
            );
            return Err(result.err().map_or(MatrixError::Storage, |f| f.error));
        }
        if *cancelled.borrow() {
            MatrixSyncLease::new(recovery.clone()).release().await?;
            return Ok(false);
        }
        match result {
            Ok(response) => {
                *self
                    .initial_token
                    .lock()
                    .map_err(|_| MatrixError::Storage)? = Some(token);
                *self
                    .initial_response
                    .lock()
                    .map_err(|_| MatrixError::Storage)? = Some(response);
                Ok(true)
            }
            Err(failure) => {
                finish_failure(recovery, &failure).await;
                Err(failure.error)
            }
        }
    }

    async fn rebuild_response(&self, token: &str) -> Result<SyncResponse, Failure> {
        let recovery = self.recovery.as_ref().expect("checked recovery binding");
        let mut response = self
            .client
            .inner
            .sync_once(
                SyncSettings::new()
                    .token(token)
                    .full_state(true)
                    .timeout(self.server_timeout),
            )
            .await
            .map_err(|error| {
                #[cfg(test)]
                tracing::debug!(?error, "loopback startup sync failure");
                let mut failure = Failure::new("sync-response");
                failure.error = classify_sdk_error(error);
                failure
            })?;
        coverage(rebuild_gap::fill(
            &self.client,
            recovery.store.pool(),
            &recovery.operation_id,
            &mut response,
        ))
        .await?;
        if response.next_batch.is_empty() {
            return Err(Failure::new("response-token-absent"));
        }
        if response
            .rooms
            .joined
            .values()
            .any(|room| room.timeline.limited)
        {
            return Err(Failure::new("coverage-incomplete"));
        }
        Ok(response)
    }
}

async fn coverage<T>(work: impl Future<Output = Result<T, Failure>>) -> Result<T, Failure> {
    tokio::time::timeout(Duration::from_secs(90), work)
        .await
        .map_err(|_| Failure::new("coverage-deadline"))?
}

enum Guarded<T> {
    Finished(Result<T, Failure>),
    Lost(Failure),
    Cancelled,
}

async fn renew(recovery: &RecoveryBinding) -> Result<(), MatrixError> {
    recovery
        .store
        .renew_component_lease(
            "MatrixSync",
            &recovery.owner_token,
            recovery.owner_epoch,
            &timestamp(),
        )
        .await
        .map_err(|_| MatrixError::Storage)
}

#[cfg(test)]
async fn guarded<T>(
    recovery: &RecoveryBinding,
    work: impl Future<Output = Result<T, Failure>>,
) -> Guarded<T> {
    let (_sender, mut cancelled) = tokio::sync::watch::channel(false);
    guarded_cancellable(recovery, work, &mut cancelled).await
}

async fn guarded_cancellable<T>(
    recovery: &RecoveryBinding,
    work: impl Future<Output = Result<T, Failure>>,
    cancelled: &mut tokio::sync::watch::Receiver<bool>,
) -> Guarded<T> {
    guarded_with_period(recovery, work, cancelled, Duration::from_secs(15)).await
}

async fn guarded_with_period<T>(
    recovery: &RecoveryBinding,
    work: impl Future<Output = Result<T, Failure>>,
    cancelled: &mut tokio::sync::watch::Receiver<bool>,
    period: Duration,
) -> Guarded<T> {
    // Never drop a begun lease transaction, including cancellation during its
    // serial/BEGIN wait. Resolve it, then leave via exact teardown.
    if renew(recovery).await.is_err() {
        return Guarded::Lost(Failure::storage("initial-lease-renewal"));
    }
    if *cancelled.borrow() {
        return Guarded::Cancelled;
    }
    tokio::pin!(work);
    let mut tick = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            _ = async { let _ = cancelled.wait_for(|value| *value).await; } => return Guarded::Cancelled,
            result = &mut work => return Guarded::Finished(result),
            _ = tick.tick() => {}
        }
        let renewal = renew(recovery);
        tokio::pin!(renewal);
        // Poll network and renewal together: neither may deadlock the other.
        // Completion/cancellation joins an in-flight mutation instead of dropping it.
        tokio::select! {
            biased;
            _ = async { let _ = cancelled.wait_for(|value| *value).await; } => {
                return if renewal.await.is_err() {
                    Guarded::Lost(Failure::storage("lease-renewal"))
                } else { Guarded::Cancelled };
            }
            result = &mut work => {
                return if renewal.await.is_err() {
                    Guarded::Lost(result.err().unwrap_or_else(|| Failure::storage("lease-renewal")))
                } else { Guarded::Finished(result) };
            }
            result = &mut renewal => {
                if result.is_err() { return Guarded::Lost(Failure::storage("lease-renewal")); }
            }
        }
    }
}

async fn finish_failure(recovery: &RecoveryBinding, failure: &Failure) {
    // An initial SDK failure historically did not publish a history refusal.
    // Fill failures still use the same durable hold reason and coverage boundary.
    if failure.reason != "sync-response" {
        let recorded = recovery
            .store
            .refuse_response(
                &recovery.operation_id,
                &recovery.owner_token,
                recovery.owner_epoch,
                "rebuild-history-gap",
                &timestamp(),
            )
            .await
            .is_ok();
        tracing::error!(
            stage = "rebuild-refusal",
            predicate = failure.reason,
            committed = recorded,
            "first rebuild failure retained"
        );
        if !recorded {
            return;
        }
    }
    // No MatrixSync task has been spawned: the local network future has ended.
    // Reuse classified teardown; never clear a hold or release a competing owner.
    let released = MatrixSyncLease::new(recovery.clone())
        .release()
        .await
        .is_ok();
    tracing::info!(
        stage = "rebuild-cleanup",
        lease_released = released,
        joined = true,
        "startup sync work ended before exact lease teardown"
    );
}

#[cfg(test)]
#[path = "sync_rebuild_tests.rs"]
mod tests;
