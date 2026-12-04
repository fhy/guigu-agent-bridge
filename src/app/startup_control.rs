//! Cooperative cancellation: the driver always awaits owned startup cleanup.
use super::*;
use tokio::sync::watch;

#[derive(Clone)]
pub(super) struct StartupControl {
    cancelled: watch::Sender<bool>,
    #[cfg(test)]
    pub(super) recovery_delay: Duration,
    #[cfg(test)]
    pub(super) recovery_error: bool,
    #[cfg(test)]
    pub(super) matrix_handoff: Option<Arc<tokio::sync::Notify>>,
}

impl Default for StartupControl {
    fn default() -> Self {
        Self {
            cancelled: watch::channel(false).0,
            #[cfg(test)]
            recovery_delay: Duration::ZERO,
            #[cfg(test)]
            recovery_error: false,
            #[cfg(test)]
            matrix_handoff: None,
        }
    }
}

impl StartupControl {
    pub(super) fn receiver(&self) -> watch::Receiver<bool> {
        self.cancelled.subscribe()
    }

    pub(super) fn cancel(&self) {
        self.cancelled.send_replace(true);
    }

    pub(super) fn check(
        &self,
        failure: &Arc<Mutex<Option<RequiredOwnerFailure>>>,
    ) -> Result<(), AppError> {
        if let Some(failure) = *failure.lock().unwrap_or_else(|e| e.into_inner()) {
            return Err(AppError::RequiredOwner {
                component: failure.component,
                class: failure.class,
            });
        }
        if *self.cancelled.borrow() {
            return Err(AppError::Assembly("startup cancelled"));
        }
        Ok(())
    }

    pub(super) async fn before_matrix_handoff(&self) {
        #[cfg(test)]
        if let Some(barrier) = &self.matrix_handoff {
            let mut cancelled = self.receiver();
            barrier.notify_one();
            let _ = cancelled.wait_for(|value| *value).await;
        }
    }

    pub(super) async fn before_classification(&self) -> Result<(), AppError> {
        #[cfg(test)]
        {
            let mut cancelled = self.cancelled.subscribe();
            if !*cancelled.borrow() {
                tokio::select! {
                    _ = tokio::time::sleep(self.recovery_delay) => {},
                    _ = cancelled.changed() => {},
                }
            }
            if self.recovery_error {
                return Err(AppError::Assembly("injected recovery failure"));
            }
        }
        Ok(())
    }
}

pub(super) async fn start_or_shutdown<F>(
    start: impl Future<Output = Result<AppRuntime, AppError>>,
    shutdown: &mut std::pin::Pin<&mut F>,
    control: &StartupControl,
) -> Result<Option<AppRuntime>, AppError>
where
    F: Future<Output = std::io::Result<()>>,
{
    tokio::pin!(start);
    tokio::select! {
        biased;
        result = shutdown => {
            control.cancel();
            // Retain ownership even when shutdown arrives during registration/assembly.
            let cleanup = match start.await {
                Ok(runtime) => runtime.shutdown().await,
                Err(AppError::Assembly("startup cancelled")) => Ok(()),
                Err(error) => return Err(error),
            };
            result.map_err(AppError::Shutdown)?;
            cleanup?;
            Ok(None)
        }
        result = &mut start => result.map(Some),
    }
}
