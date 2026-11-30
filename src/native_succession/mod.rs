//! Restricted native succession before ordinary runtime admission.
//! An ignored response may be completed atomically; uncertain work remains held.
pub(crate) mod contained;
pub(crate) mod history;
#[cfg(test)]
mod history_atomic_tests;
#[cfg(test)]
mod history_boot_tests;
#[cfg(test)]
mod history_fixture;
#[cfg(all(test, feature = "test-support"))]
mod history_runtime;
#[cfg(test)]
mod history_tests;
pub(crate) mod post_ack;
pub(crate) mod pre_accept;
pub(crate) mod process;
pub(crate) mod projections;
#[cfg(all(test, feature = "test-support"))]
mod restoration_copy_tests;
pub(crate) mod state;
pub(crate) mod stop_recovery;
use crate::{
    config::Config,
    matrix::{MatrixClient, succession_payload},
    runtime_admission::Guard,
};
use sqlx::SqlitePool;
use std::{path::Path, time::Duration};

pub(crate) async fn attempt(
    pool: &SqlitePool,
    config: &Config,
    path: &Path,
    _maintenance: &crate::maintenance_lock::MaintenanceLock,
) -> Result<bool, sqlx::Error> {
    attempt_with_archive(pool, config, path, _maintenance, None).await
}

pub(crate) async fn attempt_with_archive(
    pool: &SqlitePool,
    config: &Config,
    path: &Path,
    _maintenance: &crate::maintenance_lock::MaintenanceLock,
    archive: Option<&Path>,
) -> Result<bool, sqlx::Error> {
    if !config.transports.matrix.enabled {
        return Ok(false);
    }
    let selected = {
        let mut tx = pool.begin().await?;
        let result = state::read(&mut tx).await;
        tx.rollback().await?;
        result?
    };
    let Some(expected) = selected else {
        return Ok(false);
    };
    if let Some(delivery) = &expected.pre_accept {
        pre_accept::config_covers(delivery, config)?;
    }
    if let Some(inputs) = &expected.post_ack {
        post_ack::config_covers(inputs, config)?;
    }
    let guard = Guard::acquire(&config.bridge.database, path, "reconcile")
        .map_err(|_| state::refuse("admission-lock"))?;
    let mut proof = process::capture(&expected.owner, config, path)?;
    if let Some(inputs) = &expected.post_ack {
        proof.bind_post_ack(&inputs.attempt.identity)?;
        Box::pin(recover_output(pool, config, path, &expected, &proof, &guard)).await?;
    }
    if let Some(archive) = archive {
        let mut c = pool.acquire().await?;
        proof.stop_metadata = Some(stop_recovery::witness(&mut c, archive, &expected).await?);
    }
    let payloads = collect_payloads(pool, config, path, &expected, &mut proof, &guard).await?;
    proof.unrouted = payloads
        .iter()
        .filter_map(|(room, value)| {
            crate::matrix::rebuild_gap::unrouted_no_effect(config, value, room)
                .then(|| {
                    value
                        .get("event_id")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_owned)
                })
                .flatten()
        })
        .collect();
    proof.revalidate(config, path)?;
    let outcome = crate::storage::recovery_eligibility::writer::succession::publish(
        pool,
        &expected,
        &proof,
        &payloads,
        || {
            guard
                .revalidate()
                .map_err(|_| state::refuse("admission-drift"))?;
            proof.revalidate(config, path)
        },
    )
    .await;
    // Commit errors never imply success. Reread using an independent connection.
    let confirmed = crate::storage::recovery_eligibility::writer::succession::confirmed(
        &config.bridge.database,
        &expected,
        &proof,
    )
    .await?;
    if confirmed {
        tracing::info!(phase="native-succession",owner=%expected.owner.token,batch=?expected.batch.as_ref().map(|b|&b.id),historical_joined=false,outcome="committed","current exclusion permits safe successor");
        Ok(true)
    } else {
        outcome?;
        Err(state::refuse("publication-not-confirmed"))
    }
}

async fn recover_output(
    pool: &SqlitePool, config: &Config, path: &Path, expected: &state::State,
    proof: &process::Exclusion, guard: &Guard,
) -> Result<(), sqlx::Error> {
    use crate::storage::recovery_eligibility::{EffectDomain, EligibilityContext, RecoveryScope};
    if proof.owner != expected.owner || proof.post_ack.as_ref() != expected.post_ack.as_ref().map(|i| &i.attempt.identity)
        || !proof.boot.as_ref().is_some_and(|boot| boot.valid_for(&expected.owner))
    { return Err(state::refuse("output-proof")); }
    let policy = crate::acp::output_policy::DurableOutputPolicy::derive(&config.bridge.database, config.runtime.max_output_bytes)
        .map_err(|_| state::refuse("output-policy"))?;
    let context = EligibilityContext::NonAdmin { generation: expected.native_generation.clone(), revision: expected.revision,
        matrix_enabled: true, matrix_operation: Some(expected.operation.clone()) };
    let store = crate::storage::OutputSpoolStore::new_scoped(pool.clone(), policy.process_quota_bytes,
        Some(RecoveryScope::new(context, EffectDomain::Local, None)))
        .map_err(|_| state::refuse("output-store"))?;
    crate::acp::output::DurableOutputSpool::new(policy, store).recover_native(expected, proof, || {
        guard.revalidate().map_err(|_| state::refuse("admission-drift"))?;
        proof.revalidate(config, path)
    }).await.map_err(|error| {
        tracing::warn!(phase="native-output-recovery", error=?error, "authenticated output recovery refused");
        state::refuse("output-recovery")
    })?;
    Ok(())
}

async fn collect_payloads(
    pool: &SqlitePool,
    config: &Config,
    path: &Path,
    expected: &state::State,
    proof: &mut process::Exclusion,
    guard: &Guard,
) -> Result<Vec<(String, serde_json::Value)>, sqlx::Error> {
    // Archive-qualified stop metadata retains its existing bounded atomic path.
    // It cannot bypass an already initialized coverage operation or its budgets.
    if proof.stop_metadata.is_some() {
        let mut c = pool.acquire().await?;
        crate::storage::recovery_eligibility::writer::succession::coverage::legacy_allowed(&mut c)
            .await?;
    }
    let result = if expected.hold.as_deref() == Some("refused") && proof.stop_metadata.is_none() {
        let (rebuild, values, coverage) =
            crate::matrix::coverage::recover(pool, config, expected, proof, &|| {
                guard
                    .revalidate()
                    .map_err(|_| state::refuse("admission-drift"))?;
                proof.revalidate(config, path)
            })
            .await?;
        proof.rebuild = Some(rebuild);
        proof.coverage = Some(coverage);
        values
    } else {
        payloads(pool, config, expected, proof).await?
    };
    Ok(result)
}

async fn payloads(
    pool: &SqlitePool,
    config: &Config,
    expected: &state::State,
    proof: &mut process::Exclusion,
) -> Result<Vec<(String, serde_json::Value)>, sqlx::Error> {
    Ok(if expected.hold.as_deref() == Some("refused") {
        let (rebuild, payloads) = tokio::time::timeout(Duration::from_secs(90), async {
            let client = MatrixClient::restore(&config.transports.matrix).await?;
            crate::matrix::rebuild_gap::fetch(&client, pool, config, expected).await
        })
        .await
        .map_err(|_| state::refuse("rebuild-deadline"))?
        .map_err(|error| {
            // MatrixError contains only static, redacted adapter categories.
            tracing::warn!(phase = "native-succession", stage = "rebuild-coverage", reason = %error,
                outcome = "hold-preserved", "native rebuild refused before publication");
            state::refuse("rebuild-coverage-or-effect")
        })?;
        proof.rebuild = Some(rebuild);
        payloads
    } else if let Some(batch) = &expected.batch {
        tokio::time::timeout(Duration::from_secs(90), async {
            let client = MatrixClient::restore(&config.transports.matrix).await?;
            succession_payload::fetch(&client, batch).await
        })
        .await
        .map_err(|_| state::refuse("payload-deadline"))?
        .map_err(|_| state::refuse("payload-unavailable-or-drift"))?
    } else {
        Vec::new()
    })
}
