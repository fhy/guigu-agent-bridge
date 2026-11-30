//! Exact native output transitions; ordinary Matrix writer authority is unchanged.
use super::{EffectDomain, EligibilityContext, Exclusion, RecoveryScope, State, lineage, state};
use crate::acp::output::NativeOutput;
use crate::storage::{output_cleanup, output_recovery, output_spool::{self, OutputSpoolStore, OutputStoreError}};
use sqlx::SqliteConnection;

async fn authenticate(
    c: &mut SqliteConnection, expected: &State, proof: &Exclusion, set: &str,
    revalidate: &impl Fn() -> Result<(), sqlx::Error>,
) -> Result<(RecoveryScope, NativeOutput), OutputStoreError> {
    let inputs = expected.post_ack.as_ref().ok_or_else(|| state::refuse("output-proof"))?;
    if proof.owner != expected.owner || proof.post_ack.as_ref() != Some(&inputs.attempt.identity)
        || !proof.boot.as_ref().is_some_and(|b| b.valid_for(&expected.owner))
        || state::read(c).await?.as_ref() != Some(expected)
    { return Err(state::refuse("output-proof-or-state").into()); }
    revalidate()?;
    let scope = RecoveryScope::new(EligibilityContext::NonAdmin {
        generation: expected.native_generation.clone(), revision: expected.revision,
        matrix_enabled: true, matrix_operation: Some(expected.operation.clone()),
    }, EffectDomain::Local, None);
    super::super::super::authority::validate_identity(c, &scope.context()).await?;
    super::super::super::native_context::validate(c, &scope.context()).await?;
    let quota_matches: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM acp_output_quota WHERE singleton=1 AND reserved_bytes=(SELECT COALESCE(SUM(byte_length),0) FROM acp_output_segments WHERE state='reserved') AND landed_bytes=(SELECT COALESCE(SUM(byte_length),0) FROM acp_output_segments WHERE state='landed'))")
        .fetch_one(&mut *c).await?;
    if !quota_matches { return Err(state::refuse("output-quota").into()); }
    super::super::super::bootstrap::readback::inventory(c, &scope.context()).await?;
    let row = output_spool::authenticated_native_output(c, &scope.context(), inputs, set).await?;
    Ok((scope, row))
}

impl OutputSpoolStore {
    pub(crate) async fn native_finish_abandon(
        &self, expected: &State, proof: &Exclusion, set: &str,
        revalidate: impl Fn() -> Result<(), sqlx::Error>,
    ) -> Result<(), OutputStoreError> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let (scope, row) = authenticate(&mut tx, expected, proof, set, &revalidate).await?;
        if row.state != "abandoned" { return Err(OutputStoreError::Conflict); }
        if row.segments.iter().any(|s| s.state != "cleaned") {
            output_cleanup::abandon_quota(&mut tx, set).await?;
            for segment in &row.segments {
                let id = output_recovery::identity("acp_output_segments", set, Some(segment.index))?;
                let mutation = lineage::prepare(&mut tx, &scope, &id).await?;
                output_cleanup::abandon_segment(&mut tx, set, segment.index,
                    &chrono::Utc::now().to_rfc3339()).await?;
                lineage::complete(&mut tx, &scope, mutation).await?;
            }
        }
        authenticate(&mut tx, expected, proof, set, &revalidate).await?;
        revalidate()?;
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn native_abandon(
        &self, expected: &State, proof: &Exclusion, set: &str,
        revalidate: impl Fn() -> Result<(), sqlx::Error>,
    ) -> Result<NativeOutput, OutputStoreError> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let (scope, row) = authenticate(&mut tx, expected, proof, set, &revalidate).await?;
        if row.state == "prepared" {
            let id = output_recovery::identity("acp_output_sets", set, None)?;
            let mutation = lineage::prepare(&mut tx, &scope, &id).await?;
            output_cleanup::abandon_rows(&mut tx, set, &chrono::Utc::now().to_rfc3339()).await?;
            lineage::complete(&mut tx, &scope, mutation).await?;
        }
        let (_, actual) = authenticate(&mut tx, expected, proof, set, &revalidate).await?;
        revalidate()?;
        tx.commit().await?;
        Ok(actual)
    }
}
