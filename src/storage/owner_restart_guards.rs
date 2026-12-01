use crate::native_succession::contained::Contained;
use sqlx::SqliteConnection;

pub(crate) async fn work_clear_contained(
    connection: &mut SqliteConnection,
    contained: &Contained,
) -> Result<bool, sqlx::Error> {
    work_clear_impl(connection, Some(contained)).await
}

pub(crate) async fn work_clear(connection: &mut SqliteConnection) -> Result<bool, sqlx::Error> {
    work_clear_impl(connection, None).await
}

async fn work_clear_impl(
    connection: &mut SqliteConnection,
    contained: Option<&Contained>,
) -> Result<bool, sqlx::Error> {
    for (predicate, query) in [
        (
            "execution-leases",
            "SELECT count(*) FROM execution_leases WHERE state!='released'",
        ),
        (
            "continuations",
            "SELECT task_id FROM task_continuations WHERE state NOT IN ('terminal','released')",
        ),
        (
            "work-queue",
            "SELECT count(*) FROM agent_work_queue WHERE state NOT IN ('completed','expired','superseded')",
        ),
        ("workspace-claims", "SELECT count(*) FROM workspace_claims"),
        (
            "component-leases",
            "SELECT count(*) FROM matrix_component_leases WHERE state IN ('active','unknown')",
        ),
        (
            "deliveries",
            "SELECT d.delivery_id,d.task_id FROM deliveries d LEFT JOIN delivery_dispositions p USING(delivery_id) WHERE d.acknowledged_at IS NULL OR p.state IS NULL OR p.state!='terminal'",
        ),
        (
            "output-sets",
            "SELECT count(*) FROM acp_output_sets o WHERE state NOT IN ('delivered','cleaned') AND NOT (state='cleaning' AND segment_count>0 AND acknowledged_cursor=segment_count-1 AND segment_count=(SELECT count(*) FROM acp_output_delivery_segments d WHERE d.set_id=o.set_id) AND NOT EXISTS(SELECT 1 FROM acp_output_delivery_segments d WHERE d.set_id=o.set_id AND d.delivery_index>=o.segment_count) AND NOT EXISTS(SELECT 1 FROM acp_output_segments s WHERE s.set_id=o.set_id AND s.state NOT IN ('landed','cleaned'))) AND NOT (state='abandoned' AND total_bytes=0 AND total_hash='' AND segment_count=0 AND acknowledged_cursor=-1 AND NOT EXISTS(SELECT 1 FROM acp_output_segments s WHERE s.set_id=o.set_id) AND NOT EXISTS(SELECT 1 FROM acp_output_delivery_segments d WHERE d.set_id=o.set_id))",
        ),
        (
            "admissions",
            "SELECT a.task_id FROM task_admissions a WHERE a.state!='terminal' AND NOT (a.state='recovery_needed' AND EXISTS(SELECT 1 FROM runtime_instances r WHERE r.instance_token=a.runtime_instance AND r.state='stopped') AND EXISTS(SELECT 1 FROM transport_receipts receipt WHERE receipt.transport='offline-admission-hold' AND receipt.task_id=a.task_id AND receipt.external_event_id=a.task_id AND receipt.receipt_kind='admin' AND receipt.route_kind='unknown-dispatch-hold-v1' AND receipt.state='rejected' AND receipt.result_code='unknown-preserved:'||a.runtime_instance||':'||a.revision) AND NOT EXISTS(SELECT 1 FROM deliveries d WHERE d.task_id=a.task_id))",
        ),
        (
            "tasks",
            "SELECT t.task_id FROM tasks t LEFT JOIN task_events e ON e.task_id=t.task_id AND e.seq=(SELECT max(seq) FROM task_events WHERE task_id=t.task_id) WHERE (e.status IS NULL OR e.status NOT IN ('completed','failed','timed_out','cancelled')) AND NOT EXISTS(SELECT 1 FROM task_admissions a JOIN runtime_instances r ON r.instance_token=a.runtime_instance JOIN transport_receipts receipt ON receipt.task_id=a.task_id WHERE a.task_id=t.task_id AND a.state='recovery_needed' AND r.state='stopped' AND receipt.transport='offline-admission-hold' AND receipt.external_event_id=a.task_id AND receipt.receipt_kind='admin' AND receipt.route_kind='unknown-dispatch-hold-v1' AND receipt.state='rejected' AND receipt.result_code='unknown-preserved:'||a.runtime_instance||':'||a.revision AND NOT EXISTS(SELECT 1 FROM deliveries d WHERE d.task_id=a.task_id))",
        ),
    ] {
        let blocked = match predicate {
            "work-queue" if contained.is_some() => {
                let rows: Vec<(String,String,String,i64)>=sqlx::query_as("SELECT queue_id,task_id,delivery_id,revision FROM agent_work_queue WHERE state NOT IN ('completed','expired','superseded')").fetch_all(&mut *connection).await?;
                rows.iter()
                    .any(|(q, t, d, r)| !contained.unwrap().queue(q, t, d, *r))
            }
            "output-sets" if contained.is_some() => {
                !Box::pin(outputs_clear_contained(
                    connection,
                    contained.unwrap(),
                    query,
                ))
                .await?
            }
            "continuations" | "admissions" | "tasks" => sqlx::query_scalar::<_, String>(query)
                .fetch_all(&mut *connection)
                .await?
                .iter()
                .any(|task| !contained.is_some_and(|set| set.task(task))),
            "deliveries" => sqlx::query_as::<_, (String, String)>(query)
                .fetch_all(&mut *connection)
                .await?
                .iter()
                .any(|(delivery, task)| !contained.is_some_and(|set| set.delivery(delivery, task))),
            _ => {
                sqlx::query_scalar::<_, i64>(query)
                    .fetch_one(&mut *connection)
                    .await?
                    != 0
            }
        };
        if blocked {
            tracing::warn!(
                phase = "owner-controlled-stop",
                predicate,
                "controlled stop has unresolved work"
            );
            return Ok(false);
        }
    }
    Ok(true)
}

async fn outputs_clear_contained(
    c: &mut SqliteConnection,
    contained: &Contained,
    query: &str,
) -> Result<bool, sqlx::Error> {
    use crate::storage::recovery_eligibility::{
        EffectDomain, EligibilityContext, RecoveryScope, writer,
    };
    let selected = query.replacen("SELECT count(*)", "SELECT o.set_id,o.task_id", 1);
    let rows: Vec<(String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(selected))
        .fetch_all(&mut *c)
        .await?;
    if rows.is_empty() {
        return Ok(true);
    }
    let (generation, revision, operation): (String, i64, String) = sqlx::query_as("SELECT generation,revision,compatibility_operation_id FROM runtime_eligibility_context WHERE singleton=1 AND state='ready' AND matrix_enabled=1")
        .fetch_one(&mut *c).await?;
    let context = EligibilityContext::NonAdmin {
        generation,
        revision,
        matrix_enabled: true,
        matrix_operation: Some(operation),
    };
    writer::validate_scope(
        c,
        Some(&RecoveryScope::new(
            context.clone(),
            EffectDomain::Local,
            None,
        )),
    )
    .await?;
    for (set, task) in rows {
        let owner: Option<String> =
            sqlx::query_scalar("SELECT runtime_instance FROM task_admissions WHERE task_id=?")
                .bind(&task)
                .fetch_optional(&mut *c)
                .await?;
        let Some(inputs) = owner.as_deref().and_then(|owner| contained.owner(owner)) else {
            return Ok(false);
        };
        if inputs.attempt.identity.task_id != task {
            return Ok(false);
        }
        let output = Box::pin(crate::storage::output_spool::authenticated_native_output(
            c, &context, inputs, &set,
        ))
        .await?;
        if output.state != "abandoned" || output.segments.iter().any(|s| s.state != "cleaned") {
            return Ok(false);
        }
    }
    Ok(true)
}
