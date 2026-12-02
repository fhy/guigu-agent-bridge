use super::*;
use crate::models::{AgentTask, Conversation, ConversationId, Priority, TaskId};
use sqlx::Row;

pub(crate) struct Fixture {
    pub root: tempfile::TempDir,
    pub path: PathBuf,
    pub config: Config,
    conversation: ConversationId,
}
impl Fixture {
    pub(crate) async fn new() -> Self {
        let root = tempfile::Builder::new()
            .prefix("r144-")
            .tempdir_in(std::env::var_os("HOME").unwrap())
            .unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        let path = root.path().join("bridge.toml");
        let backend = std::env::current_exe()
            .unwrap()
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .join("examples/acp-mock-backend");
        assert!(backend.is_file(), "build the mock before R144 tests");
        std::fs::write(&path, format!(
            "[bridge]\ndatabase={:?}\nsession_root={:?}\nhealth_bind=\"127.0.0.1:0\"\n[transports.matrix]\nenabled=false\n[agents.sender]\ntransport=\"acp\"\ncommand={:?}\nworkspace={:?}\nenabled=true\n[agents.worker]\ntransport=\"acp\"\ncommand={:?}\nargs=[\"basic\",{:?}]\nworkspace={:?}\nenabled=true\n",
            root.path().join("state.db"),root.path().join("sessions"),backend,root.path(),backend,root.path().join("prompts"),root.path()
        )).unwrap();
        let config = crate::config::load(&path).unwrap();
        Self {
            root,
            path,
            config,
            conversation: ConversationId::generate(),
        }
    }
    pub(crate) async fn start(&self, control: StartupControl) -> Result<AppRuntime, AppError> {
        Box::pin(AppRuntime::start_config_inner(
            self.path.clone(),
            self.config.clone(),
            Arc::new(crate::a2a::NoFault),
            WorkerTime::default(),
            control,
        ))
        .await
    }
    pub(crate) async fn pool(&self) -> SqlitePool {
        crate::storage::connect(&self.config.bridge.database)
            .await
            .unwrap()
    }
    pub(crate) fn prompts(&self) -> usize {
        std::fs::read_to_string(self.root.path().join("prompts"))
            .unwrap_or_default()
            .lines()
            .count()
    }
    pub(crate) async fn work(&self, runtime: &AppRuntime) -> String {
        use crate::storage::Repository;
        let pool = runtime.pool.as_ref().unwrap();
        let repository = SqliteRepository::new(pool.clone());
        let conversation = Conversation {
            id: self.conversation,
            participants: vec![],
            external_ref: None,
        };
        if repository
            .get_conversation(conversation.id)
            .await
            .unwrap()
            .is_none()
        {
            repository.insert_conversation(&conversation).await.unwrap();
        }
        let id = TaskId::generate();
        let task = AgentTask {
            task_id: id,
            root_task_id: id,
            parent_task_id: None,
            from_agent: crate::bus::derive_endpoint_id("sender"),
            to_agent: crate::bus::derive_endpoint_id("worker"),
            conversation_id: conversation.id,
            reply_to: None,
            text: "complete one task".into(),
            priority: Priority::DEFAULT,
            depth: 0,
            hops: 0,
            deadline: None,
            version: 0,
        };
        runtime.bus.as_ref().unwrap().submit(task).await.unwrap();
        let completed = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let count: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM task_events WHERE task_id=? AND status='completed'",
                )
                .bind(id.to_string())
                .fetch_one(pool)
                .await
                .unwrap();
                if count == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        if completed.is_err() {
            let events: Vec<(String, String)> = sqlx::query_as(
                "SELECT status,payload FROM task_events WHERE task_id=? ORDER BY seq",
            )
            .bind(id.to_string())
            .fetch_all(pool)
            .await
            .unwrap();
            panic!("task must complete once; events={events:?}");
        }
        id.to_string()
    }
}

pub(crate) async fn stopped(pool: &SqlitePool) {
    let rows=sqlx::query("SELECT r.state,e.state AS evidence,e.barrier_state,e.in_flight_spawns,e.max_age_seconds FROM runtime_instances r JOIN runtime_owner_evidence e USING(instance_token) WHERE e.is_current=1").fetch_all(pool).await.unwrap();
    assert!(!rows.is_empty());
    for row in rows {
        assert_eq!(row.get::<String, _>("state"), "stopped");
        assert_eq!(row.get::<String, _>("evidence"), "observing");
        assert_eq!(row.get::<String, _>("barrier_state"), "closed_joined");
        assert_eq!(row.get::<i64, _>("in_flight_spawns"), 0);
        assert_eq!(row.get::<i64, _>("max_age_seconds"), 30);
    }
}

pub(crate) async fn no_work(pool: &SqlitePool) {
    for table in [
        "tasks",
        "task_admissions",
        "agent_work_queue",
        "session_owner_bindings",
        "workspace_claims",
    ] {
        let n: i64 =
            sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT count(*) FROM {table}")))
                .fetch_one(pool)
                .await
                .unwrap();
        assert_eq!(n, 0, "{table}");
    }
}

pub(crate) async fn cancellation_observer(f: &Fixture) -> SqlitePool {
    let pool = f.pool().await;
    crate::storage::migrate(&pool).await.unwrap();
    pool
}

pub(crate) async fn shutdown_after_registration(
    pool: SqlitePool,
    fail_stop: bool,
) -> std::io::Result<()> {
    // Observe an already prepared fixture through one connection. Opening a new
    // WAL connection during first migration is not part of signal delivery.
    tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            let count=sqlx::query_scalar::<_,i64>("SELECT count(*) FROM runtime_owner_evidence WHERE evidence_revision>=2 AND state='live'").fetch_one(&pool).await.unwrap();
            if count>0 {
                if fail_stop {
                    sqlx::query("CREATE TRIGGER r144_fail_stop BEFORE UPDATE ON runtime_instances WHEN NEW.state='stopped' BEGIN SELECT RAISE(ABORT,'injected finalization failure'); END").execute(&pool).await.unwrap();
                }
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("registered live owner");
    pool.close().await;
    Ok(())
}
