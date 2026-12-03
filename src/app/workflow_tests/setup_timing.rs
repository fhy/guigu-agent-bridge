use super::*;
use crate::runtime::{RuntimeClock, RuntimeTimer};
use std::sync::Mutex;
use std::{
    future::Future,
    pin::Pin,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

struct Consumed {
    first: AtomicBool,
    now: Mutex<chrono::DateTime<Utc>>,
}
impl RuntimeClock for Consumed {
    fn now(&self) -> chrono::DateTime<Utc> {
        let now = *self.now.lock().unwrap();
        if self.first.swap(false, Ordering::SeqCst) {
            now - chrono::Duration::milliseconds(17_760)
        } else {
            now
        }
    }
}
struct FirstTimer {
    first: AtomicBool,
    clock: Arc<Consumed>,
    observed: Mutex<Vec<Duration>>,
}
impl RuntimeTimer for FirstTimer {
    fn sleep<'a>(&'a self, delay: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            self.observed.lock().unwrap().push(delay);
            if self.first.swap(false, Ordering::SeqCst) {
                *self.clock.now.lock().unwrap() += chrono::Duration::from_std(delay).unwrap();
                tokio::task::yield_now().await;
            } else {
                std::future::pending::<()>().await;
            }
        })
    }
}

#[tokio::test]
async fn r143_setup_consumed_lease_ordinary_and_workflow_complete() {
    for workflow in [false, true] {
        let clock = Arc::new(Consumed {
            first: AtomicBool::new(true),
            now: Mutex::new(Utc::now()),
        });
        let timer = Arc::new(FirstTimer {
            first: AtomicBool::new(true),
            clock: clock.clone(),
            observed: Mutex::new(Vec::new()),
        });
        let mut f = G17Workflow::with_timing(workflow, None, Some((clock, timer.clone()))).await;
        let task = if workflow {
            f.submit("remaining-workflow").await
        } else {
            use crate::bus::Bus;
            let id = TaskId::generate();
            let task = crate::models::AgentTask {
                task_id: id,
                root_task_id: id,
                parent_task_id: None,
                from_agent: derive_endpoint_id("coordinator"),
                to_agent: derive_endpoint_id("worker"),
                conversation_id: crate::models::ConversationId::generate(),
                reply_to: None,
                text: "ordinary remaining lifetime".into(),
                priority: crate::models::Priority::DEFAULT,
                depth: 0,
                hops: 0,
                deadline: None,
                version: 0,
            };
            // The real ingress creates conversations; ordinary Bus callers own
            // that same parent creation step.
            sqlx::query(
                "INSERT INTO conversations(conversation_id,participants_json) VALUES(?,'[]')",
            )
            .bind(task.conversation_id.to_string())
            .execute(&f.pool)
            .await
            .unwrap();
            let task_id = task.task_id;
            f.bus.submit(task).await.unwrap();
            task_id
        };
        let terminal = f.terminal(task).await;
        eprintln!(
            "R143 delayed setup workflow={workflow} terminal={:?} waits={:?}",
            terminal.status,
            timer.observed.lock().unwrap()
        );
        assert_eq!(terminal.status, TaskStatus::Completed, "{terminal:?}");
        assert_eq!(
            timer.observed.lock().unwrap()[0],
            Duration::from_millis(6_120)
        );
        let queue: i64 = sqlx::query_scalar("SELECT count(*) FROM agent_work_queue")
            .fetch_one(&f.pool)
            .await
            .unwrap();
        assert_eq!(queue, i64::from(workflow));
        assert_eq!(
            std::fs::read_to_string(f.root.path().join("prompts"))
                .unwrap()
                .lines()
                .count(),
            1
        );
        if workflow {
            assert_eq!(f.output.drain_once().await.unwrap(), 1);
            assert_eq!(f.replies_sent.0.lock().unwrap().len(), 1);
        }
        f.clean().await.unwrap();
    }
}
