use super::*;
use crate::{bus::EventConsumer, matrix::ReplyContext};

#[derive(Default)]
struct ReplyAnchors(std::sync::Mutex<Vec<(ReplyContext, String)>>);
impl crate::matrix::MatrixSender for ReplyAnchors {
    fn send_reply<'a>(
        &'a self,
        context: &'a ReplyContext,
        body: &'a str,
    ) -> crate::matrix::ReplyFuture<'a> {
        Box::pin(async move {
            self.0.lock().unwrap().push((context.clone(), body.into()));
            Ok(())
        })
    }
}

async fn disposition(f: &mut G17Workflow) {
    tokio::time::timeout(std::time::Duration::from_secs(10), f.dispositions.recv())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

fn prompt_count(f: &G17Workflow) -> usize {
    std::fs::read_to_string(f.root.path().join("prompts"))
        .unwrap_or_default()
        .lines()
        .count()
}

async fn confirm_duplicate(
    f: &mut G17Workflow,
    event: crate::matrix::InboundMatrixEvent,
    replies: &ReplyAnchors,
) {
    let registry_before = f.reply_registry.snapshot();
    let database_before = f.snapshot().await;
    let prompts_before = prompt_count(f);
    let replies_before = replies.0.lock().unwrap().clone();
    let durable_replies_before = f.replies_sent.0.lock().unwrap().clone();
    f.input.send(event).await.unwrap();
    disposition(f).await;
    let database_after = f.snapshot().await;
    let registry_after = f.reply_registry.snapshot();
    eprintln!("F1 registry before={registry_before:?} after={registry_after:?}");
    eprintln!("F1 database before={database_before:#?} after={database_after:#?}");
    assert_eq!(registry_before, registry_after);
    assert_eq!(database_before, database_after);
    assert_eq!(prompts_before, prompt_count(f));
    assert_eq!(replies_before, *replies.0.lock().unwrap());
    assert_eq!(durable_replies_before, *f.replies_sent.0.lock().unwrap());
}

async fn complete_original(
    f: &mut G17Workflow,
    start: tokio::sync::oneshot::Sender<()>,
    task: TaskId,
    replies: Arc<ReplyAnchors>,
    original: &ReplyContext,
) {
    start.send(()).unwrap();
    let terminal = f.terminal(task).await;
    assert_eq!(terminal.status, TaskStatus::Completed, "{terminal:?}");
    crate::app::TerminalReplyConsumer::new(replies.clone(), f.reply_registry.clone())
        .consume(&terminal)
        .await
        .unwrap();
    assert!(f.reply_registry.snapshot().0.is_empty());
    assert_eq!(prompt_count(f), 1);
    let sent = replies.0.lock().unwrap();
    assert_eq!(sent.len(), 1);
    assert_eq!(&sent[0].0, original);
    eprintln!(
        "F1 completed: one prompt, one terminal reply, original anchor {:?}",
        sent[0]
    );
}

async fn duplicate_case(changed_context: bool, post_terminal: bool) {
    let (start, waiting) = tokio::sync::oneshot::channel();
    let mut f = G17Workflow::with_worker_start(false, Some(waiting)).await;
    let task = f.submit("anchor").await;
    disposition(&mut f).await;
    let original = ReplyContext {
        room_id: "!workflow:example.org".into(),
        thread_root: Some("$root".into()),
        event_id: "$anchor".into(),
    };
    assert_eq!(f.reply_registry.snapshot().0.get(&task), Some(&original));
    let queued: String = sqlx::query_scalar("SELECT state FROM agent_work_queue WHERE task_id=?")
        .bind(task.to_string())
        .fetch_one(&f.pool)
        .await
        .unwrap();
    assert_eq!(queued, "queued");
    assert_eq!(prompt_count(&f), 0);
    let replies = Arc::new(ReplyAnchors::default());
    let mut duplicate = G17Workflow::event("anchor", task);
    if changed_context {
        duplicate.event_id = "$duplicate-event".into();
        duplicate.thread_root = Some("$different-thread".into());
        duplicate.room_id = "!different-room:example.org".into();
        let mut envelope: crate::models::WorkflowEnvelope =
            serde_json::from_str(&duplicate.body).unwrap();
        envelope.message_id = "same-idempotency-different-message".into();
        duplicate.body = serde_json::to_string(&envelope).unwrap();
    }
    if post_terminal {
        complete_original(&mut f, start, task, replies.clone(), &original).await;
        confirm_duplicate(&mut f, duplicate, &replies).await;
        assert!(f.reply_registry.snapshot().0.is_empty());
    } else {
        confirm_duplicate(&mut f, duplicate, &replies).await;
        complete_original(&mut f, start, task, replies.clone(), &original).await;
    }
    // The production terminal consumer has exactly one reply; duplicate ingress
    // did not enqueue another task or leave registry residue for a later reply.
    f.clean().await.unwrap();
    assert_eq!(replies.0.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn r141_g17q_duplicate_in_flight_anchor() {
    duplicate_case(false, false).await;
}

#[tokio::test]
async fn r141_g17q_duplicate_different_context() {
    duplicate_case(true, false).await;
}

#[tokio::test]
async fn r141_g17q_duplicate_post_terminal() {
    duplicate_case(false, true).await;
}
