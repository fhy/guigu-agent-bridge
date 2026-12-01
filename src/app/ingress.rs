use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex, atomic::AtomicBool},
};

use tokio::sync::{mpsc, watch};

use crate::{
    bus::{Cancellation, ConsumerError, EndpointRegistry, EventConsumer},
    matrix::{
        AdminHandler, AdminResult, CommandLedger, DurableMatrixAdmission, EventDedup,
        InboundMatrixEvent, MatrixSender, ReplyContext, RetryAdmission, RouteError,
        resolve_conversation, route_event_durable, send_permission_denied,
        send_task_terminal_reply,
    },
    models::{TaskEvent, TaskId},
    observer::{MonitorSender, ObserverFuture, ObserverMessage, ObserverSendError},
    storage::Repository,
};

use super::ReloadController;

const DEFAULT_REPLY_CAPACITY: usize = 4096;

pub struct ReplyRegistry {
    capacity: usize,
    state: Mutex<(HashMap<TaskId, ReplyContext>, VecDeque<TaskId>)>,
}

impl ReplyRegistry {
    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> (HashMap<TaskId, ReplyContext>, VecDeque<TaskId>) {
        self.state.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    pub fn new(capacity: usize) -> Self {
        assert!(capacity > 0);
        Self {
            capacity,
            state: Mutex::new((HashMap::new(), VecDeque::new())),
        }
    }

    pub fn insert(&self, task: TaskId, context: ReplyContext) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if !state.0.contains_key(&task) {
            state.1.push_back(task);
        }
        state.0.insert(task, context);
        while state.0.len() > self.capacity {
            if let Some(old) = state.1.pop_front() {
                state.0.remove(&old);
            }
        }
    }

    fn take(&self, task: TaskId) -> Option<ReplyContext> {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .0
            .remove(&task)
    }

    fn get(&self, task: TaskId) -> Option<ReplyContext> {
        self.state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .0
            .get(&task)
            .cloned()
    }
}

impl Default for ReplyRegistry {
    fn default() -> Self {
        Self::new(DEFAULT_REPLY_CAPACITY)
    }
}

pub struct TerminalReplyConsumer {
    sender: Arc<dyn MatrixSender>,
    replies: Arc<ReplyRegistry>,
}

impl TerminalReplyConsumer {
    pub fn new(sender: Arc<dyn MatrixSender>, replies: Arc<ReplyRegistry>) -> Self {
        Self { sender, replies }
    }
}

impl EventConsumer for TerminalReplyConsumer {
    fn consume<'a>(
        &'a self,
        event: &'a TaskEvent,
    ) -> crate::bus::BusFuture<'a, Result<(), ConsumerError>> {
        Box::pin(async move {
            let Some(context) = self.replies.get(event.task_id) else {
                return Ok(());
            };
            match send_task_terminal_reply(self.sender.as_ref(), &context, &event.payload).await {
                Ok(true) => {
                    self.replies.take(event.task_id);
                    Ok(())
                }
                Ok(false) => Ok(()),
                Err(_) => {
                    self.replies.take(event.task_id);
                    Err(ConsumerError::Failed {
                        reason: "terminal Matrix reply failed".into(),
                    })
                }
            }
        })
    }
}

pub struct ReloadingMonitorSender {
    sender: Arc<dyn MonitorSender>,
    reload: Arc<ReloadController>,
}

impl ReloadingMonitorSender {
    pub fn new(sender: Arc<dyn MonitorSender>, reload: Arc<ReloadController>) -> Self {
        Self { sender, reload }
    }
}

impl MonitorSender for ReloadingMonitorSender {
    fn send<'a>(&'a self, _room_id: &'a str, message: &'a ObserverMessage) -> ObserverFuture<'a> {
        Box::pin(async move {
            let snapshot = self.reload.snapshot();
            let Some(room) = &snapshot.hot.monitor_room else {
                return Ok(());
            };
            self.sender
                .send(room, message)
                .await
                .map_err(|_| ObserverSendError)
        })
    }
}

pub struct MatrixIngress {
    receiver: mpsc::Receiver<InboundMatrixEvent>,
    repository: Arc<dyn Repository>,
    registry: Arc<EndpointRegistry>,
    admission: Arc<dyn DurableMatrixAdmission>,
    sender: Arc<dyn MatrixSender>,
    reload: Arc<ReloadController>,
    cancellation: Cancellation,
    ledger: Arc<CommandLedger>,
    replies: Arc<ReplyRegistry>,
    dedup: EventDedup,
    retry: Option<Arc<dyn RetryAdmission>>,
    queue: Option<Arc<crate::storage::ReliabilityStore>>,
    workflow_bus: Option<Arc<dyn crate::bus::Bus>>,
    reap: Option<Arc<dyn crate::matrix::ReapControl>>,
    dispositions: Option<mpsc::Sender<Result<(), crate::matrix::MatrixError>>>,
    #[cfg(test)]
    test_inject: Option<mpsc::Sender<InboundMatrixEvent>>,
}

impl MatrixIngress {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        receiver: mpsc::Receiver<InboundMatrixEvent>,
        repository: Arc<dyn Repository>,
        registry: Arc<EndpointRegistry>,
        admission: Arc<dyn DurableMatrixAdmission>,
        sender: Arc<dyn MatrixSender>,
        reload: Arc<ReloadController>,
        cancellation: Cancellation,
        ledger: Arc<CommandLedger>,
        replies: Arc<ReplyRegistry>,
        dedup_capacity: usize,
    ) -> Self {
        assert!(dedup_capacity > 0);
        Self {
            receiver,
            repository,
            registry,
            admission,
            sender,
            reload,
            cancellation,
            ledger,
            replies,
            dedup: EventDedup::new(dedup_capacity).expect("positive dedup capacity"),
            retry: None,
            queue: None,
            workflow_bus: None,
            reap: None,
            dispositions: None,
            #[cfg(test)]
            test_inject: None,
        }
    }

    pub fn with_workflow_bus(mut self, bus: Arc<dyn crate::bus::Bus>) -> Self {
        self.workflow_bus = Some(bus);
        self
    }

    pub fn with_queue_control_store(
        mut self,
        queue: Arc<crate::storage::ReliabilityStore>,
    ) -> Self {
        self.queue = Some(queue);
        self
    }

    pub fn with_reap_control(mut self, reap: Arc<dyn crate::matrix::ReapControl>) -> Self {
        self.reap = Some(reap);
        self
    }

    pub fn with_retry_admission(mut self, retry: Arc<dyn RetryAdmission>) -> Self {
        self.retry = Some(retry);
        self
    }

    pub(crate) fn with_dispositions(
        mut self,
        dispositions: mpsc::Sender<Result<(), crate::matrix::MatrixError>>,
    ) -> Self {
        self.dispositions = Some(dispositions);
        self
    }

    pub fn start(self) -> MatrixIngressHandle {
        self.start_supervised(|_| {})
    }

    pub(crate) fn start_supervised(
        self,
        on_exit: impl FnOnce(&'static str) + Send + 'static,
    ) -> MatrixIngressHandle {
        #[cfg(test)]
        let test_inject = self.test_inject.clone();
        let (shutdown, receiver) = watch::channel(false);
        let alive = Arc::new(AtomicBool::new(true));
        let owner =
            crate::app::required_owner::RequiredOwner::observed(Arc::clone(&alive), on_exit);
        let join = tokio::spawn(async move {
            let _owner = owner;
            self.run(receiver).await;
        });
        MatrixIngressHandle {
            shutdown,
            join,
            alive,
            #[cfg(test)]
            test_inject,
        }
    }

    async fn run(mut self, mut shutdown: watch::Receiver<bool>) {
        loop {
            let event = tokio::select! {
                biased;
                changed = shutdown.changed() => {
                    let _ = changed;
                    return;
                }
                event = self.receiver.recv() => event,
            };
            let Some(event) = event else { return };
            let disposition = self.process_event(event).await;
            if let Some(dispositions) = &self.dispositions
                && dispositions.send(disposition).await.is_err()
            {
                return;
            }
        }
    }

    async fn process_event(
        &mut self,
        event: InboundMatrixEvent,
    ) -> Result<(), crate::matrix::MatrixError> {
        let snapshot = self.reload.snapshot();
        // JSON-shaped input is structured and never falls through to chat,
        // including malformed/unknown workflow envelopes.
        if event.body.trim_start().starts_with('{') {
            let Some(principal) = snapshot.hot.workflow.principal(&event.sender) else {
                return Ok(());
            };
            let Ok(envelope) = crate::models::parse_workflow(&event.body) else {
                return Ok(());
            };
            if envelope.from != principal.endpoint
                || !crate::models::authorize_workflow(principal.role, envelope.kind)
            {
                return Ok(());
            }
            let (Some(store), Some(bus)) = (&self.queue, &self.workflow_bus) else {
                return Err(crate::matrix::MatrixError::Storage);
            };
            if bus.workflow_runtime_instance().is_none() {
                return Err(crate::matrix::MatrixError::Storage);
            }
            // A replay must not create a conversation for the replay's thread.
            // This lookup is not admission: the router still validates the winner.
            let conversation_id = match self
                .repository
                .get_task(envelope.task_id)
                .await
                .map_err(|_| crate::matrix::MatrixError::Storage)?
            {
                Some(task) => task.conversation_id,
                None => {
                    resolve_conversation(
                        self.repository.as_ref(),
                        &event.room_id,
                        event.thread_root.as_deref(),
                    )
                    .await
                    .map_err(|_| crate::matrix::MatrixError::Storage)?
                    .id
                }
            };
            let context = crate::bus::AdmissionContext {
                transport: "matrix-workflow".into(),
                external_event_id: event.event_id.clone(),
                room_id: event.room_id.clone(),
                thread_root: event.thread_root.clone(),
                reply_event_id: event.event_id.clone(),
                monitor_room: snapshot.hot.monitor_room.clone(),
                monitor_generation: snapshot.generation,
            };
            match crate::matrix::router::route_workflow_with_context(
                &envelope,
                conversation_id,
                &self.registry,
                store,
                bus.as_ref(),
                principal,
                context,
            )
            .await
            {
                Ok(crate::matrix::router::WorkflowRouteOutcome::Inserted(task)) => {
                    self.replies.insert(
                        task.task_id,
                        ReplyContext {
                            room_id: event.room_id,
                            thread_root: event.thread_root,
                            event_id: event.event_id,
                        },
                    )
                }
                Ok(crate::matrix::router::WorkflowRouteOutcome::Replay(_)) => {}
                Err(RouteError::Bus) => return Err(crate::matrix::MatrixError::Storage),
                Err(_) => {}
            }
            return Ok(());
        }
        let mut admin = AdminHandler::new(
            Arc::clone(&self.repository),
            self.cancellation.clone(),
            Arc::clone(&self.sender),
            snapshot.hot.admin.clone(),
            Arc::clone(&self.ledger),
        );
        if let Some(retry) = &self.retry {
            admin = admin.with_retry_admission(Arc::clone(retry));
        }
        if let Some(queue) = &self.queue {
            admin = admin.with_queue_control(Arc::clone(queue));
        }
        if let Some(reap) = &self.reap {
            admin = admin.with_reap_control(Arc::clone(reap));
        }
        match admin.handle(&event).await {
            Ok(AdminResult::Replied) | Err(_) => return Ok(()),
            Ok(AdminResult::Ordinary) => {}
        }
        let conversation = resolve_conversation(
            self.repository.as_ref(),
            &event.room_id,
            event.thread_root.as_deref(),
        )
        .await
        .map_err(|_| crate::matrix::MatrixError::Storage)?;
        let context = ReplyContext {
            room_id: event.room_id.clone(),
            thread_root: event.thread_root.clone(),
            event_id: event.event_id.clone(),
        };
        match route_event_durable(
            &event,
            conversation.id,
            &snapshot.hot.route,
            &snapshot.hot.permissions,
            &self.registry,
            self.admission.as_ref(),
            &mut self.dedup,
            snapshot.hot.monitor_room.clone(),
            snapshot.generation,
        )
        .await
        {
            Ok(task) => self.replies.insert(task.task_id, context),
            Err(RouteError::Forbidden) => {
                let _ = send_permission_denied(self.sender.as_ref(), &context).await;
            }
            Err(RouteError::Bus) => return Err(crate::matrix::MatrixError::Storage),
            Err(RouteError::NoRoute | RouteError::Target | RouteError::Ambiguous)
                if crate::matrix::ingress_decision::unavailable_reply(
                    &event,
                    &snapshot.hot.route,
                    &snapshot.hot.permissions,
                    snapshot.hot.monitor_room.as_deref(),
                ) && self.dedup.mark(&event.room_id, &event.event_id) =>
            {
                tracing::warn!(event_id = %event.event_id, category = "route-unavailable", "authorized request has no usable Agent route");
                let _ = tokio::time::timeout(
                    std::time::Duration::from_secs(10),
                    self.sender.send_reply(
                        &context,
                        "No enabled Agent route is available for this request.",
                    ),
                )
                .await;
            }
            Err(_) => {}
        }
        Ok(())
    }
}

pub struct MatrixIngressHandle {
    shutdown: watch::Sender<bool>,
    join: tokio::task::JoinHandle<()>,
    alive: Arc<AtomicBool>,
    #[cfg(test)]
    test_inject: Option<mpsc::Sender<InboundMatrixEvent>>,
}

impl MatrixIngressHandle {
    pub fn alive(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.alive)
    }
    pub async fn shutdown(self) {
        let _ = self.shutdown.send(true);
        let _ = self.join.await;
    }

    #[cfg(test)]
    pub async fn inject(&self, event: InboundMatrixEvent) -> Result<(), InboundMatrixEvent> {
        match &self.test_inject {
            Some(sender) => sender.send(event).await.map_err(|error| error.0),
            None => Err(event),
        }
    }
}

#[cfg(test)]
#[path = "ingress_liveness_tests.rs"]
mod liveness_tests;
