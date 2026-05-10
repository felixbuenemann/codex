//! Wakes threads when MCP resources they subscribed to change.
//!
//! Each thread drains its own `notifications/resources/*` channel from the MCP runtime. Updates
//! are coalesced per `(server, uri)` and delivered as one developer message that starts a turn
//! when the thread is idle. A busy thread keeps the updates pending until it next becomes idle.
//! The resource itself is not fetched: the agent decides whether to call `read_mcp_resource`.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::PoisonError;
use std::sync::Weak;

use codex_core::StartIfIdleSubmission;
use codex_core::ThreadManager;
use codex_core::TurnInput;
use codex_core::TurnInputRequest;
use codex_core::TurnStartOptions;
use codex_extension_api::ExtensionEventSink;
use codex_extension_api::ExtensionFuture;
use codex_extension_api::ThreadIdleCause;
use codex_extension_api::ThreadIdleInput;
use codex_extension_api::ThreadLifecycleContributor;
use codex_extension_api::ThreadStartInput;
use codex_extension_api::ThreadStopInput;
use codex_mcp::McpResourceNotification;
use codex_mcp::McpServerKey;
use codex_protocol::ThreadId;
use codex_protocol::models::ContentItem;
use codex_protocol::models::ResponseItem;
use codex_protocol::protocol::Event;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::McpResourceListChangedEvent;
use codex_protocol::protocol::McpResourceUpdatedEvent;
use serde_json::json;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::JoinHandle;

/// Turn trigger recorded on turns started by a resource update.
pub const MCP_RESOURCE_UPDATED_TURN_TRIGGER: &str = "mcp_resource_updated";

type PendingUpdates = BTreeSet<(McpServerKey, String)>;

/// Thread lifecycle contributor that turns resource notifications into agent wakes.
pub struct McpResourceWake {
    inner: Arc<Inner>,
}

struct Inner {
    thread_manager: Weak<ThreadManager>,
    event_sink: Arc<dyn ExtensionEventSink>,
    threads: Mutex<HashMap<ThreadId, ThreadState>>,
}

struct ThreadState {
    pending: Arc<Mutex<PendingUpdates>>,
    drain: JoinHandle<()>,
}

impl McpResourceWake {
    pub fn new(
        thread_manager: Weak<ThreadManager>,
        event_sink: Arc<dyn ExtensionEventSink>,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                thread_manager,
                event_sink,
                threads: Mutex::default(),
            }),
        }
    }
}

impl Inner {
    fn pending(&self, thread_id: ThreadId) -> Option<Arc<Mutex<PendingUpdates>>> {
        self.threads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&thread_id)
            .map(|state| Arc::clone(&state.pending))
    }

    async fn drain(
        self: Arc<Self>,
        thread_id: ThreadId,
        pending: Arc<Mutex<PendingUpdates>>,
        mut notifications: UnboundedReceiver<McpResourceNotification>,
    ) {
        while let Some(notification) = notifications.recv().await {
            let mut burst = vec![notification];
            while let Ok(notification) = notifications.try_recv() {
                burst.push(notification);
            }
            let mut updated = false;
            for notification in burst {
                updated |= self.record(thread_id, &pending, notification);
            }
            if updated {
                self.wake_if_idle(thread_id, &pending).await;
            }
        }
    }

    /// Emits the client-facing event and returns whether the notification needs a wake.
    fn record(
        &self,
        thread_id: ThreadId,
        pending: &Mutex<PendingUpdates>,
        notification: McpResourceNotification,
    ) -> bool {
        let id = thread_id.to_string();
        match notification {
            McpResourceNotification::Updated { server, uri } => {
                self.event_sink.emit(Event {
                    id,
                    msg: EventMsg::McpResourceUpdated(McpResourceUpdatedEvent {
                        thread_id,
                        server: server.name().to_owned(),
                        environment_id: server.scoped_environment_id().map(str::to_owned),
                        uri: uri.clone(),
                    }),
                });
                pending
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert((server, uri));
                true
            }
            McpResourceNotification::ListChanged { server } => {
                self.event_sink.emit(Event {
                    id,
                    msg: EventMsg::McpResourceListChanged(McpResourceListChangedEvent {
                        thread_id,
                        server: server.name().to_owned(),
                        environment_id: server.scoped_environment_id().map(str::to_owned),
                    }),
                });
                false
            }
        }
    }

    async fn wake_if_idle(&self, thread_id: ThreadId, pending: &Mutex<PendingUpdates>) {
        let updates = pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if updates.is_empty() {
            return;
        }
        let Some(manager) = self.thread_manager.upgrade() else {
            return;
        };
        let Ok(thread) = manager.get_thread(thread_id).await else {
            return;
        };
        let request = TurnInputRequest::new(TurnInput::ResponseItem(wake_message(&updates)))
            .on_start(TurnStartOptions {
                turn_trigger: Some(MCP_RESOURCE_UPDATED_TURN_TRIGGER.to_string()),
                ..Default::default()
            });
        match thread.start_turn_if_idle(request).await {
            Ok(StartIfIdleSubmission::Started { .. }) => {
                // Keep updates that arrived while this turn was being started.
                let mut pending = pending.lock().unwrap_or_else(PoisonError::into_inner);
                for update in &updates {
                    pending.remove(update);
                }
            }
            Ok(StartIfIdleSubmission::NotSubmitted { reason }) => {
                tracing::debug!(%thread_id, ?reason, "MCP resource wake deferred until idle");
            }
            Err(error) => {
                tracing::warn!(%thread_id, %error, "failed to wake thread for MCP resource update");
            }
        }
    }
}

fn wake_message(updates: &PendingUpdates) -> ResponseItem {
    let updates: Vec<_> = updates
        .iter()
        .map(|(server, uri)| match server.scoped_environment_id() {
            Some(environment_id) => {
                json!({ "server": server.name(), "environment_id": environment_id, "uri": uri })
            }
            None => json!({ "server": server.name(), "uri": uri }),
        })
        .collect();
    let envelope = json!({
        "type": "mcp_resource_updated",
        "note": "Subscribed MCP resources changed. Call read_mcp_resource if you need their new contents.",
        "updates": updates,
    });
    ResponseItem::Message {
        encrypted_content: None,
        status: None,
        id: None,
        role: "developer".to_string(),
        content: vec![ContentItem::InputText {
            text: envelope.to_string(),
        }],
        phase: None,
        internal_chat_message_metadata_passthrough: None,
    }
}

fn thread_id_of(level_id: &str) -> Option<ThreadId> {
    match ThreadId::from_string(level_id) {
        Ok(thread_id) => Some(thread_id),
        Err(error) => {
            tracing::warn!(level_id, %error, "MCP resource wake received an invalid thread id");
            None
        }
    }
}

impl<C: Sync> ThreadLifecycleContributor<C> for McpResourceWake {
    fn on_thread_start<'a>(&'a self, input: ThreadStartInput<'a, C>) -> ExtensionFuture<'a, ()> {
        Box::pin(async move {
            let Some(thread_id) = thread_id_of(input.thread_store.level_id()) else {
                return;
            };
            let Some(notifications) = input
                .mcp_resource_client
                .as_ref()
                .and_then(|client| client.take_resource_notifications())
            else {
                return;
            };
            let pending = Arc::new(Mutex::new(PendingUpdates::new()));
            let drain = tokio::spawn(Arc::clone(&self.inner).drain(
                thread_id,
                Arc::clone(&pending),
                notifications,
            ));
            if let Some(previous) = self
                .inner
                .threads
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(thread_id, ThreadState { pending, drain })
            {
                previous.drain.abort();
            }
        })
    }

    fn on_thread_idle<'a>(&'a self, input: ThreadIdleInput<'a>) -> ExtensionFuture<'a, ()> {
        Box::pin(async move {
            // Leave an interrupted thread alone; the updates stay pending for its next idle.
            if input.cause == ThreadIdleCause::Interrupted {
                return;
            }
            let Some(thread_id) = thread_id_of(input.thread_store.level_id()) else {
                return;
            };
            if let Some(pending) = self.inner.pending(thread_id) {
                self.inner.wake_if_idle(thread_id, &pending).await;
            }
        })
    }

    fn on_thread_stop<'a>(&'a self, input: ThreadStopInput<'a>) -> ExtensionFuture<'a, ()> {
        Box::pin(async move {
            let Some(thread_id) = thread_id_of(input.thread_store.level_id()) else {
                return;
            };
            let state = self
                .inner
                .threads
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&thread_id);
            if let Some(state) = state {
                state.drain.abort();
                let _ = state.drain.await;
            }
        })
    }
}

#[cfg(test)]
#[path = "resource_wake_tests.rs"]
mod tests;
