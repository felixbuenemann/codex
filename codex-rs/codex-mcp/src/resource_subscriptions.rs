//! Per-chat MCP resource subscription bookkeeping.
//!
//! [`ResourceSubscriptionRegistry`] tracks which `(server, uri)` pairs this chat
//! has an outstanding `resources/subscribe` for. Each private connection's
//! [`ResourceObserver`] reports `notifications/resources/*` back to the
//! registry, which republishes them on a single per-chat channel that a thread
//! lifecycle extension drains to wake the agent.
//!
//! The registry lives on [`crate::McpRuntime`] so it survives connection-set
//! replacement, mirroring how the runtime keeps its elicitation router.

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::PoisonError;

use codex_rmcp_client::ResourceObserver;
use codex_rmcp_client::ResourceUpdatedNotificationParam;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::mpsc::unbounded_channel;
use tracing::debug;

use crate::McpServerKey;

/// Notification published when an MCP server reports a resource change.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum McpResourceNotification {
    /// `notifications/resources/updated` for a URI this chat subscribed to.
    Updated { server: McpServerKey, uri: String },
    /// `notifications/resources/list_changed`. Carries no URI by spec.
    ListChanged { server: McpServerKey },
}

/// Cheap-to-clone handle shared by a chat's runtime, its clients, and their observers.
#[derive(Clone)]
pub(crate) struct ResourceSubscriptionRegistry {
    subscribed: Arc<StdMutex<HashMap<McpServerKey, BTreeSet<String>>>>,
    tx: UnboundedSender<McpResourceNotification>,
    rx: Arc<StdMutex<Option<UnboundedReceiver<McpResourceNotification>>>>,
}

impl Default for ResourceSubscriptionRegistry {
    fn default() -> Self {
        let (tx, rx) = unbounded_channel();
        Self {
            subscribed: Arc::default(),
            tx,
            rx: Arc::new(StdMutex::new(Some(rx))),
        }
    }
}

impl ResourceSubscriptionRegistry {
    /// Returns an observer that reports notifications for `server` to this registry.
    pub(crate) fn observer_for_server(&self, server: McpServerKey) -> Arc<dyn ResourceObserver> {
        Arc::new(McpResourceObserver {
            server,
            registry: self.clone(),
        })
    }

    pub(crate) fn record_subscribe(&self, server: &McpServerKey, uri: &str) {
        self.subscribed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(server.clone())
            .or_default()
            .insert(uri.to_string());
    }

    pub(crate) fn record_unsubscribe(&self, server: &McpServerKey, uri: &str) {
        let mut subscribed = self
            .subscribed
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(uris) = subscribed.get_mut(server) {
            uris.remove(uri);
            if uris.is_empty() {
                subscribed.remove(server);
            }
        }
    }

    /// Takes the chat's notification receiver. Returns `None` after the first call.
    pub(crate) fn take_notifications(&self) -> Option<UnboundedReceiver<McpResourceNotification>> {
        self.rx
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }

    fn is_subscribed(&self, server: &McpServerKey, uri: &str) -> bool {
        self.subscribed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(server)
            .is_some_and(|uris| uris.contains(uri))
    }

    fn dispatch(&self, notification: McpResourceNotification) {
        if self.tx.send(notification).is_err() {
            debug!("dropping MCP resource notification: receiver closed");
        }
    }
}

struct McpResourceObserver {
    server: McpServerKey,
    registry: ResourceSubscriptionRegistry,
}

impl ResourceObserver for McpResourceObserver {
    fn on_resource_updated(&self, params: ResourceUpdatedNotificationParam) {
        let uri = params.uri;
        // Ignore stale notifications for URIs this chat already unsubscribed from.
        if !self.registry.is_subscribed(&self.server, &uri) {
            return;
        }
        self.registry.dispatch(McpResourceNotification::Updated {
            server: self.server.clone(),
            uri,
        });
    }

    fn on_resource_list_changed(&self) {
        self.registry
            .dispatch(McpResourceNotification::ListChanged {
                server: self.server.clone(),
            });
    }
}

#[cfg(test)]
#[path = "resource_subscriptions_tests.rs"]
mod tests;
