//! Sink for `notifications/resources/*` events received from an MCP server.
//!
//! `RmcpClient` only forwards notifications; it does not interpret them. Higher
//! layers install a [`ResourceObserver`] when constructing the client so they
//! can decide how to react (e.g. wake an agent turn, emit a UI event).

use std::sync::Arc;

use rmcp::model::ResourceUpdatedNotificationParam;

/// Receives `notifications/resources/updated` and
/// `notifications/resources/list_changed` from an MCP server.
///
/// Implementations must be cheap to clone via `Arc` and safe to invoke from
/// the rmcp notification dispatcher. Calls are best-effort: returning early is
/// acceptable, but blocking the dispatcher will stall later MCP traffic.
pub trait ResourceObserver: Send + Sync + 'static {
    /// Called when the server sends `notifications/resources/updated`.
    fn on_resource_updated(&self, params: ResourceUpdatedNotificationParam);

    /// Called when the server sends `notifications/resources/list_changed`.
    fn on_resource_list_changed(&self);
}

/// No-op observer used when callers do not need to react to resource events.
pub(crate) struct NoopResourceObserver;

impl ResourceObserver for NoopResourceObserver {
    fn on_resource_updated(&self, _params: ResourceUpdatedNotificationParam) {}
    fn on_resource_list_changed(&self) {}
}

pub(crate) fn noop_observer() -> Arc<dyn ResourceObserver> {
    Arc::new(NoopResourceObserver)
}
