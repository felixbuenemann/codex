use super::*;
use pretty_assertions::assert_eq;

fn drain(rx: &mut UnboundedReceiver<McpResourceNotification>) -> Vec<McpResourceNotification> {
    let mut out = Vec::new();
    while let Ok(notification) = rx.try_recv() {
        out.push(notification);
    }
    out
}

fn updated(uri: &str) -> ResourceUpdatedNotificationParam {
    ResourceUpdatedNotificationParam::new(uri)
}

#[test]
fn updated_notification_fires_only_for_subscribed_uris() {
    let registry = ResourceSubscriptionRegistry::default();
    let mut rx = registry
        .take_notifications()
        .expect("receiver available once");
    let docs = McpServerKey::unscoped("docs");
    let observer = registry.observer_for_server(docs.clone());

    observer.on_resource_updated(updated("memo://foo"));
    assert_eq!(drain(&mut rx), Vec::new());

    registry.record_subscribe(&docs, "memo://foo");
    observer.on_resource_updated(updated("memo://foo"));
    assert_eq!(
        drain(&mut rx),
        vec![McpResourceNotification::Updated {
            server: docs.clone(),
            uri: "memo://foo".to_string(),
        }]
    );

    registry.record_unsubscribe(&docs, "memo://foo");
    observer.on_resource_updated(updated("memo://foo"));
    assert_eq!(drain(&mut rx), Vec::new());
}

#[test]
fn subscriptions_are_scoped_by_environment() {
    let registry = ResourceSubscriptionRegistry::default();
    let mut rx = registry
        .take_notifications()
        .expect("receiver available once");
    let local = McpServerKey::unscoped("docs");
    let remote = McpServerKey::in_environment("remote", "docs");
    registry.record_subscribe(&local, "memo://foo");

    registry
        .observer_for_server(remote)
        .on_resource_updated(updated("memo://foo"));
    assert_eq!(drain(&mut rx), Vec::new());
}

#[test]
fn list_changed_carries_server_key() {
    let registry = ResourceSubscriptionRegistry::default();
    let mut rx = registry
        .take_notifications()
        .expect("receiver available once");
    let docs = McpServerKey::unscoped("docs");

    registry
        .observer_for_server(docs.clone())
        .on_resource_list_changed();
    assert_eq!(
        drain(&mut rx),
        vec![McpResourceNotification::ListChanged { server: docs }]
    );
}

#[test]
fn bookkeeping_and_receiver_ownership() {
    let registry = ResourceSubscriptionRegistry::default();
    let docs = McpServerKey::unscoped("docs");
    registry.record_subscribe(&docs, "memo://a");
    registry.record_subscribe(&docs, "memo://b");
    registry.record_unsubscribe(&docs, "memo://b");

    assert_eq!(
        (
            registry.is_subscribed(&docs, "memo://a"),
            registry.is_subscribed(&docs, "memo://b"),
        ),
        (true, false)
    );
    assert!(registry.take_notifications().is_some());
    assert!(registry.take_notifications().is_none());
}
