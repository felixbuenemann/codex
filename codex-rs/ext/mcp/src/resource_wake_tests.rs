use super::*;
use codex_extension_api::ExtensionWarning;
use pretty_assertions::assert_eq;

#[derive(Default)]
struct RecordingSink {
    events: Mutex<Vec<serde_json::Value>>,
}

impl ExtensionEventSink for RecordingSink {
    fn emit(&self, event: Event) {
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(serde_json::to_value(event.msg).expect("event serializes"));
    }

    fn emit_warning(&self, _warning: ExtensionWarning) {}
}

fn inner_with_sink() -> (Inner, Arc<RecordingSink>) {
    let sink = Arc::new(RecordingSink::default());
    let inner = Inner {
        thread_manager: Weak::new(),
        event_sink: sink.clone(),
        threads: Mutex::default(),
    };
    (inner, sink)
}

#[test]
fn wake_message_lists_updates_as_developer_input() {
    let updates = PendingUpdates::from([
        (McpServerKey::unscoped("docs"), "memo://a".to_string()),
        (
            McpServerKey::in_environment("remote", "docs"),
            "memo://b".to_string(),
        ),
    ]);
    let ResponseItem::Message { role, content, .. } = wake_message(&updates) else {
        panic!("wake must be a message");
    };
    assert_eq!(role, "developer");
    let [ContentItem::InputText { text }] = content.as_slice() else {
        panic!("wake must carry one text item");
    };
    let envelope: serde_json::Value = serde_json::from_str(text).expect("wake is JSON");
    assert_eq!(
        envelope,
        json!({
            "type": "mcp_resource_updated",
            "note": "Subscribed MCP resources changed. Call read_mcp_resource if you need their new contents.",
            "updates": [
                { "server": "docs", "uri": "memo://a" },
                { "server": "docs", "environment_id": "remote", "uri": "memo://b" },
            ],
        })
    );
}

#[test]
fn updates_are_pending_and_list_changes_only_notify() {
    let (inner, sink) = inner_with_sink();
    let thread_id = ThreadId::new();
    let pending = Mutex::new(PendingUpdates::new());
    let docs = McpServerKey::unscoped("docs");

    assert!(inner.record(
        thread_id,
        &pending,
        McpResourceNotification::Updated {
            server: docs.clone(),
            uri: "memo://a".to_string(),
        },
    ));
    assert!(inner.record(
        thread_id,
        &pending,
        McpResourceNotification::Updated {
            server: docs.clone(),
            uri: "memo://a".to_string(),
        },
    ));
    assert!(!inner.record(
        thread_id,
        &pending,
        McpResourceNotification::ListChanged {
            server: docs.clone(),
        },
    ));

    assert_eq!(
        *pending.lock().unwrap_or_else(PoisonError::into_inner),
        PendingUpdates::from([(docs, "memo://a".to_string())])
    );
    let updated = EventMsg::McpResourceUpdated(McpResourceUpdatedEvent {
        thread_id,
        server: "docs".to_string(),
        environment_id: None,
        uri: "memo://a".to_string(),
    });
    let list_changed = EventMsg::McpResourceListChanged(McpResourceListChangedEvent {
        thread_id,
        server: "docs".to_string(),
        environment_id: None,
    });
    let expected = [updated.clone(), updated, list_changed]
        .into_iter()
        .map(|msg| serde_json::to_value(msg).expect("event serializes"))
        .collect::<Vec<_>>();
    assert_eq!(
        *sink.events.lock().unwrap_or_else(PoisonError::into_inner),
        expected
    );
}
