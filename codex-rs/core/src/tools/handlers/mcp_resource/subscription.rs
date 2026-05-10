use crate::function_tool::FunctionCallError;
use crate::tools::context::ToolEnvironments;
use crate::tools::context::ToolInvocation;
use crate::tools::handlers::mcp_resource_spec::create_subscribe_mcp_resource_tool;
use crate::tools::handlers::mcp_resource_spec::create_unsubscribe_mcp_resource_tool;
use crate::tools::registry::CoreToolRuntime;
use crate::tools::registry::ToolExecutor;
use codex_protocol::protocol::Event;
use codex_protocol::protocol::EventMsg;
use codex_protocol::protocol::McpInvocation;
use codex_protocol::protocol::McpResourceSubscribedEvent;
use codex_protocol::protocol::McpResourceUnsubscribedEvent;
use codex_tools::ToolName;
use codex_tools::ToolSpec;
use serde::Serialize;

use super::ReadResourceArgs;
use super::ResourceOperation;
use super::resolve_resource_server;
use super::resource_arguments;
use super::resource_environments;
use super::run_resource_operation;

#[derive(Clone, Copy)]
enum SubscriptionAction {
    Subscribe,
    Unsubscribe,
}

impl SubscriptionAction {
    fn tool_name(self) -> &'static str {
        match self {
            Self::Subscribe => "subscribe_mcp_resource",
            Self::Unsubscribe => "unsubscribe_mcp_resource",
        }
    }
}

#[derive(Debug, Serialize)]
struct SubscriptionPayload {
    status: &'static str,
    server: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    environment_id: Option<String>,
    uri: String,
}

/// Handles `subscribe_mcp_resource` and `unsubscribe_mcp_resource`.
pub struct McpResourceSubscriptionHandler {
    action: SubscriptionAction,
    spec: ToolSpec,
}

impl McpResourceSubscriptionHandler {
    pub fn subscribe(include_environment_id: bool) -> Self {
        Self {
            action: SubscriptionAction::Subscribe,
            spec: create_subscribe_mcp_resource_tool(include_environment_id),
        }
    }

    pub fn unsubscribe(include_environment_id: bool) -> Self {
        Self {
            action: SubscriptionAction::Unsubscribe,
            spec: create_unsubscribe_mcp_resource_tool(include_environment_id),
        }
    }

    async fn handle_call(
        &self,
        invocation: ToolInvocation,
    ) -> Result<Box<dyn crate::tools::context::ToolOutput>, FunctionCallError> {
        let ToolInvocation {
            session,
            step_context,
            call_id,
            payload,
            ..
        } = invocation;
        let mcp = &step_context.mcp;
        let action = self.action;

        let arguments = resource_arguments(&payload)?;
        let ReadResourceArgs {
            server,
            uri,
            environment_id,
        } = ReadResourceArgs::parse(arguments.clone())?;
        let server_key = resolve_resource_server(&step_context, &server, environment_id.as_deref());

        let invocation = McpInvocation {
            server: server.clone(),
            environment_id: server_key
                .as_ref()
                .ok()
                .and_then(|key| key.scoped_environment_id())
                .map(str::to_owned),
            tool: action.tool_name().to_string(),
            arguments: arguments.clone(),
        };

        run_resource_operation(&session, &step_context, &call_id, invocation, async {
            let server_key = server_key?;
            let (result, status) = match action {
                SubscriptionAction::Subscribe => {
                    (mcp.subscribe_resource(server_key, &uri).await, "subscribed")
                }
                SubscriptionAction::Unsubscribe => (
                    mcp.unsubscribe_resource(server_key, &uri).await,
                    "unsubscribed",
                ),
            };
            result.map_err(|err| {
                FunctionCallError::RespondToModel(format!("{} failed: {err:#}", action.tool_name()))
            })?;
            let server = server_key.name().to_owned();
            let scoped_environment_id = server_key.scoped_environment_id().map(str::to_owned);
            let msg = match action {
                SubscriptionAction::Subscribe => {
                    EventMsg::McpResourceSubscribed(McpResourceSubscribedEvent {
                        server: server.clone(),
                        environment_id: scoped_environment_id,
                        uri: uri.clone(),
                    })
                }
                SubscriptionAction::Unsubscribe => {
                    EventMsg::McpResourceUnsubscribed(McpResourceUnsubscribedEvent {
                        server: server.clone(),
                        environment_id: scoped_environment_id,
                        uri: uri.clone(),
                    })
                }
            };
            session
                .send_event_raw(Event {
                    id: call_id.to_string(),
                    msg,
                })
                .await;
            Ok(SubscriptionPayload {
                status,
                server,
                environment_id: mcp
                    .config()
                    .mcp_server_catalog
                    .exposure()
                    .environment_id(server_key)
                    .map(str::to_owned),
                uri,
            })
        })
        .await
    }
}

impl ToolExecutor<ToolInvocation> for McpResourceSubscriptionHandler {
    fn tool_name(&self) -> ToolName {
        ToolName::plain(self.action.tool_name())
    }

    fn spec(&self) -> ToolSpec {
        self.spec.clone()
    }

    fn supports_parallel_tool_calls(&self) -> bool {
        true
    }

    fn handle(&self, invocation: ToolInvocation) -> codex_tools::ToolExecutorFuture<'_> {
        Box::pin(self.handle_call(invocation))
    }
}

impl CoreToolRuntime for McpResourceSubscriptionHandler {
    fn environments_for_input(
        &self,
        invocation: &ToolInvocation,
    ) -> Result<ToolEnvironments, FunctionCallError> {
        // Subscriptions take the same server, URI, and environment arguments as reads.
        resource_environments(invocation, ResourceOperation::Read)
    }
}
