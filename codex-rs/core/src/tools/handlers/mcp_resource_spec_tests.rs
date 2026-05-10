use super::*;
use codex_tools::JsonSchema;
use pretty_assertions::assert_eq;
use std::collections::BTreeMap;

#[test]
fn list_mcp_resources_tool_matches_expected_spec() {
    assert_eq!(
        create_list_mcp_resources_tool(/*messages*/ None, /*include_environment_id*/ false),
        ToolSpec::Function(ResponsesApiTool {
            name: "list_mcp_resources".to_string(),
            description: "Lists resources provided by MCP servers. Resources allow servers to share data that provides context to language models, such as files, database schemas, or application-specific information. Prefer resources over web search when possible.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(BTreeMap::from([
                    (
                        "server".to_string(),
                        JsonSchema::string(Some(
                                "MCP server name. Omit to list resources from every configured server."
                                    .to_string(),
                            ),),
                    ),
                    (
                        "cursor".to_string(),
                        JsonSchema::string(Some(
                                "Opaque cursor from a previous list_mcp_resources call; omit for the first page."
                                    .to_string(),
                            ),),
                    ),
                ]), /*required*/ None, Some(false.into())),
            output_schema: None,
        })
    );
}

#[test]
fn list_mcp_resource_templates_tool_matches_expected_spec() {
    assert_eq!(
        create_list_mcp_resource_templates_tool(/*messages*/ None, /*include_environment_id*/ false),
        ToolSpec::Function(ResponsesApiTool {
            name: "list_mcp_resource_templates".to_string(),
            description: "Lists resource templates provided by MCP servers. Parameterized resource templates allow servers to share data that takes parameters and provides context to language models, such as files, database schemas, or application-specific information. Prefer resource templates over web search when possible.".to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(BTreeMap::from([
                    (
                        "server".to_string(),
                        JsonSchema::string(Some(
                                "MCP server name. Omit to list resource templates from every configured server."
                                    .to_string(),
                            ),),
                    ),
                    (
                        "cursor".to_string(),
                        JsonSchema::string(Some(
                                "Opaque cursor from a previous list_mcp_resource_templates call; omit for the first page."
                                    .to_string(),
                            ),),
                    ),
                ]), /*required*/ None, Some(false.into())),
            output_schema: None,
        })
    );
}

#[test]
fn read_mcp_resource_tool_matches_expected_spec() {
    assert_eq!(
        create_read_mcp_resource_tool(/*messages*/ None, /*include_environment_id*/ false),
        ToolSpec::Function(ResponsesApiTool {
            name: "read_mcp_resource".to_string(),
            description:
                "Read a specific resource from an MCP server given the server name and resource URI."
                    .to_string(),
            strict: false,
            defer_loading: None,
            parameters: JsonSchema::object(BTreeMap::from([
                    (
                        "server".to_string(),
                        JsonSchema::string(Some(
                                "MCP server name exactly as configured. Must match the 'server' field returned by list_mcp_resources."
                                    .to_string(),
                            ),),
                    ),
                    (
                        "uri".to_string(),
                        JsonSchema::string(Some(
                                "Resource URI to read. Must be one of the URIs returned by list_mcp_resources."
                                    .to_string(),
                            ),),
                    ),
                ]), Some(vec!["server".to_string(), "uri".to_string()]), Some(false.into())),
            output_schema: None,
        })
    );
}

#[test]
fn subscription_tools_require_server_and_uri() {
    for (name, build) in [
        (
            "subscribe_mcp_resource",
            create_subscribe_mcp_resource_tool as fn(bool) -> ToolSpec,
        ),
        (
            "unsubscribe_mcp_resource",
            create_unsubscribe_mcp_resource_tool as fn(bool) -> ToolSpec,
        ),
    ] {
        for (include_environment_id, expected_properties) in [
            (false, vec!["server", "uri"]),
            (true, vec!["environment_id", "server", "uri"]),
        ] {
            let ToolSpec::Function(tool) = build(include_environment_id) else {
                panic!("{name} should be a function tool");
            };
            assert_eq!(tool.name, name);
            assert_eq!(
                tool.parameters.required.as_deref(),
                Some(["server".to_string(), "uri".to_string()].as_slice())
            );
            assert_eq!(
                tool.parameters
                    .properties
                    .expect("subscription tools expose properties")
                    .into_keys()
                    .collect::<Vec<_>>(),
                expected_properties
            );
        }
    }
}
