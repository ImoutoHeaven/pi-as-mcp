//! MCP Resources and Resource Templates (`docs/design.md` §3.5).

use crate::docs::{Discovery, DocsError};
use rmcp::model::{
    CacheScope, ErrorCode, ListResourceTemplatesResult, ListResourcesResult,
    PaginatedRequestParams, ProtocolVersion, ReadResourceRequestParams, ReadResourceResponse,
    ReadResourceResult, Resource, ResourceContents, ResourceTemplate, ResultType,
};
use rmcp::{ErrorData, RoleServer, service::RequestContext};

pub(crate) const URI_HELP: &str = "pi://help";
pub(crate) const URI_VERSION: &str = "pi://version";
pub(crate) const URI_MODELS: &str = "pi://models";
pub(crate) const URI_EXTENSIONS: &str = "pi://extensions";
pub(crate) const URI_MCP: &str = "pi://mcp";
pub(crate) const URI_DOCS: &str = "pi://docs";
pub(crate) const URI_DOCS_PREFIX: &str = "pi://docs/";
pub(crate) const URI_DOCS_TEMPLATE: &str = "pi://docs/{name}";

fn supports_v2026_hints(context: &RequestContext<RoleServer>) -> bool {
    context
        .protocol_version()
        .is_some_and(|v| v >= ProtocolVersion::V_2026_07_28)
}

pub(crate) fn list_resources(
    _request: Option<PaginatedRequestParams>,
    context: &RequestContext<RoleServer>,
) -> Result<ListResourcesResult, ErrorData> {
    let v2026 = supports_v2026_hints(context);
    let resources = vec![
        Resource::new(URI_HELP, "pi-help")
            .with_description("Full `pi --help` CLI usage reference")
            .with_mime_type("text/plain"),
        Resource::new(URI_VERSION, "pi-version")
            .with_description("Installed Pi version (`pi --version`)")
            .with_mime_type("text/plain"),
        Resource::new(URI_MODELS, "pi-models")
            .with_description("Available Pi models (`pi --list-models`)")
            .with_mime_type("text/plain"),
        Resource::new(URI_EXTENSIONS, "pi-extensions")
            .with_description("Installed Pi packages and extensions (`pi list`)")
            .with_mime_type("text/plain"),
        Resource::new(URI_MCP, "pi-mcp")
            .with_description("Configured Pi MCP servers (`pi mcp list`)")
            .with_mime_type("text/plain"),
        Resource::new(URI_DOCS, "pi-docs")
            .with_description("Index of bundled Pi Markdown documentation files")
            .with_mime_type("text/plain"),
    ];
    Ok(ListResourcesResult {
        result_type: v2026.then_some(ResultType::COMPLETE),
        ttl_ms: v2026.then_some(0),
        cache_scope: v2026.then_some(CacheScope::Public),
        resources,
        next_cursor: None,
        meta: None,
    })
}

pub(crate) fn list_resource_templates(
    _request: Option<PaginatedRequestParams>,
    context: &RequestContext<RoleServer>,
) -> Result<ListResourceTemplatesResult, ErrorData> {
    let v2026 = supports_v2026_hints(context);
    let template = ResourceTemplate::new(URI_DOCS_TEMPLATE, "pi-doc")
        .with_description(
            "Bundled Pi documentation Markdown file (e.g. pi://docs/rpc-commands.md, pi://docs/cli.md)",
        )
        .with_mime_type("text/markdown");
    Ok(ListResourceTemplatesResult {
        result_type: v2026.then_some(ResultType::COMPLETE),
        ttl_ms: v2026.then_some(0),
        cache_scope: v2026.then_some(CacheScope::Public),
        resource_templates: vec![template],
        next_cursor: None,
        meta: None,
    })
}

pub(crate) async fn read_resource(
    docs: &Discovery,
    request: ReadResourceRequestParams,
    context: &RequestContext<RoleServer>,
) -> Result<ReadResourceResponse, ErrorData> {
    let uri = request.uri;
    let (mime_type, text) = match uri.as_str() {
        URI_HELP => ("text/plain", docs.help().await.map_err(docs_error_to_rmcp)?),
        URI_VERSION => (
            "text/plain",
            docs.version().await.map_err(docs_error_to_rmcp)?,
        ),
        URI_MODELS => (
            "text/plain",
            docs.models().await.map_err(docs_error_to_rmcp)?,
        ),
        URI_EXTENSIONS => (
            "text/plain",
            docs.extensions().await.map_err(docs_error_to_rmcp)?,
        ),
        URI_MCP => (
            "text/plain",
            docs.mcp_list().await.map_err(docs_error_to_rmcp)?,
        ),
        URI_DOCS => {
            let names = docs.list_docs().map_err(docs_error_to_rmcp)?;
            ("text/plain", names.join("\n"))
        }
        other => {
            if let Some(name) = other.strip_prefix(URI_DOCS_PREFIX) {
                let content = docs.read_doc(name).map_err(docs_error_to_rmcp)?;
                ("text/markdown", content)
            } else {
                return Err(ErrorData::new(
                    ErrorCode::RESOURCE_NOT_FOUND,
                    format!("unknown resource URI: {other}"),
                    None,
                ));
            }
        }
    };

    let contents = ResourceContents::TextResourceContents {
        uri,
        mime_type: Some(mime_type.to_owned()),
        text,
        meta: None,
    };
    let mut result = ReadResourceResult::new(vec![contents]);
    if supports_v2026_hints(context) {
        result = result.with_ttl_ms(0).with_cache_scope(CacheScope::Public);
    }
    Ok(ReadResourceResponse::Complete(result))
}

pub(crate) fn docs_error_to_rmcp(err: DocsError) -> ErrorData {
    match err {
        DocsError::NotFound(name) => ErrorData::new(
            ErrorCode::RESOURCE_NOT_FOUND,
            format!("documentation file not found: {name}"),
            None,
        ),
        DocsError::InvalidDocName { name, reason } => ErrorData::invalid_params(
            format!("invalid documentation name {name:?}: {reason}"),
            None,
        ),
        other => ErrorData::internal_error(other.to_string(), None),
    }
}
