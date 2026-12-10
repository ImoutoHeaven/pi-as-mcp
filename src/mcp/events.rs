//! SEP-3415 MCP Events (`2026-07-28`) wire handlers (`docs/design.md` §5.2).

use crate::session::{EventBus, EventBusError, PollEventsRequest, StreamEventsRequest, StreamItem};
use base64::Engine as _;
use rmcp::model::{
    CustomNotification, CustomResult, ErrorCode, GetMeta, RequestId, ServerNotification,
};
use rmcp::service::RequestContext;
use rmcp::{ErrorData, RoleServer};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;

/// Decode an HTTP `Mcp-Name` header value (plain visible ASCII or `=?base64?...?=`).
pub(crate) fn decode_mcp_header_value(raw: &str) -> Option<String> {
    if let Some(rest) = raw.strip_prefix("=?base64?") {
        let encoded = rest.strip_suffix("?=")?;
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .ok()?;
        return String::from_utf8(bytes).ok();
    }
    if raw.is_empty()
        || raw.starts_with(' ')
        || raw.ends_with(' ')
        || !raw.bytes().all(|b| (0x20..=0x7E).contains(&b))
    {
        return None;
    }
    Some(raw.to_owned())
}

/// Reject any `Mcp-Name` HTTP header on `events/list` (`-32020`).
pub(crate) fn reject_unexpected_mcp_name_header(
    context: &RequestContext<RoleServer>,
) -> Result<(), ErrorData> {
    let Some(parts) = context.extensions.get::<http::request::Parts>() else {
        return Ok(());
    };
    if parts.headers.get_all("mcp-name").iter().next().is_some() {
        return Err(ErrorData::header_mismatch(
            "events/list does not accept Mcp-Name header",
            None,
        ));
    }
    Ok(())
}

/// Validate the HTTP `Mcp-Name` header against `params.name` (`-32020` on mismatch/malformed/dup).
pub(crate) fn validate_mcp_name_header(
    context: &RequestContext<RoleServer>,
    expected_name: &str,
) -> Result<(), ErrorData> {
    let Some(parts) = context.extensions.get::<http::request::Parts>() else {
        return Ok(());
    };
    let mut values = parts.headers.get_all("mcp-name").iter();
    let Some(raw_header) = values.next() else {
        return Ok(());
    };
    if values.next().is_some() {
        return Err(ErrorData::header_mismatch(
            "duplicate Mcp-Name header is not allowed",
            None,
        ));
    }
    let raw_str = raw_header
        .to_str()
        .map_err(|_| ErrorData::header_mismatch("Mcp-Name header is not valid ASCII", None))?;
    let decoded = decode_mcp_header_value(raw_str)
        .ok_or_else(|| ErrorData::header_mismatch("Mcp-Name header is malformed", None))?;
    if decoded != expected_name {
        return Err(ErrorData::header_mismatch(
            format!("Mcp-Name header ({decoded:?}) does not match params.name ({expected_name:?})"),
            None,
        ));
    }
    Ok(())
}

/// Require `Accept: text/event-stream` on HTTP `events/stream` requests (`-32600`).
pub(crate) fn require_sse_accept_header(
    context: &RequestContext<RoleServer>,
) -> Result<(), ErrorData> {
    let Some(parts) = context.extensions.get::<http::request::Parts>() else {
        return Ok(());
    };
    if !accepts_event_stream(&parts.headers) {
        return Err(ErrorData::invalid_request(
            "events/stream requires Accept: text/event-stream",
            None,
        ));
    }
    Ok(())
}

/// Check whether an HTTP header map accepts `text/event-stream`.
pub(crate) fn accepts_event_stream(headers: &http::HeaderMap) -> bool {
    headers.get_all(http::header::ACCEPT).iter().any(|val| {
        val.to_str().ok().is_some_and(|s| {
            s.split(',').any(|part| {
                part.split(';')
                    .next()
                    .is_some_and(|media| media.trim().eq_ignore_ascii_case("text/event-stream"))
            })
        })
    })
}

pub(crate) fn event_bus_error_to_rmcp(err: EventBusError) -> ErrorData {
    let code = ErrorCode(err.code());
    let data = err.data();
    ErrorData::new(code, err.to_string(), data)
}

fn build_event_notification(
    method: &str,
    params: Value,
    subscription_id: &RequestId,
) -> ServerNotification {
    let mut notif = CustomNotification::new(method, Some(params));
    GetMeta::get_meta_mut(&mut notif).set_subscription_id(subscription_id.clone());
    ServerNotification::CustomNotification(notif)
}

async fn send_event_notification(
    context: &RequestContext<RoleServer>,
    method: &str,
    params: Value,
    subscription_id: &RequestId,
) -> bool {
    let notification = build_event_notification(method, params, subscription_id);
    tokio::select! {
        biased;
        _ = context.ct.cancelled() => false,
        sent = context.peer.send_notification(notification) => sent.is_ok(),
    }
}

fn stream_complete_result(subscription_id: &RequestId) -> CustomResult {
    let id_value = serde_json::to_value(subscription_id).unwrap_or(Value::Null);
    CustomResult::new(json!({
        "resultType": "complete",
        "_meta": {
            "io.modelcontextprotocol/subscriptionId": id_value
        }
    }))
}

pub(crate) async fn handle_events_list(
    bus: &EventBus,
    params: Option<Value>,
    context: RequestContext<RoleServer>,
) -> Result<CustomResult, ErrorData> {
    reject_unexpected_mcp_name_header(&context)?;
    if let Some(value) = params
        && !value.is_object()
        && !value.is_null()
    {
        return Err(ErrorData::invalid_params(
            "events/list params must be an object",
            None,
        ));
    }
    let result = bus.list_events();
    let value = serde_json::to_value(result)
        .map_err(|e| ErrorData::internal_error(format!("serialize events/list: {e}"), None))?;
    Ok(CustomResult::new(value))
}

pub(crate) async fn handle_events_poll(
    bus: &EventBus,
    params: Option<Value>,
    context: RequestContext<RoleServer>,
) -> Result<CustomResult, ErrorData> {
    let Some(raw) = params else {
        return Err(ErrorData::invalid_params(
            "events/poll requires params with `name`",
            None,
        ));
    };
    let req: PollEventsRequest = serde_json::from_value(raw)
        .map_err(|e| ErrorData::invalid_params(format!("invalid params: {e}"), None))?;
    validate_mcp_name_header(&context, &req.name)?;

    let response = bus.poll_events(req).map_err(event_bus_error_to_rmcp)?;
    let value = serde_json::to_value(response)
        .map_err(|e| ErrorData::internal_error(format!("serialize events/poll: {e}"), None))?;
    Ok(CustomResult::new(value))
}

pub(crate) async fn handle_events_stream(
    bus: &Arc<EventBus>,
    params: Option<Value>,
    context: RequestContext<RoleServer>,
) -> Result<CustomResult, ErrorData> {
    require_sse_accept_header(&context)?;
    let Some(raw) = params else {
        return Err(ErrorData::invalid_params(
            "events/stream requires params with `name`",
            None,
        ));
    };
    let req: StreamEventsRequest = serde_json::from_value(raw)
        .map_err(|e| ErrorData::invalid_params(format!("invalid params: {e}"), None))?;
    validate_mcp_name_header(&context, &req.name)?;

    let mut sub = bus.subscribe_stream(req).map_err(event_bus_error_to_rmcp)?;
    let sub_id = context.id.clone();

    let initial = serde_json::to_value(sub.initial_active())
        .map_err(|e| ErrorData::internal_error(format!("serialize active notice: {e}"), None))?;
    if !send_event_notification(&context, "notifications/events/active", initial, &sub_id).await {
        return Ok(stream_complete_result(&sub_id));
    }

    let heartbeat = Duration::from_millis(sub.heartbeat_ms());
    let sleep = tokio::time::sleep(heartbeat);
    tokio::pin!(sleep);

    loop {
        tokio::select! {
            biased;
            _ = context.ct.cancelled() => {
                return Ok(stream_complete_result(&sub_id));
            }
            item = sub.next() => {
                match item {
                    Some(StreamItem::Active(active)) => {
                        let payload = serde_json::to_value(active).unwrap_or(Value::Null);
                        if !send_event_notification(&context, "notifications/events/active", payload, &sub_id).await {
                            return Ok(stream_complete_result(&sub_id));
                        }
                        sleep.as_mut().reset(tokio::time::Instant::now() + heartbeat);
                    }
                    Some(StreamItem::Event(event)) => {
                        let payload = serde_json::to_value(event).unwrap_or(Value::Null);
                        if !send_event_notification(&context, "notifications/events/event", payload, &sub_id).await {
                            return Ok(stream_complete_result(&sub_id));
                        }
                        sleep.as_mut().reset(tokio::time::Instant::now() + heartbeat);
                    }
                    None => {
                        let terminated = json!({
                            "error": {
                                "code": -32000,
                                "message": "event bus closed"
                            }
                        });
                        send_event_notification(&context, "notifications/events/terminated", terminated, &sub_id).await;
                        return Ok(stream_complete_result(&sub_id));
                    }
                }
            }
            _ = &mut sleep => {
                let payload = json!({ "cursor": sub.current_cursor() });
                if !send_event_notification(&context, "notifications/events/heartbeat", payload, &sub_id).await {
                    return Ok(stream_complete_result(&sub_id));
                }
                sleep.as_mut().reset(tokio::time::Instant::now() + heartbeat);
            }
        }
    }
}
