use super::AppState;
use super::response::Refusal;
use axum::extract::State;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::ws::rejection::WebSocketUpgradeRejection;
use axum::response::{IntoResponse, Response};
use std::sync::Arc;

/// `GET /synapse/nostr`: the relay, over a WebSocket.
pub async fn nostr_relay(
    State(state): State<Arc<AppState>>,
    upgrade: Result<WebSocketUpgrade, WebSocketUpgradeRejection>,
) -> Response {
    let Some(bridge) = state.pipeline.nostr.clone() else {
        return Refusal::disabled("relay_unavailable").into_response();
    };
    let upgrade = match upgrade {
        Ok(upgrade) => upgrade,
        Err(rejection) => return rejection.into_response(),
    };
    let max_message_bytes = state
        .config
        .nostr
        .as_ref()
        .map_or(256 * 1024, |nostr| nostr.max_ws_message_bytes);
    let pipeline = state.pipeline.clone();
    upgrade
        .max_message_size(max_message_bytes)
        .on_upgrade(move |socket| crate::relay::handle_connection(socket, bridge, pipeline))
}
