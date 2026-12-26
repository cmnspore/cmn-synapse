use super::AppState;
use super::response::{ApiResult, Success};
use crate::ingest::Channel;
use axum::body::Bytes;
use axum::extract::State;
use serde_json::json;
use std::sync::Arc;

/// `POST /synapse/pulse`: the body is one signed document.
pub async fn handle_pulse(State(state): State<Arc<AppState>>, body: Bytes) -> ApiResult {
    let receipt = state.pipeline.ingest(&body, Channel::Pulse, None).await?;
    Ok(Success::new(json!({
        "status": receipt.status.as_str(),
        "uri": receipt.uri,
    }))
    .logged())
}
