use super::AppState;
use super::response::{ApiResult, Refusal, Success};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header::AUTHORIZATION};
use serde_json::{Value, json};
use std::sync::Arc;
use subtle::ConstantTimeEq;

/// `GET /synapse/admin/status`: domains, counts, and queues of this node.
pub async fn admin_status(State(state): State<Arc<AppState>>, headers: HeaderMap) -> ApiResult {
    authorize(&state, &headers)?;
    let domains: Vec<Value> = state
        .storage
        .domains()
        .await?
        .into_iter()
        .map(|record| {
            json!({
                "domain": record.domain,
                "serial": record.pin.map(|pin| pin.serial),
                "checked_at_epoch_ms": record.checked_at_epoch_ms,
                "mycelium": record.mycelium,
                "sync_at_epoch_ms": record.sync_at_epoch_ms,
                "sync_failures": record.sync_failures,
                "sync_error": record.sync_error,
            })
        })
        .collect();
    let counts = state.storage.counts().await?;
    Ok(Success::new(json!({
        "domains": domains,
        "counts": {
            "domains": counts.domains,
            "spores": counts.spores,
            "mycelia": counts.mycelia,
            "tastes": counts.tastes,
        },
        "queues": {
            "domain_syncs": counts.pending_syncs,
            "search_index": counts.pending_index,
        },
        "capabilities": state.capabilities(),
    })))
}

fn authorize(state: &AppState, headers: &HeaderMap) -> Result<(), Refusal> {
    let Some(expected) = &state.config.admin_token_secret else {
        return Err(Refusal::disabled("admin_unavailable"));
    };
    let offered = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .unwrap_or_default();
    if bool::from(offered.as_bytes().ct_eq(expected.as_bytes())) {
        Ok(())
    } else {
        Err(Refusal::new(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "wrong or missing admin token",
        ))
    }
}
