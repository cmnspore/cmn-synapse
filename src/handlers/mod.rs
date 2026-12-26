//! The HTTP API.

pub mod admin;
pub mod documents;
#[cfg(feature = "nostr")]
pub mod nostr;
mod params;
pub mod pulse;
pub mod response;
#[cfg(feature = "ruvector")]
pub mod search;

use self::response::{ApiResult, LogMeta, Refusal, Success};
use crate::config::AppConfig;
use crate::ingest::Pipeline;
use crate::storage::SharedStorage;
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::header::{CONTENT_LENGTH, CONTENT_TYPE};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Router, middleware::from_fn};
use serde_json::{Value, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

pub struct AppState {
    pub config: Arc<AppConfig>,
    pub storage: SharedStorage,
    pub pipeline: Arc<Pipeline>,
    #[cfg(feature = "ruvector")]
    pub search: Option<Arc<crate::search::SearchEngine>>,
    /// Second and number of requests in it; see [`rate_limit_check`].
    rate: AtomicU64,
}

/// The bonds of this program say which conventions its modules implement.
const SPORE_CORE_JSON: &str = include_str!("../../spore.core.json");

impl AppState {
    pub fn new(
        config: Arc<AppConfig>,
        storage: SharedStorage,
        pipeline: Arc<Pipeline>,
        #[cfg(feature = "ruvector")] search: Option<Arc<crate::search::SearchEngine>>,
    ) -> Self {
        Self {
            config,
            storage,
            pipeline,
            #[cfg(feature = "ruvector")]
            search,
            rate: AtomicU64::new(0),
        }
    }

    fn has_search(&self) -> bool {
        #[cfg(feature = "ruvector")]
        return self.search.is_some();
        #[cfg(not(feature = "ruvector"))]
        false
    }

    fn has_nostr(&self) -> bool {
        #[cfg(feature = "nostr")]
        return self.pipeline.nostr.is_some();
        #[cfg(not(feature = "nostr"))]
        false
    }

    /// Conventions that this process serves now: name, and ID of the strain.
    fn modules(&self) -> Vec<(&'static str, &'static str)> {
        let mut modules = vec![("synapse", "strain-synapse")];
        if self.has_search() {
            modules.push(("search", "strain-synapse-search"));
        }
        if self.has_nostr() {
            modules.push(("nostr", "strain-synapse-nostr"));
        }
        modules
    }

    fn capabilities(&self) -> Vec<&'static str> {
        self.modules().into_iter().map(|(name, _)| name).collect()
    }
}

pub fn create_router(state: Arc<AppState>) -> Router<()> {
    let router = Router::new()
        .route("/health", get(health))
        .route("/synapse/cmn/{domain}", get(documents::get_cmn))
        .route(
            "/synapse/cmn/{domain}/tastes",
            get(documents::get_cmn_tastes),
        )
        .route("/synapse/mycelium/{hash}", get(documents::get_mycelium))
        .route("/synapse/taste/{hash}", get(documents::get_taste))
        .route("/synapse/spore/{hash}", get(documents::get_spore))
        .route(
            "/synapse/spore/{hash}/bonds",
            get(documents::get_spore_bonds),
        )
        .route(
            "/synapse/spore/{hash}/tastes",
            get(documents::get_spore_tastes),
        )
        .route("/synapse/pulse", post(pulse::handle_pulse))
        .route("/synapse/admin/status", get(admin::admin_status));

    // Routes of modules exist in any case, and say so when the module is off.
    #[cfg(feature = "nostr")]
    let router = router.route("/synapse/nostr", get(nostr::nostr_relay));
    #[cfg(not(feature = "nostr"))]
    let router = router.route(
        "/synapse/nostr",
        get(|| async { Refusal::disabled("relay_unavailable") }),
    );
    #[cfg(feature = "ruvector")]
    let router = router.route("/synapse/search", get(search::handle_search));
    #[cfg(not(feature = "ruvector"))]
    let router = router.route(
        "/synapse/search",
        get(|| async { Refusal::disabled("search_unavailable") }),
    );

    let limits = &state.config.rate_limit;
    let max_concurrent = usize::try_from(limits.max_concurrent_requests).unwrap_or(usize::MAX);
    let mut router = router
        .layer(DefaultBodyLimit::max(state.config.pulse.max_body_bytes))
        .layer(from_fn(envelope_errors));
    if limits.requests_per_second > 0 {
        router = router.layer(middleware::from_fn_with_state(state.clone(), rate_limit));
    }
    router = router.layer(middleware::from_fn_with_state(state.clone(), access_log));
    if max_concurrent > 0 {
        router = router.layer(tower::limit::ConcurrencyLimitLayer::new(
            max_concurrent.min(tokio::sync::Semaphore::MAX_PERMITS),
        ));
    }
    router.with_state(state)
}

/// `GET /health`: what this process serves now.
async fn health(State(state): State<Arc<AppState>>) -> ApiResult {
    let strains: Vec<&str> = state.modules().into_iter().map(|(_, id)| id).collect();
    let program: Value = serde_json::from_str(SPORE_CORE_JSON).map_err(anyhow::Error::from)?;
    let mut bonds: Vec<Value> = program["bonds"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|bond| {
            bond["relation"] == "follows"
                && bond["id"].as_str().is_some_and(|id| strains.contains(&id))
        })
        .cloned()
        .collect();
    bonds.extend(state.config.bonds.iter().map(|bond| json!(bond)));
    Ok(Success::new(json!({
        "capabilities": state.capabilities(),
        "bonds": bonds,
    })))
}

/// Put errors of the router and its extractors into the envelope.
async fn envelope_errors(request: Request, next: Next) -> Response {
    let response = next.run(request).await;
    let status = response.status();
    let is_error = status.is_client_error() || status.is_server_error();
    if !is_error || response.extensions().get::<LogMeta>().is_some() {
        return response;
    }
    let mut headers = response.headers().clone();
    headers.remove(CONTENT_TYPE);
    headers.remove(CONTENT_LENGTH);
    let mut enveloped = Refusal::of_status(status).into_response();
    enveloped.headers_mut().extend(headers);
    enveloped
}

async fn access_log(State(state): State<Arc<AppState>>, request: Request, next: Next) -> Response {
    let method = request.method().to_string();
    let path = request.uri().path().to_string();
    let start = std::time::Instant::now();
    let response = next.run(request).await;

    let mut fields = json!({
        "method": method,
        "path": path,
        "status_code": response.status().as_u16(),
    });
    if let Some(meta) = response.extensions().get::<LogMeta>() {
        if let Some(result) = &meta.result {
            fields["result"] = result.clone();
        }
        if let Some(error) = &meta.error {
            fields["error"] = error.clone();
        }
    }
    let duration_ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
    let event = agent_first_data::json_log(fields)
        .trace(serde_json::Map::from_iter([(
            "duration_ms".to_owned(),
            json!(duration_ms),
        )]))
        .timestamp_now()
        .build();
    let mut emitter = agent_first_data::cli::CliEmitter::from_output_to(
        agent_first_data::cli::OutputTo::Split,
        state.config.output_format(),
    );
    let _ = emitter.emit(event);
    response
}

/// Count a request in the current second. The second (upper half) and the count
/// (lower half) are one number, so both change together.
fn rate_limit_check(rate: &AtomicU64, max_per_second: u64, now_s: u64) -> bool {
    let window = now_s & 0xFFFF_FFFF;
    rate.try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
        let count = if current >> 32 == window {
            current & 0xFFFF_FFFF
        } else {
            0
        };
        (count < max_per_second.min(0xFFFF_FFFF)).then(|| (window << 32) | (count + 1))
    })
    .is_ok()
}

async fn rate_limit(State(state): State<Arc<AppState>>, request: Request, next: Next) -> Response {
    let max_per_second = state.config.rate_limit.requests_per_second;
    let now_s = crate::time::now_epoch_ms() / 1000;
    if rate_limit_check(&state.rate, max_per_second, now_s) {
        next.run(request).await
    } else {
        // The window is one second.
        Refusal::rate_limited(1).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_rate_limit_counts_within_one_second() {
        let rate = AtomicU64::new(0);
        assert!(rate_limit_check(&rate, 2, 100));
        assert!(rate_limit_check(&rate, 2, 100));
        assert!(!rate_limit_check(&rate, 2, 100));
        assert!(rate_limit_check(&rate, 2, 101));
    }
}
