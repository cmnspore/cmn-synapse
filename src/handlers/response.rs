//! The response envelope (Agent-First Data, protocol v1).

use crate::error::IngestError;
use agent_first_data::{Names, Redactor, json_error, json_result};
use axum::Json;
use axum::http::{HeaderValue, StatusCode, header::RETRY_AFTER};
use axum::response::{IntoResponse, Response};
use serde_json::{Map, Value, json};
use std::sync::OnceLock;
use tracing::warn;

/// Marks a response that is in the envelope, and carries what the access log shows.
#[derive(Clone, Default)]
pub struct LogMeta {
    pub result: Option<Value>,
    pub error: Option<Value>,
}

/// A successful response.
pub struct Success {
    result: Value,
    /// JSON Pointers of signed documents in the envelope.
    documents: &'static [&'static str],
    logged: bool,
}

pub type ApiResult = Result<Success, Refusal>;

impl Success {
    pub fn new(result: Value) -> Self {
        Self {
            result,
            documents: &[],
            logged: false,
        }
    }

    /// Redaction leaves signed documents alone: a changed one is worthless, and its
    /// field names are not ours.
    pub fn with_documents(result: Value, documents: &'static [&'static str]) -> Self {
        Self {
            documents,
            ..Self::new(result)
        }
    }

    /// Show the result in the access log.
    pub fn logged(mut self) -> Self {
        self.logged = true;
        self
    }

    fn envelope(self) -> (Value, bool) {
        let mut envelope = json_result(self.result).trace(trace()).build().into_value();
        let names = self
            .documents
            .iter()
            .try_fold(Names::new(), |names, path| names.foreign_at_path(path));
        match names {
            Ok(names) => Redactor::new().names(names).redact_in_place(&mut envelope),
            // Only a mistake in this program gets here; redacting too much is safe.
            Err(_) => Redactor::new().redact_in_place(&mut envelope),
        }
        (envelope, self.logged)
    }
}

impl IntoResponse for Success {
    fn into_response(self) -> Response {
        let (envelope, logged) = self.envelope();
        let meta = LogMeta {
            result: logged.then(|| envelope["result"].clone()),
            error: None,
        };
        respond(StatusCode::OK, envelope, meta)
    }
}

/// A refused or failed request. The detail is logged and never sent, because it can
/// quote other servers, storage, or the request.
#[derive(Debug)]
pub struct Refusal {
    status: StatusCode,
    code: &'static str,
    detail: String,
    retryable: bool,
    retry_after_s: Option<u64>,
}

impl Refusal {
    pub fn new(status: StatusCode, code: &'static str, detail: impl Into<String>) -> Self {
        Self {
            status,
            code,
            detail: detail.into(),
            retryable: status.is_server_error(),
            retry_after_s: None,
        }
    }

    pub fn bad_request(code: &'static str, detail: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, code, detail)
    }

    pub fn not_found(detail: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, "not_found", detail)
    }

    /// A function that this node does not have, now or later.
    pub fn disabled(code: &'static str) -> Self {
        Self {
            retryable: false,
            ..Self::new(StatusCode::SERVICE_UNAVAILABLE, code, "not enabled")
        }
    }

    pub fn rate_limited(retry_after_s: u64) -> Self {
        Self {
            retryable: true,
            retry_after_s: Some(retry_after_s),
            ..Self::new(
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                "over the limit",
            )
        }
    }

    /// For a response that did not come from a handler, such as an unknown route.
    pub fn of_status(status: StatusCode) -> Self {
        let code = match status {
            StatusCode::NOT_FOUND => "route_not_found",
            StatusCode::METHOD_NOT_ALLOWED => "method_not_allowed",
            StatusCode::PAYLOAD_TOO_LARGE => "body_too_large",
            status if status.is_server_error() => "internal_error",
            _ => "request_invalid",
        };
        Self::new(status, code, "refused before a handler")
    }

    fn envelope(&self) -> Value {
        let (message, hint) = describe(self.code);
        json_error(self.code, message)
            .hint(hint)
            .retryable(self.retryable)
            .trace(trace())
            .build()
            .map(agent_first_data::Event::into_value)
            .unwrap_or_else(|_| {
                json!({"kind": "error", "error": {"code": self.code, "message": message}, "trace": {}})
            })
    }
}

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        warn!(code = self.code, error = %self.detail, "Request refused");
        let envelope = self.envelope();
        let meta = LogMeta {
            result: None,
            error: Some(envelope["error"].clone()),
        };
        let mut response = respond(self.status, envelope, meta);
        if let Some(seconds) = self.retry_after_s {
            response
                .headers_mut()
                .insert(RETRY_AFTER, HeaderValue::from(seconds));
        }
        response
    }
}

impl From<IngestError> for Refusal {
    fn from(error: IngestError) -> Self {
        Self {
            status: StatusCode::from_u16(error.http_status())
                .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            code: error.code(),
            retryable: error.is_retryable(),
            detail: error.to_string(),
            retry_after_s: None,
        }
    }
}

impl From<anyhow::Error> for Refusal {
    fn from(error: anyhow::Error) -> Self {
        IngestError::from(error).into()
    }
}

/// A value in a path or query that is not what it should be.
impl From<substrate::Error> for Refusal {
    fn from(error: substrate::Error) -> Self {
        Self::bad_request(error.code().as_str(), error.to_string())
    }
}

fn respond(status: StatusCode, envelope: Value, meta: LogMeta) -> Response {
    let mut response = (status, Json(envelope)).into_response();
    response.extensions_mut().insert(meta);
    response
}

static STORAGE_BACKEND: OnceLock<&'static str> = OnceLock::new();

/// Name the storage backend in the trace of every response. Call once at startup.
pub fn set_storage_backend(backend: &'static str) {
    let _ = STORAGE_BACKEND.set(backend);
}

fn trace() -> Map<String, Value> {
    STORAGE_BACKEND
        .get()
        .map(|backend| Map::from_iter([("storage".to_owned(), json!(backend))]))
        .unwrap_or_default()
}

/// Message and hint of an error code.
fn describe(code: &str) -> (&'static str, &'static str) {
    match code {
        "invalid_domain" => ("The domain is invalid", "use a lowercase domain name"),
        "invalid_hash" => (
            "The content hash is invalid",
            "use the b3 hash from a CMN URI",
        ),
        "invalid_json" | "duplicate_json_key" | "integer_out_of_range" => (
            "The document is not valid JSON for CMN",
            "send the signed document as it was published",
        ),
        "schema_unknown" | "schema_invalid" => (
            "The document does not match a CMN schema",
            "send a signed cmn.json, spore, mycelium, or taste of the current protocol",
        ),
        "uri_hash_mismatch" | "uri_mismatch" | "domain_mismatch" | "missing_hash" => (
            "The URI does not match the document",
            "send the signed document unchanged",
        ),
        "timestamp_in_future" => (
            "The document is dated in the future",
            "synchronize the clock of the signer and sign again",
        ),
        "signature_invalid" | "key_untrusted" | "key_history_invalid" => (
            "The signature could not be verified with the keys of the domain",
            "check that the domain publishes the signing key in its cmn.json",
        ),
        "domain_key_rotation_unproven" => (
            "The new key of the domain is not signed by the previous one",
            "add the signed key history to cmn.json",
        ),
        "domain_state_rollback" => (
            "A later cmn.json of this domain is known",
            "publish cmn.json with a higher serial",
        ),
        "domain_state_equivocation" => (
            "Another cmn.json with the same serial is known",
            "publish cmn.json with a higher serial",
        ),
        "domain_state_jump" => (
            "The serial of cmn.json advances too far at once",
            "publish cmn.json with the next serial",
        ),
        "mycelium_stale" => (
            "The mycelium is older than the current one",
            "sign the mycelium with a later time, or name it in a new cmn.json",
        ),
        "mycelium_conflict" => (
            "The current mycelium has the same time and other content",
            "sign the mycelium with a later time, or name it in a new cmn.json",
        ),
        "cmn_fetch_failed" => (
            "The cmn.json of the domain could not be fetched",
            "check that the domain is reachable and serves cmn.json, then retry",
        ),
        "cmn_not_live" => (
            "The domain does not serve this cmn.json yet",
            "publish it at the domain, then retry",
        ),
        "document_fetch_failed" => (
            "The document could not be fetched from its host",
            "check that the host serves it, then retry",
        ),
        "parameter_missing" => (
            "A required query parameter is missing",
            "see the description of the route",
        ),
        "parameter_invalid" => (
            "A query parameter is unknown, repeated, or malformed",
            "see the description of the route",
        ),
        "cursor_invalid" => (
            "The cursor is invalid",
            "use the cursor of the previous page, or none",
        ),
        "not_found" => (
            "This node does not have the requested object",
            "check the hash or domain, or send the document with a pulse",
        ),
        "route_not_found" => ("There is no such route", "check the path"),
        "method_not_allowed" => (
            "The route does not take this method",
            "see the Allow header",
        ),
        "body_too_large" => ("The request body is too large", "send a single document"),
        "unauthorized" => (
            "The request is not authorized",
            "send the admin token as a bearer token",
        ),
        "rate_limited" => ("Too many requests", "retry after the time in Retry-After"),
        "search_unavailable" => (
            "Search is not enabled on this node",
            "query another Synapse",
        ),
        "search_failed" => ("The search could not be completed", "retry later"),
        "relay_unavailable" => (
            "The Nostr relay is not enabled on this node",
            "connect to another Synapse",
        ),
        "admin_unavailable" => (
            "The admin API is not enabled on this node",
            "set admin_token_secret in the configuration",
        ),
        "internal_error" => ("The request could not be completed", "retry later"),
        _ => ("The request failed", "correct the request and retry"),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn redaction_covers_our_fields_and_leaves_signed_documents_alone() {
        let document = json!({
            "token_secret": "signed",
            "capsule": {"dist": [{"url": "https://user:signed@example.com/a?token_secret=x"}]},
        });
        let result = json!({
            "token_secret": "field-canary",
            "document": document,
            "tastes": [document],
        });
        let (envelope, _) =
            Success::with_documents(result, &["/result/document", "/result/tastes/-"]).envelope();
        assert!(!envelope.to_string().contains("field-canary"));
        assert_eq!(envelope["result"]["document"], document);
        assert_eq!(envelope["result"]["tastes"][0], document);
        assert!(agent_first_data::validate_protocol_event(&envelope).is_ok());
    }

    #[test]
    fn an_error_does_not_send_its_detail() {
        let refusal = Refusal::new(
            StatusCode::BAD_GATEWAY,
            "upstream_failed",
            "request to https://user:password@example.com/api?token_secret=canary failed",
        );
        let envelope = refusal.envelope();
        let text = envelope.to_string();
        assert!(!text.contains("password") && !text.contains("canary"));
        assert_eq!(envelope["error"]["message"], "The request failed");
        assert_eq!(envelope["error"]["retryable"], true);
        assert!(agent_first_data::validate_protocol_event(&envelope).is_ok());
    }

    #[test]
    fn a_rate_limit_says_when_to_return() {
        let response = Refusal::rate_limited(1).into_response();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(response.headers()[RETRY_AFTER], "1");
    }
}
