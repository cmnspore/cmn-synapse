//! Why a document was not taken, with what each channel needs to answer.

use substrate::ErrorCode;

/// A refused or failed ingestion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestError {
    code: &'static str,
    http_status: u16,
    retryable: bool,
    /// For the log. It can quote the document or a remote server.
    detail: String,
}

impl IngestError {
    pub fn new(code: &'static str, http_status: u16, detail: impl Into<String>) -> Self {
        Self {
            code,
            http_status,
            retryable: http_status >= 500,
            detail: detail.into(),
        }
    }

    /// The domain could not be asked. `error` may be permanent, like a missing proxy.
    pub fn unavailable(code: &'static str, error: &substrate::Error) -> Self {
        Self {
            retryable: error.is_retryable(),
            ..Self::new(code, 502, error.to_string())
        }
    }

    pub fn code(&self) -> &'static str {
        self.code
    }

    pub fn http_status(&self) -> u16 {
        self.http_status
    }

    /// Whether the same document may be taken later.
    pub fn is_retryable(&self) -> bool {
        self.retryable
    }

    /// Whether another state of the author's or host's domain could change the result.
    pub(crate) fn is_about_keys(&self) -> bool {
        self.http_status == 401
    }
}

impl std::fmt::Display for IngestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.detail)
    }
}

impl std::error::Error for IngestError {}

/// A document that fails verification. Requests to a domain are reported by
/// [`IngestError::unavailable`] instead.
impl From<substrate::Error> for IngestError {
    fn from(error: substrate::Error) -> Self {
        let http_status = match error.code() {
            ErrorCode::SignatureInvalid
            | ErrorCode::KeyUntrusted
            | ErrorCode::KeyHistoryInvalid
            | ErrorCode::DomainKeyRotationUnproven => 401,
            ErrorCode::DomainStateRollback
            | ErrorCode::DomainStateEquivocation
            | ErrorCode::DomainStateJump => 409,
            _ => 400,
        };
        Self::new(error.code().as_str(), http_status, error.to_string())
    }
}

/// Storage failures.
impl From<anyhow::Error> for IngestError {
    fn from(error: anyhow::Error) -> Self {
        Self::new("internal_error", 500, format!("{error:#}"))
    }
}
