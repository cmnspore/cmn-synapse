//! Configuration of a node.
//!
//! Every section refuses keys that it does not know, so a misspelled or removed
//! setting stops the start instead of running on a default.

use std::path::{Path, PathBuf};

use agent_first_data::OutputFormat;
use agent_first_data::document::{DocumentError, DocumentFile, OpenOptions};
use serde::{Deserialize, Serialize};

const CONFIG_MAX_BYTES: u64 = 4 * 1024 * 1024;

/// Why a configuration cannot be used. The text names keys, never values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError(String);

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConfigError {}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct AppConfig {
    /// Verbose logging, and permission to use a self-signed certificate.
    #[serde(default)]
    pub debug: bool,
    #[serde(default)]
    pub log_format: LogFormat,
    /// Bonds of the spore that describes this instance, added to `GET /health`.
    #[serde(default)]
    pub bonds: Vec<substrate::Bond>,
    /// Bearer token of `GET /synapse/admin/status`. Without it the route is refused.
    #[serde(default)]
    pub admin_token_secret: Option<String>,
    pub storage: StorageConfig,
    #[serde(default)]
    pub http: Option<HttpConfig>,
    #[serde(default)]
    pub https: Option<HttpsConfig>,
    #[serde(default)]
    pub cache: CacheConfig,
    #[serde(default)]
    pub pulse: PulseConfig,
    #[serde(default)]
    pub rate_limit: RateLimitConfig,
    #[serde(default)]
    pub retry: RetryConfig,
    #[serde(default)]
    pub lineage: LineageConfig,
    #[serde(default)]
    pub nostr: Option<NostrConfig>,
    #[serde(default)]
    pub search: Option<SearchConfig>,
}

#[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    #[default]
    Json,
    Yaml,
    Plain,
}

#[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StorageKind {
    Postgres,
    Redb,
}

impl StorageKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Postgres => "postgres",
            Self::Redb => "redb",
        }
    }
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct StorageConfig {
    pub backend: StorageKind,
    /// Required if the backend is `postgres`.
    #[serde(default)]
    pub postgres_url_secret: Option<String>,
    /// Required if the backend is `redb`.
    #[serde(default)]
    pub redb_path: Option<String>,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct HttpConfig {
    #[serde(default = "enabled")]
    pub enabled: bool,
    pub address: String,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct HttpsConfig {
    #[serde(default = "enabled")]
    pub enabled: bool,
    pub address: String,
    /// Names in the certificate, and the only hosts that HTTP redirects to.
    #[serde(default)]
    pub domains: Vec<String>,
    pub certificate: CertificateConfig,
}

/// Where the TLS certificate comes from.
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq, Eq)]
#[serde(tag = "source", rename_all = "snake_case", deny_unknown_fields)]
pub enum CertificateConfig {
    /// Made by this node, for development.
    SelfSigned {
        #[serde(default = "self_signed_validity_days")]
        validity_days: u32,
    },
    /// PEM files that something else maintains. They are read again every hour.
    Files { cert_path: String, key_path: String },
    /// Requested and renewed over ACME (TLS-ALPN-01).
    Acme {
        /// `production` and `staging` are those of Let's Encrypt; anything else
        /// is the HTTPS URL of another ACME directory.
        directory: String,
        /// Email address for notices of the certificate authority.
        contact: String,
    },
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct NostrConfig {
    #[serde(default)]
    pub enabled: bool,
    /// External relays. Startup output redacts the credentials of these URLs.
    #[serde(default)]
    pub relays: Vec<String>,
    /// Where the generated identity key lives: `storage`, or `file:<path>`.
    #[serde(default = "nostr_key_store")]
    pub key_store: String,
    /// Take CMN events from the external relays.
    #[serde(default)]
    pub subscribe: bool,
    /// Publish documents received over HTTP to the external relays.
    #[serde(default)]
    pub forward_pulse: bool,
    /// Relay history; the oldest event is removed first.
    #[serde(default = "nostr_max_events")]
    pub max_events: usize,
    #[serde(default = "nostr_max_ws_message_bytes")]
    pub max_ws_message_bytes: usize,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct SearchConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "search_index_path")]
    pub index_path: String,
    pub embedding: EmbeddingConfig,
}

#[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EmbeddingProvider {
    Ollama,
    Openai,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct EmbeddingConfig {
    pub provider: EmbeddingProvider,
    /// Base URL of the API.
    pub base_url: String,
    pub model: String,
    #[serde(default)]
    pub api_key_secret: Option<String>,
    pub dimensions: usize,
    /// Limit for one request, from connecting to the last byte.
    #[serde(default = "embedding_timeout_ms")]
    pub timeout_ms: u64,
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct CacheConfig {
    /// How long a `cmn.json` is used before it is fetched again.
    pub cmn_ttl_s: u64,
    pub max_cmn_bytes: u64,
    pub max_mycelium_bytes: u64,
    pub max_spore_bytes: u64,
    pub max_taste_bytes: u64,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            cmn_ttl_s: 300,
            max_cmn_bytes: 256 * 1024,
            max_mycelium_bytes: 4 * 1024 * 1024,
            max_spore_bytes: 1024 * 1024,
            max_taste_bytes: 256 * 1024,
        }
    }
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct PulseConfig {
    /// How far ahead of this node's clock a spore or mycelium may be dated.
    pub max_clock_skew_s: u64,
    /// The same for taste reports, where a future date would outrank later verdicts.
    pub max_taste_clock_skew_s: u64,
    pub max_body_bytes: usize,
}

impl Default for PulseConfig {
    fn default() -> Self {
        Self {
            max_clock_skew_s: 300,
            max_taste_clock_skew_s: 60,
            max_body_bytes: 1_048_576,
        }
    }
}

/// Limits over all routes. `0` means no limit.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct RateLimitConfig {
    pub max_concurrent_requests: u64,
    pub requests_per_second: u64,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            max_concurrent_requests: 50,
            requests_per_second: 100,
        }
    }
}

/// Waiting time between attempts to synchronize a domain.
#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct RetryConfig {
    pub base_interval_s: u64,
    pub max_interval_s: u64,
    /// Factor per failed attempt, between 1 and 5.
    pub backoff_multiplier: f64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            base_interval_s: 60,
            max_interval_s: 3600,
            backoff_multiplier: 2.0,
        }
    }
}

#[derive(Debug, Deserialize, Serialize, Clone)]
#[serde(default, deny_unknown_fields)]
pub struct LineageConfig {
    /// Upper bound of `max_depth` in bond queries.
    pub max_depth: u32,
}

impl Default for LineageConfig {
    fn default() -> Self {
        Self { max_depth: 50 }
    }
}

fn enabled() -> bool {
    true
}

fn self_signed_validity_days() -> u32 {
    365
}

fn nostr_key_store() -> String {
    "storage".to_owned()
}

fn nostr_max_events() -> usize {
    10_000
}

fn nostr_max_ws_message_bytes() -> usize {
    256 * 1024
}

fn search_index_path() -> String {
    "synapse-search".to_owned()
}

fn embedding_timeout_ms() -> u64 {
    10_000
}

impl AppConfig {
    pub fn output_format(&self) -> OutputFormat {
        match self.log_format {
            LogFormat::Json => OutputFormat::Json,
            LogFormat::Yaml => OutputFormat::Yaml,
            LogFormat::Plain => OutputFormat::Plain,
        }
    }

    pub fn load(config_file: &str) -> Result<Self, ConfigError> {
        let path = resolve_config_path(config_file);
        let read_error = |error: &DocumentError| {
            ConfigError(format!("{} at {}: {error}", error.code(), path.display()))
        };
        let document = DocumentFile::open(&path, OpenOptions::new().max_bytes(CONFIG_MAX_BYTES))
            .map_err(|error| read_error(&error))?;
        let config: Self = agent_first_data::document::from_value(document.value(), "")
            .map_err(|error| read_error(&error))?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        let http = self.http.as_ref().filter(|http| http.enabled);
        let https = self.https.as_ref().filter(|https| https.enabled);
        let nostr = self.nostr.as_ref().filter(|nostr| nostr.enabled);
        let search = self.search.as_ref().filter(|search| search.enabled);
        let missing = |value: &Option<String>| value.as_deref().unwrap_or_default().is_empty();
        let acme = https.map(|https| &https.certificate);

        let rules = [
            (
                self.storage.backend == StorageKind::Postgres
                    && missing(&self.storage.postgres_url_secret),
                "storage.postgres_url_secret is required for the postgres backend",
            ),
            (
                self.storage.backend == StorageKind::Redb && missing(&self.storage.redb_path),
                "storage.redb_path is required for the redb backend",
            ),
            (
                self.admin_token_secret.as_deref() == Some(""),
                "admin_token_secret must not be empty",
            ),
            (
                http.is_none() && https.is_none(),
                "at least one of http and https must be enabled",
            ),
            (
                http.is_some_and(|http| http.address.is_empty()),
                "http.address is required",
            ),
            (
                https.is_some_and(|https| https.address.is_empty()),
                "https.address is required",
            ),
            (
                !self.debug && matches!(acme, Some(CertificateConfig::SelfSigned { .. })),
                "a self-signed certificate needs debug: true",
            ),
            (
                matches!(acme, Some(CertificateConfig::Acme { .. }))
                    && https.is_some_and(|https| https.domains.is_empty()),
                "https.domains is required for an ACME certificate",
            ),
            (
                matches!(acme, Some(CertificateConfig::Acme { directory, .. })
                    if !matches!(directory.as_str(), "production" | "staging")
                        && !directory.starts_with("https://")),
                "https.certificate.directory must be production, staging, or an https URL",
            ),
            (
                https.is_some_and(|https| https.domains.iter().any(|domain| !is_host_name(domain))),
                "https.domains must hold host names without a port",
            ),
            (
                nostr.is_some_and(|nostr| nostr.max_events == 0),
                "nostr.max_events must be greater than zero",
            ),
            (
                nostr.is_some_and(|nostr| {
                    nostr.key_store != "storage" && !nostr.key_store.starts_with("file:")
                }),
                "nostr.key_store must be storage or file:<path>",
            ),
            (
                search.is_some_and(|search| {
                    search.embedding.dimensions == 0 || search.embedding.timeout_ms == 0
                }),
                "search.embedding.dimensions and timeout_ms must be greater than zero",
            ),
            (
                !(1.0..=5.0).contains(&self.retry.backoff_multiplier)
                    || self.retry.base_interval_s == 0,
                "retry.backoff_multiplier must be between 1 and 5, and base_interval_s above 0",
            ),
        ];
        match rules.iter().find(|(broken, _)| *broken) {
            Some((_, message)) => Err(ConfigError((*message).to_owned())),
            None => Ok(()),
        }
    }
}

fn is_host_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'-'))
}

/// A name without extension also finds `.yml`, `.yaml`, `.json`, and `.toml`.
pub fn resolve_config_path(config_file: &str) -> PathBuf {
    let path = PathBuf::from(config_file);
    if path.extension().is_some() || exists(&path) {
        return path;
    }
    ["yml", "yaml", "json", "toml"]
        .into_iter()
        .map(|extension| path.with_extension(extension))
        .find(|candidate| exists(candidate))
        .unwrap_or(path)
}

fn exists(path: &Path) -> bool {
    std::fs::symlink_metadata(path).is_ok()
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;
    use serde_json::json;

    fn write(text: &str) -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.yml");
        std::fs::write(&path, text).unwrap();
        let path = path.to_str().unwrap().to_owned();
        (dir, path)
    }

    fn parse(value: serde_json::Value) -> Result<AppConfig, String> {
        let config: AppConfig = serde_json::from_value(value).map_err(|e| e.to_string())?;
        config.validate().map_err(|e| e.to_string())?;
        Ok(config)
    }

    fn minimal() -> serde_json::Value {
        json!({
            "storage": {"backend": "redb", "redb_path": "synapse.db"},
            "http": {"address": "127.0.0.1:3000"},
        })
    }

    #[test]
    fn missing_sections_take_their_defaults() {
        let config = parse(minimal()).unwrap();
        assert_eq!(config.cache.cmn_ttl_s, 300);
        assert_eq!(config.cache.max_cmn_bytes, 256 * 1024);
        assert_eq!(config.pulse.max_clock_skew_s, 300);
        assert_eq!(config.pulse.max_taste_clock_skew_s, 60);
        assert_eq!(config.lineage.max_depth, 50);
        assert_eq!(config.rate_limit.requests_per_second, 100);
        assert!(!config.debug);
    }

    #[test]
    fn a_partial_section_keeps_the_other_defaults() {
        let mut value = minimal();
        value["cache"] = json!({"cmn_ttl_s": 0});
        value["pulse"] = json!({"max_clock_skew_s": 0});
        let config = parse(value).unwrap();
        assert_eq!(config.cache.cmn_ttl_s, 0);
        assert_eq!(config.cache.max_spore_bytes, 1024 * 1024);
        assert_eq!(config.pulse.max_clock_skew_s, 0);
        assert_eq!(config.pulse.max_body_bytes, 1_048_576);
    }

    #[test]
    fn unknown_and_removed_keys_are_refused_in_every_section() {
        for (pointer, key) in [
            ("", "graph"),
            ("/storage", "path"),
            ("/cache", "dns_ttl"),
            ("/cache", "cmn_ttl"),
            ("/pulse", "max_clock_skew"),
            ("/https/certificate", "renewal_before_days"),
            ("/https", "acme"),
            ("/search", "graph"),
            ("/search/embedding", "timeout"),
            ("/nostr", "relay"),
        ] {
            let mut value = minimal();
            value["cache"] = json!({});
            value["pulse"] = json!({});
            value["https"] = json!({"enabled": false, "address": "[::]:443",
                "certificate": {"source": "acme", "directory": "staging", "contact": "a@b.c"}});
            value["search"] = json!({"embedding": {"provider": "ollama",
                "base_url": "http://localhost", "model": "m", "dimensions": 8}});
            value["nostr"] = json!({});
            assert!(parse(value.clone()).is_ok());
            value.pointer_mut(pointer).unwrap()[key] = json!(1);
            let error = parse(value).unwrap_err();
            assert!(error.contains(key), "{pointer}/{key}: {error}");
        }
    }

    #[test]
    fn certificate_sources_are_checked() {
        let with = |certificate: serde_json::Value, debug: bool| {
            let mut value = minimal();
            value["debug"] = json!(debug);
            value["https"] = json!({"address": "[::]:443", "domains": ["synapse.example.com"],
                "certificate": certificate});
            parse(value)
        };
        let config = with(json!({"source": "self_signed"}), true).unwrap();
        assert_eq!(
            config.https.unwrap().certificate,
            CertificateConfig::SelfSigned { validity_days: 365 }
        );
        assert!(with(json!({"source": "self_signed"}), false).is_err());
        let acme = |directory: &str| {
            with(
                json!({"source": "acme", "directory": directory, "contact": "a@b.c"}),
                false,
            )
        };
        assert!(acme("production").is_ok());
        assert!(acme("staging").is_ok());
        assert!(acme("https://ca.example.com/directory").is_ok());
        assert!(acme("http://ca.example.com/directory").is_err());
        assert!(acme("prod").is_err());
        let files = json!({"source": "files", "cert_path": "c.pem", "key_path": "k.pem"});
        assert!(with(files, false).is_ok());
    }

    #[test]
    fn a_server_and_the_backend_setting_are_required() {
        let mut value = minimal();
        value["http"]["enabled"] = json!(false);
        assert!(parse(value).is_err());
        let mut value = minimal();
        value["storage"] = json!({"backend": "postgres"});
        assert!(parse(value).is_err());
        let mut value = minimal();
        value["nostr"] = json!({"enabled": true, "max_events": 0});
        assert!(parse(value).is_err());
    }

    #[test]
    fn the_shipped_configuration_loads_without_public_relays() {
        let config = AppConfig::load("config.yml").unwrap();
        assert_eq!(config.cache.cmn_ttl_s, 300);
        assert!(config.nostr.unwrap().relays.is_empty());
    }

    #[test]
    fn a_parse_error_does_not_echo_source_content() {
        let (_dir, path) = write("storage: [\nsource-secret-canary");
        let error = AppConfig::load(&path).unwrap_err().to_string();
        assert!(error.contains("document_parse_failed"));
        assert!(!error.contains("source-secret-canary"));
    }

    #[test]
    fn an_oversized_document_is_refused_before_parsing() {
        let (_dir, path) = write(&"x".repeat(CONFIG_MAX_BYTES as usize + 1));
        let error = AppConfig::load(&path).unwrap_err().to_string();
        assert!(error.contains("input_too_large"));
    }
}
