mod cli;

use std::net::SocketAddr;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use synapse::config::{AppConfig, StorageKind};
use synapse::{AppState, Pipeline, SharedStorage, create_router, handlers, http, https};
use tokio::net::TcpListener;
use tokio::sync::broadcast;
use tokio::task::JoinSet;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

/// Why the service cannot start. Nothing here quotes the configuration.
struct ServiceError {
    code: &'static str,
    message: String,
    hint: &'static str,
}

impl ServiceError {
    fn new(code: &'static str, message: impl Into<String>, hint: &'static str) -> Self {
        Self {
            code,
            message: message.into(),
            hint,
        }
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let prepared = match cli::prepare() {
        Ok(prepared) => prepared,
        Err(exit) => return exit,
    };
    // `prepared` holds the output redirect open for the life of the service.
    match run(prepared.command).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => cli::emit_domain_error(error.code, &error.message, error.hint),
    }
}

async fn run(args: cli::Args) -> Result<(), ServiceError> {
    // Install aws-lc-rs (with post-quantum key exchange) as the default crypto
    // provider for rustls.
    if rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .is_err()
    {
        return Err(ServiceError::new(
            "crypto_provider_init_failed",
            "Failed to initialize the TLS cryptography provider",
            "restart the process; if it repeats, check for a conflicting rustls provider",
        ));
    }

    let config = Arc::new(AppConfig::load(&args.config).map_err(|error| {
        ServiceError::new(
            "config_load_failed",
            format!("The configuration cannot be used: {error}"),
            "correct the configuration file and retry",
        )
    })?);
    init_logging(&config)?;
    log_startup_config(&config, &args.config)?;
    let storage = open_storage(&config).await?;

    if args.rebuild_search {
        return rebuild_search(&config, storage).await;
    }

    let client = substrate::client::HttpClient::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .map_err(|_| {
            ServiceError::new(
                "http_client_init_failed",
                "The outbound HTTP client cannot be made",
                "check the TLS configuration of the system",
            )
        })?;

    #[cfg(feature = "nostr")]
    let nostr = match config.nostr.as_ref().filter(|nostr| nostr.enabled) {
        Some(nostr) => {
            let bridge = synapse::nostr::NostrBridge::new(
                nostr,
                storage.clone(),
                config.pulse.max_body_bytes,
            )
            .await
            .map_err(|error| {
                error!(error = %error, "Failed to start the Nostr relay");
                ServiceError::new(
                    "nostr_init_failed",
                    "The identity or history of the Nostr relay cannot be loaded",
                    "check storage and nostr.key_store, then retry",
                )
            })?;
            Some(Arc::new(bridge))
        }
        None => None,
    };
    #[cfg(not(feature = "nostr"))]
    require_disabled("nostr", config.nostr.as_ref().is_some_and(|n| n.enabled))?;

    #[cfg(feature = "ruvector")]
    let search = match config.search.as_ref().filter(|search| search.enabled) {
        Some(search) => Some(Arc::new(
            synapse::search::SearchEngine::open(search, storage.clone())
                .await
                .map_err(|error| search_error(&error))?,
        )),
        None => None,
    };
    #[cfg(not(feature = "ruvector"))]
    require_disabled("search", config.search.as_ref().is_some_and(|s| s.enabled))?;

    let pipeline = Arc::new(Pipeline::new(
        storage.clone(),
        client,
        &config,
        #[cfg(feature = "nostr")]
        nostr.clone(),
    ));
    handlers::response::set_storage_backend(config.storage.backend.as_str());
    let app = create_router(Arc::new(AppState::new(
        config.clone(),
        storage.clone(),
        pipeline.clone(),
        #[cfg(feature = "ruvector")]
        search.clone(),
    )));

    let (shutdown, _) = broadcast::channel::<()>(1);
    let mut tasks: JoinSet<anyhow::Result<()>> = JoinSet::new();
    start_servers(&config, app, storage, &shutdown, &mut tasks).await?;

    let crawler = pipeline.clone();
    let retry = config.retry.clone();
    let stop = shutdown.subscribe();
    tasks.spawn(async move {
        crawler.run_crawler(retry, stop).await;
        Ok(())
    });
    #[cfg(feature = "ruvector")]
    if let Some(search) = search {
        let requested = pipeline.index_requested();
        let stop = shutdown.subscribe();
        tasks.spawn(async move {
            search.run_indexer(requested, stop).await;
            Ok(())
        });
    }
    #[cfg(feature = "nostr")]
    if let Some(bridge) = nostr
        && config.nostr.as_ref().is_some_and(|nostr| nostr.subscribe)
    {
        let stop = shutdown.subscribe();
        tasks.spawn(async move { bridge.run_listener(&pipeline, stop).await });
    }
    info!("Synapse running");

    // A server that stops takes the process with it, so that a supervisor notices.
    let mut failed = false;
    loop {
        tokio::select! {
            _ = shutdown_signal() => break,
            Some(result) = tasks.join_next() => {
                match result {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => {
                        error!(error = %error, "A service task failed");
                        failed = true;
                        break;
                    }
                    Err(error) => {
                        error!(error = %error, "A service task ended abnormally");
                        failed = true;
                        break;
                    }
                }
            }
        }
    }
    info!("Shutting down");
    let _ = shutdown.send(());
    let finish = async { while tasks.join_next().await.is_some() {} };
    if tokio::time::timeout(Duration::from_secs(5), finish)
        .await
        .is_err()
    {
        warn!("Tasks did not finish in time");
    }
    if failed {
        return Err(ServiceError::new(
            "service_task_failed",
            "A part of the service stopped",
            "inspect the log for the cause",
        ));
    }
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = terminate.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

fn init_logging(config: &AppConfig) -> Result<(), ServiceError> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        EnvFilter::new(if config.debug {
            "debug,hyper=info,h2=info,tower=info,sqlx=warn"
        } else {
            "info"
        })
    });
    // Errors of other libraries can quote URLs, responses, or connection strings, so
    // the field `error` of a trace is treated as a secret.
    agent_first_data::tracing::try_init(
        filter,
        config.output_format(),
        agent_first_data::Redactor::new()
            .names(agent_first_data::Names::new().secret_names(["error"])),
    )
    .map_err(|_| {
        ServiceError::new(
            "logging_init_failed",
            "Logging cannot be started",
            "check that nothing else in the process installs a subscriber",
        )
    })
}

async fn open_storage(config: &AppConfig) -> Result<SharedStorage, ServiceError> {
    // A database of another version is refused with a reason that is safe to show.
    #[cfg(any(feature = "postgres", feature = "redb"))]
    let failed = |error: &anyhow::Error| {
        let message = if error.chain().count() == 1 && error.to_string().contains("start with") {
            format!("Storage was refused: {error}")
        } else {
            "Storage cannot be opened".to_owned()
        };
        ServiceError::new(
            "storage_init_failed",
            message,
            "check that the database is reachable, writable, and of this release",
        )
    };
    match config.storage.backend {
        #[cfg(feature = "postgres")]
        StorageKind::Postgres => {
            let url_secret = config.storage.postgres_url_secret.as_deref();
            let storage = synapse::PostgresStorage::connect(url_secret.unwrap_or_default())
                .await
                .map_err(|error| failed(&error))?;
            Ok(Arc::new(storage))
        }
        #[cfg(feature = "redb")]
        StorageKind::Redb => {
            let path = config.storage.redb_path.as_deref().unwrap_or_default();
            let storage = synapse::RedbStorage::open(path).map_err(|error| failed(&error))?;
            Ok(Arc::new(storage))
        }
        #[allow(unreachable_patterns)]
        backend => Err(ServiceError::new(
            "storage_backend_unavailable",
            format!("This build has no {} storage", backend.as_str()),
            "install a build with this backend or select the other one",
        )),
    }
}

#[cfg(any(not(feature = "nostr"), not(feature = "ruvector")))]
fn require_disabled(module: &str, enabled: bool) -> Result<(), ServiceError> {
    if !enabled {
        return Ok(());
    }
    Err(ServiceError::new(
        "module_unavailable",
        format!("The configuration enables {module}, which this build does not have"),
        "disable it in the configuration or install a full build",
    ))
}

#[cfg(feature = "ruvector")]
fn search_error(error: &anyhow::Error) -> ServiceError {
    error!(error = %error, "Failed to open the search index");
    if error.is::<synapse::search::IndexMismatch>() {
        return ServiceError::new(
            "search_index_mismatch",
            "The search index was made with another embedding model or dimensions",
            "run once with --rebuild-search, or restore the previous search.embedding settings",
        );
    }
    ServiceError::new(
        "search_init_failed",
        "The search index cannot be opened",
        "check search.index_path, or run once with --rebuild-search",
    )
}

#[cfg(feature = "ruvector")]
async fn rebuild_search(config: &AppConfig, storage: SharedStorage) -> Result<(), ServiceError> {
    let Some(search) = config.search.as_ref().filter(|search| search.enabled) else {
        return Err(ServiceError::new(
            "search_not_enabled",
            "Search is not enabled",
            "enable search in the configuration or omit --rebuild-search",
        ));
    };
    let statistics = synapse::search::SearchEngine::rebuild(search, storage)
        .await
        .map_err(|error| search_error(&error))?;
    info!(
        indexed_count = statistics.indexed_count,
        failed_count = statistics.failed_count,
        "Search rebuild finished"
    );
    if statistics.failed_count > 0 {
        return Err(ServiceError::new(
            "search_rebuild_failed",
            "Some spores could not be indexed",
            "check the embedding service; the running service retries them",
        ));
    }
    Ok(())
}

#[cfg(not(feature = "ruvector"))]
async fn rebuild_search(_: &AppConfig, _: SharedStorage) -> Result<(), ServiceError> {
    require_disabled("search", true)
}

async fn start_servers(
    config: &AppConfig,
    app: axum::Router,
    storage: SharedStorage,
    shutdown: &broadcast::Sender<()>,
    tasks: &mut JoinSet<anyhow::Result<()>>,
) -> Result<(), ServiceError> {
    let https = config.https.clone().filter(|https| https.enabled);
    if let Some(http) = config.http.as_ref().filter(|http| http.enabled) {
        let listener = bind(&http.address, "http.address").await?;
        let app = match &https {
            Some(https) => http::create_redirect_router(&https::certificate_domains(https)),
            None => app.clone(),
        };
        tasks.spawn(http::run_server(listener, app, shutdown.subscribe()));
    }
    if let Some(https) = https {
        let listener = bind(&https.address, "https.address").await?;
        let stop = shutdown.subscribe();
        tasks.spawn(async move { https::run_server(listener, &https, storage, app, stop).await });
    }
    Ok(())
}

async fn bind(address: &str, key: &str) -> Result<TcpListener, ServiceError> {
    let address: SocketAddr = address.parse().map_err(|_| {
        ServiceError::new(
            "listen_address_invalid",
            format!("{key} is not a socket address"),
            "use a form such as 127.0.0.1:3000 or [::]:443",
        )
    })?;
    TcpListener::bind(address).await.map_err(|error| {
        ServiceError::new(
            "listen_failed",
            format!("Cannot listen on {address}: {}", error.kind()),
            "free the address or configure another one",
        )
    })
}

fn startup_config_event(
    raw_config: serde_json::Value,
    config_path: &str,
) -> agent_first_data::Event {
    let mut payload = serde_json::json!({
        "event": "startup",
        "config": raw_config,
        "args": {"config_path": config_path},
        "env": {"RUST_LOG": std::env::var("RUST_LOG").ok()}
    });
    // The configuration's `relays` holds URLs without an AFDATA suffix.
    agent_first_data::Redactor::new()
        .names(agent_first_data::Names::new().url_names(["relays"]))
        .redact_in_place(&mut payload);
    agent_first_data::json_log(payload).timestamp_now().build()
}

/// Log the configuration in effect, including defaults, as one nested event. Tracing
/// cannot hold nested values.
fn log_startup_config(config: &AppConfig, config_path: &str) -> Result<(), ServiceError> {
    let value = serde_json::to_value(config).map_err(|_| {
        ServiceError::new(
            "config_load_failed",
            "The configuration cannot be logged",
            "correct the configuration file and retry",
        )
    })?;
    let mut emitter = agent_first_data::cli::CliEmitter::from_output_to(
        agent_first_data::cli::OutputTo::Split,
        config.output_format(),
    );
    let _ = emitter.emit(startup_config_event(value, config_path));
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::startup_config_event;

    #[test]
    fn startup_config_redacts_canonical_and_legacy_secret_boundaries() {
        let event = startup_config_event(
            serde_json::json!({
                "storage": {
                    "postgres_url_secret": "postgres://user:db-password@example.com/synapse"
                },
                "search": {
                    "embedding": {
                        "base_url": "https://user:embedding-password@example.com/api?token_secret=query-canary",
                        "api_key_secret": "api-key-canary"
                    }
                },
                "nostr": {
                    "relays": [
                        "wss://user:relay-password@example.com?token_secret=relay-canary"
                    ]
                }
            }),
            "config.yml",
        );
        let rendered = serde_json::to_string(event.as_value()).unwrap();

        for canary in [
            "db-password",
            "embedding-password",
            "query-canary",
            "api-key-canary",
            "relay-password",
            "relay-canary",
        ] {
            assert!(!rendered.contains(canary), "leaked {canary}: {rendered}");
        }
        assert!(agent_first_data::validate_protocol_event(event.as_value()).is_ok());
    }
}
