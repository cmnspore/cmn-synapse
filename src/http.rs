//! HTTP server module.
//!
//! Handles plain HTTP connections with h2c (HTTP/2 cleartext) support:
//! - Redirect to HTTPS (production with HTTPS enabled)
//! - Serve API directly with h2c (when HTTPS disabled, e.g., behind Caddy)

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::extract::Request;
use axum::http::uri::Authority;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use tokio::net::TcpListener;
use tower::Service;
use tracing::{info, warn};

/// Redirect to HTTPS, but only to the names in the certificate: a `Host` that a
/// request makes up must not decide where a browser goes.
pub fn create_redirect_router(domains: &[String]) -> Router {
    let domains: Arc<[String]> = domains
        .iter()
        .map(|domain| domain.to_ascii_lowercase())
        .collect();
    Router::new().fallback(move |request: Request| {
        let response = redirect(&domains, &request)
            .unwrap_or_else(|| StatusCode::MISDIRECTED_REQUEST.into_response());
        async move { response }
    })
}

fn redirect(domains: &[String], request: &Request) -> Option<Response> {
    // HTTP/2 names the host in the URI.
    let authority: Authority = match request.headers().get(header::HOST) {
        Some(host) => host.to_str().ok()?.parse().ok()?,
        None => request.uri().authority()?.clone(),
    };
    let host = authority.host().to_ascii_lowercase();
    let host = domains.iter().find(|domain| **domain == host)?;
    let path = request
        .uri()
        .path_and_query()
        .map_or("/", |path_and_query| path_and_query.as_str());
    let location = HeaderValue::from_str(&format!("https://{host}{path}")).ok()?;
    Some(
        (
            StatusCode::PERMANENT_REDIRECT,
            [(header::LOCATION, location)],
        )
            .into_response(),
    )
}

/// Run HTTP server with h2c support.
///
/// Uses hyper's auto connection builder to support both HTTP/1.1 and HTTP/2 (h2c).
/// This enables HTTP/2 features like WebSocket upgrades when behind a reverse proxy.
pub async fn run_server(
    listener: TcpListener,
    app: Router,
    mut shutdown_rx: tokio::sync::broadcast::Receiver<()>,
) -> anyhow::Result<()> {
    info!(listen_addr = %listener.local_addr()?, "HTTP server listening (h2c enabled)");

    loop {
        tokio::select! {
            result = listener.accept() => {
                let (stream, peer_addr) = match result {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        // Out of file descriptors, or a client that has gone. Both pass.
                        warn!(error = %error, "Failed to accept a connection");
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                        continue;
                    }
                };
                let app = app.clone();

                tokio::spawn(async move {
                    let io = hyper_util::rt::TokioIo::new(stream);
                    let mut make_service = app.into_make_service_with_connect_info::<SocketAddr>();

                    let service = match make_service.call(peer_addr).await {
                        Ok(s) => s,
                        Err(_) => return, // Infallible
                    };
                    let hyper_service = hyper_util::service::TowerToHyperService::new(service);

                    // Auto builder supports both HTTP/1.1 and h2c (HTTP/2 cleartext)
                    let _ = hyper_util::server::conn::auto::Builder::new(
                        hyper_util::rt::TokioExecutor::new()
                    )
                    .serve_connection_with_upgrades(io, hyper_service)
                    .await;
                });
            }
            _ = shutdown_rx.recv() => {
                info!("HTTP server received shutdown signal");
                break;
            }
        }
    }

    info!("HTTP server stopped gracefully");
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use axum::body::Body;

    async fn location(host: Option<&str>, uri: &str) -> Result<String, StatusCode> {
        let mut request = Request::builder().uri(uri);
        if let Some(host) = host {
            request = request.header(header::HOST, host);
        }
        let mut router = create_redirect_router(&["Synapse.example.com".to_owned()]);
        let response = router
            .call(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        match response.headers().get(header::LOCATION) {
            Some(location) => Ok(location.to_str().unwrap().to_owned()),
            None => Err(response.status()),
        }
    }

    #[tokio::test]
    async fn known_hosts_are_redirected() {
        let expected = Ok("https://synapse.example.com/synapse/search?q=a".to_owned());
        for host in [
            "synapse.example.com",
            "synapse.example.com:80",
            "SYNAPSE.example.com",
        ] {
            assert_eq!(location(Some(host), "/synapse/search?q=a").await, expected);
        }
        let absolute = "http://synapse.example.com/synapse/search?q=a";
        assert_eq!(location(None, absolute).await, expected);
    }

    #[tokio::test]
    async fn other_hosts_are_refused() {
        for host in [
            Some("evil.example"),
            Some("synapse.example.com.evil.example"),
            Some("synapse.example.com@evil.example"),
            Some("[2001:db8::1]:80"),
            Some("[2001"),
            Some(""),
            None,
        ] {
            let refused = location(host, "/").await;
            assert_eq!(refused, Err(StatusCode::MISDIRECTED_REQUEST), "{host:?}");
        }
    }
}
