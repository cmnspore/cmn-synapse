//! HTTPS server and its certificate: self-signed, from files, or over ACME.

use crate::config::{CertificateConfig, HttpsConfig};
use crate::storage::SharedStorage;
use anyhow::{Context, Result, anyhow, ensure};
use async_trait::async_trait;
use axum_server::tls_rustls::{RustlsAcceptor, RustlsConfig};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use futures::StreamExt;
use rustls::ServerConfig;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_rustls_acme::{AccountCache, AcmeConfig, AcmeState, CertCache};
use tracing::{error, info};

/// How often certificates that this node does not renew over ACME are read again.
const RELOAD_INTERVAL: Duration = Duration::from_secs(60 * 60);

const SELF_SIGNED_SETTING: &str = "self_signed_certificate";

type Shutdown = tokio::sync::broadcast::Receiver<()>;

/// Certificate chain and key as PEM.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct Certificate {
    cert_pem: String,
    key_pem_secret: String,
}

#[derive(Serialize, Deserialize)]
struct SelfSigned {
    domains: Vec<String>,
    expires_at_epoch_s: i64,
    #[serde(flatten)]
    certificate: Certificate,
}

/// Names that the certificate covers.
pub fn certificate_domains(config: &HttpsConfig) -> Vec<String> {
    if config.domains.is_empty() {
        vec!["localhost".to_owned()]
    } else {
        config.domains.clone()
    }
}

/// Serve until shutdown.
pub async fn run_server(
    listener: TcpListener,
    config: &HttpsConfig,
    storage: SharedStorage,
    app: axum::Router,
    mut shutdown: Shutdown,
) -> Result<()> {
    let domains = certificate_domains(config);
    let address = listener.local_addr()?;
    let server = axum_server::from_tcp(listener.into_std()?)?;
    let app = app.into_make_service_with_connect_info::<SocketAddr>();
    info!(listen_addr = %address, domains = %domains.join(","), "HTTPS server listening");

    if let CertificateConfig::Acme { directory, contact } = &config.certificate {
        let mut state = acme_state(storage, &domains, directory, contact);
        let mut tls = server_config_builder()?.with_cert_resolver(state.resolver());
        tls.alpn_protocols = alpn();
        let server = server
            .acceptor(state.axum_acceptor(Arc::new(tls)))
            .serve(app);
        let renew = async {
            // This drives orders and renewals. It runs as long as the server does.
            while let Some(event) = state.next().await {
                match event {
                    Ok(event) => info!(event = ?event, "Certificate state changed"),
                    Err(error) => error!(error = %error, "Certificate order failed"),
                }
            }
        };
        tokio::select! {
            result = server => result?,
            () = renew => return Err(anyhow!("the certificate renewal stopped")),
            _ = shutdown.recv() => {}
        }
        return Ok(());
    }

    let mut current = load_certificate(&config.certificate, &storage, &domains).await?;
    let tls = RustlsConfig::from_config(server_config(&current)?);
    let server = server.acceptor(RustlsAcceptor::new(tls.clone())).serve(app);
    let reload = async {
        loop {
            tokio::time::sleep(RELOAD_INTERVAL).await;
            let reloaded = load_certificate(&config.certificate, &storage, &domains)
                .await
                .and_then(|certificate| Ok((server_config(&certificate)?, certificate)));
            match reloaded {
                Ok((_, certificate)) if certificate == current => {}
                Ok((server_config, certificate)) => {
                    tls.reload_from_config(server_config);
                    current = certificate;
                    info!("Certificate replaced");
                }
                Err(error) => error!(error = %error, "Failed to read the certificate again"),
            }
        }
    };
    tokio::select! {
        result = server => result?,
        () = reload => {}
        _ = shutdown.recv() => {}
    }
    Ok(())
}

async fn load_certificate(
    source: &CertificateConfig,
    storage: &SharedStorage,
    domains: &[String],
) -> Result<Certificate> {
    match source {
        CertificateConfig::Files {
            cert_path,
            key_path,
        } => Ok(Certificate {
            cert_pem: tokio::fs::read_to_string(cert_path)
                .await
                .context("https.certificate.cert_path")?,
            key_pem_secret: tokio::fs::read_to_string(key_path)
                .await
                .context("https.certificate.key_path")?,
        }),
        CertificateConfig::SelfSigned { validity_days } => {
            self_signed(storage, domains, *validity_days).await
        }
        CertificateConfig::Acme { .. } => Err(anyhow!("ACME certificates are not loaded")),
    }
}

/// The stored self-signed certificate, or a new one if that has expired or is for
/// other names.
async fn self_signed(
    storage: &SharedStorage,
    domains: &[String],
    validity_days: u32,
) -> Result<Certificate> {
    use jiff::{SignedDuration, Timestamp, tz::TimeZone};

    let now = Timestamp::now();
    if let Some(stored) = storage.setting(SELF_SIGNED_SETTING).await? {
        let stored: SelfSigned = serde_json::from_str(&stored)?;
        if stored.domains == domains && stored.expires_at_epoch_s > now.as_second() {
            return Ok(stored.certificate);
        }
    }
    info!(domains = %domains.join(","), "Generating a self-signed certificate");
    let expires = now.checked_add(SignedDuration::from_hours(24 * i64::from(validity_days)))?;
    let day = |time: Timestamp| {
        let date = time.to_zoned_datetime(TimeZone::UTC).date();
        Ok::<_, std::num::TryFromIntError>(rcgen::date_time_ymd(
            i32::from(date.year()),
            date.month().try_into()?,
            date.day().try_into()?,
        ))
    };
    let mut params = rcgen::CertificateParams::new(domains.to_vec())?;
    params.not_before = day(now)?;
    params.not_after = day(expires)?;
    let key = rcgen::KeyPair::generate()?;
    let certificate = Certificate {
        cert_pem: params.self_signed(&key)?.pem(),
        key_pem_secret: key.serialize_pem(),
    };
    let stored = SelfSigned {
        domains: domains.to_vec(),
        expires_at_epoch_s: expires.as_second(),
        certificate: certificate.clone(),
    };
    storage
        .put_setting(SELF_SIGNED_SETTING, &serde_json::to_string(&stored)?)
        .await?;
    Ok(certificate)
}

fn alpn() -> Vec<Vec<u8>> {
    vec![b"h2".to_vec(), b"http/1.1".to_vec()]
}

fn server_config_builder()
-> Result<rustls::ConfigBuilder<ServerConfig, rustls::server::WantsServerCert>> {
    let provider = rustls::crypto::CryptoProvider::get_default()
        .context("no rustls crypto provider is installed")?;
    Ok(ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()?
        .with_no_client_auth())
}

fn server_config(certificate: &Certificate) -> Result<Arc<ServerConfig>> {
    let chain: Vec<CertificateDer<'static>> =
        CertificateDer::pem_slice_iter(certificate.cert_pem.as_bytes())
            .collect::<Result<_, _>>()?;
    ensure!(!chain.is_empty(), "the certificate file holds none");
    let key = PrivateKeyDer::from_pem_slice(certificate.key_pem_secret.as_bytes())?;
    let mut config = server_config_builder()?.with_single_cert(chain, key)?;
    config.alpn_protocols = alpn();
    Ok(Arc::new(config))
}

/// The ACME state machine. It serves the stored certificate at once, and orders the
/// next one when a third of the validity is left.
fn acme_state(
    storage: SharedStorage,
    domains: &[String],
    directory: &str,
    contact: &str,
) -> AcmeState<anyhow::Error> {
    let config = AcmeConfig::new(domains).contact([format!("mailto:{contact}")]);
    let config = match directory {
        "production" => config.directory_lets_encrypt(true),
        "staging" => config.directory_lets_encrypt(false),
        url => config.directory(url),
    };
    config.cache(AcmeCache { storage }).state()
}

/// ACME account and certificate in the node's storage.
struct AcmeCache {
    storage: SharedStorage,
}

impl AcmeCache {
    async fn load(&self, kind: &str, names: &[String], directory: &str) -> Result<Option<Vec<u8>>> {
        let stored = self.storage.setting(&key(kind, names, directory)).await?;
        Ok(stored.map(|text| STANDARD.decode(text)).transpose()?)
    }

    async fn store(
        &self,
        kind: &str,
        names: &[String],
        directory: &str,
        data: &[u8],
    ) -> Result<()> {
        self.storage
            .put_setting(&key(kind, names, directory), &STANDARD.encode(data))
            .await
    }
}

fn key(kind: &str, names: &[String], directory: &str) -> String {
    format!("{kind} {directory} {}", names.join(","))
}

#[async_trait]
impl CertCache for AcmeCache {
    type EC = anyhow::Error;

    async fn load_cert(&self, domains: &[String], directory: &str) -> Result<Option<Vec<u8>>> {
        self.load("acme_certificate", domains, directory).await
    }

    async fn store_cert(&self, domains: &[String], directory: &str, cert: &[u8]) -> Result<()> {
        self.store("acme_certificate", domains, directory, cert)
            .await
    }
}

#[async_trait]
impl AccountCache for AcmeCache {
    type EA = anyhow::Error;

    async fn load_account(&self, contact: &[String], directory: &str) -> Result<Option<Vec<u8>>> {
        self.load("acme_account", contact, directory).await
    }

    async fn store_account(
        &self,
        contact: &[String],
        directory: &str,
        account: &[u8],
    ) -> Result<()> {
        self.store("acme_account", contact, directory, account)
            .await
    }
}

#[cfg(all(test, feature = "redb"))]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;
    use tokio_rustls_acme::EventOk;

    /// Nothing listens here.
    const DIRECTORY: &str = "https://127.0.0.1:9/directory";

    fn storage(directory: &tempfile::TempDir) -> SharedStorage {
        let path = directory.path().join("data.redb");
        Arc::new(crate::storage::RedbStorage::open(path).unwrap())
    }

    /// Store a certificate as an earlier order would have, valid from 60 days ago.
    async fn issued(storage: &SharedStorage, names: &[String], days_left: u64) {
        let now = std::time::SystemTime::now();
        let day = Duration::from_secs(24 * 60 * 60);
        let mut params = rcgen::CertificateParams::new(names.to_vec()).unwrap();
        params.not_before = (now - 60 * day).into();
        params.not_after = (now + u32::try_from(days_left).unwrap() * day).into();
        let key = rcgen::KeyPair::generate().unwrap();
        let certificate = params.self_signed(&key).unwrap();
        let pem = format!("{}\n{}", key.serialize_pem(), certificate.pem());
        let cache = AcmeCache {
            storage: storage.clone(),
        };
        cache
            .store_cert(names, DIRECTORY, pem.as_bytes())
            .await
            .unwrap();
    }

    async fn next(state: &mut AcmeState<anyhow::Error>) -> Option<Result<EventOk, String>> {
        tokio::time::timeout(Duration::from_secs(3), state.next())
            .await
            .ok()
            .map(|event| event.unwrap().map_err(|error| error.to_string()))
    }

    /// A stored certificate used to end the renewal: nothing was ordered until the
    /// next start after it had expired.
    #[tokio::test]
    async fn a_stored_certificate_is_served_and_renewed() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let directory = tempfile::tempdir().unwrap();
        let storage = storage(&directory);
        let names = vec!["example.com".to_owned()];

        issued(&storage, &names, 10).await;
        let mut state = acme_state(storage.clone(), &names, DIRECTORY, "a@example.com");
        let first = next(&mut state).await.unwrap();
        assert!(
            matches!(first, Ok(EventOk::DeployedCachedCert)),
            "{first:?}"
        );
        // Less than a third of its validity is left, so the next one is ordered.
        let mut failed = false;
        while let Some(event) = next(&mut state).await {
            failed |= event.is_err();
            if failed {
                break;
            }
        }
        assert!(failed, "no order was made");

        // With most of it left, there is nothing to do yet.
        issued(&storage, &names, 89).await;
        let mut state = acme_state(storage, &names, DIRECTORY, "a@example.com");
        let first = next(&mut state).await.unwrap();
        assert!(
            matches!(first, Ok(EventOk::DeployedCachedCert)),
            "{first:?}"
        );
        assert!(next(&mut state).await.is_none());
    }

    #[tokio::test]
    async fn a_self_signed_certificate_is_kept_until_the_names_change() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let directory = tempfile::tempdir().unwrap();
        let storage = storage(&directory);
        let names = vec!["localhost".to_owned()];
        let first = self_signed(&storage, &names, 30).await.unwrap();
        server_config(&first).unwrap();
        assert!(self_signed(&storage, &names, 30).await.unwrap() == first);
        let other = vec!["example.com".to_owned()];
        assert!(self_signed(&storage, &other, 30).await.unwrap() != first);
    }

    #[tokio::test]
    async fn certificate_files_are_read() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let directory = tempfile::tempdir().unwrap();
        let storage = storage(&directory);
        let made = self_signed(&storage, &["localhost".to_owned()], 30)
            .await
            .unwrap();
        let cert_path = directory.path().join("cert.pem");
        let key_path = directory.path().join("key.pem");
        std::fs::write(&cert_path, &made.cert_pem).unwrap();
        std::fs::write(&key_path, &made.key_pem_secret).unwrap();
        let source = CertificateConfig::Files {
            cert_path: cert_path.to_string_lossy().into_owned(),
            key_path: key_path.to_string_lossy().into_owned(),
        };
        let read = load_certificate(&source, &storage, &[]).await.unwrap();
        assert!(read == made);
        std::fs::write(&cert_path, "").unwrap();
        let empty = load_certificate(&source, &storage, &[]).await.unwrap();
        assert!(server_config(&empty).is_err());
    }
}
