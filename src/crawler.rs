//! Fetches what domains list. It only moves bytes; [`Pipeline::ingest`] judges them.

use crate::config::RetryConfig;
use crate::error::IngestError;
use crate::ingest::{Channel, Pipeline, Receipt, mycelium_core};
use crate::storage::DocumentKind;
use crate::time::now_epoch_ms;
use futures::{StreamExt, stream};
use std::sync::Arc;
use std::time::Duration;
use substrate::{CmnUri, CmnUriKind, Domain, Hash, VerifiedDomain};
use tracing::{info, warn};

/// Domains synchronized at the same time, and documents fetched from each.
const PARALLEL_DOMAINS: usize = 8;
const PARALLEL_DOCUMENTS: usize = 8;

impl Pipeline {
    /// Request a document from the host in its URI.
    pub(crate) async fn fetch_bytes(
        &self,
        host: &VerifiedDomain,
        uri: &CmnUri,
        kind: DocumentKind,
    ) -> Result<Vec<u8>, IngestError> {
        let hash = uri.require(kind.uri_kind())?;
        let urls = match kind {
            DocumentKind::Spore => host.core().spore_urls(hash),
            DocumentKind::Mycelium => host.core().mycelium_urls(hash),
            DocumentKind::Taste => host.core().taste_urls(hash),
        }?;
        let max_bytes = self.limits.max_bytes(kind);
        let mut failed = None;
        for url in urls {
            let result = match self.client.get(&url, None).await {
                Ok(response) => response.bytes(max_bytes).await,
                Err(error) => Err(error),
            };
            match result {
                Ok(bytes) => return Ok(bytes),
                Err(error) => {
                    let error = IngestError::unavailable("document_fetch_failed", &error);
                    // One endpoint that may recover is reason enough to try again.
                    if error.is_retryable() || failed.is_none() {
                        failed = Some(error);
                    }
                }
            }
        }
        Err(failed.unwrap_or_else(|| {
            IngestError::new("endpoint_missing", 400, format!("no endpoint for {uri}"))
        }))
    }

    /// Fetch and ingest one document.
    pub(crate) async fn fetch(&self, uri: &CmnUri) -> Result<Receipt, IngestError> {
        let kind = match uri.kind() {
            CmnUriKind::Spore => DocumentKind::Spore,
            CmnUriKind::Mycelium => DocumentKind::Mycelium,
            CmnUriKind::Taste => DocumentKind::Taste,
            CmnUriKind::Domain => {
                return Err(IngestError::new("uri_kind_mismatch", 400, uri.to_string()));
            }
        };
        let host = self
            .domains
            .state(uri.domain(), self.domains.recent())
            .await?;
        let bytes = self.fetch_bytes(&host, uri, kind).await?;
        self.ingest(&bytes, Channel::Crawl, Some(uri)).await
    }

    /// Bring one domain up to date. Documents that can never be taken are logged and
    /// left out; the error is the first one that may go away.
    pub async fn sync_domain(&self, domain: &Domain) -> Result<(), IngestError> {
        let (mycelium, requested_at) = {
            let mut held = self.domains.hold(domain).await?;
            let requested_at = held.record.sync_at_epoch_ms;
            let state = held.refresh(self.domains.recent()).await?;
            self.apply_named(&mut held, &state).await?;
            (held.record.mycelium.clone(), requested_at)
        };
        if let Some(current) = mycelium
            && let Some(text) = self
                .storage
                .document_at(DocumentKind::Mycelium, &current.hash, domain)
                .await?
        {
            self.fetch_listed(domain, &text).await?;
        }

        let mut held = self.domains.hold(domain).await?;
        if held.record.sync_at_epoch_ms == requested_at {
            held.record.sync_at_epoch_ms = None;
        }
        held.record.sync_failures = 0;
        held.record.sync_error = None;
        held.save().await
    }

    async fn fetch_listed(&self, domain: &Domain, mycelium: &str) -> Result<(), IngestError> {
        let core = mycelium_core(mycelium)?;
        let spores = core.spores.into_iter().map(|spore| {
            (
                DocumentKind::Spore,
                CmnUri::spore(domain.clone(), spore.hash),
            )
        });
        let tastes = core.tastes.into_iter().map(|taste| {
            (
                DocumentKind::Taste,
                CmnUri::taste(domain.clone(), taste.hash),
            )
        });
        let listed: Vec<_> = spores.chain(tastes).collect();
        let results: Vec<_> = stream::iter(listed)
            .map(|(kind, uri)| async move {
                let hash = uri.hash().map(Hash::as_str).unwrap_or_default();
                let known = self
                    .storage
                    .document_at(kind, hash, domain)
                    .await?
                    .is_some();
                let result = if known {
                    Ok(())
                } else {
                    self.fetch(&uri).await.map(|_| ())
                };
                match result {
                    Err(error) if !error.is_retryable() => {
                        warn!(uri = %uri, error = %error, "Listed document left out");
                        Ok(())
                    }
                    result => result,
                }
            })
            .buffer_unordered(PARALLEL_DOCUMENTS)
            .collect()
            .await;
        results.into_iter().collect()
    }

    /// Synchronize every domain whose time has come. Returns how many failed.
    pub async fn sync_due(&self, retry: &RetryConfig) -> Result<usize, IngestError> {
        let due = self.storage.domains_due(now_epoch_ms()).await?;
        let results: Vec<Result<bool, IngestError>> = stream::iter(due)
            .map(|domain| async move {
                let domain = Domain::parse(&domain)?;
                match self.sync_domain(&domain).await {
                    Ok(()) => {
                        info!(domain = %domain, "Domain synchronized");
                        Ok(true)
                    }
                    Err(error) => {
                        warn!(domain = %domain, error = %error, "Failed to synchronize domain");
                        self.postpone(&domain, &error, retry).await?;
                        Ok(false)
                    }
                }
            })
            .buffer_unordered(PARALLEL_DOMAINS)
            .collect()
            .await;
        let mut failed = 0;
        for result in results {
            failed += usize::from(!result?);
        }
        Ok(failed)
    }

    async fn postpone(
        &self,
        domain: &Domain,
        error: &IngestError,
        retry: &RetryConfig,
    ) -> Result<(), IngestError> {
        let mut held = self.domains.hold(domain).await?;
        let delay_ms = retry_delay_ms(retry, held.record.sync_failures, domain);
        held.record.sync_at_epoch_ms = Some(now_epoch_ms().saturating_add(delay_ms));
        held.record.sync_failures = held.record.sync_failures.saturating_add(1);
        held.record.sync_error = Some(error.code().to_owned());
        held.save().await
    }

    /// Synchronize domains until shutdown.
    pub async fn run_crawler(
        self: Arc<Self>,
        retry: RetryConfig,
        mut shutdown: tokio::sync::broadcast::Receiver<()>,
    ) {
        let mut interval = tokio::time::interval(Duration::from_secs(retry.base_interval_s));
        loop {
            tokio::select! {
                _ = interval.tick() => {}
                () = self.sync_requested.notified() => {}
                _ = shutdown.recv() => return,
            }
            tokio::select! {
                result = self.sync_due(&retry) => {
                    if let Err(error) = result {
                        warn!(error = %error, "Failed to read the synchronization queue");
                    }
                }
                _ = shutdown.recv() => return,
            }
        }
    }
}

/// Exponential delay, spread by a quarter in both directions so that domains which
/// failed together do not return together.
fn retry_delay_ms(retry: &RetryConfig, failures: u32, domain: &str) -> u64 {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let exponent = i32::try_from(failures.min(64)).unwrap_or(64);
    let base = retry.base_interval_s as f64;
    let delay_s = (base * retry.backoff_multiplier.powi(exponent)).min(retry.max_interval_s as f64);
    let mut hasher = DefaultHasher::new();
    (domain, failures).hash(&mut hasher);
    let spread = 0.75 + 0.5 * (hasher.finish() % 1000) as f64 / 1000.0;
    (delay_s * spread * 1000.0) as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delays_grow_up_to_the_limit() {
        let retry = RetryConfig {
            base_interval_s: 60,
            max_interval_s: 3600,
            backoff_multiplier: 2.0,
        };
        let within = |failures, seconds: f64| {
            let delay = retry_delay_ms(&retry, failures, "example.com") as f64 / 1000.0;
            delay >= seconds * 0.75 && delay <= seconds * 1.25
        };
        assert!(within(0, 60.0));
        assert!(within(1, 120.0));
        assert!(within(3, 480.0));
        assert!(within(20, 3600.0));
        assert!(within(u32::MAX, 3600.0));
    }
}
