//! The current `cmn.json` of each domain, remembered across restarts.

use crate::error::IngestError;
use crate::storage::{DomainRecord, SharedStorage};
use crate::time::now_epoch_ms;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use substrate::client::HttpClient;
use substrate::{DEFAULT_MAX_SERIAL_JUMP, Domain, DomainStatePin, VerifiedDomain, parse_json};
use tokio::sync::{Mutex, OwnedMutexGuard};

/// Idle locks are dropped when there are more than this.
const MAX_IDLE_LOCKS: usize = 1024;

/// End and result of the last failed request.
type LastFailure = Option<(Instant, IngestError)>;

pub struct Domains {
    storage: SharedStorage,
    client: HttpClient,
    ttl_ms: u64,
    max_bytes: u64,
    locks: Mutex<HashMap<Domain, Arc<Mutex<LastFailure>>>>,
}

/// One domain, locked. Everything that changes a [`DomainRecord`] holds this.
pub struct HeldDomain<'a> {
    domains: &'a Domains,
    domain: Domain,
    /// When the caller began to wait for the lock.
    asked_at: Instant,
    last_failure: OwnedMutexGuard<LastFailure>,
    pub record: DomainRecord,
}

impl Domains {
    pub fn new(storage: SharedStorage, client: HttpClient, ttl_s: u64, max_bytes: u64) -> Self {
        Self {
            storage,
            client,
            ttl_ms: ttl_s.saturating_mul(1000),
            max_bytes,
            locks: Mutex::default(),
        }
    }

    pub async fn hold(&self, domain: &Domain) -> Result<HeldDomain<'_>, IngestError> {
        let asked_at = Instant::now();
        let lock = {
            let mut locks = self.locks.lock().await;
            if locks.len() > MAX_IDLE_LOCKS {
                locks.retain(|_, lock| Arc::strong_count(lock) > 1);
            }
            locks.entry(domain.clone()).or_default().clone()
        };
        let last_failure = lock.lock_owned().await;
        let record = self
            .storage
            .domain(domain)
            .await?
            .unwrap_or_else(|| DomainRecord {
                domain: domain.to_string(),
                ..DomainRecord::default()
            });
        Ok(HeldDomain {
            domains: self,
            domain: domain.clone(),
            asked_at,
            last_failure,
            record,
        })
    }

    /// The oldest check that still counts as recent.
    pub fn recent(&self) -> u64 {
        now_epoch_ms().saturating_sub(self.ttl_ms)
    }

    /// State of a domain, checked at `not_before` or later.
    pub async fn state(
        &self,
        domain: &Domain,
        not_before: u64,
    ) -> Result<VerifiedDomain, IngestError> {
        self.hold(domain).await?.refresh(not_before).await
    }

    /// Recent state, or the remembered one if the domain does not answer.
    pub async fn state_or_remembered(
        &self,
        domain: &Domain,
        not_before: u64,
    ) -> Result<VerifiedDomain, IngestError> {
        let mut held = self.hold(domain).await?;
        match held.refresh(not_before).await {
            Err(error) if error.is_retryable() => held.state()?.ok_or(error),
            result => result,
        }
    }
}

impl HeldDomain<'_> {
    /// The remembered state.
    pub fn state(&self) -> Result<Option<VerifiedDomain>, IngestError> {
        let Some(text) = &self.record.cmn else {
            return Ok(None);
        };
        Ok(Some(VerifiedDomain::verify(
            parse_json(text.as_bytes())?,
            &self.domain,
        )?))
    }

    /// Ask the domain, unless that happened at `not_before` or later. Requests that
    /// wait for the same domain share one answer, also if it is a failure. A failure is
    /// not remembered beyond that, so nobody can keep a domain that recovers waiting.
    pub async fn refresh(&mut self, not_before: u64) -> Result<VerifiedDomain, IngestError> {
        if self.record.checked_at_epoch_ms >= not_before
            && let Some(state) = self.state()?
        {
            return Ok(state);
        }
        if let Some((failed_at, error)) = &*self.last_failure
            && *failed_at >= self.asked_at
        {
            return Err(error.clone());
        }
        let started_at = now_epoch_ms();
        let result = self.fetch(started_at).await;
        *self.last_failure = result
            .as_ref()
            .err()
            .map(|error| (Instant::now(), error.clone()));
        result
    }

    async fn fetch(&mut self, started_at: u64) -> Result<VerifiedDomain, IngestError> {
        let unavailable = |error| IngestError::unavailable("cmn_fetch_failed", &error);
        let bytes = self
            .domains
            .client
            .get(&self.domain.entry_url(), None)
            .await
            .map_err(unavailable)?
            .bytes(self.domains.max_bytes)
            .await
            .map_err(unavailable)?;
        // What the domain serves is not the fault of whoever sent a document.
        let refused =
            |error: substrate::Error| IngestError::unavailable(error.code().as_str(), &error);
        let raw = parse_json(&bytes).map_err(refused)?;
        let state = VerifiedDomain::verify(raw, &self.domain).map_err(refused)?;
        let (pin, _) =
            DomainStatePin::advance(self.record.pin.as_ref(), &state, DEFAULT_MAX_SERIAL_JUMP)
                .map_err(refused)?;
        self.record.pin = Some(pin);
        self.record.cmn = Some(String::from_utf8(bytes).map_err(anyhow::Error::from)?);
        self.record.checked_at_epoch_ms = started_at;
        // An indexed domain is synchronized when it moves on, whoever asked.
        if self.record.applied_serial > 0 && state.serial() > self.record.applied_serial {
            self.record.sync_at_epoch_ms.get_or_insert(started_at);
        }
        self.save().await?;
        Ok(state)
    }

    pub async fn save(&self) -> Result<(), IngestError> {
        Ok(self.domains.storage.put_domain(&self.record).await?)
    }
}
