//! The one way in for signed documents.
//!
//! HTTP pulses, Nostr events, and the crawler all hand over the bytes they
//! received. Parsing, verification, storage, and the indexes happen here.

use crate::domains::{Domains, HeldDomain};
use crate::error::IngestError;
use crate::storage::{CurrentMycelium, DocumentKind, NewDocument, SharedStorage, TasteEntry};
use crate::time::now_epoch_ms;
use serde_json::Value;
use std::sync::Arc;
use substrate::client::HttpClient;
use substrate::{
    CheckedCapsule, CmnUri, Core, DEFAULT_MAX_SERIAL_JUMP, Domain, DomainStatePin, ErrorCode,
    KeyEvidence, MyceliumCore, MyceliumOrder, PinTransition, SchemaType, SporeCore, TasteCore,
    VerifiedCapsule, VerifiedDomain, canonical_json, check_not_in_future, parse_json, taste_target,
};
use tokio::sync::Notify;
use tracing::info;
#[cfg(feature = "nostr")]
use tracing::warn;

/// Where a document came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Channel {
    /// Sent over HTTP. Accepted documents are published to Nostr.
    Pulse,
    Nostr,
    /// Requested by this node from the host named in the URI.
    Crawl,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    Accepted,
    /// The document was already here. Nothing changed.
    Duplicate,
}

impl Status {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::Duplicate => "duplicate",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Receipt {
    pub status: Status,
    pub uri: CmnUri,
}

/// Limits for documents of each kind and time.
#[derive(Debug, Clone)]
pub struct Limits {
    pub max_skew_ms: u64,
    pub max_taste_skew_ms: u64,
    pub max_mycelium_bytes: u64,
    pub max_spore_bytes: u64,
    pub max_taste_bytes: u64,
}

impl Limits {
    pub fn new(config: &crate::config::AppConfig) -> Self {
        Self {
            max_skew_ms: config.pulse.max_clock_skew_s.saturating_mul(1000),
            max_taste_skew_ms: config.pulse.max_taste_clock_skew_s.saturating_mul(1000),
            max_mycelium_bytes: config.cache.max_mycelium_bytes,
            max_spore_bytes: config.cache.max_spore_bytes,
            max_taste_bytes: config.cache.max_taste_bytes,
        }
    }

    pub(crate) fn max_bytes(&self, kind: DocumentKind) -> u64 {
        match kind {
            DocumentKind::Spore => self.max_spore_bytes,
            DocumentKind::Mycelium => self.max_mycelium_bytes,
            DocumentKind::Taste => self.max_taste_bytes,
        }
    }
}

/// Verifies documents and brings them into the indexes.
pub struct Pipeline {
    pub(crate) storage: SharedStorage,
    pub(crate) domains: Domains,
    pub(crate) client: HttpClient,
    pub(crate) limits: Limits,
    #[cfg(feature = "nostr")]
    pub(crate) nostr: Option<Arc<crate::nostr::NostrBridge>>,
    /// Wakes the crawler.
    pub(crate) sync_requested: Notify,
    /// Wakes the search indexer.
    pub(crate) index_requested: Arc<Notify>,
}

/// What the indexes take from a core.
trait Indexed: Core {
    const KIND: DocumentKind;

    fn bonds(&self) -> Vec<(String, String)> {
        Vec::new()
    }

    fn taste(&self) -> Option<TasteEntry> {
        None
    }
}

impl Indexed for SporeCore {
    const KIND: DocumentKind = DocumentKind::Spore;

    fn bonds(&self) -> Vec<(String, String)> {
        self.bonds
            .iter()
            .filter_map(|bond| {
                let hash = bond.uri.require(DocumentKind::Spore.uri_kind()).ok()?;
                Some((bond.relation.to_string(), hash.to_string()))
            })
            .collect()
    }
}

impl Indexed for MyceliumCore {
    const KIND: DocumentKind = DocumentKind::Mycelium;
}

impl Indexed for TasteCore {
    const KIND: DocumentKind = DocumentKind::Taste;

    fn taste(&self) -> Option<TasteEntry> {
        Some(TasteEntry {
            target: taste_target(&self.target_uri),
            taster: self.domain.to_string(),
            verdict: substrate::Verdict {
                verdict: self.verdict,
                tasted_at_epoch_ms: self.tasted_at_epoch_ms,
            },
        })
    }
}

/// A received document: the text as it is stored, and what it says.
struct Received<'a> {
    text: &'a str,
    raw: Value,
    channel: Channel,
    received_at: u64,
}

impl Pipeline {
    pub fn new(
        storage: SharedStorage,
        client: HttpClient,
        config: &crate::config::AppConfig,
        #[cfg(feature = "nostr")] nostr: Option<Arc<crate::nostr::NostrBridge>>,
    ) -> Self {
        Self {
            domains: Domains::new(
                storage.clone(),
                client.clone(),
                config.cache.cmn_ttl_s,
                config.cache.max_cmn_bytes,
            ),
            storage,
            client,
            limits: Limits::new(config),
            #[cfg(feature = "nostr")]
            nostr,
            sync_requested: Notify::new(),
            index_requested: Arc::default(),
        }
    }

    /// Notified when spores were queued for the search index.
    pub fn index_requested(&self) -> Arc<Notify> {
        self.index_requested.clone()
    }

    /// Take a document. `requested` is the URI by which it was asked for, if it was.
    pub async fn ingest(
        &self,
        bytes: &[u8],
        channel: Channel,
        requested: Option<&CmnUri>,
    ) -> Result<Receipt, IngestError> {
        let received_at = now_epoch_ms();
        let raw = parse_json(bytes)?;
        let text = std::str::from_utf8(bytes)
            .map_err(|e| IngestError::new("invalid_json", 400, e.to_string()))?;
        let schema = SchemaType::of(&raw)?;
        let received = Received {
            text,
            raw,
            channel,
            received_at,
        };
        let receipt = match schema {
            SchemaType::Cmn => self.domain_entry(received).await,
            SchemaType::Spore => self.capsule::<SporeCore>(received, requested).await,
            SchemaType::Mycelium => self.capsule::<MyceliumCore>(received, requested).await,
            SchemaType::Taste => self.capsule::<TasteCore>(received, requested).await,
            other => Err(IngestError::new(
                "schema_unknown",
                400,
                format!("{} documents are not exchanged", other.url()),
            )),
        }?;
        if receipt.status == Status::Accepted {
            info!(uri = %receipt.uri, channel = ?channel, "Document accepted");
        }
        Ok(receipt)
    }

    /// A `cmn.json` is a notice: what counts is what the domain serves. Only a notice
    /// that is newer than the remembered state makes this node ask, so repeating an
    /// old one costs nothing, and none keeps a later one from being processed.
    async fn domain_entry(&self, received: Received<'_>) -> Result<Receipt, IngestError> {
        let domain = received
            .raw
            .pointer("/core/domain")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let domain = Domain::parse(domain)?;
        let offered = VerifiedDomain::verify(received.raw, &domain)?;
        let uri = CmnUri::for_domain(domain.clone());

        let mut held = self.domains.hold(&domain).await?;
        let (offered_pin, transition) =
            DomainStatePin::advance(held.record.pin.as_ref(), &offered, DEFAULT_MAX_SERIAL_JUMP)?;
        let mut status = Status::Duplicate;
        if transition != PinTransition::Unchanged {
            let live = held.refresh(received.received_at).await?;
            if held.record.pin.as_ref() != Some(&offered_pin) && live.serial() <= offered.serial() {
                return Err(IngestError::new(
                    "cmn_not_live",
                    502,
                    format!("{domain} serves serial {}", live.serial()),
                ));
            }
            status = Status::Accepted;
        }
        // A repeated notice must not cut short the wait after a failure.
        let pending = held.record.pin.as_ref().map(|pin| pin.serial)
            > Some(held.record.applied_serial)
            && (status == Status::Accepted || held.record.sync_at_epoch_ms.is_none());
        if pending {
            self.request_sync(&mut held).await?;
        }
        Ok(Receipt { status, uri })
    }

    async fn capsule<C: Indexed>(
        &self,
        received: Received<'_>,
        requested: Option<&CmnUri>,
    ) -> Result<Receipt, IngestError> {
        let Received {
            text,
            raw,
            channel,
            received_at,
        } = received;
        let checked = CheckedCapsule::<C>::check(raw, requested)?;
        let document = checked.document();
        let uri = document.uri().clone();
        let hash = uri.require(C::URI_KIND)?.clone();
        self.check_time(document.core())?;

        let stored = self
            .storage
            .document_at(C::KIND, &hash, uri.domain())
            .await?;
        if let Some(stored) = &stored {
            if parse_json(stored.as_bytes())? == *document.raw() {
                return Ok(Receipt {
                    status: Status::Duplicate,
                    uri,
                });
            }
            // Capsules of one object carry no order, so the host's own copy decides.
            if channel != Channel::Crawl {
                self.confirm(checked, received_at).await?;
                return Box::pin(self.fetch(&uri)).await;
            }
        }

        let verified = self.confirm(checked, received_at).await?;
        if C::KIND == DocumentKind::Mycelium && !verified.document().is_replicate() {
            self.own_mycelium(&verified, text, channel, received_at)
                .await?;
        } else {
            self.store(&verified, text).await?;
        }
        if C::KIND == DocumentKind::Spore {
            self.list_new_spore(uri.domain(), &hash, &verified).await?;
        }

        #[cfg(feature = "nostr")]
        if channel == Channel::Pulse
            && let Some(nostr) = &self.nostr
            && let Err(error) = nostr.publish(C::KIND, &uri, text).await
        {
            warn!(error = %error, uri = %uri, "Failed to publish a pulse to Nostr");
        }
        Ok(Receipt {
            status: Status::Accepted,
            uri,
        })
    }

    fn check_time<C: Indexed>(&self, core: &C) -> Result<(), IngestError> {
        let max_skew_ms = match C::KIND {
            DocumentKind::Taste => self.limits.max_taste_skew_ms,
            _ => self.limits.max_skew_ms,
        };
        Ok(check_not_in_future(
            core.declared_at_epoch_ms(),
            now_epoch_ms(),
            max_skew_ms,
        )?)
    }

    /// Confirm the keys of author and host with what their domains publish. A key
    /// that the remembered state does not have may be new, so the domain is asked.
    async fn confirm<C: Core>(
        &self,
        checked: CheckedCapsule<C>,
        received_at: u64,
    ) -> Result<VerifiedCapsule<C>, IngestError> {
        match self
            .confirm_since(&checked, self.domains.recent().min(received_at))
            .await
        {
            Err(error) if error.is_about_keys() => self.confirm_since(&checked, received_at).await,
            result => result,
        }
    }

    async fn confirm_since<C: Core>(
        &self,
        checked: &CheckedCapsule<C>,
        not_before: u64,
    ) -> Result<VerifiedCapsule<C>, IngestError> {
        let document = checked.document();
        let core = document.core();
        let host = self
            .domains
            .state(document.uri().domain(), not_before)
            .await?;
        let author = if document.is_replicate() {
            // The object may outlive its author's server.
            self.domains
                .state_or_remembered(core.domain(), not_before)
                .await?
                .key_evidence(core.key())?
        } else {
            host.key_evidence(core.key())?
        };
        confirm_with(checked.clone(), &author, &host)
    }

    async fn store<C: Indexed>(
        &self,
        verified: &VerifiedCapsule<C>,
        text: &str,
    ) -> Result<(), IngestError> {
        let document = verified.document();
        let core = document.core();
        let hash = document.uri().require(C::URI_KIND)?;
        if let Some(other) = self.storage.document(C::KIND, hash).await? {
            let other = parse_json(other.as_bytes())?;
            let core_of = |raw: &Value| raw.pointer("/capsule/core").map(canonical_json);
            if core_of(&other).transpose()? != core_of(document.raw()).transpose()? {
                return Err(IngestError::new(
                    ErrorCode::UriHashMismatch.as_str(),
                    409,
                    format!("two cores claim {hash}"),
                ));
            }
        }
        Ok(self
            .storage
            .put_document(&NewDocument {
                kind: C::KIND,
                hash,
                host: document.uri().domain(),
                author: core.domain(),
                text,
                bonds: &core.bonds(),
                taste: core.taste(),
            })
            .await?)
    }

    /// A spore published after the domain's current mycelium is listed until the next
    /// one arrives. An older one was left out on purpose.
    async fn list_new_spore<C: Core>(
        &self,
        host: &Domain,
        hash: &str,
        verified: &VerifiedCapsule<C>,
    ) -> Result<(), IngestError> {
        let held = self.domains.hold(host).await?;
        let listed = self.storage.listing_domains(hash).await?;
        let is_new = held.record.mycelium.as_ref().is_none_or(|current| {
            verified.document().core().declared_at_epoch_ms() > current.updated_at_epoch_ms
        });
        if is_new || listed.iter().any(|domain| *domain == **host) {
            self.storage.list_spore(host, hash).await?;
            self.index_requested.notify_one();
        }
        Ok(())
    }

    /// A mycelium at its own domain can become current.
    async fn own_mycelium<C: Indexed>(
        &self,
        verified: &VerifiedCapsule<C>,
        text: &str,
        channel: Channel,
        received_at: u64,
    ) -> Result<(), IngestError> {
        let uri = verified.document().uri();
        let hash = uri.require(C::URI_KIND)?;
        let updated_at = verified.document().core().declared_at_epoch_ms();
        let mut held = self.domains.hold(uri.domain()).await?;

        let order = |held: &HeldDomain<'_>| {
            let Some(current) = &held.record.mycelium else {
                return Ok(MyceliumOrder::Newer);
            };
            let current_hash = substrate::Hash::parse(&current.hash)?;
            Ok::<_, IngestError>(MyceliumOrder::of(
                (&current_hash, current.updated_at_epoch_ms),
                (hash, updated_at),
            ))
        };
        // Before anything replaces what a cmn.json named, the domain is asked again.
        let state = if channel != Channel::Crawl && order(&held)? == MyceliumOrder::Newer {
            held.refresh(received_at).await?
        } else {
            held.state()?.ok_or_else(|| {
                IngestError::new("cmn_fetch_failed", 502, "the domain has no known state")
            })?
        };
        let pending = state.serial() > held.record.applied_serial;
        let named = state.core().mycelium_hash() == Some(hash);
        if pending && !named {
            self.apply_named(&mut held, &state).await?;
        }
        if !(pending && named) {
            match order(&held)? {
                MyceliumOrder::Newer => {}
                MyceliumOrder::Duplicate => return self.store(verified, text).await,
                MyceliumOrder::Conflict => {
                    return Err(IngestError::new(
                        "mycelium_conflict",
                        409,
                        format!("{uri} has the time of another current mycelium"),
                    ));
                }
                MyceliumOrder::Stale => {
                    return Err(IngestError::new(
                        "mycelium_stale",
                        409,
                        format!("{uri} is older than the current mycelium"),
                    ));
                }
            }
        }
        self.store(verified, text).await?;
        self.make_current(&mut held, &state, hash, text).await?;
        self.request_sync(&mut held).await
    }

    /// Make the mycelium that a new `cmn.json` names current, whatever its time.
    /// Without a new `cmn.json`, nothing changes.
    pub(crate) async fn apply_named(
        &self,
        held: &mut HeldDomain<'_>,
        state: &VerifiedDomain,
    ) -> Result<(), IngestError> {
        if state.serial() <= held.record.applied_serial {
            return Ok(());
        }
        let Some(hash) = state.core().mycelium_hash() else {
            held.record.applied_serial = state.serial();
            return held.save().await;
        };
        let stored = self
            .storage
            .document_at(DocumentKind::Mycelium, hash, state.domain())
            .await?;
        let text = match stored {
            Some(text) => text,
            None => {
                let uri = CmnUri::mycelium(state.domain().clone(), hash.clone());
                let bytes = self
                    .fetch_bytes(state, &uri, DocumentKind::Mycelium)
                    .await?;
                let checked =
                    CheckedCapsule::<MyceliumCore>::check(parse_json(&bytes)?, Some(&uri))?;
                self.check_time(checked.document().core())?;
                // Refuses the mycelium of another domain too: its key is not here.
                let author = state.key_evidence(checked.document().core().key())?;
                let verified = confirm_with(checked, &author, state)?;
                let text = String::from_utf8(bytes).map_err(anyhow::Error::from)?;
                self.store(&verified, &text).await?;
                text
            }
        };
        self.make_current(held, state, hash, &text).await
    }

    async fn make_current(
        &self,
        held: &mut HeldDomain<'_>,
        state: &VerifiedDomain,
        hash: &str,
        text: &str,
    ) -> Result<(), IngestError> {
        let core = mycelium_core(text)?;
        held.record.mycelium = Some(CurrentMycelium {
            hash: hash.to_owned(),
            updated_at_epoch_ms: core.updated_at_epoch_ms,
        });
        held.record.applied_serial = state.serial();
        let spores: Vec<String> = core
            .spores
            .iter()
            .map(|spore| spore.hash.to_string())
            .collect();
        self.storage.apply_mycelium(&held.record, &spores).await?;
        self.index_requested.notify_one();
        Ok(())
    }

    /// Have the crawler fetch what the domain lists and this node does not have.
    async fn request_sync(&self, held: &mut HeldDomain<'_>) -> Result<(), IngestError> {
        held.record.sync_at_epoch_ms = Some(now_epoch_ms());
        held.record.sync_failures = 0;
        held.save().await?;
        self.sync_requested.notify_one();
        Ok(())
    }
}

fn confirm_with<C: Core>(
    checked: CheckedCapsule<C>,
    author: &KeyEvidence,
    host: &VerifiedDomain,
) -> Result<VerifiedCapsule<C>, IngestError> {
    let host = host.host_evidence(&checked)?;
    Ok(checked.confirm(author, &host)?)
}

/// The core of a stored mycelium.
pub(crate) fn mycelium_core(text: &str) -> Result<MyceliumCore, IngestError> {
    core_of(text)
}

/// The core of a stored document, which was verified when it was stored.
pub(crate) fn core_of<C: Core>(text: &str) -> Result<C, IngestError> {
    let raw = parse_json(text.as_bytes())?;
    let core = raw.pointer("/capsule/core").cloned().unwrap_or_default();
    Ok(serde_json::from_value(core).map_err(anyhow::Error::from)?)
}
