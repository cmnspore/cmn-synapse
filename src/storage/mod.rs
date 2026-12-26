//! What a node remembers.
//!
//! Signed documents are kept as the text that was received, and everything else
//! here is derived from them. A database of another schema version is refused:
//! the network can always be indexed again.

#[cfg(feature = "postgres")]
mod postgres;
#[cfg(feature = "redb")]
mod redb;

#[cfg(feature = "postgres")]
pub use self::postgres::PostgresStorage;
#[cfg(feature = "redb")]
pub use self::redb::RedbStorage;

use anyhow::Result;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use substrate::{BondDirection, CmnUriKind, DomainStatePin, TasteVerdict, Verdict};

/// Version of the tables. Any other version is refused when a database is opened.
pub const SCHEMA_VERSION: u32 = 1;

pub type SharedStorage = Arc<dyn Storage>;

/// Kinds of content-addressed documents.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DocumentKind {
    Spore,
    Mycelium,
    Taste,
}

impl DocumentKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Spore => "spore",
            Self::Mycelium => "mycelium",
            Self::Taste => "taste",
        }
    }

    pub fn uri_kind(self) -> CmnUriKind {
        match self {
            Self::Spore => CmnUriKind::Spore,
            Self::Mycelium => CmnUriKind::Mycelium,
            Self::Taste => CmnUriKind::Taste,
        }
    }
}

/// The mycelium that a domain's listing comes from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CurrentMycelium {
    pub hash: String,
    pub updated_at_epoch_ms: u64,
}

/// State of one domain.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DomainRecord {
    pub domain: String,
    /// The accepted `cmn.json` as received.
    pub cmn: Option<String>,
    /// Protects `cmn` against rollback, across restarts.
    pub pin: Option<DomainStatePin>,
    /// When `cmn` was last confirmed at the domain.
    pub checked_at_epoch_ms: u64,
    pub mycelium: Option<CurrentMycelium>,
    /// Serial of the `cmn.json` whose mycelium has been applied.
    pub applied_serial: u64,
    /// When the domain has to be synchronized; `None` if nothing is pending.
    pub sync_at_epoch_ms: Option<u64>,
    /// Failed attempts since the last success.
    pub sync_failures: u32,
    pub sync_error: Option<String>,
}

/// A document to store, with what the indexes need from it.
#[derive(Debug, Clone)]
pub struct NewDocument<'a> {
    pub kind: DocumentKind,
    pub hash: &'a str,
    /// Domain in the capsule URI.
    pub host: &'a str,
    /// Domain in the core.
    pub author: &'a str,
    pub text: &'a str,
    /// Relations to the hashes of other spores.
    pub bonds: &'a [(String, String)],
    pub taste: Option<TasteEntry>,
}

/// Index entry of a taste report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TasteEntry {
    /// Target as `substrate::taste_target` spells it: the same for all hosts.
    pub target: String,
    pub taster: String,
    pub verdict: Verdict,
}

/// The one report of a taster that counts for a target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EffectiveTaste {
    pub hash: String,
    pub taster: String,
    pub verdict: TasteVerdict,
    pub tasted_at_epoch_ms: u64,
}

/// Whether an offered report replaces the counted one. Reports of equal rank are
/// told apart by hash, so all nodes keep the same one.
fn replaces(offered: (Verdict, &str), counted: Option<(Verdict, &str)>) -> bool {
    counted.is_none_or(|counted| {
        offered.0.supersedes(&counted.0) || (offered.0 == counted.0 && offered.1 > counted.1)
    })
}

/// A spore that waits for the search index. The generation tells whether it was
/// queued again in the meantime.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingIndex {
    pub hash: String,
    pub generation: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Counts {
    pub domains: u64,
    pub spores: u64,
    pub mycelia: u64,
    pub tastes: u64,
    pub pending_syncs: u64,
    pub pending_index: u64,
}

/// Every method is one transaction.
#[async_trait]
pub trait Storage: Send + Sync {
    async fn domain(&self, domain: &str) -> Result<Option<DomainRecord>>;
    async fn put_domain(&self, record: &DomainRecord) -> Result<()>;
    async fn domains(&self) -> Result<Vec<DomainRecord>>;
    /// Domains whose synchronization is due.
    async fn domains_due(&self, now_epoch_ms: u64) -> Result<Vec<String>>;

    /// Store a document of one host, replacing an earlier copy of that host.
    async fn put_document(&self, document: &NewDocument<'_>) -> Result<()>;
    /// The author's copy if there is one, otherwise that of the first host.
    async fn document(&self, kind: DocumentKind, hash: &str) -> Result<Option<String>>;
    async fn document_at(
        &self,
        kind: DocumentKind,
        hash: &str,
        host: &str,
    ) -> Result<Option<String>>;
    /// Hosts of a document, sorted.
    async fn hosts(&self, kind: DocumentKind, hash: &str) -> Result<Vec<String>>;

    /// Bonds of one spore as `(relation, hash at the other end)`, sorted.
    async fn bonds(&self, hash: &str, direction: BondDirection) -> Result<Vec<(String, String)>>;

    /// Store a domain whose current mycelium lists exactly these spores, and
    /// queue every spore whose listing changed for the search index.
    async fn apply_mycelium(&self, record: &DomainRecord, spores: &[String]) -> Result<()>;
    /// Add a spore that the domain published after its current mycelium.
    async fn list_spore(&self, domain: &str, hash: &str) -> Result<()>;
    async fn listed_spores(&self, domain: &str) -> Result<Vec<String>>;
    /// Domains that list the spore, sorted.
    async fn listing_domains(&self, hash: &str) -> Result<Vec<String>>;

    /// Counted reports about a target, newest first.
    async fn effective_tastes(&self, target: &str) -> Result<Vec<EffectiveTaste>>;

    /// Queue every listed spore, for a new search index.
    async fn queue_all_for_index(&self) -> Result<()>;
    async fn pending_index(&self, limit: usize) -> Result<Vec<PendingIndex>>;
    /// Remove the entry unless the spore was queued again.
    async fn finish_index(&self, pending: &PendingIndex) -> Result<()>;

    async fn counts(&self) -> Result<Counts>;

    async fn setting(&self, key: &str) -> Result<Option<String>>;
    async fn put_setting(&self, key: &str, value: &str) -> Result<()>;

    /// Relay history as `(event ID, event JSON)`, in the order of arrival.
    async fn nostr_events(&self) -> Result<Vec<(String, String)>>;
    /// Remove events and add one, together.
    async fn change_nostr_events(&self, add: Option<(&str, &str)>, remove: &[String])
    -> Result<()>;
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn a_report_replaces_only_what_it_outranks() {
        let verdict = |verdict, tasted_at_epoch_ms| Verdict {
            verdict,
            tasted_at_epoch_ms,
        };
        let safe = verdict(TasteVerdict::Safe, 10);
        assert!(replaces((safe, "a"), None));
        assert!(!replaces((safe, "a"), Some((safe, "a"))));
        assert!(replaces((safe, "b"), Some((safe, "a"))));
        assert!(!replaces(
            (verdict(TasteVerdict::Toxic, 9), "b"),
            Some((safe, "a"))
        ));
        assert!(replaces(
            (verdict(TasteVerdict::Toxic, 10), "a"),
            Some((safe, "b"))
        ));
        assert!(!replaces(
            (verdict(TasteVerdict::Sweet, 10), "b"),
            Some((safe, "a"))
        ));
    }
}
