//! Semantic search over the spores that domains list.
//!
//! The vector index is derived from storage and never decides anything itself:
//! storage says which spores are listed and by whom, and it keeps the queue of
//! spores whose vectors are out of date. Embedding happens only in the background
//! and for the text of a query.

mod embed;

use self::embed::EmbedClient;
use crate::config::SearchConfig;
use crate::ingest::core_of;
use crate::storage::{DocumentKind, PendingIndex, SharedStorage};
use anyhow::{Context, Result};
use ruvector_core::VectorDB;
use ruvector_core::types::{DbOptions, DistanceMetric, SearchQuery as VectorQuery, VectorEntry};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use substrate::{BondRelation, Domain, Hash, SporeCore};
use tokio::sync::Notify;
use tracing::{info, warn};

/// Key under which the index file says how its vectors were made.
const MODEL_KEY: &str = "synapse_model";

/// Candidates examined when a filter cannot be left to the index.
const MAX_CANDIDATES: usize = 500;

const BATCH: usize = 64;

/// The index file was made with other settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexMismatch;

impl std::fmt::Display for IndexMismatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the search index was made with another embedding model or dimensions")
    }
}

impl std::error::Error for IndexMismatch {}

pub struct SearchEngine {
    db: VectorDB,
    embedder: EmbedClient,
    storage: SharedStorage,
}

#[derive(Debug, Clone, Default)]
pub struct SearchQuery {
    pub text: String,
    pub domain: Option<Domain>,
    pub license: Option<String>,
    /// All of these have to be declared. Targets are compared by hash.
    pub bonds: Vec<(BondRelation, Hash)>,
    /// Bounds of the update time in epoch milliseconds, inclusive.
    pub updated_after_epoch_ms: Option<u64>,
    pub updated_before_epoch_ms: Option<u64>,
    pub limit: usize,
    pub offset: usize,
}

impl SearchQuery {
    /// Results needed for this page and to know whether there is another.
    pub fn checked_fetch_count(&self) -> Option<usize> {
        self.offset.checked_add(self.limit)?.checked_add(1)
    }
}

#[derive(Debug, Clone)]
pub struct SearchHit {
    pub hash: Hash,
    /// Cosine similarity: 1 is the same direction.
    pub relevance: f32,
}

/// Result of working through the queue once.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IndexStatistics {
    pub indexed_count: usize,
    pub removed_count: usize,
    pub failed_count: usize,
}

impl SearchEngine {
    /// Open the index, or create it and queue every listed spore.
    pub async fn open(config: &SearchConfig, storage: SharedStorage) -> Result<Self> {
        let embedding = &config.embedding;
        let is_new = !Path::new(&config.index_path).exists();
        let db = VectorDB::new(DbOptions {
            dimensions: embedding.dimensions,
            distance_metric: DistanceMetric::Cosine,
            storage_path: config.index_path.clone(),
            hnsw_config: None,
            quantization: None,
        })?;
        let model = json!({
            "provider": embedding.provider,
            "model": embedding.model,
            "dimensions": embedding.dimensions,
        })
        .to_string();
        if is_new {
            // The queue first: an index that names its model counts as complete.
            storage.queue_all_for_index().await?;
            db.save_config_value(MODEL_KEY, &model)?;
        } else if db.load_config_value(MODEL_KEY)?.as_deref() != Some(model.as_str()) {
            return Err(IndexMismatch.into());
        }
        // Vectors of a database that was replaced would crowd out current results.
        for hash in db.keys()? {
            if storage.listing_domains(&hash).await?.is_empty() {
                db.delete(&hash)?;
            }
        }
        Ok(Self {
            db,
            embedder: EmbedClient::new(embedding)?,
            storage,
        })
    }

    /// Discard the index and make it again. Vectors that fail stay queued.
    pub async fn rebuild(config: &SearchConfig, storage: SharedStorage) -> Result<IndexStatistics> {
        match std::fs::remove_file(&config.index_path) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                return Err(error).context("failed to remove the search index");
            }
            _ => {}
        }
        let engine = Self::open(config, storage).await?;
        engine.index_pending().await
    }

    /// Work through the queue as it is now.
    pub async fn index_pending(&self) -> Result<IndexStatistics> {
        let mut statistics = IndexStatistics::default();
        for pending in self.storage.pending_index(usize::MAX).await? {
            self.count(&pending, &mut statistics).await?;
        }
        Ok(statistics)
    }

    async fn count(&self, pending: &PendingIndex, statistics: &mut IndexStatistics) -> Result<()> {
        match self.index(&pending.hash).await {
            Ok(indexed) => {
                self.storage.finish_index(pending).await?;
                if indexed {
                    statistics.indexed_count += 1;
                } else {
                    statistics.removed_count += 1;
                }
            }
            Err(error) => {
                warn!(error = %error, hash = %pending.hash, "Failed to index a spore");
                statistics.failed_count += 1;
            }
        }
        Ok(())
    }

    /// Bring the vector of one spore in line with storage. Returns whether it has one:
    /// a spore keeps its vector as long as any domain lists it.
    async fn index(&self, hash: &str) -> Result<bool> {
        let domains = self.storage.listing_domains(hash).await?;
        let document = self.storage.document(DocumentKind::Spore, hash).await?;
        let (false, Some(document)) = (domains.is_empty(), document) else {
            self.db.delete(hash)?;
            return Ok(false);
        };
        let core: SporeCore = core_of(&document)?;
        let text = describe(&core);
        let vector = match self.db.get(hash)? {
            // Only the metadata can have changed.
            Some(entry) => entry.vector,
            None => self.embedder.embed(&text).await?,
        };
        self.db.delete(hash)?;
        self.db.insert(VectorEntry {
            id: Some(hash.to_owned()),
            vector,
            metadata: Some(metadata(&core, &domains)),
        })?;
        Ok(true)
    }

    /// Spores by relevance, up to [`SearchQuery::checked_fetch_count`] with the offset
    /// already skipped.
    pub async fn search(&self, query: &SearchQuery) -> Result<Vec<SearchHit>> {
        let wanted = query
            .checked_fetch_count()
            .context("the search page is out of range")?;
        let vector = self.embedder.embed(&query.text).await?;
        let by_time =
            query.updated_after_epoch_ms.is_some() || query.updated_before_epoch_ms.is_some();
        let filter = filter(query);
        let found = self.db.search(VectorQuery {
            vector,
            k: if by_time {
                wanted.max(MAX_CANDIDATES)
            } else {
                wanted
            },
            filter: (!filter.is_empty()).then_some(filter),
            ef_search: None,
        })?;
        found
            .into_iter()
            .filter(|hit| {
                let updated_at = hit
                    .metadata
                    .as_ref()
                    .and_then(|metadata| metadata.get("updated_at_epoch_ms"))
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                query
                    .updated_after_epoch_ms
                    .is_none_or(|after| updated_at >= after)
                    && query
                        .updated_before_epoch_ms
                        .is_none_or(|before| updated_at <= before)
            })
            .skip(query.offset)
            .take(query.limit + 1)
            .map(|hit| {
                Ok(SearchHit {
                    hash: Hash::parse(&hit.id)?,
                    relevance: 1.0 - hit.score,
                })
            })
            .collect()
    }

    /// Index queued spores until shutdown.
    pub async fn run_indexer(
        self: Arc<Self>,
        requested: Arc<Notify>,
        mut shutdown: tokio::sync::broadcast::Receiver<()>,
    ) {
        // Without a request, only entries that failed before are left.
        let mut retry = tokio::time::interval(Duration::from_secs(60));
        loop {
            tokio::select! {
                _ = retry.tick() => {}
                () = requested.notified() => {}
                _ = shutdown.recv() => return,
            }
            tokio::select! {
                () = self.drain() => {}
                _ = shutdown.recv() => return,
            }
        }
    }

    /// Index until the queue is empty or a whole batch fails.
    async fn drain(&self) {
        loop {
            let mut statistics = IndexStatistics::default();
            let batch = async {
                for pending in self.storage.pending_index(BATCH).await? {
                    self.count(&pending, &mut statistics).await?;
                }
                anyhow::Ok(())
            };
            if let Err(error) = batch.await {
                warn!(error = %error, "Failed to read the index queue");
                return;
            }
            let IndexStatistics {
                indexed_count,
                removed_count,
                failed_count,
            } = statistics;
            if indexed_count + removed_count > 0 {
                info!(
                    indexed_count,
                    removed_count, failed_count, "Search index updated"
                );
            }
            if failed_count > 0 || indexed_count + removed_count == 0 {
                return;
            }
        }
    }
}

/// The text that is embedded. Prefixes tell the model what each part is.
fn describe(core: &SporeCore) -> String {
    let mut parts = vec![
        format!("Name: {}.", core.name),
        format!("Synopsis: {}.", core.synopsis.trim_end_matches('.')),
        format!("Domain: {}.", core.domain),
    ];
    if let Some(license) = &core.license {
        parts.push(format!("License: {license}."));
    }
    let extra = |name: &str| -> Vec<&str> {
        core.extra
            .get(name)
            .and_then(Value::as_array)
            .map(|values| values.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default()
    };
    let owned = |values: &'_ [String]| values.join(". ");
    for (label, text) in [
        ("Keywords", extra("keywords").join(". ")),
        ("Intent", owned(&core.intent)),
        ("Mutations", owned(&core.mutations)),
    ] {
        if !text.is_empty() {
            parts.push(format!("{label}: {text}."));
        }
    }
    parts.join(" ")
}

fn domain_key(domain: &str) -> String {
    format!("domain:{domain}")
}

fn bond_key(relation: &BondRelation, target: &Hash) -> String {
    format!("bond:{target}:{relation}")
}

/// The index filters by equal values, so what a spore has several of becomes keys.
fn metadata(core: &SporeCore, domains: &[String]) -> HashMap<String, Value> {
    let mut metadata = HashMap::from([(
        "updated_at_epoch_ms".to_owned(),
        json!(core.updated_at_epoch_ms),
    )]);
    if let Some(license) = &core.license {
        metadata.insert("license".to_owned(), json!(license));
    }
    for domain in domains {
        metadata.insert(domain_key(domain), Value::Bool(true));
    }
    for bond in &core.bonds {
        if let Some(target) = bond.uri.hash() {
            metadata.insert(bond_key(&bond.relation, target), Value::Bool(true));
        }
    }
    metadata
}

fn filter(query: &SearchQuery) -> HashMap<String, Value> {
    let mut filter = HashMap::new();
    if let Some(domain) = &query.domain {
        filter.insert(domain_key(domain), Value::Bool(true));
    }
    if let Some(license) = &query.license {
        filter.insert("license".to_owned(), json!(license));
    }
    for (relation, target) in &query.bonds {
        filter.insert(bond_key(relation, target), Value::Bool(true));
    }
    filter
}

#[cfg(test)]
mod tests {
    use super::SearchQuery;

    #[test]
    fn the_page_probe_rejects_overflow_at_both_additions() {
        let mut query = SearchQuery {
            limit: 20,
            offset: 5,
            ..SearchQuery::default()
        };
        assert_eq!(query.checked_fetch_count(), Some(26));
        query.offset = usize::MAX - query.limit - 1;
        assert_eq!(query.checked_fetch_count(), Some(usize::MAX));
        query.offset += 1;
        assert_eq!(query.checked_fetch_count(), None);
        query.offset = usize::MAX;
        assert_eq!(query.checked_fetch_count(), None);
    }
}
