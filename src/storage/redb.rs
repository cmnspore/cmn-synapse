//! Embedded storage in one redb file.

use super::{
    Counts, DocumentKind, DomainRecord, EffectiveTaste, NewDocument, PendingIndex, SCHEMA_VERSION,
    Storage, replaces,
};
use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use redb::{
    Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition, TableHandle,
    WriteTransaction,
};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use substrate::{BondDirection, Verdict};

type Pair = (&'static str, &'static str);
type Triple = (&'static str, &'static str, &'static str);

const META: TableDefinition<&str, u32> = TableDefinition::new("meta");
/// Domain → record as JSON.
const DOMAINS: TableDefinition<&str, &str> = TableDefinition::new("domains");
/// Domain → time at which its synchronization is due.
const SYNCS: TableDefinition<&str, u64> = TableDefinition::new("syncs");
/// (kind, hash, host) → (author, document).
const DOCUMENTS: TableDefinition<Triple, Pair> = TableDefinition::new("documents");
/// (from, relation, to), and the same edges by target: (to, relation, from).
const BONDS_OUT: TableDefinition<Triple, ()> = TableDefinition::new("bonds_out");
const BONDS_IN: TableDefinition<Triple, ()> = TableDefinition::new("bonds_in");
/// (domain, spore), and the same by spore: (spore, domain).
const LISTED: TableDefinition<Pair, ()> = TableDefinition::new("listed");
const LISTED_BY: TableDefinition<Pair, ()> = TableDefinition::new("listed_by");
/// (target, taster) → (report hash, verdict, time).
const TASTES: TableDefinition<Pair, (&str, &str, u64)> = TableDefinition::new("tastes");
/// Spore → generation.
const INDEX_QUEUE: TableDefinition<&str, u64> = TableDefinition::new("index_queue");
const SETTINGS: TableDefinition<&str, &str> = TableDefinition::new("settings");
/// Position → (event ID, event), and event ID → position.
const NOSTR_EVENTS: TableDefinition<u64, Pair> = TableDefinition::new("nostr_events");
const NOSTR_IDS: TableDefinition<&str, u64> = TableDefinition::new("nostr_ids");

#[derive(Clone)]
pub struct RedbStorage {
    db: Arc<Database>,
}

impl RedbStorage {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let db = Database::create(path)?;
        let transaction = db.begin_write()?;
        let empty = transaction.list_tables()?.next().is_none();
        let versioned = transaction
            .list_tables()?
            .any(|table| table.name() == META.name());
        {
            ensure!(
                empty || versioned,
                "the database was made by an earlier release; start with a new file"
            );
            let mut meta = transaction.open_table(META)?;
            let found = meta.get("schema_version")?.map(|version| version.value());
            match found {
                Some(version) => ensure!(
                    version == SCHEMA_VERSION,
                    "database schema {version} is not supported, only {SCHEMA_VERSION}; start with a new file"
                ),
                None => {
                    ensure!(empty, "the database has no schema version");
                    meta.insert("schema_version", SCHEMA_VERSION)?;
                }
            }
            transaction.open_table(DOMAINS)?;
            transaction.open_table(SYNCS)?;
            transaction.open_table(DOCUMENTS)?;
            transaction.open_table(BONDS_OUT)?;
            transaction.open_table(BONDS_IN)?;
            transaction.open_table(LISTED)?;
            transaction.open_table(LISTED_BY)?;
            transaction.open_table(TASTES)?;
            transaction.open_table(INDEX_QUEUE)?;
            transaction.open_table(SETTINGS)?;
            transaction.open_table(NOSTR_EVENTS)?;
            transaction.open_table(NOSTR_IDS)?;
        }
        transaction.commit()?;
        Ok(Self { db: Arc::new(db) })
    }

    fn write(&self, change: impl FnOnce(&WriteTransaction) -> Result<()>) -> Result<()> {
        let transaction = self.db.begin_write()?;
        change(&transaction)?;
        transaction.commit()?;
        Ok(())
    }

    /// Seconds of all keys that start with `first`.
    fn paired(&self, table: TableDefinition<Pair, ()>, first: &str) -> Result<Vec<String>> {
        let table = self.db.begin_read()?.open_table(table)?;
        let mut found = Vec::new();
        for entry in table.range((first, "")..)? {
            let (key, _) = entry?;
            let (start, second) = key.value();
            if start != first {
                break;
            }
            found.push(second.to_owned());
        }
        Ok(found)
    }
}

fn put_record(transaction: &WriteTransaction, record: &DomainRecord) -> Result<()> {
    transaction.open_table(DOMAINS)?.insert(
        record.domain.as_str(),
        serde_json::to_string(record)?.as_str(),
    )?;
    let mut syncs = transaction.open_table(SYNCS)?;
    match record.sync_at_epoch_ms {
        Some(time) => syncs.insert(record.domain.as_str(), time)?,
        None => syncs.remove(record.domain.as_str())?,
    };
    Ok(())
}

fn queue_for_index(transaction: &WriteTransaction, hash: &str) -> Result<()> {
    // Entries are deleted when done, so the generation has to come from elsewhere.
    let mut meta = transaction.open_table(META)?;
    let next = meta
        .get("index_generation")?
        .map_or(0, |value| value.value())
        .wrapping_add(1);
    meta.insert("index_generation", next)?;
    transaction
        .open_table(INDEX_QUEUE)?
        .insert(hash, u64::from(next))?;
    Ok(())
}

fn set_listed(
    transaction: &WriteTransaction,
    domain: &str,
    hash: &str,
    listed: bool,
) -> Result<()> {
    let mut by_domain = transaction.open_table(LISTED)?;
    let mut by_spore = transaction.open_table(LISTED_BY)?;
    if listed {
        by_domain.insert((domain, hash), ())?;
        by_spore.insert((hash, domain), ())?;
    } else {
        by_domain.remove((domain, hash))?;
        by_spore.remove((hash, domain))?;
    }
    drop((by_domain, by_spore));
    queue_for_index(transaction, hash)
}

#[async_trait]
impl Storage for RedbStorage {
    async fn domain(&self, domain: &str) -> Result<Option<DomainRecord>> {
        let table = self.db.begin_read()?.open_table(DOMAINS)?;
        let record = table.get(domain)?;
        Ok(record
            .map(|record| serde_json::from_str(record.value()))
            .transpose()?)
    }

    async fn put_domain(&self, record: &DomainRecord) -> Result<()> {
        self.write(|transaction| put_record(transaction, record))
    }

    async fn domains(&self) -> Result<Vec<DomainRecord>> {
        let table = self.db.begin_read()?.open_table(DOMAINS)?;
        table
            .iter()?
            .map(|entry| Ok(serde_json::from_str(entry?.1.value())?))
            .collect()
    }

    async fn domains_due(&self, now_epoch_ms: u64) -> Result<Vec<String>> {
        let table = self.db.begin_read()?.open_table(SYNCS)?;
        let mut due = Vec::new();
        for entry in table.iter()? {
            let (domain, time) = entry?;
            if time.value() <= now_epoch_ms {
                due.push(domain.value().to_owned());
            }
        }
        Ok(due)
    }

    async fn put_document(&self, document: &NewDocument<'_>) -> Result<()> {
        self.write(|transaction| {
            transaction.open_table(DOCUMENTS)?.insert(
                (document.kind.as_str(), document.hash, document.host),
                (document.author, document.text),
            )?;
            let mut out = transaction.open_table(BONDS_OUT)?;
            let mut inbound = transaction.open_table(BONDS_IN)?;
            for (relation, to) in document.bonds {
                out.insert((document.hash, relation.as_str(), to.as_str()), ())?;
                inbound.insert((to.as_str(), relation.as_str(), document.hash), ())?;
            }
            if let Some(taste) = &document.taste {
                let mut tastes = transaction.open_table(TASTES)?;
                let key = (taste.target.as_str(), taste.taster.as_str());
                let wins = {
                    let counted = tastes.get(key)?;
                    let counted = counted
                        .as_ref()
                        .map(|row| {
                            let (hash, verdict, tasted_at_epoch_ms) = row.value();
                            anyhow::Ok((
                                Verdict {
                                    verdict: verdict.parse()?,
                                    tasted_at_epoch_ms,
                                },
                                hash,
                            ))
                        })
                        .transpose()?;
                    replaces((taste.verdict, document.hash), counted)
                };
                if wins {
                    tastes.insert(
                        key,
                        (
                            document.hash,
                            taste.verdict.verdict.as_str(),
                            taste.verdict.tasted_at_epoch_ms,
                        ),
                    )?;
                }
            }
            Ok(())
        })
    }

    async fn document(&self, kind: DocumentKind, hash: &str) -> Result<Option<String>> {
        let table = self.db.begin_read()?.open_table(DOCUMENTS)?;
        let mut first = None;
        for entry in table.range((kind.as_str(), hash, "")..)? {
            let (key, value) = entry?;
            let (found_kind, found_hash, host) = key.value();
            if (found_kind, found_hash) != (kind.as_str(), hash) {
                break;
            }
            let (author, text) = value.value();
            if host == author {
                return Ok(Some(text.to_owned()));
            }
            first.get_or_insert_with(|| text.to_owned());
        }
        Ok(first)
    }

    async fn document_at(
        &self,
        kind: DocumentKind,
        hash: &str,
        host: &str,
    ) -> Result<Option<String>> {
        let table = self.db.begin_read()?.open_table(DOCUMENTS)?;
        let document = table.get((kind.as_str(), hash, host))?;
        Ok(document.map(|document| document.value().1.to_owned()))
    }

    async fn hosts(&self, kind: DocumentKind, hash: &str) -> Result<Vec<String>> {
        let table = self.db.begin_read()?.open_table(DOCUMENTS)?;
        let mut hosts = Vec::new();
        for entry in table.range((kind.as_str(), hash, "")..)? {
            let (key, _) = entry?;
            let (found_kind, found_hash, host) = key.value();
            if (found_kind, found_hash) != (kind.as_str(), hash) {
                break;
            }
            hosts.push(host.to_owned());
        }
        Ok(hosts)
    }

    async fn bonds(&self, hash: &str, direction: BondDirection) -> Result<Vec<(String, String)>> {
        let table = self.db.begin_read()?.open_table(match direction {
            BondDirection::Outbound => BONDS_OUT,
            BondDirection::Inbound => BONDS_IN,
        })?;
        let mut bonds = Vec::new();
        for entry in table.range((hash, "", "")..)? {
            let (key, _) = entry?;
            let (start, relation, end) = key.value();
            if start != hash {
                break;
            }
            bonds.push((relation.to_owned(), end.to_owned()));
        }
        Ok(bonds)
    }

    async fn apply_mycelium(&self, record: &DomainRecord, spores: &[String]) -> Result<()> {
        let listed: BTreeSet<String> = spores.iter().cloned().collect();
        self.write(|transaction| {
            put_record(transaction, record)?;
            let mut before = BTreeSet::new();
            for entry in transaction
                .open_table(LISTED)?
                .range((record.domain.as_str(), "")..)?
            {
                let (key, _) = entry?;
                let (domain, hash) = key.value();
                if domain != record.domain {
                    break;
                }
                before.insert(hash.to_owned());
            }
            for hash in listed.symmetric_difference(&before) {
                set_listed(transaction, &record.domain, hash, listed.contains(hash))?;
            }
            Ok(())
        })
    }

    async fn list_spore(&self, domain: &str, hash: &str) -> Result<()> {
        self.write(|transaction| set_listed(transaction, domain, hash, true))
    }

    async fn listed_spores(&self, domain: &str) -> Result<Vec<String>> {
        self.paired(LISTED, domain)
    }

    async fn listing_domains(&self, hash: &str) -> Result<Vec<String>> {
        self.paired(LISTED_BY, hash)
    }

    async fn effective_tastes(&self, target: &str) -> Result<Vec<EffectiveTaste>> {
        let table = self.db.begin_read()?.open_table(TASTES)?;
        let mut tastes = Vec::new();
        for entry in table.range((target, "")..)? {
            let (key, value) = entry?;
            let (found, taster) = key.value();
            if found != target {
                break;
            }
            let (hash, verdict, tasted_at_epoch_ms) = value.value();
            tastes.push(EffectiveTaste {
                hash: hash.to_owned(),
                taster: taster.to_owned(),
                verdict: verdict.parse()?,
                tasted_at_epoch_ms,
            });
        }
        tastes
            .sort_by(|a, b| (b.tasted_at_epoch_ms, &a.hash).cmp(&(a.tasted_at_epoch_ms, &b.hash)));
        Ok(tastes)
    }

    async fn queue_all_for_index(&self) -> Result<()> {
        self.write(|transaction| {
            let mut hashes = BTreeSet::new();
            for entry in transaction.open_table(LISTED_BY)?.iter()? {
                hashes.insert(entry?.0.value().0.to_owned());
            }
            hashes
                .iter()
                .try_for_each(|hash| queue_for_index(transaction, hash))
        })
    }

    async fn pending_index(&self, limit: usize) -> Result<Vec<PendingIndex>> {
        let table = self.db.begin_read()?.open_table(INDEX_QUEUE)?;
        let mut pending = table
            .iter()?
            .map(|entry| {
                let (hash, generation) = entry?;
                Ok(PendingIndex {
                    hash: hash.value().to_owned(),
                    generation: generation.value(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        pending.sort_by_key(|entry| entry.generation);
        pending.truncate(limit);
        Ok(pending)
    }

    async fn finish_index(&self, pending: &PendingIndex) -> Result<()> {
        self.write(|transaction| {
            let mut queue = transaction.open_table(INDEX_QUEUE)?;
            let current = queue
                .get(pending.hash.as_str())?
                .is_some_and(|generation| generation.value() == pending.generation);
            if current {
                queue.remove(pending.hash.as_str())?;
            }
            Ok(())
        })
    }

    async fn counts(&self) -> Result<Counts> {
        let transaction = self.db.begin_read()?;
        let mut counts = Counts {
            domains: transaction.open_table(DOMAINS)?.len()?,
            pending_syncs: transaction.open_table(SYNCS)?.len()?,
            pending_index: transaction.open_table(INDEX_QUEUE)?.len()?,
            ..Counts::default()
        };
        let mut previous = (String::new(), String::new());
        for entry in transaction.open_table(DOCUMENTS)?.iter()? {
            let (key, _) = entry?;
            let (kind, hash, _) = key.value();
            if (kind, hash) == (previous.0.as_str(), previous.1.as_str()) {
                continue;
            }
            previous = (kind.to_owned(), hash.to_owned());
            *match kind {
                "spore" => &mut counts.spores,
                "mycelium" => &mut counts.mycelia,
                _ => &mut counts.tastes,
            } += 1;
        }
        Ok(counts)
    }

    async fn setting(&self, key: &str) -> Result<Option<String>> {
        let table = self.db.begin_read()?.open_table(SETTINGS)?;
        Ok(table.get(key)?.map(|value| value.value().to_owned()))
    }

    async fn put_setting(&self, key: &str, value: &str) -> Result<()> {
        self.write(|transaction| {
            transaction.open_table(SETTINGS)?.insert(key, value)?;
            Ok(())
        })
    }

    async fn nostr_events(&self) -> Result<Vec<(String, String)>> {
        let table = self.db.begin_read()?.open_table(NOSTR_EVENTS)?;
        table
            .iter()?
            .map(|entry| {
                let (_, value) = entry?;
                let (id, event) = value.value();
                Ok((id.to_owned(), event.to_owned()))
            })
            .collect()
    }

    async fn change_nostr_events(
        &self,
        add: Option<(&str, &str)>,
        remove: &[String],
    ) -> Result<()> {
        self.write(|transaction| {
            let mut events = transaction.open_table(NOSTR_EVENTS)?;
            let mut ids = transaction.open_table(NOSTR_IDS)?;
            for id in remove {
                let position = ids.remove(id.as_str())?.map(|position| position.value());
                if let Some(position) = position {
                    events.remove(position)?;
                }
            }
            if let Some((id, event)) = add
                && ids.get(id)?.is_none()
            {
                let position = events
                    .last()?
                    .map_or(Some(0), |(last, _)| last.value().checked_add(1))
                    .context("relay history is full")?;
                events.insert(position, (id, event))?;
                ids.insert(id, position)?;
            }
            Ok(())
        })
    }
}
