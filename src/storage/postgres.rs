//! Storage in PostgreSQL. The tables need a schema of their own.

use super::{
    Counts, CurrentMycelium, DocumentKind, DomainRecord, EffectiveTaste, NewDocument, PendingIndex,
    SCHEMA_VERSION, Storage, replaces,
};
use anyhow::{Result, ensure};
use async_trait::async_trait;
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::{FromRow, PgConnection};
use std::collections::BTreeSet;
use substrate::{BondDirection, Verdict};

const TABLES: &str = "
CREATE TABLE synapse_meta (schema_version INTEGER NOT NULL);
CREATE TABLE domains (
    domain TEXT PRIMARY KEY,
    cmn TEXT,
    pin TEXT,
    checked_at_epoch_ms BIGINT NOT NULL,
    mycelium_hash TEXT,
    mycelium_updated_at_epoch_ms BIGINT,
    applied_serial BIGINT NOT NULL,
    sync_at_epoch_ms BIGINT,
    sync_failures BIGINT NOT NULL,
    sync_error TEXT
);
CREATE INDEX domains_sync ON domains (sync_at_epoch_ms) WHERE sync_at_epoch_ms IS NOT NULL;
CREATE TABLE documents (
    kind TEXT NOT NULL,
    hash TEXT NOT NULL,
    host TEXT NOT NULL,
    author TEXT NOT NULL,
    data TEXT NOT NULL,
    PRIMARY KEY (kind, hash, host)
);
CREATE TABLE bonds (
    from_hash TEXT NOT NULL,
    relation TEXT NOT NULL,
    to_hash TEXT NOT NULL,
    PRIMARY KEY (from_hash, relation, to_hash)
);
CREATE INDEX bonds_inbound ON bonds (to_hash, relation, from_hash);
CREATE TABLE listed_spores (
    domain TEXT NOT NULL,
    hash TEXT NOT NULL,
    PRIMARY KEY (domain, hash)
);
CREATE INDEX listed_spores_hash ON listed_spores (hash);
CREATE TABLE effective_tastes (
    target TEXT NOT NULL,
    taster TEXT NOT NULL,
    hash TEXT NOT NULL,
    verdict TEXT NOT NULL,
    tasted_at_epoch_ms BIGINT NOT NULL,
    PRIMARY KEY (target, taster)
);
CREATE SEQUENCE index_generation;
CREATE TABLE index_queue (hash TEXT PRIMARY KEY, generation BIGINT NOT NULL);
CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE nostr_events (
    position BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    id TEXT NOT NULL UNIQUE,
    event TEXT NOT NULL
);
";

const QUEUE_FOR_INDEX: &str = "INSERT INTO index_queue
    SELECT hash, nextval('index_generation') FROM unnest($1::TEXT[]) AS hash
    ON CONFLICT (hash) DO UPDATE SET generation = EXCLUDED.generation";

/// Any value; the lock only has to be the same for all nodes that start.
const SCHEMA_LOCK: i64 = 0x0063_6d6e_7379_6e61;

#[derive(Clone)]
pub struct PostgresStorage {
    pool: PgPool,
}

#[derive(FromRow)]
struct DomainRow {
    domain: String,
    cmn: Option<String>,
    pin: Option<String>,
    checked_at_epoch_ms: i64,
    mycelium_hash: Option<String>,
    mycelium_updated_at_epoch_ms: Option<i64>,
    applied_serial: i64,
    sync_at_epoch_ms: Option<i64>,
    sync_failures: i64,
    sync_error: Option<String>,
}

impl TryFrom<DomainRow> for DomainRecord {
    type Error = anyhow::Error;

    fn try_from(row: DomainRow) -> Result<Self> {
        let mycelium = match (row.mycelium_hash, row.mycelium_updated_at_epoch_ms) {
            (Some(hash), Some(updated_at)) => Some(CurrentMycelium {
                hash,
                updated_at_epoch_ms: updated_at.try_into()?,
            }),
            _ => None,
        };
        Ok(Self {
            domain: row.domain,
            cmn: row.cmn,
            pin: row.pin.as_deref().map(serde_json::from_str).transpose()?,
            checked_at_epoch_ms: row.checked_at_epoch_ms.try_into()?,
            mycelium,
            applied_serial: row.applied_serial.try_into()?,
            sync_at_epoch_ms: row.sync_at_epoch_ms.map(TryInto::try_into).transpose()?,
            sync_failures: row.sync_failures.try_into()?,
            sync_error: row.sync_error,
        })
    }
}

impl PostgresStorage {
    pub async fn connect(database_url: &str) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(10)
            .connect(database_url)
            .await?;
        let mut transaction = pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock($1)")
            .bind(SCHEMA_LOCK)
            .execute(&mut *transaction)
            .await?;
        let tables: Vec<String> = sqlx::query_scalar(
            "SELECT tablename::TEXT FROM pg_tables WHERE schemaname = current_schema()",
        )
        .fetch_all(&mut *transaction)
        .await?;
        if tables.iter().any(|table| table == "synapse_meta") {
            let version: i32 = sqlx::query_scalar("SELECT schema_version FROM synapse_meta")
                .fetch_one(&mut *transaction)
                .await?;
            ensure!(
                u32::try_from(version) == Ok(SCHEMA_VERSION),
                "database schema {version} is not supported, only {SCHEMA_VERSION}; start with an empty schema"
            );
        } else {
            ensure!(
                tables.is_empty(),
                "the database schema holds tables of something else; start with an empty schema"
            );
            sqlx::raw_sql(TABLES).execute(&mut *transaction).await?;
            sqlx::query("INSERT INTO synapse_meta VALUES ($1)")
                .bind(i32::try_from(SCHEMA_VERSION)?)
                .execute(&mut *transaction)
                .await?;
        }
        transaction.commit().await?;
        Ok(Self { pool })
    }
}

async fn put_record(connection: &mut PgConnection, record: &DomainRecord) -> Result<()> {
    let pin = record.pin.as_ref().map(serde_json::to_string).transpose()?;
    let mycelium = record.mycelium.as_ref();
    let updated_at = mycelium
        .map(|mycelium| i64::try_from(mycelium.updated_at_epoch_ms))
        .transpose()?;
    let sync_at = record.sync_at_epoch_ms.map(i64::try_from).transpose()?;
    sqlx::query(
        "INSERT INTO domains VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
         ON CONFLICT (domain) DO UPDATE SET
            cmn = EXCLUDED.cmn,
            pin = EXCLUDED.pin,
            checked_at_epoch_ms = EXCLUDED.checked_at_epoch_ms,
            mycelium_hash = EXCLUDED.mycelium_hash,
            mycelium_updated_at_epoch_ms = EXCLUDED.mycelium_updated_at_epoch_ms,
            applied_serial = EXCLUDED.applied_serial,
            sync_at_epoch_ms = EXCLUDED.sync_at_epoch_ms,
            sync_failures = EXCLUDED.sync_failures,
            sync_error = EXCLUDED.sync_error",
    )
    .bind(&record.domain)
    .bind(&record.cmn)
    .bind(pin)
    .bind(i64::try_from(record.checked_at_epoch_ms)?)
    .bind(mycelium.map(|mycelium| &mycelium.hash))
    .bind(updated_at)
    .bind(i64::try_from(record.applied_serial)?)
    .bind(sync_at)
    .bind(i64::from(record.sync_failures))
    .bind(&record.sync_error)
    .execute(connection)
    .await?;
    Ok(())
}

async fn put_taste(connection: &mut PgConnection, document: &NewDocument<'_>) -> Result<()> {
    let Some(taste) = &document.taste else {
        return Ok(());
    };
    // A row lock needs a row, so the first two reports need a lock on the key.
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1 || ' ' || $2, 0))")
        .bind(&taste.target)
        .bind(&taste.taster)
        .execute(&mut *connection)
        .await?;
    let counted: Option<(String, String, i64)> = sqlx::query_as(
        "SELECT hash, verdict, tasted_at_epoch_ms FROM effective_tastes
         WHERE target = $1 AND taster = $2",
    )
    .bind(&taste.target)
    .bind(&taste.taster)
    .fetch_optional(&mut *connection)
    .await?;
    let counted = counted
        .map(|(hash, verdict, tasted_at)| {
            let verdict = Verdict {
                verdict: verdict.parse()?,
                tasted_at_epoch_ms: tasted_at.try_into()?,
            };
            anyhow::Ok((verdict, hash))
        })
        .transpose()?;
    let counted = counted
        .as_ref()
        .map(|(verdict, hash)| (*verdict, hash.as_str()));
    if replaces((taste.verdict, document.hash), counted) {
        sqlx::query(
            "INSERT INTO effective_tastes VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (target, taster) DO UPDATE SET
                hash = EXCLUDED.hash,
                verdict = EXCLUDED.verdict,
                tasted_at_epoch_ms = EXCLUDED.tasted_at_epoch_ms",
        )
        .bind(&taste.target)
        .bind(&taste.taster)
        .bind(document.hash)
        .bind(taste.verdict.verdict.as_str())
        .bind(i64::try_from(taste.verdict.tasted_at_epoch_ms)?)
        .execute(connection)
        .await?;
    }
    Ok(())
}

#[async_trait]
impl Storage for PostgresStorage {
    async fn domain(&self, domain: &str) -> Result<Option<DomainRecord>> {
        sqlx::query_as::<_, DomainRow>("SELECT * FROM domains WHERE domain = $1")
            .bind(domain)
            .fetch_optional(&self.pool)
            .await?
            .map(TryInto::try_into)
            .transpose()
    }

    async fn put_domain(&self, record: &DomainRecord) -> Result<()> {
        put_record(&mut *self.pool.acquire().await?, record).await
    }

    async fn domains(&self) -> Result<Vec<DomainRecord>> {
        sqlx::query_as::<_, DomainRow>("SELECT * FROM domains ORDER BY domain COLLATE \"C\"")
            .fetch_all(&self.pool)
            .await?
            .into_iter()
            .map(TryInto::try_into)
            .collect()
    }

    async fn domains_due(&self, now_epoch_ms: u64) -> Result<Vec<String>> {
        Ok(
            sqlx::query_scalar("SELECT domain FROM domains WHERE sync_at_epoch_ms <= $1")
                .bind(i64::try_from(now_epoch_ms)?)
                .fetch_all(&self.pool)
                .await?,
        )
    }

    async fn put_document(&self, document: &NewDocument<'_>) -> Result<()> {
        let mut transaction = self.pool.begin().await?;
        sqlx::query(
            "INSERT INTO documents VALUES ($1, $2, $3, $4, $5)
             ON CONFLICT (kind, hash, host) DO UPDATE SET data = EXCLUDED.data",
        )
        .bind(document.kind.as_str())
        .bind(document.hash)
        .bind(document.host)
        .bind(document.author)
        .bind(document.text)
        .execute(&mut *transaction)
        .await?;
        let (relations, targets): (Vec<&str>, Vec<&str>) = document
            .bonds
            .iter()
            .map(|(relation, to)| (relation.as_str(), to.as_str()))
            .unzip();
        sqlx::query(
            "INSERT INTO bonds SELECT $1, relation, target
             FROM unnest($2::TEXT[], $3::TEXT[]) AS bond (relation, target)
             ON CONFLICT DO NOTHING",
        )
        .bind(document.hash)
        .bind(relations)
        .bind(targets)
        .execute(&mut *transaction)
        .await?;
        put_taste(&mut transaction, document).await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn document(&self, kind: DocumentKind, hash: &str) -> Result<Option<String>> {
        Ok(sqlx::query_scalar(
            "SELECT data FROM documents WHERE kind = $1 AND hash = $2
             ORDER BY host <> author, host COLLATE \"C\" LIMIT 1",
        )
        .bind(kind.as_str())
        .bind(hash)
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn document_at(
        &self,
        kind: DocumentKind,
        hash: &str,
        host: &str,
    ) -> Result<Option<String>> {
        Ok(sqlx::query_scalar(
            "SELECT data FROM documents WHERE kind = $1 AND hash = $2 AND host = $3",
        )
        .bind(kind.as_str())
        .bind(hash)
        .bind(host)
        .fetch_optional(&self.pool)
        .await?)
    }

    async fn hosts(&self, kind: DocumentKind, hash: &str) -> Result<Vec<String>> {
        Ok(sqlx::query_scalar(
            "SELECT host FROM documents WHERE kind = $1 AND hash = $2 ORDER BY host COLLATE \"C\"",
        )
        .bind(kind.as_str())
        .bind(hash)
        .fetch_all(&self.pool)
        .await?)
    }

    async fn bonds(&self, hash: &str, direction: BondDirection) -> Result<Vec<(String, String)>> {
        let query = match direction {
            BondDirection::Outbound => {
                "SELECT relation, to_hash FROM bonds WHERE from_hash = $1
                 ORDER BY relation COLLATE \"C\", to_hash COLLATE \"C\""
            }
            BondDirection::Inbound => {
                "SELECT relation, from_hash FROM bonds WHERE to_hash = $1
                 ORDER BY relation COLLATE \"C\", from_hash COLLATE \"C\""
            }
        };
        Ok(sqlx::query_as(query)
            .bind(hash)
            .fetch_all(&self.pool)
            .await?)
    }

    async fn apply_mycelium(&self, record: &DomainRecord, spores: &[String]) -> Result<()> {
        let listed: BTreeSet<String> = spores.iter().cloned().collect();
        let mut transaction = self.pool.begin().await?;
        put_record(&mut transaction, record).await?;
        let before: Vec<String> =
            sqlx::query_scalar("DELETE FROM listed_spores WHERE domain = $1 RETURNING hash")
                .bind(&record.domain)
                .fetch_all(&mut *transaction)
                .await?;
        let before: BTreeSet<String> = before.into_iter().collect();
        sqlx::query("INSERT INTO listed_spores SELECT $1, hash FROM unnest($2::TEXT[]) AS hash")
            .bind(&record.domain)
            .bind(listed.iter().collect::<Vec<_>>())
            .execute(&mut *transaction)
            .await?;
        sqlx::query(QUEUE_FOR_INDEX)
            .bind(listed.symmetric_difference(&before).collect::<Vec<_>>())
            .execute(&mut *transaction)
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn list_spore(&self, domain: &str, hash: &str) -> Result<()> {
        let mut transaction = self.pool.begin().await?;
        sqlx::query("INSERT INTO listed_spores VALUES ($1, $2) ON CONFLICT DO NOTHING")
            .bind(domain)
            .bind(hash)
            .execute(&mut *transaction)
            .await?;
        sqlx::query(QUEUE_FOR_INDEX)
            .bind(vec![hash])
            .execute(&mut *transaction)
            .await?;
        transaction.commit().await?;
        Ok(())
    }

    async fn listed_spores(&self, domain: &str) -> Result<Vec<String>> {
        Ok(sqlx::query_scalar(
            "SELECT hash FROM listed_spores WHERE domain = $1 ORDER BY hash COLLATE \"C\"",
        )
        .bind(domain)
        .fetch_all(&self.pool)
        .await?)
    }

    async fn listing_domains(&self, hash: &str) -> Result<Vec<String>> {
        Ok(sqlx::query_scalar(
            "SELECT domain FROM listed_spores WHERE hash = $1 ORDER BY domain COLLATE \"C\"",
        )
        .bind(hash)
        .fetch_all(&self.pool)
        .await?)
    }

    async fn effective_tastes(&self, target: &str) -> Result<Vec<EffectiveTaste>> {
        let rows: Vec<(String, String, String, i64)> = sqlx::query_as(
            "SELECT hash, taster, verdict, tasted_at_epoch_ms FROM effective_tastes
             WHERE target = $1 ORDER BY tasted_at_epoch_ms DESC, hash COLLATE \"C\"",
        )
        .bind(target)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|(hash, taster, verdict, tasted_at)| {
                Ok(EffectiveTaste {
                    hash,
                    taster,
                    verdict: verdict.parse()?,
                    tasted_at_epoch_ms: tasted_at.try_into()?,
                })
            })
            .collect()
    }

    async fn queue_all_for_index(&self) -> Result<()> {
        sqlx::query(
            "INSERT INTO index_queue
             SELECT hash, nextval('index_generation')
             FROM (SELECT DISTINCT hash FROM listed_spores) AS listed
             ON CONFLICT (hash) DO UPDATE SET generation = EXCLUDED.generation",
        )
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn pending_index(&self, limit: usize) -> Result<Vec<PendingIndex>> {
        let rows: Vec<(String, i64)> =
            sqlx::query_as("SELECT hash, generation FROM index_queue ORDER BY generation LIMIT $1")
                .bind(i64::try_from(limit).unwrap_or(i64::MAX))
                .fetch_all(&self.pool)
                .await?;
        rows.into_iter()
            .map(|(hash, generation)| {
                Ok(PendingIndex {
                    hash,
                    generation: generation.try_into()?,
                })
            })
            .collect()
    }

    async fn finish_index(&self, pending: &PendingIndex) -> Result<()> {
        sqlx::query("DELETE FROM index_queue WHERE hash = $1 AND generation = $2")
            .bind(&pending.hash)
            .bind(i64::try_from(pending.generation)?)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn counts(&self) -> Result<Counts> {
        let row: (i64, i64, i64, i64, i64, i64) = sqlx::query_as(
            "SELECT
                (SELECT COUNT(*) FROM domains),
                (SELECT COUNT(DISTINCT hash) FROM documents WHERE kind = 'spore'),
                (SELECT COUNT(DISTINCT hash) FROM documents WHERE kind = 'mycelium'),
                (SELECT COUNT(DISTINCT hash) FROM documents WHERE kind = 'taste'),
                (SELECT COUNT(*) FROM domains WHERE sync_at_epoch_ms IS NOT NULL),
                (SELECT COUNT(*) FROM index_queue)",
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(Counts {
            domains: row.0.try_into()?,
            spores: row.1.try_into()?,
            mycelia: row.2.try_into()?,
            tastes: row.3.try_into()?,
            pending_syncs: row.4.try_into()?,
            pending_index: row.5.try_into()?,
        })
    }

    async fn setting(&self, key: &str) -> Result<Option<String>> {
        Ok(
            sqlx::query_scalar("SELECT value FROM settings WHERE key = $1")
                .bind(key)
                .fetch_optional(&self.pool)
                .await?,
        )
    }

    async fn put_setting(&self, key: &str, value: &str) -> Result<()> {
        sqlx::query(
            "INSERT INTO settings VALUES ($1, $2)
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
        )
        .bind(key)
        .bind(value)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    async fn nostr_events(&self) -> Result<Vec<(String, String)>> {
        Ok(
            sqlx::query_as("SELECT id, event FROM nostr_events ORDER BY position")
                .fetch_all(&self.pool)
                .await?,
        )
    }

    async fn change_nostr_events(
        &self,
        add: Option<(&str, &str)>,
        remove: &[String],
    ) -> Result<()> {
        let mut transaction = self.pool.begin().await?;
        sqlx::query("DELETE FROM nostr_events WHERE id = ANY($1)")
            .bind(remove)
            .execute(&mut *transaction)
            .await?;
        if let Some((id, event)) = add {
            sqlx::query(
                "INSERT INTO nostr_events (id, event) VALUES ($1, $2) ON CONFLICT DO NOTHING",
            )
            .bind(id)
            .bind(event)
            .execute(&mut *transaction)
            .await?;
        }
        transaction.commit().await?;
        Ok(())
    }
}
