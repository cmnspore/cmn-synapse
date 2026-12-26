//! What every storage backend has to do.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use substrate::{BondDirection, TasteVerdict, Verdict};
use support::Database;
use synapse::storage::*;

macro_rules! contract {
    ($($name:ident),+ $(,)?) => {
        $(mod $name {
            #[cfg(feature = "redb")]
            #[tokio::test]
            async fn redb() {
                super::$name(super::Database::redb()).await;
            }

            #[cfg(feature = "postgres")]
            #[tokio::test]
            #[ignore = "requires scripts/test-postgres.sh"]
            async fn postgres_contract() {
                super::$name(super::Database::postgres().await).await;
            }
        })+
    };
}

contract!(
    text_is_kept_exactly,
    the_author_is_the_preferred_host,
    domains_survive_a_restart,
    listings_queue_what_changed,
    bonds_are_edges_in_both_directions,
    older_tastes_never_count,
    nostr_events_keep_their_order,
    settings_are_replaced,
    another_schema_version_is_refused,
);

fn spore<'a>(hash: &'a str, host: &'a str, text: &'a str) -> NewDocument<'a> {
    NewDocument {
        kind: DocumentKind::Spore,
        hash,
        host,
        author: "a.test",
        text,
        bonds: &[],
        taste: None,
    }
}

async fn text_is_kept_exactly(database: Database) {
    let storage = database.open().await;
    let text = "{ \"b\":1.0,\n\t\"a\": \"\\u0000 \\u00e9 é\", \"n\": 1e2, \"empty\":{ } }";
    storage
        .put_document(&spore("h", "a.test", text))
        .await
        .unwrap();
    drop(storage);
    let storage = database.open().await;
    let kind = DocumentKind::Spore;
    assert_eq!(storage.document(kind, "h").await.unwrap().unwrap(), text);
    let found = storage.document_at(kind, "h", "a.test").await.unwrap();
    assert_eq!(found.unwrap(), text);
    assert_eq!(
        storage.document_at(kind, "h", "b.test").await.unwrap(),
        None
    );
    assert_eq!(
        storage.document(DocumentKind::Taste, "h").await.unwrap(),
        None
    );
    drop(storage);
    database.finish().await;
}

async fn the_author_is_the_preferred_host(database: Database) {
    let storage = database.open().await;
    let kind = DocumentKind::Spore;
    for host in ["z.test", "0.test"] {
        storage.put_document(&spore("h", host, host)).await.unwrap();
    }
    assert_eq!(
        storage.document(kind, "h").await.unwrap().unwrap(),
        "0.test"
    );
    storage
        .put_document(&spore("h", "a.test", "own"))
        .await
        .unwrap();
    assert_eq!(storage.document(kind, "h").await.unwrap().unwrap(), "own");
    storage
        .put_document(&spore("h", "a.test", "new"))
        .await
        .unwrap();
    assert_eq!(storage.document(kind, "h").await.unwrap().unwrap(), "new");
    let hosts = storage.hosts(kind, "h").await.unwrap();
    assert_eq!(hosts, ["0.test", "a.test", "z.test"]);
    assert_eq!(storage.counts().await.unwrap().spores, 1);
    drop(storage);
    database.finish().await;
}

async fn domains_survive_a_restart(database: Database) {
    let storage = database.open().await;
    let record = DomainRecord {
        domain: "a.test".into(),
        cmn: Some("{ \"text\": 1 }".into()),
        pin: Some(
            serde_json::from_value(serde_json::json!({
                "serial": 7,
                "core_digest": substrate::Hash::of(b"core"),
                "key": substrate::Key::from_ed25519([3; 32]).unwrap(),
            }))
            .unwrap(),
        ),
        checked_at_epoch_ms: 12,
        mycelium: Some(CurrentMycelium {
            hash: "m".into(),
            updated_at_epoch_ms: 11,
        }),
        applied_serial: 6,
        sync_at_epoch_ms: Some(100),
        sync_failures: 2,
        sync_error: Some("cmn_fetch_failed".into()),
    };
    storage.put_domain(&record).await.unwrap();
    assert!(storage.domains_due(99).await.unwrap().is_empty());
    assert_eq!(storage.domains_due(100).await.unwrap(), ["a.test"]);
    drop(storage);

    let storage = database.open().await;
    assert_eq!(storage.domain("a.test").await.unwrap().unwrap(), record);
    assert_eq!(
        storage.domains().await.unwrap(),
        std::slice::from_ref(&record)
    );
    assert_eq!(storage.domain("b.test").await.unwrap(), None);
    let done = DomainRecord {
        sync_at_epoch_ms: None,
        mycelium: None,
        ..record
    };
    storage.put_domain(&done).await.unwrap();
    assert!(storage.domains_due(u64::MAX >> 1).await.unwrap().is_empty());
    assert_eq!(storage.domain("a.test").await.unwrap().unwrap(), done);
    drop(storage);
    database.finish().await;
}

async fn listings_queue_what_changed(database: Database) {
    let storage = database.open().await;
    let queued = async || {
        let mut hashes = Vec::new();
        for pending in storage.pending_index(100).await.unwrap() {
            storage.finish_index(&pending).await.unwrap();
            hashes.push(pending.hash);
        }
        hashes.sort();
        hashes
    };
    let apply = async |domain: &str, hashes: &[&str]| {
        let record = DomainRecord {
            domain: domain.into(),
            ..DomainRecord::default()
        };
        let hashes: Vec<String> = hashes.iter().map(|hash| hash.to_string()).collect();
        storage.apply_mycelium(&record, &hashes).await.unwrap();
    };
    apply("a.test", &["1", "2", "2"]).await;
    apply("b.test", &["2"]).await;
    assert_eq!(queued().await, ["1", "2"]);
    apply("a.test", &["1", "2"]).await;
    assert!(queued().await.is_empty());
    apply("a.test", &["3"]).await;
    assert_eq!(queued().await, ["1", "2", "3"]);
    assert_eq!(storage.listed_spores("a.test").await.unwrap(), ["3"]);
    // The other domain still lists it.
    assert_eq!(storage.listing_domains("2").await.unwrap(), ["b.test"]);
    storage.list_spore("a.test", "2").await.unwrap();
    let domains = storage.listing_domains("2").await.unwrap();
    assert_eq!(domains, ["a.test", "b.test"]);

    // An entry that was queued again stays.
    let first = storage.pending_index(1).await.unwrap().remove(0);
    storage.list_spore("b.test", "2").await.unwrap();
    storage.finish_index(&first).await.unwrap();
    assert_eq!(queued().await, ["2"]);
    storage.queue_all_for_index().await.unwrap();
    assert_eq!(storage.counts().await.unwrap().pending_index, 2);
    assert_eq!(queued().await, ["2", "3"]);
    let _ = (queued, apply);
    drop(storage);
    database.finish().await;
}

async fn bonds_are_edges_in_both_directions(database: Database) {
    let storage = database.open().await;
    let bonds: Vec<(String, String)> = [("follows", "t"), ("extends", "t"), ("follows", "u")]
        .map(|(relation, to)| (relation.into(), to.into()))
        .into();
    // Two hosts of one object declare the same edges.
    for host in ["a.test", "b.test"] {
        let document = NewDocument {
            bonds: &bonds,
            ..spore("s", host, "{}")
        };
        storage.put_document(&document).await.unwrap();
    }
    let pair = |relation: &str, hash: &str| (relation.to_owned(), hash.to_owned());
    let outbound = storage.bonds("s", BondDirection::Outbound).await.unwrap();
    let expected = [
        pair("extends", "t"),
        pair("follows", "t"),
        pair("follows", "u"),
    ];
    assert_eq!(outbound, expected);
    let inbound = storage.bonds("t", BondDirection::Inbound).await.unwrap();
    assert_eq!(inbound, [pair("extends", "s"), pair("follows", "s")]);
    assert!(
        storage
            .bonds("t", BondDirection::Outbound)
            .await
            .unwrap()
            .is_empty()
    );
    drop(storage);
    database.finish().await;
}

async fn older_tastes_never_count(database: Database) {
    let storage = database.open().await;
    let put = async |hash: &str, taster: &str, verdict, tasted_at_epoch_ms| {
        let document = NewDocument {
            kind: DocumentKind::Taste,
            taste: Some(TasteEntry {
                target: "target".into(),
                taster: taster.into(),
                verdict: Verdict {
                    verdict,
                    tasted_at_epoch_ms,
                },
            }),
            ..spore(hash, taster, "{}")
        };
        storage.put_document(&document).await.unwrap();
    };
    let counted = async || {
        let tastes = storage.effective_tastes("target").await.unwrap();
        let hashes: Vec<String> = tastes.into_iter().map(|taste| taste.hash).collect();
        hashes
    };
    put("t2", "a.test", TasteVerdict::Toxic, 20).await;
    put("t1", "a.test", TasteVerdict::Sweet, 10).await;
    assert_eq!(counted().await, ["t2"]);
    // At the same time, the worse verdict counts.
    put("t3", "a.test", TasteVerdict::Safe, 20).await;
    assert_eq!(counted().await, ["t2"]);
    put("t4", "b.test", TasteVerdict::Safe, 30).await;
    put("t5", "a.test", TasteVerdict::Fresh, 40).await;
    assert_eq!(counted().await, ["t5", "t4"]);
    // The older report can still be read.
    assert!(
        storage
            .document(DocumentKind::Taste, "t1")
            .await
            .unwrap()
            .is_some()
    );
    let _ = (put, counted);
    drop(storage);
    database.finish().await;
}

async fn nostr_events_keep_their_order(database: Database) {
    let storage = database.open().await;
    for id in ["c", "a", "b"] {
        storage
            .change_nostr_events(Some((id, id)), &[])
            .await
            .unwrap();
    }
    storage
        .change_nostr_events(Some(("a", "other")), &[])
        .await
        .unwrap();
    storage
        .change_nostr_events(Some(("d", "d")), &["c".into()])
        .await
        .unwrap();
    drop(storage);
    let storage = database.open().await;
    let events = storage.nostr_events().await.unwrap();
    let expected = ["a", "b", "d"].map(|id| (id.to_owned(), id.to_owned()));
    assert_eq!(events, expected);
    drop(storage);
    database.finish().await;
}

async fn settings_are_replaced(database: Database) {
    let storage = database.open().await;
    assert_eq!(storage.setting("k").await.unwrap(), None);
    storage.put_setting("k", "1").await.unwrap();
    storage.put_setting("k", "2").await.unwrap();
    assert_eq!(storage.setting("k").await.unwrap().unwrap(), "2");
    drop(storage);
    database.finish().await;
}

async fn another_schema_version_is_refused(database: Database) {
    drop(database.open().await);
    match &database {
        #[cfg(feature = "redb")]
        Database::Redb(directory) => {
            let path = directory.path().join("data.redb");
            let table: redb::TableDefinition<&str, u32> = redb::TableDefinition::new("meta");
            let db = redb::Database::create(path).unwrap();
            let transaction = db.begin_write().unwrap();
            let mut meta = transaction.open_table(table).unwrap();
            meta.insert("schema_version", SCHEMA_VERSION + 1).unwrap();
            drop(meta);
            transaction.commit().unwrap();
        }
        #[cfg(feature = "postgres")]
        Database::Postgres { url_secret, .. } => {
            let pool = sqlx::PgPool::connect(url_secret).await.unwrap();
            sqlx::query("UPDATE synapse_meta SET schema_version = schema_version + 1")
                .execute(&pool)
                .await
                .unwrap();
        }
    }
    let error = database.try_open().await.err().unwrap().to_string();
    assert!(error.contains("schema 2 is not supported"), "{error}");

    // A database without a version, as earlier releases made.
    match &database {
        #[cfg(feature = "redb")]
        Database::Redb(directory) => {
            let path = directory.path().join("old.redb");
            let table: redb::TableDefinition<&str, &[u8]> = redb::TableDefinition::new("spores");
            let db = redb::Database::create(&path).unwrap();
            let transaction = db.begin_write().unwrap();
            transaction.open_table(table).unwrap();
            transaction.commit().unwrap();
            drop(db);
            let error = synapse::RedbStorage::open(&path).err().unwrap().to_string();
            assert!(error.contains("earlier release"), "{error}");
        }
        #[cfg(feature = "postgres")]
        Database::Postgres { url_secret, .. } => {
            let pool = sqlx::PgPool::connect(url_secret).await.unwrap();
            sqlx::query("DROP TABLE synapse_meta")
                .execute(&pool)
                .await
                .unwrap();
            let error = database.try_open().await.err().unwrap().to_string();
            assert!(error.contains("empty schema"), "{error}");
        }
    }
    database.finish().await;
}
