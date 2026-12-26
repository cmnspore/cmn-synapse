//! Ranking with a real embedding model.
//!
//! Needs an Ollama service with the model `bge-large`:
//!
//! ```text
//! OLLAMA_URL=http://127.0.0.1:11434 cargo test --test search_live_test -- --ignored
//! ```
#![cfg(all(feature = "ruvector", feature = "redb"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use serde_json::json;
use support::*;

const CORPUS: [(&str, &str); 7] = [
    (
        "reqwest-lite",
        "Lightweight async HTTP client with automatic retries and connection pooling",
    ),
    (
        "axum-guard",
        "Authentication and authorization middleware for the Axum web framework",
    ),
    (
        "serde-csv",
        "Fast CSV serializer and deserializer using serde with a streaming parser",
    ),
    (
        "json-patch",
        "RFC 6902 implementation for applying patches to JSON documents",
    ),
    (
        "pg-migrate",
        "PostgreSQL schema migration tool with rollback support",
    ),
    (
        "ed25519-verify",
        "Verification of Ed25519 digital signatures",
    ),
    (
        "clap-wizard",
        "Interactive builder for command line interfaces",
    ),
];

#[tokio::test]
#[ignore = "requires OLLAMA_URL"]
async fn related_spores_come_first() {
    let url = std::env::var("OLLAMA_URL").expect("OLLAMA_URL names the embedding service");
    let (database, directory) = (Database::redb(), tempfile::tempdir().unwrap());
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    let spores = CORPUS.map(|(name, synopsis)| {
        let mut core = alice.core(name, now());
        core.synopsis = synopsis.into();
        alice.seal(&core)
    });
    alice.publish(&net, &spores.iter().collect::<Vec<_>>(), &[]);
    let config = config(|value| {
        value["search"] = json!({
            "enabled": true,
            "index_path": directory.path().join("index"),
            "embedding": {
                "provider": "ollama", "base_url": url, "model": "bge-large", "dimensions": 1024,
                "timeout_ms": 60000,
            },
        });
    });
    let node = Node::with(&net, database.open().await, config).await;
    node.pipeline.sync_domain(&alice.domain).await.unwrap();
    let statistics = node
        .state
        .search
        .as_ref()
        .unwrap()
        .index_pending()
        .await
        .unwrap();
    assert_eq!(statistics.indexed_count, CORPUS.len());
    for (query, expected) in [
        ("async+HTTP+client", "reqwest-lite"),
        ("web+framework+middleware", "axum-guard"),
        ("database+migration+tool", "pg-migrate"),
        ("cryptographic+signature+verification", "ed25519-verify"),
        ("command+line+interface+builder", "clap-wizard"),
    ] {
        let url = format!("/synapse/search?q={query}&limit=3");
        let result = node.result(&url).await.unwrap();
        let mut names = result["spores"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| &s["name"]);
        assert!(names.any(|name| name == expected), "{query}: {result}");
    }
}
