//! Search over vectors of a fake embedding service.
#![cfg(all(feature = "ruvector", feature = "redb"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use serde_json::{Value, json};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use substrate::*;
use support::*;
use synapse::config::AppConfig;
use synapse::search::{IndexMismatch, IndexStatistics, SearchEngine};
use wiremock::matchers::{body_string_contains, method, path};
use wiremock::{Mock, MockServer, Respond, ResponseTemplate};

const DIMENSIONS: usize = 32;

/// Texts that share words get similar vectors.
fn vector(text: &str) -> Vec<f32> {
    let mut vector = vec![0.01; DIMENSIONS];
    for word in text.to_lowercase().split(|c: char| !c.is_alphanumeric()) {
        let hash = word
            .bytes()
            .fold(7usize, |h, b| h.wrapping_mul(31) + usize::from(b));
        vector[hash % DIMENSIONS] += 1.0;
    }
    vector
}

fn cosine(a: &[f32], b: &[f32]) -> f64 {
    let dot =
        |a: &[f32], b: &[f32]| -> f64 { a.iter().zip(b).map(|(a, b)| f64::from(a * b)).sum() };
    dot(a, b) / (dot(a, a) * dot(b, b)).sqrt()
}

struct Embed(Arc<AtomicUsize>);

impl Respond for Embed {
    fn respond(&self, request: &wiremock::Request) -> ResponseTemplate {
        self.0.fetch_add(1, Ordering::Relaxed);
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        let vector = vector(body["input"][0].as_str().unwrap());
        ResponseTemplate::new(200).set_body_json(if request.url.path() == "/api/embed" {
            json!({"embeddings": [vector]})
        } else {
            assert_eq!(request.headers["authorization"], "Bearer key");
            json!({"data": [{"embedding": vector}]})
        })
    }
}

struct Embedder {
    server: MockServer,
    count: Arc<AtomicUsize>,
}

impl Embedder {
    async fn start() -> Self {
        let server = MockServer::start().await;
        let count = Arc::new(AtomicUsize::new(0));
        Mock::given(method("POST"))
            .respond_with(Embed(count.clone()))
            .with_priority(9)
            .mount(&server)
            .await;
        Self { server, count }
    }

    fn config(&self, directory: &Path, change: impl FnOnce(&mut Value)) -> Arc<AppConfig> {
        config(|value| {
            value["search"] = json!({
                "enabled": true,
                "index_path": directory.join("index"),
                "embedding": {
                    "provider": "ollama",
                    "base_url": self.server.uri(),
                    "model": "fake",
                    "dimensions": DIMENSIONS,
                    "timeout_ms": 300,
                },
            });
            change(value);
        })
    }
}

fn engine(node: &Node) -> &SearchEngine {
    node.state.search.as_ref().unwrap()
}

/// Names of the results, or the refusal.
async fn names(node: &Node, query: &str) -> Vec<String> {
    let result = node
        .result(&format!("/synapse/search?q={query}"))
        .await
        .unwrap();
    let spores = result["spores"].as_array().unwrap();
    let names = spores
        .iter()
        .map(|s| s["name"].as_str().unwrap().to_owned());
    names.collect()
}

async fn sorted(node: &Node, query: &str) -> Vec<String> {
    let mut names = names(node, query).await;
    names.sort();
    names
}

fn statistics(indexed: usize, removed: usize, failed: usize) -> IndexStatistics {
    IndexStatistics {
        indexed_count: indexed,
        removed_count: removed,
        failed_count: failed,
    }
}

#[tokio::test]
async fn results_are_ordered_filtered_and_paged() {
    let (database, directory) = (Database::redb(), tempfile::tempdir().unwrap());
    let (net, embedder) = (Net::start().await, Embedder::start().await);
    let (mut alice, mut bob) = (Author::new(ALICE), Author::new(BOB));
    let strain = alice.spore("Strain", 1000);
    let client = alice.bonded("Http Client", &[("follows", &strain)]);
    let server = alice.bonded(
        "Http Server",
        &[("follows", &strain), ("spawned_from", &client)],
    );
    let mut parser = bob.core("Csv Parser", 5000);
    parser.license = Some("Apache-2.0".into());
    let parser = bob.seal(&parser);
    let taste = bob.taste(client.uri(), TasteVerdict::Sweet, now());
    alice.publish(&net, &[&strain, &client, &server], &[]);
    bob.publish(&net, &[&parser], &[&taste]);
    let config = embedder.config(directory.path(), |_| ());
    let node = Node::with(&net, database.open().await, config).await;
    for author in [&alice, &bob] {
        node.pipeline.sync_domain(&author.domain).await.unwrap();
    }
    assert!(names(&node, "client").await.is_empty(), "indexed later");
    let indexed = engine(&node).index_pending().await.unwrap();
    assert_eq!(indexed, statistics(4, 0, 0));

    let query = "http+client+http+client+for+tests";
    let result = node
        .result(&format!("/synapse/search?q={query}"))
        .await
        .unwrap();
    let spores = result["spores"].as_array().unwrap();
    assert_eq!(spores.len(), 4);
    assert_eq!(spores[0]["name"], "Http Client");
    assert_eq!(spores[0]["uri"], json!(client.uri()));
    assert_eq!(spores[0]["verdicts"]["sweet"], 1);
    assert!(spores[1].get("verdicts").is_none());
    let relevance: Vec<f64> = spores
        .iter()
        .map(|s| s["relevance"].as_f64().unwrap())
        .collect();
    assert!(relevance.is_sorted_by(|a, b| a >= b), "{relevance:?}");
    assert!(relevance.iter().all(|r| (-1.0..=1.001).contains(r)));
    let described = "Name: Http Client. Synopsis: Http Client for tests. \
        Domain: alice.test.onion. License: MIT. Intent: Testing.";
    let expected = cosine(&vector(&query.replace('+', " ")), &vector(described));
    assert!(
        (relevance[0] - expected).abs() < 1e-3,
        "{relevance:?} {expected}"
    );

    assert_eq!(
        sorted(&node, "x&domain=bob.test.onion").await,
        ["Csv Parser"]
    );
    assert_eq!(sorted(&node, "x&license=Apache-2.0").await, ["Csv Parser"]);
    assert!(
        names(&node, "x&license=Apache-2.0&domain=alice.test.onion")
            .await
            .is_empty()
    );
    let both = ["Http Client", "Http Server"];
    let strain_hash = hash(&strain);
    assert_eq!(
        sorted(&node, &format!("x&strain={strain_hash}")).await,
        both
    );
    assert_eq!(
        sorted(&node, &format!("x&strain={}", strain.uri())).await,
        both
    );
    // Bonds are compared by hash, not by the host that the URI names.
    let elsewhere = strain.uri().at(bob.domain.clone());
    assert_eq!(
        sorted(&node, &format!("x&bond=follows:{elsewhere}")).await,
        both
    );
    let two = format!(
        "x&bond=follows:{}&bond=spawned_from:{}",
        strain.uri(),
        client.uri()
    );
    assert_eq!(sorted(&node, &two).await, ["Http Server"]);
    let other = format!("x&bond=spawned_from:{}", strain.uri());
    assert!(names(&node, &other).await.is_empty());
    let range = "x&updated_after_epoch_ms=1000&updated_before_epoch_ms=5000";
    assert_eq!(sorted(&node, range).await, ["Csv Parser", "Strain"]);

    let mut paged = Vec::new();
    let mut cursor = String::new();
    loop {
        let url = format!("/synapse/search?q={query}&limit=1{cursor}");
        let result = node.result(&url).await.unwrap();
        paged.push(result["spores"][0]["name"].as_str().unwrap().to_owned());
        let Some(next) = result["cursor"].as_str() else {
            break;
        };
        cursor = format!("&cursor={next}");
    }
    assert_eq!(paged, names(&node, query).await);

    for (query, code) in [
        ("", "parameter_missing"),
        ("x&limit=many", "parameter_invalid"),
        ("x&strain=nonsense", "parameter_invalid"),
        ("x&bond=follows", "parameter_invalid"),
        ("x&cursor=%21", "cursor_invalid"),
        ("x&unknown=1", "parameter_invalid"),
    ] {
        let result = node.result(&format!("/synapse/search?q={query}")).await;
        assert_eq!(result, Err((400, code.into())), "{query}");
    }
}

#[tokio::test]
async fn the_client_of_the_library_can_search() {
    use substrate::client::synapse::{SearchQuery, SynapseClient};

    let (database, directory) = (Database::redb(), tempfile::tempdir().unwrap());
    let (net, embedder) = (Net::start().await, Embedder::start().await);
    let mut alice = Author::new(ALICE);
    let base = alice.spore("Base", now());
    let tool = alice.bonded("Tool", &[("spawned_from", &base)]);
    alice.publish(&net, &[&base, &tool], &[]);
    let config = embedder.config(directory.path(), |_| ());
    let node = Node::with(&net, database.open().await, config).await;
    node.pipeline.sync_domain(&alice.domain).await.unwrap();
    engine(&node).index_pending().await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = node.router.clone();
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let client = SynapseClient::new(net.client(), &format!("http://{address}"), None);
    let bonds = [(BondRelation::SpawnedFrom, base.uri().clone())];
    let found = client
        .search(&SearchQuery {
            text: "tool & more",
            limit: Some(5),
            domain: Some(&alice.domain),
            license: Some("MIT"),
            bonds: &bonds,
        })
        .await
        .unwrap();
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].uri, *tool.uri());
    server.abort();
}

#[tokio::test]
async fn a_spore_stays_while_any_domain_lists_it() {
    let (database, directory) = (Database::redb(), tempfile::tempdir().unwrap());
    let (net, embedder) = (Net::start().await, Embedder::start().await);
    let (mut alice, mut bob) = (Author::new(ALICE), Author::new(BOB));
    let tool = alice.spore("Tool", now());
    let copy = tool
        .rehost(bob.domain.clone(), &hosting(), &bob.signer)
        .unwrap();
    alice.publish(&net, &[&tool], &[]);
    bob.publish(&net, &[&copy], &[]);
    let config = embedder.config(directory.path(), |value| {
        value["cache"] = json!({"cmn_ttl_s": 0});
    });
    let node = Node::with(&net, database.open().await, config).await;
    let update = async |author: &Author| {
        node.pipeline.sync_domain(&author.domain).await.unwrap();
        engine(&node).index_pending().await.unwrap()
    };
    assert_eq!(update(&alice).await, statistics(1, 0, 0));
    assert_eq!(update(&bob).await, statistics(1, 0, 0));
    assert_eq!(names(&node, "x&domain=bob.test.onion").await, ["Tool"]);
    let requests = embedder.count.load(Ordering::Relaxed);

    alice.publish(&net, &[], &[]);
    assert_eq!(update(&alice).await, statistics(1, 0, 0));
    assert_eq!(
        embedder.count.load(Ordering::Relaxed),
        requests,
        "same text, same vector"
    );
    assert!(names(&node, "x&domain=alice.test.onion").await.is_empty());
    assert_eq!(names(&node, "x&domain=bob.test.onion").await, ["Tool"]);
    bob.publish(&net, &[], &[]);
    assert_eq!(update(&bob).await, statistics(0, 1, 0));
    assert!(names(&node, "x").await.is_empty());
}

#[tokio::test]
async fn a_slow_or_wrong_embedding_service_delays_only_the_index() {
    let (database, directory) = (Database::redb(), tempfile::tempdir().unwrap());
    let (net, embedder) = (Net::start().await, Embedder::start().await);
    let answers = [
        (
            "Slow",
            ResponseTemplate::new(200).set_delay(Duration::from_secs(30)),
        ),
        ("Broken", ResponseTemplate::new(503)),
        (
            "Short",
            ResponseTemplate::new(200).set_body_json(json!({"embeddings": [[1.0]]})),
        ),
        (
            "Empty",
            ResponseTemplate::new(200).set_body_json(json!({"embeddings": []})),
        ),
    ];
    let mut alice = Author::new(ALICE);
    let mut spores = vec![alice.spore("Good", now())];
    for (name, answer) in answers {
        Mock::given(path("/api/embed"))
            .and(body_string_contains(name))
            .respond_with(answer)
            .mount(&embedder.server)
            .await;
        spores.push(alice.spore(name, now()));
    }
    alice.publish(&net, &spores.iter().collect::<Vec<_>>(), &[]);
    let config = embedder.config(directory.path(), |_| ());
    let node = Node::with(&net, database.open().await, config).await;
    node.pipeline.sync_domain(&alice.domain).await.unwrap();
    for spore in &spores {
        let url = format!("/synapse/spore/{}", hash(spore));
        assert!(node.result(&url).await.is_ok());
    }
    assert_eq!(
        engine(&node).index_pending().await.unwrap(),
        statistics(1, 0, 4)
    );
    assert_eq!(names(&node, "x").await, ["Good"]);
    assert_eq!(node.storage.counts().await.unwrap().pending_index, 4);
    let result = node.result("/synapse/search?q=Slow").await;
    assert_eq!(result, Err((503, "search_failed".into())));
}

#[tokio::test]
async fn an_index_of_another_model_is_refused_and_can_be_rebuilt() {
    let (database, directory) = (Database::redb(), tempfile::tempdir().unwrap());
    let (net, embedder) = (Net::start().await, Embedder::start().await);
    let mut alice = Author::new(ALICE);
    let tool = alice.spore("Tool", now());
    alice.publish(&net, &[&tool], &[]);
    let config = embedder.config(directory.path(), |_| ());
    let node = Node::with(&net, database.open().await, config.clone()).await;
    node.pipeline.sync_domain(&alice.domain).await.unwrap();
    engine(&node).index_pending().await.unwrap();
    drop(node);

    let storage = database.open().await;
    let changed = |key: &str, value: Value| {
        let config = embedder.config(directory.path(), |config| {
            config["search"]["embedding"][key] = value;
        });
        config.search.clone().unwrap()
    };
    for other in [
        changed("model", json!("other")),
        changed("dimensions", json!(16)),
    ] {
        let error = SearchEngine::open(&other, storage.clone())
            .await
            .err()
            .unwrap();
        assert!(error.is::<IndexMismatch>(), "{error:#}");
    }
    // The settings that made it still open it, without new vectors.
    let same = config.search.clone().unwrap();
    let engine = SearchEngine::open(&same, storage.clone()).await.unwrap();
    assert_eq!(engine.index_pending().await.unwrap(), statistics(0, 0, 0));
    drop(engine);

    let openai = embedder.config(directory.path(), |config| {
        config["search"]["embedding"]["provider"] = json!("openai");
        config["search"]["embedding"]["api_key_secret"] = json!("key");
    });
    let openai = openai.search.clone().unwrap();
    let rebuilt = SearchEngine::rebuild(&openai, storage.clone())
        .await
        .unwrap();
    assert_eq!(rebuilt, statistics(1, 0, 0));
    assert!(SearchEngine::open(&openai, storage).await.is_ok());
}

#[tokio::test]
async fn the_indexer_works_when_it_is_asked() {
    let (database, directory) = (Database::redb(), tempfile::tempdir().unwrap());
    let (net, embedder) = (Net::start().await, Embedder::start().await);
    let mut alice = Author::new(ALICE);
    alice.publish(&net, &[&alice.spore("Tool", now())], &[]);
    let config = embedder.config(directory.path(), |_| ());
    let node = Node::with(&net, database.open().await, config).await;
    let (stop, stopped) = tokio::sync::broadcast::channel(1);
    let search = node.state.search.clone().unwrap();
    let indexer = tokio::spawn(search.run_indexer(node.pipeline.index_requested(), stopped));
    tokio::time::sleep(Duration::from_millis(50)).await;
    node.pipeline.sync_domain(&alice.domain).await.unwrap();
    let found = tokio::time::timeout(Duration::from_secs(10), async {
        while names(&node, "x").await.is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    found.await.expect("indexed without waiting for the retry");
    stop.send(()).unwrap();
    indexer.await.unwrap();
}

#[tokio::test]
async fn rebuild_on_the_command_line_reports_what_failed() {
    let directory = tempfile::tempdir().unwrap();
    let (net, embedder) = (Net::start().await, Embedder::start().await);
    Mock::given(path("/api/embed"))
        .and(body_string_contains("Bad"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&embedder.server)
        .await;
    let mut alice = Author::new(ALICE);
    let (good, bad) = (alice.spore("Good", now()), alice.spore("Bad", now()));
    alice.publish(&net, &[&good, &bad], &[]);
    let database = directory.path().join("data.redb");
    let storage = Arc::new(synapse::RedbStorage::open(&database).unwrap());
    let node = Node::new(&net, storage).await;
    node.pipeline.sync_domain(&alice.domain).await.unwrap();
    drop(node);

    let config = embedder.config(directory.path(), |value| {
        value["storage"]["redb_path"] = json!(database);
        value["log_format"] = json!("json");
    });
    let config_path = directory.path().join("config.json");
    std::fs::write(&config_path, serde_json::to_vec(&config).unwrap()).unwrap();
    let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_synapse"))
        .args(["--rebuild-search", "--config"])
        .arg(&config_path)
        .output()
        .await
        .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty(), "logs and errors stay off stdout");
    let events: Vec<Value> = String::from_utf8(output.stderr)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let finished = events
        .iter()
        .find(|event| event["log"]["message"] == "Search rebuild finished")
        .unwrap();
    assert_eq!(finished["log"]["indexed_count"], 1);
    assert_eq!(finished["log"]["failed_count"], 1);
    let last = events.last().unwrap();
    assert_eq!(last["error"]["code"], "search_rebuild_failed");
}
