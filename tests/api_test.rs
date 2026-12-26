//! Documents over HTTP, from the network to the answer.
#![cfg(feature = "redb")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use serde_json::{Value, json};
use std::sync::Arc;
use substrate::*;
use support::*;
use synapse::storage::{DocumentKind, SharedStorage};
use synapse::{Channel, create_router};

/// A node with the first author published and synchronized.
async fn indexed(
    storage: SharedStorage,
    spores: impl FnOnce(&Author) -> Vec<SpDoc>,
) -> (Net, Author, Node, Vec<SpDoc>) {
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    let spores = spores(&alice);
    alice.publish(&net, &spores.iter().collect::<Vec<_>>(), &[]);
    let node = Node::new(&net, storage).await;
    node.pipeline.sync_domain(&alice.domain).await.unwrap();
    (net, alice, node, spores)
}

fn spore_url(spore: &SpDoc) -> String {
    format!("/synapse/spore/{}", hash(spore))
}

// ── Documents ──

#[tokio::test]
async fn documents_are_served_as_received_with_their_hosts() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    let mut core = alice.core("Tool", now());
    // Names and URLs that redaction would change in our own fields.
    core.extra.insert("sample_secret".into(), json!("kept"));
    let mut hosting = hosting();
    hosting.dist.push(SporeDist::Git {
        url: "https://user:kept@example.com/r?token_secret=kept".into(),
        git_ref: None,
    });
    let tool = SpDoc::seal(&core, &hosting, &alice.signer).unwrap();
    let mycelium = alice.publish(&net, &[&tool], &[]);
    let node = Node::new(&net, database.open().await).await;
    assert_eq!(node.pulse(&text(&tool)).await, accepted());
    assert_eq!(node.pulse(&text(&mycelium)).await, accepted());

    let kind = DocumentKind::Spore;
    let stored = node.storage.document(kind, &hash(&tool)).await.unwrap();
    assert_eq!(stored.unwrap(), text(&tool));
    let served = node.result(&spore_url(&tool)).await.unwrap();
    assert_eq!(served["document"], *tool.raw());
    assert_eq!(served["hosts"], json!([ALICE]));

    let url = format!("/synapse/mycelium/{}", hash(&mycelium));
    let served = node.result(&url).await.unwrap();
    assert_eq!(served["document"], *mycelium.raw());

    let served = node.result(&format!("/synapse/cmn/{ALICE}")).await.unwrap();
    let entry = VerifiedDomain::verify(served["document"].clone(), &alice.domain).unwrap();
    assert_eq!(entry.serial(), 1);
    assert_eq!(served["hosts"], json!([ALICE]));
}

#[tokio::test]
async fn unknown_and_malformed_names_are_told_apart() {
    let database = Database::redb();
    let net = Net::start().await;
    let node = Node::new(&net, database.open().await).await;
    let missing = Hash::of(b"missing");
    for kind in ["spore", "mycelium", "taste"] {
        let url = format!("/synapse/{kind}/{missing}");
        assert_eq!(node.result(&url).await, Err((404, "not_found".into())));
        let url = format!("/synapse/{kind}/nonsense");
        assert_eq!(node.result(&url).await, Err((400, "invalid_hash".into())));
    }
    let url = format!("/synapse/spore/{missing}/bonds");
    assert_eq!(node.result(&url).await, Err((404, "not_found".into())));
    let result = node.result("/synapse/cmn/Not_A_Domain").await;
    assert_eq!(result, Err((400, "invalid_domain".into())));
    // Nothing is served at this domain.
    let result = node.result(&format!("/synapse/cmn/{BOB}")).await;
    assert_eq!(result, Err((502, "cmn_fetch_failed".into())));
}

#[tokio::test]
async fn a_spore_can_have_several_hosts() {
    let database = Database::redb();
    let (net, alice, node, spores) = indexed(database.open().await, |alice| {
        vec![alice.spore("Tool", 1000)]
    })
    .await;
    let mut bob = Author::new(BOB);
    let copy = spores[0]
        .rehost(bob.domain.clone(), &hosting(), &bob.signer)
        .unwrap();
    bob.publish(&net, &[], &[]);
    assert_eq!(node.pulse(&text(&copy)).await, accepted());
    let served = node.result(&spore_url(&copy)).await.unwrap();
    assert_eq!(served["hosts"], json!([ALICE, BOB]));
    // The author's own copy is the one that is served.
    assert_eq!(served["document"], *spores[0].raw());
    drop(alice);
}

#[tokio::test]
async fn copies_of_mycelia_and_tastes_are_taken() {
    let database = Database::redb();
    let net = Net::start().await;
    let (mut alice, mut bob) = (Author::new(ALICE), Author::new(BOB));
    let target = CmnUri::for_domain(Domain::parse(CAROL).unwrap());
    let taste = alice.taste(&target, TasteVerdict::Safe, now());
    let mycelium = alice.publish(&net, &[], &[&taste]);
    bob.publish(&net, &[], &[]);
    let node = Node::new(&net, database.open().await).await;
    let mycelium_copy = mycelium
        .rehost(bob.domain.clone(), &NoHosting {}, &bob.signer)
        .unwrap();
    let taste_copy = taste
        .rehost(bob.domain.clone(), &NoHosting {}, &bob.signer)
        .unwrap();
    // The author's server may be gone by then, if the node has seen it before.
    node.result(&format!("/synapse/cmn/{ALICE}")).await.unwrap();
    net.take_down(ALICE);
    assert_eq!(node.pulse(&text(&mycelium_copy)).await, accepted());
    assert_eq!(node.pulse(&text(&taste_copy)).await, accepted());
    let url = format!("/synapse/taste/{}", hash(&taste));
    assert_eq!(node.result(&url).await.unwrap()["hosts"], json!([BOB]));
    // A copy says nothing about what is current at its host.
    let record = node.storage.domain(BOB).await.unwrap().unwrap();
    assert_eq!(record.mycelium, None);
}

// ── Pulse ──

#[tokio::test]
async fn a_repeated_pulse_is_a_duplicate() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    let tool = alice.spore("Tool", now());
    let taste = alice.taste(tool.uri(), TasteVerdict::Fresh, now());
    let mycelium = alice.mycelium(&[&tool], &[&taste], now());
    let entry = alice.publish_mycelium(&net, &mycelium);
    let node = Node::new(&net, database.open().await).await;
    for document in [text(&tool), text(&taste), text(&mycelium), text(&entry)] {
        let first = node.pulse(&document).await;
        assert!(first == accepted() || document == text(&entry), "{first:?}");
        assert_eq!(node.pulse(&document).await, duplicate());
        // The same document with other spacing.
        let compact = parse_json(document.as_bytes()).unwrap().to_string();
        assert_eq!(node.pulse(&compact).await, duplicate());
    }
}

#[tokio::test]
async fn invalid_documents_are_refused_and_not_kept() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    alice.publish(&net, &[], &[]);
    let node = Node::new(&net, database.open().await).await;
    let tool = alice.spore("Tool", now());
    let change = |pointer: &str, value: Value| {
        let mut raw = tool.raw().clone();
        *raw.pointer_mut(pointer).unwrap() = value;
        raw.to_string()
    };

    assert_eq!(node.pulse("{").await, refused(400, "invalid_json"));
    let repeated = text(&tool).replacen('{', "{\"$schema\": \"x\",", 1);
    assert_eq!(
        node.pulse(&repeated).await,
        refused(400, "duplicate_json_key")
    );
    assert_eq!(node.pulse("{}").await.unwrap_err().0, 400);
    let mut without_uri = tool.raw().clone();
    without_uri["capsule"]
        .as_object_mut()
        .unwrap()
        .remove("uri");
    let result = node.pulse(&without_uri.to_string()).await;
    assert_eq!(result, refused(400, "schema_invalid"));
    let result = node
        .pulse(&change("/capsule/core/name", json!("Other")))
        .await;
    assert_eq!(result, refused(400, "uri_hash_mismatch"));

    // Signed by someone else in the name of the domain.
    let mut mallory = Author::new(ALICE);
    mallory.signer = Ed25519Signer::from_seed(&[66; 32]).unwrap();
    let forged = mallory.spore("Forged", now());
    let result = node.pulse(&text(&forged)).await;
    assert_eq!(result, refused(401, "key_untrusted"));
    // A copy that the host did not sign.
    let copy = tool.rehost(alice.domain.clone(), &hosting(), &mallory.signer);
    let result = node.pulse(&text(&copy.unwrap())).await;
    assert_eq!(result, refused(401, "signature_invalid"));

    for spore in [&tool, &forged] {
        let url = spore_url(spore);
        assert_eq!(node.result(&url).await, Err((404, "not_found".into())));
    }
}

#[tokio::test]
async fn dates_in_the_future_are_limited() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    alice.publish(&net, &[], &[]);
    let node = Node::new(&net, database.open().await).await;
    let minute = 60_000;
    let near = alice.spore("Near", now() + 4 * minute);
    assert_eq!(node.pulse(&text(&near)).await, accepted());
    let far = alice.spore("Far", now() + 10 * minute);
    let result = node.pulse(&text(&far)).await;
    assert_eq!(result, refused(400, "timestamp_in_future"));
    // Tastes have a tighter limit.
    let taste = alice.taste(near.uri(), TasteVerdict::Safe, now() + 4 * minute);
    let result = node.pulse(&text(&taste)).await;
    assert_eq!(result, refused(400, "timestamp_in_future"));
}

#[tokio::test]
async fn an_unreachable_domain_is_not_the_senders_mistake() {
    let database = Database::redb();
    let net = Net::start().await;
    let node = Node::new(&net, database.open().await).await;
    let mut alice = Author::new(ALICE);
    let tool = alice.spore("Tool", now());
    let request = || {
        Request::post("/synapse/pulse")
            .body(Body::from(text(&tool)))
            .unwrap()
    };
    net.answer(ALICE, ENTRY, wiremock::ResponseTemplate::new(503));
    let (status, _, body) = node.send(request()).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(body["error"]["retryable"], true);
    alice.publish(&net, &[], &[]);
    let (status, _, _) = node.send(request()).await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn an_invalid_domain_state_never_falls_back_to_the_remembered_one() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    alice.publish(&net, &[], &[]);
    let config = config(|value| value["cache"] = json!({"cmn_ttl_s": 0}));
    let node = Node::with(&net, database.open().await, config).await;
    let first = alice.spore("First", now());
    assert_eq!(node.pulse(&text(&first)).await, accepted());

    net.put(ALICE, ENTRY, "{\"not\": \"a cmn.json\"}");
    let second = alice.spore("Second", now());
    assert_eq!(node.pulse(&text(&second)).await.unwrap_err().0, 502);
    let copy = second
        .rehost(
            Domain::parse(BOB).unwrap(),
            &hosting(),
            &Author::new(BOB).signer,
        )
        .unwrap();
    Author::new(BOB).publish(&net, &[], &[]);
    assert_eq!(node.pulse(&text(&copy)).await.unwrap_err().0, 502);
}

#[tokio::test]
async fn a_new_key_is_found_at_once() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    alice.publish(&net, &[], &[]);
    let node = Node::new(&net, database.open().await).await;
    let old = alice.spore("Old", now());
    assert_eq!(node.pulse(&text(&old)).await, accepted());
    alice.rotate(9, now());
    alice.publish(&net, &[], &[]);
    // The remembered cmn.json is recent, but does not have the key.
    let new = alice.spore("New", now());
    assert_eq!(node.pulse(&text(&new)).await, accepted());
    assert_eq!(net.requests(ALICE, ENTRY), 2);
}

#[tokio::test]
async fn an_old_capsule_does_not_replace_the_hosts_own() {
    let database = Database::redb();
    let (net, alice, node, spores) = indexed(database.open().await, |alice| {
        vec![alice.spore("Tool", now())]
    })
    .await;
    let old = &spores[0];
    let mut offer = hosting();
    offer.dist.push(SporeDist::Tree {});
    let new = SpDoc::seal(old.core(), &offer, &alice.signer).unwrap();
    assert_eq!(hash(&new), hash(old));
    alice.host(&net, &new);
    assert_eq!(node.pulse(&text(&new)).await, accepted());
    let served = async || node.result(&spore_url(old)).await.unwrap()["document"].clone();
    assert_eq!(served().await, *new.raw());
    assert_eq!(node.pulse(&text(old)).await, duplicate());
    assert_eq!(served().await, *new.raw());
}

// ── Domain state ──

#[tokio::test]
async fn a_notice_from_anyone_does_not_block_the_domain() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    let first = alice.publish(&net, &[], &[]);
    let node = Node::new(&net, database.open().await).await;
    alice.serial = 0;
    let first_entry = text(&alice.entry(&first));
    assert_eq!(node.pulse(&first_entry).await, accepted());

    // Someone repeats the notice, and invents others.
    let mut mallory = Author::new(ALICE);
    mallory.signer = Ed25519Signer::from_seed(&[66; 32]).unwrap();
    mallory.serial = 1;
    let forged = text(&mallory.entry(&first));
    for _ in 0..5 {
        assert_eq!(node.pulse(&first_entry).await, duplicate());
        let result = node.pulse(&forged).await;
        assert_eq!(result, refused(401, "domain_key_rotation_unproven"));
    }
    assert_eq!(net.requests(ALICE, ENTRY), 1);

    let tool = alice.spore("Tool", now());
    let mycelium = alice.mycelium(&[&tool], &[], now());
    alice.host(&net, &tool);
    let entry = alice.publish_mycelium(&net, &mycelium);
    assert_eq!(node.pulse(&text(&entry)).await, accepted());
    assert_eq!(node.sync().await, 0);
    assert!(node.result(&spore_url(&tool)).await.is_ok());
}

#[tokio::test]
async fn a_notice_does_not_replace_what_the_domain_serves() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    let mycelium = alice.publish(&net, &[], &[]);
    let node = Node::new(&net, database.open().await).await;

    // The first contact is a forged notice with a key that the domain does not have.
    let mut mallory = Author::new(ALICE);
    mallory.signer = Ed25519Signer::from_seed(&[66; 32]).unwrap();
    let forged = text(&mallory.entry(&mycelium));
    assert_eq!(node.pulse(&forged).await, refused(502, "cmn_not_live"));
    // The domain has signed this one, but does not serve it yet.
    let next = alice.entry(&mycelium);
    assert_eq!(node.pulse(&text(&next)).await, refused(502, "cmn_not_live"));
    net.put(ALICE, ENTRY, &text(&next));
    assert_eq!(node.pulse(&text(&next)).await, accepted());
}

#[tokio::test]
async fn the_domain_state_survives_a_restart() {
    restart_contract(Database::redb()).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires scripts/test-postgres.sh"]
async fn postgres_contract_domain_state_survives_a_restart() {
    restart_contract(Database::postgres().await).await;
}

async fn restart_contract(database: Database) {
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    let tool = alice.spore("Tool", now());
    let mycelium = alice.publish(&net, &[&tool], &[]);
    alice.serial = 0;
    let old = alice.entry(&mycelium);
    let new = alice.publish_mycelium(&net, &mycelium);
    let node = Node::new(&net, database.open().await).await;
    assert_eq!(node.pulse(&text(&new)).await, accepted());
    assert_eq!(node.sync().await, 0);
    let before = node.storage.domain(ALICE).await.unwrap().unwrap();
    assert_eq!(before.pin.as_ref().unwrap().serial, 2);
    assert_eq!(before.cmn.as_deref(), Some(text(&new).as_str()));
    drop(node);

    let config = config(|value| value["cache"] = json!({"cmn_ttl_s": 0}));
    let node = Node::with(&net, database.open().await, config).await;
    assert_eq!(node.storage.domain(ALICE).await.unwrap().unwrap(), before);
    assert_eq!(
        node.pulse(&text(&old)).await,
        refused(409, "domain_state_rollback")
    );
    // The domain itself, or whoever answers for it, cannot go back either.
    net.put(ALICE, ENTRY, &text(&old));
    let other = alice.spore("Other", now());
    let result = node.pulse(&text(&other)).await;
    assert_eq!(result, refused(502, "domain_state_rollback"));
    // While the domain is away, its remembered state can be read.
    net.take_down(ALICE);
    let served = node.result(&format!("/synapse/cmn/{ALICE}")).await.unwrap();
    assert_eq!(served["document"], *new.raw());
    assert!(node.result(&spore_url(&tool)).await.is_ok());
    drop(node);
    database.finish().await;
}

// ── Mycelia ──

#[tokio::test]
async fn between_notices_the_later_mycelium_is_current() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    let start = now() - 10_000;
    let first = alice.mycelium(&[], &[], start);
    alice.publish_mycelium(&net, &first);
    let node = Node::new(&net, database.open().await).await;
    assert_eq!(node.pulse(&text(&first)).await, accepted());

    let (a, b) = (alice.spore("A", now()), alice.spore("B", now()));
    let later = alice.mycelium(&[&a], &[], start + 10);
    assert_eq!(node.pulse(&text(&later)).await, accepted());
    let older = alice.mycelium(&[&b], &[], start + 5);
    assert_eq!(
        node.pulse(&text(&older)).await,
        refused(409, "mycelium_stale")
    );
    let other = alice.mycelium(&[&b], &[], start + 10);
    assert_eq!(
        node.pulse(&text(&other)).await,
        refused(409, "mycelium_conflict")
    );
    assert_eq!(node.pulse(&text(&later)).await, duplicate());
    let current = async || {
        let record = node.storage.domain(ALICE).await.unwrap().unwrap();
        record.mycelium.unwrap().hash
    };
    assert_eq!(current().await, *hash(&later));
    // The state that named the first one was applied, and does not undo this.
    node.pipeline.sync_domain(&alice.domain).await.unwrap();
    assert_eq!(current().await, *hash(&later));

    // A new cmn.json decides, whatever the time of what it names.
    let entry = alice.publish_mycelium(&net, &older);
    assert_eq!(node.pulse(&text(&entry)).await, accepted());
    alice.host(&net, &b);
    assert_eq!(node.sync().await, 0);
    assert_eq!(current().await, *hash(&older));
    let listed = node.storage.listed_spores(ALICE).await.unwrap();
    assert_eq!(listed, [hash(&b).to_string()]);
}

#[tokio::test]
async fn a_mycelium_does_not_get_ahead_of_an_unapplied_notice() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    let start = now() - 10_000;
    let first = alice.mycelium(&[], &[], start);
    alice.publish_mycelium(&net, &first);
    let node = Node::new(&net, database.open().await).await;
    node.pipeline.sync_domain(&alice.domain).await.unwrap();

    let (a, b) = (alice.spore("A", now()), alice.spore("B", now()));
    let named = alice.mycelium(&[&a], &[], start + 20);
    alice.publish_mycelium(&net, &named);
    let offered = alice.mycelium(&[&b], &[], start + 10);
    assert_eq!(
        node.pulse(&text(&offered)).await,
        refused(409, "mycelium_stale")
    );
    let record = node.storage.domain(ALICE).await.unwrap().unwrap();
    assert_eq!(record.mycelium.unwrap().hash, *hash(&named));
}

#[tokio::test]
async fn a_left_out_spore_does_not_return_with_an_old_pulse() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    let old = alice.spore("Old", now() - 1000);
    alice.publish(&net, &[], &[]);
    let node = Node::new(&net, database.open().await).await;
    node.pipeline.sync_domain(&alice.domain).await.unwrap();
    assert_eq!(node.pulse(&text(&old)).await, accepted());
    assert!(node.storage.listed_spores(ALICE).await.unwrap().is_empty());
    let new = alice.spore("New", now() + 1000);
    assert_eq!(node.pulse(&text(&new)).await, accepted());
    let listed = node.storage.listed_spores(ALICE).await.unwrap();
    assert_eq!(listed, [hash(&new).to_string()]);
}

// ── Crawler ──

#[tokio::test]
async fn a_failed_synchronization_is_repeated() {
    retry_contract(Database::redb()).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires scripts/test-postgres.sh"]
async fn postgres_contract_failed_synchronization_is_repeated() {
    retry_contract(Database::postgres().await).await;
}

async fn retry_contract(database: Database) {
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    let (good, late) = (alice.spore("Good", now()), alice.spore("Late", now()));
    let gone = alice.spore("Gone", now());
    let taste = alice.taste(good.uri(), TasteVerdict::Sweet, now());
    let mycelium = alice.publish(&net, &[&good, &late, &gone], &[&taste]);
    net.answer(ALICE, &path(&late), wiremock::ResponseTemplate::new(503));
    net.answer(ALICE, &path(&gone), wiremock::ResponseTemplate::new(404));
    alice.serial = 0;
    let entry = alice.entry(&mycelium);
    let node = Node::new(&net, database.open().await).await;
    assert_eq!(node.pulse(&text(&entry)).await, accepted());
    assert_eq!(node.sync().await, 1);
    // What could be fetched is there. The rest waits.
    assert!(node.result(&spore_url(&good)).await.is_ok());
    let record = node.storage.domain(ALICE).await.unwrap().unwrap();
    assert_eq!(record.sync_failures, 1);
    assert_eq!(record.sync_error.as_deref(), Some("document_fetch_failed"));
    assert!(record.sync_at_epoch_ms.unwrap() > now());
    assert_eq!(node.sync().await, 0, "not before its time");
    // Repeating the notice does not shorten the wait.
    assert_eq!(node.pulse(&text(&entry)).await, duplicate());
    let waiting = node.storage.domain(ALICE).await.unwrap().unwrap();
    assert_eq!(waiting.sync_at_epoch_ms, record.sync_at_epoch_ms);
    drop(node);

    let node = Node::new(&net, database.open().await).await;
    alice.host(&net, &late);
    node.pipeline.sync_domain(&alice.domain).await.unwrap();
    assert!(node.result(&spore_url(&late)).await.is_ok());
    assert!(node.result(&spore_url(&gone)).await.is_err());
    let record = node.storage.domain(ALICE).await.unwrap().unwrap();
    assert_eq!((record.sync_at_epoch_ms, record.sync_failures), (None, 0));
    let url = format!("{}/tastes", spore_url(&good));
    assert_eq!(node.result(&url).await.unwrap()["counts"]["sweet"], 1);
    drop(node);
    database.finish().await;
}

#[tokio::test]
async fn the_crawler_takes_only_what_it_asked_for() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    let (asked, other) = (alice.spore("Asked", now()), alice.spore("Other", now()));
    alice.publish(&net, &[&asked], &[]);
    net.put(ALICE, &path(&asked), &text(&other));
    let node = Node::new(&net, database.open().await).await;
    node.pipeline.sync_domain(&alice.domain).await.unwrap();
    for spore in [&asked, &other] {
        assert!(node.result(&spore_url(spore)).await.is_err());
    }
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires scripts/test-postgres.sh"]
async fn postgres_contract_storage_failure_is_an_internal_error() {
    let database = Database::postgres().await;
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    alice.publish(&net, &[], &[]);
    let node = Node::new(&net, database.open().await).await;
    let Database::Postgres { url_secret, .. } = &database else {
        panic!("made as postgres")
    };
    let pool = sqlx::PgPool::connect(url_secret).await.unwrap();
    sqlx::query("DROP TABLE documents")
        .execute(&pool)
        .await
        .unwrap();
    let tool = alice.spore("Tool", now());
    assert_eq!(
        node.pulse(&text(&tool)).await,
        refused(500, "internal_error")
    );
    let result = node.result(&spore_url(&tool)).await;
    assert_eq!(result, Err((500, "internal_error".into())));
    drop(node);
    database.finish().await;
}

// ── Bonds ──

fn edge(from: &SpDoc, relation: &str, to: &SpDoc, depth: u32) -> Value {
    json!({"from": hash(from), "relation": relation, "to": hash(to), "depth": depth})
}

#[tokio::test]
async fn bonds_are_directed_edges_filtered_by_relation() {
    let database = Database::redb();
    let (_net, _alice, node, spores) = indexed(database.open().await, |alice| {
        let strain = alice.spore("Strain", now());
        let base = alice.bonded("Base", &[("follows", &strain)]);
        let tool = alice.bonded("Tool", &[("follows", &strain), ("spawned_from", &base)]);
        vec![strain, base, tool]
    })
    .await;
    let [strain, base, tool] = spores.as_slice() else {
        panic!("three spores")
    };
    let edges = async |spore: &SpDoc, query: &str| {
        let url = format!("{}/bonds?{query}", spore_url(spore));
        let mut result = node.result(&url).await.unwrap();
        assert_eq!(result["truncated"], json!(query.contains("max_depth=1")));
        result["edges"].take()
    };

    // The strain itself follows nothing, which must not hide the edge to it.
    let found = edges(tool, "direction=outbound&relation=follows").await;
    assert_eq!(found, json!([edge(tool, "follows", strain, 1)]));
    let found = edges(tool, "").await;
    let expected = json!([
        edge(tool, "follows", strain, 1),
        edge(tool, "spawned_from", base, 1),
        edge(base, "follows", strain, 2),
    ]);
    assert_eq!(found, expected);
    let both = "relation=follows&relation=spawned_from";
    assert_eq!(edges(tool, both).await, expected);
    let found = edges(tool, "relation=spawned_from").await;
    assert_eq!(found, json!([edge(tool, "spawned_from", base, 1)]));
    assert_eq!(edges(tool, "relation=absorbed_from").await, json!([]));
    assert_eq!(
        edges(tool, "max_depth=1").await.as_array().unwrap().len(),
        2
    );

    let inbound = edges(strain, "direction=inbound&relation=follows").await;
    let mut inbound: Vec<Value> = inbound.as_array().unwrap().clone();
    inbound.sort_by_key(|edge| edge["from"] == json!(hash(tool)));
    let expected = [
        edge(base, "follows", strain, 1),
        edge(tool, "follows", strain, 1),
    ];
    assert_eq!(inbound, expected);
}

#[tokio::test]
async fn bonds_describe_the_spores_that_are_known() {
    let database = Database::redb();
    let (_net, alice, node, spores) = indexed(database.open().await, |alice| {
        let unknown = alice.spore("Unknown", now());
        vec![alice.bonded("Tool", &[("spawned_from", &unknown)])]
    })
    .await;
    let tool = &spores[0];
    let url = format!("{}/bonds", spore_url(tool));
    let result = node.result(&url).await.unwrap();
    assert_eq!(result["edges"].as_array().unwrap().len(), 1);
    assert_eq!(
        result["spores"],
        json!([{
            "uri": tool.uri(),
            "domain": ALICE,
            "id": "tool",
            "name": "Tool",
            "synopsis": "Tool for tests",
            "intent": ["Testing"],
            "license": "MIT",
        }])
    );
    // Descendants of a spore that is not here can still be asked for.
    let unknown = tool.core().bonds[0].uri.hash().unwrap();
    let url = format!("/synapse/spore/{unknown}/bonds?direction=inbound");
    let result = node.result(&url).await.unwrap();
    assert_eq!(result["edges"][0]["from"], json!(hash(tool)));
    drop(alice);
}

#[tokio::test]
async fn the_configured_depth_is_the_limit() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    let mut chain = vec![alice.spore("0", now())];
    for index in 1..5 {
        let parent = chain.last().unwrap();
        let next = alice.bonded(&index.to_string(), &[("spawned_from", parent)]);
        chain.push(next);
    }
    alice.publish(&net, &chain.iter().collect::<Vec<_>>(), &[]);
    let config = config(|value| value["lineage"] = json!({"max_depth": 3}));
    let node = Node::with(&net, database.open().await, config).await;
    node.pipeline.sync_domain(&alice.domain).await.unwrap();
    for (query, depth, truncated) in [
        ("", 3, true),
        ("?max_depth=99", 3, true),
        ("?max_depth=2", 2, true),
    ] {
        let url = format!("{}/bonds{query}", spore_url(&chain[4]));
        let result = node.result(&url).await.unwrap();
        assert_eq!(result["edges"].as_array().unwrap().len(), depth);
        assert_eq!(result["truncated"], truncated);
    }
    let url = format!("{}/bonds", spore_url(&chain[2]));
    assert_eq!(node.result(&url).await.unwrap()["truncated"], false);
}

// ── Tastes ──

#[tokio::test]
async fn an_old_taste_does_not_replace_a_later_one() {
    let database = Database::redb();
    let net = Net::start().await;
    let (mut alice, mut bob) = (Author::new(ALICE), Author::new(BOB));
    let tool = alice.spore("Tool", now());
    alice.publish(&net, &[&tool], &[]);
    bob.publish(&net, &[], &[]);
    let node = Node::new(&net, database.open().await).await;
    node.pipeline.sync_domain(&alice.domain).await.unwrap();
    let start = now() - 1000;
    let safe = bob.taste(tool.uri(), TasteVerdict::Safe, start);
    let toxic = bob.taste(tool.uri(), TasteVerdict::Toxic, start + 10);
    let own = alice.taste(tool.uri(), TasteVerdict::Sweet, start);

    assert_eq!(node.pulse(&text(&toxic)).await, accepted());
    assert_eq!(node.pulse(&text(&safe)).await, accepted());
    assert_eq!(node.pulse(&text(&safe)).await, duplicate());
    assert_eq!(node.pulse(&text(&own)).await, accepted());
    let tastes = async |url: String| node.result(&url).await.unwrap();
    let result = tastes(format!("{}/tastes", spore_url(&tool))).await;
    assert_eq!(result["tastes"], json!([toxic.raw(), own.raw()]));
    let counts = json!({"sweet": 1, "fresh": 0, "safe": 0, "rotten": 0, "toxic": 1});
    assert_eq!(result["counts"], counts);

    // The limit shortens the list and not the counts.
    let result = tastes(format!("{}/tastes?limit=1", spore_url(&tool))).await;
    assert_eq!(result["tastes"].as_array().unwrap().len(), 1);
    assert_eq!(result["counts"], counts);

    let about_domain = bob.taste(
        &CmnUri::for_domain(alice.domain.clone()),
        TasteVerdict::Fresh,
        now(),
    );
    assert_eq!(node.pulse(&text(&about_domain)).await, accepted());
    let result = tastes(format!("/synapse/cmn/{ALICE}/tastes")).await;
    assert_eq!(result["counts"]["fresh"], 1);
    assert_eq!(result["counts"]["toxic"], 1);
}

// ── The API as a whole ──

#[tokio::test]
async fn health_names_the_modules_that_run() {
    let database = Database::redb();
    let net = Net::start().await;
    let instance = Bond::new(
        BondRelation::Follows,
        CmnUri::parse(&format!("cmn://cmn.dev/{}", Hash::of(b"strain-service"))).unwrap(),
    );
    let config = config(|value| value["bonds"] = json!([instance]));
    let node = Node::with(&net, database.open().await, config).await;
    let health = node.result("/health").await.unwrap();
    assert_eq!(health["capabilities"], json!(["synapse"]));
    let bonds = health["bonds"].as_array().unwrap();
    assert_eq!(bonds.len(), 2);
    assert_eq!(bonds[0]["id"], "strain-synapse");
    assert_eq!(bonds[1], json!(instance));
}

#[tokio::test]
async fn disabled_modules_answer_in_the_envelope() {
    let database = Database::redb();
    let net = Net::start().await;
    let node = Node::new(&net, database.open().await).await;
    for (url, code) in [
        ("/synapse/search?q=tool", "search_unavailable"),
        ("/synapse/search", "search_unavailable"),
        ("/synapse/nostr", "relay_unavailable"),
        ("/synapse/admin/status", "admin_unavailable"),
    ] {
        let (status, body) = node.get(url).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{url}");
        assert_eq!(body["error"]["code"], code);
        assert_eq!(body["error"]["retryable"], false);
    }
}

#[tokio::test]
async fn errors_of_the_router_are_in_the_envelope() {
    let database = Database::redb();
    let net = Net::start().await;
    let config = config(|value| value["pulse"] = json!({"max_body_bytes": 16}));
    let node = Node::with(&net, database.open().await, config).await;
    assert_eq!(
        node.result("/nothing").await,
        Err((404, "route_not_found".into()))
    );
    assert_eq!(
        node.pulse(&"x".repeat(17)).await,
        refused(413, "body_too_large")
    );
    let result = node.result("/synapse/spore/%ff").await;
    assert_eq!(result, Err((400, "request_invalid".into())));
    let request = Request::get("/synapse/pulse").body(Body::empty()).unwrap();
    let (status, headers, body) = node.send(request).await;
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(headers[header::ALLOW], "POST");
    assert_eq!(headers[header::CONTENT_TYPE], "application/json");
    assert_eq!(body["error"]["code"], "method_not_allowed");
    let url = format!("/synapse/spore/{}/bonds?relations=follows", Hash::of(b"x"));
    assert_eq!(
        node.result(&url).await,
        Err((400, "parameter_invalid".into()))
    );
}

#[tokio::test]
async fn a_limited_request_says_when_to_return() {
    let database = Database::redb();
    let net = Net::start().await;
    let config = config(|value| value["rate_limit"] = json!({"requests_per_second": 1}));
    let node = Node::with(&net, database.open().await, config).await;
    let mut limited = None;
    // The second can change between two requests, but not between all of them.
    for _ in 0..10 {
        let request = Request::get("/health").body(Body::empty()).unwrap();
        let (status, headers, body) = node.send(request).await;
        if status == StatusCode::TOO_MANY_REQUESTS {
            limited = Some((headers, body));
        }
    }
    let (headers, body) = limited.unwrap();
    assert_eq!(headers[header::RETRY_AFTER], "1");
    assert_eq!(body["error"]["code"], "rate_limited");
}

#[tokio::test]
async fn the_admin_status_needs_the_token() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    alice.publish(&net, &[&alice.spore("Tool", now())], &[]);
    let config = config(|value| value["admin_token_secret"] = json!("s3cret"));
    let node = Node::with(&net, database.open().await, config).await;
    node.pipeline.sync_domain(&alice.domain).await.unwrap();
    let ask = async |token: Option<&str>| {
        let mut request = Request::get("/synapse/admin/status");
        if let Some(token) = token {
            request = request.header(header::AUTHORIZATION, token);
        }
        node.send(request.body(Body::empty()).unwrap()).await
    };
    for token in [None, Some("Bearer wrong"), Some("s3cret"), Some("Bearer ")] {
        assert_eq!(ask(token).await.0, StatusCode::UNAUTHORIZED);
    }
    let (status, _, body) = ask(Some("Bearer s3cret")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["result"]["counts"]["spores"], 1);
    assert_eq!(body["result"]["domains"][0]["domain"], ALICE);
    assert_eq!(body["result"]["queues"]["search_index"], 1);
}

/// The contract is what the client in cmn-substrate reads.
#[tokio::test]
async fn the_client_of_the_library_understands_the_answers() {
    use substrate::client::synapse::SynapseClient;

    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    let base = alice.spore("Base", now());
    let tool = alice.bonded("Tool", &[("spawned_from", &base)]);
    let taste = alice.taste(tool.uri(), TasteVerdict::Fresh, now());
    let mycelium = alice.publish(&net, &[&base], &[]);
    let node = Node::new(&net, database.open().await).await;
    node.pipeline.sync_domain(&alice.domain).await.unwrap();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let router = create_router(Arc::clone(&node.state));
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let client = SynapseClient::new(net.client(), &format!("http://{address}"), None);

    let receipt = client.pulse(tool.raw()).await.unwrap();
    assert_eq!(
        (receipt.status.as_str(), &receipt.uri),
        ("accepted", tool.uri())
    );
    let receipt = client.pulse(tool.raw()).await.unwrap();
    assert_eq!(receipt.status, "duplicate");
    client.pulse(taste.raw()).await.unwrap();

    let stored = client.spore(&hash(&tool)).await.unwrap();
    assert_eq!(stored.document, *tool.raw());
    assert_eq!(stored.hosts, [alice.domain.clone()]);
    CheckedCapsule::<SporeCore>::check(stored.document, Some(tool.uri())).unwrap();
    let stored = client.mycelium(&hash(&mycelium)).await.unwrap();
    assert_eq!(stored.document, *mycelium.raw());
    assert_eq!(
        client.taste(&hash(&taste)).await.unwrap().document,
        *taste.raw()
    );
    let entry = client.domain_entry(&alice.domain).await.unwrap();
    assert!(VerifiedDomain::verify(entry.document, &alice.domain).is_ok());

    let relations = [BondRelation::SpawnedFrom];
    let bonds = client
        .bonds(&hash(&tool), BondDirection::Outbound, &relations, 5)
        .await
        .unwrap();
    assert_eq!(bonds.edges.len(), 1);
    assert_eq!(
        (&bonds.edges[0].from, &bonds.edges[0].to),
        (&hash(&tool), &hash(&base))
    );
    assert!(!bonds.truncated);
    assert_eq!(bonds.spores.len(), 2);

    let reports = client.spore_tastes(&hash(&tool)).await.unwrap();
    assert_eq!(reports.tastes, [taste.raw().clone()]);
    assert_eq!(reports.counts[&TasteVerdict::Fresh], 1);
    let error = client.spore(&Hash::of(b"missing")).await.unwrap_err();
    assert_eq!(error.http_status(), Some(404));
    server.abort();
}

#[tokio::test]
async fn nostr_and_http_share_one_way_in() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    alice.publish(&net, &[], &[]);
    let node = Node::new(&net, database.open().await).await;
    let tool = text(&alice.spore("Tool", now()));
    let receipt = node
        .pipeline
        .ingest(tool.as_bytes(), Channel::Nostr, None)
        .await
        .unwrap();
    assert_eq!(receipt.status, synapse::ingest::Status::Accepted);
    assert_eq!(node.pulse(&tool).await, duplicate());
}
