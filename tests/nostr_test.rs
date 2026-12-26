//! The relay of a node, over a real WebSocket.
#![cfg(all(feature = "nostr", feature = "redb"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod support;

use futures::{SinkExt, StreamExt};
use nostr_sdk::prelude::{Event, EventBuilder, FinalizeEvent, Keys, Kind, Tag, Timestamp};
use serde_json::{Value, json};
use std::path::Path;
use std::time::Duration;
use substrate::*;
use support::*;
use synapse::storage::DocumentKind;
use tokio_tungstenite::tungstenite::{Message, protocol::frame::coding::CloseCode};

const PATIENCE: Duration = Duration::from_secs(10);

fn with_nostr(change: impl FnOnce(&mut Value)) -> std::sync::Arc<synapse::config::AppConfig> {
    config(|value| {
        value["nostr"] = json!({"enabled": true});
        change(value);
    })
}

/// A node that listens, with one published author.
struct Relay {
    node: Node,
    url: String,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl Relay {
    async fn start(net: &Net, database: &Database, change: impl FnOnce(&mut Value)) -> Self {
        let node = Node::with(net, database.open().await, with_nostr(change)).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}/synapse/nostr", listener.local_addr().unwrap());
        let router = node.router.clone();
        let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self { node, url, server }
    }

    async fn connect(&self) -> Client {
        Client(tokio_tungstenite::connect_async(&self.url).await.unwrap().0)
    }

    fn bridge(&self) -> &synapse::nostr::NostrBridge {
        self.node.nostr.as_ref().unwrap()
    }

    fn event<C: Core>(&self, document: &Signed<Document<C>>) -> Event {
        let kind = match C::URI_KIND {
            CmnUriKind::Spore => DocumentKind::Spore,
            CmnUriKind::Mycelium => DocumentKind::Mycelium,
            _ => DocumentKind::Taste,
        };
        self.bridge()
            .build_event(kind, document.uri(), &text(document))
            .unwrap()
    }

    async fn history(&self) -> Vec<Event> {
        self.bridge().history(usize::MAX, |_| true).await
    }
}

struct Client(
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
);

impl Client {
    async fn send(&mut self, message: Value) {
        let message = Message::Text(message.to_string().into());
        self.0.send(message).await.unwrap();
    }

    async fn next(&mut self) -> Message {
        let message = tokio::time::timeout(PATIENCE, self.0.next()).await;
        message.expect("an answer in time").unwrap().unwrap()
    }

    async fn json(&mut self) -> Value {
        match self.next().await {
            Message::Text(text) => serde_json::from_str(&text).unwrap(),
            other => panic!("expected text, got {other:?}"),
        }
    }

    /// Whether the relay took the event, and its reason.
    async fn publish(&mut self, event: &Event) -> (bool, String) {
        self.send(json!(["EVENT", event])).await;
        let answer = self.json().await;
        assert_eq!(answer[0], "OK");
        assert_eq!(answer[1], event.id.to_hex());
        let reason = answer[3].as_str().unwrap().to_owned();
        (answer[2].as_bool().unwrap(), reason)
    }

    /// Ids of the stored events that match.
    async fn request(&mut self, id: &str, filters: &[Value]) -> Vec<String> {
        let mut message = vec![json!("REQ"), json!(id)];
        message.extend_from_slice(filters);
        self.send(Value::Array(message)).await;
        let mut found = Vec::new();
        loop {
            let answer = self.json().await;
            assert_eq!(answer[1], id);
            match answer[0].as_str().unwrap() {
                "EVENT" => found.push(answer[2]["id"].as_str().unwrap().to_owned()),
                "EOSE" => return found,
                other => panic!("unexpected {other}: {answer}"),
            }
        }
    }
}

fn accepted_event() -> (bool, String) {
    (true, String::new())
}

fn raw_event(content: impl Into<String>, topic: &str, created_at: u64) -> Event {
    EventBuilder::new(Kind::Custom(30078), content)
        .tag(Tag::hashtag(topic))
        .custom_created_at(Timestamp::from(created_at))
        .finalize(&Keys::generate())
        .unwrap()
}

#[tokio::test]
async fn events_carry_the_document_text_and_its_names() {
    let database = Database::redb();
    let net = Net::start().await;
    let relay = Relay::start(&net, &database, |_| ()).await;
    let alice = Author::new(ALICE);
    let tool = alice.spore("Tool", now());
    let mycelium = alice.mycelium(&[&tool], &[], now());
    let taste = alice.taste(tool.uri(), TasteVerdict::Safe, now());
    for (event, uri, topic, content) in [
        (relay.event(&tool), tool.uri(), "cmn-spore", text(&tool)),
        (
            relay.event(&mycelium),
            mycelium.uri(),
            "cmn-mycelium",
            text(&mycelium),
        ),
        (relay.event(&taste), taste.uri(), "cmn-taste", text(&taste)),
    ] {
        assert_eq!(event.kind, Kind::Custom(30078));
        assert_eq!(event.content, content);
        event.verify().unwrap();
        let uri_text = uri.to_string();
        let tags: Vec<Vec<String>> = event.tags.iter().map(|t| t.as_slice().to_vec()).collect();
        for (name, value) in [
            ("d", uri_text.as_str()),
            ("uri", &uri_text),
            ("t", topic),
            ("domain", ALICE),
            ("hash", uri.hash().unwrap().as_str()),
        ] {
            assert!(
                tags.contains(&vec![name.to_owned(), value.to_owned()]),
                "{name}"
            );
        }
    }
}

#[tokio::test]
async fn a_pulse_over_http_reaches_subscribers_and_history() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    alice.publish(&net, &[], &[]);
    let relay = Relay::start(&net, &database, |_| ()).await;
    let mut subscriber = relay.connect().await;
    assert!(
        subscriber
            .request("live", &[json!({"#t": ["cmn-spore", "cmn-taste"]})])
            .await
            .is_empty()
    );

    let tool = alice.spore("Tool", now());
    let taste = alice.taste(tool.uri(), TasteVerdict::Toxic, now());
    for document in [text(&tool), text(&taste)] {
        assert_eq!(relay.node.pulse(&document).await, accepted());
        let live = subscriber.json().await;
        assert_eq!((&live[0], &live[1]), (&json!("EVENT"), &json!("live")));
        assert_eq!(live[2]["content"], document);
    }
    // A duplicate is not announced again.
    assert_eq!(relay.node.pulse(&text(&tool)).await, duplicate());
    assert_eq!(relay.history().await.len(), 2);
}

#[tokio::test]
async fn an_ended_subscription_gets_nothing() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    alice.publish(&net, &[], &[]);
    let relay = Relay::start(&net, &database, |_| ()).await;
    let mut client = relay.connect().await;
    client.request("ended", &[json!({})]).await;
    client.request("kept", &[json!({})]).await;
    client.send(json!(["CLOSE", "ended"])).await;
    // The answer shows that the relay has read the message before it.
    client.request("other", &[json!({"kinds": [1]})]).await;
    for name in ["A", "B"] {
        let spore = alice.spore(name, now());
        assert_eq!(relay.node.pulse(&text(&spore)).await, accepted());
        assert_eq!(client.json().await[1], "kept");
    }
}

#[tokio::test]
async fn submitted_events_are_verified_like_a_pulse() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    alice.publish(&net, &[], &[]);
    let relay = Relay::start(&net, &database, |_| ()).await;
    let mut client = relay.connect().await;
    let tool = alice.spore("Tool", now());
    let event = relay.event(&tool);
    assert_eq!(client.publish(&event).await, accepted_event());
    let again = (true, "duplicate: already stored".to_owned());
    assert_eq!(client.publish(&event).await, again);
    // Another event with the same document.
    let other = raw_event(text(&tool), "cmn-spore", 1000);
    assert_eq!(client.publish(&other).await, accepted_event());
    let url = format!("/synapse/spore/{}", hash(&tool));
    let served = relay.node.result(&url).await.unwrap();
    assert_eq!(served["document"], *tool.raw());

    let taste = alice.taste(tool.uri(), TasteVerdict::Sweet, now());
    assert_eq!(client.publish(&relay.event(&taste)).await, accepted_event());
    let result = relay.node.result(&format!("{url}/tastes")).await.unwrap();
    assert_eq!(result["counts"]["sweet"], 1);
    assert_eq!(relay.history().await.len(), 3);
}

#[tokio::test]
async fn refused_events_leave_nothing_behind() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    alice.publish(&net, &[], &[]);
    let limit = json!({"max_body_bytes": 65536});
    let relay = Relay::start(&net, &database, |value| value["pulse"] = limit).await;
    let mut live = relay.bridge().subscribe();
    let mut client = relay.connect().await;
    let tool = alice.spore("Tool", now());
    let mut tampered = tool.raw().clone();
    tampered["capsule"]["core"]["synopsis"] = json!("changed after signing");
    let wrong_kind = EventBuilder::new(Kind::Custom(1), text(&tool))
        .tag(Tag::hashtag("cmn-spore"))
        .finalize(&Keys::generate())
        .unwrap();
    for event in [
        raw_event(tampered.to_string(), "cmn-spore", 1000),
        raw_event("not JSON", "cmn-spore", 1000),
        raw_event("x".repeat(65537), "cmn-spore", 1000),
        // Subscribers of a topic would get something else.
        raw_event(text(&tool), "cmn-taste", 1000),
        raw_event(text(&tool), "other", 1000),
        wrong_kind,
    ] {
        let (accepted, reason) = client.publish(&event).await;
        assert!(!accepted);
        assert_eq!(reason, "invalid: CMN verification failed");
    }
    let mut forged = json!(relay.event(&tool));
    forged["content"] = json!("{}");
    client.send(json!(["EVENT", forged])).await;
    assert_eq!(client.json().await[2], false);

    assert!(live.try_recv().is_err());
    assert!(relay.history().await.is_empty());
    assert!(relay.node.storage.nostr_events().await.unwrap().is_empty());
    let url = format!("/synapse/spore/{}", hash(&tool));
    assert!(relay.node.result(&url).await.is_err());
}

#[tokio::test]
async fn an_unreachable_domain_is_told_apart_from_an_invalid_event() {
    let database = Database::redb();
    let net = Net::start().await;
    net.answer(ALICE, ENTRY, wiremock::ResponseTemplate::new(503));
    let relay = Relay::start(&net, &database, |_| ()).await;
    let mut client = relay.connect().await;
    let mut alice = Author::new(ALICE);
    let event = relay.event(&alice.spore("Tool", now()));
    let (accepted, reason) = client.publish(&event).await;
    assert!(!accepted);
    assert_eq!(
        reason,
        "error: domain verification unavailable; retry later"
    );
    assert!(relay.history().await.is_empty());
    alice.publish(&net, &[], &[]);
    assert_eq!(client.publish(&event).await, accepted_event());
}

#[tokio::test]
async fn a_replaced_mycelium_is_refused() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    let time = now() - 1000;
    let current = alice.mycelium(&[], &[], time);
    alice.publish_mycelium(&net, &current);
    let relay = Relay::start(&net, &database, |_| ()).await;
    let mut client = relay.connect().await;
    assert_eq!(
        client.publish(&relay.event(&current)).await,
        accepted_event()
    );
    let old = alice.mycelium(&[], &[], time - 1000);
    let (accepted, reason) = client.publish(&relay.event(&old)).await;
    assert!(!accepted);
    assert_eq!(reason, "invalid: replaced by a newer document");
}

/// Put events into the database before the node starts.
async fn seed(database: &Database, events: &[Event]) {
    let storage = database.open().await;
    for event in events {
        let (id, text) = (event.id.to_hex(), serde_json::to_string(event).unwrap());
        storage
            .change_nostr_events(Some((&id, &text)), &[])
            .await
            .unwrap();
    }
}

fn ids<'a>(events: impl IntoIterator<Item = &'a Event>) -> Vec<String> {
    events.into_iter().map(|event| event.id.to_hex()).collect()
}

#[tokio::test]
async fn a_limit_selects_the_newest_events() {
    let database = Database::redb();
    let net = Net::start().await;
    // Not received in the order in which they were made.
    let events = [30, 10, 40, 20].map(|time| raw_event("{}", "cmn-spore", time));
    seed(&database, &events).await;
    let relay = Relay::start(&net, &database, |_| ()).await;
    let mut client = relay.connect().await;
    let newest_first = ids([&events[2], &events[0], &events[3], &events[1]]);
    assert_eq!(client.request("all", &[json!({})]).await, newest_first);
    let two = client.request("two", &[json!({"limit": 2})]).await;
    assert_eq!(two, newest_first[..2]);
    assert!(
        client
            .request("none", &[json!({"limit": 0})])
            .await
            .is_empty()
    );
    let since = client
        .request("since", &[json!({"since": 20, "until": 30})])
        .await;
    assert_eq!(since, newest_first[1..3]);
}

#[tokio::test]
async fn several_filters_are_alternatives() {
    let database = Database::redb();
    let net = Net::start().await;
    let spores = [10, 30].map(|time| raw_event("{}", "cmn-spore", time));
    let tastes = [20, 40].map(|time| raw_event("{}", "cmn-taste", time));
    seed(&database, &spores).await;
    seed(&database, &tastes).await;
    let relay = Relay::start(&net, &database, |_| ()).await;
    let mut client = relay.connect().await;
    let (spore, taste) = (json!({"#t": ["cmn-spore"]}), json!({"#t": ["cmn-taste"]}));
    let both = client.request("both", &[spore.clone(), taste]).await;
    assert_eq!(both, ids([&tastes[1], &spores[1], &tastes[0], &spores[0]]));
    // Each filter has its own limit, and no event comes twice.
    let last = json!({"limit": 1, "#t": ["cmn-spore"]});
    let by_id = json!({"ids": ids([&spores[1], &tastes[0]])});
    let found = client.request("limited", &[last, by_id]).await;
    assert_eq!(found, ids([&spores[1], &tastes[0]]));
    let author = json!({"authors": [tastes[0].pubkey.to_hex()]});
    assert_eq!(client.request("author", &[author]).await, ids([&tastes[0]]));

    client
        .send(json!(["REQ", "bad", spore, {"ids": "x"}]))
        .await;
    assert_eq!(
        client.json().await,
        json!(["CLOSED", "bad", "invalid: malformed filter"])
    );
}

#[tokio::test]
async fn history_and_subscriptions_are_limited() {
    use synapse::relay::{DEFAULT_HISTORY_LIMIT, MAX_SUBSCRIPTIONS};

    let database = Database::redb();
    let net = Net::start().await;
    let events: Vec<Event> = (0..DEFAULT_HISTORY_LIMIT as u64 + 20)
        .map(|time| raw_event("{}", "cmn-spore", time))
        .collect();
    seed(&database, &events).await;
    let relay = Relay::start(&net, &database, |_| ()).await;
    let mut client = relay.connect().await;
    let found = client.request("0", &[json!({})]).await;
    assert_eq!(found.len(), DEFAULT_HISTORY_LIMIT);
    for index in 1..MAX_SUBSCRIPTIONS {
        client
            .request(&index.to_string(), &[json!({"limit": 0})])
            .await;
    }
    client.send(json!(["REQ", "overflow", {"limit": 0}])).await;
    let answer = client.json().await;
    assert_eq!(
        (&answer[0], &answer[1]),
        (&json!("CLOSED"), &json!("overflow"))
    );
}

#[tokio::test]
async fn a_reader_that_falls_behind_is_disconnected_and_others_are_not() {
    let database = Database::redb();
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    alice.publish(&net, &[], &[]);
    let events: Vec<Event> = (0..120)
        .map(|time| raw_event("x".repeat(128 * 1024), "cmn-spore", time))
        .collect();
    seed(&database, &events).await;
    let relay = Relay::start(&net, &database, |_| ()).await;
    let mut stopped = relay.connect().await;
    stopped.send(json!(["REQ", "slow", {}])).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut client = relay.connect().await;
    let event = relay.event(&alice.spore("Tool", now()));
    assert_eq!(client.publish(&event).await, accepted_event());
    let closed = tokio::time::timeout(PATIENCE, async {
        // Let the relay give up before reading what it had sent until then.
        tokio::time::sleep(Duration::from_secs(4)).await;
        loop {
            match stopped.0.next().await {
                Some(Ok(Message::Close(Some(frame)))) => return Some(frame.code),
                Some(Ok(_)) => {}
                _ => return None,
            }
        }
    });
    let code = closed.await.expect("the relay ends the connection");
    assert!(code.is_none_or(|code| code == CloseCode::Again));
}

#[tokio::test]
async fn the_history_survives_a_restart_within_its_capacity() {
    history_contract(Database::redb()).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires scripts/test-postgres.sh"]
async fn postgres_contract_history_survives_a_restart_within_its_capacity() {
    history_contract(Database::postgres().await).await;
}

async fn history_contract(database: Database) {
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    alice.publish(&net, &[], &[]);
    let three = json!({"enabled": true, "max_events": 3});
    let relay = Relay::start(&net, &database, |value| value["nostr"] = three).await;
    let mut sent = Vec::new();
    for index in 0..5 {
        let event = relay.event(&alice.spore(&index.to_string(), now()));
        let receipt = relay.bridge().receive(&event, &relay.node.pipeline).await;
        assert!(receipt.unwrap());
        sent.push(event);
    }
    let stored = async |relay: &Relay| {
        let events = relay.node.storage.nostr_events().await.unwrap();
        events.into_iter().map(|(id, _)| id).collect::<Vec<_>>()
    };
    assert_eq!(stored(&relay).await, ids(&sent[2..]));
    assert_eq!(relay.history().await.len(), 3);
    drop(relay);
    // The server task gives up the database when it has ended.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let two = json!({"enabled": true, "max_events": 2});
    let relay = Relay::start(&net, &database, |value| value["nostr"] = two).await;
    assert_eq!(stored(&relay).await, ids(&sent[3..]));
    let last = relay.bridge().receive(&sent[4], &relay.node.pipeline).await;
    assert!(!last.unwrap(), "known since before the restart");
    drop(relay);
    tokio::time::sleep(Duration::from_millis(200)).await;
    database.finish().await;
}

#[tokio::test]
async fn the_identity_is_kept() {
    let directory = tempfile::tempdir().unwrap();
    let net = Net::start().await;
    let tool = Author::new(ALICE).spore("Tool", now());
    let identity = async |database: &Database, key_store: &str| {
        let nostr = json!({"enabled": true, "key_store": key_store});
        let config = with_nostr(|value| value["nostr"] = nostr);
        let node = Node::with(&net, database.open().await, config).await;
        let bridge = node.nostr.as_ref().unwrap();
        let event = bridge.build_event(DocumentKind::Spore, tool.uri(), &text(&tool));
        event.unwrap().pubkey
    };
    let database = Database::redb();
    let stored = identity(&database, "storage").await;
    assert_eq!(identity(&database, "storage").await, stored);
    let path = directory.path().join("nostr.nsec");
    let key_store = format!("file:{}", path.display());
    let from_file = identity(&database, &key_store).await;
    assert_ne!(from_file, stored);
    assert_eq!(identity(&Database::redb(), &key_store).await, from_file);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = Path::new(&path).metadata().unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
}

#[tokio::test]
async fn nodes_exchange_documents_through_their_relays() {
    let (first_db, second_db) = (Database::redb(), Database::redb());
    let net = Net::start().await;
    let mut alice = Author::new(ALICE);
    alice.publish(&net, &[], &[]);
    let first = Relay::start(&net, &first_db, |_| ()).await;
    let early = alice.spore("Early", now());
    assert_eq!(first.node.pulse(&text(&early)).await, accepted());

    // The second one reads from the first, and forwards to it.
    let url = first.url.clone();
    let second = Relay::start(&net, &second_db, |value| {
        value["nostr"] = json!({
            "enabled": true, "relays": [url], "subscribe": true, "forward_pulse": true
        });
    })
    .await;
    let (stop, stopped) = tokio::sync::broadcast::channel(1);
    let bridge = second.node.nostr.clone().unwrap();
    let pipeline = second.node.pipeline.clone();
    let listener = tokio::spawn(async move { bridge.run_listener(&pipeline, stopped).await });

    let arrives = async |relay: &Relay, kind: &str, hash: Hash, document: &Value| {
        let url = format!("/synapse/{kind}/{hash}");
        for _ in 0..200 {
            if let Ok(result) = relay.node.result(&url).await {
                assert_eq!(result["document"], *document);
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{kind} did not arrive");
    };
    arrives(&second, "spore", hash(&early), early.raw()).await;
    let late = alice.bonded("Late", &[("spawned_from", &early)]);
    assert_eq!(first.node.pulse(&text(&late)).await, accepted());
    arrives(&second, "spore", hash(&late), late.raw()).await;
    let url = format!("/synapse/spore/{}/bonds?direction=inbound", hash(&early));
    let bonds = second.node.result(&url).await.unwrap();
    assert_eq!(bonds["edges"][0]["from"], json!(hash(&late)));

    let taste = alice.taste(late.uri(), TasteVerdict::Rotten, now());
    assert_eq!(second.node.pulse(&text(&taste)).await, accepted());
    arrives(&first, "taste", hash(&taste), taste.raw()).await;
    stop.send(()).unwrap();
    listener.await.unwrap().unwrap();
}
