//! A Nostr relay for CMN events (NIP-01).
//!
//! - `EVENT`: verify the document, keep the event, and pass it to subscribers.
//! - `REQ`: subscribe with one or more filters, starting with the newest matches.
//! - `CLOSE`: end a subscription.

use crate::ingest::Pipeline;
use crate::nostr::NostrBridge;
use axum::extract::ws::{Message, WebSocket};
use futures::{SinkExt, StreamExt};
use nostr_sdk::prelude::*;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::{RwLock, broadcast, mpsc};
use tracing::warn;

/// A NIP-01 filter that also takes the longer tag names of CMN events:
/// `#domain`, `#uri`, and `#hash`.
#[derive(Clone)]
struct CmnFilter {
    standard: Filter,
    tags: Vec<(String, Vec<String>)>,
}

type Filters = Vec<CmnFilter>;

/// Bound each connection independently; history sends wait only after releasing storage locks.
pub const DEFAULT_HISTORY_LIMIT: usize = 256;
pub const MAX_HISTORY_LIMIT: usize = 1024;
pub const MAX_SUBSCRIPTIONS: usize = 32;
const MAX_FILTERS: usize = 16;
const SEND_QUEUE_CAPACITY: usize = 64;
const SEND_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

async fn send_message(sender: &mpsc::Sender<String>, message: Value) -> bool {
    matches!(
        tokio::time::timeout(SEND_TIMEOUT, sender.send(message.to_string())).await,
        Ok(Ok(()))
    )
}

async fn forward_events(
    mut events: broadcast::Receiver<Event>,
    subscriptions: Arc<RwLock<HashMap<String, Filters>>>,
    sender: mpsc::Sender<String>,
    stop: tokio::sync::watch::Sender<bool>,
) {
    loop {
        match events.recv().await {
            Ok(event) => {
                let matching: Vec<String> = {
                    let subscriptions = subscriptions.read().await;
                    subscriptions
                        .iter()
                        .filter(|(_, filters)| matches_any(&event, filters))
                        .map(|(id, _)| id.clone())
                        .collect()
                };
                for id in matching {
                    if sender
                        .try_send(serde_json::json!(["EVENT", id, &event]).to_string())
                        .is_err()
                    {
                        let _ = stop.send(true);
                        return;
                    }
                }
            }
            Err(broadcast::error::RecvError::Lagged(missed_count)) => {
                warn!(
                    missed_count,
                    "Closing lagged relay connection; client must resubscribe"
                );
                let _ = stop.send(true);
                return;
            }
            Err(broadcast::error::RecvError::Closed) => {
                let _ = stop.send(true);
                return;
            }
        }
    }
}

/// Handle a single WebSocket connection as a NIP-01 relay.
pub async fn handle_connection(ws: WebSocket, bridge: Arc<NostrBridge>, pipeline: Arc<Pipeline>) {
    let (mut ws_tx, mut ws_rx) = ws.split();
    let (send_tx, mut send_rx) = mpsc::channel::<String>(SEND_QUEUE_CAPACITY);
    let (stop_tx, mut writer_stop) = tokio::sync::watch::channel(false);
    let mut connection_stop = stop_tx.subscribe();
    let writer_signal = stop_tx.clone();
    let mut writer_handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = writer_stop.changed() => {
                    let close = axum::extract::ws::CloseFrame { code: 1013, reason: "relay stream interrupted; resubscribe".into() };
                    let _ = tokio::time::timeout(SEND_TIMEOUT, ws_tx.send(Message::Close(Some(close)))).await;
                    break;
                }
                message = send_rx.recv() => {
                    let Some(text) = message else { break; };
                    if !matches!(tokio::time::timeout(SEND_TIMEOUT, ws_tx.send(Message::Text(text.into()))).await, Ok(Ok(()))) {
                        let _ = writer_signal.send(true);
                        break;
                    }
                }
            }
        }
    });
    let subscriptions: Arc<RwLock<HashMap<String, Filters>>> =
        Arc::new(RwLock::new(HashMap::new()));
    let forward_handle = tokio::spawn(forward_events(
        bridge.subscribe(),
        subscriptions.clone(),
        send_tx.clone(),
        stop_tx.clone(),
    ));
    loop {
        let message = tokio::select! {
            _ = connection_stop.changed() => break,
            message = ws_rx.next() => message,
        };
        let Some(Ok(message)) = message else {
            break;
        };
        let text = match message {
            Message::Text(text) => text,
            Message::Close(_) => break,
            _ => continue,
        };
        let parsed: Value = match serde_json::from_str(&text) {
            Ok(value) => value,
            Err(_) => {
                if !send_message(&send_tx, serde_json::json!(["NOTICE", "Invalid JSON"])).await {
                    break;
                }
                continue;
            }
        };
        let Some(array) = parsed.as_array() else {
            continue;
        };
        match array.first().and_then(Value::as_str) {
            Some("EVENT") if array.len() >= 2 => {
                let acknowledgement = handle_event(&array[1], &bridge, &pipeline).await;
                if !send_message(&send_tx, acknowledgement).await {
                    break;
                }
            }
            Some("REQ") if array.len() >= 3 => {
                let Some(id) = array[1].as_str() else {
                    continue;
                };
                if id.len() > 128 {
                    if !send_message(
                        &send_tx,
                        serde_json::json!(["CLOSED", id, "invalid: subscription id too long"]),
                    )
                    .await
                    {
                        break;
                    }
                    continue;
                }
                let parsed: Option<Filters> = array[2..].iter().map(parse_filter).collect();
                let refusal = match &parsed {
                    None => Some("invalid: malformed filter"),
                    Some(filters) if filters.len() > MAX_FILTERS => {
                        Some("restricted: too many filters")
                    }
                    Some(_) => None,
                };
                if let Some(reason) = refusal {
                    if !send_message(&send_tx, serde_json::json!(["CLOSED", id, reason])).await {
                        break;
                    }
                    continue;
                }
                let filters = parsed.unwrap_or_default();
                let accepted = {
                    let mut subscriptions = subscriptions.write().await;
                    if subscriptions.contains_key(id) || subscriptions.len() < MAX_SUBSCRIPTIONS {
                        subscriptions.insert(id.to_string(), filters.clone());
                        true
                    } else {
                        false
                    }
                };
                if !accepted {
                    if !send_message(
                        &send_tx,
                        serde_json::json!(["CLOSED", id, "restricted: too many subscriptions"]),
                    )
                    .await
                    {
                        break;
                    }
                    continue;
                }
                let history = stored_events(&bridge, &filters).await;
                let mut sent = true;
                for event in history {
                    if !send_message(&send_tx, serde_json::json!(["EVENT", id, event])).await {
                        sent = false;
                        break;
                    }
                }
                if !sent || !send_message(&send_tx, serde_json::json!(["EOSE", id])).await {
                    break;
                }
            }
            Some("CLOSE") if array.len() >= 2 => {
                if let Some(id) = array[1].as_str() {
                    subscriptions.write().await.remove(id);
                }
            }
            _ => {}
        }
    }
    let _ = stop_tx.send(true);
    forward_handle.abort();
    if tokio::time::timeout(SEND_TIMEOUT, &mut writer_handle)
        .await
        .is_err()
    {
        writer_handle.abort();
    }
}

/// Answer an event with an acknowledgement that does not quote the verifier.
async fn handle_event(event: &Value, bridge: &NostrBridge, pipeline: &Pipeline) -> Value {
    let id = event.get("id").and_then(Value::as_str).unwrap_or("");
    let acknowledge = |accepted, reason| serde_json::json!(["OK", id, accepted, reason]);
    let Ok(event) = Event::from_json(event.to_string()) else {
        return acknowledge(false, "invalid: malformed Nostr event");
    };
    match bridge.receive(&event, pipeline).await {
        Ok(true) => acknowledge(true, ""),
        Ok(false) => acknowledge(true, "duplicate: already stored"),
        Err(error) => {
            warn!(error = %error, "Refused a relay event");
            acknowledge(
                false,
                match (error.http_status(), error.is_retryable()) {
                    (500, _) => "error: storage unavailable; retry later",
                    (_, true) => "error: domain verification unavailable; retry later",
                    (409, _) => "invalid: replaced by a newer document",
                    _ => "invalid: CMN verification failed",
                },
            )
        }
    }
}

/// Matches of all filters, each with its own limit, newest first and without repeats.
async fn stored_events(bridge: &NostrBridge, filters: &[CmnFilter]) -> Vec<Event> {
    let mut seen = HashSet::new();
    let mut events = Vec::new();
    for filter in filters {
        let limit = filter
            .standard
            .limit
            .unwrap_or(DEFAULT_HISTORY_LIMIT)
            .min(MAX_HISTORY_LIMIT);
        events.extend(
            bridge
                .history(limit, |event| filter.matches(event))
                .await
                .into_iter()
                .filter(|event| seen.insert(event.id)),
        );
    }
    events.sort_by(|a, b| b.created_at.cmp(&a.created_at).then(a.id.cmp(&b.id)));
    events.truncate(MAX_HISTORY_LIMIT);
    events
}

/// `None` if the filter is malformed. A client must not get more than it asked for.
fn parse_filter(filter: &Value) -> Option<CmnFilter> {
    let mut standard = filter.as_object()?.clone();
    let long_names: Vec<String> = standard
        .keys()
        .filter(|key| key.starts_with('#') && key.chars().count() > 2)
        .cloned()
        .collect();
    let mut tags = Vec::new();
    for key in long_names {
        let values = standard.remove(&key)?;
        let values = serde_json::from_value(values).ok()?;
        tags.push((key.trim_start_matches('#').to_owned(), values));
    }
    Some(CmnFilter {
        standard: Filter::from_json(Value::Object(standard).to_string()).ok()?,
        tags,
    })
}

impl CmnFilter {
    fn matches(&self, event: &Event) -> bool {
        self.standard.match_event(event, MatchEventOptions::new())
            && self.tags.iter().all(|(name, values)| {
                event.tags.iter().any(|tag| {
                    matches!(tag.as_slice(), [found, value, ..]
                        if found == name && values.contains(value))
                })
            })
    }
}

fn matches_any(event: &Event, filters: &[CmnFilter]) -> bool {
    filters.iter().any(|filter| filter.matches(event))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod queue_tests {
    use super::*;

    fn event(sequence: usize) -> Event {
        EventBuilder::new(Kind::Custom(30078), sequence.to_string())
            .finalize(&Keys::generate())
            .unwrap()
    }

    fn subscriptions() -> Arc<RwLock<HashMap<String, Filters>>> {
        Arc::new(RwLock::new(HashMap::from([(
            "live".into(),
            vec![parse_filter(&serde_json::json!({})).unwrap()],
        )])))
    }

    #[tokio::test]
    async fn lagged_stream_signals_connection_close() {
        let subscriptions = subscriptions();
        let guard = subscriptions.write().await;
        let (events, receiver) = broadcast::channel(2);
        let (sender, _outgoing) = mpsc::channel(64);
        let (stop, mut signal) = tokio::sync::watch::channel(false);
        let forward = tokio::spawn(forward_events(
            receiver,
            subscriptions.clone(),
            sender,
            stop,
        ));
        events.send(event(0)).unwrap();
        tokio::task::yield_now().await;
        for sequence in 1..8 {
            events.send(event(sequence)).unwrap();
        }
        drop(guard);
        tokio::time::timeout(std::time::Duration::from_secs(1), signal.changed())
            .await
            .unwrap()
            .unwrap();
        assert!(*signal.borrow());
        forward.await.unwrap();
    }

    #[tokio::test]
    async fn full_client_queue_signals_close_without_waiting_for_reader() {
        let (events, receiver) = broadcast::channel(16);
        let (sender, _outgoing) = mpsc::channel(1);
        let (stop, mut signal) = tokio::sync::watch::channel(false);
        let forward = tokio::spawn(forward_events(receiver, subscriptions(), sender, stop));
        events.send(event(0)).unwrap();
        tokio::task::yield_now().await;
        events.send(event(1)).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), signal.changed())
            .await
            .unwrap()
            .unwrap();
        assert!(*signal.borrow());
        forward.await.unwrap();
    }

    #[test]
    fn filters_match_by_id_author_kind_and_tags() {
        let keys = Keys::generate();
        let event = EventBuilder::new(Kind::Custom(30078), "{}")
            .tag(Tag::hashtag("cmn-spore"))
            .tag(Tag::custom("domain", ["example.com"]))
            .finalize(&keys)
            .unwrap();
        let matches = |filter: Value| parse_filter(&filter).unwrap().matches(&event);
        let other = Keys::generate().public_key().to_hex();
        assert!(matches(serde_json::json!({})));
        assert!(matches(serde_json::json!({"ids": [event.id.to_hex()]})));
        assert!(!matches(serde_json::json!({"ids": ["0".repeat(64)]})));
        assert!(matches(
            serde_json::json!({"authors": [keys.public_key().to_hex()]})
        ));
        assert!(!matches(serde_json::json!({"authors": [other]})));
        assert!(matches(
            serde_json::json!({"#t": ["cmn-taste", "cmn-spore"], "kinds": [30078]})
        ));
        assert!(!matches(serde_json::json!({"#t": ["cmn-taste"]})));
        assert!(matches(serde_json::json!({"#domain": ["example.com"]})));
        assert!(!matches(serde_json::json!({"#domain": ["other.com"]})));
        assert!(!matches(serde_json::json!({"kinds": [1]})));
    }

    #[test]
    fn malformed_filters_are_refused() {
        for filter in [
            serde_json::json!([]),
            serde_json::json!({"kinds": "30078"}),
            serde_json::json!({"ids": ["short"]}),
            serde_json::json!({"#domain": "example.com"}),
        ] {
            assert!(parse_filter(&filter).is_none(), "{filter}");
        }
    }
}
