//! Exchange of CMN documents over Nostr.
//!
//! A bridge holds the identity and the event history of this node. It publishes
//! accepted pulses, and takes events of external relays into the [`Pipeline`].

use crate::config::NostrConfig;
use crate::error::IngestError;
use crate::ingest::{Channel, Pipeline};
use crate::storage::{DocumentKind, SharedStorage};
use anyhow::{Result, anyhow};
use nostr_sdk::prelude::*;
use std::collections::{HashSet, VecDeque};
use substrate::CmnUri;
use tokio::sync::{RwLock, broadcast};
use tracing::{info, warn};

const NOSTR_KEY_SETTING: &str = "nostr_nsec_secret";

/// NIP-78, application-specific data.
pub(crate) const CMN_EVENT_KIND: u16 = 30078;

const DOCUMENT_KINDS: [DocumentKind; 3] = [
    DocumentKind::Spore,
    DocumentKind::Mycelium,
    DocumentKind::Taste,
];

/// The `t` tag of events with documents of this kind.
fn topic(kind: DocumentKind) -> String {
    format!("cmn-{}", kind.as_str())
}

#[derive(Default)]
struct History {
    events: VecDeque<Event>,
    ids: HashSet<EventId>,
}

pub struct NostrBridge {
    keys: Keys,
    relays: Vec<String>,
    max_events: usize,
    max_body_bytes: usize,
    /// The same events as in storage, oldest first.
    history: RwLock<History>,
    /// Events for subscribers of this node's relay.
    live: broadcast::Sender<Event>,
    storage: SharedStorage,
    /// Kept open, so a pulse does not wait for connections.
    forward_client: Option<Client>,
}

impl NostrBridge {
    /// The identity key is generated on the first start.
    pub async fn new(
        config: &NostrConfig,
        storage: SharedStorage,
        max_body_bytes: usize,
    ) -> Result<Self> {
        anyhow::ensure!(config.max_events > 0, "nostr.max_events must not be zero");
        let keys = match config.key_store.strip_prefix("file:") {
            Some(path) => Self::load_or_generate_key_file(path)?,
            None => Self::load_or_generate_key_db(&storage).await?,
        };

        let mut stored = storage.nostr_events().await?;
        let excess = stored.len().saturating_sub(config.max_events);
        if excess > 0 {
            let removed: Vec<String> = stored.drain(..excess).map(|(id, _)| id).collect();
            storage.change_nostr_events(None, &removed).await?;
        }
        let mut history = History::default();
        for (id, event) in stored {
            let event = Event::from_json(&event)
                .map_err(|e| anyhow!("stored Nostr event {id} cannot be read: {e}"))?;
            history.ids.insert(event.id);
            history.events.push_back(event);
        }

        let forward_client = if config.forward_pulse && !config.relays.is_empty() {
            let client = Self::client(&keys, &config.relays).await;
            client.connect().await;
            Some(client)
        } else {
            None
        };
        info!(
            npub = %keys.public_key().to_bech32().unwrap_or_default(),
            relay_count = config.relays.len(),
            event_count = history.events.len(),
            "Nostr bridge initialized"
        );
        Ok(Self {
            keys,
            relays: config.relays.clone(),
            max_events: config.max_events,
            max_body_bytes,
            history: RwLock::new(history),
            live: broadcast::channel(256).0,
            storage,
            forward_client,
        })
    }

    async fn client(keys: &Keys, relays: &[String]) -> Client {
        let client = Client::builder()
            .authenticator(SignerAuthenticator::new(keys.clone()))
            .build();
        for relay in relays {
            if let Err(error) = client.add_relay(relay).await {
                warn!(relay_url = %relay, error = %error, "Failed to add relay");
            }
        }
        client
    }

    /// Load key from database or generate and save a new one.
    async fn load_or_generate_key_db(storage: &SharedStorage) -> Result<Keys> {
        if let Some(nsec) = storage.setting(NOSTR_KEY_SETTING).await? {
            let keys =
                Keys::parse(nsec.trim()).map_err(|e| anyhow!("Invalid nsec in database: {}", e))?;
            info!(
                npub = %keys.public_key().to_bech32().unwrap_or_default(),
                "Loaded Nostr key from database"
            );
            Ok(keys)
        } else {
            let keys = Keys::generate();
            let nsec = keys
                .secret_key()
                .to_bech32()
                .map_err(|e| anyhow!("Failed to encode nsec: {}", e))?;
            storage.put_setting(NOSTR_KEY_SETTING, &nsec).await?;
            info!(
                npub = %keys.public_key().to_bech32().unwrap_or_default(),
                "Generated new Nostr key and saved to database"
            );
            Ok(keys)
        }
    }

    /// Load key from file or generate and save a new one.
    fn load_or_generate_key_file(path: &str) -> Result<Keys> {
        use std::path::Path;
        let key_path = Path::new(path);

        // Reject path traversal via .. components
        if key_path
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            return Err(anyhow!(
                "Key file path '{}' must not contain '..' components",
                path
            ));
        }

        if key_path.exists() {
            // After resolving symlinks, verify the real path matches what we expect.
            // For relative paths, ensure resolution stays under the working directory.
            let canonical = key_path
                .canonicalize()
                .map_err(|e| anyhow!("Failed to resolve key file path '{}': {}", path, e))?;
            if !key_path.is_absolute() {
                let cwd = std::env::current_dir()
                    .map_err(|e| anyhow!("Failed to get working directory: {}", e))?;
                if !canonical.starts_with(&cwd) {
                    return Err(anyhow!(
                        "Key file '{}' resolves outside working directory (symlink escape)",
                        path
                    ));
                }
            }

            let nsec = std::fs::read_to_string(&canonical)
                .map_err(|e| anyhow!("Failed to read key file '{}': {}", path, e))?;
            let keys = Keys::parse(nsec.trim())
                .map_err(|e| anyhow!("Invalid nsec in '{}': {}", path, e))?;
            info!(
                npub = %keys.public_key().to_bech32().unwrap_or_default(),
                key_file = %path,
                "Loaded Nostr key from file"
            );
            Ok(keys)
        } else {
            let keys = Keys::generate();
            let nsec = keys
                .secret_key()
                .to_bech32()
                .map_err(|e| anyhow!("Failed to encode nsec: {}", e))?;

            std::fs::write(key_path, nsec.as_bytes())
                .map_err(|e| anyhow!("Failed to write key file '{}': {}", path, e))?;

            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let perms = std::fs::Permissions::from_mode(0o600);
                std::fs::set_permissions(key_path, perms)
                    .map_err(|e| anyhow!("Failed to set key file permissions: {}", e))?;
            }

            info!(
                npub = %keys.public_key().to_bech32().unwrap_or_default(),
                key_file = %path,
                "Generated new Nostr key and saved to file"
            );
            Ok(keys)
        }
    }

    /// The newest events that match, newest first.
    pub async fn history(&self, limit: usize, matches: impl Fn(&Event) -> bool) -> Vec<Event> {
        let history = self.history.read().await;
        let mut found: Vec<&Event> = history.events.iter().filter(|e| matches(e)).collect();
        found.sort_by(|a, b| b.created_at.cmp(&a.created_at).then(a.id.cmp(&b.id)));
        found.into_iter().take(limit).cloned().collect()
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Event> {
        self.live.subscribe()
    }

    /// Add an event to the history and hand it to subscribers. `false` if it is known.
    pub(crate) async fn store_event(&self, event: &Event) -> Result<bool> {
        let mut history = self.history.write().await;
        if history.ids.contains(&event.id) {
            return Ok(false);
        }
        let excess = (history.events.len() + 1).saturating_sub(self.max_events);
        let removed: Vec<EventId> = history.events.iter().take(excess).map(|e| e.id).collect();
        let removed_ids: Vec<String> = removed.iter().map(|id| id.to_hex()).collect();
        // Memory follows storage, so a sender can repeat an event that was not stored.
        self.storage
            .change_nostr_events(Some((&event.id.to_hex(), &event.as_json())), &removed_ids)
            .await?;
        history.events.drain(..excess);
        for id in removed {
            history.ids.remove(&id);
        }
        history.ids.insert(event.id);
        history.events.push_back(event.clone());
        // Fails when nobody is subscribed.
        let _ = self.live.send(event.clone());
        Ok(true)
    }

    /// Wrap a document, whose text becomes the content unchanged.
    pub fn build_event(&self, kind: DocumentKind, uri: &CmnUri, text: &str) -> Result<Event> {
        let hash = uri.require(kind.uri_kind())?;
        let uri_text = uri.to_string();
        EventBuilder::new(Kind::Custom(CMN_EVENT_KIND), text)
            .tag(Tag::identifier(&uri_text))
            .tag(Tag::hashtag(topic(kind)))
            .tag(Tag::custom("domain", [uri.domain().as_str()]))
            .tag(Tag::custom("uri", [uri_text.as_str()]))
            .tag(Tag::custom("hash", [hash.as_str()]))
            .finalize(&self.keys)
            .map_err(|e| anyhow!("failed to sign a Nostr event: {e}"))
    }

    /// Offer a document on this node's relay, and on the external ones if configured.
    pub async fn publish(&self, kind: DocumentKind, uri: &CmnUri, text: &str) -> Result<()> {
        let event = self.build_event(kind, uri, text)?;
        self.store_event(&event).await?;
        if let Some(client) = self.forward_client.clone() {
            // Relays answer in their own time; the sender of the pulse does not wait.
            tokio::spawn(async move {
                match client.send_event(&event).await {
                    Ok(output) => info!(
                        event_id = %event.id.to_hex(),
                        success_count = output.success.len(),
                        failed_count = output.failed.len(),
                        "Forwarded pulse to Nostr"
                    ),
                    Err(error) => warn!(error = %error, "Failed to forward pulse to Nostr"),
                }
            });
        }
        Ok(())
    }

    /// Take an event of a relay. `false` if it was here before.
    pub async fn receive(&self, event: &Event, pipeline: &Pipeline) -> Result<bool, IngestError> {
        self.check_event(event)?;
        pipeline
            .ingest(event.content.as_bytes(), Channel::Nostr, None)
            .await?;
        Ok(self.store_event(event).await?)
    }

    fn check_event(&self, event: &Event) -> Result<(), IngestError> {
        let refuse = |detail: &str| Err(IngestError::new("nostr_event_invalid", 400, detail));
        if event.kind != Kind::Custom(CMN_EVENT_KIND) {
            return refuse("not a CMN event kind");
        }
        if event.content.len() > self.max_body_bytes {
            return refuse("the content is too large");
        }
        if event.verify().is_err() {
            return refuse("the event signature is invalid");
        }
        let raw = substrate::parse_json(event.content.as_bytes())?;
        let schema = substrate::SchemaType::of(&raw)?;
        // Other applications use the same event kind, and subscribers filter by topic.
        let tagged = DOCUMENT_KINDS.into_iter().any(|kind| {
            schema.url().ends_with(&format!("/{}.json", kind.as_str()))
                && event.tags.iter().any(|tag| {
                    matches!(tag.as_slice(), [name, value, ..] if name == "t" && *value == topic(kind))
                })
        });
        if !tagged {
            return refuse("the topic tag does not match the content");
        }
        Ok(())
    }

    /// Take CMN events from the external relays until shutdown.
    pub async fn run_listener(
        &self,
        pipeline: &Pipeline,
        mut shutdown: broadcast::Receiver<()>,
    ) -> Result<()> {
        if self.relays.is_empty() {
            info!("No Nostr relays configured, listener not started");
            return Ok(());
        }
        let client = Self::client(&self.keys, &self.relays).await;
        client.connect().await;
        let filter = Filter::new()
            .kind(Kind::Custom(CMN_EVENT_KIND))
            .hashtags(DOCUMENT_KINDS.map(topic));
        let mut notifications = client.notifications();
        client
            .subscribe(filter)
            .await
            .map_err(|e| anyhow!("failed to subscribe to CMN events: {e}"))?;
        info!(relay_count = self.relays.len(), "Listening for CMN events");

        loop {
            let notification = tokio::select! {
                notification = notifications.next() => notification,
                _ = shutdown.recv() => break,
            };
            match notification {
                Some(ClientNotification::Event { event, .. }) => {
                    if let Err(error) = self.receive(&event, pipeline).await {
                        warn!(
                            event_id = %event.id.to_hex(),
                            error = %error,
                            "Refused a CMN event"
                        );
                    }
                }
                Some(_) => {}
                None => {
                    warn!("Notification stream closed");
                    break;
                }
            }
        }
        client.disconnect().await;
        Ok(())
    }
}
