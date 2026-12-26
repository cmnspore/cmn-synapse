//! Domains that publish signed documents, and a node that reads them.
//!
//! The domains are `.onion` names, for which plain HTTP is allowed, and all of them
//! resolve to one local server.
#![allow(dead_code)]

use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use substrate::client::HttpClient;
use substrate::*;
use synapse::config::AppConfig;
use synapse::{AppState, Pipeline, SharedStorage, create_router};
use tower::ServiceExt;
use wiremock::{MockServer, Respond, ResponseTemplate};

pub const ALICE: &str = "alice.test.onion";
pub const BOB: &str = "bob.test.onion";
pub const CAROL: &str = "carol.test.onion";

pub fn now() -> u64 {
    let elapsed = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    elapsed.unwrap().as_millis() as u64
}

type Files = Arc<Mutex<HashMap<String, ResponseTemplate>>>;

/// The servers of all domains.
pub struct Net {
    server: MockServer,
    files: Files,
    requests: Arc<Mutex<HashMap<String, usize>>>,
}

struct Serve {
    files: Files,
    requests: Arc<Mutex<HashMap<String, usize>>>,
}

impl Respond for Serve {
    fn respond(&self, request: &wiremock::Request) -> ResponseTemplate {
        let host = request.headers["host"].to_str().unwrap();
        let url = format!("{host}{}", request.url.path());
        *self
            .requests
            .lock()
            .unwrap()
            .entry(url.clone())
            .or_default() += 1;
        let files = self.files.lock().unwrap();
        files
            .get(&url)
            .cloned()
            .unwrap_or_else(|| ResponseTemplate::new(404))
    }
}

impl Net {
    pub async fn start() -> Self {
        let server = MockServer::start().await;
        let files = Files::default();
        let requests = Arc::default();
        wiremock::Mock::given(wiremock::matchers::any())
            .respond_with(Serve {
                files: files.clone(),
                requests: Arc::clone(&requests),
            })
            .mount(&server)
            .await;
        Self {
            server,
            files,
            requests,
        }
    }

    pub fn client(&self) -> HttpClient {
        [ALICE, BOB, CAROL]
            .into_iter()
            .fold(HttpClient::builder(), |builder, domain| {
                builder.resolve(domain, *self.server.address())
            })
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap()
    }

    pub fn put(&self, domain: &str, path: &str, text: &str) {
        self.answer(
            domain,
            path,
            ResponseTemplate::new(200).set_body_string(text),
        );
    }

    pub fn answer(&self, domain: &str, path: &str, response: ResponseTemplate) {
        let url = format!("{domain}{path}");
        self.files.lock().unwrap().insert(url, response);
    }

    /// Every request to the domain fails with a server error.
    pub fn take_down(&self, domain: &str) {
        let mut files = self.files.lock().unwrap();
        for (_, response) in files
            .iter_mut()
            .filter(|(url, _)| url.starts_with(&format!("{domain}/")))
        {
            *response = ResponseTemplate::new(503);
        }
    }

    pub fn requests(&self, domain: &str, path: &str) -> usize {
        let requests = self.requests.lock().unwrap();
        *requests.get(&format!("{domain}{path}")).unwrap_or(&0)
    }
}

pub const ENTRY: &str = "/.well-known/cmn.json";

/// The holder of a domain.
pub struct Author {
    pub domain: Domain,
    pub signer: Ed25519Signer,
    pub serial: u64,
    history: Vec<KeyHistoryEntry>,
}

/// A document as text. The spacing is not canonical, so changes to it show.
pub fn text<T>(document: &Signed<T>) -> String {
    serde_json::to_string_pretty(document.raw()).unwrap()
}

pub fn hash<C: Core>(document: &Signed<Document<C>>) -> Hash {
    document.uri().hash().unwrap().clone()
}

pub fn path<C: Core>(document: &Signed<Document<C>>) -> String {
    format!("/cmn/{}/{}.json", C::URI_KIND, hash(document))
}

pub type SpDoc = Signed<Spore>;
pub type MyDoc = Signed<Mycelium>;
pub type TaDoc = Signed<Taste>;

pub fn hosting() -> SporeHosting {
    SporeHosting {
        access: Access::Public,
        replicable: true,
        dist: vec![SporeDist::Archive {}],
    }
}

impl Author {
    pub fn new(domain: &str) -> Self {
        let seed = *blake_seed(domain).first_chunk().unwrap();
        Self {
            domain: Domain::parse(domain).unwrap(),
            signer: Ed25519Signer::from_seed(&seed).unwrap(),
            serial: 0,
            history: Vec::new(),
        }
    }

    pub fn core(&self, name: &str, updated_at_epoch_ms: u64) -> SporeCore {
        SporeCore {
            cmn: "v1/spore".into(),
            id: Some(name.to_lowercase().replace(' ', "-")),
            name: name.into(),
            version: None,
            domain: self.domain.clone(),
            key: self.signer.key().clone(),
            synopsis: format!("{name} for tests"),
            intent: vec!["Testing".into()],
            license: Some("MIT".into()),
            mutations: vec![],
            size_bytes: 1,
            updated_at_epoch_ms,
            bonds: vec![],
            tree: SporeTree {
                algorithm: substrate::tree::TREE_BLAKE3_NFC.into(),
                hash: Hash::of(name.as_bytes()),
                entry: None,
                media_type: None,
                extra: Map::new(),
            },
            extra: Map::new(),
        }
    }

    pub fn seal(&self, core: &SporeCore) -> SpDoc {
        SpDoc::seal(core, &hosting(), &self.signer).unwrap()
    }

    pub fn spore(&self, name: &str, updated_at: u64) -> SpDoc {
        self.seal(&self.core(name, updated_at))
    }

    pub fn bonded(&self, name: &str, bonds: &[(&str, &SpDoc)]) -> SpDoc {
        let mut core = self.core(name, now());
        core.bonds = bonds
            .iter()
            .map(|(relation, spore)| Bond::new(BondRelation::from(*relation), spore.uri().clone()))
            .collect();
        self.seal(&core)
    }

    pub fn mycelium(&self, spores: &[&SpDoc], tastes: &[&TaDoc], updated_at: u64) -> MyDoc {
        let mut core = MyceliumCore::new(
            self.domain.clone(),
            self.signer.key().clone(),
            "Site",
            "A site",
        );
        core.updated_at_epoch_ms = updated_at;
        for spore in spores {
            core.list_spore(MyceliumSpore {
                id: spore.core().id.clone(),
                hash: hash(spore),
                name: spore.core().name.clone(),
                synopsis: None,
                extra: Map::new(),
            });
        }
        for taste in tastes {
            core.tastes.push(MyceliumTaste {
                hash: hash(taste),
                target_uri: taste.core().target_uri.clone(),
                extra: Map::new(),
            });
        }
        MyDoc::seal(&core, &NoHosting {}, &self.signer).unwrap()
    }

    pub fn taste(&self, target: &CmnUri, verdict: TasteVerdict, tasted_at: u64) -> TaDoc {
        let core = TasteCore::new(
            self.domain.clone(),
            self.signer.key().clone(),
            target.clone(),
            verdict,
            vec![],
            tasted_at,
        );
        TaDoc::seal(&core, &NoHosting {}, &self.signer).unwrap()
    }

    /// The next `cmn.json`, not yet published.
    pub fn entry(&mut self, mycelium: &MyDoc) -> Signed<CmnEntry> {
        self.serial += 1;
        let mut core = DomainCore::new(self.domain.clone(), self.signer.key().clone());
        core.serial = self.serial;
        core.history = self.history.clone();
        core.endpoints =
            DomainCore::standard_endpoints(&format!("http://{}", self.domain), hash(mycelium));
        Signed::<CmnEntry>::seal(&core, &self.signer).unwrap()
    }

    pub fn rotate(&mut self, seed: u8, retired_at: u64) {
        let new = Ed25519Signer::from_seed(&[seed; 32]).unwrap();
        self.history.push(
            KeyHistoryEntry::retire(
                &self.domain,
                &self.signer,
                new.key(),
                self.serial + 1,
                retired_at,
            )
            .unwrap(),
        );
        self.signer = new;
    }

    pub fn host<C: Core>(&self, net: &Net, document: &Signed<Document<C>>) {
        net.put(&self.domain, &path(document), &text(document));
    }

    /// Serve a mycelium and what it lists, and a `cmn.json` that names it.
    pub fn publish(&mut self, net: &Net, spores: &[&SpDoc], tastes: &[&TaDoc]) -> MyDoc {
        let mycelium = self.mycelium(spores, tastes, now());
        spores.iter().for_each(|spore| self.host(net, spore));
        tastes.iter().for_each(|taste| self.host(net, taste));
        self.publish_mycelium(net, &mycelium);
        mycelium
    }

    pub fn publish_mycelium(&mut self, net: &Net, mycelium: &MyDoc) -> Signed<CmnEntry> {
        self.host(net, mycelium);
        let entry = self.entry(mycelium);
        net.put(&self.domain, ENTRY, &text(&entry));
        entry
    }
}

fn blake_seed(name: &str) -> Vec<u8> {
    Hash::of(name.as_bytes()).digest().unwrap().to_vec()
}

/// A database that can be closed and opened again.
pub enum Database {
    #[cfg(feature = "redb")]
    Redb(tempfile::TempDir),
    #[cfg(feature = "postgres")]
    Postgres {
        admin: sqlx::PgPool,
        schema: String,
        url_secret: String,
    },
}

impl Database {
    #[cfg(feature = "redb")]
    pub fn redb() -> Self {
        Self::Redb(tempfile::tempdir().unwrap())
    }

    #[cfg(feature = "postgres")]
    pub async fn postgres() -> Self {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let url_secret = std::env::var("SYNAPSE_TEST_POSTGRES_URL_SECRET")
            .expect("run scripts/test-postgres.sh, which provides the database");
        let admin = sqlx::PgPool::connect(&url_secret).await.unwrap();
        let schema = format!(
            "synapse_test_{}_{}",
            now(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let mut url = url::Url::parse(&url_secret).unwrap();
        url.query_pairs_mut()
            .append_pair("options", &format!("-c search_path={schema}"));
        Self::Postgres {
            admin,
            schema,
            url_secret: url.into(),
        }
    }

    pub async fn try_open(&self) -> anyhow::Result<SharedStorage> {
        Ok(match self {
            #[cfg(feature = "redb")]
            Self::Redb(directory) => Arc::new(synapse::RedbStorage::open(
                directory.path().join("data.redb"),
            )?),
            #[cfg(feature = "postgres")]
            Self::Postgres { url_secret, .. } => {
                Arc::new(synapse::PostgresStorage::connect(url_secret).await?)
            }
        })
    }

    pub async fn open(&self) -> SharedStorage {
        self.try_open().await.unwrap()
    }

    pub async fn finish(self) {
        #[cfg(feature = "postgres")]
        #[allow(irrefutable_let_patterns)]
        if let Self::Postgres { admin, schema, .. } = self {
            sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
                .execute(&admin)
                .await
                .unwrap();
        }
    }
}

pub fn config(change: impl FnOnce(&mut Value)) -> Arc<AppConfig> {
    let mut value = json!({
        "storage": {"backend": "redb", "redb_path": "unused"},
        "http": {"address": "127.0.0.1:0"},
        "rate_limit": {"requests_per_second": 0},
    });
    change(&mut value);
    let config: AppConfig = serde_json::from_value(value).unwrap();
    config.validate().unwrap();
    Arc::new(config)
}

/// A node, without its background tasks.
pub struct Node {
    pub storage: SharedStorage,
    pub pipeline: Arc<Pipeline>,
    pub state: Arc<AppState>,
    pub router: axum::Router,
    #[cfg(feature = "nostr")]
    pub nostr: Option<Arc<synapse::nostr::NostrBridge>>,
}

impl Node {
    pub async fn new(net: &Net, storage: SharedStorage) -> Self {
        Self::with(net, storage, config(|_| ())).await
    }

    pub async fn with(net: &Net, storage: SharedStorage, config: Arc<AppConfig>) -> Self {
        #[cfg(feature = "nostr")]
        let nostr = match config.nostr.as_ref().filter(|nostr| nostr.enabled) {
            Some(nostr) => Some(Arc::new(
                synapse::nostr::NostrBridge::new(
                    nostr,
                    storage.clone(),
                    config.pulse.max_body_bytes,
                )
                .await
                .unwrap(),
            )),
            None => None,
        };
        #[cfg(feature = "ruvector")]
        let search = match config.search.as_ref().filter(|search| search.enabled) {
            Some(search) => Some(Arc::new(
                synapse::search::SearchEngine::open(search, storage.clone())
                    .await
                    .unwrap(),
            )),
            None => None,
        };
        let pipeline = Arc::new(Pipeline::new(
            storage.clone(),
            net.client(),
            &config,
            #[cfg(feature = "nostr")]
            nostr.clone(),
        ));
        let state = Arc::new(AppState::new(
            config,
            storage.clone(),
            pipeline.clone(),
            #[cfg(feature = "ruvector")]
            search,
        ));
        Self {
            storage,
            pipeline,
            router: create_router(state.clone()),
            state,
            #[cfg(feature = "nostr")]
            nostr,
        }
    }

    pub async fn send(&self, request: Request<Body>) -> (StatusCode, axum::http::HeaderMap, Value) {
        let response = self.router.clone().oneshot(request).await.unwrap();
        let (status, headers) = (response.status(), response.headers().clone());
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body =
            parse_json(&body).unwrap_or_else(|e| panic!("{status} without JSON: {e}: {body:?}"));
        agent_first_data::validate_protocol_event(&body).unwrap();
        (status, headers, body)
    }

    pub async fn get(&self, uri: &str) -> (StatusCode, Value) {
        let (status, _, body) = self
            .send(Request::get(uri).body(Body::empty()).unwrap())
            .await;
        (status, body)
    }

    /// A result, or the status and error code.
    pub async fn result(&self, uri: &str) -> Result<Value, (u16, String)> {
        let (status, body) = self.get(uri).await;
        outcome(status, body)
    }

    pub async fn pulse(&self, document: &str) -> Result<String, (u16, String)> {
        let request = Request::post("/synapse/pulse")
            .body(Body::from(document.to_owned()))
            .unwrap();
        let (status, _, body) = self.send(request).await;
        outcome(status, body).map(|result| result["status"].as_str().unwrap().to_owned())
    }

    /// Run the crawler once. Returns the number of domains that failed.
    pub async fn sync(&self) -> usize {
        let retry = synapse::config::RetryConfig::default();
        self.pipeline.sync_due(&retry).await.unwrap()
    }
}

fn outcome(status: StatusCode, body: Value) -> Result<Value, (u16, String)> {
    if status.is_success() {
        Ok(body["result"].clone())
    } else {
        let code = body["error"]["code"].as_str().unwrap().to_owned();
        Err((status.as_u16(), code))
    }
}

pub fn refused(status: u16, code: &str) -> Result<String, (u16, String)> {
    Err((status, code.to_owned()))
}

pub fn accepted() -> Result<String, (u16, String)> {
    Ok("accepted".into())
}

pub fn duplicate() -> Result<String, (u16, String)> {
    Ok("duplicate".into())
}
