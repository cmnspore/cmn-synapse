//! A Synapse node: it takes signed CMN documents, indexes them, and answers queries.

pub mod config;
pub mod crawler;
pub mod domains;
pub mod error;
pub mod handlers;
pub mod http;
pub mod https;
pub mod ingest;
#[cfg(feature = "nostr")]
pub mod nostr;
#[cfg(feature = "nostr")]
pub mod relay;
#[cfg(feature = "ruvector")]
pub mod search;
pub mod storage;
mod time;

pub use handlers::{AppState, create_router};
pub use ingest::{Channel, Pipeline};
#[cfg(feature = "postgres")]
pub use storage::PostgresStorage;
#[cfg(feature = "redb")]
pub use storage::RedbStorage;
pub use storage::{SharedStorage, Storage};
