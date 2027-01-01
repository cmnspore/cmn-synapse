# Synapse

The reference CMN indexer — ingests signed manifests, indexes spores and myceliums, serves discovery queries, and syncs across instances via Nostr.

Synapse is the federated indexer and resilience layer for CMN — the network's "Search Engine" and "Backup Layer". It crawls sovereign domains, aggregates metadata, and serves as content fallback when origin servers are offline.

The Synapse API follows the `strain-synapse`, `strain-synapse-search`, and
`strain-synapse-nostr` conventions. The routes implemented by this server are
listed below.

## Installation

```bash
# All features (default: postgres + redb + nostr + ruvector)
cargo build --release

# Without Nostr
cargo build --release --no-default-features --features postgres,redb

# Redb only, no Nostr
cargo build --release --no-default-features --features redb
```

```bash
cp target/release/synapse /usr/local/bin/
```

## Quick Start

### Development (Redb)

```bash
cargo run
# Server starts at http://localhost:3000
```

### Production (PostgreSQL + HTTPS)

Create `config.yml`:

```yaml
storage:
  backend: "postgres"
  postgres_url_secret: "postgresql://user:password@localhost/synapse"

# Redirects to HTTPS
http:
  address: "[::]:80"

https:
  address: "[::]:443"
  domains:
    - "synapse.example.com"
  certificate:
    source: "acme"
    directory: "production"
    contact: "admin@example.com"
```

Run `synapse`. It orders the certificate, renews it while it runs, and serves the API on port 443. Unknown configuration keys are refused.

The database has to be empty: this release does not read databases of earlier releases. See [Deployment](docs/synapse-deployment.md).

`synapse --help` returns a strict `cli-help-v4` AFDATA event. Use
`synapse --docs` for the complete generated CLI reference. Every
failure, in the command line or in the service, is a strict JSON error event on
stderr with exit code 1; `error.code` tells them apart.

HTTP JSON responses are strict AFDATA protocol-v1 result/error envelopes.
Service and access logs use the configured `log_format` (`json`, `yaml`, or
`plain`), redact secrets and credentials in URLs, and are written to stderr.

## API

The `strain-synapse` convention and its extensions for search and Nostr define requests, responses, and error codes.

| Route | |
|-------|---|
| `POST /synapse/pulse` | receive a signed document |
| `GET /synapse/cmn/{domain}` | `cmn.json` of a domain |
| `GET /synapse/cmn/{domain}/tastes` | taste reports about a domain and its spores |
| `GET /synapse/spore/{hash}` | a spore |
| `GET /synapse/spore/{hash}/bonds` | edges of the bond graph: `direction`, `max_depth`, `relation` |
| `GET /synapse/spore/{hash}/tastes` | taste reports about a spore |
| `GET /synapse/mycelium/{hash}` | a mycelium |
| `GET /synapse/taste/{hash}` | a taste report |
| `GET /synapse/search` | semantic search: `q`, `domain`, `license`, `bond`, `strain`, … |
| `GET /synapse/nostr` | Nostr relay (WebSocket) |
| `GET /health` | running modules and their conventions |
| `GET /synapse/admin/status` | domains, counts, and queues; needs `admin_token_secret` |

```bash
curl https://synapse.cmn.dev/synapse/spore/b3.<hash>
curl 'https://synapse.cmn.dev/synapse/spore/b3.<hash>/bonds?direction=inbound&relation=spawned_from'
curl 'https://synapse.cmn.dev/synapse/search?q=HTTP+client+library&limit=10'
```

Documents are returned exactly as they were received, and clients should verify them. Routes of modules that are not enabled answer 503.

## Integration with Hypha

After a release, notify the node with the new domain entry:

```bash
hypha mycelium pulse --file path/to/.well-known/cmn.json --synapse https://synapse.cmn.dev
```

The node fetches `cmn.json` from the domain, and then what is new in its mycelium.

## Nostr

With `nostr.enabled`, the node is a [Nostr](https://github.com/nostr-protocol/nostr) relay for CMN documents at `/synapse/nostr`. Accepted pulses go to its subscribers, and events that others submit are verified like pulses.

It exchanges documents with external relays, such as other Synapse nodes, only if you list them:

```yaml
nostr:
  enabled: true
  relays:
    - "wss://synapse.example.com/synapse/nostr"
  subscribe: true       # take documents from them
  forward_pulse: true   # publish accepted pulses to them
```

The identity key is generated on the first start and kept in storage, or in a file with `key_store: "file:<path>"`. `max_events` bounds the history; the oldest event is removed first.

## Search

Search compares the meaning of texts with vectors from an embedding service (Ollama, or one with the OpenAI API):

```yaml
search:
  enabled: true
  index_path: "synapse-search"
  embedding:
    provider: "ollama"
    base_url: "http://localhost:11434"
    model: "nomic-embed-text"
    dimensions: 768
```

Spores are indexed in the background, so a slow embedding service delays only search. After a change of the model or its dimensions, run `synapse --rebuild-search` once.

## Features

| Feature | Dependency | Default |
|---------|------------|---------|
| `postgres` | `sqlx` | Yes |
| `redb` | `redb` | Yes |
| `nostr` | `nostr-sdk` | Yes |
| `ruvector` | `ruvector-core` | Yes |

Default features: `postgres`, `redb`, `nostr`, and `ruvector`. Use
`--no-default-features --features <feature,...>` to compile only what you need.

## Development

```bash
# Build (default: all features)
cargo build

# Build with redb only (faster compile, no libpq needed)
cargo build --no-default-features --features redb

# Build without Nostr (smaller binary, no nostr-sdk dependency)
cargo build --no-default-features --features redb

# Test
cargo test

# The same storage tests on a disposable PostgreSQL 18
scripts/test-postgres.sh

# Run with debug logging
RUST_LOG=debug cargo run

# Run with plain text logs (development)
# Add to config.yml: log_format: "plain"
```

The PostgreSQL tests use the first runtime that is available: Apple `container`, Podman, or Docker. With `SYNAPSE_TEST_POSTGRES_URL_SECRET` in the environment they use that server instead, where they create and remove schemas of their own. Other tests use redb and local servers. The ranking test in `tests/search_live_test.rs` needs a real embedding service.

## Documentation

| Document | Description |
|----------|-------------|
| [CLI Reference](docs/cli.md) | Generated closed-world CLI shapes and output contracts |
| [Deployment Guide](docs/synapse-deployment.md) | Self-host a Synapse instance — configuration, services, operations |
| [Storage Internals](docs/synapse-storage.md) | What is stored, and how documents get in |
