# Deploying Synapse

Run a Synapse node to index CMN spores, answer discovery queries, and keep documents available when their domains are not.

## Prerequisites

- **Rust toolchain**, from [rustup](https://rustup.rs/), to build from source
- **A domain**, such as `synapse.example.com`, whose DNS records point to your server
- **PostgreSQL** for production, or nothing for the embedded redb database
- **An embedding service** for search, such as [Ollama](https://ollama.com/) (optional)

## Build

```bash
cargo build --release
```

The binary is `target/release/synapse`. It contains all features. To leave some out:

```bash
# Embedded storage only, no search or Nostr
cargo build --release --no-default-features --features redb
```

## Configure

Synapse reads `config.yml` from the working directory, or the file given with `--config`. The included `config.yml` is an example for development.

Unknown keys are refused, so a misspelled or removed setting stops the start. At the start, the configuration in effect is logged with its defaults and without secrets.

**Behind a reverse proxy (Caddy, nginx):**

```yaml
storage:
  backend: "postgres"
  postgres_url_secret: "postgres://synapse:password@localhost/synapse"
http:
  address: "127.0.0.1:3000"
```

The proxy has to pass WebSocket connections for `/synapse/nostr`. Limits per client belong in the proxy; `rate_limit` is one limit for the whole node.

**Without a proxy:**

```yaml
storage:
  backend: "redb"
  redb_path: "/var/lib/synapse/synapse.db"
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

With `https`, the HTTP server only redirects, and only to names in `https.domains`. Requests for other hosts get status 421.

### Certificates

| `source` | Settings | |
|----------|----------|---|
| `acme` | `directory`, `contact` | Ordered over TLS-ALPN-01, so port 443 has to be reachable. `directory` is `production` or `staging` for Let's Encrypt, or the `https` URL of another ACME directory. |
| `files` | `cert_path`, `key_path` | PEM files that something else maintains. They are read again every hour. |
| `self_signed` | `validity_days` | For development; needs `debug: true`. |

An ACME certificate is renewed while the node runs, when a third of its validity is left. Account and certificate are kept in storage and survive a restart.

### Settings

| Key | Default | |
|-----|---------|---|
| `debug` | `false` | verbose logs, and permission for a self-signed certificate |
| `log_format` | `json` | `json`, `yaml`, or `plain` |
| `bonds` | none | bonds of the spore that describes this instance, added to `/health` |
| `admin_token_secret` | none | bearer token of `/synapse/admin/status`; without it the route answers 503 |
| `storage.backend` | | `postgres` or `redb` |
| `storage.postgres_url_secret`, `storage.redb_path` | | where the database is |
| `http.enabled`, `https.enabled` | `true` | if the section exists |
| `cache.cmn_ttl_s` | `300` | how long a `cmn.json` is used before it is fetched again |
| `cache.max_cmn_bytes`, `max_mycelium_bytes`, `max_spore_bytes`, `max_taste_bytes` | 256 KiB, 4 MiB, 1 MiB, 256 KiB | limits of fetched documents |
| `pulse.max_clock_skew_s` | `300` | how far ahead of the node's clock documents may be dated |
| `pulse.max_taste_clock_skew_s` | `60` | the same for taste reports |
| `pulse.max_body_bytes` | `1048576` | size of a pulse |
| `rate_limit.max_concurrent_requests` | `50` | `0` means no limit |
| `rate_limit.requests_per_second` | `100` | `0` means no limit |
| `retry.base_interval_s`, `max_interval_s`, `backoff_multiplier` | `60`, `3600`, `2.0` | time between attempts to synchronize a domain |
| `lineage.max_depth` | `50` | upper bound of `max_depth` in bond queries |
| `search.enabled`, `nostr.enabled` | `false` | see below |

## Run

```ini
# supervisord
[program:synapse]
command=/home/ubuntu/synapse/bin/synapse
directory=/home/ubuntu/synapse/bin
autostart=true
autorestart=true
stderr_logfile=/home/ubuntu/synapse/bin/log/err.log
```

All logs are Agent-First Data events on stderr. The process ends with exit code 1 when a server or background task fails, so let the supervisor restart it. SIGTERM and SIGINT stop it cleanly.

To listen on ports 80 and 443 without root:

```bash
sudo setcap 'cap_net_bind_service=+ep' /usr/local/bin/synapse
```

## Verify

```bash
curl http://localhost:3000/health

# Tell the node about a domain, using the cmn.json that the domain serves
curl --data-binary @cmn.json http://localhost:3000/synapse/pulse

# A moment later its spores are here
curl http://localhost:3000/synapse/spore/<hash>
```

## Search

```bash
ollama pull nomic-embed-text
```

```yaml
search:
  enabled: true
  index_path: "/var/lib/synapse/search-index"
  embedding:
    provider: "ollama"      # or openai, for services with that API
    base_url: "http://localhost:11434"
    model: "nomic-embed-text"
    dimensions: 768
    timeout_ms: 10000
```

`api_key_secret` is sent as a bearer token if the service needs one.

On the first start with search, all listed spores are queued and indexed in the background. The index file records its model and dimensions. After a change of either, the node does not start until the index is made again:

```bash
synapse --rebuild-search
```

This command embeds all listed spores and ends. Exit code 1 with `search_rebuild_failed` means that some are missing; the running node keeps trying to add them.

## Nostr

```yaml
nostr:
  enabled: true
  relays:
    - "wss://synapse.example.net/synapse/nostr"
  subscribe: true
  forward_pulse: true
```

`enabled` alone opens the relay of this node at `/synapse/nostr`. `relays` are external relays: with `subscribe` the node takes documents from them, and with `forward_pulse` it publishes to them what it accepts over HTTP. There are no default relays. Other Synapse nodes are suitable, because they verify what they pass on; general relays may drop CMN events or refuse their size.

| Key | Default | |
|-----|---------|---|
| `key_store` | `storage` | where the generated identity key is kept: `storage` or `file:<path>` |
| `max_events` | `10000` | history of the relay, in memory and in storage |
| `max_ws_message_bytes` | `262144` | size of a WebSocket message |

A connection can have 32 subscriptions. A request without `limit` returns up to 256 events, with it up to 1024. A client that reads too slowly is disconnected with code 1013.

## How documents get in

| Source | |
|--------|---|
| `POST /synapse/pulse` | a domain, or anyone else, sends a signed document |
| Relay of this node | others publish events to `/synapse/nostr` |
| External relays | with `nostr.subscribe` |
| Crawler | fetches what the mycelium of a known domain lists |

A new node is empty. Domains become known when a document of theirs arrives; there is no list of domains to configure. To fill a new node, subscribe to a node that has a history, or send it the `cmn.json` of the domains that you care about. After a pulse with a `cmn.json`, the crawler fetches everything that the domain lists.

Every document is verified with the keys that its domains publish. Neither the sender nor a relay is trusted.

## Update

Read the release notes first. If the schema version of the database has changed, the new release refuses the old database:

- PostgreSQL: create an empty database, or drop and create the schema, and start again.
- redb: configure another `redb_path`.
- Remove the search index, or run `synapse --rebuild-search` after the node has collected its documents.

Then send the node the `cmn.json` of your domains again. The Nostr identity and ACME certificate are new as well, unless `key_store` is a file.

## Operate

`GET /synapse/admin/status` shows domains with their serial, the time and error of the last failed synchronization, counts, and queues:

```bash
curl -H "Authorization: Bearer $TOKEN" http://localhost:3000/synapse/admin/status
```

| Watch | |
|-------|---|
| `result.queues.search_index` | grows when the embedding service is away |
| `result.domains[].sync_failures` | the domain does not answer |
| `trace.duration_ms` in the access log | slow requests |
| `Certificate order failed` in the log | port 443 is not reachable for the certificate authority |

### Backup

```bash
pg_dump --format=custom synapse > synapse.dump
pg_restore --dbname=synapse synapse.dump
```

Stop the node before copying a redb file. The search index does not need a backup.

### Troubleshooting

| Symptom | Cause |
|---------|-------|
| `config_load_failed` | the message names the key; keys of earlier releases are refused |
| `storage_init_failed` | the message says whether the database is of another release |
| `search_index_mismatch` | the embedding settings changed; run `--rebuild-search` |
| Pulse answers 401 | the domain does not publish the key that signed the document |
| Pulse answers 502 | the `cmn.json` of the domain cannot be fetched, is invalid, or is not yet the one in the pulse |
| Pulse answers 409 | a later `cmn.json` or mycelium is known |
| Search answers 503 `search_failed` | the embedding service does not answer |
