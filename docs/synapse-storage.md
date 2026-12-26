# Synapse Storage

Synapse keeps signed documents, what it derives from them, and its own state in PostgreSQL or in a redb file. Both backends have the same functions and pass the same tests.

| Backend | Use | Cargo feature |
|---------|-----|---------------|
| PostgreSQL | production | `postgres` |
| redb | development and small nodes, one file | `redb` |

## Documents are text

A document is stored as the text that was received, not as parsed JSON. Signatures and hashes cover the JSON value, and a database type such as `JSONB` may change what is not significant to it but is to a verifier: the order of keys, the form of a number, an escaped character. Text also keeps fields that this release does not know.

The key is kind, content hash, and host: the same object can be hosted by several domains, each with its own capsule. Reads by hash return the capsule of the author if there is one.

## Tables

The names are those of PostgreSQL. In redb, tables that are read in both directions exist twice.

| Table | Content |
|-------|---------|
| `synapse_meta` | schema version |
| `domains` | per domain: text of the current `cmn.json`, pin of its state, time of the last check, current mycelium, and the state of the synchronization |
| `documents` | text of spores, mycelia, and taste reports |
| `bonds` | edges `(from_hash, relation, to_hash)` |
| `listed_spores` | which domain lists which spore |
| `effective_tastes` | the report that counts, per target and taster domain |
| `index_queue` | spores whose search vectors are out of date |
| `settings` | Nostr key, ACME account, and certificates |
| `nostr_events` | history of the relay, in the order of arrival |

Everything that is derived from one document is written in the same transaction as the document.

## Schema version

There are no migrations. A database with another version, or from a release before versions existed, is refused at the start. Everything except `settings` can be collected again from the network, so a new release with another schema starts with an empty database.

PostgreSQL has to have an empty schema on the first start. Synapse does not create its tables between those of others.

## One way in

Pulses, Nostr events, and the crawler deliver bytes to one pipeline:

1. Parse the JSON, refusing repeated keys, and find the kind from `$schema`.
2. Validate the schema, the content hash in the URI, and the time.
3. Answer `duplicate` if exactly this document is here.
4. Get the state of the host domain and of the author domain, and verify both signatures.
5. Store the text and what is derived from it.
6. Offer the document to the relay, and wake the crawler or the search indexer if there is work.

## Domains

The pin of a domain is stored with its `cmn.json`, so a restart does not make a node accept an older state. All changes to one domain happen one after another. Requests that wait for the same `cmn.json` share one fetch.

A `cmn.json` with a higher serial decides which mycelium is current. Between two of them, a mycelium from a pulse replaces the current one if it is later.

When a domain has a new state, `sync_at_epoch_ms` is set. The crawler then fetches the named mycelium and the documents that it lists and that are missing. If a host does not answer, the time of the next attempt is stored, with a growing interval (`retry` in the configuration). Documents that the host does not have, or that are invalid, are logged and skipped.

## Bond traversal

A query walks the edges breadth first, one lookup per spore, with limits on depth and on the number of edges. The relation filter applies to each edge that is followed.

## Search index

The vectors are in a separate file (`search.index_path`) and can always be made again. `index_queue` is part of the database, so work is not lost when the node stops or the embedding service is away. The index file records the embedding model and its dimensions; the node refuses to start with other settings until `--rebuild-search` has made a new one.

The index contains a spore as long as any domain lists it. If only the listing domains change, the vector is kept and no embedding is requested.
