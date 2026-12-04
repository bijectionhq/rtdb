---
title: External Sources
---

A secondary database can be backed by an external source.
Rather than accepting transactions from clients, it subscribes to an upstream feed and records what it reads as XTDB transactions.

The database is then a read-only mirror of that upstream — it rejects writes from the [Postgres wire-compatible server](/ops/config#postgres-wire-compatible-server) and the [Flight SQL server](/ops/config#flight-sql-server), and tracks the upstream as it changes.

## Supported sources

Postgres

: Change-data-capture from a Postgres database — see [Postgres External Source](/ops/external-sources/postgres/setup).

Kafka Connect

: Records from a Kafka Connect topic — see [Kafka Connect External Source](/ops/external-sources/kafka-connect/setup).

## Configuring an external source

An external source is set up when you [attach the secondary database](/about/dbs-in-xtdb#attachingdetaching-secondary-databases-v21): add an `externalSource:` entry to the `ATTACH DATABASE` config, alongside its `log:` and `storage:`.

See each source's setup guide for the specifics.

## Declaring a source on a Multi database

On a Multi cell a database declares its source through the adapter's lifecycle API rather than an `ATTACH DATABASE` config, and the database's own writer ingests it.

1. Store the source's credential in the key home of the cell's storage domain, under a name of your choosing:

   ```sh
   rtdb-multi source-credential --config node.yaml --name orders-pg --credential-file orders-pg.json
   ```

   Run it where the key home's write role is held.
   The file holds the whole connection, secret included, as JSON.
   For Postgres it is `{"hostname": "...", "port": 5432, "database": "...", "username": "...", "password": "..."}`.
   For Kafka Connect it is `{"bootstrapServers": "...", "properties": {...}, "schemaRegistryUrl": "..."}`, where `properties` holds the client settings, SASL secrets included.
   Running it again under the same name rotates the credential; a source reads the new one when it next connects.

2. Declare the source with a `SourceSpec`: its kind (`xtdb.postgres.proto.PostgresSourceConfig` or `xtdb.kafka.connectsrc.proto.KafkaConnectSourceConfig`), its settings encoded as that kind's message, and the credential's name.
   The settings name no remote: the connection is the credential's, and settings that name a remote are refused.
   No request carries the secret.

   - `create` with a `source` makes the database already bound to it, reading from upstream's start.
     If the source is refused, for example because its kind is not registered, the create is refused and no database is made.
   - `bind_source` binds an existing database's source, replacing the one it runs.
     An explicit `cursor` starts it where a restore left it; without one it reads from upstream's start, a snapshot first.
   - `unbind_source` stops it.
     The rows it ingested stay, and releasing the upstream slot or consumer is yours.

Each is idempotent under its retry key.
A fork of the database inherits its binding but runs no source until it is bound itself, with its own slot or consumer.

## Ingest-only nodes

External sources can also run on a dedicated ingest-only node — a node with no query surface, useful for scaling ingestion independently of the nodes serving queries.
See [Ingest-only nodes](/ops/config#ingest-only-nodes-v22).

## Erasing data from a source-backed database

An erase removes the rows from the database, and ingest keeps them from coming back: a replay of upstream, or a fresh snapshot of it, does not restore an erased row.
If upstream later writes the same row again, through its change stream, the database takes the new write.

An erase does not delete anything upstream.
The source database or topic still holds the row, and anything reading it directly still sees it.
To erase a data subject, erase it at the source as well.
