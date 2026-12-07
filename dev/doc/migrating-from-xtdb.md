# Migrating from XTDB to RTDB

RTDB is an independent bitemporal database with its own storage format, wire protocols, configuration schema, and query semantics.
It shares no storage directory, log stream, or embedded JVM runtime with XTDB.
This guide summarizes the breaking changes for clients and operators moving from XTDB to RTDB and explains how to migrate bitemporal history using `rtdb-xtdb-import`.

## 1. Migrating data with `rtdb-xtdb-import`

Migration runs client-to-client over public protocols using `rtdb-xtdb-import`.
RTDB never reads XTDB's local directories, cloud buckets, or transaction logs directly.

1. Start your source XTDB node (with pgwire enabled) and your target RTDB node.
2. Run `rtdb-xtdb-import` naming the source pgwire endpoint, the target RTDB endpoint, and every table to migrate:

```shell
rtdb-xtdb-import \
  --source-pgwire postgres://127.0.0.1:5432/xtdb \
  --target-url http://127.0.0.1:6543 \
  --table public.users \
  --table public.orders
```

3. For each table, `rtdb-xtdb-import` queries `SELECT *, _system_from, _system_to, _valid_from, _valid_to FROM <table> FOR ALL VALID_TIME FOR ALL SYSTEM_TIME ORDER BY _system_from, _id`, decodes Transit cells through `rtdb-xtdb-wire`, groups rows by source `_system_from`, and replays one write per distinct source `system_time` into RTDB at that explicit system time.
4. Erasures remove all history from XTDB and are not observable over XTDB SQL, so erasures are never replayed.
5. After replay completes, `rtdb-xtdb-import` reads back the target's full bitemporal history and compares every row against the replayed source history.

### Interpreting the verification report

* **Pass:** `VerificationReport` confirms the count of tables checked, system-time groups replayed, and rows verified with zero discrepancies.
* **Typed refusal (`ImportRefusal`):** Decoding stops before writing if any source row carries a JVM-only Transit kind (`xtdb/clj-form`, `xt/clj-form`, Clojure symbols, `xt/error`, `xtdb/illegal-arg`, `xtdb/runtime-err`, `xtdb/exception-info`, `link`, `xtdb/tx-key`, `xt/path`, `xtdb/key-fn`, or an unrecognized tag).
  Clean or transform those values in the source before re-running the import.
* **Verification failure (`HistoryMismatch`):** Every missing, extra, or differing `(table, id, system_time, valid_from)` row is reported with expected and actual payloads.
  Never repair a failed import target in place; discard the target database, fix the root cause, and re-run from a clean target.

## 2. Wire protocol and client breaking changes

### Error codes and PostgreSQL `D` detail field

RTDB emits typed error codes in the `rtdb.*` namespace rather than `xtdb.*` or `xtdb/` strings.
On PostgreSQL wire, `ErrorResponse` carries standard SQLSTATE codes and human-readable detail text; it no longer serializes XTDB Transit or JSON error maps into the `D` field.
Update client code that parses `D` or matches `xtdb.*` error codes to switch on SQLSTATE or the native `rtdb.error.v1.Error` message.

### Arrow extension type names

Flight SQL, Arrow IPC, and ADBC clients observing Arrow field metadata see RTDB's canonical `ARROW:extension:name` spellings:

| Legacy XTDB name | Canonical RTDB name |
| --- | --- |
| `xt/uuid` or bare `uuid` | `arrow.uuid` |
| `xt/keyword` | `rtdb.keyword` |
| `xt/uri` or bare `uri` | `rtdb.uri` |
| `xt/oid` | `rtdb.oid` |
| `xt/regclass` | `rtdb.regclass` |
| `xt/regproc` | `rtdb.regproc` |
| `xt/set` or bare `set` | `rtdb.set` |
| `xt/tstz-range` | `rtdb.tstz-range` |
| `xt/interval` | `rtdb.interval` |

Legacy `xt/*` extension names and bare `uuid`/`uri`/`set` names are refused on ingress.

### Transit client edge

Transit JSON and MessagePack remain available at the pgwire client edge (`rtdb-xtdb-wire`) for data values only.
JVM-only Transit tags (`clj-form`, throwables, symbols, `link`, `tx-key`, `path`, `key-fn`) are refused at decode.
Update JavaScript clients using `transit-js` to remove JVM-specific `time/zoned-date-time` bracket-stripping read handlers.

### Embedded JVM bindings removed

RTDB does not ship embedded JVM bindings (`bindings/jvm`).
JVM applications connect over Arrow Flight SQL (ADBC or JDBC) or PostgreSQL wire (`pgjdbc`).

## 3. SQL and expression semantics

### Regular expressions and `REGEXP_REPLACE`

RTDB evaluates regular expressions in guaranteed linear time via the Rust `regex` engine.
See [RTDB Regular Expression Dialect](rust-regex.adoc) for the full specification.

* Backtracking constructs (backreferences, lookaround, atomic groups, possessive quantifiers) refuse at bind time.
* Only flags `i`, `s`, `m`, and `x` are accepted.
* `REGEXP_REPLACE` uses PostgreSQL replacement syntax: `\1`–`\9` for capturing groups (checked against the pattern's group count at bind), `\&` for the full match, and `\\` for a literal backslash.
  `$` is an ordinary literal character and is not expanded.

### Unicode strings and checked integer arithmetic

* String lengths, indexing, and regex match offsets count Unicode scalar values (code points), never UTF-16 code units.
* Integer arithmetic and narrowing casts are checked and refuse on overflow rather than wrapping silently.
* Sorting and map key ordering are deterministic (UTF-8 byte key order for decoded maps, schema order for records and `EXPLAIN`).

### XTQL and RA

* Relational algebra (`RA`) input and legacy `#inst` proleptic-Julian dates are removed; `#inst` uses proleptic Gregorian ISO-8601 timestamps.
* Inline Clojure host forms are not supported.

## 4. External sources and configuration

### Configuration and environment variables

* RTDB uses a single YAML configuration schema; EDN configuration files and Java `.properties` files are not supported.
* Environment variables and Prometheus/OpenTelemetry metrics use `RTDB_*` and `rtdb.*` names instead of `XTDB_*` and `xtdb.*`.
* Administrative principals and database names are configured explicitly rather than defaulting to literal `"xtdb"`.

### Kafka ingestion valid-time default and mapping

* Valid-from defaults to the upstream record timestamp (`SourceTime`), never to RTDB transaction commit time.
* Mapping options (fixed table, entity ID field, explicit `Field` valid-from with `SourceTime` or `Refuse` policy on absence, optional valid-to field, tombstone deletes) are configured through RTDB's typed `IngestMapping` rather than Kafka Connect SMTs or custom Java indexer plugins.
* Use `rtdb-source-import` to translate legacy Kafka properties, JAAS configuration, and Connect converters into typed RTDB source bindings.

### TLS material (PEM only)

RTDB accepts PEM-encoded certificates and PKCS#8 private keys only; JKS and PKCS#12 keystores are not loaded directly.
Convert existing keystores before deploying:

```shell
# Export certificate chain from PKCS#12 / JKS to PEM
openssl pkcs12 -in keystore.p12 -clcerts -nokeys -out client.crt
openssl pkcs12 -in keystore.p12 -cacerts -nokeys -out ca.crt

# Export unencrypted PKCS#8 private key to PEM
openssl pkcs12 -in keystore.p12 -nocerts -nodes | openssl pkcs8 -topk8 -nocrypt -out client.key
```
