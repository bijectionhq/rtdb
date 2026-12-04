# RTDB crate consolidation

The first column uses workspace package names with the `rtdb-` prefix omitted.
Sizes count production and feature-gated Rust lines reached from targets in the first graph snapshot.
The map covers every crate up to 3,200 production lines, plus larger crates that participate in the boundary changes.
`types` supplies the target graph’s base and value foundations.
The target homes below use the principal crate named in the [target graph](crate-graph-target.md) for each role.
The `index-*` and `query-*` entries are placement candidates until their respective split worktrees close.

| Crate | Production lines | Band | Current role | Target home |
| --- | ---: | --- | --- | --- |
| `affinity` | 267 | base | rendezvous ranking primitive used by the peer cache and the cell | types |
| `format` | 21,714 | base | file formats: keys, pages, catalog, IPC, envelopes | format |
| `identity` | 1,888 | base | node certificate identity and verification | types |
| `java-date` | 4,828 | base | Java timestamp formatting, temporal literals and collection compatibility | java-date |
| `lineage` | 57 | base | database id, root digests, name rule | types |
| `metrics` | 1,950 | base | the metric registry and logging | observe (runtime module, subject to purity) |
| `observe` | 163 | base | observation vocabulary: metric rows, execution timers, trace spans and the traits that receive them | observe |
| `temporal` | 1,994 | base | bitemporal history resolution | fold |
| `text` | 714 | base | tokenizer shared by search index and residual check | types |
| `tls` | 4,215 | base | key stores | host (process assembly), with source TLS in its leaf |
| `trace` | 388 | base | opt-in runtime trace recording | observe (runtime module, subject to purity) |
| `trie` | 2,788 | base | trie config, memory trie, persisted trie | format |
| `log` | 2,161 | log | one database's log: entries, seat, head install, witnessed time | log |
| `logkeeper` | 224 | log | keeper client and verified storage evidence | log |
| `directory` | 2,552 | store | conditional-put registers; route/name/member/due content is cell | store |
| `store` | 254 | store | byte-level reads, writes and provider observations | store |
| `cache` | 4,030 | keys | buffer pool and ciphertext disk and peer read adapters | keys |
| `crypt` | 3,964 | keys | key generations, envelopes, custody, tokens | keys |
| `keys` | 1,291 | keys | lineage keyrings and unit ciphers | keys |
| `page-patch` | 204 | keys | page-preserving redaction and rebuilt summaries | erasure |
| `storage` | 5,618 | keys | object store composition, I/O admission, and storage capabilities | keys |
| `store-remote` | 1,316 | keys | shared remote object transport and conditional publication | keys |
| `unit-store` | 1,131 | keys | opens and publishes sealed units over the object store | keys |
| `fold` | 2,048 | fold | pure fold decisions | fold |
| `index` | 2,989 | fold | catalog, fold meta, live index, snapshots | fold |
| `index-artefact` | 230 | fold | artefact job and staged-file contracts | fold |
| `index-catalog` | 605 | fold | table definitions, identities and statistics | fold |
| `index-contract` | 12 | fold | passive index component contracts | fold |
| `index-footprint` | 297 | fold | erased version and page locators | fold |
| `index-inventory` | 1,169 | fold | resident trie inventory and derived file membership | fold |
| `index-io` | 387 | fold | passive page and artefact file adapters | fold |
| `index-ledger` | 849 | fold | erase ledger storage adapter and masking marks | fold |
| `index-live` | 2,171 | fold | immutable live row batches, addresses and lineage | fold |
| `index-mask` | 477 | fold | lineage erase and revocation masks | fold |
| `index-meta` | 3,967 | fold | fold metadata and its sub-folds | fold |
| `index-pages` | 2,700 | fold | catalog images, paged table lives and admission | fold |
| `index-reader` | 2,307 | fold | Persisted scan sources, file reads, prefetch and retained batch times | query (scan adapter) |
| `index-snapshot` | 573 | fold | snapshot read custody and memo lifetimes | fold |
| `index-store` | 3,240 | fold | ordered Store reads, bounds and derived writes | fold |
| `index-writer` | 326 | fold | folded Store writer claims and fences | fold |
| `plan` | 5,312 | fold | logical plan and catalog vocabulary | plan |
| `query-accelerate` | 805 | fold | Candidate IID selections and passive search and ordered scan ports | query |
| `query-aggregate` | 1,312 | fold | Aggregate result typing, scalar reducers and percentile ranks | expr |
| `query-columnar` | 6,389 | fold | Arrow predicate masks, layout checks and funded float-vector packing and relayout | columnar |
| `query-cursor` | 110 | fold | Funded rows and pages with passive cursor contracts and scan counters | plan |
| `query-explain` | 948 | fold | Funded logical plan descriptions and operator names | query |
| `query-fragment` | 1,362 | fold | Delegated scan requests and funded Arrow IPC framing | query |
| `query-functions` | 9,013 | fold | Typed SQL predicate comparison kernels | expr |
| `query-operators` | 2,816 | fold | Relational decorrelation, child rewrites and optimizer column identifiers | query |
| `query-prepare` | 772 | fold | Funded compiled plan schemas, templates and admission caches | query |
| `query-scan` | 886 | fold | IID page planning and merge ordering for scans | query |
| `query-set-keys` | 1,439 | fold | Scalar key comparison, equality hashes and insertion-ordered hash lookup | columnar |
| `query-sort` | 1,794 | fold | Funded batch sorting, prefix selection and spill run merging | query |
| `query-system` | 292 | fold | System-table definitions, catalog bindings and allocation bounds | query |
| `spatial` | 1,000 | fold | spatial artefacts | spatial |
| `xtql` | 3,172 | fold | XTQL front end | xtql |
| `maintenance` | 3,890 | writer | compaction, artefact lane, GC jobs | writer |
| `tx` | 22,277 | writer | transaction admission and the resolution port | writer (keep its resolution contract low enough for resolve) |
| `reclaim` | 7,494 | erasure | reachability, authenticated ledger, disposal, erase decisions | erasure |
| `edge` | 632 | edge | SNI splice, client routing and peer relay | edge |
| `adapter` | 3,106 | serve | adapter protocol over Flight | adapter-server |
| `adapter-server` | 1,238 | serve | adapter v1 Flight server and database routes | adapter-server |
| `auth` | 2,073 | serve | authentication and grants | session |
| `flight-wire` | 830 | serve | Flight Arrow IPC and transport status encoding | native-api |
| `kafka-connect` | 17,884 | serve | Kafka Connect ingestion | kafka (leaf, after lifting ingestion dependencies) |
| `native-api` | 1,048 | serve | native database and administration protocol | native-api |
| `node` | 12,355 | serve | database serving, sessions, read selection | node |
| `pg-codec` | 4,422 | serve | Postgres value codec | pgwire (retain codec separately if source consumers require it) |
| `pg-source` | 1,905 | serve | Postgres change-data capture | pg-source |
| `session` | 1,433 | serve | SQL session state and service ports | session |
| `store-api` | 821 | serve | ordered Store protocol | store-api |
| `azure` | 2,704 | backend | Azure object store | azure |
| `gcs` | 293 | backend | GCS object store | gcs |
| `s3` | 2,399 | backend | S3 object store | s3 |
| `store-fs` | 2,354 | backend | filesystem object store | store-fs |
| `ffi` | 2,811 | process | C ABI | ffi |
| `filesystem-observer` | 736 | process | filesystem source binary | filesystem-observer (binary) |
| `host` | 9,200 | process | shared node assembly, configuration and listener lifecycle | host |
| `identity-issuer` | 104 | process | certificate issuance Lambda binary | identity-issuer (binary) |
| `multi` | 341 | process | command-line process launcher | multi (binary) |
| `conformance` | 2,186 | test | conformance harness | testkit |
| `e2e` | 0 | test | end-to-end integration harness | e2e (end-to-end harness) |
| `simulation` | 825 | test | deterministic simulation inputs | testkit |
| `testkit` | 2,262 | test | shared test fixtures | testkit |

The `base` directory contains timestamp source mounted by `types` and has no workspace package.
The `multi-cli` directory contains a launcher source outside workspace membership, so consolidation starts by checking its active consumers and proof mounts.

## Boundaries

- Store owns passive byte transport and conditional registers.
  Keys owns passive sealing, custody, remote transport and plaintext access, while its cache monitors retain admitted buffers and coordinate fetches.
  Erasure owns passive page replacement and the active passes that schedule it.
- Native API owns passive Flight framing and status encodings shared by the serving protocols.
  Each protocol keeps the session and request state it already owns.
- Base owns passive identity, lineage, tokenization and rendezvous values.
  Observation traits stay available to pure consumers, and runtime recording and metric registration must preserve that dependency direction.
- Fold owns passive catalog and history decision state, while query owns passive funded read values and the drivers that execute them.
  Move each contract to the lowest named owner that can provide it without a cycle, and confirm the placement against the post-split graph.
- Backend leaves and process entry points keep independent packages.
  Test fixtures are passive objects under `testkit`.
