# RTDB architecture and crate taxonomy

This is the single crate taxonomy and dependency contract for the Rust workspace, paired with one architecture record and one Allium specification per subsystem.
The numbered dependency bands below run from Foundation up to Artifacts.
Transport and security (3) and Storage and log (4) are separate bands at the same rank: neither is above the other, and each edge between them is named.
An arrow `A -> B` means A depends on B.
Dependencies point to the same or a lower layer, with the exceptions under [Known violations](#known-violations).
Normal and build dependencies, including optional and target-specific declarations, must follow the permissions below.
An unlisted dependency is forbidden unless its exact edge is recorded under [Known violations](#known-violations).

## Subsystem map

| Subsystem | Spec | Lean namespace | Record | Owning crates |
| --- | --- | --- | --- | --- |
| `rtdb` | [rtdb.allium](../../spec/rtdb.allium) | `RTDB.Env`, `RTDB.System` | [README.md](README.md) | workspace-wide guarantees and premises |
| `history` | [history.allium](../../spec/history.allium) | `RTDB.Core.History` | [history.md](history.md) | `rtdb-history`, `rtdb-frame-evidence`, `rtdb-format`, `rtdb-format-keys`, `rtdb-cow-tree`, `rtdb-fold-contract`, `rtdb-fold-core`, `rtdb-fold-persisted` |
| `writer` | [writer.allium](../../spec/writer.allium) | `RTDB.Writer` | [writer.md](writer.md) | `rtdb-writer`, `rtdb-dr-export`, `rtdb-writer-retention`, `rtdb-writer-index`, `rtdb-tx`, `rtdb-tx-derive`, `rtdb-tx-contract`, `rtdb-resolve` |
| `read` | [read.allium](../../spec/read.allium) | `RTDB.Read` | [read.md](read.md) | `rtdb-database`, `rtdb-adapter-feeds`, `rtdb-fold-persisted`, `rtdb-query`, `rtdb-query-scan`, `rtdb-session` |
| `sql` | [sql.allium](../../spec/sql.allium) | `RTDB.Query` | [sql.md](sql.md) | `rtdb-sql-syntax`, `rtdb-sql`, `rtdb-lang`, `rtdb-plan`, `rtdb-eval`, `rtdb-query` |
| `catalog` | [catalog.allium](../../spec/catalog.allium) | `RTDB.Catalog` | [catalog.md](catalog.md) | `rtdb-catalog`, `rtdb-fold-persisted`, `rtdb-format` |
| `compaction` | [compaction.allium](../../spec/compaction.allium) | `RTDB.Reclaim.Compaction` | [compaction.md](compaction.md) | `rtdb-maintenance` |
| `reclamation` | [reclamation.allium](../../spec/reclamation.allium) | `RTDB.Reclamation` | [reclamation.md](reclamation.md) | `rtdb-reclaim`, `rtdb-gc`, `rtdb-erasure`, `rtdb-erase-ledger`, `rtdb-file-rewrite` |
| `control-plane` | [control-plane.allium](../../spec/control-plane.allium) | `RTDB.ControlPlane` | [control-plane.md](control-plane.md) | `rtdb-cell`, `rtdb-pool-feed`, `rtdb-cell-custody`, `rtdb-cell-ingress`, `rtdb-cell-records`, `rtdb-cell-registers`, `rtdb-cell-membership` |
| `trust` | [trust.allium](../../spec/trust.allium) | `RTDB.Trust` | [trust.md](trust.md) | `rtdb-crypto`, `rtdb-trust`, `rtdb-auth`, `rtdb-identity`, `rtdb-identity-records`, `rtdb-identity-aws`, `rtdb-outbound` |
| `log` | [log.allium](../../spec/log.allium) | `RTDB.Log` | [log.md](log.md) | `rtdb-log`, `rtdb-served` |
| `storage` | [storage.allium](../../spec/storage.allium) | `RTDB.Storage` | [storage.md](storage.md) | `rtdb-blob`, `rtdb-seal`, `rtdb-keys`, `rtdb-dr-recovery`, `rtdb-recovery-proof`, `rtdb-unit-contract`, `rtdb-unit-store`, `rtdb-lineage`, `rtdb-reclaim-ledger`, `rtdb-read-tiers`, `rtdb-token-issuer`, `rtdb-scratch`, `rtdb-store`, `rtdb-keys-fs`, `rtdb-store-fs`, `rtdb-s3` |
| `transaction` | [transaction.allium](../../spec/transaction.allium) | `RTDB.Transaction` | [transaction.md](transaction.md) | `rtdb-schema`, `rtdb-bounds`, `rtdb-series`, `rtdb-read`, `rtdb-typed-plan`, `rtdb-changes`, `rtdb-submit`, `rtdb-query`, `rtdb-tx`, `rtdb-tx-derive`, `rtdb-session`, `rtdb-wire`, `rtdb-client-api`, `rtdb-client`, `rtdb-adapter-api`, `rtdb-adapter-server`, `rtdb-adapter-services`, `rtdb-operator-client`, `rtdb-grpc-transport`, `rtdb-flight-sql`, `rtdb-native-api`, `rtdb-pgwire` |
| `search` | [search.allium](../../spec/search.allium) | `RTDB.Search` | [search.md](search.md) | `rtdb-text`, `rtdb-lang`, `rtdb-sql-indexes` |
| `ordered-index` | [ordered-index.allium](../../spec/ordered-index.allium) | `RTDB.OrderedIndex` | [ordered-index.md](ordered-index.md) | `rtdb-sql-indexes` |
| `vector` | [vector.allium](../../spec/vector.allium) | `RTDB.Vector` | [vector.md](vector.md) | `rtdb-sql-indexes` |
| `spatial` | [spatial.allium](../../spec/spatial.allium) | `RTDB.Spatial` | [spatial.md](spatial.md) | `rtdb-geometry`, `rtdb-sql-indexes` |
| `index` | [index.allium](../../spec/index.allium) | `RTDB.Index` | [index.md](index.md) | `rtdb-index`, `rtdb-index-section`, `rtdb-typed-index`, `rtdb-text-epochs`, `rtdb-index-witness`, `rtdb-storage-encoding` (`index_key`) |

Query semantics (`RTDB.Query`) are hand-written Lean over bridge-translated `rtdb-plan` types.
`spec/sql.allium` records SQL expression and statement semantics.

External connectors submit data through RTDB's transaction surface and own upstream ingestion and its cursors.

## Database API

`rtdb-adapter-api` owns the single `RtdbClient` transport and the request, frame, receipt and capability messages for `rtdb.v1.Rtdb`.
`rtdb-operator-client` owns the authenticated operator dialer and the command codecs it shares with the listener.
`rtdb-grpc-transport` opens a client channel over a single supplied stream.
`rtdb-adapter-services` handles dispatch and the structured executor.
`rtdb-native-api` implements the statement execution port with the SQL session planner.
Both routes reach the guarded writer.
The query planners and change producers still have separate execution paths.

## Row addressing

The SQL binder and typed table definition check that a partition column leads an explicitly declared composite primary key.
Application columns such as `_place` have no built-in semantics.
`rtdb-schema::model::PrimaryKey` holds the ordered first field and the remaining encoded fields.
The adapter and the transaction log carry the full key as one byte string and use the same split as Arrow row admission.
The catalog routes secondary entries by the materialized first field.
A whole-table guard outside a writer epoch checks Write and unrestricted Read before acquiring the all-owner turn.

## Shared terminology

| Type | Meaning |
| --- | --- |
| `rtdb_storage_encoding::coord::Cut` | Database ID and history version used as a read or receipt basis. |
| `rtdb_writer::acknowledged::Cut` | Database ID, writer epoch and expected final log position of one append group, checked on acknowledgement. |
| `rtdb_flight_sql::ticket::Cut` | Sealed ticket's choice of a snapshot token or database visibility times for a query. |
| `rtdb_catalog::publish::ForkEdge` | Inherited catalog boundary with the predecessor's space, the log position and version of its root, and the evidence digest. |
| `rtdb_unit_store::lineage::ForkEdge` | Pins a parent root during publication of a copy-on-write snapshot. |
| `rtdb_domain::scope::ScopeFilter` | Opaque scopes whose rows a read admits. RTDB compares them and [knows no policy](trust.md#opaque-scope-isolation). |
| `rtdb_storage_encoding::key_id::KeyId` | Opaque identity of an erasure unit, which an erase closes. |

## Evidence types

[Evidence types](evidence.md) states the one shape of a value that permits a step which cannot be undone, and lists each such type with its constructor, kind and consumer.
[What 100% proof coverage would cost](coverage-cost.md) estimates what is open, and gives three meanings of 100%. It holds no decision.
[Errors and answers](errors-and-answers.md) lists each place on the deletion, close and reply paths where an error becomes an answer, with its verdict.
[Storage outcomes](storage-outcomes.md) states the four classes in which a request ends, the ten reasons of a refusal, and how a caller names a request.
[What a cell stores, and what ends it](stored-growth.md) has a row for each stored kind: who deletes it, on what beat, and what grows without bound.
[Version fence](version-fence.md) lists each stored format and each connection with the tag or version that is checked before anything behind it is decoded.
[Who may write a new schema during an upgrade](schema-admission-proposal.md) is a proposal, and nothing in it is built.
[What happens to a record that a suspension should not hold](suspension-evidence-proposal.md) is a proposal, and nothing in it is built.
[How a writer opens from the root the log names](root-from-log-proposal.md) is a proposal, and nothing in it is built.
[How a damaged object is repaired from its recovery copy](damaged-object-repair-proposal.md) is a proposal, and only the incident is built.
[How stored objects are read again to find damage](object-scrub-proposal.md) is a proposal, and nothing in it is built.
[How a large index is cut into objects](index-section-form-proposal.md) is a proposal, and nothing in it is built.
[How to change the spatial cell recipe without refusing cold reads](spatial-recipe-proposal.md) is a proposal. Recipe v3 came with a reset instead.
[Signed consent for Create and inherited Attach](placement-consent-proposal.md) is a proposal, and nothing in it is built.
[Chains that need their account](account-bound-chains-proposal.md) is a proposal, and nothing in it is built.
[What an audited read must prove](read-audit-proposal.md) is a proposal, and only its first step, the refusal, is built.
[Native query pages that continue by key](native-page-by-key-proposal.md) is a proposal, and only the range in the ordered claim is built.
[How long a read may run, and how much CPU it may use](read-bound-proposal.md) is a proposal, and only the time of a statement is built.
[What a cell does while Control is away](control-outage-proposal.md) says how a node starts and a landed commit is answered without Control, and what is not built.
[How a keeper accepts evidence of a CA that may no longer connect](logkeeper-retired-ca-proposal.md) was a proposal to Logkeeper, which has built it. RTDB still refuses a retired CA.
[Which evidence still needs a former CA](ca-census-proposal.md) is a proposal, and nothing in it is built.
[Fresh and kept evidence under Logkeeper's two verifiers](logkeeper-verifier-split.md) sorts each of our checks into fresh and kept.
[Opening the region fence without the restore](region-fence-proposal.md) is a proposal, and nothing in it is built.
[When the recovery region is out of reach](second-region-outage-proposal.md) is a proposal, and only its metrics are built.
[Binding a relayed call to its client](client-channel-binding-proposal.md) is a proposal, and nothing in it is built.
[Who may ask for what](access-tables.md) lists the calls between nodes and Control, with what the receiver trusts and what proves it, and the calls of clients, with what a caller learns of a database that is not its own.
[How long a recorded answer is held](held-answers-proposal.md) is a proposal, and its end after 24 hours is built.
[How a write session waits for memory](memory-wait-proposal.md) is a proposal, and nothing in it is built.
[How much memory one SQL transaction may take](transaction-memory-proposal.md) is a proposal, and nothing in it is built.
[A signed statement of how a database ended](signed-end-proposal.md) is approved, and `Cell/DatabaseEnd` and `rtdb head-look` serve its two halves. Its parts on "disposal settled" and on the digests in heads are proposals.
[SQL numbers and casts](sql-numbers-proposal.md) records twelve decided rules with their commits. The last three are open to a veto.
[SQL takes the columns and backfills of a typed table from its definition](sql-backfill-proposal.md) says how SQL and XTQL show them. The `rtdb.v1` feed does not yet.
[Which readers an erase tells](erase-labels-proposal.md) is a proposal, and nothing in it is built.
[An erase that is done needs less memory](settled-erases-proposal.md) is a proposal, of which only the record of the settled erases is built.
[A text index that keeps no counts in the head](text-count-build-proposal.md) is a proposal, and only its refusals and the reading of due rows are built.
[A raised history floor and the cold archive](archive-floor-proposal.md) is a proposal, and only its first rule is built.
[Old row addresses leave the head](row-address-pages-proposal.md) is a proposal, and nothing in it is built. It lists every section of the head and what trims it.
[Instant series leave the head](series-form-proposal.md) is a proposal, and nothing in it is built.
[Which stored formats to change before the first data](format-changes-before-first-data.md) is a proposal, and nothing in it is built.
[One moment at which old databases stop opening](format-break-plan.md) is the plan for that proposal, and nothing in it is built.
[Where RTDB ends and Bijection begins](bijection-boundary-endgame.md) maps each RPC of today to six storage primitives, a database router or the caller, and only its first step is built.
[Where code under the Functional Source License came from](license-provenance.md) says why four crates once declared that license, why none does now, and what the owner must still decide.

## 1. Foundation

**Crates.** `rtdb-arrow-ipc`, `rtdb-bounds`, `rtdb-budget`, `rtdb-buggify`, `rtdb-clock`, `rtdb-codec-derive`, `rtdb-columnar`, `rtdb-crypto`, `rtdb-domain`, `rtdb-effects`, `rtdb-format`, `rtdb-format-keys`, `rtdb-frame-evidence`, `rtdb-geometry`, `rtdb-guidance`, `rtdb-history`, `rtdb-index`, `rtdb-index-section`, `rtdb-index-witness`, `rtdb-ipc`, `rtdb-observe`, `rtdb-read-token`, `rtdb-recovery-proof`, `rtdb-register-schema`, `rtdb-run-plan`, `rtdb-scalar`, `rtdb-schema`, `rtdb-schema-vocab`, `rtdb-seal`, `rtdb-series`, `rtdb-sql-syntax`, `rtdb-storage-encoding`, `rtdb-text`, `rtdb-text-epochs`, `rtdb-typed-plan`, `rtdb-unit-contract`, `rtdb-value`, `rtdb-wire-build`.

**Owns.** Shared identities, values, time values, effect ports, errors, budgets, columnar primitives, compatibility routines, tokenization and persisted encodings.
`rtdb-unit-contract` owns object keys, storage roots, unit names, page overlays, recovery evidence, collection decisions and storage refusals.
Its only workspace inputs are `rtdb-format-keys`, `rtdb-scalar`, `rtdb-storage-encoding` and `rtdb-value`.
Recovery export can name a sealed unit without linking either the unit store or the provider port directly.
`rtdb-scalar` owns the pure order, number and byte-key primitives below every value and the row arithmetic of `LEAD`, `LAG` and `row_number` (`window_target`), which both engines share, and the microsecond `Timestamp` ([scalar.md](scalar.md)).
It has no default dependencies.
Only timestamp serialization enables its optional `serde` dependency.
`rtdb-value` re-exports them under its own paths.
`rtdb-value` owns passive values, time, identities, numeric text, error values, diagnostic JSON and canonical scalar encodings.
It also owns what the query engine and the PostgreSQL wire both read of PostgreSQL's values: the catalog of its types (`pg_type`), the lexer of an array text (`array_text`) and the reader of ISO-8601 intervals (`temporal_text::iso_interval`).
It owns no request, cell, scope or retention rule.
Its `outcome` and `ending` modules stay, because the `Kind` of an error states whether the failed work took effect and how the answer ends.
Its `codec` module owns the canonical bytes of a stored record: the trait `CanonicalCodec`, the forms of the fields, and the law that what was written reads back, that no value has two forms and that no two values share their bytes.
It owns the one error vocabulary: the `Kind` tree, the `Code` an owner declares bound to one kind in its `errors.rs`, and `Anomaly`, whose `code` is that typed `Code`; `Kind::code` names each kind's own `rtdb.error/<family>-<leaf>` code, which is the only code any carriage writes or decodes.
Its default features are empty, and Arrow-backed values opt in via `arrow`.
The internal `rtdb-storage-encoding` crate owns persisted schema framing, history coordinates, page layout and merge, composite row and index keys, HyperLogLog registers, exact sums and planner limits.
Its `algebra` module owns the laws proved once for every type, and the functions that rest on them: `algebra::cut` is the one bisection that ordered lookups call, over a slice or over places that the owner reads itself.
`algebra::heap` is the one heap of ordered runs that compaction and the ordered page merge call.
`algebra::join` owns the laws of what only rises and the raise of an optional mark, and `algebra::fold` the laws of a total over a sequence.
Its `object` module owns the stable object references and storage key codec used by persisted formats.
Its `id` module owns `TableIids` and `RowIids`, and delegates keyed derivation to the lineage's keying implementation.
`rtdb-codec-derive` is the derive of `rtdb_value::codec::CanonicalCodec`. A new stored record of fixed fields, lists and variants derives it, and its owner checks after the read what else it demands.
`rtdb-domain` owns cluster, deployment cell, tenancy and authorization identities, including the account states shared by cell administration and certificate admission, and the erasure assurances that the key service states and a purge receipt repeats.
Its `birth_terms` module owns what a birth signs: the statement of its creator, and the audience under its salt.
Its [birth](../../rust/crates/domain/src/birth.rs) and [retry identity](../../rust/crates/domain/src/retry_identity.rs) modules define the effective feed key, lifecycle windows and fixed-width administrative key codec, `end_order` names the order that ended a database, `pause` the pause between two attempts, and `traffic_lane` the setting and allowed lane names.
`rtdb-wire::grpc` owns the traffic lane header and checks reserved metadata names against each service’s allowlist.
The cell owns the clock evidence, receipt cutoff and reservation decision.
Its `scope` module owns the scopes that a caller may read and write and the labels that they admit. The labels of stored cells need its feature `arrow`.
Its `table_versions` module owns the versions that a database checks, and `cut_selection` the rule by which a version or a cut is admitted.
Its `plaintext_hold` module bounds how long each owner may keep plaintext after an erase.
Its `lapse` module owns when a leased claim ends. It stands here and not in `rtdb-reclaim`, because the effects, the history and the typed layer below that crate judge leases as well.
Its `claim::reads` module owns the `ClaimReads` accumulator for one transaction's reads, `claim::footprint` the passive bounded claim footprint used by bound plans, and `admission::client_tag` the tag that a client's admission is bound to.
Its `claim::evidence` module owns the claim that a query's caller carries and the evidence behind it. `rtdb-token-issuer` seals and opens the token.
Its `cell` module owns the ownership key of a row (`Cell`) and the ranges over it, `pool::need` what still needs a pool that is asked to retire, and `erase_observation` what a caller may conclude from the erase dependency beside an answer.
Its `region_answer` module owns whether a cell in regional recovery may answer, and `RegionServed`, the evidence of it. `rtdb-writer` alone calls `admit_region`, over what the cell's write fence says, and the readers only take the value.
Its `liveness` module owns the rule of when a row with an expiry is live, and `typed_tables` the names of the typed tables and what a name alone decides, for the layers that read a page or a catalog entry without its typed definition.
`rtdb-schema` owns table, column and index declarations, their validation and evolution, row images and instant samples.
Its `errors` module declares the refusals of declarations, typed requests and the rows that they read, for every crate above it.
Ordered key spans and primary cursor comparison belong to `rtdb-storage-encoding`.
Its `digest` module streams a serialized value into SHA-256 without holding its bytes (`Sha256Writer`).
`rtdb-schema-vocab` owns the words that a schema is written in: the system columns and periods (`system_column`), the backfill of a later column (`relation_types`), the declaration of a side index with the name of its kind (`index_declaration`), and the object ids of the schemas that every database has (`built_in_schema`).
The planner and the binder of SQL take them from there, so neither links a storage format.
It depends on `rtdb-value` alone.
`rtdb-budget` owns memory admission, allocation lifetimes and allocation-shaped containers.
Its `traffic_lane` module owns the default scan concurrency limit shared by query execution and adapter admission.
Its `admission` module owns the port through which the operators of a read charge their memory.
`rtdb-arrow-ipc` is RTDB's reader and writer of Arrow IPC: Apache's `arrow-ipc` 58.4.1 with the changes that its [RTDB-PATCHES.adoc](../../rust/crates/arrow-ipc/RTDB-PATCHES.adoc) lists.
It allocates what it decodes through its caller's `BufferAllocator`, and a corrupt message is an error in it and not a panic.
It has a name of its own, so a workspace that links RTDB keeps the `arrow-ipc` of crates.io, and production code of RTDB may not use that one (`third_party.json`).
`parquet` and `arrow-flight` link the crate of crates.io. Through them RTDB decodes no batch, and only the Arrow schema that a Parquet file carries in its metadata.
Arrow and Parquet use the registry's 60.3.0 kernels, including native interval copies inside nested arrays.
`arrow-flight` 60.1.0 uses these same arrays and IPC with the workspace's Tonic 0.14.5.
A workspace linking RTDB needs no crates.io overrides.
`rtdb-columnar` owns funded batch layouts, cursors, cells and selections, the Arrow schema translation bound (`ipc::schema_translation_bound`), and document normalization (`documents::{Documents, ArrowDocuments}`).
`rtdb-crypto` owns canonical public keys, deterministic signed envelopes, AES-GCM, AES-SIV and HKDF-SHA256.
The shared crate `bijection_effects` owns the one runtime port every core crate takes: timers and waits (`Monotonic`, `Tick`), CPU offload, owned tasks and joins that poll in argument order, randomness draws (`Entropy`), the boot-clock reading that keeps counting through suspend, and host wall readings (`WallClock`, `WallTime`), which decide nothing.
`rtdb-clock` measures elapsed time across host suspension and computes certificate cutoffs over the shared clock ports.
The default `rtdb-effects` supplies ports without a runtime, and re-exports `rtdb-run-plan` as `plan`.
`rtdb-run-plan` owns the passive plan of a decision that needs answers from I/O, its law and the loop that runs it, and depends on no crate.
The `host` feature adds the production bundle, task and actor drivers and ambient draws.
`rtdb-effects` owns RTDB's assembly of that port: the root-assembled `Effects` bundle, the thread CPU meter (`CpuMeter`), the production bundle (`system`, over Logkeeper's `Host`, the only code that names it), and the paused-runtime builder `DeterministicEffects`.
`rtdb-buggify` owns fault sites and deterministic thread scope without a runtime.
Callers name it directly.
`rtdb-guidance` supplies coverage callbacks, corpus management and fault mutation to simulation tests only.
The `relay` module of `rtdb-domain` judges a relayed answer by the count of this host's clock since it asked, and owns the `RelayWitness` that crosses a hop.
Logkeeper's law judges one witness and bounds a rate.
The `actor` module of `rtdb-effects` owns the one loop of an Active Object over a pure core: `contract::ActorCore` (one message in, the next state and the effects to start out), `drive`, which holds the state and every running effect, `run_passes`, which drives the `passes` core for work that falls due and is taken up one pass at a time, `exclusive::ExclusiveCore` and `drive_exclusive` for an actor that does one act at a time on what it alone holds, where the state orders the sources it listens to and says which of them end an act early, and for tests `tla`, which writes the transitions of a core as a TLA+ module.
`rtdb-history` owns the ordered entry sections, passive register contracts, canonical birth, fork selection and authenticated opening, history pins, physical erasure time bounds, and the change-position postings shared by persisted and embedded history. It is [internal to RTDB](#internal-crates).
It names no type of Logkeeper's contract: a birth is placed by the plain words of `LinePlace`.
`rtdb-frame-evidence` owns what a reader proves from a signed Logkeeper frame: the frame header and its coordinates, commit proofs, the decision log's frames, writer fences, selected historical cuts, retained lineage pages, unborn proofs, the audit chain and the certificates.
It stands in Foundation over `rtdb-history`, because clients and the embedded engine verify the same frames as the servers. It is internal to RTDB too.
`rtdb-value` checks client parameters over values.
`rtdb-schema-vocab` owns the opaque event admission bytes and the choice of copy format.
`rtdb-tx-contract` owns retained anomalies and their funded JSON encoding.
`rtdb-wire` owns the session basis token codecs.
`rtdb-format-keys` owns table keys, index specifications, trie filters and structural log records, including the dedicated turn codec.
It uses packed bits from `rtdb-value` and needs neither Arrow nor prost.
It projects owned values onto key and vector representations using `rtdb-value/owned`.
The `eval` feature of `rtdb-sql-indexes` adds spatial and vector kernels and the search scalar definitions.
The `storage` features of `rtdb-writer-index` and `rtdb-writer-retention` add persisted execution to publication and floor decisions.
The `record-codec` feature of `rtdb-log` adds compressed record framing and replay.
`rtdb-format` owns the trie encoding and layout, the pages of events in Arrow IPC files and their projection (`ipc`) and the funded framing of a stored batch.
`rtdb-ipc` owns Arrow IPC messages under RTDB's memory accounts: what a message may make its decoder allocate, and the readers and writers of streams, schemas, files and file blocks.
Hosted readers opt into `lz4` and `zstd` independently of the storage format.
It knows no stored object and no protocol.
A crate that only carries Arrow messages depends on it without linking `rtdb-format`.
`rtdb-grpc::flight` decodes Flight uploads and `rtdb-pgwire::codec` holds the codecs of `COPY` (`copy_input` and `copy_stream`).
`rtdb-geometry` adapts Datum’s `bijection-geometry` to RTDB’s spatial read errors and reference accounting.
Datum owns the geometry kernel, coordinate spaces, WKB codec, exact and prepared predicates, envelopes, measures and spatial cover keys.
`rtdb-wire-build` writes the table of message sizes for the build scripts of `rtdb-wire` and `rtdb-adapter-api`. No crate links it.
`rtdb-read-token` seals and opens the read tokens whose payloads `rtdb-index` declares, over `rtdb-seal`, and holds no key.
`rtdb-recovery-proof` owns what anyone can check about the recovery of a lost Cell from bytes and public keys alone: the certificates, cuts, fences and failover receipts, their COSE codec and the verified values that only their checks make.
It opens no key, reads no store and waits on nothing, so it has no edge above Foundation.
`rtdb-observe` defines observation traits and the values they carry.
`rtdb-sql-syntax::ident` owns the single SQL lexicon and the identifier quoting and folding rules shared with `rtdb-lang`.
`rtdb-lang/eval` takes only this dependency-free module.
The `parser` feature adds the lexer, recursive-descent and Pratt parser, exact RTDB-only AST, `ParseBudget`, and furthest-failure `SyntaxError`.
`rtdb-lineage` takes its timestamps directly from `rtdb-scalar`.
`rtdb-seal` owns pure cryptographic sealing constructions (`Frames` and `Record`), key-source typing (`KeySource`, `KeyMaterial<S>`, `Sealed<S>`) and consumer-built AAD `Binding` with no I/O or key storage.
It also owns the page and chunk descriptors consumed by the unit sealer.
`rtdb-text` owns text analysis, the text query grammar and BM25 scoring primitives shared by indexing and querying.

`rtdb-index-section` owns signed version-exact entries, incremental `HeadSection` and immutable `Section` runs, outlines and exact additive summaries.
`rtdb-index` owns projections, router generations, vector routing, place occupancy and the passive AES-SIV read-token envelope.
`rtdb-text-epochs` owns cut-pinned text corpus deltas, drift-bounded per-label statistics epochs, multi-owner partials and source-backed erasure folds.
`rtdb-index-witness` owns derived-read footprints, sealed witness evidence and live commit matchers over signed index sections.

**Forbidden knowledge.** Keep database operation, provider clients and database scheduling outside Foundation.
Foundation's value and decision code receives time as data or through the runtime port, and `rtdb-effects` supplies its implementations.
No core crate reads an ambient runtime (`Handle::current`, `spawn_blocking`, `Instant::now`, `SystemTime::now`, `tokio::join!`): a monotonic reading reaches a safety decision only as an origin of `logkeeper_law`'s X-5 functions, and a wall reading reaches none.
`tools/crate-graph/purity.py` refuses a Tokio timer or an OS clock read in the production code of every crate below the roots, except the readers its `CLOCK_READERS` names with their reasons.
It also refuses there a fresh UUID, a system random source and a `tokio::spawn`: identities come from the `Entropy` port, and a task starts through `rtdb_effects::task::spawn`.
It also refuses a hash map or hash set in the crates its `DECIDING` names, unless the file allows `clippy::disallowed_types` and says why no walk decides anything.
The workspace denies the methods in the root `clippy.toml`, which resolves types and so sees `Instant::elapsed`.
A crate that also denies `clippy::unwrap_used`, `expect_used`, `indexing_slicing`, `panic` and `unreachable` there may not panic: a state that should be impossible is a typed refusal, or a narrow allowance names what rules it out.
`rtdb-telemetry` owns their recorders and exporters.

**Allowed dependencies.** `rtdb-scalar` takes no crate at all, for tests as well.
Within RTDB, `rtdb-value` takes only `rtdb-scalar` and `rtdb-codec-derive`, and `rtdb-storage-encoding` takes only `rtdb-value`.
The others take Foundation only, plus `logkeeper-contract` for the frames that `rtdb-frame-evidence` verifies, Logkeeper's pure `logkeeper-law` for `rtdb-domain`'s `lapse` and `rtdb-history`'s `settle` modules, `logkeeper-primitives` for budgets and `bijection-effects` for runtime capabilities.
`lapse` keeps only RTDB's typed adapters (`Timestamp`, `Duration`) over the one copy of each X-7 lease and clock rule.
`settle` keeps only the `Timestamp` adapter over the one copy of the record that waits for its evidence (`logkeeper_law::record_at`, `Logkeeper.Settlement`).

## 2. Data models and wire contracts

**Crates.** `rtdb-changes`, `rtdb-client-api`, `rtdb-read`, `rtdb-submit`, `rtdb-tx-contract`, `rtdb-wire`.

**Owns.** The passive contracts and codecs that several bands above speak, over the values of Foundation.
`rtdb-history` owns what the control plane and the serving layer agree on about an attached database: whom its birth admits (`TenantAccess`, `AttachmentAccess`), the tenure it is of (`AttachmentGeneration`), which head or cut a read asks for (`ReadSelector`, `ReadConsistency`, `ReplicaRead`), what the database owes and how a report of it is ordered (`DueSet`, `ReportPosition`), and its refusal once the node lost it.
`rtdb-client-api` owns the shared [database interface](client.md) and the loop that applies a schema over it.
It exposes declarative table reads and change selections.
Its `query` module also carries the checks by which a caller admits a page, a row, a series or a list of contributors that it was given.
The indexes of a typed table are in `rtdb-typed-index`, which the bands refuse to every contract and client.
It owns no runtime, clock, transport, storage port or copy custody.
`rtdb-read` holds predicates, answer contracts and plan receipts.
Its `execution` feature adds charged folds and series scans.
The Arrow scan API needs only the batch type and does not enable execution.
`rtdb-budget` accounts for operator workspace.
The consumer of Read and Changes owns external-copy custody and publication.
The `replication` feature of `rtdb-history` supplies replication frontiers and the observation of a retained predecessor.
Only that feature links history directly to `rtdb-schema` for typed rows and `bincode` for the observation codec.
`rtdb-database`, `rtdb-adapter-feeds` and the host equivalence tests request it.
The embedded reference model requests it directly only for tests and `test-support`.
By default, history, frame evidence, the log ports and the operator client link neither the schema nor the index crates.
GC and the reclaim ledger still read index sections through `rtdb-unit-store`.
The catalog, erase ledger and file rewrite use indexes independently of replication and keep schema out of their default builds.
A capture supplies pages of whole rows for one table and place, with an optional set of identifiers and its own cursor type.
Hosted and embedded captures bind that selection in the feed adapter.
The storage adapter implements its journal and closure ports without granting access to the rest of the database.
`rtdb-read` owns predicates, queries and their answers, query and summary witnesses, maintained views and the pages of a count's contributors.
`rtdb-submit` owns submissions, `rtdb-changes` change pages and interests, `rtdb-bounds` bounds and their ledger, and `rtdb-series` series axes and frames.
It also owns the pure decisions over those values that a client, a catalog, an index fold and the engine must make alike, with their proofs.
It names no index table and no projection: `rtdb-typed-index` owns both ([Index](#5-index)).
It opens no storage and takes no `async-trait`, lock or Arrow kernel.
`tools/crate-graph/ideal.py` forbids an edge from either the model or the client interface to `rtdb-query`.
`rtdb-tx-contract` owns what a caller states of a transaction and what it is told: requests and submissions, valid time, adapter submit options, the premises of a fresh decision, retry keys, receipts, outcomes, refusals, writer admission grants (`WriterAdmission`, `SeatGrant`, `Narrowing`), and the control-plane read ports a writer opens with (`RestoreTimeFenceReader`, `ReservationLimitsReader`, `PrincipalRevocationReader`).
It checks retry horizons and release deadlines from supplied timestamps and reads no stored row.
`rtdb-tx` decides over its values, and session and the protocol servers take them without the write path.
`rtdb-wire` generates message bindings for `rtdb.error.v1`, `rtdb.session.v1`, `rtdb.gateway.v1`, `rtdb.v1.Basis`, `rtdb.admin.v1` and `rtdb.peer.v1`.
The `operator` feature adds the messages shared by the operator listener and dialer, and `operator-grpc` adds their checked clients and RPC paths.
The adapter supplies the pool retirement reply because it embeds the data service’s typed refusal.
`rtdb-wire` owns the canonical `rtdb.error.v1.Error` codec, which carries an anomaly by its kind alone (field 2 `code` is reserved) and decodes it holding its kind's own code.
A refusal that its caller can cure carries a typed `rtdb_value::error::Remedy`, which this codec and `InvalidRequest` of `rtdb.v1` both send.
The table of codes, reasons and remedies is the module documentation of `rtdb-adapter-api::status`.

**Forbidden knowledge.** Keep runtimes, clocks, transports, storage and serving out of a contract.

**Allowed dependencies.** Foundation, plus these named edges.

- `rtdb-client-api` takes `rtdb-schema` for table declarations, `rtdb-series` for instant series reductions, `rtdb-read` for typed reads, `rtdb-changes` for change pages and interest selections, `rtdb-submit` for typed submissions and `rtdb-domain`, `rtdb-frame-evidence`, `rtdb-history`, `rtdb-index`, `rtdb-storage-encoding` and `rtdb-value` for their values and evidence.
- `rtdb-changes -> rtdb-read` for typed predicates, spatial tests and refusal codes.
- `rtdb-submit -> rtdb-read` for typed guards, query witnesses and Arrow metadata keys.
- `rtdb-tx-contract -> rtdb-read` and `rtdb-tx-contract -> rtdb-submit` for the typed request that a submission carries.

No crate of Foundation takes one of these.

## 3. Transport and security

**Crates.** `rtdb-auth`, `rtdb-identity`, `rtdb-identity-records`, `rtdb-net`, `rtdb-outbound`, `rtdb-trust`.

**Owns.** `rtdb-net` owns the `Network` byte transport, name resolution, listener supervision and TLS handshakes over TCP and memory streams.
`NetStream` carries the presented chain, and the passive `faulty::Faulty<N>` decorator acts below TLS in test builds only.
`NetStream` gives protocol codecs and sessions a connected Tokio byte stream.
`TcpNetwork` owns sockets, and `faulty::Faulty<N>` wraps each stream in `logkeeper_wire_sim::SimWire` with its `Consultation` as the fault source.
The fault decorators of `rtdb-blob`, `rtdb-net` and `rtdb-keys` compile only under `cfg(test)` or their `test-support` feature, `rtdb-log`'s keeper decorators only under `test-fixtures`, and `rtdb-identity`'s only for its own tests, so no fault-injection path is compiled into a release artifact.
`rtdb-net` owns the member address contract: member traffic is IPv6 only, and an advertised literal names one unicast address, a nonzero port and no zone id.
`rtdb-outbound` owns verified outbound transport, external egress policy (`External`), exact infrastructure origins and typed instance metadata (`Infrastructure`), `NonZeroTimeout`, the pooled streaming HTTP client.
The `http` and `grpc` features share origin validation and dialing.
AWS enables `http` for metadata exchanges.
Its feature `grpc` owns the channel of gRPC to one origin (`grpc::GrpcOrigin`): the dial, the TLS, and the windows and pings of HTTP/2 that every client of a service shares.
Its Smithy adapter admits AWS SDK requests only under exact pinned HTTPS origins, using that same client; EC2 and ECS credentials use typed metadata exchanges owned by `rtdb-identity-aws`.
`rtdb-identity::network_caps` issues scoped capabilities for membership gossip, the job and cache endpoints, and admitted Cell peer channels.
`rtdb-net::tls` owns PEM encoding and key-material loading and the certificate path validation used by outbound HTTPS and node identity.
`rtdb-trust` checks principal, database and table roles against a passive policy snapshot.
`rtdb-crypto` owns the pool evidence envelopes and signer custody port.
`rtdb-cell-registers` owns the conditional writes for policy revisions and evidence signer activation.
It takes the owner of a receipt namespace as an opaque `OwnerId`, which `rtdb-trust` makes from the authenticated principal.
`rtdb-identity` owns node certificate identity, renewal, trust-anchor configuration and the mapping from validated node certificates to subjects.
Clients verify retained evidence with the CA roots alone.
The `records` feature reads node subjects and `issuance` adds node keys and renewal.
Its `cell_authority` is what a client uses to verify which writers and keepers a cell's CAs certify, over Logkeeper's own certificate reader.
It also owns the Logkeeper subject codec.
`rtdb-identity-records` owns the reserved pool names, process roles, subject vocabulary and issuer records.
`rtdb-identity-aws` implements AWS attestation, Private CA issuance and the signed function URL client.
It also owns the process's AWS composition (`network::Aws`): one environment snapshot, a closed credential-source selection acquired once before any service client exists, and per-service origin scopes issued as `rtdb_outbound::AwsScope`.
`rtdb-trust` owns `Principal`: configured accounts and their policy, rights-based authorization, the stable actor and the owner of a retry-key space.
It proves nobody and opens no connection.
`rtdb-auth` owns native credentials, OIDC authentication, login rules, bearer verification and policy freshness.
`rtdb-cell` uses that verifier to authenticate a forwarded bearer at the placement owner.

**Allowed dependencies.** Foundation plus these named edges, within this band or to Storage and log.
`rtdb-auth` uses Foundation (`rtdb-budget`, `rtdb-crypto`, `rtdb-effects`, `rtdb-observe`, `rtdb-value`), `rtdb-trust`, plus `rtdb-outbound` under `oidc` for the OIDC exchange.
`rtdb-trust` uses Foundation and asks a provider to renew a proof through its `CredentialRefresh` port.

- `rtdb-outbound -> rtdb-net` for address resolution, admitted-address dialing, TLS handshakes and verified certificate paths.
It is the crate's only RTDB edge outside Foundation, so clients in other repositories can take `rtdb-outbound` without the engine, a Cell or a server.
- `rtdb-net` enables handshakes and TLS-aware listeners under `tls` and provides `sim_wire::SimWire` only under `test-support` or in its own tests.
- `rtdb-trust` takes the certificate cutoff from `rtdb-clock` and the relay time witness from `rtdb-domain`.
- `rtdb-trust -> rtdb-identity` under the adapter’s `relay` feature consumes the authenticated channel’s private peer proof for relayed answers.
- `rtdb-identity -> rtdb-net` validates certificate chains and supplies TLS verifiers.
- `rtdb-identity-records -> rtdb-store` shares the cell account register declaration and codec between Control and the issuer.
- `rtdb-identity-aws` takes `rtdb-identity-records::issuer_records::IssuerRegisterStore` for read-only membership and pool-domain views.
  `rtdb-identity-issuer` supplies the bounded reader from `rtdb-s3`.
- `rtdb-identity-aws -> rtdb-identity` implements certificate issuance and `rtdb-identity-aws -> rtdb-outbound` sends signed function URL and AWS credential-provider requests.
- `rtdb-identity-aws -> rtdb-net` binds each AWS service scope and the selected credential exchange to the injected network.
- Only the transport contract tests of `rtdb-s3` may depend on `rtdb-outbound` for an in-memory HTTPS origin.
- `rtdb-s3` implements its own credential port over the AWS credential SDK, for a provider that the process bound and for a token file.

The host assembles certificate identity with the keeper transport.

## 4. Storage and log

**Crates.** `rtdb-blob`, `rtdb-cow-tree`, `rtdb-dr-recovery`, `rtdb-lineage`, `rtdb-reclaim-ledger`, `rtdb-keys`, `rtdb-local-log`, `rtdb-log`, `rtdb-read-tiers`, `rtdb-reclaim`, `rtdb-scratch`, `rtdb-served`, `rtdb-store`, `rtdb-token-issuer`, `rtdb-unit-store`.

`rtdb-register-schema` owns the register family declarations, key and prefix validation and write disciplines without any storage dependency.
Its `pool_kek` module declares the request, reply and key home port shared by Control and custody.

**Owns.** `rtdb-blob` owns the provider-neutral byte-storage contract (`BlobStore` with required methods only, `BlobRetirement`, `ProviderProfile` with sum-type dimensions carrying `VersionInventory`/`RetentionHolds`/`LocalFiles`, `NamespaceId`, disjoint `UnitSpace`/`ImmutableSpace`/`RegisterSpace`/`LeaseSpace`/`RetirementHandle`, content-addressed `publish`, and `IoRegion`/`IoLane`/`ReadLease`/`ReadReservation`).
The provider drivers in `bijection-object-store` interpret HTTP answers.
The `stream` feature of `rtdb-log` adds keeper discovery and loopback transport for host and deployment.
Only Assembly and Artifacts may enable it outside tests.
Static in-process placement and log evidence require neither.
The native providers share it over `rtdb-outbound`, and each reads for itself whether a refusal names a missing object.
`rtdb-cow-tree` owns the immutable copy-on-write page codec, and page traversal and editing through separate page reader and store ports.
`AllocatedPageStore` is the port of every tree, and `StagedPageStore` extends it with the key custody of staged bodies, so a store without custody cannot be handed a protected body.
`rtdb-read-tiers` owns sealed-byte read tiers (`DiskCache` with its Active Object writer, concrete `ReadTiers` and the peer client port) with no keys and no plaintext.
Its feature `peer-server`, which only a cell links, owns the two ends of the peer cache over the member channels of `rtdb-identity`; `rtdb-cell` implements its `PeerRoster` from the membership of the pool.
The peer cache ranks validated cache lifetimes using the shared `rtdb-domain::names::NodeId` and the existing compact UUID encoding.
The peer fetch port takes that cache identity; the host resolves the current process and checks its authenticated channel.
`rtdb-store` owns the generic conditional register primitive.
A create-only put claims an absent key.
A matching put replaces the value identified by the observed tag.
An immutable publication uses create-only and then compares the stored bytes if the key already exists.
S3 uses `If-None-Match: *` and `If-Match: <etag>`.
The filesystem uses an atomic no-clobber publication, compares bytes after a conflict, and performs a tagged replacement under a cross-process lock.
`rtdb-identity-records::issuer_records` uses the register primitive to share cell account and pool-domain declarations, keys, and codecs between Control and certificate issuance.
`rtdb-reclaim` owns reachability and disposal decisions and mints a `CondemnedSeries` only on a `Gone` verdict.
It also owns what becomes of a stored row that no reader decodes (`row_fate`) and of a file whose rows no longer list their erasure units (`unit_evidence`).
`rtdb-local-log` owns where one database of a process keeps itself: its directory and lock, its decision log over `logkeeper-local`, its sealed images and its opaque journals.
It binds `logkeeper-local` to the default `rtdb-log` port.
It knows no table and no authority.
`rtdb-embedded` composes it with the transaction fold.
No server links it.
`rtdb-served` owns the node's journal of served positions, loss settlements and revocation incidents.
`rtdb-log` binds a scoped Logkeeper backend to `RtdbLog` and its `Writer`.
It encodes frames, verifies evidence through the backend and projects time bounds and log state.
`rtdb-reclaim-ledger` owns `TrimBasis` and the durable retirement intent.
Only its trim module can construct the basis after reading back the registered root and matching it against the installed root.
`rtdb-domain` declares the injected `Keystore` port, which wraps and unwraps one 32-byte key under a key of the host.
`rtdb-keys` owns `KeyService` (`GenerationState::{Live, Destroyed, Absent}`), `KeyRetirement`, the test-support fault decorator `FaultyKeyService` (`KeyRetirement::faulty`), dense per-database `DatabaseKeys` (`destroy_series` requires a `CondemnedSeries`), publication `UnitKeyrings`, `SecretVault`, the physical storage key of shared pages, the key generations that a pool signs and seals session state under, and protected-read token key custody.
`rtdb-dr-recovery` owns what a Cell does about the loss of its region: the witnessed head of each fork family, the shipping of certified images to the partner region, the settlement of their keys and the succession of the lost writer.
`KeyRetirement::destroy_recovery_generation` is the one destruction that `rtdb-keys` lets it order, and it names a recovery generation alone.
`rtdb-scratch` owns always-sealed local scratch storage over `rtdb-seal::Frames` under a process-only ephemeral key source.
`rtdb-unit-store` owns `UnitStore` (opened only by `UnitStore::open_provider`, which consumes `OpenedProvider`'s private `UnitSpace`), deterministic `Frames` unit sealing, `PlaintextTier`, the buffer-pool admission Monitor `CacheBudget` with its cache of decoded pages, upload tagging (`UploadTag` / `claims`), immutable unit publication and object retirement.
Its `arrow` feature admits decoded event pages and metadata alongside index sections and outlines.
`rtdb-lineage` describes the parent database, cut and catalog of a snapshot.
`rtdb-domain::lost_erases` defines the disposal evidence shared by lineage storage and operator replies.
`rtdb-unit-store::lineage` writes the flags on living relatives before storing the incident.
`rtdb-unit-store` owns the reverse references, birth records and holds that protect shared files and keys during collection.
`StorageKeys` resolves the storage key from the immutable birth record and the key home.
`rtdb-reclaim-ledger` owns durable collection records, staged payload custody, sealed adapter evidence and the held answers: how a read announces, fills and confirms what it records, over the two lease writes of the unit store.
`rtdb-token-issuer` owns the tokens that a read hands out and takes back, and the wrapped keys that they are sealed under. `rtdb-writer` stores those keys.
Filesystem and cloud adapters carry bytes.

**Forbidden knowledge.** The Store byte contract is independent of page layout, lineage key material, catalog policy and transaction semantics.
Filesystem and cloud providers are [Provider leaves](#13-provider-leaves), named only from Assembly up, including in tests.

**Allowed dependencies.** Foundation plus these named edges.

  It takes the evidence that a cell's region still answers from `rtdb-domain`, so nothing that checks a release links the log.
- `rtdb-store -> rtdb-blob` for the byte-store contract and conditional-write outcomes.
- Only `rtdb-embedded` and `rtdb-engine-memory` open `rtdb-local-log`.
  The replay and root tests in `rtdb-tx`, `rtdb-fold-persisted` and `rtdb-reclaim-ledger` use `rtdb-log/test-support` to commit and trim against in-memory keepers.
- `rtdb-blob` and `rtdb-unit-store` use `rtdb-unit-contract` for names and refusals.
- `rtdb-keys` uses `rtdb-unit-contract` for key-home errors and object keys, and `rtdb-blob` for digest checks and mutation outcomes.
- `rtdb-keys-fs`, `rtdb-read-tiers`, `rtdb-store-fs` and `rtdb-ffi-core` use `rtdb-blob::durable` for file publication barriers.
  On Apple targets `rtdb-blob` uses `rustix` for the explicit `fsync` policy.
- `rtdb-reclaim` uses `rtdb-unit-contract` for object names and `rtdb-blob` for read observations.
  It is the decision core of reclamation: key custody, the fork family and the ledger act on its verdicts, so it sits below all three and names none of them.
- `rtdb-keys -> rtdb-reclaim` for the concluded disposal verdict that authorizes series retirement.
- `rtdb-dr-recovery -> rtdb-keys` for the regional key generations and the lineage keys that a certified image is sealed under, and for the codes of a key home that does not answer.
- `rtdb-dr-recovery -> rtdb-log` for the committed packet that proves the tenure of a parking writer, which the recovery witness records (`CommittedPacket`, read through `RtdbLog`).
- `rtdb-dr-recovery -> rtdb-recovery-proof` for the certificates and cuts that it publishes and admits.
- `rtdb-read-tiers -> rtdb-blob` for sealed-byte reads and `IoRegion` admission.
- `rtdb-read-tiers -> rtdb-identity` and `rtdb-read-tiers -> rtdb-net`, under `peer-server` alone, for the channels of the peer cache.
- `rtdb-unit-store -> rtdb-blob`, `rtdb-keys`, `rtdb-read-tiers`, and `rtdb-scratch` for unit sealing, opening, read tiers, and plaintext-tier spill.
- `rtdb-unit-store -> rtdb-dr-recovery` for the certified image that its test-support store opens over, and `rtdb-unit-store -> rtdb-recovery-proof` for the control statements of a replaced region.
- `rtdb-unit-store -> rtdb-store` for conditional storage of sealed units.
- `rtdb-unit-store -> rtdb-observe` to tell an operator once of an object that its readers find damaged.
- `rtdb-unit-store -> rtdb-reclaim` for the verdicts that its object retirement and its publication of a name act on.
- `rtdb-token-issuer -> rtdb-unit-contract` and `rtdb-keys` for the key ring of a database and its wrapped token keys, which `rtdb-writer::token_keys` keeps as objects of the unit store.
- `rtdb-unit-store -> rtdb-lineage` for the parent snapshot referenced by a shared catalog.
- `rtdb-reclaim-ledger -> rtdb-blob`, `rtdb-keys`, `rtdb-log`, `rtdb-reclaim`, `rtdb-store` and `rtdb-unit-store` for collection and receipt evidence, `rtdb-domain` for the placement of the databases it judges, plus `logkeeper-law` to settle a root register write by its stored bytes.
- `rtdb-log` records positions and settles losses through `rtdb-served`.
- `rtdb-log` may use `rtdb-store` and `rtdb-blob` for terminal registers.
  It checks key lease margins against the plaintext hold limits in `rtdb-domain`.

## 5. Index

**Crates.** `rtdb-catalog`, `rtdb-erase-ledger`, `rtdb-fold-contract`, `rtdb-fold-core`, `rtdb-fold-persisted`, `rtdb-typed-index`.

**Owns.** `rtdb-fold-core` calculates log-fold, temporal visibility and erase-mask decisions from supplied inputs.
`rtdb-catalog` owns the table and trie catalogs, the names, numbers and store keys of catalog pages (`page_names`), publication records and decisions, the table registry, write pressure and derived artefacts.
`rtdb-fold-persisted` owns the installed catalog and live index, catalog pages, placed roots, persisted reads, Parquet row group rewrites and snapshots.
`rtdb_fold_persisted::router_rows` reads the rows that commit the routers of vector sections, which `rtdb-tx` writes.
The top page of a catalog binds the registers of the history, so its page images stay with the state machine that writes them and do not move below it.
It stores the projections, signed version-exact entries, additive summaries and generations used by the shared `rtdb-index` model.
It applies fold decisions to captured heads and exposes read metadata directly through `IndexHead` and `DbHead`.
`rtdb-fold-contract` owns the derivation of what a database owes from the evidence of its head, and the port `DueReporter` through which a writer reports it and arms its timers.
It also owns the applied frontier, fork cuts, restore floor, scoped holds, disposal progress and shared fold refusals.
The control plane implements the port in `rtdb-cell`.
`rtdb-erase-ledger` owns durable erase entries, masking marks and the purge archive, and the port `ErasureCoverage` through which a job asks what an erase has covered.
`rtdb-domain` owns the retirement windows, the checked startup authority and the refusal for unavailable erase evidence.
`rtdb-typed-index` owns the indexes that a typed table keeps: the projections of its declarations and rows (`index_projection`), and the keys, ranges and entries of its `places`, `units`, `expires` and `changes` tables (`seek`).
It reads no store and holds no entry.

**Forbidden knowledge.** The index is independent of writer orchestration, compaction and erasure scheduling, query plans, database lifecycle and transport.

**Allowed dependencies.** `rtdb-fold-core` may depend on Foundation only.
`rtdb-erase-ledger` may use Foundation, Storage and log and `rtdb-fold-core`.
`rtdb-catalog` may use Foundation, Storage and log, and `rtdb-fold-core`.
`rtdb-fold-contract` takes only `rtdb-domain`, `rtdb-history`, `rtdb-storage-encoding` and `rtdb-value` from the workspace.
`rtdb-fold-persisted` may use `rtdb-fold-contract`, Foundation, Storage and log, `rtdb-catalog`, `rtdb-erase-ledger`, `rtdb-fold-core`, `rtdb-typed-index` and `rtdb-tx-contract`.
`rtdb-typed-index` may use Foundation only.
`rtdb-query` evaluates covered filters over text, vector and spatial postings.

## 6. Query engine

**Crates.** `rtdb-eval`, `rtdb-lang`, `rtdb-plan`, `rtdb-query`, `rtdb-query-scan`, `rtdb-sql`, `rtdb-sql-indexes`, `rtdb-xtql`.

**Owns.** `rtdb-sql` owns SQL binding into `rtdb-plan` contracts over `rtdb-sql-syntax`, and reads an operator's role membership script into its edits for `rtdb-host`.
`rtdb-lang` owns the single definition of the RTDB query language below `rtdb-plan`: `FunctionCatalog`, closed callable identities, one module per callable family (`Body::{Compute, Effect}`), type promotion, `CastPlan`, `AggregateDef`, the step of EVERY and ANY (`junction`), scalar compute kernels, `Operand`, lifts, `EvalContext`, session environment, pg-catalog lookup, spatial helper contracts, and value-level scalar operations.
The `eval` feature includes the session environment, evaluation context and effects.
The default catalog carries overload signatures and lowering properties.
The `eval` feature supplies executable callbacks, column kernels, pattern matching and cast execution.
`rtdb-lang::regex` compiles query patterns with Rust `regex` over UTF-8 and owns match replacement and its budget admission.
`rtdb-eval` sits above `rtdb-plan` and owns the sole synchronous expression evaluator: `Program` (`Lowered | RowOnly` lowering, lazy run-constant slots, compiled regexes), single-owner `ProgramRun` over `ColumnBatch` returning `ChargedColumn`, funded `BoundParameters`, and unconditional `Immutable` bind-time folding.
`rtdb-plan` owns logical and physical plan shapes, relational rewrites, plan descriptions and the shared cursor contracts.
Planning uses owned literals and asks for parameter identities and literal page dimensions through ports.
`rtdb-query` reads bound Arrow identities, and `rtdb_query::operators` retains funded literal batches.
`rtdb_query::operators` owns physical operators, including grouping, aggregation, sort, windows, key extraction, output materialization and spill cursors.
`rtdb-query-scan` owns scan planning and row visibility resolution.
It must have no direct dependency on `rtdb-blob` in any configuration.
The persisted executor in `rtdb-query` needs that provider port for held views, so scan planning stays in a separate crate.
`rtdb-plan::index_read` owns the passive plug-in contract, and the `SectionCapture` port that gives a plug-in the facts and the signed sections of one captured partition.
`rtdb-query-scan` implements that port over the shared fold and holds the read admission for vector routers and candidates.
`rtdb-query` owns the registry and opens claims against the active declarations of the captured SQL partition.
`rtdb-engine` assembles the registry from the installed plug-ins.
`rtdb-query` executes physical plans over captured snapshots and drives injected scan ports.
`rtdb-sql-indexes` implements the SQL spec, claim and read ports for signed projections.
Signed readers repair from retained history inside the capture and propagate admission or unrecoverable read anomalies.
Bound SQL operands requiring exact evaluation keep their candidate IIDs in the signed sections.

`rtdb-query::sections` evaluates section reads and records witnesses for the [read contract](read.md).
Hosted planners enable `persisted` for snapshot execution over the catalog, fold and unit store.
The directory uses the shared transaction fold and section operators without the snapshot executor or the fold's optional Parquet codec.
`rtdb-typed-plan` selects page access, scan strategies and ranking strategies from plan properties and controls what a receipt discloses.
`rtdb-storage-encoding::algebra` keeps the first rows of an order and the hits of a bounded ranked page.
Only `persisted` compiles `rtdb_query::operators` and activates the direct links to `rtdb-eval`, `rtdb-lang`, `rtdb-plan` and `rtdb-scratch`.
The default section readers, feeds, transaction fold, writer and directory libraries exclude `rtdb-eval`, `rtdb-lang`, `rtdb-plan` and `regex`.
`rtdb-query` collects the tables of a read and lowers its shapes and postings into section page operators at the captured cut.
`rtdb-query` judges writes, registers interests and pages change feeds.
It reads storage through its own ports and knows no store.


**Forbidden knowledge.** The executor, its role crates and its side-index plug-ins operate on bound values and plans, with SQL syntax confined to binding and request resolution.
Keep writer orchestration, lifecycle and provider implementations out of query execution.

**Allowed dependencies.** Every crate in this layer may use Foundation and the contracts, and none uses the Write path.
The executor, query operators, scans and side-index plug-ins may also use Index and their named storage ports for admitted page access, lineage IDs and always-sealed spill.
`rtdb-sql-indexes` reads sections through the `rtdb-plan::index_read::SectionCapture` port and links neither `rtdb-fold-persisted`, except in its tests, nor `rtdb-catalog` (see [Forbidden edges](#forbidden-edges)).
Within this layer, the execution crates are `rtdb-eval`, `rtdb-lang`, `rtdb-plan`, `rtdb-query` and `rtdb-query-scan`.

- `rtdb-plan -> rtdb-lang` uses the single query-language definitions (`FunctionCatalog`, `CastPlan`, callable identities, and `Volatility`).
- `rtdb-plan` derives a bound plan's places and claim footprints using Foundation types including `rtdb-storage-encoding::id::RowKeying`, with `rtdb-keys` used in its tests.
- `rtdb-eval -> rtdb-lang` and `rtdb-eval -> rtdb-plan` bind and execute synchronous `Program`s over `rtdb-columnar` batches.
- `rtdb-sql` uses `rtdb-lang` for language definitions and `rtdb-plan` for plan binding.
  It plans the queries that a statement embeds through the port `rtdb_plan::EmbeddedLanguage`, and only its tests link `rtdb-xtql`.
- `rtdb-xtql` binds EDN forms using `rtdb-lang` and `rtdb-plan`, and implements that port.
  `rtdb-session` passes it to the statements it prepares, and `rtdb-engine` passes it to `rtdb-resolve`.
- `rtdb-sql` uses `rtdb-eval` in execution tests for bound expressions.
- `rtdb-query-scan` uses `rtdb-plan` for scan contracts, `rtdb-index` for the signed sections that its capture port hands to a plug-in, `rtdb-columnar` for batch access and `rtdb-domain` for the expiry rule.
- `rtdb_query::operators` may use `rtdb-eval`, `rtdb-lang` and `rtdb-plan` to build physical operator templates over `rtdb-columnar`.
- `rtdb-query` checks the maximum hold of unjudged plaintext against `rtdb-domain`.
- `rtdb-query` and the side-index plug-ins may use the execution crates to run plans or implement execution and scan ports.

## 7. Write path

**Crates.** `rtdb-erasure`, `rtdb-file-rewrite`, `rtdb-gc`, `rtdb-maintenance`, `rtdb-tx`, `rtdb-tx-derive`, `rtdb-writer-index`, `rtdb-writer-retention`, `rtdb-dr-export`, `rtdb-writer`.

**Owns.** Transaction admission, replay and the decision pipeline live in `rtdb-tx`.
`rtdb-writer` sequences, applies, publishes and flushes database writes.
`rtdb_writer::record_payload` compresses the erasable payload of a log frame and seals it through `rtdb-keys` without reading stored units.
`rtdb_writer::flush_cut` prepares level-zero files and index sections from immutable table cuts.
The writer controls the flush and appends the resulting publication records.
`rtdb-dr-export` reads a committed cut through the transaction replay port and assembles the certified image, catalog closure and erase evidence.
The opener retains the private reader seat and verifies the replay base for both recovery and export.
`rtdb-writer-retention` projects restorable floors from a captured prefix, reads parked databases, and defines the writer reclaim port and cold inventory checks.
The active writer checks the projection against its current prefix before publishing the floor.
`rtdb-writer-index` owns staged index leases, immutable publication directory edits and the page allocations for one edit.
The writer supplies the ordered position and sealing keys and retains its append and settlement decisions.
`rtdb-writer` also owns writer recovery (the won head, its walk down to a root object and the self-seal) and the exact quorum mirror it installs for the database to probe.
`rtdb_writer::restore_plan` decides a restore of a database in place, and in which order its acts happen.
Its only dependency is `rtdb-run-plan`, and the writer that holds the seat carries out its acts.
The host installs the aligned head, frame and record facts.
The writer and follower select their runtime from the authenticated catalog admission.
The base runtime refuses a catalog, frame or record that requires a retired extension.
The log preserves original operation bytes.
The cell offers the Mark-only idle-owner protocol to same-pool followers and unseated members under the existing wire encoding.
`rtdb-file-rewrite` owns what a merge and an erase share when they rewrite a published file: the patch of its pages, the search of its evidence for closed units, and the findings about a file whose evidence is wrong.
It downloads objects and rewrites pages through scratch files on the caller’s task.
`rtdb-maintenance` plans and runs compaction and derived-file maintenance, and names the incidents that its jobs raise.
`rtdb_maintenance::typed_projections` says which index sections the definitions of a database maintain, and `rtdb-engine` installs it.
It declares the `JobWorkers` port that the cell implements for remote job dispatch.
`rtdb-gc` owns what garbage collection decides for a database: which generations are certified, which readers a file still has, what a disposal and a pass do next, and which objects a pass may take.
It judges over the evidence that `rtdb-reclaim` defines and deletes nothing.
`rtdb-erasure` carries out physical erasure, collection and key retirement using the decisions from `rtdb-reclaim` and `rtdb-gc`.
`rtdb_erasure::domain_collection` joins that executor to one storage domain.
It answers the port `DomainReclaim`, through which a writer asks for a pass, and reads a parked database through `DomainFloor`, which the writer answers.
Both ports stand in `rtdb_fold_persisted::domain_reclaim`, so the writer and the erasure name each other nowhere outside tests.
The cell drives it by its timers, and it knows no cell.

**Forbidden knowledge.** Keep SQL syntax, planning, expression evaluation, query execution beyond the typed judge, connection policy and transport out of write application.
The writer takes a transaction that is already resolved.

**Allowed dependencies.** Foundation, Storage and log, and Index, plus these Write path edges.

- `rtdb-maintenance` and `rtdb-erasure` use `rtdb-file-rewrite` for their shared rewrite executor.
- `rtdb-writer-index -> rtdb-tx-derive` supplies the staged publication model, guarded writes, submit frames and registry derivation.
  The writer opens the transaction and checks its owner sections before handing its submit frame to index staging.
  Only tests in `rtdb-writer-index` take `rtdb-tx` for the empty head fixture.
- `rtdb-maintenance -> rtdb-tx-derive` and `rtdb-tx -> rtdb-tx-derive` share typed section derivation, stored cells and record effects.
  Derivation and replay diagnostics share the invalid record code from `rtdb-tx-contract`.
  Only tests in `rtdb-tx-derive` use `rtdb-query` to read derived sections.
  Maintenance takes the system-time assignment rule from `rtdb-tx-contract`.
- `rtdb-writer -> rtdb-tx` to admit and apply resolved records, and `rtdb-writer -> rtdb-maintenance` to run maintenance against captured state.
- `rtdb-tx -> rtdb-query` judges a typed write with the judge that the embedded database uses, and `rtdb-writer -> rtdb-query` takes its read index scopes and the evidence of an adopted binding.
  Only writer tests use `rtdb-read` directly to construct predicates.
- `rtdb-tx -> rtdb-wire` validates the shared admission evidence bytes against the original request commitment when appending or replaying an application record.
- `rtdb-dr-export -> rtdb-recovery-proof` for the held rows that an exported image states.
- `rtdb-writer -> rtdb-reclaim` for ledger recording and retirement decisions.
  `rtdb-adapter-services` installs it directly only in tests.
- `rtdb-erasure -> rtdb-gc` to carry out what collection decides.
  `rtdb-gc` may use Foundation, Storage and log, and receives the newest readable root position from `rtdb-erasure` without linking `rtdb-fold-persisted`.
- `rtdb-erasure -> rtdb-writer-retention` uses the `standing` port to read the floor and phase of a database during collection.
  Its tests request `test-support` for standing records in memory.
  It cannot enable the `storage` implementation.
- `rtdb-erasure -> rtdb-reclaim` for reclaim decisions and evidence.
  It names no maintenance: both rewrite files through `rtdb-file-rewrite`, and it answers the ports `ErasureCoverage`, `SuccessorSource` and `DomainReclaim` of the Index band.

## 8. Database serving

**Crates.** `rtdb-database`, `rtdb-adapter-feeds`, `rtdb-embedded`.

**Owns.** `rtdb-adapter-feeds` owns captured reads, file access, typed reads and change pages.
`rtdb-database` owns serving handles, followed replicas, recorded erase status, and the node-local catalog, which publishes the `rtdb-history` identity of each placement.
The cell supplies a scope checker when it opens a pool reader.
The serving handle keeps its writer private and cancels bound work when its last owner drops.
Its `resolution` module declares the port through which it has a submitted transaction resolved.
Its serving surface speaks lower-band types: typed adapter submit options are `rtdb-tx-contract::adapter` types, a certified pool read index is its cut, and a retired cut refuses with the `rtdb-fold-contract` code.

The cell, session and protocols use `rtdb-database` to serve. The registers of the cell take `rtdb-history` alone.
`rtdb-database` rechecks the erasure basis of each protected answer.
`rtdb-embedded` is the [embedded composition](embedded.md): it opens the standalone, registered or linked typed writer over `rtdb-local-log` and binds its clock, recovery, publication and guarded observation contracts.
It supplies the [decision log](../../rust/crates/embedded/src/decision_log.rs) of a standalone database and the [journal](../../rust/crates/embedded/src/journal/contract/mod.rs) of an installation or a family.
The journal contract defines settlement evidence and guard lifetimes and takes its timestamps directly from `rtdb-scalar`.
Opening returns an `EmbeddedDatabase` that implements `rtdb-client-api::Database`.
`rtdb-embedded` joins the local log to `rtdb-tx` and the shared read and change feed ports.
It keeps erase masks from `rtdb-fold-core` beside its head and asks `rtdb-tx` which index sections to build at the captured cut.
The crate-graph check refuses it every other crate of the Logkeeper repository, whatever its name.
Its tests use `rtdb-effects::system` to supply a clock.
Only its tests and `test-support` take `rtdb-tx-contract` directly for witness verdicts.
`rtdb-ffi-core` is the one production crate that depends on it, and its tests run the portable conformance vectors.
`rtdb-adapter-feeds` uses `rtdb-query` for evaluation over persisted pages and `rtdb-database` uses its read reports to certify delivery.
The writer feature takes the `ReadWriter` port from `rtdb-tx-contract`.
Only the answer-custody test may link `rtdb-adapter-feeds` to `rtdb-writer` for stored token keys.
The database, cell, session, adapter services and native API take captured reads and feed contracts from `rtdb-adapter-feeds`.
The database resolution port shares `rtdb-domain::claim::reads::ClaimReads` with the session so reads over staged writes contribute to the same transaction footprint.
Tests of Host and Sim use the logical reference model behind the embedded crate's `test-support` feature.
Host tests supply `MemoryDatabase` to the differential scenarios in `rtdb-database` under its `test-support` feature.
The hosted peer runs a seated writer over in-memory units and keepers.

## 9. Write resolution

**Crates.** `rtdb-resolve`.

**Owns.** `rtdb-resolve` owns SQL submission checks, DML resolution over the transaction's captured read view and the receiver clock observation port used during resolution.
It joins the query engine to the write path, so neither of them knows the other.

**Forbidden knowledge.** Keep sessions, placement and the ordering of writes out of resolution.

**Allowed dependencies.** Foundation, the contracts and Index, plus these edges.

- `rtdb-resolve -> rtdb-sql` binds submitted SQL, and `rtdb-resolve -> rtdb-eval`, `rtdb-plan` and `rtdb-query` run its plans.
- `rtdb-resolve -> rtdb-unit-store` reads the pages of the captured read.
- `rtdb-resolve -> rtdb-database` implements the resolution port that `rtdb_database::resolution` declares, over the read that it captures.
- `rtdb-resolve -> rtdb-tx` makes the write intents and the guarded write that the database submits.

## 10. Control plane

**Crates.** `rtdb-cell`, `rtdb-pool-feed`, `rtdb-cell-custody`, `rtdb-cell-ingress`, `rtdb-cell-records`, `rtdb-cell-registers`, `rtdb-cell-membership`.

**Owns.** The cell owns database lifecycle, names, routes, members, timers and writer residency.
`rtdb-pool-feed` owns the passive range reader and one active subscription per subscriber.
The keeper adapter implements its advance port, and head access supplies the matching head observations.
`rtdb-cell-custody` implements `PoolKeks` for the host.
Only its `keeper` feature links the log and cell registers to implement `PoolLogs` and `KeeperAdvanceSource`.
`rtdb-cell-registers` owns the shared pool ports, probe state, pass driver and standing projection for `rtdb-pool-feed`.
The host supplies the peer probe implementation from `rtdb-cell` to custody.
The cell keeps the requests, answers and ports.
The custody adapters own keeper release passes, key rotation and the secondary bucket probe.
`rtdb-host` owns the read-only reclaim of a follower and the readers of persisted history over the logs of a pool.
`rtdb-cell-records::routing` carries ingress topology and connection limits so launchers can describe the edge without its listener implementation.
`rtdb-cell-ingress` owns the TLS front, the SNI splice and per-worker upstream connections.
It takes the `CellRouter` and `IngressDialer` ports from `rtdb-cell-records` to select and authenticate a candidate before opening a channel.
`rtdb-cell-registers::standing` owns the head annex's seal-gating state machine, including its events, refusals and codec.
`rtdb-cell-records` declares the register families, typed addresses and portable restore records without linking TLS.
The `founder` feature of `rtdb-cell-registers` adds certificate-backed founder operations, including deletion of a birth record and its seed.
`rtdb-cell` resolves the founder of a fork family (`family_founder`).
`rtdb-cell-membership/network` adds the gossip protocol and membership agent, and `rtdb-cell-custody/keeper` connects to keepers with a member certificate.
`rtdb-cell-registers` checks live log and identity evidence and owns the control protocols and lifecycle retry records.
`rtdb_cell_records::seal_history` defines the read contract that the cell implements over archived and live seals.
The implementation supplies the log, register reader and evidence types so the contract can be used without opening storage or loading TLS.
It also owns the body of a founder entry that Control signs (`founder_declaration`) and the ordering that a birth fixes (`DatabaseOrdering`), and it links neither the write path nor a TLS stack.
`rtdb_cell::cell_bridge` stands between those records and the write path.
It answers the read ports of a writer from the registers (`WriterPorts`), judges a call by the standing of its database, and reads the exact seals, the restores and the restorable floor that a head is told with.
`rtdb_cell_records::head_look` decides how a database ended and who is told, and reads the End on one head with the credentials of its caller.
Its only RTDB inputs are `rtdb-domain`, `rtdb-storage-encoding` and `rtdb-value`.
`rtdb-cell-membership` reads those records to publish and gossip membership, rank candidates, and resolve routes.
`rtdb-cell` uses published membership to own timer shards and drives invitations through a `DueExecutor` supplied by `rtdb-cell`.
Its directory continuations use the cell's bound on register-derived fields.
The cell serves archived Home cuts and handles the idle time requests that let a quiet database's feed advance.
The cell confirms database heads.
`rtdb-pool-feed` owns the pool change feed: its opaque positions, its page order and what a gap leaves to read, over the commits that each keeper's log holds.
`rtdb-cell-custody::pools` binds a node to the logs of its pool: its served log, the settlement of nodes that ended, the keeper feed, and when a node without its log ends itself.
Its `second_key_bucket`, `due_signing` and `pool_kek::key_home` adapt the buckets and the key home of a process to the ports of Logkeeper, Trust and Control.
`rtdb-pool-feed` owns the pool change feed's opaque positions, scheduling and continuity checks over Logkeeper's head-advance stream.
`rtdb-cell::seat::Seat` owns the writer's job supervision, fencing, parking and administration.
Every writer node registers `rtdb-cell::peer::idle_owner` on its authenticated peer listener.
`rtdb-cell::head_access::RemoteIdleBeacon` resolves the current Home and requests the Mark-only service through that listener.
The cell hands serving consumers a placed database through the `rtdb-database` port.
The edge serves ingress using the cell's routing contract.
The cell owns the peer protocol, including admission to adapter relay and the idle-owner Mark service.

**Forbidden knowledge.** Keep session and transaction state, client protocol translation and query execution out of control-plane policy.
The edge obtains ingress candidates, local name resolution and peer membership decisions through cell ports.

It uses `rtdb-net` and `rtdb-identity` for peer connections and `rtdb-trust` for grants and signing contracts.
`rtdb-cell-ingress` uses `rtdb-net` for sockets, TLS and listener supervision.
The cell dialer authenticates the member and hands the ingress one stream and its relay proof together through `rtdb-cell-records::routing::PeerSession`.

## 11. Data plane

**Crates.** `rtdb-session`.

**Owns.** `rtdb-session` owns connections, session state, SQL transaction orchestration, prepared-statement caching and held query delivery.

**Forbidden knowledge.** Keep client framing, concrete backends and side-index implementations out of the session.
Session gets placement, read admission and ordered submission from `rtdb-database`.

**Allowed dependencies.** `rtdb-session` uses Foundation and the query engine for SQL and query execution, `rtdb-trust` for the caller it runs for and for bound capability decisions, and `rtdb-database` for placed serving.
It takes transaction requests and receipts from `rtdb-tx-contract`, and never `rtdb-tx`.
The concrete resolver and side-index plug-ins are supplied at assembly.

## 12. Protocols

**Crates.** `rtdb-adapter-api`, `rtdb-adapter-server`, `rtdb-adapter-services`, `rtdb-client`, `rtdb-flight-sql`, `rtdb-grpc`, `rtdb-grpc-transport`, `rtdb-native-api`, `rtdb-operator-client`, `rtdb-pgwire`.

**Owns.** `rtdb-grpc` owns listener admission, header login, request origin, the message that tells a caller its own rights (`caller`), the shared gRPC Status rendering helpers, the listener router and the node's one HTTP/2 gRPC listener (`server::{ServerHandle, ServerDriver}`).
It also owns the client half of gRPC over one connected `NetStream` (`client::channel`): every relay, ingress and operator client opens its channel there, and the stream's leaf (dial, TLS, relay) stays with its caller.
The native and Flight SQL services enable `rtdb-grpc/flight` for funded Arrow Flight carriage.
The `flight` module takes only passive contracts and codecs from the workspace, with no access to listener admission or database services.
`rtdb-wire::whole_stream` owns the check of the end of a gRPC stream, for every answer that is sent or read and for every request that is received.
That listener accepts connections from its own socket, a pool member's relay or the cell ingress, fences each one's answer egress, and dispatches every call through the router.
The host assembles the router from the services it serves: `rtdb.v1.Rtdb`, `rtdb.admin.v1.Admin` and, when configured, Flight SQL. `rtdb.admin.v1.RegionAdmin` is not among them: Control serves it to operators.
`rtdb-flight-sql` is a protocol service (its `FlightService`, sessions and tickets) that registers itself on that router and owns no listener.
Request origin and the per-connection answer-egress fence travel as separate request extensions.
Data, Native and Flight SQL require the fence before dispatch.
`rtdb-wire` owns the conversion between a typed anomaly and its gRPC status metadata, and in `limits` the bounds and names that servers and clients share, such as the largest message.
`rtdb-wire::status` is what a codec answers for a message that it refuses: the status of gRPC with the feature `grpc`, and a plain value of the same parts without it.
Flight SQL and pgwire translate SQL requests and responses at session ports.
The passive `rtdb-pgwire::codec` module takes only Foundation and its named value libraries, including for its Transit codec.
The graph check bars access to the enclosing server and purity checks apply throughout the module.
The PostgreSQL and Transit codecs read periods and durations through `rtdb_storage_encoding::temporal_text::iso_interval` and give refusals their own wire kinds.
`rtdb-grpc-transport` owns service path lookup and request body and decoder budgets.
`rtdb-grpc` supplies admitted services and enforces origin, deadline and egress policy around that lookup.
`rtdb-adapter-server` depends only on `rtdb-grpc-transport` and `rtdb-wire` within the workspace.
It registers the five admitted adapter services together and owns charged tonic dispatch.
Its request codec takes a decoding function from the service that owns the request policy.
`rtdb-adapter-services::data` serves `rtdb.v1` through placed database ports and pool routing.
The admin adapter serves the database lifecycle on the pool listener.
The cell service handles directory reads on the authenticated peer port.
`rtdb-adapter-services::cell` owns the cell routes that the verbs drive and the host constructs.
`rtdb-adapter-services::ingress::RoutedIngress` is the cell ingress: it finds the pool of the database that a client RPC names, authorizes that pool, or the one that the RPC names itself, against the client certificate and forwards the RPC over a connection of `rtdb-cell-ingress::pool_connections`, which picks the member and dials it.
The adapter bindings share the internal `protocol` module for request checks, refusals, evidence, and typed page projection.
`rtdb-adapter-api` generates and owns the `rtdb.v1`, `rtdb.peer.observation.v1`, `rtdb.peer.directory.v1`, `rtdb.operator.v1.RetirePoolReply` and `rtdb.maintenance.v1` messages.
`rtdb-client` answers `rtdb-client-api::Database` over `rtdb.v1` ([client.md](client.md)). It owns its connections, second copies, order of submissions, feeds, the interests that share one, retries, Arrow scans and the orders of `rtdb.admin.v1`.
It uses Foundation, `rtdb-adapter-api` for the messages and their codecs, from `rtdb-trust` the capability header, the narrowing of a chain and the names of rights and orders, and from `rtdb-identity` the authority that certifies the writers of a cell.
It opens its channels with `rtdb-outbound::grpc` over the `rtdb-net` network that its host gives it, so a simulated network carries it as a socket does.
Its module `evidence` is the one judge of a cell's evidence for another repository, which names neither `rtdb-history` nor `rtdb-identity`.
Control alone serves `Operator` and data nodes receive its internal maintenance calls on the peer plane.
The public services import their domain messages from `rust/proto/v1/`, `rust/proto/admin/` and `rust/proto/operator/`.
`rtdb-adapter-api::typed` owns the typed message and Arrow row codecs.
Its client-side row codec writes self-contained Arrow IPC streams directly with `rtdb_arrow_ipc::writer::StreamWriter`.
The adapter server reuses the same codec for typed row pages.
The `grpc` feature of `rtdb-adapter-api` supplies the database and peer clients and their path tables.
Its `AdminClient` uses `rtdb.admin.v1` messages from `rtdb-wire`.
It exposes the wire operator and region clients with the adapter’s reply checks, pool retirement receipt and founder order validation.
`rtdb-adapter-api::evidence` signs and verifies floor and purge receipts with the caller's pool signer or verification slot.
`rtdb-native-api` executes SQL requests for the shared Rtdb dispatcher.
It checks the fields of every request with `rtdb-adapter-api::evidence::retired_wire`, which reads the schemas of `rtdb-wire` too, and its client checks every answer with it.
The walk itself is `rtdb-wire::fields`. The two ends of the peer call `Mark` use it as well.
It uses `rtdb-session` for admission, SQL and transaction serving, and `rtdb-database` serving contracts for change feeds, file reads and read delivery.
Arrow Flight carries Flight SQL only.

**Forbidden knowledge.** Keep planning, query execution, kernel operations, runtime assembly and direct database state access out of protocol code.
Route SQL and native transactions through session, typed data and native feed and file reads through database serving, and pool lifecycle requests through cell.

**Allowed dependencies.** Foundation for all protocol crates.
`rtdb-client` takes `rtdb-client-api` to implement the database interface.
`rtdb-operator-client` translates between `rtdb-wire` operator messages and the requests and replies of `rtdb-cell-registers::admin`, including restore points from `rtdb-cell-records`.
It uses `rtdb-grpc-transport`, `rtdb-identity` and `rtdb-net` to open authenticated channels.
`rtdb-cell` decides which requests require write authority.
`rtdb-adapter-api` uses the passive certificate verifier of `rtdb-recovery-proof` for Cell recovery evidence, so a client links no key custody and no storage.
`rtdb-adapter-services` uses adapter messages, auth capability bounds, trust, cell and database contracts, standing placement, log evidence, and the transaction contract.
It asks `rtdb-cell` for the members, the envelope and the change feed of a pool and for the databases whose deadlines a capability may list, and takes the change-feed name of a place from the serving head, so it links no key derivation, membership view or due queue.
The adapter services and `rtdb-host-config/servers` use the query contracts without the persisted executor or relational engine.
The adapter services use catalog, storage, lifecycle and writer implementations in tests.
The servers use auth for admission and the relevant session, database serving or cell ports for requests.
Flight SQL reports the server version from `rtdb-lang`.
Flight SQL and pgwire obtain SQL control classifications, result schemas and cursors through session ports.
`rtdb-adapter-services` uses `rtdb-net::NetStream` to relay data and operator connections, and `rtdb-identity::ingress` to admit the cell ingress's client certificates.
`rtdb-grpc` checks its egress hold against the plaintext limit in `rtdb-domain`.
`rtdb-grpc` uses `rtdb-net` for HTTP/2 streams and monitors stalled responses.
`rtdb-pgwire` uses `rtdb-pgwire::codec` for PostgreSQL values and Transit, `rtdb-net` for streams and `rtdb-scratch` for the sealed spool of a COPY; it terminates no TLS and declines an SSLRequest.

## 13. Provider leaves

**Crates.** `rtdb-identity-aws`, `rtdb-keys-fs`, `rtdb-s3`, `rtdb-store-fs`, `rtdb-telemetry`.

**Owns.** Storage adapters connect the `rtdb-blob` port to their services.
`rtdb-telemetry` records process logs, metrics and spans and exports them to OTLP or CloudWatch.
The cell reports measurements through `rtdb-observe`.
The host registers those measurements with the telemetry provider.

**Forbidden knowledge.** No provider names another, and no production crate below Assembly names one.
The sole test exception is the regional recovery fixture in `rtdb-cell`, which uses `rtdb-keys-fs`.

**Allowed dependencies.** Foundation plus these named edges.

- `rtdb-deploy -> logkeeper-net` for the certificate, the key and the CAs of the keeper connection, live and retired (`ReloadingIdentity`).
  From the same files it gives the host the judge of evidence that the pool's keepers and writers signed (`NodeProviders::log_identities`).
- `rtdb-deploy` admits GCS and Azure mounts and binds the drivers in `bijection-object-store` to an exact `bijection-outbound` origin.
- `rtdb-identity-issuer` adapts the bounded object reader of `rtdb-s3` to the read-only issuer port of `rtdb-identity-records`.
  Its `provider` feature takes an explicit region and an `S3Transport` containing the Smithy client and credentials supplied by `rtdb-deploy`.
- `rtdb-keys-fs` implements the key bucket port of `rtdb-keys` and the keystore port of `rtdb-domain` on a single disk.
- `rtdb-store-fs` uses `rtdb-blob`.
- `rtdb-telemetry` uses `rtdb-net` for listener counts and `rtdb-outbound` for exports.

## 14. Assembly

**Crates.** `rtdb-deploy-config`, `rtdb-deploy`, `rtdb-engine`, `rtdb-engine-memory`, `rtdb-ffi-core`, `rtdb-host`, `rtdb-host-config`, `rtdb-iam`.

**Owns.** The libraries that select concrete implementations and assemble a process from them.

- `rtdb-deploy-config` owns the process document, local media schema and secret reference traversal.
  It depends on value and Serde only.
- `rtdb-deploy` binds the document to runtime types, resolves secrets and validates the sealed `Deployment::{Cloud, Local}`.
  Its `aws_dr` module implements the domain keystore over KMS and the witness registers over DynamoDB.
  The recovery protocol and its clock remain in `rtdb-dr-recovery`.
  It opens S3 and filesystem storage providers over the process's bound AWS composition (`providers::Bound`).
  `rtdb-deploy` uses the filesystem provider's `AppleSync` setting in process configuration.
  `rtdb_deploy::operator` owns what an operator does to a cell: the calls to Control, the statements that go into the registers, and the look at one head.
  The host assembles memory media, and a node presents its own identity on client listeners.
- `rtdb-iam` renders the IAM statements (`rtdb iam-policy`): those of the registers buckets from the register-family grant classes, those of RTDB's key homes from the key directories and pool key purposes of `rtdb-domain`, those of the recovery witness from `rtdb-dr-recovery` witness keys and storage acts, and those of Logkeeper's media from its `client_rights`, with cell-wide statements for `aws/terraform/rtdb-cell` and pool-scoped node and worker statements for each pool, `aws/terraform/rtdb-pool` (control-plane record, "Deployment roots").
  It also has the table of who sends which act to storage, `storage_rights`. It opens no provider and knows no process.
  It also has the list of the acts that this product sends to storage, keys and witness with the AWS right of each, `acts`, and the table of who sends which, `storage_rights`. It opens no provider and knows no process.
- `rtdb-engine` opens the session node of a process with the built-in side indexes and their scalars, and owns the stack size and the start-up sweep of temporary directories of such a process.
  It knows no cell, account, listener or provider, and `rtdb-host` serves its node from a cell.
- `rtdb-engine-memory` opens one database over that node and memory objects, with its writer and its erasure and due work, for a process that has no cell.
  It drives `rtdb-local-log` on the caller's runtime over a scratch directory or, in simulation, a virtual disk.
  Only the SQL embedding and tests link it.
- `rtdb-deploy` supplies the configured node's spec and providers, and `rtdb-host` supplies the node settings of a test cell over its own memory media.
- `rtdb-host-config` owns the process specification, provider handles, key-home media and engine settings.
  The launcher supplies the same membership parser to node and control policy through `RoleParser`.
  The host enables `role-sql` for the SQL implementation and forwards its server and Flight SQL features.
  Node and query options live in `rtdb-budget::options` so decoding needs no session.
- `rtdb-host` connects cell and session ports to listeners, and manages startup, exporters and teardown over the `Providers` it is given; one `HostDriver` Active Object supervises each process and alone writes its `HostLifecycle` Monitor Object, and its passive `HostHandle` drains, kills and attaches databases.
  The host opens the disk cache and registers its metrics and the reclamation incident sources.
  The host reads per-opener replay counters from `rtdb-tx-contract`.
  Its direct dependencies on `rtdb-tx` and `rtdb-erase-ledger` are restricted to tests.
  `assemble(ProcessSpec, Providers)` is the one way to obtain a running process; `Providers` is the only thing that differs between production and test, and `MemoryMedia` builds one cell's shared memory media and each process's `Providers` over them.
  The host takes a direct dependency on `rtdb-crypto` for servers, memory media, deterministic fast crypto and tests.
  Memory media sit behind `rtdb-host`'s `memory` feature, which only tests enable.
  Their logs run over the in-process keepers of `rtdb-log/test-support`.
  `rtdb-cell` runs its own tests over the same keepers behind `test-support`.
  `MemoryMedia::simulated`, whose keepers read the clock of the simulated runtime, sits behind `sim` for deterministic simulation and tests.
  No production build (the `rtdb` binary, `rtdb-ffi`, `rtdb-ffi-ephemeral`, `rtdb-ffi-sql`, `rtdb-embedded`, `rtdb-identity-issuer`) enables a `sim`, `test-support`, `test-fixtures`, `buggify` or `deterministic` feature, nor depends on `logkeeper-testkit`, `rtdb-conformance`, `rtdb-testkit` or `rtdb-sim`.
  A bare `cargo build` at the root leaves out `rtdb-acceptance`, `rtdb-conformance` and the two simulation harnesses `rtdb-sim` and `rtdb-testkit` (`default-members`), whose dependencies would turn these features on for every crate that they share.
  `rtdb-embedded` declares `sim` and `test-support` for the tests of its consumers, and `tools/crate-graph/production_features.py` checks that nothing else in it reaches them.
  The three C artifacts reach `rtdb-embedded` through `rtdb-ffi-core`.
- `rtdb-host::meters` registers with `rtdb-telemetry` what the crates that the process assembles count of themselves.

**Forbidden knowledge.** Keep database policy and reusable service implementations with their owning libraries, outside process assembly.

**Allowed dependencies.** Every lower band, including Provider leaves, plus `rtdb-deploy -> rtdb-deploy-config`, `rtdb-deploy -> rtdb-host-config`, `rtdb-host -> rtdb-host-config`, `rtdb-deploy -> rtdb-iam` for a test, `rtdb-host -> rtdb-engine` and `rtdb-engine-memory -> rtdb-engine`.

## 15. Artifacts

**Crates.** `rtdb-acceptance`, `rtdb-cli` (the `rtdb` binary), `rtdb-conformance`, `rtdb-ffi`, `rtdb-ffi-ephemeral`, `rtdb-ffi-sql`, `rtdb-identity-issuer`, `rtdb-sim`, `rtdb-testkit`.

**Owns.** What is shipped or run: binaries, the C library, and the harnesses that other repositories and the acceptance suite drive.

- `rtdb-acceptance` drives the RTDB binary black-box across RTDB-owned SQL, client-driver, bitemporal history and recovery acceptance tiers.
  Its tests drive the native adapter probes and assemble their requests with `rtdb-client-api`.
- `rtdb-conformance` is an internal test library that takes only `rtdb-client-api`, `rtdb-schema` and `rtdb-value`.
  Embedded and Testkit tests exercise the same database contract through the public interface.
  Embedded tests also construct native total frames with `rtdb-index` for the memory and recovery probes.
- `rtdb-ffi` exports the directory-only table.
- `rtdb-ffi-sql` parses directory SQL with `rtdb-sql-syntax` and reads the embedded engine through typed cursors.
- `rtdb-ffi-ephemeral` selects the full session table and its ephemeral engine.
  Build these artifacts separately so Cargo keeps their features independent.
  Its durable database is one directory over `rtdb-embedded`, with typed writes, queries and settlement.
  Its ephemeral database is one `rtdb-engine-memory` database, which belongs to no cell, and uses `rtdb-session` for SQL classification, preparation, Arrow results and writes.
- `rtdb-identity-issuer` launches the certificate issuer with its configured identity providers and reads the create-only PoolDomain record from `rtdb-identity-records::issuer_records` for data-pool certificates.
- `rtdb-testkit` runs an in-process hosted cell on a seeded runtime for external deterministic tests.
  It exports client endpoints and fault controls while the host owns Control, serving nodes, the gRPC adapter and simulated Logkeeper stores.
- `rtdb-sim` is what another repository tests against: one embedded database on a virtual clock, a simulated disk and a link that loses calls, all of them decided by one seed, behind `rtdb-client-api` ([client.md](client.md#the-simulated-database)). No production build links it.
  Its library links no server. Its tests host the cluster simulation, a world of the engine `dst-engine` that `sim_tree` and `stack dst run rtdb-cluster` search, over `rtdb-host` without client-facing HTTP/gRPC/FlightSQL servers (`default-features = false, features = ["sim", "test-support"]`).
- `rtdb-cli` (the `rtdb` binary) runs the process its configuration document names (`rtdb run --config FILE`) and the operator verbs.

**Forbidden knowledge.** Only tests of `rtdb-acceptance`, `rtdb-embedded` and `rtdb-testkit` may take `rtdb-conformance`.
Tests of `rtdb-acceptance` and `rtdb-sim` may drive other artifacts except the C libraries.

**Allowed dependencies.** Every band below Assembly, plus these named edges.

- The bench workspace’s `rtdb-filesystem-observer` uses `rtdb-deploy-config` to read the locations of local media.
- `rtdb-cli` may use `rtdb-host` for shared process startup and teardown, and so may the tests of `rtdb-sim`.
- The library of `rtdb-testkit` takes only `rtdb-auth`, `rtdb-cell-registers`, `rtdb-client`, `rtdb-effects`, `rtdb-host`, `rtdb-log` and `rtdb-net` in this workspace.
- `rtdb-sim` takes only `rtdb-client-api`, `rtdb-domain`, `rtdb-effects`, `rtdb-embedded`, `rtdb-read`, `rtdb-schema`, `rtdb-storage-encoding` and `rtdb-value`, and Logkeeper's simulated disk.
- `rtdb-cli` takes only `rtdb-deploy`, `rtdb-deploy-config`, `rtdb-effects`, `rtdb-host`, `rtdb-iam` and `rtdb-value`.
  It passes typed regional failover orders to `rtdb_deploy::operator`, which constructs the wire request and reports the matching reply.
- `rtdb-host` and `rtdb-ffi-core` may use `rtdb-engine`, and `rtdb-ffi-core` alone `rtdb-engine-memory`.
- The C roots take only `rtdb-ffi-core`.
  `rtdb-ffi-core` takes above the passive bands only `rtdb-embedded`, `rtdb-blob`, `rtdb-adapter-api` and `rtdb-client-api` for its durable database, and `rtdb-engine`, `rtdb-engine-memory`, `rtdb-trust` and `rtdb-session` for its ephemeral one.
  It links no host, cell, account code, protocol server or network client, through any other crate either.
  `tools/crate-graph/ideal.py` holds `rtdb-ffi` and `rtdb-embedded` to their forbidden edges over everything that they link.
  No crate depends on it under any kind, because a C library is a leaf.
- The `rtdb-acceptance` test harness may use other Roots except `rtdb-ffi` through dev-dependencies to exercise real assembly.
- A crate's dev-dependency on itself is not an edge: it only turns on the crate's own features (such as `test-support`) for its integration tests, which Cargo builds without `cfg(test)`, so the checker exempts exactly that self dev-dependency and nothing else.

## Forbidden edges

`MODULE_INPUTS` in `tools/crate-graph/ideal.py` also limits imports inside the embedded journal contract, the writer's record payload, restore plan and frozen cuts, the cell's writer bridge and the deployment's AWS recovery adapters.
These modules may use their own implementation and the listed dependencies, including in tests.
They cannot call back into their owner.

Each edge below is forbidden under every dependency kind (normal, build and dev), except that `rtdb-writer-index` may take `rtdb-tx` as a dev-dependency for its head fixture.
The bans on workspace dependencies of the embedded artifacts, `rtdb-client-api`, `rtdb-fold-contract` and `rtdb-unit-contract` also apply transitively through production dependencies.
The production dependencies of `rtdb-writer-index` must never reach `rtdb-tx` or `rtdb-writer`.
Index staging may reach `rtdb-blob` through the unit store, but it cannot depend on the provider port directly.
A ban on an external library follows production dependencies through workspace crates and, with resolved metadata, through external packages.
An optional external dependency counts when the checked crate enables it, including through defaults or forwarded features.
The following boundaries distinguish what a port implements internally from what its caller may use.
The directory ABIs reach the keeper and key home only through `rtdb-local-log` and `logkeeper-local`, which uses the key home directly and through `logkeeper-segment-keys`.
The directory engine opens a live head without publication keys, even when a sibling library enables the hosted key home in the same build.
Hosted storage opts into `rtdb-keys/key-home` and snapshot readers opt into `rtdb-query/persisted` and `rtdb-fold-persisted/parquet`.
`rtdb-host` and `rtdb-erasure` enable `rtdb-fold-persisted/key-home` to follow catalog successors through publication keyrings.
These paths follow normal dependencies at the workspace pins for Logkeeper and for Datum's `keyhome`.
Every other path to the same package remains subject to the ban.
The layer permissions alone would admit some of them, so each is its own rule in `tools/crate-graph/ideal.py`, and no entry under [Known violations](#known-violations) can exempt one.

| Source | Target | Reason |
| --- | --- | --- |
| `rtdb-engine` | `rtdb-fold-persisted` | Maintenance constructs the typed projections that a process installs. |
| `rtdb-engine-memory` | `rtdb-fold-persisted` | The writer opener stores the birth and the memory engine implements the due port. |
| `rtdb-adapter-services` | `rtdb-fold-persisted` | Adapter services consume change evidence and fold refusals without opening a head. |
| `rtdb-fold-core` | `rtdb-fold-contract` | Core decisions must remain independent of history and persisted head evidence. |
| `rtdb-cell-custody` | `rtdb-fold-contract` | Fold evidence stays behind the database and storage ports of this layer. |
| `rtdb-cell-records` | `rtdb-fold-contract` | Fold evidence stays behind the database and storage ports of this layer. |
| `rtdb-flight-sql` | `rtdb-fold-contract` | Fold evidence stays behind the database and storage ports of this layer. |
| `rtdb-gc` | `rtdb-fold-contract` | Fold evidence stays behind the database and storage ports of this layer. |
| `rtdb-native-api` | `rtdb-fold-contract` | Fold evidence stays behind the database and storage ports of this layer. |
| `rtdb-pgwire` | `rtdb-fold-contract` | Fold evidence stays behind the database and storage ports of this layer. |
| `rtdb-session` | `rtdb-fold-contract` | Fold evidence stays behind the database and storage ports of this layer. |
| `rtdb-fold-contract` | `rtdb-arrow-ipc` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `rtdb-blob` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `rtdb-catalog` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `rtdb-columnar` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `rtdb-cow-tree` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `rtdb-erase-ledger` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `rtdb-fold-persisted` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `rtdb-format` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `rtdb-index` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `rtdb-ipc` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `rtdb-keys` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `rtdb-log` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `rtdb-read` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `rtdb-reclaim` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `rtdb-reclaim-ledger` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `rtdb-scratch` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `rtdb-store` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `rtdb-tx-contract` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `rtdb-typed-index` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `rtdb-unit-store` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `arrow` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `arrow-arith` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `arrow-array` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `arrow-bit-utils` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `arrow-buffer` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `arrow-cast` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `arrow-cmp` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `arrow-data` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `arrow-flight` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `arrow-ipc` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `arrow-ord` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `arrow-row` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `arrow-schema` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `arrow-select` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `arrow-string` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-fold-contract` | `parquet` | Fold evidence and obligations require no storage, execution or columnar codecs. |
| `rtdb-iam` | `rtdb-keys` | Policy and custody share the domain key directories, purposes and wrapping contexts. |
| `rtdb-typed-index` | `rtdb-read` | Query evaluates covered predicates over the postings that typed indexes produce. |
| `rtdb-s3` | `rtdb-identity-records` | The issuer binds its register port to the bounded S3 reader. |
| `rtdb-served` | `rtdb-effects` | The clock library owns suspend-aware lease timing. |
| `rtdb-trust` | `rtdb-effects` | Certificate expiry uses the shared clock bound. |
| `rtdb-dr-export` | `rtdb-unit-store` | Recovery export names sealed units without opening the unit store. |
| `rtdb-catalog` | `rtdb-blob` | Storage names and refusals come from the unit contract without the provider port. |
| `rtdb-dr-export` | `rtdb-blob` | Storage names and refusals come from the unit contract without the provider port. |
| `rtdb-file-rewrite` | `rtdb-blob` | Storage names and refusals come from the unit contract without the provider port. |
| `rtdb-query-scan` | `rtdb-blob` | Storage names and refusals come from the unit contract without the provider port. |
| `rtdb-token-issuer` | `rtdb-blob` | Storage names and refusals come from the unit contract without the provider port. |
| `rtdb-writer-index` | `rtdb-blob` | Storage names and refusals come from the unit contract without the provider port. |
| `rtdb-cell-custody` | `rtdb-unit-contract` | Storage names and refusals stay behind the database and storage ports. |
| `rtdb-cell-records` | `rtdb-unit-contract` | Storage names and refusals stay behind the database and storage ports. |
| `rtdb-fold-contract` | `rtdb-unit-contract` | Storage names and refusals stay behind the database and storage ports. |
| `rtdb-native-api` | `rtdb-unit-contract` | Storage names and refusals stay behind the database and storage ports. |
| `rtdb-pgwire` | `rtdb-unit-contract` | Storage names and refusals stay behind the database and storage ports. |
| `rtdb-unit-contract` | `rtdb-arrow-ipc` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `rtdb-blob` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `rtdb-budget` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `rtdb-columnar` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `rtdb-effects` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `rtdb-fold-persisted` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `rtdb-format` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `rtdb-index` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `rtdb-index-section` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `rtdb-ipc` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `rtdb-keys` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `rtdb-log` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `rtdb-observe` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `rtdb-read-tiers` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `rtdb-reclaim` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `rtdb-scratch` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `rtdb-store` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `rtdb-unit-store` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `arrow` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `arrow-array` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `arrow-buffer` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `arrow-ipc` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `arrow-schema` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `memmap2` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `parquet` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `rustix` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `tokio` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-contract` | `tokio-util` | Unit names and collection decisions require no runtime, storage implementation or columnar codec. |
| `rtdb-unit-store` | `rtdb-index` | The decoded cache stores section runs and outlines without linking projection or routing. |
| `rtdb-deploy` | `rtdb-host` | Deployment builds process specifications and providers without linking host execution. |
| `rtdb-deploy` | `rtdb-adapter-services` | Deployment dials Control through the operator client without linking server dispatch. |
| `rtdb-maintenance` | `rtdb-tx` | Maintenance derives typed sections through tx-derive without linking transaction admission or the query engine. |
| `rtdb-adapter-feeds` | `rtdb-plan` | Feed readers disclose typed plan receipts without linking the relational planner. |
| `rtdb-adapter-feeds` | `rtdb-erase-ledger` | Feeds use the domain refusal when the captured masks lack rows. |
| `rtdb-host-config` | `rtdb-erase-ledger` | Configuration checks retirement policy in the domain without opening a ledger. |
| `rtdb-plan` | `rtdb-read` | Only the query engine lowers typed read requests to section page operators. |
| `rtdb-cell-ingress` | `rtdb-identity` | The cell dialer authenticates a pool member and supplies its relay proof with its stream. |
| `rtdb-adapter-server` | `rtdb-grpc` | Adapter dispatch consumes routed services and body budgets without listener admission. |
| `rtdb-lineage` | `rtdb-value` | The lineage contract needs only the scalar timestamp. |
| `rtdb-client-api` | `rtdb-budget` | The database owns planning, execution and operator memory. |
| `rtdb-client-api` | `rtdb-plan` | The database owns planning, execution and operator memory. |
| `rtdb-client-api` | `rtdb-query` | The database owns planning, execution and operator memory. |
| `rtdb-plan` | `rtdb-submit` | The query planner owns relational plans, not write submissions. |
| `rtdb-gc` | `rtdb-fold-persisted` | Collection coverage receives the newest readable root from erasure without linking the persisted fold. |
| `rtdb-cell-custody` | `rtdb-erasure` | The host reads successors for a pool without linking the erasure executor into custody. |
| `rtdb-resolve` | `rtdb-database` | Resolution implements a port of the transaction layer and cannot reach the database that calls it. |
| `rtdb-iam` | `rtdb-dr-recovery` | Account policy names a witness key through the domain without linking the recovery path. |
| `rtdb-cell-records` | `rtdb-store` | Sealed history reads the register schema without linking the object store client. |
| `rtdb-cell-custody` | `rtdb-store` | Custody takes register types from the register schema, not from the object store client. |
| `rtdb-format` | `rtdb-history` | A file format uses the shared encoding of ordered trees without linking history. |
| `rtdb-cell-records` | `rtdb-history` | Sealed history uses the shared restore interval without linking the history of a database. |
| `rtdb-fold-core` | `rtdb-history` | The fold uses the shared closure and erase values without linking history. |
| `rtdb-read-token` | `rtdb-index` | A read token uses the shared token encoding without linking the index. |
| `rtdb-plan` | `rtdb-schema` | The planner takes table names from the domain, not from the schema. |
| `rtdb-erasure` | `rtdb-schema` | The erasure executor takes table names from the domain, not from the schema. |
| `rtdb-guidance` | `rtdb-effects` | Test guidance owns its replay and does not reach the effects that it steers. |
| `rtdb-token-issuer` | `rtdb-unit-store` | A token issuer seals tokens under the keys that it is given; the writer stores them. |
| `rtdb-token-issuer` | `rtdb-store` | A token issuer seals tokens under the keys that it is given; the writer stores them. |
| `rtdb-effects` | `rtdb-domain` | The effect ports share clock bounds without linking the domain rules that judge them. |
| `rtdb-cell-custody` | `rtdb-fold-persisted` | The host builds what reads persisted history; custody keeps the logs and keys of a pool. |
| `rtdb-cell-custody` | `rtdb-catalog` | The host builds what reads persisted history; custody keeps the logs and keys of a pool. |
| `rtdb-cell-custody` | `rtdb-erase-ledger` | The host builds what reads persisted history; custody keeps the logs and keys of a pool. |
| `rtdb-cell-custody` | `rtdb-unit-store` | The host builds what reads stored units; custody keeps the logs and keys of a pool. |
| `rtdb-dr-recovery` | `rtdb-history` | A certified image takes the terms of a birth from the domain without linking history. |
| `rtdb-dr-export` | `rtdb-tx` | Exports read durable history through fold-persisted replay ports without linking the transaction or query engine. |
| `rtdb-writer-retention` | `rtdb-tx` | Parked floor projection opens cold roots through fold-persisted without linking the transaction or query engine. |
| `rtdb-cell-ingress` | `rtdb-cell` | The ingress takes routed members and authenticated channels without control authority. |
| `rtdb-cell-custody` | `rtdb-cell` | Custody implements pool contracts without depending on the lifecycle executor. |
| `rtdb-cell-custody` | `rtdb-cell-ingress` | Custody implements pool ports and has no client listener. |
| `rtdb-writer-index` | `rtdb-tx` | Index staging takes validated submit frames and prepares publications through tx-derive. Only tests use the transaction head fixture. |
| `rtdb-writer-index` | `rtdb-writer` | The staging directory acts on supplied pages and owns no writer seat. |
| `rtdb-writer-retention` | `rtdb-writer` | Floor projection reads a captured prefix and cannot reach a live writer. |
| `rtdb-dr-export` | `rtdb-writer` | Exports read durable history through a private replay seat and cannot reach the serving writer. |
| `rtdb-pool-feed` | `rtdb-cell` | A subscription follows keeper evidence without access to control or lifecycle state. |
| `rtdb-operator-client` | `rtdb-adapter-api` | The operator dialer takes its messages and clients from wire without linking the data adapter. |
| `rtdb-operator-client` | `rtdb-cell` | The operator client uses the shared admin records without linking Cell Control. |
| `rtdb-adapter-api` | `rtdb-cell` | The adapter API owns wire contracts and has no serving dependencies. |
| `rtdb-adapter-api` | `rtdb-cell-records` | The adapter API owns wire contracts and has no serving dependencies. |
| `rtdb-adapter-api` | `rtdb-cell-membership` | The adapter API owns wire contracts and has no serving dependencies. |
| `rtdb-adapter-api` | `rtdb-database` | The adapter API owns wire contracts and has no serving dependencies. |
| `rtdb-adapter-api` | `rtdb-session` | The adapter API owns wire contracts and has no serving dependencies. |
| `rtdb-adapter-server` | `rtdb-session` | The adapter uses placed database contracts. |
| `rtdb-adapter-server` | `rtdb-tx` | The adapter uses placed database contracts. |
| `rtdb-adapter-services` | `rtdb-session` | The adapter uses placed database contracts. |
| `rtdb-adapter-services` | `rtdb-tx` | The adapter uses placed database contracts. |
| `rtdb-embedded` | `hyper` | An application that embeds RTDB links no network client. |
| `rtdb-embedded` | `rtdb-client` | An application that embeds RTDB links no network client. |
| `rtdb-embedded` | `tonic` | An application that embeds RTDB links no network client. |
| `rtdb-ffi` | `hyper` | An application that embeds RTDB links no network client. |
| `rtdb-ffi-ephemeral` | `hyper` | An application that embeds RTDB links no network client. |
| `rtdb-ffi-sql` | `hyper` | An application that embeds RTDB links no network client. |
| `rtdb-ffi` | `rtdb-auth` | An application that embeds RTDB links no server, no cell and no account code. |
| `rtdb-ffi-ephemeral` | `rtdb-auth` | An application that embeds RTDB links no server, no cell and no account code. |
| `rtdb-ffi-sql` | `rtdb-auth` | An application that embeds RTDB links no server, no cell and no account code. |
| `rtdb-ffi` | `rtdb-cell` | An application that embeds RTDB links no server, no cell and no account code. |
| `rtdb-ffi-ephemeral` | `rtdb-cell` | An application that embeds RTDB links no server, no cell and no account code. |
| `rtdb-ffi-sql` | `rtdb-cell` | An application that embeds RTDB links no server, no cell and no account code. |
| `rtdb-ffi` | `rtdb-client` | An application that embeds RTDB links no network client. |
| `rtdb-ffi-ephemeral` | `rtdb-client` | An application that embeds RTDB links no network client. |
| `rtdb-ffi-sql` | `rtdb-client` | An application that embeds RTDB links no network client. |
| `rtdb-ffi` | `rtdb-flight-sql` | An application that embeds RTDB links no server, no cell and no account code. |
| `rtdb-ffi-ephemeral` | `rtdb-flight-sql` | An application that embeds RTDB links no server, no cell and no account code. |
| `rtdb-ffi-sql` | `rtdb-flight-sql` | An application that embeds RTDB links no server, no cell and no account code. |
| `rtdb-ffi` | `rtdb-grpc` | An application that embeds RTDB links no server, no cell and no account code. |
| `rtdb-ffi-ephemeral` | `rtdb-grpc` | An application that embeds RTDB links no server, no cell and no account code. |
| `rtdb-ffi-sql` | `rtdb-grpc` | An application that embeds RTDB links no server, no cell and no account code. |
| `rtdb-ffi` | `rtdb-host` | An application that embeds RTDB links no server, no cell and no account code. |
| `rtdb-ffi-ephemeral` | `rtdb-host` | An application that embeds RTDB links no server, no cell and no account code. |
| `rtdb-ffi-sql` | `rtdb-host` | An application that embeds RTDB links no server, no cell and no account code. |
| `rtdb-ffi` | `rtdb-outbound` | An application that embeds RTDB links no network client. |
| `rtdb-ffi-ephemeral` | `rtdb-outbound` | An application that embeds RTDB links no network client. |
| `rtdb-ffi-sql` | `rtdb-outbound` | An application that embeds RTDB links no network client. |
| `rtdb-ffi` | `rtdb-pgwire` | An application that embeds RTDB links no server, no cell and no account code. |
| `rtdb-ffi-ephemeral` | `rtdb-pgwire` | An application that embeds RTDB links no server, no cell and no account code. |
| `rtdb-ffi-sql` | `rtdb-pgwire` | An application that embeds RTDB links no server, no cell and no account code. |
| `rtdb-ffi` | `tonic` | An application that embeds RTDB links no network client. |
| `rtdb-ffi-ephemeral` | `tonic` | An application that embeds RTDB links no network client. |
| `rtdb-ffi-sql` | `tonic` | An application that embeds RTDB links no network client. |
| `rtdb-flight-sql` | `rtdb-catalog` | The session provides the protocol translator's read ports. |
| `rtdb-flight-sql` | `rtdb-cow-tree` | The session provides the protocol translator's read ports. |
| `rtdb-flight-sql` | `rtdb-erase-ledger` | The session provides the protocol translator's read ports. |
| `rtdb-flight-sql` | `rtdb-file-rewrite` | The session provides the protocol translator's read ports. |
| `rtdb-flight-sql` | `rtdb-fold-persisted` | The session provides the protocol translator's read ports. |
| `rtdb-flight-sql` | `rtdb-store` | The database serving layer owns access to stored objects. |
| `rtdb-native-api` | `rtdb-blob` | The database serving layer owns access to stored objects. |
| `rtdb-native-api` | `rtdb-catalog` | The session provides the protocol translator's read ports. |
| `rtdb-native-api` | `rtdb-cow-tree` | The session provides the protocol translator's read ports. |
| `rtdb-native-api` | `rtdb-erase-ledger` | The session provides the protocol translator's read ports. |
| `rtdb-native-api` | `rtdb-fold-core` | The session provides the protocol translator's read ports. |
| `rtdb-native-api` | `rtdb-file-rewrite` | The session provides the protocol translator's read ports. |
| `rtdb-native-api` | `rtdb-fold-persisted` | The session provides the protocol translator's read ports. |
| `rtdb-native-api` | `rtdb-keys` | The database serving layer owns access to stored objects. |
| `rtdb-native-api` | `rtdb-lineage` | The database serving layer owns access to stored objects. |
| `rtdb-native-api` | `rtdb-log` | The database serving layer owns access to stored objects. |
| `rtdb-native-api` | `rtdb-maintenance` | The session provides the protocol translator's write ports. |
| `rtdb-native-api` | `rtdb-plan` | The session prepares and executes the protocol translator's statements. |
| `rtdb-native-api` | `rtdb-query` | The session prepares and executes the protocol translator's statements. |
| `rtdb-native-api` | `rtdb-resolve` | The session provides the protocol translator's write ports. |
| `rtdb-native-api` | `rtdb-sql` | The session prepares and executes the protocol translator's statements. |
| `rtdb-native-api` | `rtdb-store` | The database serving layer owns access to stored objects. |
| `rtdb-native-api` | `rtdb-tx` | The session provides the protocol translator's write ports. |
| `rtdb-native-api` | `rtdb-unit-store` | The database serving layer owns access to stored objects. |
| `rtdb-native-api` | `rtdb-writer` | The session provides the protocol translator's write ports. |
| `rtdb-pgwire` | `rtdb-blob` | The database serving layer owns access to stored objects. |
| `rtdb-pgwire` | `rtdb-catalog` | The session provides the protocol translator's read ports. |
| `rtdb-pgwire` | `rtdb-erase-ledger` | The session provides the protocol translator's read ports. |
| `rtdb-pgwire` | `rtdb-fold-core` | The session provides the protocol translator's read ports. |
| `rtdb-pgwire` | `rtdb-file-rewrite` | The session provides the protocol translator's read ports. |
| `rtdb-pgwire` | `rtdb-fold-persisted` | The session provides the protocol translator's read ports. |
| `rtdb-pgwire` | `rtdb-keys` | The database serving layer owns access to stored objects. |
| `rtdb-pgwire` | `rtdb-lineage` | The database serving layer owns access to stored objects. |
| `rtdb-pgwire` | `rtdb-log` | The database serving layer owns access to stored objects. |
| `rtdb-pgwire` | `rtdb-maintenance` | The session provides the protocol translator's write ports. |
| `rtdb-pgwire` | `rtdb-plan` | The session prepares and executes the protocol translator's statements. |
| `rtdb-pgwire` | `rtdb-query` | The session prepares and executes the protocol translator's statements. |
| `rtdb-pgwire` | `rtdb-resolve` | The session provides the protocol translator's write ports. |
| `rtdb-pgwire` | `rtdb-sql` | The session prepares and executes the protocol translator's statements. |
| `rtdb-pgwire` | `rtdb-tx` | The session provides the protocol translator's write ports. |
| `rtdb-pgwire` | `rtdb-unit-store` | The database serving layer owns access to stored objects. |
| `rtdb-pgwire` | `rtdb-writer` | The session provides the protocol translator's write ports. |
| `rtdb-cell-records` | `rtdb-bounds` | The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane. |
| `rtdb-cell-records` | `rtdb-changes` | The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane. |
| `rtdb-cell-records` | `rtdb-database` | The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane. |
| `rtdb-cell-records` | `rtdb-erasure` | The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane. |
| `rtdb-cell-records` | `rtdb-fold-persisted` | The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane. |
| `rtdb-cell-records` | `rtdb-lineage` | The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane. |
| `rtdb-cell-records` | `rtdb-reclaim-ledger` | The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane. |
| `rtdb-cell-records` | `rtdb-series` | The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane. |
| `rtdb-cell-records` | `rtdb-submit` | The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane. |
| `rtdb-cell-records` | `rtdb-tx` | The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane. |
| `rtdb-cell-records` | `rtdb-query` | The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane. |
| `rtdb-cell-records` | `rtdb-read` | The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane. |
| `rtdb-cell-records` | `rtdb-typed-plan` | The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane. |
| `rtdb-cell-records` | `rtdb-unit-store` | The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane. |
| `rtdb-cell-records` | `rtdb-writer` | The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane. |
| `rtdb-cell-records` | `tokio` | Register schemas and records have no runtime. |
| `rtdb-query` | `rustls` | A query opens no TLS connections. |
| `rtdb-query` | `logkeeper-net` | Query readers take log evidence without a keeper transport. |
| `rtdb-ffi` | `rustls` | The directory ABI needs only the embedded engine and its local journal. |
| `rtdb-ffi` | `parquet` | The directory ABI needs only the embedded engine and its local journal. |
| `rtdb-ffi` | `logkeeper-net` | The directory ABI needs only the embedded engine and its local journal. |
| `rtdb-ffi` | `keyhome` | Only Logkeeper’s local journal supplies the directory keeper and its key home. |
| `rtdb-ffi` | `logkeeper-keeper` | Only Logkeeper’s local journal supplies the directory keeper and its key home. |
| `rtdb-ffi-sql` | `rtdb-engine-memory` | The directory ABI needs only the embedded engine and its local journal. |
| `rtdb-ffi-sql` | `rtdb-session` | The directory ABI needs only the embedded engine and its local journal. |
| `rtdb-ffi-sql` | `keyhome` | Only Logkeeper’s local journal supplies the directory keeper and its key home. |
| `rtdb-ffi-sql` | `logkeeper-keeper` | Only Logkeeper’s local journal supplies the directory keeper and its key home. |
| `rtdb-ffi-sql` | `parquet` | The directory ABI needs only the embedded engine and its local journal. |
| `rtdb-cell-records` | `rustls` | The registers of a cell are records; `rtdb_cell::cell_bridge` joins them to the data plane. |
| `rtdb-sql-indexes` | `rtdb-store` | Section objects are reached only through the captured section ports. |
| `rtdb-sql-indexes` | `tokio` | Runtime and file access go through ports the host implements. |
| `rtdb-session` | `rtdb-cell` | Session uses the database contract. |
| `rtdb-session` | `rtdb-cell-records` | Session uses the database contract. |
| `rtdb-session` | `rtdb-cell-membership` | Session uses the database contract. |
| `rtdb-session` | `rtdb-fold-core` | The database serving layer provides session's read and write ports. |
| `rtdb-session` | `rtdb-auth` | A session runs for a principal that somebody else proved. |
| `rtdb-session` | `rtdb-catalog` | The database serving layer provides session's read and write ports. |
| `rtdb-session` | `rtdb-cow-tree` | The database serving layer provides session's read and write ports. |
| `rtdb-session` | `rtdb-erase-ledger` | The database serving layer provides session's read and write ports. |
| `rtdb-session` | `rtdb-file-rewrite` | The database serving layer provides session's read and write ports. |
| `rtdb-session` | `rtdb-fold-persisted` | The database serving layer provides session's read and write ports. |
| `rtdb-session` | `rtdb-store` | The database serving layer owns access to stored objects. |
| `rtdb-session` | `rtdb-tx` | The database serving layer provides session's read and write ports. |
| `rtdb-session` | `rtdb-writer` | The database serving layer provides session's read and write ports. |

## Internal crates

Only RTDB depends directly on the storage model, budget and typed execution crates.
A consumer names a pin or a floor through the types that `rtdb-client-api` exports.
It reads table pages through `Database::read` and follows whole commits through `Database::changes`.
It judges evidence through `rtdb_client::evidence`, and holds the conclusions of `rtdb-client-api::evidence`.

**Internal to RTDB.** `rtdb-bounds`, `rtdb-budget`, `rtdb-changes`, `rtdb-conformance`, `rtdb-frame-evidence`, `rtdb-history`, `rtdb-read`, `rtdb-series`, `rtdb-storage-encoding`, `rtdb-submit`, `rtdb-typed-index`, `rtdb-typed-plan`.

`tools/crate-graph/external-consumers` lists what other repositories pin.

## Logkeeper quarantine

`rtdb-log` and `rtdb-reclaim-ledger` own RTDB's use of Logkeeper's log contract, over the evidence that `rtdb-frame-evidence` decodes.
Only `rtdb-keys` depends directly on `keyhome`, through a normal dependency.
The restriction covers every workspace member, including tests and build scripts.
The crates below have no normal or build edge to `logkeeper`, `logkeeper-contract`, `logkeeper-durable`, `logkeeper-keeper`, `logkeeper-net`, `logkeeper-proto`, and no entry under [Known violations](#known-violations) can exempt one.
Band 1 keeps the specific dev edges that build evidence for tests.
The collection tests in `rtdb-erasure` and the recovery tests in `rtdb-writer` use `rtdb-log/test-support` to control the time a cluster proves.
Its loss fixture identifies two stores holding the open generation and signs destruction statements for their exact incarnations through `StoreAdmin`.
Across the workspace, `LOGKEEPER_BAND_ONE` in `tools/crate-graph/ideal.py` lists each remaining edge outside the designated ports by dependency kind, source and destination.
Remove its entry when an edge disappears.
No build script may depend on the engine, and a dev edge grants no production access.

Band 2 leaves only the designated `LOGKEEPER_PORTS` for normal and dev dependencies.
`rtdb-log` uses `logkeeper` and takes the append limits and segment identifier from `logkeeper-contract`.
It takes `logkeeper-testkit` only behind `test-support`.
`rtdb-local-log` uses `logkeeper` and `logkeeper-local` to open the in-process logs of `rtdb-embedded` and `rtdb-engine-memory`.
`rtdb-cell/test-support` and `rtdb-host/memory` enable `rtdb-log/test-support` for their shared keeper cluster and faults.
No production build enables either feature, and `production_features.py` refuses one that links `logkeeper-testkit`.
The remaining `logkeeper-testkit` ports are `rtdb-testkit` and `rtdb-sim`.

**Quarantined crates.** `rtdb-adapter-api`, `rtdb-adapter-feeds`, `rtdb-adapter-server`, `rtdb-adapter-services`, `rtdb-auth`, `rtdb-catalog`, `rtdb-cell-membership`, `rtdb-client`, `rtdb-client-api`, `rtdb-database`, `rtdb-embedded`, `rtdb-erase-ledger`, `rtdb-erasure`, `rtdb-eval`, `rtdb-file-rewrite`, `rtdb-flight-sql`, `rtdb-fold-contract`, `rtdb-fold-core`, `rtdb-fold-persisted`, `rtdb-gc`, `rtdb-grpc`, `rtdb-grpc-transport`, `rtdb-history`, `rtdb-lang`, `rtdb-maintenance`, `rtdb-native-api`, `rtdb-operator-client`, `rtdb-pgwire`, `rtdb-plan`, `rtdb-pool-feed`, `rtdb-query`, `rtdb-query-scan`, `rtdb-resolve`, `rtdb-session`, `rtdb-sql`, `rtdb-sql-indexes`, `rtdb-trust`, `rtdb-tx`, `rtdb-tx-derive`, `rtdb-typed-index`, `rtdb-writer`, `rtdb-writer-index`, `rtdb-writer-retention`, `rtdb-dr-export`, `rtdb-xtql`.

The scoped log adapter exposes RTDB operations through `RtdbLog` and translates the backend's results into RTDB evidence and refusals.
The crate graph check rejects a public `physical` module in the adapter and imports of that former facade in consumers, including tests.

## Cross-cutting rules

- Foundation's value and decision code, the index fold and the Query engine's decision and execution code are pure.
  Supply time, scheduling, transport and byte access through explicit values or ports.
  Roots inject effect implementations, including side-index implementations, into the consumers of those ports.
- A crate raises the error codes of its own `errors` module, and production code reads the codes of a lower band alone.
  Inside one band the owner is a base of that band, and `VOCABULARY` in `tools/crate-graph/error_codes.py` names it with its readers and the reason.
  A crate that wants the code of another neighbour declares its own, or the code moves to the band below both.
- `#[path]` must stay within the owning crate, including in tests.
- A build script must not read a file in the directory of another crate.
  One crate owns each directory of internal schemas: `rtdb-format`, `rtdb-catalog` and `rtdb-fold-persisted` publish theirs through their Cargo `links` keys, and a dependent's build script takes the path from Cargo.
  The wire schemas under `rust/proto` belong to no crate.
- `tools/crate-graph/third_party.json` puts each third-party crate under the premise it is trusted for and names the deciding crates that may use it.
  A deciding crate does without a new library, or the same change adds its entry.
- The static crate graph check compares workspace members and direct dependency names with `Cargo.lock`, including dev dependencies that enable a crate's own test features.
  It checks exact version requirements against the versions each member links, even when another member uses a different version of the same crate.
  It checks that each pinned Git repository supplies one revision across direct and transitive packages and that the locked commit matches the workspace pin.
  Each dependency reference in the lockfile must identify one package, including when a Git dependency moves between repositories.
  `tools/crate-graph/ideal.py --check` reports lockfile drift and third-party policy violations together from the manifests before asking Cargo to resolve the locked versions and features.
- `dev/lint-vocabulary.sh` runs `tools/crate-graph/check.py`, `tools/crate-graph/root_entrypoints.py`, schema/proto checks, `verification/rtdb/check_verus_bindings.py`, and `verification/rtdb/shell_gate.py`.
- `tools/crate-graph/kernel_vocabulary.py` refuses a new line that names an application's kernel (`installation`, `legal_hold`, `custody`, `reaction`, `cell_account`) in the storage crates.
  Its baseline holds what is there now and only falls.
- `verification/preflight.py` reads what a branch changed and reports stale controls, shell laws, Link markers and inventory rows before it lands.
  It compiles nothing and gates nothing, and a clean result proves nothing.

## Known violations

The dependency allowlist is empty.
