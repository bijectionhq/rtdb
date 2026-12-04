# RTDB crate graph

Date: 2026-12-04.
The target graph this migration moves toward is drawn in [crate-graph-target.md](crate-graph-target.md).
Tree: `origin/main` at `1a64b797ae`; the three commits that landed before this report touch 59 lines of Rust and no `Cargo.toml`.
Method: `cargo metadata --no-deps --offline` gave the 52 workspace packages under `rust/crates/` and their 355 internal normal edges, 57 dev edges and no build edges.
Each crate's source was then walked from every target root, module by module, and split into production, feature-gated, test and build regions by `#[cfg(..)]` on `mod` declarations and items.
Every internal edge was measured against that source: how many `dep::` references it has (braced `use dep::{..}` trees included), in which region, and which items they name.
Each crate was mapped to an IDEAL §13 module and every edge that points the wrong way was listed.
Nothing was compiled, built or tested.

The scripts are in `tools/crate-graph/`, ported from Bijection's crate-graph study; `tools/crate-graph/run.sh` reruns all of them into `rust/target/crate-graph/` (one `.txt` report and one `.json` per script).
`tools/crate-graph/ideal.py` holds the §13 mapping as data, so the regroup can be replanned by editing one table.
`tools/crate-graph/whatif.py` holds the cuts each fix below makes, so the simulation can be rerun as fixes land.

---

## 0. Verdict

**Are the modules clear, sharp and narrow? No, not yet.**
The leaves are good, and the hygiene debt is small, but the centre of the graph is not shaped by §13, and three of its concepts have no single home.

What is already right:
- Hygiene is close to clean.
  Only 5 of 355 normal edges are referenced nowhere and 3 more only from tests; Bijection had 88 of 1,001.
- The §13 bottom is sharp where it exists.
  `rtdb-logkeeper` (log) depends only on `rtdb-identity`; `rtdb-fold` is a pure decision crate over `rtdb-types`; `rtdb-reclaim`, `rtdb-directory`, `rtdb-lineage`, `rtdb-temporal`, `rtdb-affinity` and `rtdb-text` sit at depth 0 or 1.
- There is no production dependency cycle; the one strongly connected component needs dev edges.

What is wrong, in order of weight:
1. **A 17-deep spine instead of eight modules.**
   `e2e → multi → server → flight-sql → auth → node → db → replication → tx → spatial → query → expr → java-date → storage → format → trie → columnar → types`.
   Six links of that chain hang on three or fewer production references: `auth → node` (4), `db → replication` (2), `tx → spatial` (2), `expr → java-date` (2), `java-date → storage` (1, for `IoRegion`), `trie → columnar` (1).
   280 of the 355 normal edges (79%) are transitively redundant.
2. **32 edges point against §13** (§3).
   The worst are the cell depending on the process and serving layers (`rtdb-multi → server, node, pgwire, flight-sql, auth, adapter`), the store depending on erasure and keys (`rtdb-storage → reclaim`, 30 references; `rtdb-storage → crypt`; `rtdb-store → crypt`), keys depending on erasure (`rtdb-crypt → reclaim`), fold depending on the writer (`search`, `vector`, `spatial → maintenance` for the artefact lane), and `rtdb-metrics`, a base crate, depending on five crates above it.
3. **Three concepts are spread across crates.**
   - *RTDB Multi* is about 39k production lines in eight crates: all of `rtdb-db` (15.4k; every consumer reaches it only under the `multi` feature), `rtdb-multi` (7.8k), 9.9k lines behind `#[cfg(feature = "multi")]` in `node`, `flight-sql` and `server`, plus `directory`, `identity` and `logkeeper`.
   - *Erasure* (§13 `erasure`) is 17.9k lines of erasure-named files in seven crates; `rtdb-reclaim`, its nominal home, holds 5.8k of them and `rtdb-storage` 6.7k.
   - *The writer* (§13 `writer`) is four crates, `tx`, `replication`, `maintenance` and `db`, and `tx` alone pulls the SQL front end and the whole query engine (331k lines in its closure).
4. **Two junk drawers and one god crate.**
   - `rtdb-types` has 58 top-level modules and 47 dependents: twelve high-fan-in vocabulary modules, fourteen Java and Clojure compatibility modules, and domain records that only one to five crates use (`owned_world`, `owned_schema`, `placed_attempt`, `rtdb_v1`, the `*_trace` modules).
   - `rtdb-format` is both object-key naming (used by the store backends) and the fold's page and catalog formats; this is why `rtdb-storage → format` has 45 production references.
   - `rtdb-node` has 28 internal dependencies, 32.4k production lines (9.1k of them `ordered_index`, a fold-level accelerator no other crate uses), and with default features pulls 27 crates and 395k lines.
     Its cloud and Kafka backends are optional features, so "god crate" holds for scope, not for default build weight.
5. **Narrowness.**
   24% of free items in production library code are `pub`, and 68% of those are named by some other crate (an upper bound; names, not types).
   The surface leaks most in `rtdb-multi` (150 `pub` items no other crate names, 12% used), `rtdb-node` (126), `rtdb-storage` (82), `rtdb-format` (75) and `rtdb-index` (74).

**Hygiene alone changes nothing structural** (§5): deleting the 8 dead and test-only edges leaves depth at 17 and the spine intact.
The first ten fixes ranked in §4 (nine of them free deletions or equivalence moves), with two thin cuts from fix 11 and `db → replication`, take the maximum depth from 17 to 13, `rtdb-auth` from depth 13 to 3, and `rtdb-multi` from 16 to 10.
The rest needs the design decisions in fixes 11 and 12.

---

## 1. The numbers

| Metric | Value |
|---|---|
| Workspace packages (`rust/crates/*`) | 52 |
| Lines of Rust reached from targets | 757k: 484k production, 21k feature-gated production, 252k test, 0.2k build |
| ...of which generated data | 85k (`expr/src/string/java_unicode_data.rs`) |
| Internal normal edges | 355 |
| ...used in production | 314 |
| ...referenced only behind `#[cfg(feature)]` | 33 (3 of them not `optional`) |
| ...referenced only from test code | 3 |
| ...referenced nowhere | 5 |
| ...transitively redundant | 280 (79%) |
| Internal dev edges | 57, 1 unused (`rtdb-multi → rtdb-plan`) |
| Max depth | 17 (`rtdb-e2e`); 16 for `server`'s users; 12 for `rtdb-node` |
| Edges against IDEAL §13 | 32 across bands, 1 within a band (§3) |
| Dev-dependency cycles | 1 SCC: `kafka, metrics, pg-source, query, replication, spatial, sql, tx`, closed by `query → metrics`, `tx → metrics` and `sql → query` dev edges through `metrics`' upward edges |
| Dead top-level modules | 23 (5,877 lines), plus 4 orphan files (§6.9) |
| Files over 1,000 / 2,000 / 5,000 production lines | 63 / 12 / 3 |
| Types whose impls exceed 1,000 / 2,000 lines | 14 / 8 |

Hubs (distinct consuming crates): `types` 47, `columnar` 31, `format` 28, `storage` 25, `plan` 18, `index` 16, `tx` 13, `query` 13, `expr` 12, `trie` 12, `crypt` 11, `maintenance` 11.

Widest crates (internal normal dependencies): `node` 28, `server` 27, `conformance` 20, `db` 18, `flight-sql` 17, `multi` 15, `e2e` 14, `replication` 13, `tx` 12, `search` 12, `ffi` 12.

---

## 2. Suspicions, confirmed or refuted

| Suspicion | Verdict | Data |
|---|---|---|
| Multi is spread over `rtdb-db::multi` (about 22k of 29k), `rtdb-server::multi` (about 31k, with `portable_backup`) and `rtdb-multi` | **Confirmed in shape, refuted in numbers** | `db::multi` is 8.2k production and 9.7k test lines (17.9k of `db`'s 26.2k), but the whole of `rtdb-db` is Multi-only: `node`, `server` and `flight-sql` reach it only under `multi` or `dst`. `server::multi` is 91 lines plus 1.3k feature-gated lines; `portable_backup` is gone (retired in `38b4f3ffdd`), though `db::multi::backup` (229 lines, `ExportManifest`) survives for `node::multi_serving`. The spread is wider than suspected: eight crates, about 39k production lines (§0) |
| `rtdb-multi` depends on `server`, `pgwire` and `flight-sql` | **Confirmed, and also on `node`, `auth` and `adapter`** | 6 band inversions, 26 production references. `process.rs`, `databases.rs`, `zone_peers.rs` and `main.rs` use `server`; `agent.rs`, `control.rs` and `cell/lifecycle.rs` drive a `rtdb_node::Node`; `front.rs` takes three startup-parameter constants from `pgwire`; `handoff.rs` and `lifecycle_api.rs` use `flight-sql`, `adapter` and `auth::Principal` |
| `rtdb-auth → rtdb-node` | **Confirmed** | 4 production references: `DatabaseAccess`, `SessionIdentity`, `serving`, `Clock`. Puts `auth` at depth 13 with 455k pulled lines; `pgwire` and `flight-sql` depend on `auth` and so sit above `node` |
| `rtdb-storage → rtdb-reclaim` (ledger verbs in the object-store crate) | **Confirmed** | 30 production references, all from `storage::reclaim` (3.6k production lines: ledger, deletion, erase, image, roots) and `cow_pages`. The same module is the only user of `rtdb-crypt` in `storage`. The backends `s3`, `gcs` and `azure` use only `storage::reclaim::names` |
| `rtdb-crypt → rtdb-reclaim` | **Confirmed** | 2 production references: `key_table.rs` (573 lines, a dead module) and `service.rs` (`CondemnedKey`, `ErasureProfile`) |
| `rtdb-java-date → rtdb-storage` for `IoRegion` only | **Confirmed** | 1 reference. It is on the critical path: `expr → java-date → storage` makes `expr` depth 6, where it would be 4 |
| `rtdb-tx → query, sql, spatial` | **Edges confirmed; not a §13 inversion** | `writer` may depend on `fold`. `tx → query` has 132 production references and `tx → sql` 41: admission compiles and runs SQL inside the writer. `tx → spatial` is 2 references (`path_geometry_encoding`, `require_path_ready`) and adds a level of depth. The problem is scope (fix 11), not direction |
| `rtdb-db → rtdb-query` for `branch_*` | **Edge confirmed, reason refuted** | No `branch_*` remains. The 12 production references are `prefetch`, `ReadKey`, `ReadSet`, `erased_pages_of`, `entities_ever`, `visit_full_trie_events`. Not an inversion (writer → fold) |
| `rtdb-db → rtdb-replication` | **Edge confirmed; not an inversion, but thin** | 2 production references (`flush`, `project_scoped_receipt`); both are writer. Cutting it takes `db` from depth 11 to 10 |
| `rtdb-replication → query, plan` | **Confirmed; not an inversion** | `query`: 2 references (`prefetch`, `visit_full_trie_events`). `plan`: 14, all execution observers and timers that belong in `metrics` |
| `rtdb-node` is a god crate pulling every cloud and storage backend, Kafka, search, vector and spatial | **Partly confirmed** | 28 internal dependencies, the most in the workspace. `azure`, `gcs`, `s3`, `kafka`, `pg-source` and `db` are optional (gated, 4.3k lines behind `multi`); `search` is on by default; `vector`, `spatial`, `query`, `sql`, `xtql`, `tx`, `replication`, `maintenance`, `store` are unconditional. Default build: 27 crates, 395k lines |
| `rtdb-types` is a junk drawer | **Confirmed** | 58 top-level modules, 14.2k production lines. Twelve modules have 13 to 45 consumers (`error`, `id`, `timestamp`, `value`, `time`, `logical`, `ordered`, `memory`, `kernel`, `position`, `calendar`, `list_value`); fourteen are Java or Clojure compatibility; `owned_world`, `owned_schema`, `owned_changes` (1.8k lines) have three consumers each; `readset`, `java_hash_map`, `tzdb`, `instant_text`, `interval_step` and `db_log` have none outside `types` |
| `rtdb-storage` and `rtdb-store` are two separate store crates | **Confirmed, but `rtdb-store` is not a store** | `rtdb-store` is 737 production lines over `storage`, `crypt` and `format`: writer objects, database keys, token keys, and a dead writer GC and `replica_binding`. Its live parts belong to writer and keys (fix 10) |
| `rtdb-flight-sql → rtdb-db` and the Logkeeper adapter only for `dst` | **Confirmed** | `flight-sql` never names `rtdb_db`: the edge exists to switch on `rtdb-db/dst`. `rtdb-logkeeper` (2 references) and `rtdb-maintenance` (1) are referenced only under `dst`; `src/dst.rs` is 681 lines of test fixture in the production crate |
| Crate and module names still use words §12 bans (the authority-record crate, the Logkeeper adapter's old name, two `types` trace modules) | **Refuted at this commit** | No crate or module name contains a word `dev/lint-vocabulary.sh` rejects; the adapter is `rtdb-logkeeper`, and the `types` modules were renamed in `de1bc25b1f`. Stale paths remain outside `rust/`: `verification/` and `bindings/` name 8 crate directories that no longer exist (166 references: the adapter's old directory 118, the authority-record crate's 24, `keystore-file` 15), mostly in evidence records |

---

## 3. Inverted edges against IDEAL §13

### 3.1 The mapping

§13 orders `log, store, keys, fold, writer, erasure, cell, edge`, each depending only on those above it.
Three bands §13 does not name were added so that every crate has a place: `base` above `log` (primitives with no RTDB concept), `serve` below `edge` (the client protocols and the session layer that assemble the modules), and `process` and `test` at the bottom.
The `.n` suffix orders crates within a band.
This is the whole-crate mapping that `ideal.py` measures; §7 refines it to module level for the crates that must split.

| Band | Production lines | Crates |
|---|---|---|
| base | 35,166 | `affinity.0`, `text.0`, `types.0`, `columnar.1`, `identity.1`, `java-date.1`, `lineage.1`, `temporal.1`, `tls.1`, `metrics.2` |
| log | 27,991 | `logkeeper.0`, `kafka.1` |
| store | 31,217 | `directory.0`, `storage.1`, `azure.2`, `gcs.2`, `s3.2`, `store.2` |
| keys | 3,759 | `crypt.0` |
| fold | 242,767 | `fold.0`, `trie.0`, `format.1`, `index.2`, `plan.2`, `xtql.3`, `expr.4`, `sql.4`, `query.5`, `search.6`, `spatial.6`, `vector.6` |
| writer | 71,029 | `maintenance.0`, `tx.1`, `replication.2`, `db.3` |
| erasure | 4,661 | `reclaim.0` |
| cell | 8,386 | `multi.0` |
| edge | 0 | (lived inside `rtdb-multi` when measured; now `rtdb-edge`) |
| serve | 62,460 | `adapter.0`, `auth.0`, `pg-codec.0`, `pg-source.0`, `node.1`, `flight-sql.2`, `pgwire.2` |
| process | 10,654 | `server.0`, `config.1`, `ffi.1`, `filesystem-observer.1`, `identity-issuer.1` |
| test | 6,708 | `conformance`, `e2e`, `simulation` |

`rtdb-identity` sits in `base` because the log authenticates keepers with node certificates (`logkeeper → identity`: `NodeIdentity`, `Trust`).
`rtdb-affinity` sits in `base` because both the store's peer cache and the cell rank with it.
`rtdb-kafka` sits in `log` for its Kafka log backend; its Connect ingestion was 70% of the crate and now sits in `serve` as `rtdb-kafka-connect` (fix 8).

### 3.2 Band inversions

32 normal edges point to a band below their own: 27 with production references, 4 only under a feature, 1 with none.

| Edge | Bands | Prod refs | What is used | Fix |
|---|---|---|---|---|
| `multi → server` | cell → process | 12 | `config`, `ServerDriver`, `ServerHandle`, `PlacedOptions`, `peer_cache`, `tls` | 2 |
| `multi → node` | cell → serve | 5 | `Node`, `MultiServing`, `ApplicationPlacement`, `NOT_HELD`, `WORKER_STACK_BYTES` | 2 |
| `multi → pgwire` | cell → serve | 3 | three startup-parameter constants | 2 |
| `multi → adapter` | cell → serve | 3 | `proto`, `LifecycleBackend`, `Outcome` | 2 |
| `multi → flight-sql` | cell → serve | 2 | `AdapterHandoffHook`, `HandedOff`, `AdapterLifecycleRoute` | 2 |
| `multi → auth` | cell → serve | 1 | `Principal` | 2 |
| `storage → reclaim` | store → erasure | 30 | ledger and edge vocabulary in `storage::reclaim` and `cow_pages` | 3 |
| `crypt → reclaim` | keys → erasure | 2 | `CondemnedKey`, `ErasureProfile`; the dead `key_table` | 3 |
| `fold → reclaim` | fold → erasure | 0 | nothing | 1 |
| `storage → crypt` | store → keys | 1 | `KeyService`, `condemned_generation` in `storage::reclaim::deletion` | 3 |
| `store → crypt` | store → keys | 4 | key service, destruction grants | 10 |
| `storage → format` | store → fold | 45 | `keys`, `envelope`, `log`, `db_log` and the fold's `page_layout`, `page_directory`, `search_manifest`, `cow_tree`, `ipc`, `term_directory`, `entity_history` | 10, 12 |
| `s3`, `gcs`, `azure → format` | store → fold | 2 each | `generated`, `keys` (object-key naming) | 10 |
| `store → format` | store → fold | 2 | `db_log` | 10 |
| `search → maintenance` | fold → writer | 17 | `ArtefactDefinition`, `ArtefactBuilder`, `ArtefactJob`, `ArtefactSource`, `input` | 6 |
| `spatial → maintenance` | fold → writer | 3 | the same artefact lane contract | 6 |
| `vector → maintenance` | fold → writer | 2 | the same artefact lane contract | 6 |
| `java-date → storage` | base → store | 1 | `IoRegion` | 4 |
| `metrics → maintenance` | base → writer | 1 | `CollectionObserver`, `gc`, `storage_requests` | 7 |
| `metrics → plan` | base → fold | 5 (+8 gated) | `CatalogMetric*`, `Tracer`, `TraceValue` | 7 |
| `metrics → storage` | base → store | 1 | `cache`, `disk_cache` | 7 |
| `metrics → kafka`, `metrics → kafka-connect`, `metrics → pg-source` | base → log, serve | gated | the Kafka warning observer and the Kafka Connect and Postgres source observers | 7 |
| `kafka → tx`, `kafka → replication` | log → writer | gated (`connect-ingest`) | Connect ingestion writing transactions | 8 |
| `kafka → expr` | log → fold | 1 | `JavaFullMatcher` for the environment config provider's allowlist, which the log's own clients use too | 12 |
| `kafka → fold` | log → fold | 1 | `fold::kafka` | 12 |
| `kafka → format` | log → fold | 6 | `envelope`, `data`, `log`, `keys`, `ipc` | 12 |
| `kafka → crypt` | log → keys | 1 | sealed records | 12 |
| `kafka → storage` | log → store | 28 | `object_store`, `log`, `reclaim`, `sealing` | 12 |

### 3.3 Within a band

`auth → node` (serve): 4 production references; authentication depends on the session layer it should sit under (fix 5).

### 3.4 Edges the suspicions named that §13 allows

`tx → query`, `tx → sql`, `tx → spatial`, `db → query`, `db → replication`, `replication → query` and `replication → plan` all point from `writer` to `fold` or within `writer`.
They are not inversions; §2 and fix 11 cover why some of them are still wrong.

---

## 4. Ranked boundary fixes

Ranked by structural effect per unit of risk.
*Free* deletes something no code references.
*Equivalence* moves or splits code without changing behaviour, and lands as a `tidy:` or `refactor:` commit.
*Design* needs a decision before it can be written.
Each names the §13 module it moves code into.

| # | Fix | §13 target | Class | Edges removed | Effect (graph only, §5) |
|---|---|---|---|---|---|
| 1 | Delete the 5 unused normal edges (`fold → reclaim`, `pgwire → expr`, `replication → store`, `e2e → lineage`, `flight-sql → db` replaced by a `rtdb-db?/dst` feature forward), move the 3 test-only edges (`server → maintenance`, `server → query`, `pg-source → index`) to `[dev-dependencies]`, drop the unused dev edge `multi → plan`, and delete the dead modules and orphan files of §6.9 | none (hygiene) | Free | 9 | Depth unchanged; `fold → reclaim` is the one inversion it clears |
| 2 | **Landed.** `rtdb-multi` split into `rtdb-cell` (`cell`'s lifecycle, `admin`, `databases`, `peer`, `zone_peers`, `format_gate`), `rtdb-edge` (`front`, `ingress`, `relay`) and `rtdb-multi` as the process crate (`process`, `worker`, `agent`, `control`, `handoff`, `lifecycle_api`, `main.rs`); the three startup-parameter constants live in `rtdb-pg-codec` | cell, edge, process | Equivalence | 6 | The cell has no remaining inversion: `NOT_HELD` moved to `rtdb-types` |
| 3 | Move `storage::reclaim` (3.6k lines, all but `names`) into `rtdb-reclaim`; keep `reclaim::names` in the store. Delete `crypt::key_table` (dead) and take `CondemnedKey` and `ErasureProfile` from `rtdb-reclaim` into `rtdb-crypt`'s caller or into `keys` | erasure (store keeps names) | Equivalence | 3 | Clears every store → erasure and keys → erasure edge; `crypt` depth 2 → 1 |
| 4 | Move `IoRegion` (`storage::io_region`, 437 lines, 14 consumers) into a base crate (`rtdb-types` or a new I/O primitive crate) | base | Equivalence | 1 | `java-date` depth 5 → 1 and pulls 17k lines instead of 82k; `expr` drops two levels off the critical path |
| 5 | Move `SessionIdentity`, `DatabaseAccess` and the `serving` types `auth` uses down into `rtdb-auth` (or a session-types module `node` and `auth` both read), and take `TransactionAuthorization` the same way, so `node` depends on `auth` | serve (auth under node); edge admission per IDEAL §9 later | Equivalence | 2 | `auth` depth 13 → 3, closure 38 → 4, pulled lines 455k → 29k; `pgwire` and `flight-sql` stop sitting on `node` through `auth` |
| 6 | **Landed.** The artefact lane contract (`ArtefactDefinition`, `ArtefactBuilder`, `ArtefactJob`, `ArtefactSource`, `ArtefactKind`, `ArtefactDatabase`, `ArtefactPublisher`, `SnapshotSource`, the job planning functions and the table-history source) is `rtdb_index::artefact` and `rtdb_index::table_history`; the object input reads are `rtdb_index::input` (fix 12); the job driver stays in `rtdb-maintenance` | fold | Equivalence | 3 | Clears every fold → writer edge |
| 7 | **Landed.** `rtdb-metrics` is a base registry; the observation vocabulary it records is `rtdb-observe`, which `plan`, `replication` and the other observers read. The Kafka warning, Kafka Connect source, Postgres source, collector and cache meters are providers that `rtdb-kafka`, `rtdb-kafka-connect`, `rtdb-pg-source`, `rtdb-maintenance` and `rtdb-storage` publish against the registry | base | Equivalence | 5 | `metrics` depth 12 → 2, closure 27 → 2; dissolves the dev-dependency cycle |
| 8 | Split `rtdb-kafka`: `connect` (18.3k production lines, 70% of the crate) becomes `rtdb-kafka-connect` beside `rtdb-pg-source`; the log backend (`barrier`, `client`, `driver`, `sealed`, `tail`, `trim`, `topic_config`, `log_configuration`, `erasure`) stays, and so does the client stack Connect reads through it (`config` and its providers, `tls`, OAuth and the HTTP transport `http_client`), because the log's own clients use it. Landed | log (backend), serve (ingestion) | Equivalence | 2 (`tx`, `replication`) | `kafka` depth 10 → 5, closure 23 → 14; `expr` and `java-date` stay for the config providers |
| 9 | Break up `rtdb-types`: keep the twelve high-fan-in modules and the small value helpers; move the fourteen Java and Clojure compatibility modules (`jvm_number`, `java_text`, `java_hash_map`, `java_map`, `java_case`, `java_date`, `clojure_index`, `legacy_zone`, `zone`, `tzdb`, `calendar`, `sql_time`, `duration_text`, `instant_text`) into `rtdb-java-date` as a compatibility crate; move `owned_world`, `owned_schema`, `owned_changes`, `fixed_range` to the fold, `placed_attempt` and `assertion` to the writer, the `*_trace` modules to `rtdb-metrics`, `directory_io` to `rtdb-directory`; delete `db_log` (dead) | base, fold, writer | Equivalence | 0 (depth) | Shrinks the 47-dependent hub; every consumer stops recompiling for compatibility code it does not use |
| 10 | Dissolve `rtdb-store` and cut `format` along the store line: object-key naming (`format::keys`, `generated`) and `db_log` names move into the store; `store::objects` moves to the writer, `store::keys` and `token_keys` to `rtdb-crypt`; `store::gc`, `store::replica_binding` and `storage::replay_replicas` are already dead (fix 1); `storage::sealing` (`EncryptingStore`, 5.9k lines) moves out of the store into keys | store, keys, writer, erasure | Design, decided in [crate-graph-fixes-10-12.md](crate-graph-fixes-10-12.md#fix-10-what-the-store-may-know-of-keys): the store keeps the key home as a place and the KMS port, and knows nothing else of keys | 5 | Clears store → keys and store → fold except for `storage`'s page modules (fix 12) |
| 11 | Decide where admission compiles SQL. Today `tx` (writer) calls `sql::prepare_*` and runs `query` to admit DML (173 production references); §13 puts `admit` in the pure fold. Either compile before submit and hand the writer a plan, or move admission into the fold and let the writer call it. Also move `tx → spatial`'s geometry readiness check into the fold | fold (admit), writer | Design, decided in [crate-graph-fixes-10-12.md](crate-graph-fixes-10-12.md#fix-11-where-admission-compiles-sql): resolution moves to `rtdb-resolve`, which the writer calls through a `Resolve` port it declares | 1 now, 2 later | `tx` depth 9 → 7; the writer's closure loses the SQL front end once admission moves |
| 12 | Decide what the store knows of pages. `storage` holds the page cache (`disk_cache`, `cow_pages`, `read_tiers`, `pack`, `publication_batch`), which reads the fold's `page_layout`, `page_directory`, `search_manifest` and `term_directory`; `storage::log` (3.5k) is the standalone log. Move the page-level modules to the fold and `storage::log` to the log band, or accept a `store → fold` codec edge and say so in §13. The Kafka backend's `format`, `crypt` and `storage` edges are the same question for `log` | store, fold, log | Design, decided in [crate-graph-fixes-10-12.md](crate-graph-fixes-10-12.md#fix-12-what-the-store-knows-of-pages): the page modules move to the fold, `storage::log` to the log band once its policy has left, and the store is a leaf | up to 8 | Decides whether §13's store can be a leaf |

Also worth doing, below the top twelve:
- **Landed.** `rtdb-ordered-index` is a fold-band plug-in above `rtdb-query`, alongside search, vector and spatial.
  Its scan and catalog APIs come from query, which already depends on `rtdb-index` for snapshots and reads.
  Node registers the accelerator and inventory ports and supplies the captured partition, catalog view and fallback clock to each maintenance cycle.
  The plug-in uses the injected storage and memory capabilities, and joins its existing parallel page decodes within the read.
- Move `node::backends`, `kafka_connect` and `postgres` (backend wiring) to the process crate.
- Move `flight-sql::dst` (681 lines), `logkeeper::testing` (1.3k lines), `identity::fake` (`test-util`) and `db::test_support` (`test-util`) into test-support crates.
- Bring `rtdb-db`'s non-Multi parts into the writer, and consider whether a second writer path behind the `multi` feature should remain (§7).

---

## 5. Simulation (graph only; nothing built)

`whatif.py` deletes edges from the graph and recomputes depth, closure and pulled production lines.
`hygiene` is fix 1; `moves` is fixes 1 to 10 plus the `tx → spatial` and `db → replication` cuts.

| Crate | Depth today → hygiene → moves | Closure (crates) | Pulled production lines |
|---|---|---|---|
| `rtdb-logkeeper` | 2 → 2 → 2 | 2 → 2 → 2 | 18k → 18k → 18k |
| `rtdb-storage` | 4 → 4 → 4 | 7 → 7 → 5 | 79k → 79k → 71k |
| `rtdb-crypt` | 2 → 2 → 1 | 2 → 2 → 1 | 23k → 23k → 18k |
| `rtdb-java-date` | 5 → 5 → 1 | 8 → 8 → 1 | 82k → 82k → 17k |
| `rtdb-metrics` | 12 → 12 → 2 | 27 → 26 → 2 | 380k → 379k → 23k |
| `rtdb-kafka` | 11 → 11 → 5 | 24 → 23 → 9 | 372k → 371k → 107k |
| `rtdb-query` | 7 → 7 → 6 | 17 → 17 → 15 | 282k → 282k → 273k |
| `rtdb-tx` | 9 → 9 → 7 | 20 → 20 → 17 | 331k → 331k → 318k |
| `rtdb-db` | 11 → 11 → 9 | 29 → 29 → 26 | 379k → 379k → 361k |
| `rtdb-auth` | 13 → 13 → 3 | 38 → 38 → 4 | 455k → 455k → 29k |
| `rtdb-node` | 12 → 12 → 10 | 37 → 37 → 36 | 453k → 453k → 449k |
| `rtdb-multi` | 16 → 16 → 10 | 44 → 44 → 27 | 493k → 493k → 369k |
| `rtdb-server` | 15 → 15 → 12 | 43 → 43 → 43 | 485k → 485k → 485k |
| Max depth | 17 → 17 → 13 | | |

After the moves the critical path is `filesystem-observer → server → flight-sql → node → db → search → vector → query → index → storage → format → trie → columnar → types`.
What keeps it long is the fold's own chain (`search → vector → query → index`) and `storage → format`, which fix 12 decides.
`rtdb-query`, `rtdb-tx` and `rtdb-node` barely shrink: their weight is the query engine itself, which the moves do not touch.

---

## 6. Data tables

### 6.1 Every crate

`d` is depth with every normal edge, `dD` with default features only; `T`/`TD` the transitive dependency count; `R` the transitive dependents; `pull` and `pullD` the production lines of the crate and its closure; `ext` the distinct external crates named by the crate or its closure.

| Crate | d | dD | out | in | T | TD | R | prod lines | pull | pullD | ext |
|---|---|---|---|---|---|---|---|---|---|---|---|
| e2e | 17 | 16 | 14 | 0 | 45 | 40 | 0 | 919 | 495k | 461k | 122 |
| config | 16 | 15 | 11 | 0 | 44 | 35 | 0 | 1,465 | 487k | 434k | 121 |
| conformance | 16 | 15 | 20 | 0 | 44 | 35 | 0 | 5,229 | 491k | 438k | 122 |
| ffi | 16 | 15 | 12 | 0 | 44 | 35 | 0 | 2,854 | 489k | 435k | 121 |
| filesystem-observer | 16 | 15 | 6 | 0 | 44 | 35 | 0 | 736 | 487k | 433k | 122 |
| multi | 16 | 15 | 15 | 1 | 44 | 39 | 1 | 8,386 | 494k | 460k | 121 |
| server | 15 | 14 | 27 | 6 | 43 | 34 | 6 | 5,551 | 486k | 432k | 121 |
| flight-sql | 14 | 13 | 17 | 3 | 40 | 29 | 7 | 15,454 | 475k | 412k | 118 |
| pgwire | 14 | 13 | 11 | 3 | 39 | 30 | 7 | 3,593 | 460k | 405k | 111 |
| auth | 13 | 12 | 5 | 7 | 38 | 28 | 9 | 2,022 | 457k | 397k | 111 |
| metrics | 12 | 7 | 7 | 2 | 27 | 14 | 7 | 2,035 | 381k | 113k | 88 |
| node | 12 | 11 | 28 | 8 | 37 | 27 | 10 | 32,537 | 455k | 395k | 109 |
| db | 11 | 11 | 18 | 5 | 29 | 29 | 11 | 15,439 | 379k | 379k | 82 |
| kafka | 11 | 11 | 11 | 4 | 24 | 24 | 12 | 25,857 | 372k | 372k | 85 |
| pg-source | 11 | 11 | 8 | 4 | 24 | 24 | 12 | 2,546 | 349k | 349k | 69 |
| adapter | 10 | 10 | 4 | 2 | 21 | 21 | 8 | 2,485 | 334k | 334k | 68 |
| replication | 10 | 10 | 13 | 6 | 22 | 22 | 15 | 9,760 | 342k | 342k | 66 |
| search | 9 | 9 | 12 | 2 | 20 | 20 | 12 | 13,515 | 303k | 303k | 65 |
| tx | 9 | 9 | 12 | 13 | 20 | 20 | 17 | 41,454 | 332k | 332k | 66 |
| spatial | 8 | 8 | 9 | 2 | 19 | 19 | 18 | 3,362 | 290k | 290k | 65 |
| vector | 8 | 8 | 9 | 2 | 19 | 19 | 13 | 2,567 | 289k | 289k | 65 |
| pg-codec | 7 | 7 | 4 | 3 | 12 | 12 | 13 | 4,420 | 193k | 193k | 57 |
| query | 7 | 7 | 11 | 12 | 17 | 17 | 21 | 53,170 | 282k | 282k | 65 |
| expr | 6 | 6 | 6 | 12 | 11 | 11 | 23 | 101,221 | 189k | 189k | 57 |
| maintenance | 6 | 6 | 7 | 9 | 11 | 11 | 21 | 4,567 | 105k | 105k | 54 |
| azure | 5 | 5 | 3 | 3 | 8 | 8 | 11 | 2,719 | 82k | 82k | 57 |
| gcs | 5 | 5 | 3 | 2 | 8 | 8 | 11 | 302 | 79k | 79k | 52 |
| index | 5 | 5 | 7 | 14 | 10 | 10 | 23 | 16,365 | 100k | 100k | 54 |
| java-date | 5 | 5 | 2 | 3 | 8 | 8 | 24 | 2,409 | 82k | 82k | 49 |
| s3 | 5 | 5 | 3 | 3 | 8 | 8 | 11 | 2,632 | 82k | 82k | 53 |
| store | 5 | 5 | 4 | 3 | 8 | 8 | 16 | 737 | 80k | 80k | 49 |
| sql | 4 | 4 | 3 | 10 | 5 | 5 | 22 | 16,156 | 46k | 46k | 27 |
| storage | 4 | 4 | 6 | 23 | 7 | 7 | 31 | 23,323 | 79k | 79k | 49 |
| format | 3 | 3 | 3 | 26 | 3 | 3 | 32 | 22,972 | 47k | 47k | 32 |
| simulation | 3 | 1 | 2 | 0 | 3 | 1 | 0 | 560 | 19k | 15k | 40 |
| xtql | 3 | 3 | 3 | 3 | 4 | 4 | 23 | 3,171 | 30k | 30k | 26 |
| crypt | 2 | 2 | 2 | 11 | 2 | 2 | 32 | 3,759 | 23k | 23k | 29 |
| fold | 2 | 2 | 2 | 5 | 2 | 2 | 24 | 2,560 | 21k | 21k | 21 |
| identity-issuer | 2 | 2 | 1 | 0 | 2 | 2 | 0 | 104 | 16k | 16k | 36 |
| logkeeper | 2 | 2 | 1 | 6 | 2 | 2 | 13 | 2,134 | 18k | 18k | 40 |
| plan | 2 | 2 | 3 | 18 | 3 | 3 | 26 | 5,334 | 27k | 27k | 26 |
| tls | 2 | 2 | 2 | 2 | 2 | 2 | 13 | 4,215 | 25k | 25k | 26 |
| trie | 2 | 2 | 2 | 8 | 2 | 2 | 33 | 2,797 | 24k | 24k | 22 |
| columnar | 1 | 1 | 1 | 30 | 1 | 1 | 38 | 6,885 | 21k | 21k | 22 |
| directory | 1 | 1 | 1 | 3 | 1 | 1 | 12 | 1,504 | 16k | 16k | 26 |
| identity | 1 | 1 | 1 | 6 | 1 | 1 | 15 | 2,043 | 16k | 16k | 36 |
| lineage | 1 | 1 | 1 | 3 | 1 | 1 | 12 | 50 | 14k | 14k | 21 |
| reclaim | 1 | 1 | 1 | 4 | 1 | 1 | 34 | 4,661 | 19k | 19k | 21 |
| temporal | 1 | 1 | 1 | 9 | 1 | 1 | 24 | 2,022 | 16k | 16k | 21 |
| affinity | 0 | 0 | 0 | 2 | 0 | 0 | 32 | 631 | 0.6k | 0.6k | 1 |
| text | 0 | 0 | 0 | 5 | 0 | 0 | 27 | 714 | 0.7k | 0.7k | 4 |
| types | 0 | 0 | 0 | 47 | 0 | 0 | 49 | 14,162 | 14k | 14k | 21 |

`expr`'s 101k includes the 85k-line generated `java_unicode_data.rs`; its hand-written production code is 16k lines.

### 6.2 Declared-but-unused and misdeclared edges

Unused (no reference anywhere in the dependent's source): `e2e → lineage`, `flight-sql → db` (optional; kept only to forward `rtdb-db/dst`), `fold → reclaim`, `pgwire → expr`, `replication → store`.

Referenced only from test code (belong in `[dev-dependencies]`): `pg-source → index` (from the `#[cfg(all(test, feature = "replication-ingest"))]` `integration` module), `server → maintenance` (`tests/health.rs`), `server → query` (`tests/spill_limit.rs`).

Referenced only behind a feature but not `optional` (compiled into every build): `node → logkeeper` (`multi`), `pg-source → expr` (`replication-ingest`), `server → expr` (`multi`).
The other 30 feature-only edges are optional and switched on by their feature, as they should be.

Thin production edges (1 to 3 references) that drive depth: `adapter → tx` (3; cutting it takes `adapter` from 10 to 3), `filesystem-observer → server` (1, `config`; 16 → 5), `config → server` (2), `ffi → server` (2), `gcs`/`s3 → storage`, `java-date → storage` (1), `lineage → types` (1), `trie → columnar` (1, `IidView`), `pgwire → auth` (2), `tx → spatial` (2), `db → replication` (2), `identity-issuer → identity` (1).
The full list is `usage.txt` (`THIN`) and `global.txt` (`DEPTH-DRIVING`).

### 6.3 Hub crates and hub modules

| Hub crate | Consumers | Top-level modules | Used from outside | `pub mod`s no other crate uses |
|---|---|---|---|---|
| `types` | 47 | 58 | 52 | `java_hash_map`, `readset` |
| `columnar` | 31 | 16 | 16 | none |
| `format` | 28 | 33 | 27 | `trie_retirement` |
| `storage` | 25 | 25 | 18 | `attestation`, `pack`, `release` |
| `plan` | 18 | 29 | 21 | none |
| `index` | 16 | 18 | 13 | none |
| `tx` | 13 | 16 | 14 | none |
| `query` | 13 | 61 | 24 | none |
| `crypt` | 11 | 16 | 8 | `key_state`, `receiver_clock` |
| `maintenance` | 11 | 14 | 11 | `edges`, `input`, `rewrite` |

Hub modules (distinct production consumers):

| Module | Consumers | Lines | Note |
|---|---|---|---|
| `types::error` | 45 | 341 | right place |
| `types::id` | 33 | 985 | right place; carries table-name constants for hosted relations (`HOSTED_ROOT_RECEIPTS_TABLE`, `OWNED_*_RELATION`) that belong to the fold |
| `types::timestamp` | 30 | 7 | right place |
| `columnar::memory` | 29 | 785 | the memory budget; a base primitive inside the Arrow crate |
| `types::value`, `types::time`, `types::logical` | 25, 25, 24 | 267–340 | right place |
| `types::memory` | 22 | 316 | a second memory-budget module beside `columnar::memory` |
| `types::kernel` | 22 | 379 | fold vocabulary in base |
| `storage::object_store` | 21 | 1,783 | the store's port |
| `types::rtdb_v1` | 16 | 546 | wire records for the writer and serve bands |
| `format::keys` | 16 | 585 | object-key naming, the store half of `format` |
| `format::ipc` | 14 | 7,111 | the largest hub module |
| `storage::io_region` | 14 | 437 | a base primitive (fix 4) |
| `index::fold_meta`, `index::catalog` | 14, 13 | 3,846, 2,886 | the fold's catalog |
| `storage::sealing` | 11 | 5,940 | encryption over the store (fix 10) |
| `storage::reclaim` | 10 | 3,575 | erasure inside the store (fix 3) |

### 6.4 Largest modules

| Module | Production lines | Test lines | Share of its crate |
|---|---|---|---|
| `expr::string` | 87,298 (85k generated) | 725 | 86% |
| `kafka::connect` | 18,299 | 11,790 | 70% |
| `query::columnar` | 15,907 | 8,708 | 29% |
| `tx::resolver` | 14,588 | 3,824 | 35% |
| `tx::transact` | 12,839 | 750 | 30% |
| `node::ordered_index` | 9,092 | 2,176 | 27% |
| `node::node` | 8,866 | 589 | 27% |
| `flight-sql::v1` | 8,688 | 1,989 | 56% |
| `db::multi` | 8,201 | 9,669 | 53% |
| `sql::parser` | 7,525 | 13,268 | 46% |
| `format::ipc` | 7,111 | 2,248 | 30% |
| `node::serving` | 6,043 | 1,579 | 18% |
| `storage::sealing` | 5,940 | 2,056 | 25% |

### 6.5 Public surface

Free items (fn, struct, enum, trait, type, const, static, union) in production library code: 16,641, of which 4,011 are `pub` (24%), and 2,735 of those (68%) are named by another workspace crate.

| Crate | Free items | `pub` | Named outside | `pub` no other crate names |
|---|---|---|---|---|
| `multi` | 279 | 172 (61%) | 22 (12%) | 150 |
| `node` | 875 | 245 (28%) | 119 (48%) | 126 |
| `storage` | 721 | 231 (32%) | 149 (64%) | 82 |
| `format` | 1,083 | 356 (32%) | 281 (78%) | 75 |
| `index` | 575 | 299 (52%) | 225 (75%) | 74 |
| `reclaim` | 203 | 155 (76%) | 95 (61%) | 60 |
| `tx` | 1,416 | 280 (19%) | 221 (78%) | 59 |
| `types` | 596 | 347 (58%) | 290 (83%) | 57 |
| `server` | 279 | 76 (27%) | 25 (32%) | 51 |
| `crypt` | 176 | 78 (44%) | 42 (53%) | 36 |
| `search` | 486 | 58 (11%) | 27 (46%) | 31 |
| `query` | 1,773 | 187 (10%) | 160 (85%) | 27 |

`ffi` (68), `conformance` (41), `e2e` (19), `simulation` (16) and `config` (11) are excluded from the judgement: their `pub` items are consumed outside Rust or by tests.

### 6.6 Test helpers in production code

| Where | What | Lines |
|---|---|---|
| `logkeeper::testing` | behind `testing`, `pub mod` | 1,279 |
| `flight-sql::dst` | behind `dst`; `flight-sql` takes `db`, `logkeeper` and `maintenance` edges for it | 681 (783 with other `dst`/`testing` gates) |
| `identity::fake` | `FakeAuthority` and `FakePort` behind `test-util` | 160 |
| `db::test_support::LogCell` | behind `test-util` | 236 lines |
| `db::test_support::Cell` | behind `test-util` | 220 lines |
| `node::multi_serving::cell::TestCell` | behind `multi` and `testing` | 21 |
| `types::TestLineageSecret`, `for_tests` constructors | behind `test-key` | 21 |
| `simulation` | behind `dst` | 187 |
| `index` | behind `test-support` | 11 |

Feature-gated production lines by feature: `multi` 9,932 (`node` 4,318, `flight-sql` 4,299, `server` 1,315), `arrow` 4,714 (`types`), `versioning` 3,196 (`s3`), `remote` 2,125 (`storage`), `testing` 1,402, `dst` 900, `connect-ingest` 814, `s3` 631, `replication-ingest` 520, `aws` 502.

### 6.7 Oversized files and types

Largest files (production lines): `expr/src/string/java_unicode_data.rs` 85,295 (generated); `query/src/columnar.rs` 6,590; `tx/src/resolver.rs` 5,306; `node/src/node.rs` 4,849; `query/src/scan.rs` 4,292; `format/src/ipc.rs` 3,557; `tx/src/source.rs` 3,372; `query/src/aggregate.rs` 2,677; `query/src/columnar/functions.rs` 2,548; `index/src/live.rs` 2,366; `reclaim/src/erase.rs` 2,121; `tx/src/hosted_control.rs` 2,008.

Largest types (lines across all their impl blocks):

| Type | Impl lines | Fns | Impl blocks |
|---|---|---|---|
| `tx::OpenTransaction` | 7,395 | 149 | 14 |
| `flight-sql::Service` | 5,228 | 152 | 27 |
| `node::OwnedReadSession` | 3,548 | 182 | 10 |
| `db::MultiDatabase` | 3,495 | 171 | 28 |
| `replication::ReplicationDriver` | 2,688 | 67 | 7 |
| `sql::Context` | 2,516 | 92 | 8 |
| `sql::ParserSession` | 2,121 | 133 | 13 |
| `index::FoldMeta` | 2,090 | 169 | 17 |
| `db::DomainStorage` | 1,655 | 87 | 6 |
| `query::ColumnBatch` | 1,500 | 63 | 4 |
| `node::NativeSession` | 1,369 | 55 | 7 |
| `query::PartitionScan` | 1,100 | 25 | 4 |
| `multi::CellLifecycle` | 1,068 | 68 | 3 |
| `node::Node` | 1,017 | 65 | 1 |

`CellLifecycle` is now the act only: its decisions (where a head leaves an act, wake and its refusals, reseal, park, the unbound timer, drop and move `End`s, a pool move's adopt, a declared loss) are pure functions in `rtdb_cell::decide`, which also holds `Outcome`, `LossEvidence`, the window checks and the refusal codes.
Re-mounting the lifecycle's proof obligations on them is `PROOF-TASKS.md` P7.

`OpenTransaction`, `MultiDatabase` and `OwnedReadSession` are each a writer, a database or a session spread over more than a dozen files by `impl` blocks: the module boundary is the type, not the file.

### 6.8 Erasure, by crate

Lines in erasure-named files (`*eras*`, `*erase*`, `*reclaim*`, `*footprint*`, inline tests included): `storage` 6,694, `reclaim` 5,760, `db` 2,632 (`domain::erasure`, `domain::erase_ledger`, `multi::adapter_erase`, `multi::reclaim`), `tx` 1,226 (`resolver::footprint_grant*`), `index` 880 (`footprint`, `lineage_erasures`), `maintenance` 321 (`erase_mask`), `kafka` 208.
§13 names one `erasure` module: ledger, footprint, patch, puncture, audit.

### 6.9 Dead code

From `tools/crate-graph/tools/deadmods.py` and `tools/crate-graph/tools/deaditems.py` (source heuristics that over-approximate liveness; verify each before deleting).

Dead top-level modules (23, 5,877 lines): `adapter::held` (199), `affinity::router` (507), `crypt::key_table` (573) with `crypt::framed_key` (46), `crypt::receiver_clock` (191), `fold::cover` (61), `format::trie_retirement` (166), `index::row_address` (211), `maintenance::edges` (300), `metrics::logging` (1,064), `node::inspection_render` (461), `node::table_retirement` (79), `pg-source::intake` (126), `pg-source::integration` (453; test-only by cfg), `s3::scoped` (205), `search::hybrid` (188), `search::readiness` (61), `storage::attestation` (35), `storage::release` (163), `store::gc` (279), `store::replica_binding` (179) with `storage::replay_replicas` (297), `types::db_log` (33).

Test-only top-level modules (reachable only from tests): `tx::inspection` (162), `maintenance::rewrite` (89), `conformance::faults` (506), and the seven `simulation` modules.

Orphan files (no `mod` reaches them): `replication/src/catalog_cut.rs` (46), `replication/src/driver/catalog_apply.rs` (88), `replication/src/recovery_promotion.rs` (66), `replication/src/retirement_receipt.rs` (11).

Dead module-level items: 105 (1,237 lines), most in `types` (23), `format` (12), `query` (11), `node` (9) and `tx` (8); 181 more items (2,122 lines) are reachable only from tests.
The lists are `deaditems.txt` in the output directory.

---

## 7. Target mapping for the §13 regroup (Phase 3)

Module-level targets for every crate that must split; a crate not listed moves whole to the band of §3.1.
"→ dead" means fix 1 deletes it.

| §13 module | Takes |
|---|---|
| base | `types` (the twelve vocabulary modules, value helpers), `columnar`, `temporal`, `text`, `affinity`, `lineage`, `identity` (less `fake`), `tls`, `storage::io_region`, `metrics` (registry only); compatibility: `java-date` plus the fourteen `types` Java and Clojure modules |
| log | `logkeeper` (less `testing`), `log` (done: `db::{db_log, signed_time}`, framing record bytes the writer encodes), `storage::log` (less its replica payloads, recovery checkpoints, key retirement and record sealing, fix 12), the Kafka log backend and its client stack (`kafka::{client, config, tls, http_client, driver, tail, topic_config, log_configuration}`; fix 12 sends `sealed` to keys, `erasure` and `trim` to erasure and `barrier`'s read-back to the writer) |
| store | `storage::{object_store, error, cache, disk_cache?, durability, remote, read_lease, peer_cache, read_tiers, segments, pack, publication_batch, local_catalog, write_vectored, remote_version_step}`, `s3`, `gcs`, `azure`, `directory::{registers, store, s3}`, the bucket layout of `format::keys`, the key home as a place and the KMS port (fix 10) |
| keys | `crypt` (less `key_table`, `framed_key`, `receiver_clock` → dead), `storage::sealing` (less its classic erasure modules), `store::{keys, token_keys}`, `format::{page_layout, envelope::seal_header}` (fix 10) |
| fold | `fold` (less `cover` → dead), `trie`, `format` (less the store and keys parts), `index` (less `footprint`, `lineage_erasures`), `plan`, `expr`, `sql`, `xtql`, `query`, `search`, `vector`, `spatial`, `ordered-index` (landed), `types::{owned_world, owned_schema, owned_changes, fixed_range}`, `index::{cow_pages, input}` (landed, fix 12), `query::read_set` (fix 11) |
| writer | `tx`, `replication`, `maintenance` (less the artefact contract and `erase_mask`), `db` (less the erasure and test modules below: `MultiDatabase`, `DomainStorage`, `replay`, `acknowledged`, `head`, `log_entry`, and every `domain` and `multi` module, `multi::reclaim` included), `types::{placed_attempt, assertion}` |
| erasure | `reclaim`, `storage::{reclaim, allocation}` (`reclaim::names` included, fix 10), `db::domain::{erasure, erase_progress, collection, collector}` (with `Reclamation`, `ByReachability` and `Collector`), `db::multi::adapter_erase`, `index::{footprint, lineage_erasures}`, `maintenance::erase_mask`, `tx::resolver::footprint_grant*` |
| cell | `rtdb-cell` (landed: the lifecycle, `admin`, `databases`, `peer`, `zone_peers`, `format_gate`), `directory`'s route, name, member and due records, `due` (landed: the timers a parked database owes, from the writer's `Owing`), `identity-issuer` (as the cell's issuance function) |
| edge | `rtdb-edge` (landed: `front`, `ingress`, `relay`) |
| serve | `node` (less backend wiring), `auth`, `pgwire`, `flight-sql` (less `dst`), `pg-codec` (with the three startup constants, landed), `adapter`, `pg-source`, `kafka-connect` (landed) |
| process | `server`, `config`, `ffi`, `filesystem-observer`, `multi` (landed: `process`, `worker`, `agent`, `control`, `handoff`, `lifecycle_api`, `main`), `node::{backends, kafka_connect, postgres}` |
| test | `conformance`, `e2e`, `simulation`, `flight-sql::dst`, `logkeeper::testing`, `identity::fake`, `db::test_support`, `db::multi::tests` |

Open questions this mapping leaves for Phase 3:
- Whether `rtdb-db` stays one crate (one database's writer, Multi-only today) or dissolves into the writer, log and erasure crates above; and whether the standalone path through `replication` and the Multi path through `db::multi::pipeline` are one writer or two.
- Whether fork and restore are writer acts on one history (as mapped) or cell lifecycle.
- Fixes 10 to 12, which decide whether `store` can be a leaf and whether admission is pure.
- What moving the erasure modules into `rtdb-erasure` still needs, since the writer no longer depends on them and `adapter_erase` runs over the writer's public port (`EraseSite`, `erase_publication`, `committed_since`):
  The erasure passes read `DomainStorage`'s private fields (`store`, `units`, `domain`, `options`, `families`, the witnesses, `masking_marks`) and some twenty `pub(crate)` writer items (`tags`, `lineage`, `disposed`, `unrooted`, `custody_due`, `root_registry`, `retirements`, `multi::roots`, `page_cache`, `head::database_id`), each of which has to become a public accessor first.
  The Multi erasure tests share the in-memory `db::test_support::Cell` fixture through `test-util`.
- Verification and bindings reference crate paths (`db` 554, `tx` 416, `index` 403, `multi` 364, `replication` 233); every move has to update them, and 166 references already name directories that no longer exist.

---

## 8. Method and limits

- Edges come from `cargo metadata --no-deps --offline`; a renamed dependency is matched by its alias.
- A reference is any `alias::` path, `use alias;`, `use alias as`, or `extern crate alias` in code with comments and string contents blanked.
  Macro-generated paths and `#[path]` modules inside inline modules are not seen; neither occurred on an edge reported unused.
- Regions come from `#[cfg]` on `mod` declarations, items and `#![cfg]`; anything under `not(..)` counts as production, `all(test, ..)` as test, and `any(test, feature = "x")` as feature.
- Item-to-module resolution for hub modules uses each module's `pub` definitions and the crate root's `pub use` lines.
- The public-surface "named outside" count and the dead-item count reason by name, so homonyms keep items alive: both over-approximate use.
- The §13 mapping is a proposal, written as data in `ideal.py`; the inversion count changes with it.
- The simulation removes graph edges only; it does not prove the moves compile.

---

## 9. Checks and further analyses

`tools/crate-graph/check.py` runs the checks below over one load of the workspace source, and `dev/lint-vocabulary.sh` runs it before every push.
Each analysis also runs on its own; the numbers in this section are from the commit that added it.
`cyclegate.py` fails the lint when the §7 dissolution into new band crates (§9.2) closes a crate cycle or moves a prefix that names no module, naming the cycle and the edges to cut with their reference counts.

### 9.1 Persisted names

`persisted.py` extracts the names RTDB writes into durable state or puts on the wire, and `persisted-names.json` is their snapshot.
It reads serde container `rename`, `tag`, `content` and `rename_all` values, field renames and aliases, and the wire tag of every variant of a serialized enum that is not `untagged`.
It reads message, field, enum, value and rpc names from the `.proto` files under `rust/` (field and value numbers included), and the tags of Rust-side prost types.
It reads the leading segment of object-key literals in key builders and matchers, the dotted metric names in `rtdb-metrics` and the files that build `CatalogMetric`s, and every namespaced `rtdb…/code` anomaly code.
Test code, test-only features (`dst`, `testing`) and the three test crates are skipped.
At `FORMAT_VERSION` 62 the snapshot holds 4,481 names: 1,450 error codes, 965 serde variant tags, 1,209 proto fields, 329 proto messages, 164 prost tags, 73 metrics and 52 key prefixes among them.

A name is keyed by itself, with its owning type for serde and prost, never by file, so a move does not change the snapshot.
`persisted.py --check` fails when a snapshot name is gone, because a persisted name changes only with a `FORMAT_VERSION` bump.
When `rust/crates/format/src/format_floor.rs` carries a higher `FORMAT_VERSION` than the snapshot, the check accepts the change and regenerates the snapshot, which the change then commits.
New names pass and are printed; `persisted.py --write` records them.
A name that was never persisted, such as a variant only ever encoded positionally, is dropped with `--write`, and the commit says why.
The extraction is heuristic: a key prefix is a path-shaped literal in a `format!`, `starts_with`, `strip_prefix`, `ObjectKey::new` or `&str` constant, and a metric is a dotted literal in a metrics file.

### 9.2 Module graph, cycles and split simulation

`modgraph.py` builds the module graph inside the ten largest crates from production references.
It resolves every `crate::`, `self::`, `super::`, child-relative and workspace-crate path to the deepest module it names, and follows `pub use` re-exports, so `rtdb_db::ParentRoots` is charged to `db::multi::parent_roots` and not to the crate root.
For each strongly connected component it lists a feedback edge set, the edges a greedy Eades-Lin-Smyth order puts backwards, with their reference counts and the names they reference.
Every crate has one large component except `rtdb-multi` (three small ones) and `rtdb-flight-sql` (two): `rtdb-query` 47 of 60 modules, `rtdb-db` 27 of 42 (at two levels for `multi` and `domain`), `rtdb-storage` 14 of 27, `rtdb-node`, `rtdb-tx` and `rtdb-index` 11 each.

Its `whatif` mode moves module prefixes into new or existing crates, rebuilds the crate graph from the references themselves, and reports every crate cycle with the module references that close it.
The scenarios are data in `SCENARIOS`.
Today's crate graph, rebuilt from references, has no cycle.
- Fix 2, the `rtdb-multi` split, closed a three-crate cycle through six references, and each was broken before the code moved.
  The admin API's `Request` and `Reply` moved from `control` into the cell's `admin`, and `LifecycleCall` with its `Verb` from `lifecycle_api` into `peer`.
  `WriterDatabases` and `JobService` moved into `databases`, beside their implementations, and `databases` takes the `DomainStorage` the process opens.
  `advertised` moved into `peer`, and `zone_peers::join`, which wires the server's peer cache, into `process`.
  The edge's `front` and `relay` ask the node through `front::Holdings` and `relay::NodeActs`, which `Agent` implements.
- Dissolving `rtdb-db` into new crates per §7 closes no cycle: the writer, with the `multi` and `domain` parents, depends on neither the erasure band nor test support, and both depend on it.
  The timers a parked database owes are the cell's (`rtdb_cell::due`), decided from the `Owing` its writer reads, so the writer no longer reaches the cell.
  The log edge is gone: `signed_time` and `db_log` moved down into `rtdb-log`, which depends on nothing above the log band.
  The log frames record bytes, and the writer's `log_entry` encodes each `Record` and classifies it masking; the witness port (`WitnessSource`, `SignedTime`) is the log's, and `tx`'s decision clock reads it.
  `head`, which opens a `HeadState` from a root, is the writer's, and its `Catalogs` reads successors through `FollowedSuccessors`, a trait the writer owns and the erasure band implements.
  The erase ledger is the writer's too: its writer writes each entry and its revocation, predicate, resolution and puncture records, and every read applies them, so `domain::erase_ledger` is in the writer band and the erasure band reads it from below.
  What the erase job and an adapter erase record of their own progress (coverage, audits, unjudged landings, and a request's selector, selection, attempt and frame) is `domain::erase_progress`, in the erasure band; the writer reads none of it.
  The root registry (`domain::root_registry`) and the retirement records (`domain::retirements`) are the writer's for the same reason: each writer registers its roots and records what each retires, and collection reads both and keeps the seals of what it retires beside them (`collection::retirement_seals`).
  The fork fan-out bound and the lineage chain through declared losses are `domain::lineage`'s.
  The writer asks for collection, erase jobs, custody key destroys and the successors its heads and job roots follow through `Collection`, a trait the writer's `DomainStorage` holds and the erasure band's `domain::collection::ByReachability` implements through `Reclamation`, `domain::collector::Collector` and the lineage successor reader.
  `multi::reclaim` is the writer's: it finishes what the writer committed (a pending erase's ledger entry and receipt, the destroys its custody revocations owe), its callers are the writer's commit, pipeline and timed paths, and it asks the erasure band for the destroys through `Collection`.
  The predicate read bound (`PREDICATE_READ_BYTES`) is `multi::erase_predicate`'s, which resolves an ancestor's predicate at the writer's head, and the adapter erase reads it from below.
  The `test-util` feature exposes the memory-backed `LogCell` and the Multi test suite's `Cell` fixture through `db::test_support`.
- Dissolving it into the existing band crates (`logkeeper`, `replication`, `reclaim`, `multi`, `simulation`) closes a 31-crate cycle, because those crates already sit below what `rtdb-db` depends on.

### 9.3 Stale references

`stalerefs.py` reads the tracked text files under `verification/`, `bindings/`, `allium/`, `dev/doc/` and `docs/`, and lists every reference that does not resolve, grouped by referring file.
It skips the dated records under `verification/kernel/`, `verification/results/` and `verification/rtdb/evidence/`, the archive roots `check_retired_names.py` also treats as history, because they cite the tree as it stood when they were written.
A path counts when its first segment is a top-level entry of the repository, when it starts `crates/` (read as `rust/crates/`), or when it is a `./` or `../` link, which may name a docs page without its extension.
A `rtdb_<crate>::a::b` reference must name a workspace crate, its modules, and then an item that crate declares or re-exports.
At this commit 771 references in 206 files do not resolve; 71 of them name one of ten crate directories that no longer exist (the Logkeeper adapter's old directory 22, the authority-record crate's 20, `keystore-file` 13), and 23 name a crate item or module that is gone.
Exempting the archive roots took 559 references out of that scan, leaving 212 in 59 files.
`stalerefs.py --check` counts each distinct reference once per referring file and fails if the total exceeds `tools/crate-graph/stale-refs.baseline`.
The baseline can only decrease against its committed values in `HEAD` and `origin/main`, when those revisions contain it.
After fixing references, use `stalerefs.py --count` to record the lower total in the same commit.

### 9.4 Purity and the node's clock

`purity.py` flags effects in the crates §13 wants pure: `types`, `text`, `affinity`, `temporal`, `lineage`, `java-date`, `columnar`, `format`, `trie`, `fold`, `plan`, `expr`, `sql`, `xtql`, `query`, `search`, `vector` and `spatial`.
An effect is the async runtime, the file system, the network, a clock, a sleep, a spawned thread, the environment, a subprocess or ambient randomness.
Separately, across the kernel crates the pure list does not already cover (`logkeeper`, `directory`, `storage`, `store`, `crypt`, `index`, `maintenance`, `tx`, `replication`, `db`, `log`, `reclaim`, `multi`, `cell` and `edge`), it flags each read of the node's clock (`SystemTime::now`, `Instant::now`, `Utc::now`), because deadlines and holds take witnessed time and `drift_micros` is an ordering hint only.
Test code and the `dst` and `testing` features are skipped.
At this commit the pure crates hold 122 effects (53 runtime, 40 file system, 23 clock, 5 environment, 1 randomness), most in `query` (47) and `search` (33), and those kernel crates read the node's clock 56 times: `storage` 28, `multi` 19, `db` 4, `replication` 2, and one each in `directory`, `logkeeper` and `tx`.
Pacing and the monotonic half of a lease read the runtime's clock, written out as `tokio::time::Instant::now`, which tests and the simulator pause and advance; `purity.py` counts those reads as a separate category, runtime clock (pacing), allowlisted in `runtime-clock.allow` under the same ratchet.
[clock-audit.md](clock-audit.md) classifies each read as pacing, metrics, lease or decision, with its file and line; after it the kernel crates read the node's clock 28 times: `storage` 23, `db` 2, `replication` 2 and `directory` 1.
The backend leaves (`s3`, `gcs`, `azure`, `kafka`, `pg-source`) are not checked, because they may read the node's clock for retries and backoff.
`purity.allow` holds those counts per file and kind; `purity.py --check` fails when a file gains one, and reports the counts that fell.
After a move, `purity.py --write-moves` re-records the counts only if no crate's total of any kind rose, so a move cannot launder a new effect.
A crate directory that is gone, and whose allowlisted files all reappear at the same paths under exactly one directory the allowlist did not name, counts as renamed to it, so renaming a crate re-records its counts under the new directory.

### 9.4a Raw writes of a sealed family

`sealed.py` flags production code outside `storage` that names `rtdb_storage::raw_unit`, the write that stores a unit's bytes as given and that only a leaf store's `put_unit` calls.
Above storage a sealed family (`~objects/`, `catalog/`, `data/<d>/erase-ledger/`, `data/<d>/patches/`) is written only as a `UnitName` through `put_unit`, and the unit store refuses the family's `put`, `write` and `put_file`, so a sealed family cannot reach a provider unsealed from there.
Test code and the test-only features are skipped, so a test double may store its units raw.
`sealed.allow` holds the counts per file, none at this commit; `sealed.py --check` fails when a file gains one, and `sealed.py --write` records the counts that fell.

### 9.5 Feature-aware closure

`features.py` asks `cargo tree --offline -e normal` for the crates each real build resolves, with Cargo's own feature unification, and reads the source for production code that only a test-support feature compiles.

| Build | Workspace crates | Production lines | `rtdb-db` |
|---|---|---|---|
| `rtdb-node` default | 28 | 394k | out |
| `rtdb-node --features multi` (or `testing`) | 31 | 411k | in |
| `rtdb-flight-sql` default | 30 | 412k | out |
| `rtdb-flight-sql --features dst` | 34 | 431k | in |
| `rtdb-server` default | 35 | 431k | out |
| `rtdb-server --features multi` | 39 | 451k | in |
| `rtdb-multi`, the multi binary (with or without `dst`) | 41 | 462k | in |
| The workspace, default features | 52 | 505k | in |

All of `rtdb-db` (15.3k lines) sits behind `multi`: `node`, `server` and `flight-sql` depend on it optionally, and only `rtdb-multi` and the `rtdb-e2e` harness depend on it outright.
`multi` on `rtdb-node` adds `db`, `directory` and `lineage`; on `rtdb-server` it adds `adapter` as well.
`testing` on `rtdb-node` adds the same three crates as `multi`, because it turns `multi` on, and `dst` on `rtdb-flight-sql` adds the same four as the server's `multi`.
Every workspace crate is reached by the default workspace build, because the test harnesses depend on everything.
The workspace's all-features closure is resolved crate by crate, because `cloudwatch`, `all-backends` and `dhat-heap` need crates the offline cache does not hold; the report names them.

2,455 lines of production code compile only under `dst`, `testing`, `test-util` or `test-key`: `logkeeper` 1,279 (`log` 924, `testing` 353), `flight-sql` 685 (`dst` 656), `db` 231 (`multi`), `simulation` 187, `types` 43, `node` 19 and `index` 11.

### 9.6 Concept spread

`concepts.py` tags each module, not each crate, with its §13 concept and counts how many crates each concept's production lines sit in, leaving out crates that hold under 1% of the concept.
Its `MODULES` table starts from §7 and is the one to edit as modules move; a module it does not name takes its crate's band from `ideal.py`, read as data.
`multi` is not a §13 module but a concept the regroup has to place: code behind `#[cfg(feature = "multi")]` and the crates only Multi uses (`db`, `multi`, `directory`, `identity`, `logkeeper`).

| Concept | Spread | Production lines | Largest crates |
|---|---|---|---|
| multi | 8 | 36.1k | `db` 15.3k, `multi` 8.6k, `flight-sql` 3.2k, `node` 2.4k, `logkeeper` 2.1k, `identity` 2.0k, `directory` 1.5k, `server` 1.0k |
| erasure | 7 | 14.0k | `reclaim` 4.7k, `db` 3.9k, `storage` 3.5k, `tx` 1.0k, `index` 0.5k, `maintenance` 0.2k, `kafka` 0.2k |
| writer | 4 | 64.8k | `tx` 40.3k, `db` 10.1k, `replication` 9.8k, `maintenance` 4.0k |
| log | 4 | 9.5k | `storage` 3.5k, `kafka` 3.1k, `logkeeper` 1.9k, `db` 1.0k |
| keys | 4 | 12.3k | `storage` 5.9k, `crypt` 3.8k, `format` 2.4k, `store` 0.2k |
| store | 7 | 16.7k | `storage` 8.6k, `azure` 2.7k, `s3` 2.6k, `directory` 1.5k, `format` 0.6k, `store` 0.3k, `gcs` 0.3k |
| cell | 2 | 4.0k | `multi` 3.9k, `db` 0.1k |
| edge | 1 | 0.6k | `multi` |

### 9.7 Trend

`run.sh` ends by appending one JSON line to `trend.jsonl` for the measured commit (rerunning on the same commit replaces its line).
A line holds the maximum crate depth, the band inversions against §13, the unused normal edges, the dead top-level modules, the concept spread per concept, the stale references, the effects in pure crates and the node-clock reads in kernel crates.
`trend.py` prints the curve as a table, oldest first; `--last N` keeps the newest N lines.
The seed line is `14b03e9a62`: depth 17, 32 band inversions, 8 unused edges, 23 dead modules, 771 stale references, 122 effects in pure crates and 56 kernel clock reads.

### 9.8 Upward edges

`ideal.py --check` is the ratchet on §3's band order.
It reads the declared normal and build dependencies between workspace crates from `cargo metadata`, ranks each crate by its band and sub-band in `ideal.py`'s `MAP`, and compares the edges that point up with `inversions.allow`.
It fails on a crate `MAP` does not place, on an upward edge the allowlist lacks, and on an allowlist line that is no longer an upward edge, so a move that removes an inversion deletes its line in the same commit and the list only shrinks.
Dev-dependencies and the test band are not checked.
When it was added, after fix 1, the allowlist held 31 band inversions and 1 sub inversion (`auth → node`).
