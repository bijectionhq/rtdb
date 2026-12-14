# Verify debt

The owner ordered the full end-to-end implementation first, with build, test and proof deferred to one final qualification pass (2026-12-04).
This file is the endgame checklist for that pass.
The final pass works through it at one RTDB and Logkeeper SHA pair, checks every box, and deletes the file in the same commit as the last green run.
Direct pushes to `main` run `dev/check-static.sh` through the pre-push hook.

## Ledger rules

- A commit that lands behaviour with unrun tests or proofs appends one bullet to [Incoming](#incoming): the commit subject, the exact commands, and any qualification a passing test does not show.
- Everything after the Incoming heading is untriaged, whatever its heading level.
- A triage folds Incoming into the sections above: commands into the crate sweep (§6) or the gates (§4), and qualifications that a green suite does not discharge into §8.
- A check whose crate, test target, named test or shell rule no longer exists is retired at triage, not carried.
- Never mark a box from a run on another SHA; record the SHA and date beside a box only as evidence for the final pass.

## Triage at ac5956bdde (2026-12-14)

- The per-commit ledger (5,260 entries, 2.30 MB) was consolidated into this checklist.
  Its full text, with every per-commit qualification note and `Verify:` trailer re-point, is preserved at [RTDB revision ac5956bdde](https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md); `L<n>` links below point into it.
- 3,975 cited checks no longer exist at ac5956bdde (the crate was deleted, or the test target, named test or shell rule is absent) and were retired; 427 entries cited nothing else.
  Most belong to mechanisms deleted with S3E and the placed runtime (`rtdb-shard`, `rtdb-multi`, `rtdb-node`, `rtdb-db`, `rtdb-e2e`, `rtdb-testkit`), the classic and owned-relation deletions, and the crate splits that renamed or rewrote tests.
- 10,537 cited checks still resolve; 932 of them name a test that moved to another crate and are counted under its current crate.
  Every one of them runs inside the crate sweep in §6 or the gates in §4.
- 710 entries carried no runnable check; the standing ones are in §1, §3, §7, §8 and §9, and the rest were historical notes (landing records, review summaries, superseded rulings).

## 1. Release blockers

- [ ] **EQUIV-RECOVER (security, with the owner)** [L127] [L131] [L344].
  If a segment's signing key is held by a second party, a failover's fence-and-recover adopts whatever the keepers accepted under that key, so a keyed retry can settle against forged history.
  RTDB records the keeper-verified held chain, quarantines the database before ordinary recovery, and can accept an exact fenced end or terminally drop the database without replay.
  Still open: a fence that reaches another end or chain leaves quarantine in force until Logkeeper provides a bounded successor transition, and rootless quarantine drops need keeper-authorized disposal before they complete.
  Until then the `WriterEquivocation` incident names the position after which history is unverified.
- [ ] **LKVIEW-v1 paired rollout (deploy blocker, audit-4 B4)** [L125] [L345].
  FORMAT 193 pins LKVIEW-v1 on Logkeeper main.
  Before rollout, build and run the paired revisions and verify source delivery, membership fencing, and split and merge continuity with the production directory enabled on every acceptor.
- [ ] **Authorization noninterference findings marked `OPEN`** [L6888].
  Three contracts in `rtdb-host` are `#[ignore = "OPEN …"]` at ac5956bdde: S1 `restricted_catalog_projects_the_visible_schema` and S3 `hidden_writes_do_not_change_reported_metric_values` in `tests/authz_noninterference.rs`, and C3 `tenant_membership_requires_proof_of_the_account` in `tests/noninterference/open.rs`.
  As each finding closes, run `cargo test --locked -p rtdb-host --test authz_noninterference -- --ignored` and remove its marker only once its contract passes.
- [ ] **Whole-Cell recovery (RG-833) before production use** [L7759].
  Production still requires the qualified independent witness, a barrier producer and shipping journal with concrete regional custody, live generation and exposure adapters, and the checked image installer that durably registers replacement custody and its signed birth.
  Then regenerate and exercise the Bijection adapter against the three Cell recovery RPCs and the typed `DeclaredLossBirth` wire arm.
- [ ] **Hold rework** [L5530].
  §2.10-H.1.3 requires correspondence for the exclusive mask publication phase of the family-root hold fence and its drain of registered descendant append claims (PROOF-TASKS `§2.10-H H-c` and `H-h`).
  Add regressions for a root erase strictly between lease renewals and the byte-identical reservation checkpoints.

## 2. Owner decisions in force

These are rulings, not debt; they stay true until the owner changes them [L126].

- Azure and GCS object-store backends are kept: no lane deletes `rust/crates/azure`, `rust/crates/gcs` or the edges that back them.
- EQUIV-RECOVER is approved as designed and in implementation.
- Owned relations, worlds and hosted controls stay deleted.
- Schema erasure of field names that themselves contain personal data awaits an owner decision (c7, 2026-12-04; PROOF-TASKS `Open product items`).

## 3. Ignored and environment-gated tests

The tree at ac5956bdde carries seven `#[ignore]` tests; every placed-Multi suite the ledger listed as ignored was deleted with its crate.

- [ ] The three `OPEN` authorization contracts in `rtdb-host` (§1).
- [ ] `rtdb-s3` MinIO contracts `blob_store_contract_over_minio`, `blob_store_operations_over_minio_without_the_lifecycle_probe` and `register_contract_over_minio`: run `dev/s3-contract-minio.sh` against a disposable MinIO with TLS.
  The local rerun passed strict open and the register contract.
  The blob contract passed multipart completion, completion lookup, and paginated listing, then failed when MinIO accepted a stale `If-Match` on `DeleteObject`.
  The matching-tag delete and final read after deletion were not reached.
- [ ] `rtdb-conformance` `adapter_server` in `tests/adapter.rs`: needs the disposable Store fixture owned by Atlas.
- [ ] FFI suites on a real cell [L159]: stand up a cell (registers, a Logkeeper deployment with its keeper hints, the control process) and name its node identities in `RTDB_FFI_CELL`, then run `cargo test --locked -p rtdb-ffi`.

## 4. Static and proof gates

- [ ] `dev/check-static.sh` and `python3 -B dev/test_check_static.py`.
  Evidence: passed at `55ada49984` (2026-12-14) and through the pre-push hook on every push since.
- [ ] `python3 -B verification/rtdb/shell_gate.py` (every rule), `python3 -B verification/rtdb/shell_gate.py --selftest` (mutation controls), and `python3 -m unittest shell_gate` from `verification/rtdb` (210 named `ShellTests` cited by the archive still exist).
  Evidence at `55ada49984` (2026-12-14): all 408 shell rules pass, and `--selftest` ran 878 tests OK with 9 skipped.
- [ ] `dev/lint-vocabulary.sh` with fresh Cargo metadata, `python3 tools/crate-graph/persisted.py --check`, and `python3 -I -B tools/crate-graph/ideal.py --self-test` and `--check`.
  Evidence: `ideal.py --self-test` passed at `55ada49984` (2026-12-14); the Cargo-backed checks were not run.
- [ ] `lake build` in `verification/rtdb`, then `lake env lean RTDB/Trust/ReceiptScope.lean` and the `lean-authz-receipt-scope-*` cases in `verification/cases/lean-AuthzReceiptScope.json`.
- [ ] The checker named by every `written <sha>` task in `PROOF-TASKS.md`.
- [ ] `python3 verification/rtdb/check_verus_bindings.py`, then `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/run_area.py <area>` for each area in `verification/verus/`.
  Evidence: `check_verus_bindings.py` passed at `55ada49984` (2026-12-14); no area was run.
- [ ] `python3 verification/rtdb/check_inventory.py`.
  Evidence: passed at `55ada49984` (2026-12-14), 1127 model, Verus and shell input rows covered.
- [ ] `python3 verification/run.py` and `python3 verification/run.py --native-replay` at the final SHA pair [L140] [L1928].
- [ ] `python3 -B -m unittest discover -s verification/authz -p test_call_graph.py`, then compile and exercise the MIR wrapper on each reviewed deployment profile.
  Evidence: the 19 call-graph unit tests passed at `55ada49984` (2026-12-14); the MIR wrapper was not run.
  Confirm that a reachable feature-enabled alternate Permit constructor, a client call to the host mint, a report missing constructor evidence, and a public probe reaching a protected read or sink each refuse qualification.
- [ ] `python3 -m unittest discover -s rust/release -p 'test_*.py'`.
  Evidence (2026-12-14, macOS): 45 of 45 pass on the tree of `fix(release): refuse a certificate without its private key before piping it`.
  The earlier `test_certificate_without_private_key_is_refused` failure was a script defect on every POSIX `sh`, not a platform difference: the `${RTDB_PRIVATE_KEY:?}` expansion sat inside a pipeline, so it ended only that subshell and `base64` exited 0.
  Rerun on the Linux release image at the final SHA.
- [ ] Terraform in `aws/terraform/rtdb-cell`, `aws/terraform/rtdb-cell/keeper-fleet` and `aws/terraform/rtdb-pool`: `init -backend=false`, `validate`, `fmt -check` and `test`; render the deploy IAM policy fixtures [L7330].
- [ ] `bash aws/terraform/rtdb-cell/keeper-fleet/tests/identity.sh <empty-scratch-directory>` on Linux, and keeper bootstrap and same-key renewal against a Function URL with AWS IAM and the configured HTTPS trust, refusing a leaf that names any other zone, node, key or pool [L100].
- [ ] Lockfiles: `cargo generate-lockfile` and `cargo generate-lockfile --manifest-path bench/Cargo.toml` agree with the pinned Logkeeper revision, and the benchmark lockfile matches the workspace path dependencies [L4847] [L5788].

## 5. Clippy

- [ ] `cargo clippy --locked -p <crate> --all-targets -- -D warnings` for every crate in §6; the archive explicitly owes it for 17 of them (`rtdb-cell`, `rtdb-cli`, `rtdb-edge`, `rtdb-erasure`, `rtdb-fold-core`, `rtdb-fold-persisted`, `rtdb-format`, `rtdb-host`, `rtdb-keys`, `rtdb-log`, `rtdb-plan`, `rtdb-query-operators`, `rtdb-reclaim`, `rtdb-store-fs`, `rtdb-tx`, `rtdb-unit-store`, `rtdb-writer`).
- [ ] Clear the trie warnings in `rust/crates/format/src/trie/leaf_split_step.rs` and `partition_step.rs` together with their Verus contract and mutation updates (PROOF-TASKS `Trie lint cleanup in the verified sort and split`), and locate the TLS warnings reported by logkeeper-04 [L138].

## 6. Cargo test sweep

Run `cargo test --locked -p <crate>` under each feature profile listed, which also builds every integration target.
A green crate suite discharges every named test the archive owes in that crate; the counts below say how many still resolve at ac5956bdde.
A crate whose suite fails reopens the archived entries that cite it, which `git grep` on the failing test name in the archive finds.
76 crates owe 3,449 named tests or filters.

| Crate | Feature profiles | Integration targets cited | Named tests owed | Archived entries |
| --- | --- | --- | ---: | ---: |
| `rtdb-writer` | default, `--all-features` | `erasure_suite`, `row_deadline_port` | 439 | 1136 |
| `rtdb-cell` | default, `--all-features` | `declared_loss`, `lifecycle`, `lifecycle_cutover`, `terminal` | 360 | 763 |
| `rtdb-host` | default, `--all-features` | `authz_noninterference`, `bounded_configuration`, `catalog`, `cell`, `cell_media`, `config`, `edge_ingress`, `flight`, `flight_trace_parent`, `guard_vectors`, `health`, `history`, `native`, `node_health`, `returning`, `runtime`, `sealed_changes`, `search`, `series`, `session`, `session_batches`, `session_serving`, `shared_memory`, `side_index_restart`, `sim`, `sql_search_visibility`, `statement`, `tls`, `tracing`, `vector`, `wire` | 303 | 756 |
| `rtdb-fold-persisted` | default, `--all-features` | `deps`, `live_index` | 295 | 664 |
| `rtdb-tx` | default, `--all-features` | `calendar_admission` | 210 | 574 |
| `rtdb-adapter-server` | default | — | 198 | 385 |
| `rtdb-log` | default, `--all-features`, `--features memory` | `r88`, `recording_keeper` | 143 | 305 |
| `rtdb-query` | default, `--all-features` | `join_keys`, `join_planning`, `operators`, `patch_endpoints`, `percentiles`, `scalar_aliases`, `scan`, `temporal_comparison`, `volatile` | 86 | 326 |
| `rtdb-format` | default | `decimal_scales`, `entity_history`, `hll_and_trie`, `ipc_decimal_metadata`, `ipc_sinks`, `metadata`, `page_events`, `persistence`, `trie_contracts`, `trie_names` | 76 | 205 |
| `rtdb-query-operators` | default, `--all-features` | — | 74 | 147 |
| `rtdb-typed` | default | — | 70 | 109 |
| `rtdb-session` | default, `--all-features` | — | 64 | 313 |
| `rtdb-erasure` | default | — | 63 | 210 |
| `rtdb-typed-memory` | default | — | 61 | 79 |
| `rtdb-database` | default, `--all-features` | — | 60 | 161 |
| `rtdb-unit-store` | default, `--all-features` | `fork_staging`, `read_tiers`, `retirement` | 60 | 233 |
| `rtdb-adapter-api` | default | — | 55 | 120 |
| `rtdb-keys` | default, `--all-features` | `entity_handles` | 55 | 147 |
| `rtdb-value` | default, `--all-features`, `--features arrow` | `calendar`, `calendar_value`, `float_text`, `kernel_dependencies`, `position`, `proofs`, `semantics`, `sql_time`, `tzdb` | 54 | 136 |
| `rtdb-history` | default | — | 43 | 84 |
| `rtdb-maintenance` | default | `artefacts`, `drivers`, `failures` | 41 | 158 |
| `rtdb-trust` | default, `--all-features` | — | 32 | 49 |
| `rtdb-deploy` | default | — | 28 | 51 |
| `rtdb-flight-sql` | default, `--all-features` | — | 28 | 314 |
| `rtdb-fold-core` | default | `polygons`, `visibility` | 28 | 74 |
| `rtdb-pgwire` | default, `--all-features` | — | 28 | 144 |
| `rtdb-resolve` | default | `returning` | 27 | 108 |
| `rtdb-plan` | default, `--all-features` | `aggregate_forms`, `between`, `binding`, `decorrelate`, `explain`, `like_regex`, `null_typing`, `patch_endpoints` | 25 | 81 |
| `rtdb-columnar` | default, `--all-features` | `arrow_contract`, `conforming`, `extension_layouts`, `funded_currency`, `funded_ipc`, `kernel_boundary` | 24 | 69 |
| `rtdb-geometry` | default, `--features bindings` | — | 20 | 58 |
| `rtdb-catalog` | default | `catalogs` | 18 | 23 |
| `rtdb-identity` | default, `--all-features` | — | 18 | 34 |
| `rtdb-sql` | default | `aggregate_forms`, `binding`, `control`, `explain`, `generic_admission`, `grammar_rejections`, `group_by`, `identifiers`, `in_lists`, `interval_constructors`, `join_pushdowns`, `joins_order`, `json_access`, `lateral`, `math_catalogue`, `missing_names`, `object_sort`, `periods`, `qualified_columns`, `query_execution`, `query_settings`, `returning`, `scalar_trace`, `series`, `session_info`, `strings`, `subqueries`, `temporal_casts`, `temporal_comparison`, `volatile`, `wildcards`, `window_order_projection`, `windows` | 18 | 109 |
| `rtdb-erase-ledger` | default | — | 17 | 27 |
| `rtdb-index` | default | — | 17 | 25 |
| `rtdb-native-api` | default | — | 17 | 80 |
| `rtdb-auth` | default | `authentication`, `oidc` | 16 | 44 |
| `rtdb-ffi` | default, `--all-features` | — | 15 | 68 |
| `rtdb-store` | default | `register_contract` | 15 | 92 |
| `rtdb-blob` | default, `--all-features` | — | 14 | 32 |
| `rtdb-grpc` | default, `--all-features` | — | 14 | 19 |
| `rtdb-lineage` | default, `--all-features` | — | 14 | 18 |
| `rtdb-reclaim` | default, `--all-features` | `deps` | 14 | 41 |
| `rtdb-lang` | default | — | 13 | 40 |
| `rtdb-query-scan` | default | — | 13 | 61 |
| `rtdb-reclaim-ledger` | default | — | 12 | 19 |
| `rtdb-row-deadlines` | default | — | 12 | 26 |
| `rtdb-store-fs` | default, `--all-features` | — | 12 | 90 |
| `rtdb-pool-feed` | default | — | 11 | 22 |
| `rtdb-wire` | default, `--features grpc` | — | 11 | 45 |
| `rtdb-conformance` | default | — | 10 | 32 |
| `rtdb-identity-aws` | default | — | 8 | 15 |
| `rtdb-read-tiers` | default, `--all-features` | — | 8 | 19 |
| `rtdb-s3` | default | — | 8 | 36 |
| `rtdb-metrics` | default, `--all-features` | `traces` | 7 | 35 |
| `rtdb-net` | default, `--all-features` | — | 7 | 7 |
| `rtdb-text` | default | — | 7 | 12 |
| `rtdb-outbound` | default | — | 6 | 28 |
| `rtdb-crypto` | default | — | 5 | 15 |
| `rtdb-edge` | default, `--all-features` | — | 5 | 39 |
| `rtdb-effects` | default | — | 5 | 14 |
| `rtdb-delivery` | default, `--all-features` | — | 4 | 8 |
| `rtdb-observe` | default, `--all-features` | — | 4 | 15 |
| `rtdb-sql-indexes` | default | — | 4 | 12 |
| `rtdb-tls` | default | — | 4 | 10 |
| `rtdb-eval` | default | — | 3 | 43 |
| `rtdb-scratch` | default, `--all-features` | — | 3 | 5 |
| `rtdb-seal` | default | — | 3 | 4 |
| `rtdb-budget` | default, `--all-features` | `memory` | 2 | 30 |
| `rtdb-cli` | default | — | 2 | 269 |
| `rtdb-pg-codec` | default | `wire_values` | 1 | 16 |
| `rtdb-sql-syntax` | default | — | 1 | 7 |
| `rtdb-standing` | default | — | 1 | 1 |
| `rtdb-acceptance` | default | — | 0 | 2 |
| `rtdb-cow-tree` | default | — | 0 | 4 |
| `rtdb-identity-issuer` | default | — | 0 | 1 |

## 7. Whole-system, deployment and measurement

- [ ] Whole-system scenarios ×5 and the `rtdb-acceptance` tiers against the built binary at the final SHA pair [L140].
  The planned handoff's `MEMBER_TTL` bound failed once under load, unexplained: on a failure, read the phase timeline to decide between a liveness gap and a bound that measures post-handoff work [L1929].
- [ ] A cross-node segment read: a node reads and fences a segment another node placed [L135].
- [ ] Measure the resident bytes of one awake idle database and replace the `AWAKE_IDLE_FOOTPRINT` estimate (8 MiB) and the `max_open_for` limit derived from it [L158].
- [ ] Census continuation space and publication cost at production cardinality (SC-SCALE-47) [L123].
- [ ] Hosted certificate chains: the signed-stamp payload growth and the Beacon's size with a hosted keeper certificate chain, and the key-home policy assertions in the Terraform test environment [L5698] [L5708].
- [ ] The `issuer` release job builds `rtdb-identity-issuer-0.0.0-<sha>-linux-arm64.zip` on its first CI run of main [L4132].
- [ ] Declared loss and disposal: a declared loss arms no Dispose for the lost database, a stray Dispose settles once, and once the successor rewrites past the lost roots their objects are collected [L144].
- [ ] Bijection-side changes since `6fd9daa92fb` (CC-RV-37, CC-RV-40) were reviewed from source only [L141].

## 8. Qualifications a green suite does not show

Each item restates what its archived entry asks beyond its named tests.
14 qualification notes about the retired placed runtime were not carried.

### Standing workstreams

- [ ] **PC-D35 single-parent deadline projection** [L12].
  Qualify equality of the old and new single-parent Cold birth slot-root digest through final checkpoint framing, including an empty projection, an ordinary pending wake, and a keyed child across a count change.
  Recheck the focused static mutation controls in `ShellTests.test_fork_deadlines_project_one_inherited_checkpoint`.
  Owed checks folded into §6 (6 live).
- [ ] **pc-d36 inherited census replacement and Restore moment checks** [L17].
  Recheck the existing parked, fork and Restore census regressions against the same committed prefix.
  Owed checks folded into §6 (3 live).
- [ ] **pc-d17 sampled PoolHeadReplay ceiling** [L21].
  Run `ShellTests.test_pool_head_replay_uses_the_admitted_sample` and the existing keeper replay source controls, and qualify retained rollover and original transition evidence at the PC-D13 repin.
  The pinned keeper exposes bounded coordinates but lacks the exact historical opening for selected transitions.
  Owed checks folded into §6 (4 live).
- [ ] **pc-d24 stored pager and native complete-stream baseline** [L26].
  Carry the retained pager, receipt digest and exact-end framing controls through the shared admission cutover and the ingest, flush, retained restore and read qualification.
  Owed checks folded into §6 (3 live).
- [ ] **pc-d24 Flight input and shared checked IPC buffer layout** [L30].
  Qualify exact and mismatched LZ4 lengths, phase-specific resource refusals, Flight upload framing and delta dictionary rollback with prior pages retained.
  Owed checks folded into §6 (4 live).
- [ ] **pc-d16 shared recorded-answer address validation** [L33].
  Owed checks folded into §6 (1 live).
- [ ] **pc-d24 COPY stream and file structural preflight** [L36].
  Qualify the 8 MiB later-record pre-submit budget refusal, no-EOS and post-EOS behavior, bounded cache replay, truncation versus late UTF-8 failure and successful-prefix behavior through the pgwire session.
  Owed checks folded into §6 (2 live).
- [ ] **pc-d24 COPY stream output framing and shared IPC record encoding** [L40].
  Qualify the separate Flight and COPY dictionary profiles, independent Arrow IPC bytes, encoding refusal mapping, and memory retention through the live COPY output.
  Owed checks folded into §6 (3 live).
- [ ] **pc-d16 native Changes source completion** [L43].
  Run the `change-feed` shell mutation cases in final qualification, including catalog retention after source completion and missing handoff checks.
  Owed checks folded into §6 (2 live).
- [ ] **pc-d12 checked parameter view custody** [L47].
  Qualify adapted gRPC parameter schemas and control borrowed versus copied buffers at the existing projection threshold.
  Owed checks folded into §6 (3 live).
- [ ] **pc-d12 stable ordinal merge extraction** [L51].
  Qualify the exact oriented comparison sequence, stable ties and first refusal.
  Owed checks folded into §6 (1 live).
- [ ] **pc-d12 SQL PATCH document custody** [L55].
  Qualify retained row order and presence, failed acquisition before cell decoding, and simultaneous row/Arrow funding at conversion.
  Owed checks folded into §6 (2 live).
- [ ] **pc-d12 checked query spill frame manifests** [L59].
  Qualify exact final extent, wrong-run seeks, post-prefix body checks and failed composite append.
  Owed checks folded into §6 (4 live).
- [ ] **pc-d12 C cursor publication and abandonment** [L64].
  Qualify both publication orders, array-only and paired Arrow exports, budget refusal after schema preparation, and the unchanged ABI surface.
  Owed checks folded into §6 (2 live).
- [ ] **pc-d12 cursor consuming input ownership** [L68].
  The pending first pull loses its input and funding when dropped, and the next pull cannot expose a later page.
  Owed checks folded into §6 (2 live).
- [ ] **pc-d12 scratch physical retirement and extent checks** [L72].
  Qualify physical truncation and extension, typed quota after competing preflights, and failed unlink with the extent charge retained.
  Owed checks folded into §6 (1 live).
- [ ] **pc-d9 §5.2 shared row deadline preview and cap fold** [L76].
  Owed checks folded into §6 (8 live).
- [ ] **pc-d2 administrative Move settlement** [L80].
  The route-stamp, destination adoption and guarded-source cleanup mutations are
  Owed checks folded into §6 (9 live).
- [ ] **pc-d11 rooted Stage journal retirement** [L88].
  Owed checks folded into §6 (4 live).
- [ ] **pc-d11 F2–F3 terminal Publish refusal and Stage closure** [L92].
  Owed checks folded into §6 (5 live).
- [ ] **Logkeeper D/I/H repin and hosted keeper issuer cutover (lk-bump6), paired with Logkeeper `7a1007700311ddfab72cf17f1e93c4ed08a193bb`** [L96].
  Verify bootstrap and same-key renewal against a Function URL with AWS IAM and the configured HTTPS trust, including refusal of a leaf naming any other zone, node, key or pool.
  Owed checks folded into §6 (12 live, 1 retired as absent).
- [ ] **Foreign-source ingestion retired in `e3efdd0b1f`, and the standalone wire descriptors were removed in `fe866e64e7`** [L106].
  The transaction, restore, cell due, and adapter RPC paths remain in the final pass.
- [ ] **cg-fix crate dependency cutover** [L110].
  Owed checks folded into §6 (6 live, 2 retired as absent).
- [ ] **wr-order R38 exact vector page replay** [L116].
  Owed checks folded into §6 (3 live).
- [ ] **wr-order R40 submit yield tokens** [L117].
  Owed checks folded into §6 (2 live, 1 retired as absent).
- [ ] **wr-order R38 ordered row section pages** [L118].
  Owed checks folded into §6 (2 live, 1 retired as absent).
- [ ] **wr-order R38 spatial ranked page replay** [L119].
  Owed checks folded into §6 (3 live).
- [ ] **wr-order R38 placed answer observations** [L120].
  Owed checks folded into §6 (2 live, 1 retired as absent).
- [ ] **wr-order R40 reservation lapse** [L121].
  Owed checks folded into §6 (3 live).
- [ ] **wr-order R45 ordered pin membership** [L122].
  Owed checks folded into §6 (4 live).

### Per-commit qualification notes

- [ ] **Per commit**
  - Regenerate the adapter protobuf descriptors and wire inventory, including the Bijection mirror. [L216]
  - Verify the vector member-range selection and exact emission, search and spatial partition admission, SQL window binding and execution, mutation projection and pgwire portal delivery, and rootless declared-loss collection. [L342]
  - Verify `verification/verus/catalog_publish` (7 controls over `publish_step.rs`). [L370]
- [ ] **Regressions**
  - Verify Store authorization, retained watch and custody release, peer identity, host-zone configuration, and pgwire portal expiry. [L2144]
  - Exercise the SQL continuation, BETWEEN, CASE and list table tests that evaluate PG_SLEEP. [L2177]
  - Confirm the repaired watch regression stalls with seal recovery removed. [L2764]
  - Exercise a cross-pool root lookup through the deployed control peer during the paired rollout. [L2766]
- [ ] **Superseded Verify trailers**
  - Check that `match(..)` evaluates in a scan predicate through the host function catalog (rtdb-search `scalar_defs`); a detached `QueryContext` without that catalog would now refuse MATCH. [L4032]
  - Confirm on a real cell that the pinned Logkeeper keepers accept a node certificate carrying a DNS SAN beside its URNs (`logkeeper_net::certificate::named` skips non-URI names on source), and that pgwire/Flight admit a capability chain with `authn: !UserList {users: {}, rules: []}` (pass N's `NoRule` + chain path). [L4136]
  - Verify `rtdb-typed` for `wasm32-wasip1`. [L4413]
  - Exercise explicit release after the holder dies and ordered expiry settlement with role and installation on different owners. [L4801]
  - Exercise a hosted capability renewal and a root rotation during ordered recovery. [L4803]
  - Exercise lost redemption replies, an absent receipt, and an unavailable anchored receipt owner after succession. [L4805]
  - Exercise a restore while a signed issuance or recovery status request is in flight. [L4809]
  - Recheck from fresh metadata in the final pass. [L4838]
- [ ] **lk-bump3**
  - Rerun against fresh metadata in the final pass. [L4876]
  - Exercise authored sliced declarations, replay and births through real logs when their paths are enabled. [L4948]
  - Exercise hosted fork and loss succession with a sliced root after authoring is enabled. [L4958]
  - Exercise the ordered sliced insert path through a real retained put, tombstone, erase and compacted page when the writer is connected. [L5038]
  - Verify SP8′ for certified windows and the owner minimum. [L5083]
  - Exercise bound Publish with staged owner settlement, an unselected bind, X6 resend, and a synthetic binding row at the numeric Home prefix in the qualification harness. [L5086]
  - Verify the step 3′ proof construction against the retained home trail root. [L5099]
  - Verify the 129/169/186-byte trail leaves and the scoped writer's home Mark against the same folded root. [L5101]
  - Verify a lost copy through the live recovery path once the writer can emit the scoped Xact. [L5105]
  - Verify SP4′ and the placement-boundary mutation controls. [L5107]
  - Verify the resumed first sliced declaration and the Mark omission mutant. [L5111]
  - Verify SP1′ fanout through the late-joined home leaf once submit admission can author the edit. [L5112]
  - Verify author and replay agreement under SP1′ and SP9″. [L5144]
  - Verify UB1, UB7 and RM2 against a live owner move between the grant and the read. [L5149]
  - Prove UB8 and RM2 for both append paths. [L5155]
  - Verify live and reopened remote receivers and the new proof obligation. [L5392]
  - Recheck downstream public client generation against the new Data descriptor. [L5679]
- [ ] **Logkeeper 0.11.0 hard cutover**
  - Verify the signed-stamp payload growth with a hosted keeper certificate chain and confirm the key-home policy assertions in the Terraform test environment before deployment. [L5698]
- [ ] **Compact Logkeeper witnesses (lk-fix)**
  - Verify the Beacon's size with hosted certificate chains in addition to the test-certificate size assertions. [L5708]
- [ ] **D5 scalar custody dependency**
  - Recheck PO-1 with the existing transaction section IDs and `n1_frames_keyring_names_and_units_equal_the_pre_shard_build` golden. [L5756]
- [ ] **Canonical anchored adapter receipt recovery**
  - Exercise matched, changed and expired redemption bodies through the authenticated recovery flow, with the original asserted reader scope and custody dependency. [L5892]
- [ ] **P9/P11 shared founder entry edits**
  - Exercise real register contention, timeout and lost response across the fenced lifecycle handoff after its receipt path is mounted. [L5930]
- [ ] **P9 exact charge references for linked deadline settlement**
  - Exercise due settlement after a fence end and an incarnation change with identical row addresses and distinct original charge references. [L5937]
- [ ] **P9 canonical anchored receipt recovery**
  - Exercise the holder's read-only RecoverEscrowReceipt RPC from both the serving pool and a relaying node, including an Exact recovery by a holder with no Write right. [L5945]
  - Exercise the hosted recovery entry point after its issuer admission is mounted. [L5946]
- [ ] **P9/P11 hosted Submit and receipt scope**
  - Exercise the hosted path from a signed founder birth designation through Issue, a hold-only Redeem and its Exact recovery, and a normal writer handoff. [L5953]
  - Exercise a restored historical issuer opening against the original writer epoch and the current head-annex floor after the historical revision fold is mounted. [L5954]
- [ ] **P9 issuer and holder Release**
  - Exercise a dual-grant Release after rotation with a different recorded charge holder, after a failed founder read with the exact charge holder, and on an Exact retry under the original holder principal. [L5960]
- [ ] **P9 split refusal before headroom fold**
  - Exercise local and remote split refusal with an enrolled zero-remaining block, and verify that neither a native headroom fold nor a new seating intent lands on refusal. [L5965]
- [ ] **P9 issuer rotation and historical founder openings**
  - Exercise a hosted operator rotation at a live keeper fence with an old-epoch append on each side, a lost response at each lifecycle stage, and a holder spending the surviving prior-issuer block. [L6020]
  - Exercise logical rebind over park, ordinary handoff, same-epoch roll, and restore with a Control outage, including a stale signed body returned after the live floor advanced. [L6021]
- [ ] **Head register H9 serving**
  - Exercise partial regional settlement, retry from a regional preparation record after loss of the original caller, and a late create racing a settlement fence. [L6212]
  - Qualify exact digest reclamation of a loser and retention of any object shared with committed or independently registered custody. [L6212]
- [ ] **Head register receipt anchor**
  - Qualify the provider-specific upload, exact-version delete and issued-key effects against the mounted implementation at E4. [L6234]
- [ ] **Seam R A0 catalog graph**
  - Exercise the concrete mint and request expiry boundaries and active Submit, Stage, Publish, historical restore and source registration callers after the E1 and E4 mounts. [L6241]
- [ ] **Head and record post-review receipt lookup**
  - Qualify the live and flushed retry-key seek at a populated cut and during pending merge-back. [L6470]
- [ ] **B4 pre-land G3 remote idle Beacon**
  - Qualify remote and same-pool idle Beacon demand through the existing Mark-only peer service during the final hosted pass. [L6487]
- [ ] **B4 pre-land G2 live owner feed binding**
  - Exercise roots overtaken by an erase, a pending loss that holds Home's tail, and a fork after a remote owner flush. [L6533]
- [ ] **S2 post-review switch audit**
  - Verify the S2 post-review commands from the sections above in the owner phase. [L6614]
- [ ] **Exact-place reaction debt**
  - Qualify `ReactionDebtProjectionMatchesSlotRoot` and the strengthened `ReactionDebtReadsOneSlotRoot` against `spec/control-plane.allium`. [L6650]
- [ ] **Authz noninterference qualification**
  - Confirm that a reachable feature-enabled alternate Permit constructor, a client call to the host mint, and a report missing constructor evidence each refuse qualification. [L6852]
  - Confirm that a public probe reaching a protected read or sink refuses qualification and that the process-only probe can release its public response. [L6852]
  - Confirm that the compiler exports `c_abi` for the private `rtdb_ffi` function-table callbacks, and run `test_mutant_a_function_table_callback_escapes_the_profile_inventory`. [L6852]
- [ ] **S3E deletion**
  - Verify the original Mark protocol with the idle-owner mutation controls below and the same-pool writer and hosted tests above. [L6948]
- [ ] **pc-d1 Home checkpoint opening**
  - Verify the distinct frontier and LSN, rejection of a wrong checkpoint digest, and reuse of a settled birth after its source leaves the selectable inventory. [L7040]
- [ ] **pc-d1 signed Home boundaries**
  - Exercise a valid Home proof at unequal logical and physical coordinates and reject the wrong database, position and version. [L7052]
- [ ] **PC-D10 binding after E3**
  - Recheck selected-arm Submit and Stage/Publish while an exact Home binding closes, including rejection of an unrelated unit and retention of every staged part. [L7074]
- [ ] **pc-d1 hosted History basis**
  - Recheck `undone_positions_refuse_cut_undone_across_reads_and_nested_restores`, `adapter_read_preserves_census_register_identity_across_restores` and `an_exact_adapter_read_proves_a_cold_restore_marker` in the same integration target. [L7108]
- [ ] **pc-d1 Home-only frame coordinates**
  - Recheck the focused static mutations for a physical LSN substituted for the signed version, skipped endpoint survival, and swallowed frame interpreter refusal during final qualification. [L7126]
- [ ] **PC-D18 Wave 3 · standing at the keeper Park**
  - Deployment qualification still owes inventory of legacy suspension and active quarantine rows, record reachability and expiry, private byte comparison, crash recovery at the Park CAS, and proof review of a receipt retry across a successor or pool publication. [L7191]
- [ ] **Small-batch Wave 3 · standalone bound and shard movement retirement**
  - Qualify the changed `TxBatch` schema identity and recapture any affected private record and public descriptor goldens. [L7232]
- [ ] **Small-batch Wave 3 · runtime escrow retirement**
  - Qualify the already-landed `62f9503f33` TxBatch byte cut against pre-cut logs and roots and recapture its goldens. [L7238]
- [ ] **Small-batch Wave 3 · Changes floors on the surviving line**
  - Qualify the rebound `version-time` controls for the raw-batch fallback and the positional-floor clamp. [L7254]
- [ ] **Small-batch Wave 3 · staging decision and release retirement**
  - Qualify the staging-root schema cut on replay, recovery and hosted golden recapture. [L7260]
- [ ] **PC-D18 Wave 3 · keeper Move fence**
  - Recheck source Park with a final admitted append, stale exact-head attempts, loss of the adoption and publication replies, same-destination ABA, quarantine before and after adoption, fired and unclaimed row deadlines, historical Fork and PrepareFork at the boundary, and prepared Attach at its selected child. [L7265]
- [ ] **PC-D18 Wave 3 · durable Resume selection**
  - Recheck the keeper-backed census, hosted Resume protocol validation, transient erase coverage and epoch retirement, and crash recovery at the Begin, Hot-seat and Complete CAS boundaries. [L7271]
  - Qualify the bounded annex control tag and private receipt bytes. [L7271]
- [ ] **PC-D18 Wave 3 · original Drop intake and custody**
  - Recheck the new route-proven departure control and adoption replay after a quarantine amendment. [L7285]
- [ ] **PC-D18 Wave 3 review · bounded head annex**
  - Qualify the 19-byte private prefix and the exact 238-byte maximum alongside the existing bounded annex goldens. [L7290]
- [ ] **PC-D18 Wave 3 review · losing Move recovery**
  - Qualify timed recovery from an open reservation with a recorded refusal, including control failover with a pending journal abort and release after the receipt expires for the caller. [L7303]
- [ ] **PC-D18 Wave 3 review · quarantine versus Move adoption**
  - Qualify authenticated keeper equivocation racing the adoption CAS, including ambiguous quarantine and adoption replies. [L7309]
  - Qualify the pc-d18 suspension, Move, Restore, Drop, terminal and declared-loss regressions through their hosted and writer entry points. [L7311]
- [ ] **PC-D18 Wave 3 · terminal evidence predecessor**
  - Rerun the affected keeper-tier, lifecycle census, row-deadline and adapter head-route terminal fixtures at qualification. [L7320]
- [ ] **PC-D18 Wave 3 · exact Resume seat replay**
  - Qualify replay across a lost keeper reply, Resume completion, and simultaneous seat attempts through Cell. [L7325]
- [ ] **PC-D18 Wave 3 · bounded keeper preparation and census**
  - Rerun the affected deploy IAM render and Terraform policy fixtures; verify retirement under a lost tag, ambiguous write reply and cancellation of private Restore. [L7330]
- [ ] **PC-D18 Wave 3 · Restore and roll seal inputs**
  - Recheck awake and cold Restore, keeper-backed private append, failed legal-hold cancellation, faulted reseal, and the recovered-append seat at final joined qualification. [L7340]
- [ ] **Erase B Wave 3 · founder declaration**
  - Rerun the focused founder-authority source mutants in the final phase. [L7345]
- [ ] **PC-D17 Wave 4 · keeper replay ceiling**
  - Qualify resumed keeper repair with the original ceiling during owner and range changes, and use the nested ceiling and vector-order comparisons as negative controls. [L7351]
- [ ] **Erase B Wave 3 · founder declaration inheritance**
  - Rerun the founder-authority inheritance mutation in the final phase. [L7355]
- [ ] **PC-D5 Wave 4 · shared index lifecycle rules**
  - Recheck the existing typed, SQL and embedded preparation, activation and Describe regressions at qualification. [L7359]
- [ ] **PC-D25 Wave 4 · persisted-family carrier freeze**
  - Qualify the startup matrix at adjacent and overlapping floors, including position-bound predecessor enrollment, exact-repeat and first-use cases, and protected root and log evidence across a floor advance. [L7367]
- [ ] **PC-D17 Wave 4 · historical keeper replay custody**
  - Qualify the `pool-feed` source controls for current-head substitution, selected history loss, bounded examination of excluded coordinates and original ceiling preservation. [L7379]
- [ ] **Erase B Wave 3 · founder declaration commissioning**
  - Rerun the founder-authority commissioning source mutation in the final phase. [L7389]
- [ ] **PC-D17 Wave 4 · indivisible row and Cell deliveries**
  - Qualify exact-framed Data Changes with and without seals, unary PoolWatch, PoolHeadReplay and both WatchSession commands with an oversized first item and a following item. [L7404]
  - Qualify the updated `test_hosted_change_pages_check_fragment_limits_and_same_commit_progress` source controls. [L7408]
- [ ] **PC-D5 Wave 4 · Watch diagnostic label**
  - Qualify an empty-label Prepare and Watch on the hosted Data route across a same-cut publication, a stale cursor, and cancellation of the watched stage. [L7420]
- [ ] **PC-D17 Wave 4 · filtered keeper prefix**
  - Rerun the rebound `pool-feed` controls for publishing a settled empty prefix, distinguishing an idle watermark from progress, and leaving the lost range at its original cursor. [L7425]
- [ ] **PC-D17 Wave 4 · pending keeper page cancellation**
  - Qualify cancellation during route discovery, Keeper page reads and expiry repair, and rerun the source controls for cancellation precedence and the held-wait resumption behavior. [L7430]
- [ ] **PC-D17 Wave 4 · keeper rollover and keyed Repartition**
  - Qualify the adapter projection to `PoolHeadReplayHistoryLoss` over the authorized intersection, and the keyed Data interest refusal before releasing an old-layout page. [L7435]
- [ ] **PC-D17 Wave 4 · stationary keeper page**
  - Qualify the source control that rejects publishing examined-but-stationary work as More. [L7440]
- [ ] **PC-D17 Wave 4 · ordered cursor pin**
  - Qualify the `change-feed` source controls for refusing above-head acknowledgements and settling older eligible acknowledgements without a record after an intervening forward acknowledgement. [L7446]
- [ ] **PC-D5 Wave 4 · maintenance stage time**
  - Qualify planning and job construction against the same root after a Beacon and restore. [L7490]
- [ ] **PC-D5 Wave 4 · census moment name**
  - Rerun the rebound admission, exact-before, funded-range and staged publication source controls during qualification. [L7496]
- [ ] **Erase B Wave 3 · installation Create authority**
  - Qualify installation Create on separate hosted Control and pool processes, including that Control choice of pool follows the member certificate and its committed founder entry opens at the birth writer. [L7514]
  - Qualify exact registration replay through the TLS handshake, the old and new Control contenders at the journal and class claim, and the corrupt roster and refresh-equality controls. [L7515]
- [ ] **PC-D5 Wave 4 · census exclusion from index stage gates**
  - Qualify the membership source mutants and malformed-page cases, and exercise exact provider misses and an exact key read that settles at the caller or key deadline. [L7522]
  - Qualify the route-journal placement mutants, a pool crossing refresh equality between admission I/O and selection, and balancing against an enumerated partial census. [L7526]
  - Qualify the DNS endpoint with a substituted same-pool member and equality at the earlier lease or publication cutoff after TLS. [L7529]
- [ ] **Land4 Wave 3 · retained trust admission**
  - Qualify real keeper histories at physical floors 9 and 11. [L7539]
  - Qualify crash and retry across an active floor advance and Park or Resume. [L7540]
  - Qualify the Node, Follower and Control ingress paths with a peer whose lease expires while its exact advertisement read is in flight. [L7542]
  - Qualify the membership source mutants, the Lean and Verus freshness bindings, the adapter PoolEnvelope Unavailable reply, and concurrent publication replacement. [L7545]
  - Qualify the wrong-node, wrong-writer and refresh-equality controls at the owner opening and the local-advertisement versus remote-publication access boundary. [L7548]
  - Qualify the wrong-node, wrong-writer and refresh-equality controls for the outbound `SealHandoff` frame. [L7552]
  - Qualify the post-TLS expiry and wrong follower role, node, cell and pool controls before adapter release. [L7555]
  - Qualify both outbound recovery paths with a delayed TLS handshake at publication and lease equality. [L7559]
  - Qualify a timeout during the Home census, a timeout on an enrollment continuation after a settled first page, and retry under the original rebuild identity. [L7562]
  - Qualify both Mover callers with a substituted same-pool member and equality at the selected lease and publication cutoffs after TLS. [L7565]
  - Qualify root rotation and lease expiry during the live-member check before dispatching an authorized retirement. [L7571]
  - Qualify repeated idle reconnects after slow Home I/O and claimed scope jobs with a substituted or expired writer candidate. [L7574]
- [ ] **Erase B Wave 3 · founder opening, CAS predecessor and recorded anchor rotation**
  - Qualify the exact refusal round trips for `rtdb-wire` and `rtdb-adapter-protocol`, the concurrent rotation and old-founder replay faults, and the pre-rule open without backfill. [L7582]
- [ ] **PC-D29 telemetry network projections**
  - Qualify configured HTTPS exporters against their pinned anchors, exact endpoint paths and response bounds, alongside the isolated plaintext development fixtures. [L7598]
- [ ] **PC-D27 Wave 4**
  - Exercise the written cutoff, bounded-window, rank comparator, complete-groups and cut-intent source mutants at qualification. [L7606]
- [ ] **PC-D29 terminal peer I/O**
  - Qualify the paired deadline under monotonic regression, wall rollback, a blocked read or flush, and a fresh handshake after renewal. [L7625]
- [ ] **PC-D29 server-authenticated membership gossip**
  - Qualify exact server identity mismatch before frame release, a presented intermediate that expires first, buffered expiry followed by a wall rollback, and a fresh handshake after renewal. [L7645]
- [ ] **Erase B Wave 3 · original dated-work carrier**
  - Verify that both Submit arms and condition-created work, staged custody and Publish, native writes, imports and inherited fresh uses share the admitted expiry. [L7658]
  - Verify that raising the founder bound or policy does not move an expiry, and that replay of a committed decision does not re-admit it. [L7658]
- [ ] **Erase B Wave 3 · E2 bucket recovery and E4 activation gate**
  - Qualify malformed and replayed challenges, stale routes, revoked Read, a missing committed object, and an ambiguous newer publication which must hold the client's effect. [L7669]
  - Qualify per-class independent current-image restart, the recovery window, restore through later closures, and worst-case physical key and issuance destruction in both regions. [L7683]
  - Qualify both concrete regional media at the canonical header bytes boundary, including create-only exact readback, altered bytes, wrong digest and recovery from the surviving region. [L7685]
  - Qualify a signed floor advancement during regional reads and a certificate retry while its stale create-only winner exists. [L7689]
  - Qualify backend create-only conflicts and ambiguous writes at both regional copies. [L7692]
  - Qualify refusal before exposure with swapped base images and replays whose later suffix masks an invalid base mark. [L7694]
  - Qualify the PC-D1 builder's exact coordinate opening on an offset fork and a declared-loss successor, and verify that an incomplete issuer interval or ineligible bucket prevents signing even if regional readbacks succeed. [L7695]
  - Exercise recovery of the original prepared successor after process loss, expiry while waiting for the keeper, local closure order, late accepted prefixes, and exact fenced append outcomes before release of source custody. [L7702]
  - Qualify exact cutoff expiry at the keeper after a previously admitted seal and before admission of any late group. [L7706]
- [ ] **Erase B Wave 3 · pending Replica transport**
  - Verify that every physical Replica copy stays owed and that no Purged receipt can be archived during the typed outage. [L7720]
- [ ] **PC-D30 Wave 4 · shared typed register locators**
  - Exercise the exact home issuer record reads and the account and PoolDomain absence-confirmation requests with the materialized policy. [L7741]
- [ ] **PC-D30 Wave 4 · pinned keeper fleet fixture**
  - Qualify those operations and hint publication under the fleet's actual principal and pinned image. [L7747]
  - Qualify first-view creation and hint-root provisioning under the actual fleet role. [L7750]
  - Verify that listing hints or directory prefixes is denied and a client GET on an unprovisioned zone returns typed storage denial. [L7750]
- [ ] **RG-833 whole-Cell recovery contract**
  - Production still requires the qualified independent witness, a barrier producer and shipping journal with concrete regional custody, live generation and exposure adapters, and the checked image installer that durably registers replacement custody and its signed birth. [L7762]
  - Qualify with the source Store directory and keepers unreachable, a partitioned or revived source writer, destruction during both inventory opening and import, a dropped fence or import reply, and commits above the coverage position while outbound effects wait. [L7763]
  - Regenerate and exercise the Bijection adapter against the three Cell recovery RPCs and the typed DeclaredLossBirth wire arm once the deployment is qualified. [L7765]
- [ ] **PC-D29 exact worker and cache channels**
  - Qualify worker and cache mutual TLS in the one-cell run, including a follower certificate, a shorter presented intermediate, certificate renewal across an idle cache connection, a worker address change while TLS waits, and a cache process change with the same cache lifetime and address before checkout and during a request. [L7772]
- [ ] **PC-D37 Wave 4 · private handoff hard cut**
  - Qualify a lost source fence reply, a lost successor reply, a head change between the successor's read and keeper compare, and the written exact-handoff source mutations. [L7779]
- [ ] **PC-D37 Wave 4 · exact segment due seating**
  - Qualify a definite missing current segment, an ambiguous keeper reply, and an annex or Home transition between the due's observation and the keeper compare. [L7784]
- [ ] **PC-D37 Wave 4 · planned handoff source cutoff**
  - Qualify a fence that settles after the caller cutoff. [L7789]
- [ ] **Erase B Wave 3 · surviving-witness recovery authority**
  - Qualify the same opened database certificate before and after the writer is fenced, rejection of a lost writer route as evidence, live Cell and family view movement, loss-fence or manifest mismatch, scoped reader expiry, bucket destruction and signed floor movement during the open. [L7801]
  - Exercise the active Control assembly against real partner-region material, the qualified witness and the settled loss journal, including definitive missing committed objects and ambiguous reads. [L7802]
- [ ] **Coordinated Logkeeper 0.22.0 repin (`ad94dcf1`)**
  - Verify both the root and bench lockfiles with Cargo under the pinned revision and verify that an RTDB release links injected-only `logkeeper-net/s3`. [L7808]
  - Qualify initial pool-directory creation and first signed view under the fleet role. [L7813]
  - Qualify against a live fleet that a node's refresh fails until each zone's keeper rewrites its v1 root as v2, then succeeds. [L7815]
  - Qualify the keeper's format-25 segment genesis and header vectors, segment wire D6, owner WAL `LKAOW2:` with store version 6, and the deliberate rejection of older head, segment and keeper store formats. [L7818]
  - Qualify on a hosted deployment that a `403 AccessDenied` on a keeper directory head, a control birth record and a pool signer key each surfaces as `rtdb.storage/permission-denied` with its operation and object and is not retried. [L7820]

## 9. Before deleting this file

Move these accepted limitations into their architecture records; they are design facts, not debt.

- [ ] SESSION-CLAIM-NARROW: a session write's `Guard::Unchanged` claim covers the whole database, so interactive transactions that read are effectively single-writer under concurrent write load; no narrower claim is known sound while the resolver's own DML reads are untracked (`rtdb_sql_interactive_conflict_total`) [L155].
- [ ] LOSS-GROWTH: a live descendant holds the predecessor's lineage manifest and loss link, so full disposal while descendants remain would need that history and erase provenance preserved independently of the predecessor [L128].

Bisect skip list for the final pass: these commits do not compile on their own.

- `3a79f27490` (pin Logkeeper c127a2ba, HEADS-v1) and `f6166de7f5` (FORMAT 89), until the seal evidence commit that follows them.
- `7b43db44ab` (pin Logkeeper c6d2447f, SCALE-v1) and `625cc16ab5` (pin Logkeeper 9646818f, SCALE-v1.1).
- `4319005144` (pin Logkeeper 20819c09); the `fix(log,db)` commit after it compiles.
- `eef2d6edbc` up to `462389a831`.
- `badab51ca1`; `b5cbc82656` fixes it.

[L12]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L12
[L17]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L17
[L21]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L21
[L26]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L26
[L30]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L30
[L33]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L33
[L36]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L36
[L40]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L40
[L43]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L43
[L47]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L47
[L51]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L51
[L55]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L55
[L59]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L59
[L64]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L64
[L68]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L68
[L72]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L72
[L76]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L76
[L80]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L80
[L88]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L88
[L92]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L92
[L96]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L96
[L100]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L100
[L106]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L106
[L110]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L110
[L116]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L116
[L117]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L117
[L118]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L118
[L119]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L119
[L120]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L120
[L121]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L121
[L122]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L122
[L123]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L123
[L125]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L125
[L126]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L126
[L127]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L127
[L128]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L128
[L131]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L131
[L135]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L135
[L138]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L138
[L140]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L140
[L141]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L141
[L144]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L144
[L155]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L155
[L158]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L158
[L159]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L159
[L216]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L216
[L342]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L342
[L344]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L344
[L345]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L345
[L370]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L370
[L1928]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L1928
[L1929]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L1929
[L2144]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L2144
[L2177]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L2177
[L2764]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L2764
[L2766]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L2766
[L4032]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L4032
[L4132]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L4132
[L4136]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L4136
[L4413]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L4413
[L4801]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L4801
[L4803]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L4803
[L4805]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L4805
[L4809]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L4809
[L4838]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L4838
[L4847]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L4847
[L4876]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L4876
[L4948]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L4948
[L4958]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L4958
[L5038]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5038
[L5083]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5083
[L5086]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5086
[L5099]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5099
[L5101]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5101
[L5105]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5105
[L5107]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5107
[L5111]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5111
[L5112]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5112
[L5144]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5144
[L5149]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5149
[L5155]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5155
[L5392]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5392
[L5530]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5530
[L5679]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5679
[L5698]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5698
[L5708]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5708
[L5756]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5756
[L5788]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5788
[L5892]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5892
[L5930]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5930
[L5937]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5937
[L5945]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5945
[L5946]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5946
[L5953]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5953
[L5954]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5954
[L5960]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5960
[L5965]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L5965
[L6020]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L6020
[L6021]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L6021
[L6212]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L6212
[L6234]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L6234
[L6241]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L6241
[L6470]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L6470
[L6487]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L6487
[L6533]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L6533
[L6614]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L6614
[L6650]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L6650
[L6852]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L6852
[L6888]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L6888
[L6948]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L6948
[L7040]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7040
[L7052]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7052
[L7074]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7074
[L7108]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7108
[L7126]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7126
[L7191]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7191
[L7232]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7232
[L7238]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7238
[L7254]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7254
[L7260]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7260
[L7265]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7265
[L7271]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7271
[L7285]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7285
[L7290]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7290
[L7303]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7303
[L7309]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7309
[L7311]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7311
[L7320]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7320
[L7325]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7325
[L7330]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7330
[L7340]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7340
[L7345]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7345
[L7351]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7351
[L7355]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7355
[L7359]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7359
[L7367]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7367
[L7379]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7379
[L7389]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7389
[L7404]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7404
[L7408]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7408
[L7420]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7420
[L7425]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7425
[L7430]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7430
[L7435]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7435
[L7440]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7440
[L7446]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7446
[L7490]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7490
[L7496]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7496
[L7514]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7514
[L7515]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7515
[L7522]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7522
[L7526]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7526
[L7529]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7529
[L7539]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7539
[L7540]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7540
[L7542]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7542
[L7545]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7545
[L7548]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7548
[L7552]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7552
[L7555]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7555
[L7559]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7559
[L7562]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7562
[L7565]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7565
[L7571]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7571
[L7574]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7574
[L7582]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7582
[L7598]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7598
[L7606]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7606
[L7625]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7625
[L7645]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7645
[L7658]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7658
[L7669]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7669
[L7683]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7683
[L7685]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7685
[L7689]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7689
[L7692]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7692
[L7694]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7694
[L7695]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7695
[L7702]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7702
[L7706]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7706
[L7720]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7720
[L7741]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7741
[L7747]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7747
[L7750]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7750
[L7759]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7759
[L7762]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7762
[L7763]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7763
[L7765]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7765
[L7772]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7772
[L7779]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7779
[L7784]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7784
[L7789]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7789
[L7801]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7801
[L7802]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7802
[L7808]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7808
[L7813]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7813
[L7815]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7815
[L7818]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7818
[L7820]: https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md?plain=1#L7820

## Incoming

- pc-d37 named-writer absence and exact recovery basis (slice 3).
  Run `cargo test --locked -p rtdb-cell --lib the_writers_own_advertisement_key_settles_its_named_absence`, `cargo test --locked -p rtdb-cell --lib a_renewal_after_the_listed_lease_defeats_the_summary_negative`, `cargo test --locked -p rtdb-cell --lib a_wake_of_a_head_another_node_writes_redirects_unless_the_exact_writer_is_absent` and `cargo test --locked -p rtdb-cell --lib an_absence_of_another_predecessor_or_writer_seals_nothing`.
  Run `cargo test --locked -p rtdb-cell --test lifecycle`, `cargo test --locked -p rtdb-cell --test declared_loss`, `cargo test --locked -p rtdb-cell --test lifecycle_cutover` and `cargo test --locked -p rtdb-host --features hosted --test cell a_killed_writers_acknowledged_write_is_served_by_the_node_that_fails_it_over` (the failover now settles on the expired exact advertisement of the bound writer node).
  Qualify SHARD's millisecond renewal trace (failed renewals at -1900 and -900, list at -10, publication at 0 with expiry 100 and refresh 2000, renewal at 50 to 3050, lookup at 150), an uncertified-miss provider, a read settling at its key or caller deadline, a lease live at read start that expires in flight, a writer added after enumeration, a head revision change between nomination and seal, ABA with the same writer key at a new epoch, a lost keeper response, and an unverifiable writer binding.
  Qualify the awake timer on a live remote writer (Done without a fence), an unresolved writer (NotYet), and this node's withdrawn handoff writer (reseal), and the receiving `SealAbsent` with a sibling provider failure. Run the `tenure-fences` source mutation controls for the new and rebound laws.

## RG-833 certified Cell projection

- `feat(keys): project each certified database with its live bucket end and witness time`: written and unrun `cargo test --locked -p rtdb-adapter-api --lib evidence::recovery_certificate::tests::wire_recovery_rejects_an_omitted_database_stale_chain_and_destroyed_or_expired_generation` and `cargo check --locked -p rtdb-keys -p rtdb-adapter-api -p rtdb-adapter-server -p rtdb-cell --tests`.
  The test checks that `VerifiedCellCut::certified` returns the manifest entry with the live window's bucket end and the verifying view's witness time, and refuses a database outside the cut.
  Before Control consumes it, map each certified database to Bijection's `VerifiedRecoveryCertificate` and check the bucket end against a changed class window and the witness time against an older view.

- E2 stays disabled until the final owner phase checks the Lean `RTDB.Erase.FamilyHead` model (`verification/rtdb/RTDB/Erase/FamilyHead.lean`) with its baseline, negative controls and reachability witnesses in `verification/cases/lean-FamilyHead.json`, qualifies the durable two-of-three witness in three independent regions with quorum-confirmed ReadIndex and no leader leases, and passes concrete runtime fault tests for a partitioned former leader and disk-loss rejoin under a newly committed voter identity.
- E4 stays disabled until the final owner phase checks the Lean `RTDB.Erase.FamilyHead` model (`verification/rtdb/RTDB/Erase/FamilyHead.lean`) with its baseline, negative controls and reachability witnesses in `verification/cases/lean-FamilyHead.json`.

- Written and unrun: `cargo test --locked -p rtdb-adapter-api --lib fenced_database_evidence_requires_the_exact_settled_loss_and_live_reader`.
  It covers the settled writer generation and the reader's exclusive expiry on the checked cut passed to the image verifier.

- `rtdb-deploy` build break, found by source review at `8664418e5c`: `decode_with_environment` in `rust/crates/deploy/src/config.rs` still matches `CloudObjects::Azure`, which 3fb80a9bb8 removed (`CloudObjects` now has only `S3`); eb3e6afbbe brought the match back on rebase.
  Remove the Azure branch and its `azure_managed_identity` helper in `rust/crates/deploy/src/secret.rs`, then run `cargo check --locked -p rtdb-deploy --all-targets` and `cargo test --locked -p rtdb-deploy` (unrun).

## Gate-fix PO-1 descriptor recapture

- The `placed-only-descriptors-frozen` source digests were recaptured for `catalog/proto/publication.proto` (8e2a8127ad, d6cdd3c827) and `tx/proto/outcome.proto` (d7a3fafeeb); no Cargo was run.
  Run `cargo test --locked -p rtdb-fold-persisted --lib never_placed_open_admits_the_pinned_schema_identities`: those base descriptor changes alter the schema IDs of the families whose closures import them (TxBatch, CatalogPublish and kin), so `open_schema_ids` in the same manifest is expected to need recapture from that test's output.
- Issuer never infers absence (lk-followup): run `cargo test --locked -p rtdb-identity-aws --lib registers` (`a_denied_point_read_is_the_definite_storage_denial_and_never_absence`, `only_the_providers_own_no_such_key_answer_reads_as_absence`), `cargo test --locked -p rtdb-identity-aws --lib a_denied_account_read_answers_the_caller_a_definite_storage_denial_before_signing`, `cargo test --locked -p rtdb-deploy --lib the_issuer` (`the_issuer_can_read_cell_accounts_and_control_cannot_delete_them`, `the_issuer_can_only_point_read_pool_domain_records`, `the_issuer_holds_no_list_grant_to_infer_a_records_absence`) and `cargo test --locked -p rtdb-deploy --lib each_roots_terraform_template_is_its_rendered_policy` (`aws/terraform/rtdb-cell/registers-policy.generated.json.tftpl` was (hand-edited to drop `FindMemberAccount` and `FindIssuerPoolDomain`); run `terraform test` in `aws/terraform/rtdb-cell` for `the_issuer_reads_home_membership_and_pool_domain_without_write_access`.
  Qualify on a hosted deployment that an issuance for an account or pool with no provisioned record answers 403 `rtdb.storage/permission-denied` and is not retried, and that the issuer role has no `s3:ListBucket`.
- Written and unrun: the Lean family-head activation model, which replaces the retired `FamilyHead.tla` gate for E2 and E4.
  Run `lake build RTDB.Erase` in `verification/rtdb` and the thirteen `lean-family-head*` cases in `verification/cases/lean-FamilyHead.json` through `python3 verification/run.py`.
  The baseline must prove every theorem, and each negative control must fail exactly its listed theorems while the reachability witnesses still hold.

## Erase B Wave 3 · surviving-witness public operator read

- Updated and unrun: `cargo test --locked -p rtdb-adapter-api --lib every_cell_rpc_travels_on_its_own_path`.
- Written and unrun: `cargo test --locked -p rtdb-host --features hosted --lib surviving_recovery_read_reaches_control_without_a_writer_and_reports_disabled`.
- Verify the client against the relayed descriptor and direct operator connection before enabling it.
- Run the descriptor inventory check with manifest-derived metadata and the active recovery assembly faults under the gate above.

## PC-D29 AWS credential and service composition (slice 1)

- Built: no. Every test below is written and unrun; the lockfile was edited by hand (`aws-credential-types` added to `rtdb-outbound`, `aws-config` removed from `rtdb-cloud-identity`, `aws-config` and `rtdb-outbound` removed from `rtdb-identity-issuer`). Verify with `cargo metadata --locked` and the bench lockfile.
- Run `cargo test --locked -p rtdb-identity-aws --lib network::tests` (closed selection decoding, secret redaction, refusal before any exchange, per-service regional scopes, ECS typed metadata exchange, failed metadata documents).
- Run `cargo test --locked -p rtdb-outbound --lib aws` and `cargo test --locked -p rtdb-cloud-identity --lib aws_monitor_refreshes_expiring_credentials_and_caches_fresh_ones`.
- Run `cargo test --locked -p rtdb-deploy --lib providers::tests` (local media through `Bound`, a cloud document without a credential selection refuses to bind, an invalid selector refuses decode), `cargo test --locked -p rtdb-deploy --lib logkeeper_key_wrap_uses_the_injected_pinned_transport` and the signed S3 parity fixtures in `providers::registers::iam_parity` (now over `register_spaces` with an explicit `AwsScope`).
- Run `cargo test --locked -p rtdb-host --features hosted,cloudwatch --lib a_cloudwatch_module_without_its_bound_aws_use_refuses_to_start` and `cargo test --locked -p rtdb-host --lib configured_cloudwatch_requires_its_compiled_backend`; build `rtdb-cli --features cloudwatch` and `rtdb-identity-issuer` (`bootstrap`).
- Verify that `aws-config` resolves without `credentials-process` in the release graph (`cargo tree -e features -i aws-config`), and qualify a real `profile` with a direct and a nested `credential_process` source: startup must refuse before any process spawns.
- Qualify initial acquisition and refresh for each selected source against real providers: ECS task role (`ecs`), EC2 IMDSv2 over IPv4 and IPv6, Lambda `supplied`, `web-identity` over the regional STS origin, and a `profile` with `source_profile`/`role_arn` and SSO over the configured `sts`, `portal.sso` and `oidc` origins. Confirm a failed branch never starts another provider.
- Qualify primary and recovery-region S3 and KMS clients against the launcher's generated origin list, including the recovery-history bucket and the replica key bucket, and CloudWatch `PutMetricData` from a node and a follower.
- Run the Terraform cell fixture asserting `export RTDB_AWS_CREDENTIALS=ecs` in the pool launcher and `RTDB_AWS_CREDENTIALS = "supplied"` on the issuer function.
- `feat(fence)!: key fence lineage by actor and caller-chosen lineage name` (fence-lineage lane).
  Run `cargo test --locked -p rtdb-typed fence::tests`, `cargo test --locked -p rtdb-tx a_fence_lineage_travels_in_the_canonical_request_and_scopes_the_fingerprint`, `cargo test --locked -p rtdb-tx an_ordered_fence_end_has_no_row_writes_and_replays_its_receipt`, `cargo test --locked -p rtdb-cell fences::tests`, `cargo test --locked -p rtdb-cell a_fence_register_rebuild_names_one_actor_and_one_lineage`, `cargo test --locked -p rtdb-writer one_principal_fences_under_independent_named_lineages`, `cargo test --locked -p rtdb-writer fence_`, `cargo test --locked -p rtdb-adapter-server protocol::fences`, `cargo test --locked -p rtdb-adapter-server a_submit_names_a_valid_fence_lineage_exactly_when_it_writes_a_fence`, `cargo test --locked -p rtdb-adapter-server tenure_fence_submit_carries_claims_and_returns_committed_noop_values`, and `cargo check --locked` for every crate whose `Submit` or `SubmitRequest` literals gained `fence_lineage` (adapter-api, adapter-server, cell, conformance, typed-memory, host tests, tx, typed, writer).
  Run `dev/lint-vocabulary.sh` (invokes cargo metadata).
  Qualify that a fence-writing request's canonical bytes start with the `\xffrtdb.fence-lineage.v1\0` prefix and every other request's bytes and fingerprints are unchanged against the N = 1 goldens.

- Firing re-evaluate refusal, written and unrun. Run `cargo test --locked -p rtdb-adapter-server retired_reaction_sources_require_reevaluation_after_a_definite_refusal`, `cargo test --locked -p rtdb-tx every_declared_receipted_refusal_preserves_its_code_and_context`, and the wire error codec and keyed firing refusal mutation controls.
- C cursor retained delivery, written and unrun. Run `cargo test --locked -p rtdb-ffi c_cursor_`, `cargo test --locked -p rtdb-ffi ffi_batch_survives_statement_cursor_and_database_close`, and `ShellTests.test_ffi_retained_release_mutants`.

## PC-D29 OIDC issuer-bound exchange (slice 3)

- Built: no. Run `cargo test --locked -p rtdb-auth --lib issuer_exchange_tests` (pinned discovery; a discovered endpoint outside the issuer scope refused at open before any secret; admitted endpoints keep the issuer TLS).
- Rerun the existing OIDC regressions unchanged in behaviour: `cargo test --locked -p rtdb-flight-sql --lib auth::tests`, `cargo test --locked -p rtdb-host --features hosted --test native` (OIDC refresh) and the Authz OIDC active-proof and validity suites.
- Qualify against a real issuer the exact discovery, token, introspection, UserInfo, JWKS and device exchanges over the composed `External` grant.
- Written and unrun: `cargo test --locked -p rtdb-host --test catalog sql_timers_and_counters_hide_other_databases` and `cargo test --locked -p rtdb-host --test health node_wide_http_metrics_require_control_on_the_system_database`.
- Updated and unrun: `cargo test --locked -p rtdb-host --test session authorization_relations_require_read_on_the_system_database`.

### Cell head tenant non-disclosure

- Updated and unrun: `cargo test --locked -p rtdb-adapter-cell default_closed_heads_hide_unprovisioned_databases_from_routes_and_sealed_reads` compares absent, unprovisioned and denied births at route and sealed-read admission.
## S3E deletion

- Passed in the Writer lib run at `1abe3ce1ab`: `a_page_between_two_restores_uses_frame_ten_for_owner_time` checks the retained frame and decoded `owner_complete_through` across the restores.
- Passed in the same run: `a_base_installation_refuses_a_child_with_an_inherited_placed_catalog` and `a_first_open_refuses_a_placed_schema_admitted_only_in_the_tail`.
- Passed in the Database lib run at `1abe3ce1ab`: `a_followed_reader_refuses_a_placed_held_manifest`.
- `only_a_same_pool_unseated_opening_can_reach_owner_time` passed in the Cell lib run at `1abe3ce1ab`.
  Both hosted idle-owner regressions passed as recorded under P6 above.
- Passed in the Log crate run at `7962a7747b`: `retired_placement_evidence_is_refused_in_both_head_scope_envelopes`.
- Passed in the Writer lib run at `1abe3ce1ab`: `a_certified_fork_is_refused_by_the_single_log_lifecycle`.
- Passed in the Log crate run at `7962a7747b`: `a_framed_retired_parent_certificate_refuses_typed`.
- Passed in the Tx lib run at `e8181989b8`: `a_frozen_placed_effect_is_refused_before_replay` and `retired_anchor_and_hold_receipt_namespaces_are_refused_without_placed_effects`.
- The retained wire fixture `an_encoded_owner_share_with_retired_routed_receipts_refuses_before_replay` passed at `941d6d8b96`.
- Written and unrun in S3E (`5dc3964398`): `cargo test --locked -p rtdb-cell --lib a_retired_scope_job_is_refused_without_claiming_its_invitation`.
  Its replacement in `56a0133088`, `retired_scope_and_router_markers_refuse_at_queue_selection`, passed in the Cell lib run at `1abe3ce1ab`.
- Passed in the same run: `the_loss_record_refuses_a_retired_certificate` and `the_single_log_receipt_refuses_retired_restore_members`.
- Passed in the History crate run at `7962a7747b`: `aligned_frame_coordinates_refuse_retired_stream_bits_and_controls`.
- Passed in the Fold Persisted crate run at `7962a7747b`: `base_head_open_and_checkpoint_refuse_retired_family_sections`.
- S3E's `retained_placed_purge_progress_refuses_under_its_authenticated_address` was superseded by `ce74b16f27`.
  Its successor `progress::tests::retired_progress_cannot_supply_a_rewrite_or_settlement_fact` passed in the Erasure lib run at `e8181989b8`.
- `cargo test --locked -p rtdb-adapter-api --lib retired_placed_openings_refuse_before_prost_discards_them` passed at `ce3cb4b0ed`.
- Passed in the Writer lib run at `1abe3ce1ab`: `the_loss_tail_refuses_a_signed_placed_operation_on_the_home_stream`.

- C3 Lean qualification passed with the pinned Lean 4.35.0: `cd verification/rtdb && lake build RTDB.Repr.HomeFlush RTDB.Multi.IdleCover RTDB.Multi.MarkerBasis RTDB.Writer.Window RTDB.Repr.All RTDB` (323 jobs).
  IdleCover and MarkerBasis used deprecated rewrite theorem names at `237c2b8129`.
  The build completed after updating those references to `ite_eq_left` and `ite_eq_right`.
- The never-placed Writer runtime comparison completed for `c5a9606b11` and `e8181989b8`.
  At `7962a7747b`, the four committed fixture blobs match `c5a9606b11` and the Fold Persisted tests `a_never_placed_catalog_writes_the_unmasked_format`, `a_schema_page_that_places_no_table_keeps_its_bytes` and `catalog_page_and_root_keys_preserve_persisted_bytes` passed.
  The independent format-27 immediate-input comparison passed as recorded under Revision R A1 above.
  Both Writer captures were deterministic across the four workloads.
  The requests, all 21 encoded native transaction replies, all frame metadata and keyring unit names, and all 25 Store unit names were byte-identical.
  Of 37 normalized frame payloads, 25 differ only at schema IDs.
  Four of 25 stored catalog objects differ at the same schema IDs and the SHA-256 reference to the affected register page.
  Recompiling the five descriptor closures at `c5a9606b11`, S3E output `5dc3964398`, and `e8181989b8` attributes every observed change to the independently landed History marker format `414dcd99ee` and ordered staging lease `39918c1c8a`.
  Substituting exactly the five source-derived IDs and the recomputed register-page digest left zero byte differences.
  The qualification status records the archive-local build ports and digests.
  Set `s3e_before_tree` to an absolute path for a checkout at `c5a9606b11` and `s3e_after_tree` to an absolute path for the qualification checkout.
  The deterministic Writer harness compares requests, frames, keyring unit names and Store units.
  The archive instrumentation captures the native receipt through the production protobuf mapping and encoder as well.

  ```sh
  s3e_byte_captures=$(mktemp -d)
  mkdir "$s3e_byte_captures/before" "$s3e_byte_captures/after"
  (cd "$s3e_before_tree" && RTDB_N1_CURRENT="$s3e_byte_captures/before" cargo test --locked -p rtdb-writer --lib a_capture_is_deterministic) &&
  (cd "$s3e_after_tree" && RTDB_N1_CURRENT="$s3e_byte_captures/after" cargo test --locked -p rtdb-writer --lib a_capture_is_deterministic) &&
  diff -ru "$s3e_byte_captures/before" "$s3e_byte_captures/after"
  ```

  The Log and History crate runs at `7962a7747b` passed the two empty v15 scope slots, the restore opening `restored_record_opening_binds_header_digest_hides_record_salt_and_rejects_extra_bytes`, and the aligned frame admission regressions.
  Verify the original Mark protocol with the idle-owner mutation controls below and the same-pool writer and hosted tests above.
- The following 14 focused mutation tests passed in the deletion lane and passed again in qualification at `7962a7747b`.
  Thirteen unchanged test names passed at `32ea9055bc`, and the ordered-lease successor `test_home_stage_lease_admits_renews_and_lapses_at_ordered_time` passed at the same revision.

  ```sh
  cd verification/rtdb &&
  python3 -E -B -m unittest \
  shell_gate.ShellTests.test_s3e_refuses_retired_artifacts_before_interpreting_them \
  shell_gate.ShellTests.test_n1_idle_floor_mutants \
  shell_gate.ShellTests.test_idle_owner_time_floor_mutants \
  shell_gate.ShellTests.test_single_log_owner_archive_mutants \
  shell_gate.ShellTests.test_owner_single_log_refuse_never_placed \
  shell_gate.ShellTests.test_owner_single_log_evidence_mutants \
  shell_gate.ShellTests.test_owner_archive_uses_only_sealed_sources_and_a_certified_cell_window \
  shell_gate.ShellTests.test_held_answer_lifetime_and_authentication \
  shell_gate.ShellTests.test_a_fence_read_captures_the_committed_head_and_current_incarnation \
  shell_gate.ShellTests.test_idle_owner_service_binds_no_listener_of_its_own \
  shell_gate.ShellTests.test_idle_owner_admission_reads_no_clock \
  shell_gate.ShellTests.test_a_decided_write_applies_only_after_its_index_reads_are_prefetched \
  shell_gate.ShellTests.test_home_stage_lease_admits_renews_and_expires_at_witnessed_time \
  shell_gate.ShellTests.test_home_replay_cannot_append_an_idle_marker
  ```

- The deletion review reported 175 failures and 7 skips across 816 tests with `cd verification/rtdb && python3 -B shell_gate.py --selftest`.
  It found 56 failures shared with the pre-S3E run, 12 surviving mutants in nine tests, and stale controls.
  The review's plain `cd verification/rtdb && python3 -B shell_gate.py` run reported 18 missing laws, including the stale R103 discovery refusal binding.
  The law repair restored the eight base bindings and the R103 report binding, retired placed controls and updated the controls for the code still present.
  On the law repair checkout, the same commands went from 178 to 52 selftest failures and from 18 to 16 plain-gate failures.
  The remaining failures predate S3E.
  At `af4ae3ebc6`, after gate-debt's repairs, qualification checked 356 plain shells and ran 783 self-test cases with zero failures and seven pinned Logkeeper skips.
  The persisted-name check at the same revision reported no findings.
  At `237c2b8129`, qualification again checked 356 plain shells and ran all 785 self-test cases, with 778 passing, zero failures, and seven skips.
  The persisted-name check used fresh locked Cargo metadata and exited successfully with zero rejected disappearances and six newly discovered names.

### s3e judgement

- P5's restored witness eligibility is the approved D3 delta from rv-p5 finding 1.
  The frame at 21 survives restores at 20 and 40, and frame 11 falls in the first restore's undone interval.
  The page's time and witness use signed frame 10, which changes `owner_complete_through`.
- Before first Place, P3 changed the placed owner counter response when `Stream` had folded.
  This placed behavior is GONE-WITH-MECHANISM.
- D2 retains the Home ordinal and the wrong-hint error text and kind.
  The public owner hint and wrong-hint response cover an existing never-placed request.


- S3E judgement (D2): keep `ERROR_KIND_CONFLICT_SHARD_LATE = 98` and `rtdb.shard/late`.
  The ordinary writer sets the same append admission deadline for a cursor pin and can reach that refusal.
  Public `PlaceReply.owner_hint` was an implicit scalar zero for Home and is reserved.
- D2 retains both native anchor fields because the single-log transaction path writes anchor-addressed receipts.
  Its recovery looks up the same anchor.
- D2 retains TxBatch `Effect.binding_premise=15`.
  The aligned candidate emits it for binding admission and the aligned fold reads it.

## pc-d1 Home evidence extraction

- `cold_park_archives_exact_evidence_before_the_head_is_sealed` passed in the Writer lib run at `1abe3ce1ab`.
  The test compares the checked live lookup with writer evidence and the archived copy of the original frame and seal.
### K11 E3 purge progress

- Passed in the Fold Persisted crate run at `7962a7747b`: `retired_purge_admissions_each_select_the_unsupported_catalog`.
- `only_a_placed_catalog_family_is_refused_at_selection` passed in the Writer lib run at `1abe3ce1ab`.

- `retired_progress_cannot_supply_a_rewrite_or_settlement_fact` passed in the Erasure lib run at `e8181989b8` for authentic retired fact kinds and a retired field with both empty and populated values.
- `a_claims_window_and_a_settled_disposal_read_back_and_an_older_claim_decodes_without_a_window` passed in the same run for the Home claim bytes and disposal evidence.
- The same run passed all seven `receipt::tests` for the surviving family receipt, including staging, disposal and recovery outcomes.

## pc-d1 retained basis opening

- Written and unrun: `cargo test --locked -p rtdb-history --lib basis::tests`.
- Written and unrun: `cargo test --locked -p rtdb-embedded --lib embedded_basis_fork_and_restore_agree_on_surviving_restore_endpoints`.
- Recheck the existing missing-entry and retirement fixtures with `cargo test --locked -p rtdb-embedded --lib embedded_fork_and_restore_refuse_an_unregistered_cut` and the embedded read and retention suites during qualification.
## PC-D11 Wave 2 Home publication cleanup

- `cargo test --locked -p rtdb-writer --lib lease_cutoff_uses_the_earlier_held_and_proposed_deadline`
- `cargo test --locked -p rtdb-writer --lib publish_requires_every_staged_leg_live_at_its_grant`
- `cargo test --locked -p rtdb-writer --lib staged_payload_retirement_respects_the_home_root_and_writer_epoch`
- `cargo test --locked -p rtdb-writer --lib publish_rejects_an_unreadable_home_part_without_settling_its_stock`
- `cargo test --locked -p rtdb-adapter-server --lib stage_echoes_the_closed_reference_from_the_original_part`
- The source mutation cases for Home lease cutoff, staging custody, and reaction admission were updated and remain unrun under resume brief items 31 and 33.
### Explicit tenant provisioning · birth, publication and admission

- Written and unrun: `cargo test --locked -p rtdb-adapter-server tenant_disposition_requires_a_valid_restricted_audience`, `cargo test --locked -p rtdb-adapter-server scoped_tls_chain_can_open_an_interest_only_for_its_verified_tenant_member` and `cargo test --locked -p rtdb-adapter-cell default_closed_heads_hide_unprovisioned_databases_from_routes_and_sealed_reads`.
- Updated and unrun: `cargo test --locked -p rtdb-host --features hosted --lib control_genesis_commissions_the_configured_id_and_refuses_a_replacement` and `cargo test --locked -p rtdb-host --features hosted --lib admin_create_provisions_the_kernel_only_on_the_commissioned_database`.
- Updated and unrun: `cargo test --locked -p rtdb-host --test config the_retired_unprovisioned_attachment_flag_is_rejected` and `cargo test --locked -p rtdb-database missing_tenant_access_denies_by_default_and_explicit_grants_take_priority`.
- Written or updated and unrun: `cargo test --locked -p rtdb-host --features hosted --lib hosted_create_requires_cell_wide_recover_and_the_chain_creator_can_read_its_birth`, `cargo test --locked -p rtdb-cell --lib birth_placement_peers_require_the_canonical_tenant_audience`, `cargo test --locked -p rtdb-cell --test lifecycle_cutover two_phase_fork_prepares_without_name_and_attach_binds_and_records_disposition`, and `cargo test --locked -p rtdb-deploy a_control_config_carries_the_exact_genesis_database_id_name_and_pool`.
- Updated and unrun: `cargo test --locked -p rtdb-host --features hosted --test sealed_changes family_subject_scan_finds_a_parked_child_binding_for_root_erasure`.
- At final qualification also run the Terraform `commissioned_databases_publish_the_ids_and_routes_passed_to_control` scenario and the updated static mutation controls.

## pc-d1 Home checkpoint opening

- Written and unrun: `cargo test --locked -p rtdb-fold-persisted --lib retained_home_root_requires_the_same_physical_position_as_its_publication`.
- Updated and unrun: `cargo test --locked -p rtdb-fold-persisted --lib offset_head_and_loss_births_record_the_checkpoint_version`.
  Verify the distinct frontier and LSN, rejection of a wrong checkpoint digest, and reuse of a settled birth after its source leaves the selectable inventory.
### K11 E3 family inventory and ledger

- Run `cargo test --locked -p rtdb-fold-persisted --lib a_sealed_entry_with_retired_fields_refuses_before_advancing_the_mark` for the sealed ledger cut.
- Run `cargo test --locked -p rtdb-erase-ledger --lib masking_mark::tests` for the exact Home mark format, monotonicity and rejection before a legacy register can advance.
- Run `cargo test --locked -p rtdb-erasure --lib progress::tests::a_claims_window_and_a_settled_disposal_read_back_and_an_older_claim_decodes_without_a_window` for all prior member classes surviving a retry.
- Run `cargo test --locked -p rtdb-erasure --lib a_router_surface_requires_a_retirement_from_the_owner_after_the_erase_for_every_model` and the existing retained-root, family receipt and R97 floor qualification.
- Recapture the typed single-log erase ledger golden after removal of the formerly populated routing-anchor field. The Tx protobuf, bulk object names and Home masking mark bytes retain their current formats.

## pc-d1 signed Home boundaries

- Updated and unrun: `cargo test --locked -p rtdb-log --lib a_signed_frame_binds_its_version_to_its_own_log_position`.
  Exercise a valid Home proof at unequal logical and physical coordinates and reject the wrong database, position and version.
- Recheck adoption and archive retirement with `cargo test --locked -p rtdb-host --features hosted --test cell` for the move that preserves its floor and `cargo test --locked -p rtdb-erasure --lib a_collection_receipt_requires_the_physical_prefix_under_its_version`.
- Recheck original receipt evidence and retry through park and rewind with `cargo test --locked -p rtdb-writer --lib cold_park_archives_exact_evidence_before_the_head_is_sealed` and `cargo test --locked -p rtdb-writer --lib an_exact_restore_cut_below_the_history_floor_is_retired`.

- Updated and unrun: `cargo test --locked -p rtdb-host --features hosted --test cell a_pool_move_creates_the_destination_with_the_committed_floor`.
  Check the adopted boundary's version and physical LSN against the original signed proof.
### K11 E3 Home erase due work

- Run `cargo test --locked -p rtdb-writer --lib router_retirement_keeps_the_unsharded_due_encoding` and `cargo test --locked -p rtdb-writer --lib scope_due_denies_retired_job_kinds`.
- Run `cargo test --locked -p rtdb-cell --lib retired_scope_and_router_markers_refuse_at_queue_selection` and `cargo test --locked -p rtdb-cell --lib a_home_router_retirement_is_one_due_per_erase_and_fires_at_the_issuer`.
- Run `cargo test --locked -p rtdb-cell --lib a_router_retirement_waits_for_issuer_coverage_and_judged_landings` and `cargo test --locked -p rtdb-cell --lib hold_close_rearms_the_existing_scope_marker_and_keeps_the_member_payload`.

### PC-D15 Home retirement preparation

- Run `cargo test --locked -p rtdb-erasure --lib settlement_visits_sealed_successors_before_every_recorded_object`.
- Run `cargo test --locked -p rtdb-erasure --lib a_record_that_retires_an_object_it_also_adds_keeps_it_and_settles` and the existing foreign-retirement-record, shared reach, retained birth and disposal coverage cases.

### PC-D10 binding after E3

- Written and unrun: `cargo test --locked -p rtdb-typed --lib exact_generation_selectors_keep_distinct_closure_digests_and_raise_the_floor`.
- Updated and unrun: `cargo test --locked -p rtdb-adapter-server --lib stage_echoes_the_closed_reference_from_the_original_part`.
- Recheck selected-arm Submit and Stage/Publish while an exact Home binding closes, including rejection of an unrelated unit and retention of every staged part.

### pc-d3 principal decision visibility

- Written and unrun: `cargo test --locked -p rtdb-auth --lib decision_write_coverage_is_independent_of_protected_read_access`.
- Recheck native guard and tracked SQL decision regressions with `cargo test --locked -p rtdb-host --test session_serving native_decisions_refuse_unreadable_versions_and_occ_conflicts` and `cargo test --locked -p rtdb-host --test flight a_labelled_principals_tx_status_finds_its_own_write`.

### pc-d3 native labelled receipt projection

- Updated and unrun: `cargo test --locked -p rtdb-host --test flight a_labelled_principals_tx_status_finds_its_own_write` for the public position on fresh writes, exact retry, guard-only Transact and TxStatus under the same authenticated namespace.

### pc-d3 capability root observation

- Written and unrun: `cargo test --locked -p rtdb-trust --lib a_capability_observation_keeps_the_root_and_log_versions_from_one_snapshot`.
- The `scoped-delivery` mutation checks for a split snapshot, unchecked leaf-root generation and expiry equality remain unrun.

### pc-d3 PlaceCensus footprint admission

- Updated and unrun: `cargo test --locked -p rtdb-host --test flight retained_place_census_guards_submit_and_publish_over_grpc` and `cargo test --locked -p rtdb-host --test flight stamped_submit_publish_and_erase_answer_the_admitted_cut_and_mask`.
- The `place-census` footprint admission and exact birth mutation checks remain unrun.

### pc-d3 native attachment refusal after ordering

- Written and unrun: `cargo test --locked -p rtdb-session --lib native_reply_failure_preserves_the_reason_and_leaves_prior_use_unknown` and `cargo test --locked -p rtdb-wire --lib a_native_receipt_reply_can_refuse_delivery_without_losing_its_outcome_effect`.
- The targeted omission mutation is written and unrun. The commit-to-reply host race and exact-recovery matrix are owed with the common AnswerRelease cutover.

### pc-d3 immutable native admission entry

- Updated and unrun: `cargo test --locked -p rtdb-host --test flight protecting_rows_requires_the_read_protected_right_in_the_delegated_leaf` and `cargo test --locked -p rtdb-host --test authz_noninterference database_read_permit_checks_full_capability_target`.
- The updated labelled receipt host test and the rebound F2, change-feed and final attachment mutations remain unrun.
### pc-d1 hosted History basis

- Written and unrun: `cargo test --locked -p rtdb-history --lib restored_record_opening_binds_header_digest_hides_record_salt_and_rejects_extra_bytes` and `cargo test --locked -p rtdb-history --lib restored_section_round_trips_and_refuses_zero_predecessor_or_absent_fields`.
- Written and unrun: `cargo test --locked -p rtdb-fold-persisted --lib hosted_basis_uses_marker_commit_and_independent_retention_coordinates` and `cargo test --locked -p rtdb-fold-persisted --lib snapshot_reopen_preserves_the_time_intervals_of_evicted_restores`.
- Written and unrun: `cargo test --locked -p rtdb-host --test session_serving hosted_as_of_restore_interval_agrees_across_read_fork_and_reopened_history`. Recheck `undone_positions_refuse_cut_undone_across_reads_and_nested_restores`, `adapter_read_preserves_census_register_identity_across_restores` and `an_exact_adapter_read_proves_a_cold_restore_marker` in the same integration target.
- Recheck `cargo test --locked -p rtdb-fold-persisted --lib a_pinned_root_opens_at_the_exact_version_below_it`, `cargo test --locked -p rtdb-log --lib sealed_restore_round_trips_with_siblings_and_refuses_trailing_or_malformed_bytes` and `cargo test --locked -p rtdb-tx --lib restored_control_fields`.
- The source mutations in `hosted-history-basis`, `restorable-floor`, `restore-scales`, `registered-retained-roots` and the rebound version and receipt shells remain unrun. Final qualification includes the cold and awake Keeper fence census comparison on the same prefix, exact restore receipt retry after restart, and the full History proof and coverage matrix.
- E2 recovery mounting still requires the authenticated KeyHome closure-chain head, dated bucket-key qualification, and the admitted regional loss and recovery window, all mounted at recovery entry.
## PC-D14 recovery slot retirement

- Written and unrun: `cargo test --locked -p rtdb-log --lib recovery_slots_retire_only_for_the_acknowledged_segment_and_database`.
- At final qualification also run `cargo test --locked -p rtdb-log --lib segment_shipping_checks_the_fence_and_preserves_exact_ciphertext` and `cargo test --locked -p rtdb-writer --lib collector_resume_cannot_delete_a_key_while_writer_drop_is_refused_as_needed`.

## pc-d2 founder administrative settlement

- Written and unrun: `cargo test --locked -p rtdb-cell --lib a_founder_retry_recovers_the_first_raise_after_lost_ack_and_a_second_raise` and `cargo test --locked -p rtdb-tx --lib founder_authority`.
- The founder CAS and scope omission mutations are written and unrun. Run their focused shell self-tests and the vocabulary and persisted-registry checks at qualification.

### pc-d1 Home-only frame coordinates

- Written and unrun: `cargo test --locked -p rtdb-log --lib home_search_refuses_opaque_frames_after_authenticating_them`.
- Updated and unrun: `cargo test --locked -p rtdb-log --lib a_signed_frame_binds_its_version_to_its_own_log_position`.
- Recheck the focused static mutations for a physical LSN substituted for the signed version, skipped endpoint survival, and swallowed frame interpreter refusal during final qualification.
## S3E retired due selection

- Passed in the Cell lib run at `1abe3ce1ab`: `a_retired_erase_key_does_not_strand_a_home_deadline_on_rebuild_or_repair`.
  The fixture seeds the predecessor PurgeLog time-index key alongside a Home deadline in bucket `0111`.
  It exercises cold rebuild, repair, armed-deadline paging and firing, and checks that the retired generation stays unclaimed.
- `time_index_distinguishes_retired_erase_keys_from_malformed_keys` passed in the same run.
  Recheck the existing direct payload controls with `cargo test --locked -p rtdb-cell --lib retired_payloads_refuse_before_relocation_move_wait_or_claim` and `cargo test --locked -p rtdb-cell --lib retired_scope_and_router_markers_refuse_at_queue_selection`.

### pc-d1 recorded Head time and archive refusal

- Updated and unrun: `cargo test --locked -p rtdb-fold-persisted --lib hosted_basis_uses_marker_commit_and_independent_retention_coordinates` also covers a checked cold Head whose time is absent or differs from the inherited point.
- Written and unrun: `cargo test --locked -p rtdb-writer --lib archive_evidence_refuses_an_authenticated_retired_frame`.
- The cold and awake Keeper-fence census comparison and the focused mutations for substituting folded time and swallowing authenticated archive refusal remain unrun.
- Passed in the same run: `repair_advances_past_a_full_page_of_retired_invitations`.
  The second page resumes after a full retired-only page in the same summary revision and returns the Home invitation.

### pc-d11 Wave 3 · publication movement

- `cargo test --locked -p rtdb-wire publication_movement_round_trips_one_code_and_each_cause`
- `cargo test --locked -p rtdb-writer publish_refuses_a_foreign_database_before_key_classification`
- `cargo test --locked -p rtdb-writer publish_requires_every_staged_leg_live_at_its_grant`
- `cargo test --locked -p rtdb-host --test flight staged_publication_stays_invisible_and_retries_publish_and_abandon_over_grpc`

### pc-d11 Wave 3 · ordered staged-lease time

- `cargo test --locked -p rtdb-writer an_ordered_lease_lapse_at_equality_survives_reopen`
- `cargo test --locked -p rtdb-writer publish_requires_every_staged_leg_live_at_its_grant`
- `cargo test --locked -p rtdb-fold-persisted history::staging`
- The descriptor cut needs joint golden recapture and qualification.
## pc-d2 T1 receipt expiry after settlement

- Written and unrun: `cargo test --locked -p rtdb-cell --lib a_founder_raise_returns_its_installed_outcome_when_the_watermark_overtakes_its_cas` and `cargo test --locked -p rtdb-cell --lib a_pool_move_keeps_its_recorded_outcome_across_receipt_expiry`.
- Written and unrun: `cargo test --locked -p rtdb-cell --lib expiry_while_finalizing_a_missing_lifecycle_receipt_is_indeterminate`, `cargo test --locked -p rtdb-cell --lib expired_key_retry_is_refused_and_not_redispatched_even_across_stale_watermark_race`, and `cargo test --locked -p rtdb-cell --lib a_prepared_fork_is_adopted_before_its_first_route_is_published`.
- The source mutation controls for the post-CAS and post-publication expiry rechecks, exact expired-Move recovery, and indeterminate expiry are written and unrun.
  At qualification run `ShellTests.test_founder_edits_use_the_verified_cas_predecessor`, `ShellTests.test_administrative_move_settles_under_its_selected_route`, and `ShellTests.test_expiry_keeps_recorded_outcomes_and_marks_unresolved_prior_use` in `verification/rtdb/shell_gate.py`.
### pc-d1 time-based holds across restore

- Written and unrun: `cargo test --locked -p rtdb-host --test session_serving a_time_pin_inside_an_undone_interval_keeps_the_floor_at_the_restore_cap`.
- Updated and unrun: `cargo test --locked -p rtdb-fold-persisted --lib hosted_basis_uses_marker_commit_and_independent_retention_coordinates` and `cargo test --locked -p rtdb-fold-persisted --lib snapshot_reopen_preserves_the_time_intervals_of_evicted_restores`.
- Rebound and unrun: `cargo test --locked -p rtdb-fold-persisted --lib a_time_selector_includes_the_last_tied_version_on_an_offset_stream` and `cargo test --locked -p rtdb-host --test session_batches a_version_is_placed_at_the_batch_that_wrote_it_not_at_a_later_record_sharing_its_time`.
- Written and unrun: `(cd verification/rtdb && python3 -B -m unittest shell_gate.ShellTests.test_time_holds_share_as_of_selection_and_clamp_at_the_restore_cap shell_gate.ShellTests.test_hosted_basis_authenticates_the_interval_and_applies_both_floors shell_gate.ShellTests.test_system_time_does_not_fall_with_versions_and_may_tie shell_gate.ShellTests.test_shared_batch_time_ports_stay_on_the_version_line)`.

### pc-d11 Wave 3 · retained release records

- `cargo test --locked -p rtdb-writer restore_preserves_surviving_abandon_and_records_its_own_staging_release`
- `cargo test --locked -p rtdb-writer protected_staging_abandons_or_erases_only_the_retired_part_keys`
- `cargo test --locked -p rtdb-writer publication::directory`
- `cargo test --locked -p rtdb-wire staging_release_round_trips_position_cap_and_bytes`
- `cargo test --locked -p rtdb-wire retained_release_unverifiable_round_trips_its_position`
- `cargo test --locked -p rtdb-fold-persisted history::staging`
- The staged-root descriptor cut needs joint golden recapture and qualification, including the hosted restore and erase paths.
## PC-D18 Wave 3 · Resume intake

- `cargo test --locked -p rtdb-adapter-cell resume_replays_without_a_fresh_head_read_and_binds_the_original_scope_and_time` was written and left unrun.
- `cargo test --locked -p rtdb-cell resume_retires_writer_epoch_separately_from_head_version_and_seats_before_complete` and `cargo test --locked -p rtdb-cell a_suspended_database_refuses_serving_wakes_and_resumes_at_its_head` remain unrun after the Resume port cutover.
- The standing and suspension source controls keep the verified-cut and successor-seat obligations at the internal head revision.

## PC-D18 Wave 3 · standing at the keeper Park

- Written and unrun: `cargo test --locked -p rtdb-log --lib a_controlled_park_selects_the_standing_at_the_epoch_ending_seal`, `cargo test --locked -p rtdb-log --lib bounded_annex_has_238_bytes_with_every_section_present`, and `cargo test --locked -p rtdb-log --lib bounded_annex_opens_large_neutral_state_and_rejects_a_swapped_control_kind`.
- Updated and unrun: `cargo test --locked -p rtdb-cell --lib logical_census`, `cargo test --locked -p rtdb-cell --lib a_due_row_deadline`, `cargo test --locked -p rtdb-cell --test lifecycle_cutover an_applied_restore_replays_its_unfinished_receipt_after_suspension`, and the focused host and adapter scoped-delivery regressions.
- Rebind the `standing`, `suspension`, `scoped-delivery`, `row-deadline-head`, `terminal-successor`, `pool-feed`, and `tenure-fences` controls to the keeper head.
- The independent Cell suspension table and its deadline, census, scope and disposal ports are gone by design.
  The retired table's extent, matching retry and epoch-floor obligations belong to head standing and desk settlement.
- Deployment qualification still owes inventory of legacy suspension and active quarantine rows, record reachability and expiry, private byte comparison, crash recovery at the Park CAS, and proof review of a receipt retry across a successor or pool publication.
- The keeper-backed census Move regression now exercises Suspend, blocked serving wake, Resume and a second Suspend before adoption. Run `cargo test --locked -p rtdb-cell --lib logical_census_preserves_suspension_identity_totals_and_census_register_across_a_pool_move`.

### pc-d11 Wave 3 · joined reaction edits

- `cargo test --locked -p rtdb-host --test flight both_publication_verbs_commit_keyed_layout_and_program_head_at_one_cut`
## PC-D18 Wave 3 · Restore and PrepareFork receipt plans

- Written and unrun: `cargo test --locked -p rtdb-cell --lib restore_and_prepare_fork_reuse_the_durable_plan_after_an_unsettled_dispatch`.
- Updated and unrun: `cargo test --locked -p rtdb-cell --test lifecycle_cutover an_applied_restore_replays_its_unfinished_receipt_after_suspension` and `cargo test --locked -p rtdb-cell --test lifecycle_cutover two_phase_fork_prepares_without_name_and_attach_binds_and_records_disposition`.
- Source obligations retain the original authorized kept child and fork expiry, and require Restore replay to use its original marker LSN independently of the current head.

## PC-D18 Wave 3 · terminal envelope selection

- Updated and unrun: `cargo test --locked -p rtdb-log --lib a_terminal_end_rejects_a_keeper_retry_over_a_newer_annex`, `cargo test --locked -p rtdb-log --lib a_split_freezes_the_fired_root_and_fences_an_inflight_row_deadline_publication`, and `cargo test --locked -p rtdb-adapter-cell heads_refuses_a_retired_head_without_refusing_other_databases`.
- The scoped-register regression opens the selected envelope after the successor CAS and verifies a newer annex invalidates the first predecessor.
- The End's bounded annex names the original envelope. Existing receipt and retention custody still hold the versioned evidence projection.
## Small-batch Wave 3 · retired due time-index entries

- Written and unrun: `cargo test --locked -p rtdb-cell --lib a_retired_erase_key_does_not_strand_a_home_deadline_on_rebuild_or_repair` and `cargo test --locked -p rtdb-cell --lib rebuild_refuses_and_preserves_a_malformed_time_index_key`.
- Run `test_retired_due_admission_precedes_queue_mutants` during static mutation qualification, including removal of the tagged delete.

## PC-D18 Wave 3 · exact route admission for Move peers

- Updated and unrun: `cargo test --locked -p rtdb-cell --lib class_relocation_is_fenced_by_source_generation_and_work_identity`.
- Written and unrun: `cargo test --locked -p rtdb-cell --lib a_terminal_source_settles_the_move_loser_and_releases_its_admission`.
- The route journal shell binds peer adoption and source cleanup to the same destination admission identifier. The desk records the selected terminal loser before releasing its exact hold.
## Small-batch Wave 3 · projected History floors

- Written and unrun: `cargo test --locked -p rtdb-fold-persisted --lib hosted_basis_uses_marker_commit_and_independent_retention_coordinates`, `cargo test --locked -p rtdb-fold-persisted --lib a_time_selector_includes_the_last_tied_version_on_an_offset_stream`, and `cargo test --locked -p rtdb-history --lib a_version_bound_advances_through_overlapping_undone_intervals`.
- Run `test_projected_time_floor_uses_the_first_surviving_version` and `test_hosted_basis_authenticates_the_interval_and_applies_both_floors` during static mutation qualification.

## PC-D18 Wave 3 · Resume seating confirmation

- Written and unrun: `cargo test --locked -p rtdb-cell --lib resume_reports_the_installed_writer_epoch`.
- Recheck `cargo test --locked -p rtdb-cell --lib resume_retires_writer_epoch_separately_from_head_version_and_seats_before_complete` and the real keeper suspension and Resume path in `logical_census_preserves_suspension_identity_totals_and_census_register_across_a_pool_move`.
## Small-batch Wave 3 · standalone bound and shard movement retirement

- Written and unrun: `cargo test --locked -p rtdb-tx --lib a_retired_bound_movement_cannot_decode_as_a_mutation`, `cargo test --locked -p rtdb-adapter-api --lib retired_shard_movement_is_refused_before_relay`, and `cargo test --locked -p rtdb-wire --lib a_retired_shard_movement_kind_decodes_as_unknown`.
- Updated and unrun: `cargo test --locked -p rtdb-writer --lib single_log_owner_pages_use_home_and_finish_a_partial_commit_before_advancing` and `cargo test --locked -p rtdb-tx --lib adapter::tests::bounds`.
- Run `test_retired_shard_movement_leaves_reserved_wire_numbers_and_bound_authority` during static mutation qualification.
- Qualify the changed `TxBatch` schema identity and recapture any affected private record and public descriptor goldens.

## Small-batch Wave 3 · runtime escrow retirement

- Written and unrun: `cargo test --locked -p rtdb-typed --lib a_declared_total_parent_refuses_retired_restatement_bytes`.
- Updated and unrun: `cargo test --locked -p rtdb-fold-persisted --lib catalog::pressure`, `cargo test --locked -p rtdb-budget --lib escrow::bound`, and `cargo test --locked -p rtdb-tx --lib adapter::tests::bounds`.
- Qualify the already-landed `62f9503f33` TxBatch byte cut against pre-cut logs and roots and recapture its goldens.

## Small-batch Wave 3 · typed noninterference by label and place

- Updated and unrun: `cargo test --locked -p rtdb-host --test authz_noninterference hidden_label_and_place_rows_do_not_change_wire_observations`.
- Retest the shared fixture with `cargo test --locked -p rtdb-host --test authz_noninterference hidden_only_inserts_leave_scoped_ranked_score_bytes_identical`.
## PC-D18 Wave 3 · Drop and declared-loss evidence

- Written and unrun: `cargo test --locked -p rtdb-cell --lib drop_brackets_the_end_seal_writes_drop_evidence_and_a_retry_finishes_the_standing_seal` and `cargo test --locked -p rtdb-cell --lib declared_loss_waits_the_quiet_window_births_the_successor_then_ends_the_lost_database`.
- Updated and unrun: `cargo test --locked -p rtdb-log --lib a_crash_after_append_recovers_only_the_roots_bound_to_the_exact_frame` and `cargo test --locked -p rtdb-log --lib a_row_deadline_reservation_accepts_only_the_entire_exact_keeper_group`.
- Qualification owes ambiguous and lost native quorum replies, orphan envelope reachability, original receipt retention through binding disposal, private record goldens, and the focused terminal and Drop shell mutations.

## Small-batch Wave 3 · Changes floors on the surviving line

- Written and unrun: `cargo test --locked -p rtdb-database --lib a_changes_floor_inside_an_undone_interval_reports_the_restore_marker`.
- Updated and unrun: `cargo test --locked -p rtdb-database --lib a_changes_floor_keeps_the_first_retained_version_at_a_tie` and `cargo test --locked -p rtdb-fold-persisted --lib a_time_selector_includes_the_last_tied_version_on_an_offset_stream`.
- Qualify the rebound `version-time` controls for the raw-batch fallback and the positional-floor clamp.

## Small-batch Wave 3 · staging decision and release retirement

- Written and unrun: `cargo test --locked -p rtdb-fold-persisted --lib replay_refuses_a_renewal_omitting_its_recorded_cutoff` and `cargo test --locked -p rtdb-writer --lib staging_release_retirement_is_bounded_and_stops_before_the_history_floor`.
- At qualification run the unexecuted `test_staged_renewal_refuses_an_omitted_cutoff` and `test_staging_release_retirement_preserves_the_floor_and_retry_window` source mutants.
- Qualify the staging-root schema cut on replay, recovery and hosted golden recapture.
## PC-D18 Wave 3 · keeper Move fence

- Written and unrun: `cargo test --locked -p rtdb-log --lib keeper_move_freezes_head_writes_at_both_pools_and_preserves_the_cut` and `cargo test --locked -p rtdb-log --lib head_publication_keeps_the_fenced_predecessors_exact_cut`.
- Updated and unrun: `cargo test --locked -p rtdb-cell --lib logical_census_preserves_suspension_identity_totals_and_census_register_across_a_pool_move`.
- Recheck source Park with a final admitted append, stale exact-head attempts, loss of the adoption and publication replies, same-destination ABA, quarantine before and after adoption, fired and unclaimed row deadlines, historical Fork and PrepareFork at the boundary, and prepared Attach at its selected child.

## PC-D18 Wave 3 · durable Resume selection

- Written and unrun: `cargo test --locked -p rtdb-cell --lib resume_keeps_its_order_across_a_seat_failure_and_a_lost_completion`, `cargo test --locked -p rtdb-cell --lib resume_reopens_the_keeper_seat_after_losing_its_installation_reply`, and `cargo test --locked -p rtdb-cell --lib resume_refuses_a_seat_other_than_its_selected_epoch`.
- Written and unrun: `cargo test --locked -p rtdb-log --lib keeper_resume_seats_only_its_selected_predecessor_and_keeps_standing_through_the_hot_seal`.
- Recheck the keeper-backed census, hosted Resume protocol validation, transient erase coverage and epoch retirement, and crash recovery at the Begin, Hot-seat and Complete CAS boundaries. Qualify the bounded annex control tag and private receipt bytes.

### PC-D18 Wave 3 · Move directory admission

- Recheck `cargo test --locked -p rtdb-cell --lib logical_census_preserves_suspension_identity_totals_and_census_register_across_a_pool_move`. The updated regression also asserts typed refusal for scoped Heads and serving-epoch inspection at the source fence.
- Qualification owes source-departure disclosure after route trimming, late covered answers through the shared release permit, and due claim handoff while the route publishes.

### PC-D18 Wave 3 · original Drop intake and custody

- Written and unrun: `cargo test --locked -p rtdb-adapter-cell --lib drop_reopens_the_original_plan_after_the_binding_is_gone`.
- Recheck `cargo test --locked -p rtdb-cell --lib completed_storage_disposal_retires_timers_and_marks`, `cargo test --locked -p rtdb-cell --lib register_disposal_refuses_a_database_whose_head_does_not_prove_its_drop`, and `cargo test --locked -p rtdb-log --lib seal_hot_verifies_declared_loss_against_predecessor_end_before_becoming_hot`.
- Record reachability and disposal with missing or corrupted selected control evidence remain runtime qualification obligations.

- Updated and unrun: `cargo test --locked -p rtdb-cell --lib a_keeper_move_fence_refuses_fresh_terminal_seal_before_staging_evidence`.
- The serialized synthetic `TerminalDecision::Moved` variant is gone by design. Recheck the new route-proven departure control and adoption replay after a quarantine amendment.

## PC-D18 Wave 3 review · bounded head annex

- Written and unrun: `cargo test --locked -p rtdb-log --lib bounded_annex_has_238_bytes_with_every_section_present` and the `test_bounded_head_annex_rejects_an_oversized_prefix` source mutants.
- Qualify the 19-byte private prefix and the exact 238-byte maximum alongside the existing bounded annex goldens.

## PC-D18 Wave 3 review · suspension annex guard

- Written and unrun: `cargo test --locked -p rtdb-cell --lib an_annex_edit_can_carry_only_the_suspension_selected_by_park` and the `test_annex_only_standing_write_cannot_install_a_suspension` source mutant.

## PC-D18 Wave 3 review · explicit Move adoption

- Updated and unrun: `cargo test --locked -p rtdb-log --lib keeper_move_freezes_head_writes_at_both_pools_and_preserves_the_cut` and the rebound Move predecessor, carried cut and birth-evidence source mutants.

## PC-D18 Wave 3 review · losing Move recovery

- Written and unrun: `cargo test --locked -p rtdb-cell --lib due_recovery_releases_a_recorded_move_loser_without_a_client_retry` and the `test_move_recovery_requires_the_durable_loser_and_its_due` source mutants.
- Qualify timed recovery from an open reservation with a recorded refusal, including control failover with a pending journal abort and release after the receipt expires for the caller.

## PC-D18 Wave 3 review · quarantine versus Move adoption

- Written and unrun: `cargo test --locked -p rtdb-cell --lib a_recorded_quarantine_cancels_only_the_unadopted_move` and `cargo test --locked -p rtdb-cell --lib quarantine_winning_the_adoption_race_settles_the_move_receipt`.
- Written and unrun: the `test_quarantine_cancels_only_the_unadopted_move` source mutants.
- Qualify authenticated keeper equivocation racing the adoption CAS, including ambiguous quarantine and adoption replies.

- pc-d18 explicit seals at Logkeeper contract 0.15.0 (`b8e3de174d85e9fec783cf6e76b539ff9c6e236c`).
  Run `cargo test --locked -p rtdb-log --lib prepared_park`, `cargo test --locked -p rtdb-log --lib keeper_resume_seats_only_its_selected_predecessor_and_keeps_standing_through_the_hot_seal`, `cargo test --locked -p rtdb-log --lib a_terminal_end_`, and `cargo test --locked -p rtdb-log --lib a_rebound_seal_envelope_refuses_changed_annex_bytes`.
  Qualify the pc-d18 suspension, Move, Restore, Drop, terminal and declared-loss regressions through their hosted and writer entry points.
  Replay the pinned Logkeeper envelope conformance and the `seal-evidence`, `terminal-successor`, `seat-roll`, `row-deadline-head` and pinned `logkeeper-restorable-floor` mutation controls.
  Run the build, static vocabulary and dependency/proof qualification at the final paired pins.

## PC-D18 Wave 3 · terminal evidence predecessor

- Written and unrun: `cargo test --locked -p rtdb-log --lib a_terminal_end_requires_the_exact_tag_and_selected_evidence`.
- Rerun the affected keeper-tier, lifecycle census, row-deadline and adapter head-route terminal fixtures at qualification.

## PC-D18 Wave 3 · exact Resume seat replay

- Updated and unrun: `cargo test --locked -p rtdb-log --lib keeper_resume_seats_only_its_selected_predecessor_and_keeps_standing_through_the_hot_seal`.
- Qualify replay across a lost keeper reply, Resume completion, and simultaneous seat attempts through Cell.

## PC-D18 Wave 3 · bounded keeper preparation and census

- Written and unrun: `cargo test --locked -p rtdb-log --lib many_park_resume_cycles_retain_only_the_current_seal_preparation` and `cargo test --locked -p rtdb-log --lib prepared_park_cut_is_immutable_and_bound_to_its_transition_and_annex`.
- Rerun the affected deploy IAM render and Terraform policy fixtures; verify retirement under a lost tag, ambiguous write reply and cancellation of private Restore.
- Updated and unrun: `cargo test --locked -p rtdb-deploy logkeeper_heads_are_read_created_and_swapped_only_within_the_nodes_domain` includes the pool follower annex grant.

## PC-D18 Wave 3 · Restore and roll seal inputs

- Written and unrun: `cargo test --locked -p rtdb-log --lib a_private_restore_seals_and_rolls_under_its_own_turn`, `cargo test --locked -p rtdb-log --lib resume_seat_reopens_the_preparation_bound_to_the_restore_input` and `cargo test --locked -p rtdb-log --lib prepared_park_cut_is_immutable_and_bound_to_its_transition_and_annex`.
- Rerun `cargo test --locked -p rtdb-log --lib a_seal_retries_across_an_annex_raise_and_a_raise_retries_across_a_roll`.
- At Logkeeper `681f2dd25140391b55d9a25f736ac8c73dd5338e`, run `cargo test --locked --test log a_reseal_exhausts_its_attempts_under_annex_churn` and `cargo test --locked --test log -- register_input`.
- Run the seal and reseal source mutations and dependency proof qualification in the final verification phase.
- The advisory vocabulary check remains owed because it invokes Cargo.
- Recheck awake and cold Restore, keeper-backed private append, failed legal-hold cancellation, faulted reseal, and the recovered-append seat at final joined qualification.

## Erase B Wave 3 · founder declaration

- Written and unrun: `cargo test --locked -p rtdb-cell --lib founder_authority` covers trust-root substitution, signing-key substitution, key scope, and the existing exact raise outcome regressions.
- Rerun the focused founder-authority source mutants in the final phase.

## PC-D17 Wave 4 · keeper replay ceiling

- Written and unrun: `cargo test --locked -p rtdb-host --features hosted --lib keeper_owner_feed_replay_refuses_substituted_nested_and_inverted_ceilings_before_io`.
- Written and unrun: `cargo test --locked -p rtdb-pool-feed --lib replay_pages_stop_at_the_sampled_cursor_after_an_append` and `cargo test --locked -p rtdb-adapter-cell --lib pool_head_replay_repairs_only_through_the_sample_then_the_watch_resumes`.
- Qualify resumed keeper repair with the original ceiling during owner and range changes, and use the nested ceiling and vector-order comparisons as negative controls.
## Erase B Wave 3 · founder declaration inheritance

- Written and unrun: `cargo test --locked -p rtdb-cell --lib a_loss_successor_reads_the_live_founder_bound_after_its_parent_is_disposed` and `cargo test --locked -p rtdb-tx --lib founder_birth_and_stale_work_raise_keep_the_signed_identity`.
- Rerun the founder-authority inheritance mutation in the final phase.
## PC-D5 Wave 4 · shared index lifecycle rules

- Written and unrun: `cargo test --locked -p rtdb-index --lib lifecycle::tests`.
- Recheck the existing typed, SQL and embedded preparation, activation and Describe regressions at qualification.
- Written and unrun: the rebound `section-coverage` and `index-prefetch` mutation controls for preserving the admitted counts, the exclusive deadline and each dialect's stage requirement.
- The vocabulary advisory remains owed because it invokes Cargo.

## PC-D25 Wave 4 · persisted-family carrier freeze

- Written and unrun: `cargo test --locked -p rtdb-fold-persisted --lib an_empty_checkpoint_keeps_the_exact_eager_batch_admission`.
- At the freeze revision record the generated exact fence edit and floor IDs, then compare the runtime descriptor pins and canonical dedicated-turn, trust-only, Stage, reaction and receipt bytes against the dispatch result.
- Qualify the startup matrix at adjacent and overlapping floors, including position-bound predecessor enrollment, exact-repeat and first-use cases, and protected root and log evidence across a floor advance.
## PC-D20 Wave 4 · shared signed slice geometry

- Written and unrun: `cargo test --locked -p rtdb-tx --lib text_slice_sections_match_primary_winners_through_repair_and_compaction` checks the inclusive cut across tied system times, exact file-repair bytes, independent source admission, expiry equality, and compaction after a second partial overwrite.
- Qualify signed SQL apply and repair with `cargo test --locked -p rtdb-fold-persisted --lib index::sql::tests` and the existing embedded signed section controls with `cargo test --locked -p rtdb-embedded --lib memory::tests` in the qualification lane.
- Run `ShellTests.test_signed_slice_replacement_mutants` in the final source-mutation pass. It covers inclusive overlap, retracting only an intersection, and reasserting unchanged fragments.
- The full retained-source provenance, covered-absence, corpus activation and settlement parity obligations remain open in the PC-D20 implementation status.

## PC-D17 Wave 4 · historical keeper replay custody

- Written and unrun: `cargo test --locked -p rtdb-host --features hosted --lib keeper_owner_feed_replay_cannot_substitute_a_current_head_for_a_selected_transition`.
- Rerun `cargo test --locked -p rtdb-pool-feed --lib continuous_changes_before_gap_are_delivered_first_then_reset` and `cargo test --locked -p rtdb-adapter-cell --lib pool_head_replay_delivers_the_changes_before_a_gap_as_more_then_refuses_only_the_lost_range`.
- Qualify the `pool-feed` source controls for current-head substitution, selected history loss, bounded examination of excluded coordinates and original ceiling preservation.

## PC-D5 Wave 4 · shared live and overlay source selection

- Extended and unrun: `cargo test --locked -p rtdb-fold-persisted --lib a_staged_index_cannot_publish_or_activate_over_an_uncovered_live_prefix`.
- At qualification, run `cargo test --locked -p rtdb-fold-persisted --lib a_partially_indexed_live_segment_repairs_before_the_read_nets_it`.
- Written and unrun: the rebound `section-coverage` mutations for inclusive source boundaries, shared coverage and repair selection, and missing overlay evidence.
## Erase B Wave 3 · founder declaration commissioning

- Updated and unrun: `cargo test --locked -p rtdb-host --features hosted --lib control_genesis_commissions_the_configured_id_and_refuses_a_replacement` asserts the selected birth has its signed undeclared bound, an exact commissioning replay keeps the declaration, and a conflicting identity has none.
- Rerun the founder-authority commissioning source mutation in the final phase.

## PC-D25 Wave 4 · typed transaction batches

- Written and unrun: `cargo test --locked -p rtdb-tx --lib a_trust_batch_opens_its_exact_singleton_bytes_as_an_untimed_observation` and `cargo test --locked -p rtdb-tx --lib a_trust_batch_folds_the_scoped_observation_without_an_application_receipt`.
- Updated and unrun: `cargo test --locked -p rtdb-tx --lib transaction_entries_use_one_schema_and_refuse_a_retired_descriptor`, `cargo test --locked -p rtdb-tx --lib transact::tests`, and `cargo test --locked -p rtdb-tx --lib decide::tests`.
- Hosted qualification owes the writer's queue, deadline, append and recovery regressions around a trust observation next to application writes.

## PC-D25 Wave 4 · current-only named pin framing

- Written and unrun: `cargo test --locked -p rtdb-value --lib a_matching_identity_under_another_family_is_refused_before_the_schema_check` and `cargo test --locked -p rtdb-fold-persisted --lib a_cursorless_history_pin_requires_its_exact_current_descriptor`.
- The named-pin replacement requirement still needs the witness-selected replacement qualification, including a signed pin held at the old exact cut and an unresolved original opening that blocks activation.
## PC-D17 Wave 4 · indivisible row and Cell deliveries

- Round 3 oversized-item regressions are written and unrun. Run `cargo test --locked -p rtdb-adapter-protocol --lib positioned_page_counts_a_fragmented_before_and_put_projection_once_at_byte_equality`, `cargo test --locked -p rtdb-adapter-protocol --lib hosted_changes_bound_count_and_bytes_inside_one_commit`, `cargo test --locked -p rtdb-adapter-server --lib positioned_change_reply_checks_delivery_count_and_shared_image_bytes`, and `cargo test --locked -p rtdb-adapter-cell --lib oversized_first_cell_change_is_alone_or_refused_at_its_keeper_position`.
- Qualify exact-framed Data Changes with and without seals, unary PoolWatch, PoolHeadReplay and both WatchSession commands with an oversized first item and a following item.
- Run the written change-feed and pool-feed packing and definite-refusal source mutations in qualification.
- The new positioned refusal payloads are included in the unrun `cargo test --locked -p rtdb-adapter-protocol --lib every_reason_and_verb_sets_a_non_unspecified_effect_and_round_trips_through_status`.

- Qualify the updated `test_hosted_change_pages_check_fragment_limits_and_same_commit_progress` source controls.

## Erase B Wave 3 · operator declaration entry

- Written and unrun: `cargo test --locked -p rtdb-cell --lib lowering_a_declared_bound_replays_its_typed_refusal_after_a_later_raise`, `cargo test --locked -p rtdb-wire --lib every_decision_leaf_round_trips_on_its_own_error_kind`, and `cargo test --locked -p rtdb-value --lib decision_leaves_keep_their_family_category_and_take_no_automatic_retry`.
- Written and unrun: `cargo test --locked -p rtdb-cell --lib founder_raise_requires_the_exact_revision_and_stamped_key_shape`.
- Updated and unrun: `cargo test --locked -p rtdb-host --features hosted --lib admin_create_provisions_the_kernel_only_on_the_commissioned_database` checks the same-cell mTLS operator read, exact repeat, successful raise and typed lowering over the peer channel.

## PC-D5 Wave 4 · Watch diagnostic label

- Written and unrun: `cargo test --locked -p rtdb-adapter-server --lib watch_selector_`.
- Written and unrun: the Watch selector mutations in `section-coverage` for the label bounds, exact matching, cursor binding and validation before routing.
- Qualify an empty-label Prepare and Watch on the hosted Data route across a same-cut publication, a stale cursor, and cancellation of the watched stage.

## PC-D17 Wave 4 · filtered keeper prefix

- Written and unrun: `cargo test --locked -p rtdb-pool-feed --lib filtered_keeper_prefix_advances_before_the_next_ranges_gap`.
- Rerun the rebound `pool-feed` controls for publishing a settled empty prefix, distinguishing an idle watermark from progress, and leaving the lost range at its original cursor.

## PC-D17 Wave 4 · pending keeper page cancellation

- Written and unrun: `cargo test --locked -p rtdb-pool-feed --lib cancellation_releases_a_pending_keeper_page_read`.
- Qualify cancellation during route discovery, Keeper page reads and expiry repair, and rerun the source controls for cancellation precedence and the held-wait resumption behavior.

## PC-D17 Wave 4 · keeper rollover and keyed Repartition

- Written and unrun: `cargo test --locked -p rtdb-pool-feed --lib sampled_keeper_split_or_merge_without_rollover_evidence_keeps_the_gap` and `cargo test --locked -p rtdb-row-deadlines --lib a_keyed_feed_guard_requires_resampling_after_a_repartition_split_or_merge`.
- Qualify the adapter projection to `PoolHeadReplayHistoryLoss` over the authorized intersection, and the keyed Data interest refusal before releasing an old-layout page.

## PC-D17 Wave 4 · stationary keeper page

- Written and unrun: `cargo test --locked -p rtdb-pool-feed --lib examined_keeper_page_with_an_unchanged_cursor_refuses_once`.
- Qualify the source control that rejects publishing examined-but-stationary work as More.

## PC-D17 Wave 4 · ordered cursor pin

- Extended and unrun after the SHARD round 3 ruling. Run `cargo test --locked -p rtdb-writer --lib a_cursor_pin_clamps_retention_at_its_acknowledged_commit_after_reseat` for retries below and at the raised floor, unchanged keeper position and fixed deadline, and lapse of both retries.

- Qualify the `change-feed` source controls for refusing above-head acknowledgements and settling older eligible acknowledgements without a record after an intervening forward acknowledgement.

## PC-D5 Wave 4 · catalog file section references

- Extended and unrun: `cargo test --locked -p rtdb-maintenance --lib a_sidecar_publishes_all_runs_once_and_clears_the_file_failure` checks both advertised runs, wrong-projection and wrong-generation decoys, and equality at the generation boundary.
- Updated and unrun: the hosted search fixtures open the same run selection as serving and compaction. Qualify `cargo test --locked -p rtdb-host --features hosted --test search compaction_publishes_each_trie_with_its_signed_search_section` and `cargo test --locked -p rtdb-host --features hosted --test search a_missing_signed_search_section_is_repaired_inside_the_capture`.
- Written and unrun: the `ordered-packs` mutations for loss of either component of the run key, the `section-coverage` partial compaction input mutant, and the `pin-floor` generation equality and rebound missing-run controls.
## Erase B Wave 3 · ordered binding references

- Extended and unrun: `cargo test --locked -p rtdb-tx --lib a_publication_part_checks_condition_and_fallback_rows_against_its_cell` compares Submit, Stage descriptor and Stage custody over every binding intent in both arms and condition-created units.
- Run `ShellTests.test_stage_registration_keeps_the_subject_and_cell_of_each_eligible_row` in the final mutation pass, including the missing descriptor reference and truncated carrier controls.
## S3-R11 Q1 Wave 3 · typed row prefixes

- Written and unrun in `fix(read): derive row visibility from the admitted prefix`: `cargo test --locked -p rtdb-fold-persisted --lib empty_applied_head_and_exact_read_the_whole_row_fold` and `cargo test --locked -p rtdb-fold-persisted --lib exact_prefix_on_a_timed_fold_only_caps_a_recorded_time`.
- Qualify `cargo test --locked -p rtdb-cell --lib the_placed_handle_reports_the_writer_epoch_and_confirmed_basis` and the five existing Q1 Flight regressions in the `rtdb-host` `flight` target, including `cargo test --locked -p rtdb-host --test flight query_ticket_keeps_an_empty_cut_and_the_original_clock`.
- Also qualify the reopened Session read, scoped Native read, and SQL side-index consumers of the typed selected cut alongside the Fold Persisted regressions. Run the `test_admitted_rows_keep_history_time_and_the_row_fold_boundary` source mutants in the shell selftest during qualification.

## PC-D34 Wave 3 · original-key settlement after a speculative generation ends

- Written and unrun: `cargo test --locked -p rtdb-writer --lib a_queued_` covers retained replay in a queued group and joining the pending decision before its append publishes.
- Written and unrun: `cargo test --locked -p rtdb-writer --lib a_serial_submit_replays_an_applied_receipt_after_its_basis_ends`, `cargo test --locked -p rtdb-writer --lib a_basis_from_another_incarnation_takes_no_position_and_emits_no_decided`, and `cargo test --locked -p rtdb-writer --lib a_shared_writer_refuses_dedicated_turn_admission_only_after_receipt_comparison`.
- Written or updated and unrun: `cargo test --locked -p rtdb-host --features hosted --test flight a_data_submit_replays_an_ended_basis_without_a_published_snapshot`, `cargo test --locked -p rtdb-host --features hosted --test flight a_speculative_submit_streams_decided_and_refuses_a_basis_from_before_erasure`, and `cargo test --locked -p rtdb-host --features hosted --test flight a_speculative_erase_on_an_open_scoped_submit_stream_rechecks_suspension`.
- Updated and unrun: `cargo test --locked -p rtdb-adapter-protocol --lib every_reason_and_verb_sets_a_non_unspecified_effect_and_round_trips_through_status`.
- Run `ShellTests.test_an_ended_submit_basis_cannot_preempt_original_key_settlement` and the rebound `adapter-erase`, `reservation-order`, `staged-publication` and `suspension` mutation controls in final qualification.

## PC-D34 Wave 4 · private write candidates

- Written and unrun. Run `cargo test --locked -p rtdb-writer --lib an_expired_reservation_leaves_the_published_prefix_and_footprints_intact` for lapse equality, no reserved key or footprint and same-generation reuse of the unallocated position.
- Updated and unrun. Run `cargo test --locked -p rtdb-writer --lib withdrawing_an_observed_suffix_ends_its_generation`, `cargo test --locked -p rtdb-writer --lib witnessed_write_grant_advances_only_after_position_validation` and `cargo test --locked -p rtdb-writer --lib a_planned_entry_carries_its_grants_version_and_the_append_checks_its_position_holds_it`.
- Run the written mutation controls in `group-commit`, `reservation-order`, `scoped-erase`, `window-pending`, `witnessed-assignment`, `funded-clock-range` and `timed-global` in the authorized qualification lane.

## Erase B Wave 3 · founder declaration at birth

- Written and unrun: `cargo test --locked -p rtdb-tx --lib a_declared_founder_bound_is_signed_at_the_initial_revision`.
- Updated and unrun: `cargo test --locked -p rtdb-adapter-protocol --lib create_decodes_placement_and_preserves_wire_and_verb_refusals`, `cargo test --locked -p rtdb-host --features hosted --lib hosted_create_requires_cell_wide_recover_and_the_chain_creator_can_read_its_birth`, `cargo test --locked -p rtdb-cell --lib birth_placement_peers_require_the_canonical_tenant_audience`, and `cargo test --locked -p rtdb-cell --lib a_loss_successor_reads_the_live_founder_bound_after_its_parent_is_disposed`.
- Run the founder-authority mutation controls in the final phase and verify the Bijection hosted Create repin sends the original Store bound, including exact retry after a raise.

## Land4 Wave 3 · Flight upload regressions

- Updated and unrun: `cargo test --locked -p rtdb-grpc --lib flight_upload_` checks the independent LZ4 wire length and the nested descriptor-budget refusal.
- Run `ShellTests.test_flight_upload_fixture_mutants` in the final source-mutation pass.
## PC-D5 Wave 4 · maintenance stage time

- Written and unrun: `cargo test --locked -p rtdb-tx --lib maintenance_stage_time_uses_the_folded_witness_and_the_ordered_successor` covers both operands of the R127 maximum, a regressing witness, exact expiry equality, and exhausted time.
- Rerun `cargo test --locked -p rtdb-tx --lib only_a_detached_stage_without_a_retained_active_definition_can_retire` for legacy retirement using the shared deadline edge. Qualify planning and job construction against the same root after a Beacon and restore.
- Written and unrun: `ShellTests.test_index_stage_time_excludes_process_time_and_raw_deadlines` covers wall time, both directions of raw deadline comparison, and the missing ordered successor.

## PC-D5 Wave 4 · census moment name

- Updated and unrun: `cargo test --locked -p rtdb-tx --lib an_aligned_record_round_trips_its_effects_receipt_and_admission` checks that the original field 7 preserves a census moment distinct from the receipt's system time.
- Rerun the rebound admission, exact-before, funded-range and staged publication source controls during qualification.

## Land4 Wave 3 · COPY FROM opening

- Written and unrun: `cargo test --locked -p rtdb-host --test wire arrow_copy_` checks low decoder credit and structural truncation before submission, budget versus footer-error precedence, and bad UTF-8 settlement in autocommit and explicit transactions.
- Updated and unrun: `cargo test --locked -p rtdb-pgwire --lib copy::tests` covers both file and stream opening, clean EOF, ignored post-EOS bytes and the optional spool header cache.
- Rerun `cargo test --locked -p rtdb-format --lib complete_stream` and `ShellTests.test_copy_opening_mutants` at qualification.
- pc-d37 pre-send fence-recovery authentication.
  Run `cargo test --locked -p rtdb-cell --lib a_wrong_authenticated_member_receives_no_fence_recovery_frame` and qualify the wrong-peer mutation through the Control dispatcher.

## Land4 Wave 3 · persisted-carrier freeze

- Written and unrun: `cargo test --locked -p rtdb-tx --lib frozen_` checks the fence ID pins, standalone Stage clock, reaction withdrawal and redacted receipt bytes and refusals.
- Updated and unrun: `cargo test --locked -p rtdb-tx --lib a_transaction_and_its_dedicated_turn_end_share_one_continuing_entry` and `cargo test --locked -p rtdb-tx --lib a_trust_batch_opens_its_exact_singleton_bytes_as_an_untimed_observation`.
- The source-derived fixtures still need frozen-release execution and comparison with the future dispatch result. Run `ShellTests.test_persisted_carrier_freeze_mutants` in the final source-mutation pass.
## Erase B Wave 3 · installation Create authority

- Updated and unrun: `cargo test --locked -p rtdb-host --features hosted installations_are_administered_through_the_lifecycle_desk_over_admin_grpc` checks the Admin lifecycle uses the Control placement port for Create while the pool desk still handles Delete.
- Qualify installation Create on separate hosted Control and pool processes, including that Control choice of pool follows the member certificate and its committed founder entry opens at the birth writer.
- pc-d37 Control roster projections and peer release.
  Run `cargo test --locked -p rtdb-cell --lib control_resolution_reopens_the_exact_live_registration_at_expiry` and `cargo test --locked -p rtdb-cell --lib one_pool_commits_one_page_for_queued_intents_and_fences_the_old_incarnation`.
  Qualify exact registration replay through the TLS handshake, the old and new Control contenders at the journal and class claim, and the corrupt roster and refresh-equality controls.

## PC-D5 Wave 4 · census exclusion from index stage gates

- Extended and unrun: `ShellTests.test_index_stage_time_excludes_process_time_and_raw_deadlines` now substitutes census time into the derivation, invitation and expiry replay gates. The mandatory static shell checks the live sources.
- pc-d37 exact reads for retained census keys and direct lookup cutoff.
  Run `cargo test --locked -p rtdb-cell --lib a_complete_listing_does_not_withdraw_an_unresolved_previously_known_member`, `cargo test --locked -p rtdb-cell --lib a_later_name_page_progresses_while_earlier_point_reads_stall`, and `cargo test --locked -p rtdb-cell --lib a_listing_timeout_preserves_exact_withdrawal_evidence`.
  Qualify the membership source mutants and malformed-page cases, and exercise exact provider misses and an exact key read that settles at the caller or key deadline.

- pc-d37 pool placement and balancing capacity.
  Run `cargo test --locked -p rtdb-cell --lib placement_excludes_stale_and_saturated_views_and_weights_the_rest_by_free_capacity`, `cargo test --locked -p rtdb-cell --lib an_interrupted_census_still_supplies_positive_member_evidence`, and `cargo test --locked -p rtdb-cell --lib an_unreadable_advertisement_does_not_block_the_first_membership_view`.
  Qualify the route-journal placement mutants, a pool crossing refresh equality between admission I/O and selection, and balancing against an enumerated partial census.
- pc-d37 worker membership projection.
  Run `cargo test --locked -p rtdb-cell --lib a_job_frame_requires_the_selected_worker_and_fresh_membership`.
  Qualify the DNS endpoint with a substituted same-pool member and equality at the earlier lease or publication cutoff after TLS.
- pc-d37 redirect and changed-address projection.
  Run `cargo test --locked -p rtdb-cell --lib a_failed_dispatch_dial_reopens_the_same_live_writer_at_its_changed_address` and `cargo test --locked -p rtdb-cell --test lifecycle a_redirect_uses_the_writer_without_modifying_the_membership_rank`.

## Land4 Wave 3 · retained trust admission

- Written and unrun: `cargo test --locked -p rtdb-tx --lib schema_admission_tests` covers uncovered first use, the covered first-use versus exact-repeat counterexample with equal end maps, the adjacent floor, and rollback of a failed last fold.
- Recheck `cargo test --locked -p rtdb-tx --lib log_entry::tests`, `cargo test --locked -p rtdb-log --lib segment_log::tests`, and `cargo test --locked -p rtdb-writer --lib record_protection::tests` after the replay-only opening change.
- Qualify real keeper histories at physical floors 9 and 11. Check root publication, same-cell scope, unavailable basis refusal, cancellation during residency, and exact retry after a candidate failure.
- Qualify crash and retry across an active floor advance and Park or Resume. For existing rolled boundaries without an exact protected checkpoint, the writer retains the segment. The full dispatch cut still needs a qualified way to prepare an exact checkpoint at those boundaries or replay an authenticated original interval from an earlier basis.
- Run `ShellTests.test_retained_trust_predecessor_mutants` and the rebound frame, retention, suspension and ordered revocation controls in the final source-mutation pass.
- pc-d37 exact authenticated data-peer admission.
  Run `cargo test --locked -p rtdb-cell --lib data_peer_admission_rechecks_the_lease_when_the_exact_read_settles` and `cargo test --locked -p rtdb-host --test edge_ingress the_cell_resolves_local_names_and_admits_live_peer_nodes`.
  Qualify the Node, Follower and Control ingress paths with a peer whose lease expires while its exact advertisement read is in flight.
- pc-d37 publication refresh boundary.
  Run `cargo test --locked -p rtdb-cell --lib snapshot_step_enforces_monotonicity_freshness_and_three_valued_lookups`, `cargo test --locked -p rtdb-cell --lib refresh_equality_expires_each_publication_projection_before_the_member_lease`, and `cargo test --locked -p rtdb-cell --lib the_envelope_is_unavailable_at_refresh_equality_until_the_next_publication`.
  Qualify the membership source mutants, the Lean and Verus freshness bindings, the adapter PoolEnvelope Unavailable reply, and concurrent publication replacement.
- pc-d37 exact Home writer peer admission.
  Run `cargo test --locked -p rtdb-cell --lib home_writer_evidence_checks_the_exact_peer_and_expires_before_frame_release`, `cargo test --locked -p rtdb-cell --lib a_later_name_page_progresses_while_earlier_point_reads_stall` and `cargo test --locked -p rtdb-host --features hosted --test cell idle_owner`.
  Run `cargo test --locked -p rtdb-host --features hosted --test cell a_pool_member_requests_an_idle_beacon_from_the_remote_held_owner`.
  Qualify the wrong-node, wrong-writer and refresh-equality controls at the owner opening and the local-advertisement versus remote-publication access boundary.
- pc-d37 exact adapter handoff successor.
  Run `cargo test --locked -p rtdb-cell --lib handoff_releases_the_pinned_frame_only_to_the_authenticated_rank_successor`.
  Qualify the wrong-node, wrong-writer and refresh-equality controls for the outbound `SealHandoff` frame.
- pc-d37 exact follower relay admission.
  Run `cargo test --locked -p rtdb-cell --lib follower_relay_keeps_the_rank_prefix_and_refuses_expired_or_different_peers` and `cargo test --locked -p rtdb-host --features hosted --test flight a_pool_read_is_relayed_to_its_follower_which_refuses_a_min_cut_it_has_not_applied`.
  Run `cargo test --locked -p rtdb-host --features hosted --test flight a_pool_head_read_obtains_a_remote_read_index_and_the_follower_answers_that_exact_cut`.
  Qualify the post-TLS expiry and wrong follower role, node, cell and pool controls before adapter release.
- pc-d37 recovery dispatch freshness.
  Run `cargo test --locked -p rtdb-cell --lib ranked_recovery_peers_hold_the_original_publication_deadline`, `cargo test --locked -p rtdb-cell --lib home_writer_evidence_checks_the_exact_peer_and_expires_before_frame_release` and `cargo test --locked -p rtdb-cell --lib a_wrong_authenticated_member_receives_no_fence_recovery_frame`.
  Qualify both outbound recovery paths with a delayed TLS handshake at publication and lease equality. The named-writer absence decision owes its own exact-advertisement controls when its authenticated binding is available.
- pc-d37 recovery observation cutoff.
  Run `cargo test --locked -p rtdb-cell --lib recovery_membership_reads_spend_the_same_caller_budget`.
  Qualify a timeout during the Home census, a timeout on an enrollment continuation after a settled first page, and retry under the original rebuild identity.
- pc-d37 Mover dispatch.
  Run `cargo test --locked -p rtdb-cell --lib handoff_and_maintenance_frames_require_the_selected_live_writer`.
  Qualify both Mover callers with a substituted same-pool member and equality at the selected lease and publication cutoffs after TLS.
- pc-d37 cold dispatch and the caller deadline.
  Run `cargo test --locked -p rtdb-cell --lib admitted_dispatch_uses_an_exact_advertisement_before_publication`, `cargo test --locked -p rtdb-cell --lib a_late_dispatch_waiter_can_start_a_fresh_probe_within_its_own_budget`, `cargo test --locked -p rtdb-cell --lib a_first_create_probes_while_preserving_a_stalled_summary_read`, `cargo test --locked -p rtdb-cell --lib membership_and_successive_retry_delays_spend_the_same_dispatch_budget` and `cargo test --locked -p rtdb-cell --lib a_lost_dispatch_reply_reopens_the_matching_original_receipt`.
  Run `cargo test --locked -p rtdb-cell --test lifecycle a_redirect_uses_the_writer_without_modifying_the_membership_rank` and qualify mixed-schema waiters, cancellation of the last waiter, delayed authenticated handshakes and repeated retry replies under a partial remaining budget.
- pc-d37 Control retirement admission order.
  Run `cargo test --locked -p rtdb-host --features hosted --lib control_retirement_refuses_the_same_unauthorized_order_before_membership` and `cargo test --locked -p rtdb-host --features hosted --lib hosted_pool_retirement_orders_drain_and_close_through_control`.
  Qualify root rotation and lease expiry during the live-member check before dispatching an authorized retirement.
- pc-d37 remaining writer relay and idle-owner deadline.
  Run `cargo test --locked -p rtdb-cell --lib a_wrong_authenticated_member_receives_no_fence_recovery_frame`, which also covers adapter opening substitution and publication expiry.
  Run `cargo test --locked -p rtdb-host --features hosted --test cell a_pool_member_requests_an_idle_beacon_from_the_remote_held_owner` and `cargo test --locked -p rtdb-host --features hosted --test cell the_idle_owner_listener_refuses_non_mark_calls_and_invalid_openings`.
  Qualify repeated idle reconnects after slow Home I/O and claimed scope jobs with a substituted or expired writer candidate.
## Erase B Wave 3 · founder opening, CAS predecessor and recorded anchor rotation

- Written and unrun: `cargo test --locked -p rtdb-cell --lib founder_authority`, `cargo test --locked -p rtdb-cell --lib founder_trust_rotation_preserves_historical_openings_and_requires_the_recorded_successor` and `cargo test --locked -p rtdb-cell --lib a_hosted_create_with_no_committed_founder_cannot_birth_a_database`.
- Updated and unrun: `cargo test --locked -p rtdb-cell --test terminal`, `cargo test --locked -p rtdb-deploy --lib only_control_can_write_route_state_and_name_bindings_remain_cell_create_only` and the hosted Admin Create, declared Create and genesis controls above.
- Qualify the exact refusal round trips for `rtdb-wire` and `rtdb-adapter-protocol`, the concurrent rotation and old-founder replay faults, and the pre-rule open without backfill. Run the founder source mutations in the final phase.
- Written and unrun: `cargo test --locked -p rtdb-cell --lib founder_trust_rotation_names_the_predecessor_and_the_exact_anchors`, `cargo test --locked -p rtdb-adapter-protocol --lib founder_opening_status_round_trips_keep_the_definite_refusal` and `cargo test --locked -p rtdb-host --features hosted --lib admin_create_provisions_the_kernel_only_on_the_commissioned_database` cover the operator rotation codec, definite refusal wire and certified receipt isolation.

## Erase B Wave 3 · selected binding label precedence

- Unrun ordered binding regressions for a stale proposal paired with a protected label in one carrier or two carriers, and for a protected label in the unused arm.
  `cargo test --locked -p rtdb-tx --lib ordered_binding_`
- Unrun source mutations for bypassing the selected arm's binding write grants in `test_unit_binding_retirement_mutants` and `test_selected_binding_is_atomic_at_its_owner`.

## Erase B Wave 3 · founder rotation data

- Written and unrun: `cargo test --locked -p rtdb-cell --lib founder_opening_accepts_the_control_certificate_subject_declared_by_issuance` binds the founder verifier to the declared Control certificate names using independently issued subject URIs.
- Written and unrun: `cargo test --locked -p rtdb-cell --lib founder_trust_` exercises exact historical openings, a removed anchor and an accepted successor while the two running identities retain the original bundle.
- During qualification, exercise actual Control peers on both sides of rotation and config reload. The committed revision must govern fresh founder checks as soon as the rotation is recorded.
## PC-D29 telemetry network projections

- pc-d29 composed OTLP and Azure Monitor network projections.
  Run `cargo test --locked -p rtdb-identity --lib telemetry_requires_anchors_and_refuses_metadata_urls`, `cargo test --locked -p rtdb-host --test tracing`, and `cargo test --locked -p rtdb-host --lib metric_export::`.
  Qualify configured HTTPS exporters against their pinned anchors, exact endpoint paths and response bounds, alongside the isolated plaintext development fixtures.
## PC-D27 Wave 4

- Written and unrun in `rtdb-typed` via `cargo test --locked -p rtdb-typed --lib <filter>` with `typed_page_plan_captures_each_fusion_component_and_its_registry`, `primary_progress_requires_a_bound_to_continue_and_proof_to_witness`, `rank_page_and_exact_resume_share_the_operator_tie_order`, and `cursor_cuts_check_batch_agreement_before_exact_staleness`.
- Recheck existing ingress controls with `cargo test --locked -p rtdb-adapter-api --lib typed::` and `cargo test --locked -p rtdb-adapter-protocol --lib decode::data::`.
- Recheck the hosted and embedded parity fixtures with `cargo test --locked -p rtdb-host --test session_serving primary_rows`, `cargo test --locked -p rtdb-host --test session_serving fuse` and `cargo test --locked -p rtdb-embedded --lib primary_rows`.
- Exercise the written cutoff, bounded-window, rank comparator, complete-groups and cut-intent source mutants at qualification.
- The observation cut still owes both calibrated omission witnesses through serve and replay and the authenticated legacy held-body and whole-query recipe byte and logical-frontier parity matrix.
- The ranked wire cut still owes authorized local and follower admission and release races, fixed-key reply goldens, the full selector/carrier matrix, and the coordinated old-issuer fence and Bijection repin.

## PC-D29 Google storage credential cut

- Run `cargo test --locked -p rtdb-cloud-identity --lib managed_google_refresh_uses_only_the_bound_metadata_target` and `cargo test --locked -p rtdb-cloud-identity --lib developer_token_file_sources_load_and_refuse_empty_files`.
  Run `cargo test --locked -p rtdb-deploy --lib gcs_credential_sources` and `cargo test --locked -p rtdb-gcs --lib`.
  Qualify the managed account's initial exchange and renewal, failed metadata with no fallback, object TLS trust, and configured token-file replacement.
  Verify dependency resolution with both lockfiles after removal of the implicit Google credential SDK.

## PC-D29 Azure storage credential cut

- Run `cargo test --locked -p rtdb-cloud-identity --lib azure_sdk_transport_keeps_the_exact_managed_token_endpoint`, `cargo test --locked -p rtdb-cloud-identity --lib developer_token_file_sources_load_and_refuse_empty_files`, and `cargo test --locked -p rtdb-azure --lib`.
  Qualify the SDK constructors, VM and App Service managed refresh, trusted workload exchange, wrong tenant or endpoint, plaintext App Service literal address and file-backed rotation.
  Verify dependency resolution with both lockfiles after disabling the SDK's default transport.

## PC-D29 terminal peer I/O

- Run `cargo test --locked -p rtdb-net --lib observing_wall_expiry_permanently_closes_peer_io_before_monotonic_expiry` and `cargo test --locked -p rtdb-net --lib a_verified_channel_wakes_a_blocked_read_at_peer_expiry`.
  Qualify the paired deadline under monotonic regression, wall rollback, a blocked read or flush, and a fresh handshake after renewal.
  Run the source mutation cases in `ShellTests.test_peer_io_lifetime_is_terminal` and the existing IPv6 and certificate admission controls.
  The composed peer-channel and final relay handoff controls are still owed.

## PC-D31 Wave 4 · SQL grammar, grouping and window characterization

- Run `cargo test --locked -p rtdb-sql --test grammar_rejections --test group_by --test inline_xtql --test row_limits --test windows` for the written characterization fixtures.
  Run `cargo test --locked -p rtdb-sql --test control --test identifiers --test binding --test strings --test periods --test returning --test window_order_projection --test explain` for the companion baseline rows.
- Run `cargo test --locked -p rtdb-query-operators --lib window::page_tests` for the physical-admission fallback fixtures.
  The written `late_window_inventory_refusal_reaches_replay_reservation_before_the_tail` baseline checks the typed 256-byte refusal, exactly two cursor pulls, zero spill and release of the retained budget.
  Separately capture resident and spilled results and errors over identical input when inventory growth is refused and ordinary sorting can proceed, with an independent trace of reached key evaluation.
- Run `cargo test --locked -p rtdb-host --features hosted --test wire window_callable_refusal_reaches_simple_batch_and_extended_prepare_at_their_existing_phases`, `cargo test --locked -p rtdb-host --features hosted --test flight flight_reports_reached_window_binding_and_exposes_only_public_window_fields`, and `cargo test --locked -p rtdb-ffi --lib embedded_c_abi_preserves_window_binding_and_public_result_fields`.
  Also qualify `cargo test --locked -p rtdb-resolve --test returning`, `cargo test --locked -p rtdb-pgwire --lib scalar_membership_handoff_preserves_null_oid_and_saved_signature`, and `cargo test --locked -p rtdb-session --lib connection::write_retry`.
- Run the N = 1 entry matrix in `dev/architecture/sql-parity.md` at the pre-cutover revision and retain observed lexical and bind phases, catalog and evaluation traces, logical and EXPLAIN outputs, old idle-image and first-Describe bytes, resolved retry, and governed hosted/embedded row and schema parity.
  The SQL grammar, Session protocol and Query execution owners must sign the observed baseline and any permitted deltas.
  The implementation lane ran no Rust tests, builds, proofs, byte captures or acceptance runs.

## PC-D29 server-authenticated membership gossip

- Run `cargo test --locked -p rtdb-cell --lib membership_gossips_log_entries_not_the_membership_to_a_keyless_client` and `cargo test --locked -p rtdb-cell --lib only_gossip_negotiates_without_a_client_certificate`.
  Qualify exact server identity mismatch before frame release, a presented intermediate that expires first, buffered expiry followed by a wall rollback, and a fresh handshake after renewal.
  Check existing gossip reply bytes and keyless client compatibility against the source controls in `membership-gossip-network`.

## Erase B Wave 3 · non-founder targets

- Updated and unrun: `cargo test --locked -p rtdb-cell --lib a_loss_successor_reads_the_live_founder_bound_after_its_parent_is_disposed` verifies that founder reads, raises and commissioning return NotAFounder for the loss successor while inherited reads still resolve the founder.
- Updated and unrun: `cargo test --locked -p rtdb-host --features hosted --lib one_cell_ingress_tls_session_serves_two_authorized_pools_and_refuses_the_sni_pool` and `cargo test --locked -p rtdb-adapter-protocol --lib founder_opening_status_round_trips_keep_the_definite_refusal`.
## Erase B Wave 3 · original dated-work carrier

- Written and unrun: `cargo test --locked -p rtdb-tx --lib a_dated_unit_keeps_its_ordered_stamp_and_fixed_expiry_in_the_transaction_batch`. It also refuses a dated batch copied across databases or positioned under a different aligned version or signed frame time.
- Written and unrun: `cargo test --locked -p rtdb-tx --lib a_dated_unit_cannot_be_sealed_in_an_untimed_restore_frame` checks rejection before the writer can seal a transaction batch under a restore marker's untimed header.
- At the format cut, recapture the authenticated TxBatch schema pin and affected record and receipt goldens. Run the pre-cut format refusal, exact committed retry and embedded/hosted carrier parity tests after the verified first-mint and class-policy ports mount.
- Verify that both Submit arms and condition-created work, staged custody and Publish, native writes, imports and inherited fresh uses share the admitted expiry. Verify that raising the founder bound or policy does not move an expiry, and that replay of a committed decision does not re-admit it.
- Written and unrun in `rtdb-typed`: `cargo test --locked -p rtdb-typed --lib erase::dated_work::tests`.
  The shared judgment checks the exact request and issuance window, exact first-mint predecessor, missing mint and time evidence, and equality at the original unit or request expiry.
  Run the written static mutation controls in `ShellTests.test_dated_work_admission_mutants`.
  The local-origin control also rejects committed evidence from the deciding or a later position when its claimed time is older.
- Live mounting still needs the durable class policy at mint and issuance, the positive first-mint or exact committed lineage opening, and the separately authenticated fixed-expiry request.
  Both assemblies must open that evidence before the shared judgment, preserve exact outcome replay, and enforce the returned exclusive cutoff at keeper submission or embedded publication.
  Coordinate the Bijection producer repin and PC-D25 authenticated format refusal before changing public request admission.

## Erase B Wave 3 · E2 bucket recovery and E4 activation gate

- Written and unrun: `cargo test --locked -p rtdb-host --test flight recovery_certificate_read_requires_exact_current_unrestricted_authority` and `cargo test --locked -p rtdb-adapter-api --lib every_data_rpc_travels_on_its_own_path`.
  The disabled read must report typed unavailability after live scope admission, including on peer relay.
  Before enabling success, mount the authoritative publication lookup and checked regional opening, verify freshness across the live destruction and issuance state and the current writer and pool signing slot, and check read authority again before releasing the answer.
  Qualify malformed and replayed challenges, stale routes, revoked Read, a missing committed object, and an ambiguous newer publication which must hold the client's effect.
- Written and unrun: `cargo test --locked -p rtdb-adapter-api --lib evidence::recovery_certificate_read::tests`.
  The controls pin the canonical CBOR payload and exercise pool slot, activation, challenge, exact database and writer generation, both history coordinates, head identity, sealed bytes, generations and exclusive expiry.
  Before live dispatch, exercise the same canonical bytes and the negative cases with Bijection's verifier and independently live bucket generations.
- Updated and unrun: `cargo test --locked -p rtdb-keys --lib certificate_retry_uses_the_first_regions_exact_envelope` now checks a signed read with a distinct physical and logical coordinate, missing committed regional bytes, and quorum loss at the final family check.
  The read reuses signed regional opening and checked restore material without exposing the image or registering recovery.
  The published-read protocol reopens the selection after checking the regional copy and starts over on a different commit.
  The test also covers a changed selection, a newer indeterminate outcome and affirmative absence.
  Mount publication selection over the current witness before connecting the successful outcome to the authenticated Data route.
  A definitive missing committed object maps to certificate integrity, and ambiguous lookup holds dispatch with typed unavailability.
- E2 stays disabled until the final owner phase passes FamilyHead.tla through TLC with the declared mutants and reachability controls, qualifies the durable two-of-three witness in three independent regions with quorum-confirmed ReadIndex and no leader leases, and passes concrete runtime fault tests for a partitioned former leader and disk-loss rejoin under a newly committed voter identity.
- E2 runtime wiring still needs that witness provider, create-only regional family-material and bucket adapters, durable shipping registrations and destruction and issuance journals, keeper-derived tenure and time, and the PC-D1 checked image installer with exact registration CAS and original outcome lookup. Qualify per-class independent current-image restart, the recovery window, restore through later closures, and worst-case physical key and issuance destruction in both regions. An unavailable region has no finite Replica settlement bound.
- Written and unrun: `cargo test --locked -p rtdb-keys --lib family_head::recovery` and `cargo test --locked -p rtdb-keys --lib recovery_chain_opens_the_exact_committed_revision_and_requires_fresh_quorum`.
- Written and unrun: `cargo test --locked -p rtdb-keys --lib regional_header_bytes_must_match_the_exact_witness_commitment`.
  Run the rebound static controls in `ShellTests.test_family_head_mutants`.
  Qualify both concrete regional media at the canonical header bytes boundary, including create-only exact readback, altered bytes, wrong digest and recovery from the surviving region.
- Written and unrun: `cargo test --locked -p rtdb-keys --lib the_live_opening_checks_bucket_identity_policy_and_witnessed_expiry` covers a different key generation, a changed class window and witnessed expiry equality.
- Written and unrun: `cargo test --locked -p rtdb-keys --lib a_live_recovery_bucket_cannot_offer_a_cut_below_the_signed_floor`.
  Qualify a signed floor advancement during regional reads and a certificate retry while its stale create-only winner exists.
  Run the written static mutation controls in `ShellTests.test_bucket_signed_floor_mutants`.
- Written and unrun: `cargo test --locked -p rtdb-keys --lib certificate_retry_uses_the_first_regions_exact_envelope` covers a restart after only the first region holds the certificate, a different valid cut at the same locator, and byte-identical partner settlement. Qualify backend create-only conflicts and ambiguous writes at both regional copies.
  The same written test now checks that certificate publication withholds coverage when expiry or a signed floor advancement occurs during the partner readback, even if both copies have settled.
- Written and unrun: `cargo test --locked -p rtdb-keys --lib the_checked_base_must_reproduce_every_certified_issuer_mark` checks omitted, substituted and advanced issuer marks. The production PC-D1 builder must prove the original base position and derive the applied marks from that exact base before suffix replay. Qualify refusal before exposure with swapped base images and replays whose later suffix masks an invalid base mark.
- Written and unrun: `cargo test --locked -p rtdb-keys --lib recovery_image_requires_the_exact_log_cut_and_retirement_coverage_at_the_certified_head` exercises a valid offset between the physical and logical cuts, substitutions of the database, keeper position and cut time, and an uncovered retirement at the certified revision itself.
  Run the written static mutation controls in `ShellTests.test_checked_recovery_image_mutants`.
  Qualify the PC-D1 builder's exact coordinate opening on an offset fork and a declared-loss successor, and verify that an incomplete issuer interval or ineligible bucket prevents signing even if regional readbacks succeed.
- E4 stays disabled until the final owner phase passes FamilyHead.tla through TLC with the declared mutants and reachability controls.
  It also waits for E1/E2, the checked PC-D11 manifest and original Publish custody, PC-D13 exact append results and tenure fences, PC-D14 checked floor and Logkeeper effect-only repin, and the joint Bijection repin and old-worker fence.
  The coordinator ruled that the family head is the sole seal and source registration authority at E4.
  The current strict D1 and R97 checks remain in force through the joint cut.
- Written and unrun in `rtdb-keys`: `cargo test --locked -p rtdb-keys --lib erase_seal_admission_uses_the_quorum_selected_closure`, `cargo test --locked -p rtdb-keys --lib source_seal_recovers_the_exact_registration_after_a_lost_reply_and_later_close` and `cargo test --locked -p rtdb-keys --lib earlier_source_disposal_supersedes_a_preparation_and_blocks_a_fresh_seal`.
  Mount the checked closed pages, guarded-source state and registered tenure custody on the family head.
  Exercise recovery of the original prepared successor after process loss, expiry while waiting for the keeper, local closure order, late accepted prefixes, and exact fenced append outcomes before release of source custody.
  Run the written static mutation controls in `ShellTests.test_family_erase_seal_mutants`.
- Written and unrun: `cargo test --locked -p rtdb-keys --lib erase_seal_rejects_expiry_at_the_committed_retirement_floor`.
  Qualify exact cutoff expiry at the keeper after a previously admitted seal and before admission of any late group.
- Written and unrun: `cargo test --locked -p rtdb-keys --lib family_head::erase_retirement::tests`.
  The checked time predicate covers strict equality at each horizon, missing declaration and witness, overflow, and a higher prior retirement floor.
  The joint CAS must compare the exact live founder-policy revision, pin and guarded reachability evidence, the terminal purge and the values-free disposition when it drops the selector and writes the resulting floor.
- Run `dev/lint-vocabulary.sh` in the final phase because it invokes Cargo metadata.

## Erase B Wave 3 · pending Replica transport

- Updated and unrun: `cargo test --locked -p rtdb-adapter-server --lib adapter_erase_status_answers_pending_with_its_deadline_and_purged_with_its_receipt` checks the outage names and timestamps stay on the Pending arm.
- Written and unrun: `cargo test --locked -p rtdb-keys --lib replica_settlement_requires_the_committed_frozen_inventory_and_its_exact_buckets` and `cargo test --locked -p rtdb-keys --lib replica_reports_unavailable_regions_and_waits_for_escrow_and_material`.
  The new entry distinguishes an authenticated empty inventory from unknown or still-open coverage and refuses evidence for a substituted bucket generation.
  The frozen journal lookup also distinguishes sibling erasures sharing one database and batch position.
  Run the written static mutation controls in `ShellTests.test_replica_frozen_inventory_mutants`.
- Run the hosted regional purge outage and restoration cases after the qualified shipment and destruction journals are mounted. Verify that every physical Replica copy stays owed and that no Purged receipt can be archived during the typed outage.

## Erase B Wave 3 · lost witness identity

- Written and unrun: `cargo test --locked -p rtdb-keys --lib disk_loss_rejects_reused_voter_ids_and_recovers_the_original_membership_change`.
- Mount membership through the qualified consensus journal and verify old-ID fencing, durable retention of the retired identities, ambiguity after membership change, replacement under quorum loss, and independence of the three regions in final-phase fault tests.

## PC-D30 Wave 4 · mounted IAM baseline

- Written and unrun. Run `cargo test --locked -p rtdb-deploy --lib mounted_s3_registers_and_logkeeper_use_independent_physical_namespaces`, `cargo test --locked -p rtdb-deploy --lib effective_register_bucket_policy`, `cargo test --locked -p rtdb-deploy --lib effective_control_list`, and `cargo test --locked -p rtdb-deploy --lib each_roots_terraform_template_is_its_rendered_policy`.
- Initialize both AWS roots and run `terraform -chdir=aws/terraform/rtdb-cell test` and `terraform -chdir=aws/terraform/rtdb-pool test` with their mock providers.
- Run `python3 -m unittest discover -s rust/release -p test_manifest.py` and qualify the module trees, node image, pinned fleet image and proof inputs against the same release manifest.
- Live qualification still owes signed S3 requests from the actual ECS principal, both installed policies and all applicable boundaries and denies, the pinned fleet's hint and advance-directory operations, and a one-database activation checkpoint.
- The current `ControlPoolSelfRead` policy allows bucket `ListBucket` without a prefix condition, so Control can list `head/d1/`, `head-annex/` and an empty prefix independently of `ControlFenceRecoveryList`.
  Record the same inherited bucket listing for node, worker, follower and ingress roles where their other effective policy permits it.
  Preserve baseline policy bytes pending owner disposition of this reach.

## PC-D30 Wave 4 · shared typed register locators

- Written and unrun. Run `cargo test --locked -p rtdb-deploy --lib iam::tests`, including the existing byte comparison for both checked-in generated policy templates and the typed scope and owner key parity.
- Run `cargo test --locked -p rtdb-store --lib register::tests`, `cargo test --locked -p rtdb-cell --lib records::tests`, `cargo test --locked -p rtdb-cell --lib terminal_activation_refuses_legacy_evidence_and_unexpired_receipts`, and `cargo test --locked -p rtdb-identity-aws --lib`.
- Re-run the mounted S3 capture and the AWS root mock suites from the baseline debt. Exercise the exact home issuer record reads and the account and PoolDomain absence-confirmation requests with the materialized policy.
- Run the updated control-route and issuer mutation controls in `ShellTests.test_route_journal_intents_cannot_be_forged_by_a_node`, `ShellTests.test_issuer_follows_the_home_membership_authority` and `ShellTests.test_typed_register_iam_uses_the_mounted_namespace`.

## PC-D30 Wave 4 · pinned keeper fleet fixture

- Run `terraform -chdir=aws/terraform/rtdb-cell/keeper-fleet test` after init and re-run `cargo test --locked -p rtdb-deploy --lib mounted_s3_registers_and_logkeeper_use_independent_physical_namespaces` for the added hint write and advance-directory head read capture.
- The signed capture now exercises the pinned directory's first two proposals, including each immutable delta put, the directory head's create and tagged swap, and the preceding conditional read.
  Qualify those operations and hint publication under the fleet's actual principal and pinned image.
  Probe foreign bucket, cell, domain and pool and missing directory grants in an isolated managed deployment.
- The signed capture separately returns `403 AccessDenied` on a fresh directory head and requires the pinned follower to refuse without advancing.
  The fleet policy grants `s3:ListBucket` scoped to the keeper's cell hint and configured directory prefixes.
  Run the fleet mock regressions above for the empty and mixed-domain pool sets, and qualify that missing-key `GetObject` returns `NoSuchKey` under the actual fleet role with successful first-view publication.
  Check that listing with an empty prefix, a parent, a sibling scope or a foreign bucket is denied.
  The pinned keeper collapses an S3 `AccessDenied` response to a generic register failure. After the Logkeeper owner preserves typed denial through bootstrap and RTDB updates the coordinated pin, check that 403 refuses with the typed permission error and publishes nothing for the denied key. [S3 GetObject permissions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html#API_GetObject_RequestSyntax)
- Written and unrun. Run `cargo test --locked -p rtdb-log --lib both_annex_objects_share_the_head_identity_and_stay_outside_its_census`.
  The fixture exercises the annex owner for control records and seal preparations, including same-domain lookup from another pool and separation from a sibling domain.
- Written and unrun. Run `cargo test --locked -p rtdb-deploy --lib the_register_and_logkeeper_mounts_can_sign_for_different_regions_of_the_same_bucket`.
  The fixture returns an effective bucket region different from the ambient SDK region and checks signing on the register probes and both mounted namespaces.
  At managed activation, qualify refusal of this mixed locator even when policy read-backs and bucket names agree.

## RG-833 whole-Cell recovery contract

- Dormant E2 now has the whole-Cell manifest and wire verifier, partner-only scoped opening, Control fence and import routes, writer acknowledgement checks, and serving coverage projection.
- Production still requires the qualified independent witness, a barrier producer and shipping journal with concrete regional custody, live generation and exposure adapters, and the checked image installer that durably registers replacement custody and its signed birth.
- Qualify with the source Store directory and keepers unreachable, a partitioned or revived source writer, destruction during both inventory opening and import, a dropped fence or import reply, and commits above the coverage position while outbound effects wait.
- Rust regressions written and unrun in the implementation-only phase are `cargo test --locked -p rtdb-adapter-api wire_recovery`, `cargo test --locked -p rtdb-keys recovery`, `cargo test --locked -p rtdb-cell a_regional_reader_refuses_neighbouring_prefixes_and_discards_a_reply_at_expiry` and `cargo test --locked -p rtdb-log a_cell_writer_fence_refuses_revived_sends_and_withholds_in_flight_acknowledgements`.
- Regenerate and exercise the Bijection adapter against the three Cell recovery RPCs and the typed DeclaredLossBirth wire arm once the deployment is qualified.

## PC-D29 exact worker and cache channels

- Run `cargo test --locked -p rtdb-identity cache_dial_refuses_a_replaced_process_and_a_mismatched_writer_key` and `cargo test --locked -p rtdb-host --features hosted --lib a_writer_reaches_a_worker_over_mutual_tls_and_a_peer_of_another_cell_is_refused`.
- Run `cargo test --locked -p rtdb-cell a_job_frame_requires_the_selected_worker_and_fresh_membership`, `cargo test --locked -p rtdb-cell membership_cache_peers_filter_by_zone_drain_and_expiry` and `cargo test --locked -p rtdb-cell a_reused_cache_lifetime_keeps_its_rank_and_changes_its_exact_process_route`.
- Run `cargo test --locked -p rtdb-maintenance a_buffered_job_checks_the_channel_before_dispatch_and_again_before_reply`, `cargo test --locked -p rtdb-read-tiers read_tiers_fills_verified_peer_copy_and_rejects_corrupt_peer_copy` and `cargo test --locked -p rtdb-unit-store --test read_tiers`.
- Qualify worker and cache mutual TLS in the one-cell run, including a follower certificate, a shorter presented intermediate, certificate renewal across an idle cache connection, a worker address change while TLS waits, and a cache process change with the same cache lifetime and address before checkout and during a request.
- Run `ShellTests.test_member_services_require_exact_live_channels` for the written wrong scope, wrong process or key, cutoff equality, cache checkout and buffered dispatch or release mutations.

## PC-D37 Wave 4 · private handoff hard cut

- Written and unrun: `cargo test --locked -p rtdb-cell --lib a_retired_takeover_frame_is_malformed`, `cargo test --locked -p rtdb-cell --lib a_handoff_requires_the_source_key_in_the_same_pool` and `cargo test --locked -p rtdb-cell --lib handoff_and_maintenance_frames_require_the_selected_live_writer`.
- Run `cargo test --locked -p rtdb-writer --lib the_actor_fences_a_move_at_its_settled_end`, `cargo test --locked -p rtdb-host --features hosted --test cell a_planned_handoff_fences_first` and `cargo test --locked -p rtdb-host --features hosted --test cell a_delayed_handoff_cannot_seat_over_an_annex_revision`.
- Qualify a lost source fence reply, a lost successor reply, a head change between the successor's read and keeper compare, and the written exact-handoff source mutations.

## PC-D37 Wave 4 · exact segment due seating

- Written and unrun: `cargo test --locked -p rtdb-host --features hosted --test cell a_fence_due_can_seat_its_confirmed_segment_only_once` and `cargo test --locked -p rtdb-cell --test lifecycle_cutover node_due_executor_runs_pool_purposes_pin_expiry_fork_expiry_and_unbound_cleanup`.
- Qualify a definite missing current segment, an ambiguous keeper reply, and an annex or Home transition between the due's observation and the keeper compare. Run the written segment-due source mutations.

## PC-D37 Wave 4 · planned handoff source cutoff

- Written and unrun: `cargo test --locked -p rtdb-cell --lib a_move_that_reaches_its_cutoff_waiting_for_the_turn_does_not_fence`.
- Qualify a fence that settles after the caller cutoff. A source turn obtained within budget retains custody through fence settlement, and an expired dispatch releases no successor frame.
- Run `cargo test --locked -p rtdb-host --features hosted --test cell an_explicit_handoff_to_the_source_node_reseats_through_the_pinned_frame`. The existing planned handoff regression now invokes Mover over the real peer listener.

## Root authorization · fresh-cell authority activation

- Written and unrun: `cargo test --locked -p rtdb-cell --lib records::authority_cut`. It covers fresh activation with an idempotent restart, legacy closure for each evidence family scope, crash completion of the durable fresh plan, and closure of legacy, foreign-owner and unscanned plans.
- Compile-check `rtdb-host` for the Control start call to `open_authority_epoch` before the grant-root genesis.
