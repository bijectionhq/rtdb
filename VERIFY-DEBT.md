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
  Evidence at `55ada49984` (2026-12-14, macOS): 44 of 45 pass; `test_multi_entrypoint.MultiEntrypointTests.test_certificate_without_private_key_is_refused` fails because `multi-entrypoint.sh` launched `node` with `RTDB_CERTIFICATE` and no `RTDB_PRIVATE_KEY` instead of refusing; rerun on the Linux release image to tell a script defect from a platform `sh` difference.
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
| `rtdb-embedded` | default | — | 61 | 79 |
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

  Run `cargo test --locked -p rtdb-history --lib row_deadline::armings`, `cargo test --locked -p rtdb-typed --lib deadline_slot_preview_uses_the_selected_receipt_and_keeps_the_exact_event_guard`, and `cargo test --locked -p rtdb-typed-memory --lib embedded_deadline_preview_clears_the_old_lifetime_before_arming_the_recreated_row`.
  Run `cargo test --locked -p rtdb-typed-memory --lib memory_fired_deadlines_keep_their_id_until_acknowledged_and_rekey_on_restore`, `cargo test --locked -p rtdb-writer --lib a_mixed_deadline_minimum_settles_one_slot_and_replays_its_receipt`, and `cargo test --locked -p rtdb-writer --lib in_place_restore_rewinds_row_deadlines_and_rekeys_fired_above_cap`.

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

- R79 lane B, the one cut verifier (unrun): `cargo test --locked -p rtdb-history --lib certificate` (fixtures sign real Exact seals with `Signer::from_seed`; guessed: the single-frame batch `(at - 1, at]` with `Predecessor::Empty` at base 1 passes `span_valid`); `cargo test --locked -p rtdb-adapter-api --lib evidence::certificate`; `cargo test --locked -p rtdb-typed-memory --lib memory::tests::an_embedded_read_proves_no_frame_and_judges_through_the_one_verifier` (guessed: `definition()` defines the table `text()` reads); `cargo check --locked -p rtdb-typed-memory -p rtdb-adapter-api` (new `MemoryRead.evidence` field); `python3 verification/rtdb/shell_gate.py --selftest` (cut-verifier). N = 1: `MemoryRead` only gains `evidence: CutEvidence::Embedded`; no wire byte changes.
- R79 lane B, the one cut verifier (unrun): `cargo test --locked -p rtdb-history --lib certificate` (fixtures sign real Exact seals with `Signer::from_seed`; guessed: the single-frame batch `(at - 1, at]` with `Predecessor::Empty` at base 1 passes `span_valid`); `cargo test --locked -p rtdb-adapter-api --lib evidence::certificate`; `cargo test --locked -p rtdb-typed-memory --lib memory::tests::an_embedded_read_proves_no_frame_and_judges_through_the_one_verifier` (guessed: `definition()` defines the table `text()` reads); `cargo check --locked -p rtdb-typed-memory -p rtdb-adapter-api` (new `MemoryRead.evidence` field); `python3 verification/rtdb/shell_gate.py --selftest` (cut-verifier). N = 1: `MemoryRead` only gains `evidence: CutEvidence::Embedded`; no wire byte changes.

- ix-custody Round 57 live minimum, owed from the RTDB root. `cargo test --locked -p rtdb-typed-memory --lib live_min_wakes_for_ties_but_skips_larger_values_and_their_expiry`; `cargo test --locked -p rtdb-adapter-api --lib codec_round_trips_every_typed_query_shape`; `cargo test --locked -p rtdb-host --test placed_typed_reads held_complete_group_values_match_over_both_owners`; `PATH=/private/tmp/claude-501/rgshim:$PATH bash dev/lint-vocabulary.sh`; `python3 tools/crate-graph/persisted.py --check` with fresh workspace metadata.
- ix-custody Round 57 live minimum, owed from the RTDB root. `cargo test --locked -p rtdb-typed-memory --lib live_min_wakes_for_ties_but_skips_larger_values_and_their_expiry`; `cargo test --locked -p rtdb-adapter-api --lib codec_round_trips_every_typed_query_shape`; `cargo test --locked -p rtdb-host --features hosted --test placed_typed_reads held_complete_group_values_match_over_both_owners`; `PATH=/private/tmp/claude-501/rgshim:$PATH bash dev/lint-vocabulary.sh`; `python3 tools/crate-graph/persisted.py --check` with fresh workspace metadata.

- wr-escrow R95 declared totals. Owed from the root: `cargo test --locked -p rtdb-budget --lib escrow::bound`, `cargo test --locked -p rtdb-tx --lib adapter::tests::bounds`, `cargo test --locked -p rtdb-typed-memory --lib bound`, `cargo test --locked -p rtdb-adapter-protocol --lib native`, `bash dev/lint-vocabulary.sh`, and `python3 tools/crate-graph/persisted.py --check` with Cargo metadata. Tests and Cargo-metadata checks are unrun.
- ix-custody Round 57 named-range archive completeness, owed from the RTDB root. `cargo test --locked -p rtdb-adapter-server --lib archive_range_completeness_excludes_the_partial_commit_and_advances_on_empty_ranges`; `cargo test --locked -p rtdb-typed-memory --lib archive_range_completeness_resumes_at_whole_commits_in_memory`; `cargo test --locked -p rtdb-adapter-server --lib adapter_feed_reply_rejects_mismatched_change_coverage`; `PATH=/private/tmp/claude-501/rgshim:$PATH bash dev/lint-vocabulary.sh`; `python3 tools/crate-graph/persisted.py --check` with fresh workspace metadata.

- ix-custody Round 57 historical empty hash range, owed from the RTDB root. `cargo test --locked -p rtdb-typed-memory --lib empty_hash_range_witness_remembers_transient_rows_and_guards_the_next_commit`; `cargo test --locked -p rtdb-adapter-api --lib codec_round_trips_every_typed_query_shape`; `cargo test --locked -p rtdb-adapter-api --lib codec_round_trips_section_pages_ranked_pages_and_summary_answers`; `cargo test --locked -p rtdb-host --test session_serving empty_hash_range_finds_a_removed_row_across_durable_section_runs`; `cargo test --locked -p rtdb-tx --lib witness`; `PATH=/private/tmp/claude-501/rgshim:$PATH bash dev/lint-vocabulary.sh`; `python3 tools/crate-graph/persisted.py --check` with fresh workspace metadata.

- wr-escrow external tenure native submit and receipt. Owed from the root: cargo test --locked -p rtdb-tx --lib adapter::tests::bounds; cargo test --locked -p rtdb-tx --lib transact::outcome; cargo test --locked -p rtdb-adapter-server --lib protocol; cargo test --locked -p rtdb-typed-memory --lib bound; bash dev/lint-vocabulary.sh; python3 tools/crate-graph/persisted.py --check with Cargo metadata. Tests and Cargo-metadata checks are unrun.

- ix-custody Round 57 held minimum contributor seeks, owed from the RTDB root. `cargo test --locked -p rtdb-typed-memory --lib live_min_wakes_for_ties_but_skips_larger_values_and_their_expiry`; `PATH=/private/tmp/claude-501/rgshim:$PATH bash dev/lint-vocabulary.sh`; `python3 tools/crate-graph/persisted.py --check` with fresh workspace metadata.

- R74 embedded row-id range feed (unrun): `cargo test --locked -p rtdb-typed --lib hash_postings`; `cargo test --locked -p rtdb-typed-memory --lib keyed_changes_keep_original_receipts_and_page_only_matching_ids`; `cargo test --locked -p rtdb-typed-memory --lib memory_changes`; `PATH=/private/tmp/claude-501/rgshim:$PATH bash dev/lint-vocabulary.sh` (invokes Cargo).

- R74 shared range index (unrun): `cargo test --locked -p rtdb-index --lib hash_postings`; `cargo test --locked -p rtdb-typed-memory --lib keyed_changes_keep_original_receipts_and_page_only_matching_ids`; `cargo test --locked -p rtdb-adapter-server --lib public_reaction_edits_round_trip_through_submit_admission`; `PATH=/private/tmp/claude-501/rgshim:$PATH bash dev/lint-vocabulary.sh` (invokes Cargo).

- r87-mail2 R94 (unrun): `cargo test --locked -p rtdb-adapter-server --lib expect_global_lowers_definition_and_named_records_and_refuses_with_conflict`; `cargo test --locked -p rtdb-fold-persisted --lib global_generations_checkpoint_and_restore_at_the_selected_version`; `cargo test --locked -p rtdb-typed-memory --lib named_global_generation_mismatch_refuses_before_advancing_the_head`; `cargo test --locked -p rtdb-wire --lib error_codec`; `java -cp "$TLA2TOOLS_JAR" tlc2.TLC -config verification/tla/GlobalExpectR94.cfg verification/tla/GlobalExpectR94.tla`, also with `GlobalExpectR94GrantPastGlobal.cfg` and `GlobalExpectR94IgnoreExpectation.cfg` (violate R94); rerun advisory shells and persisted inventory with fresh workspace metadata.

- R74 guarded lane cursor partition (unrun): `cargo test --locked -p rtdb-typed --lib split_and_merge_keep_each_hash_frontier_and_invalidate_old_guards`; `cargo test --locked -p rtdb-typed-memory --lib keyed_lane_pages_deliver_each_event_once_across_split_and_uneven_merge`; `cargo test --locked -p rtdb-index --lib hash_postings`; `PATH=/private/tmp/claude-501/rgshim:$PATH bash dev/lint-vocabulary.sh` (invokes Cargo).

- R74 embedded lane retention (unrun): `cargo test --locked -p rtdb-typed-memory --lib a_merged_lane_pin_covers_its_oldest_constituent_frontier`; `cargo test --locked -p rtdb-typed-memory --lib memory_cursor_pin_warns_while_retained_and_advances_only_on_acknowledgement`; `PATH=/private/tmp/claude-501/rgshim:$PATH bash dev/lint-vocabulary.sh` (invokes Cargo).
- wr-arms arm observations (unrun): `cargo test --locked -p rtdb-tx --lib arm_observations`; `cargo test --locked -p rtdb-writer --lib arm_observations`; `cargo test --locked -p rtdb-typed-memory --lib arm_observations`; `cargo test --locked -p rtdb-adapter-server --lib arm_observations`; `dev/lint-vocabulary.sh`.

- R74 embedded ordered key bindings (unrun): `cargo test --locked -p rtdb-typed-memory --lib an_embedded_declared_reaction_key_comes_from_the_ordered_enrollment`; `cargo test --locked -p rtdb-typed-memory --lib memory_reaction_edits_share_the_decision_and_deadline_slots`; `cargo test --locked -p rtdb-tx --lib a_declared_reaction_key_refuses_a_put_even_after_an_earlier_delete_in_the_arm`; `PATH=/private/tmp/claude-501/rgshim:$PATH bash dev/lint-vocabulary.sh` (invokes Cargo).

- R74 never-placed hosted ordered key bindings (unrun): `cargo test --locked -p rtdb-fold-persisted --lib changing_the_read_cut_discards_predecessor_reaction_keys`; `cargo test --locked -p rtdb-tx --lib a_declared_reaction_key_refuses_a_put_even_after_an_earlier_delete_in_the_arm`; `cargo test --locked -p rtdb-typed-memory --lib an_embedded_declared_reaction_key_comes_from_the_ordered_enrollment`; `cargo test --locked -p rtdb-writer --lib staged_reaction_edits_settle_only_at_publish`; `PATH=/private/tmp/claude-501/rgshim:$PATH bash dev/lint-vocabulary.sh` (invokes Cargo).

- fd-before (R113 embedded, wire capability, and sealed addressing, unrun): `cargo test --locked -p rtdb-typed-memory --lib memory_delete_before_images_use_the_same_receipt_after_family_mask_and_purge`; `cargo test --locked -p rtdb-typed-memory --lib memory_changes_deliver_before_and_after_rows_in_commit_order`; `cargo test --locked -p rtdb-adapter-api --lib a_change_group_round_trips_both_images_and_binds_their_address`; `cargo test --locked -p rtdb-adapter-server --lib capabilities_publish_delete_before_images`; `cargo test --locked -p rtdb-adapter-server --lib a_sealed_changes_reply_carries_an_exact_seal_of_its_cut_and_relays_a_refusal`; `cargo test --locked -p rtdb-adapter-server --lib fully_purged_markers_resume_between_interests_without_row_material`; `cargo test --locked -p rtdb-adapter-server --lib a_masked_delete_is_address_only_on_whole_commit_and_positioned_pages`; `PATH=/private/tmp/claude-501/rgshim:$PATH bash dev/lint-vocabulary.sh`.

- R74 embedded declared-key receipt postings (unrun): `cargo test --locked -p rtdb-typed-memory --lib embedded_keyed_postings_keep_declared_receipts_after_images_are_purged`; `cargo test --locked -p rtdb-typed-memory --lib keyed_changes_keep_original_receipts_and_page_only_matching_ids`; `PATH=/private/tmp/claude-501/rgshim:$PATH bash dev/lint-vocabulary.sh` (invokes Cargo); `python3 tools/crate-graph/persisted.py --check` with fresh workspace metadata.

- R74 embedded cursor-and-due append (unrun): `cargo test --locked -p rtdb-typed-memory --lib embedded_keyed_submit_settles_receipts_and_wakes_across_lane_edits`; `cargo test --locked -p rtdb-typed-memory --lib keyed_lane_pages_deliver_each_event_once_across_split_and_uneven_merge`; `PATH=/private/tmp/claude-501/rgshim:$PATH bash dev/lint-vocabulary.sh` (invokes Cargo); `python3 tools/crate-graph/persisted.py --check` with fresh workspace metadata.

- R74 N = 1 public keyed-reactions capability (unrun): `cargo test --locked -p rtdb-adapter-server --lib capabilities_publish_keyed_reactions`; `cargo test --locked -p rtdb-adapter-server --lib a_bound_keyed_registration_returns_its_guard_and_complete_constituent_frontier`; `cargo test --locked -p rtdb-writer --lib never_placed_declared_enrollment_indexes_and_wakes_its_own_committing_put`; `cargo test --locked -p rtdb-typed-memory --lib embedded_keyed_submit_settles_receipts_and_wakes_across_lane_edits`; `PATH=/private/tmp/claude-501/rgshim:$PATH bash dev/lint-vocabulary.sh` (invokes Cargo); `python3 tools/crate-graph/persisted.py --check` with fresh workspace metadata.

- rt-keyed2 exact pending reaction lane lookup (unrun): `cargo test --locked -p rtdb-fold-persisted --lib a_reaction_lane_checkpoint_publishes_guards_and_due_replacements_together`; `cargo test --locked -p rtdb-typed-memory --lib embedded_keyed_submit_settles_receipts_and_wakes_across_lane_edits`; `cargo test --locked -p rtdb-adapter-server --lib capabilities_publish_reaction_lane_lookup`; `cargo test --locked -p rtdb-wire --lib error_codec`; `bash dev/lint-vocabulary.sh` (invokes Cargo).
- rt-keyed3 keyed reaction lookup recovery (unrun): `cargo test --locked -p rtdb-fold-persisted --lib a_pending_firing_lookup_recovers_uneven_frontiers_and_can_split`; `cargo test --locked -p rtdb-fold-persisted --lib a_reaction_lane_checkpoint_publishes_guards_and_due_replacements_together`; `cargo test --locked -p rtdb-typed-memory --lib embedded_keyed_submit_settles_receipts_and_wakes_across_lane_edits`; `cargo test --locked -p rtdb-adapter-api --lib reaction_lane_lookup_encodes_current_range_and_receipt_windows`; `cargo test --locked -p rtdb-adapter-api --lib keyed_enrollment_is_encoded_with_its_selector_and_half_open_range`; `cargo test --locked -p rtdb-adapter-server --lib capabilities_publish_reaction_lane_lookup`; `bash dev/lint-vocabulary.sh` (invokes Cargo). SHARD owns the placed lookup: certify one active custody root across handoff and restore for the exact pending firing, lane partition, neighboring slots and each retained receipt frontier.

- rt-keyed2 keyed lane restore and fork reopening (unrun): `cargo test --locked -p rtdb-fold-persisted --lib a_reaction_lane_checkpoint_publishes_guards_and_due_replacements_together`; `cargo test --locked -p rtdb-typed-memory --lib embedded_keyed_submit_settles_receipts_and_wakes_across_lane_edits`; `bash dev/lint-vocabulary.sh` (invokes Cargo).

- rt-keyed2 ordered named-global subscription (unrun): `cargo test --locked -p rtdb-typed --lib named_global_pages_keep_home_groups_whole_and_refuse_old_incarnations`; `cargo test --locked -p rtdb-fold-persisted --lib global_generations_checkpoint_and_restore_at_the_selected_version`; `cargo test --locked -p rtdb-typed-memory --lib held_global_generations_follow_the_retained_cut_and_its_incarnation`; `cargo test --locked -p rtdb-adapter-server --lib capabilities_publish_named_global_changes`; `bash dev/lint-vocabulary.sh` (invokes Cargo).

- rt-keyed2 named-global guard attribution (unrun): `cargo test --locked -p rtdb-typed-memory --lib named_global_generation_mismatch_refuses_before_advancing_the_head`; `cargo test --locked -p rtdb-writer --lib staged_global_expectations_follow_the_decider_and_bind_replay`; `cargo test --locked -p rtdb-adapter-server --lib expect_global_lowers_definition_and_named_records_and_refuses_with_conflict`; `bash dev/lint-vocabulary.sh` (invokes Cargo).

- rt-keyed2 durable keyed reaction history holds (unrun): `cargo test --locked -p rtdb-writer --lib never_placed_declared_enrollment_indexes_and_wakes_its_own_committing_put`; `cargo test --locked -p rtdb-writer --lib a_pinned_read_holds_the_history_floor_and_the_compaction_horizon_until_it_drops`; `cargo test --locked -p rtdb-typed-memory --lib keyed_reaction_frontier_holds_reclaim_until_advance_or_withdrawal`; `bash dev/lint-vocabulary.sh` (invokes Cargo).

- rt-keyed2 embedded named-global history index (unrun): `cargo test --locked -p rtdb-typed --lib named_global_pages_keep_home_groups_whole_and_refuse_old_incarnations`; `cargo test --locked -p rtdb-fold-persisted --lib global_generations_checkpoint_and_restore_at_the_selected_version`; `cargo test --locked -p rtdb-typed-memory --lib held_global_generations_follow_the_retained_cut_and_its_incarnation`; `bash dev/lint-vocabulary.sh` (invokes Cargo).

- R103 read reply dependency presence (unrun): `cargo test --locked -p rtdb-adapter-server --lib read_status_preserves_and_joins_refusal_evidence`, `cargo test --locked -p rtdb-adapter-server --lib adapter_read_returns_cut_retired_with_the_requested_position`, `cargo test --locked -p rtdb-typed-memory --lib stamped_submits_bind_receipts_and_reads_to_the_erasure_dependency`, `cargo test --locked -p rtdb-host --test flight stamped_submit_publish_and_erase_answer_the_admitted_cut_and_mask`, and `bash dev/lint-vocabulary.sh` (invokes Cargo).
- R103 read reply dependency presence (unrun): `cargo test --locked -p rtdb-adapter-server --lib read_status_preserves_and_joins_refusal_evidence`, `cargo test --locked -p rtdb-adapter-server --lib adapter_read_returns_cut_retired_with_the_requested_position`, `cargo test --locked -p rtdb-typed-memory --lib stamped_submits_bind_receipts_and_reads_to_the_erasure_dependency`, `cargo test --locked -p rtdb-host --features hosted --test flight stamped_submit_publish_and_erase_answer_the_admitted_cut_and_mask`, and `bash dev/lint-vocabulary.sh` (invokes Cargo).

- er-binding Continuation 7, exact closed-reference attribution (unrun): `cargo test --locked -p rtdb-tx --lib ordered_binding`; `cargo test --locked -p rtdb-writer --lib ordered_binding_survives_retry_and_refuses_the_erased_incarnation`; `cargo test --locked -p rtdb-writer --lib staged_binding_parks_stage_install_and_blind_publish_until_the_anchor_settles`; `cargo test --locked -p rtdb-typed-memory --lib embedded_ordered_binding`; `cargo test --locked -p rtdb-adapter-server --lib ordered_binding_wire_requires_exact_proposals_and_echoes_the_refused_reference`; `cargo test --locked -p rtdb-adapter-server --lib stage_echoes_the_closed_reference_from_the_original_part`; `cargo test --locked -p rtdb-conformance --lib binding_closed_requires_an_explicit_index_and_exact_reference`.
- er-binding Continuation 7, exact closed-reference attribution (unrun): `cargo test --locked -p rtdb-tx --lib ordered_binding`; `cargo test --locked -p rtdb-writer --lib ordered_binding_survives_retry_and_refuses_the_erased_incarnation`; `cargo test --locked -p rtdb-writer --lib staged_binding_parks_stage_install_and_blind_publish_until_the_anchor_settles`; `cargo test --locked -p rtdb-typed-memory --lib embedded_ordered_binding`; `cargo test --locked -p rtdb-adapter-server --lib ordered_binding_wire_requires_exact_proposals_and_echoes_the_refused_reference`; `cargo test --locked -p rtdb-adapter-server --lib stage_echoes_the_closed_reference_from_the_original_part`; `cargo test --locked -p rtdb-conformance --lib binding_closed_requires_an_explicit_index_and_exact_reference`.

- CU0 exact routing hits (unrun): `cargo test --locked -p rtdb-adapter-server --lib family_subjects::tests`, `cargo test --locked -p rtdb-typed-memory --lib embedded_family_subject_hits_keep_the_members_exact_labels_and_ceiling`, and the two hosted family scan regressions above.
- CU0 exact routing hits (unrun): `cargo test --locked -p rtdb-adapter-server --lib family_subjects::tests`, `cargo test --locked -p rtdb-typed-memory --lib embedded_family_subject_hits_keep_the_members_exact_labels_and_ceiling`, and the two hosted family scan regressions above.

- CU1 lineage attachment and embedded adoption (unrun): `cargo test --locked -p rtdb-typed-memory --lib lineage_attach_journals_child_units_and_adoption_replaces_only_its_attachment`; `cargo test --locked -p rtdb-tx --lib lineage_attach_round_trips_and_refuses_a_malformed_witness`; `cargo test --locked -p rtdb-tx --lib ordered_adoption_requires_live_descendant_evidence`; hosted staged Publish and split-owner lineage attachment through K3; `python3 -B verification/rtdb/shell_gate.py --selftest`; Cargo-backed vocabulary lint and native-metadata persisted inventory. `cargo test --locked -p rtdb-fold-persisted --lib never_placed_open_admits_the_pinned_schema_identities`; `cargo test --locked -p rtdb-fold-persisted --lib former_publication_batch_ids_are_refused_before_decoding`. Discharge the LW correspondence obligation in PROOF-TASKS.md.

- hold-rework H-g2 pre-copies, inline delta, U10 own-freeze admission, G9 on pre-copies (§2.10-H.15.7, H.19 U10, G9; unrun, GUESSED fixtures marked): `cargo test --locked -p rtdb-tx --lib a_pre_copy_writes_the_decisions_copy_once_under_a_stable_key`; `cargo test --locked -p rtdb-shard --lib a_capture_of_three_inline_bounds_is_over_the_inline_bound`; `cargo check --locked -p rtdb-typed -p rtdb-tx -p rtdb-typed-memory -p rtdb-writer -p rtdb-shard --all-targets`; a placed hold erase over 3 x HOLD_INLINE_BYTES of descendant copies commits through pre-copies with an inline delta (end to end); `python3 -B verification/rtdb/shell_gate.py --selftest` (test_hold_precopy_mutants).

- er-bind1 O6 embedded binding horizon (unrun): `cargo test --locked -p rtdb-typed-memory --lib embedded_binding_enforces_the_inherited_proposal_horizon_and_witnessed_lower_bound`; `cargo test --locked -p rtdb-typed-memory --lib embedded_ordered_binding`; `cargo test --locked -p rtdb-typed-memory --lib embedded_family_subject_hits`; `cargo test --locked -p rtdb-typed-memory --lib lineage_attach_journals_child_units`.

- r123-shard step 5 stamped head Beacon and paired cutover (unrun): `cargo test --locked -p rtdb-writer --lib stamped_head_restore_appends_one_beacon_and_replays_its_receipt`; `cargo test --locked -p rtdb-tx --lib stamped_head_genesis_keeps_its_birth_and_one_cover`; `cargo test --locked -p rtdb-typed-memory --lib stamped_submits_bind_receipts_and_reads_to_the_erasure_dependency`; `cargo test --locked -p rtdb-host --test placed_typed_reads stamped_placed_publish_and_merged_changes_use_the_selected_owners`; `cargo test --locked -p rtdb-host --test flight stamped_submit_publish_and_erase_answer_the_admitted_cut_and_mask`; `cargo test --locked -p rtdb-host --test shard_lifecycle_guard`; `python3 -B verification/rtdb/shell_gate.py --selftest`; `PATH=/Users/sachaichbiah/.claude/jobs/45919ade/tmp/bin:$PATH dev/lint-vocabulary.sh` (invokes Cargo and self-tests); `python3 -B tools/crate-graph/persisted.py --check` with native Cargo metadata. The parked fixture assumes the first committed row remains the semantic head after parking.
- r123-shard step 5 stamped head Beacon and paired cutover (unrun): `cargo test --locked -p rtdb-writer --lib stamped_head_restore_appends_one_beacon_and_replays_its_receipt`; `cargo test --locked -p rtdb-tx --lib stamped_head_genesis_keeps_its_birth_and_one_cover`; `cargo test --locked -p rtdb-typed-memory --lib stamped_submits_bind_receipts_and_reads_to_the_erasure_dependency`; `cargo test --locked -p rtdb-host --features hosted --test placed_typed_reads stamped_placed_publish_and_merged_changes_use_the_selected_owners`; `cargo test --locked -p rtdb-host --features hosted --test flight stamped_submit_publish_and_erase_answer_the_admitted_cut_and_mask`; `cargo test --locked -p rtdb-host --features hosted --test shard_lifecycle_guard`; `python3 -B verification/rtdb/shell_gate.py --selftest`; `PATH=/Users/sachaichbiah/.claude/jobs/45919ade/tmp/bin:$PATH dev/lint-vocabulary.sh` (invokes Cargo and self-tests); `python3 -B tools/crate-graph/persisted.py --check` with native Cargo metadata. The parked fixture assumes the first committed row remains the semantic head after parking.

- r87-books2 R91 canonical ordered tuple (Rust unrun): `cargo test --locked -p rtdb-typed --lib an_ordered_tuple_names_all_rows_with_the_same_indexed_values`; `cargo test --locked -p rtdb-typed --lib ordered_values_order_as_values_do`; `cargo test --locked -p rtdb-typed-memory --lib uniqueness`; `python3 -B verification/rtdb/shell_gate.py ordered-tuple-key bound-judge` and `--selftest`; `PATH=/Users/sachaichbiah/.claude/jobs/45919ade/tmp/bin:$PATH dev/lint-vocabulary.sh`; `python3 -B tools/crate-graph/persisted.py --check` with workspace metadata. No runtime wire or format change.

  Run `cargo test --locked -p rtdb-typed --lib a_lane_owes_only_receipts_after_their_own_window_frontiers`, `cargo test --locked -p rtdb-typed --lib lane_publication_retires_old_firings_and_seeds_only_successors_with_work`, and `cargo test --locked -p rtdb-typed-memory --lib embedded_keyed_submit_settles_receipts_and_wakes_across_lane_edits`.

- `cargo test --locked -p rtdb-typed-memory embedded_fixed_fanout`
- `cargo test --locked -p rtdb-typed-memory keyed_lane_pages_preserve_unequal_frontiers_after_repartition`

- `cargo test --locked -p rtdb-typed-memory --lib embedded_fixed_fanout` covers an idle split with an old armed or pending wake, and a restored merge with two older wakes and an existing successor.

- Written and unrun from `rust/`: `cargo test --locked -p rtdb-typed-memory embedded_reaction_debt_counts_only_the_exact_place_at_each_snapshot`, `cargo test --locked -p rtdb-adapter-server capabilities_publish_reaction_debt`, and `cargo test --locked -p rtdb-adapter-api every_data_rpc_travels_on_its_own_path`.

  Written and unrun from `rust/`: `cargo test --locked -p rtdb-row-deadlines reaction_debt_`, `cargo test --locked -p rtdb-row-deadlines a_moved_reaction_index_rewinds_enrollment_and_slot_to_the_exact_version`, and `cargo test --locked -p rtdb-typed-memory embedded_fixed_fanout_restore_reopens_only_checkpoint_layout_wakes`.

- Keyed firing cursor custody, written and unrun. Run the focused tests `check_firing_requires_generation_event_and_consumed_cursor` in `rtdb-adapter-api`, `canonical_lane_edits_keep_the_guard_firing_and_receipt` in `rtdb-tx`, `check_firing_authenticates_generation_and_exact_event_without_advancing` in `rtdb-typed`, and `embedded_fixed_fanout_checks_exact_firings_and_reopens_the_restored_generation` in `rtdb-typed-memory`, plus `ShellTests.test_keyed_firing_cursor_mutants`.
- Keyed firing cursor custody, written and unrun. Run the focused tests `check_firing_requires_generation_event_and_consumed_cursor` in `rtdb-adapter-api`, `canonical_lane_edits_keep_the_guard_firing_and_receipt` in `rtdb-tx`, `check_firing_authenticates_generation_and_exact_event_without_advancing` in `rtdb-typed`, and `embedded_fixed_fanout_checks_exact_firings_and_reopens_the_restored_generation` in `rtdb-typed-memory`, plus `ShellTests.test_keyed_firing_cursor_mutants`.

- Written and unrun: `cargo test --locked -p rtdb-typed-memory --lib embedded_basis_fork_and_restore_agree_on_surviving_restore_endpoints`.
- Recheck the existing missing-entry and retirement fixtures with `cargo test --locked -p rtdb-typed-memory --lib embedded_fork_and_restore_refuse_an_unregistered_cut` and the embedded read and retention suites during qualification.

- Qualify signed SQL apply and repair with `cargo test --locked -p rtdb-fold-persisted --lib index::sql::tests` and the existing embedded signed section controls with `cargo test --locked -p rtdb-typed-memory --lib memory::tests` in the qualification lane.

## PC-D17 Wave 4 · historical keeper replay custody

- Written and unrun: `cargo test --locked -p rtdb-host --lib keeper_owner_feed_replay_cannot_substitute_a_current_head_for_a_selected_transition`.
- Rerun `cargo test --locked -p rtdb-pool-feed --lib continuous_changes_before_gap_are_delivered_first_then_reset` and `cargo test --locked -p rtdb-adapter-cell --lib pool_head_replay_delivers_the_changes_before_a_gap_as_more_then_refuses_only_the_lost_range`.
- Qualify the `pool-feed` source controls for current-head substitution, selected history loss, bounded examination of excluded coordinates and original ceiling preservation.

## PC-D5 Wave 4 · shared live and overlay source selection

- Extended and unrun: `cargo test --locked -p rtdb-fold-persisted --lib a_staged_index_cannot_publish_or_activate_over_an_uncovered_live_prefix`.
- At qualification, run `cargo test --locked -p rtdb-fold-persisted --lib a_partially_indexed_live_segment_repairs_before_the_read_nets_it`.
- Written and unrun: the rebound `section-coverage` mutations for inclusive source boundaries, shared coverage and repair selection, and missing overlay evidence.
## Erase B Wave 3 · founder declaration commissioning

- Updated and unrun: `cargo test --locked -p rtdb-host --lib control_genesis_commissions_the_configured_id_and_refuses_a_replacement` asserts the selected birth has its signed undeclared bound, an exact commissioning replay keeps the declaration, and a conflicting identity has none.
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
- Updated and unrun: `cargo test --locked -p rtdb-host --lib admin_create_provisions_the_kernel_only_on_the_commissioned_database` checks the same-cell mTLS operator read, exact repeat, successful raise and typed lowering over the peer channel.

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
- Updated and unrun: the hosted search fixtures open the same run selection as serving and compaction. Qualify `cargo test --locked -p rtdb-host --test search compaction_publishes_each_trie_with_its_signed_search_section` and `cargo test --locked -p rtdb-host --test search a_missing_signed_search_section_is_repaired_inside_the_capture`.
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
- Written or updated and unrun: `cargo test --locked -p rtdb-host --test flight a_data_submit_replays_an_ended_basis_without_a_published_snapshot`, `cargo test --locked -p rtdb-host --test flight a_speculative_submit_streams_decided_and_refuses_a_basis_from_before_erasure`, and `cargo test --locked -p rtdb-host --test flight a_speculative_erase_on_an_open_scoped_submit_stream_rechecks_suspension`.
- Updated and unrun: `cargo test --locked -p rtdb-adapter-protocol --lib every_reason_and_verb_sets_a_non_unspecified_effect_and_round_trips_through_status`.
- Run `ShellTests.test_an_ended_submit_basis_cannot_preempt_original_key_settlement` and the rebound `adapter-erase`, `reservation-order`, `staged-publication` and `suspension` mutation controls in final qualification.

## PC-D34 Wave 4 · private write candidates

- Written and unrun. Run `cargo test --locked -p rtdb-writer --lib an_expired_reservation_leaves_the_published_prefix_and_footprints_intact` for lapse equality, no reserved key or footprint and same-generation reuse of the unallocated position.
- Updated and unrun. Run `cargo test --locked -p rtdb-writer --lib withdrawing_an_observed_suffix_ends_its_generation`, `cargo test --locked -p rtdb-writer --lib witnessed_write_grant_advances_only_after_position_validation` and `cargo test --locked -p rtdb-writer --lib a_planned_entry_carries_its_grants_version_and_the_append_checks_its_position_holds_it`.
- Run the written mutation controls in `group-commit`, `reservation-order`, `scoped-erase`, `window-pending`, `witnessed-assignment`, `funded-clock-range` and `timed-global` in the authorized qualification lane.

## Erase B Wave 3 · founder declaration at birth

- Written and unrun: `cargo test --locked -p rtdb-tx --lib a_declared_founder_bound_is_signed_at_the_initial_revision`.
- Updated and unrun: `cargo test --locked -p rtdb-adapter-protocol --lib create_decodes_placement_and_preserves_wire_and_verb_refusals`, `cargo test --locked -p rtdb-host --lib hosted_create_requires_cell_wide_recover_and_the_chain_creator_can_read_its_birth`, `cargo test --locked -p rtdb-cell --lib birth_placement_peers_require_the_canonical_tenant_audience`, and `cargo test --locked -p rtdb-cell --lib a_loss_successor_reads_the_live_founder_bound_after_its_parent_is_disposed`.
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

- Updated and unrun: `cargo test --locked -p rtdb-host installations_are_administered_through_the_lifecycle_desk_over_admin_grpc` checks the Admin lifecycle uses the Control placement port for Create while the pool desk still handles Delete.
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
  Run `cargo test --locked -p rtdb-cell --lib home_writer_evidence_checks_the_exact_peer_and_expires_before_frame_release`, `cargo test --locked -p rtdb-cell --lib a_later_name_page_progresses_while_earlier_point_reads_stall` and `cargo test --locked -p rtdb-host --test cell idle_owner`.
  Run `cargo test --locked -p rtdb-host --test cell a_pool_member_requests_an_idle_beacon_from_the_remote_held_owner`.
  Qualify the wrong-node, wrong-writer and refresh-equality controls at the owner opening and the local-advertisement versus remote-publication access boundary.
- pc-d37 exact adapter handoff successor.
  Run `cargo test --locked -p rtdb-cell --lib handoff_releases_the_pinned_frame_only_to_the_authenticated_rank_successor`.
  Qualify the wrong-node, wrong-writer and refresh-equality controls for the outbound `SealHandoff` frame.
- pc-d37 exact follower relay admission.
  Run `cargo test --locked -p rtdb-cell --lib follower_relay_keeps_the_rank_prefix_and_refuses_expired_or_different_peers` and `cargo test --locked -p rtdb-host --test flight a_pool_read_is_relayed_to_its_follower_which_refuses_a_min_cut_it_has_not_applied`.
  Run `cargo test --locked -p rtdb-host --test flight a_pool_head_read_obtains_a_remote_read_index_and_the_follower_answers_that_exact_cut`.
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
  Run `cargo test --locked -p rtdb-host --lib control_retirement_refuses_the_same_unauthorized_order_before_membership` and `cargo test --locked -p rtdb-host --lib hosted_pool_retirement_orders_drain_and_close_through_control`.
  Qualify root rotation and lease expiry during the live-member check before dispatching an authorized retirement.
- pc-d37 remaining writer relay and idle-owner deadline.
  Run `cargo test --locked -p rtdb-cell --lib a_wrong_authenticated_member_receives_no_fence_recovery_frame`, which also covers adapter opening substitution and publication expiry.
  Run `cargo test --locked -p rtdb-host --test cell a_pool_member_requests_an_idle_beacon_from_the_remote_held_owner` and `cargo test --locked -p rtdb-host --test cell the_idle_owner_listener_refuses_non_mark_calls_and_invalid_openings`.
  Qualify repeated idle reconnects after slow Home I/O and claimed scope jobs with a substituted or expired writer candidate.
- pc-d37 named-writer absence and exact recovery basis (slice 3).
  Run `cargo test --locked -p rtdb-cell --lib the_writers_own_advertisement_key_settles_its_named_absence`, `cargo test --locked -p rtdb-cell --lib a_renewal_after_the_listed_lease_defeats_the_summary_negative`, `cargo test --locked -p rtdb-cell --lib a_wake_of_a_head_another_node_writes_redirects_unless_the_exact_writer_is_absent` and `cargo test --locked -p rtdb-cell --lib an_absence_of_another_predecessor_or_writer_seals_nothing`.
  Run `cargo test --locked -p rtdb-cell --test lifecycle`, `cargo test --locked -p rtdb-cell --test declared_loss`, `cargo test --locked -p rtdb-cell --test lifecycle_cutover` and `cargo test --locked -p rtdb-host --features hosted --test cell a_killed_writers_acknowledged_write_is_served_by_the_node_that_fails_it_over` (the failover now settles on the expired exact advertisement of the bound writer node).
  Qualify SHARD's millisecond renewal trace (failed renewals at -1900 and -900, list at -10, publication at 0 with expiry 100 and refresh 2000, renewal at 50 to 3050, lookup at 150), an uncertified-miss provider, a read settling at its key or caller deadline, a lease live at read start that expires in flight, a writer added after enumeration, a head revision change between nomination and seal, ABA with the same writer key at a new epoch, a lost keeper response, and an unverifiable writer binding.
  Qualify the awake timer on a live remote writer (Done without a fence), an unresolved writer (NotYet), and this node's withdrawn handoff writer (reseal), and the receiving `SealAbsent` with a sibling provider failure. Run the `tenure-fences` source mutation controls for the new and rebound laws.
## Erase B Wave 3 · founder opening, CAS predecessor and recorded anchor rotation

- Written and unrun: `cargo test --locked -p rtdb-cell --lib founder_authority`, `cargo test --locked -p rtdb-cell --lib founder_trust_rotation_preserves_historical_openings_and_requires_the_recorded_successor` and `cargo test --locked -p rtdb-cell --lib a_hosted_create_with_no_committed_founder_cannot_birth_a_database`.
- Updated and unrun: `cargo test --locked -p rtdb-cell --test terminal`, `cargo test --locked -p rtdb-deploy --lib only_control_can_write_route_state_and_name_bindings_remain_cell_create_only` and the hosted Admin Create, declared Create and genesis controls above.
- Qualify the exact refusal round trips for `rtdb-wire` and `rtdb-adapter-protocol`, the concurrent rotation and old-founder replay faults, and the pre-rule open without backfill. Run the founder source mutations in the final phase.
- Written and unrun: `cargo test --locked -p rtdb-cell --lib founder_trust_rotation_names_the_predecessor_and_the_exact_anchors`, `cargo test --locked -p rtdb-adapter-protocol --lib founder_opening_status_round_trips_keep_the_definite_refusal` and `cargo test --locked -p rtdb-host --lib admin_create_provisions_the_kernel_only_on_the_commissioned_database` cover the operator rotation codec, definite refusal wire and certified receipt isolation.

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
- Recheck the hosted and embedded parity fixtures with `cargo test --locked -p rtdb-host --test session_serving primary_rows`, `cargo test --locked -p rtdb-host --test session_serving fuse` and `cargo test --locked -p rtdb-typed-memory --lib primary_rows`.
## RG-833 certified Cell projection

- `feat(keys): project each certified database with its live bucket end and witness time`: written and unrun `cargo test --locked -p rtdb-adapter-api --lib evidence::recovery_certificate::tests::wire_recovery_rejects_an_omitted_database_stale_chain_and_destroyed_or_expired_generation` and `cargo check --locked -p rtdb-keys -p rtdb-adapter-api -p rtdb-adapter-server -p rtdb-cell --tests`.
  The test checks that `VerifiedCellCut::certified` returns the manifest entry with the live window's bucket end and the verifying view's witness time, and refuses a database outside the cut.
  Before Control consumes it, map each certified database to Bijection's `VerifiedRecoveryCertificate` and check the bucket end against a changed class window and the witness time against an older view.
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
  Qualify first-view creation and hint-root provisioning under the actual fleet role.
  Verify that listing hints or directory prefixes is denied and a client GET on an unprovisioned zone returns typed storage denial.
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

## Erase B Wave 3 · founder bounds on operator and genesis births

- Written and unrun: `cargo test --locked -p rtdb-cell --lib operator_create_accepts_an_initial_stale_work_bound`, `cargo test --locked -p rtdb-cell --lib a_create_claims_its_id_on_its_receipts_first_dispatch_only` and `cargo test --locked -p rtdb-cell --lib genesis_finishes_a_lost_reply_and_never_recreates_a_disposed_name`.
- Updated and unrun: `cargo test --locked -p rtdb-host --features hosted --lib admin_create_provisions_the_kernel_only_on_the_commissioned_database`, `cargo test --locked -p rtdb-host --features hosted --lib control_genesis_commissions_the_configured_id_and_refuses_a_replacement` and `cargo test --locked -p rtdb-deploy --lib a_control_config_carries_the_exact_genesis_database_id_name_and_pool`.
- Run the Terraform cell fixture `commissioned_databases_publish_the_ids_and_routes_passed_to_control` and the founder-authority and route-journal mutation controls in the final phase.

## Erase B Wave 3 · surviving-witness recovery authority

- Written and unrun: `cargo test --locked -p rtdb-cell --lib a_changed_manifest_or_fence_withholds_surviving_evidence` and `cargo test --locked -p rtdb-adapter-server --lib whole_cell_recovery_refuses_while_the_activation_gate_is_closed`.
- Qualify the same opened database certificate before and after the writer is fenced, rejection of a lost writer route as evidence, live Cell and family view movement, loss-fence or manifest mismatch, scoped reader expiry, bucket destruction and signed floor movement during the open.
- Exercise the active Control assembly against real partner-region material, the qualified witness and the settled loss journal, including definitive missing committed objects and ambiguous reads.
- The explicit deploy state is Disabled until final-phase `FamilyHead.tla` TLC and its controls, qualified durable two-of-three consensus with lease-free ReadIndex and fresh voter identity after disk loss, and former-leader and disk-loss runtime fault tests pass.
- The qualified state also requires real regional material and key custody, the durable shipment and live destruction and issuance journals, keeper-derived tenure, the checked PC-D1 image builder and exposure and replacement installation, and per-class restart, restore and destruction qualification.
- Run the surviving-witness source mutation controls during final-phase verification.
## Coordinated Logkeeper 0.22.0 repin (`ad94dcf1`)

- Build and tests are owed to qualification. Verify both the root and bench lockfiles with Cargo under the pinned revision and verify that an RTDB release links injected-only `logkeeper-net/s3`.
- Run `cargo test --locked -p rtdb-log --lib birth_and_unborn_retirement_share_one_domain_slot_across_pools`, `a_never_run_zone_denies_the_client_hint_read`, `both_annex_objects_share_the_head_identity_and_stay_outside_its_census`, and `prepared_park_cut_is_immutable_and_bound_to_its_transition_and_annex`.
- Run the Cell lifecycle birth and discard regressions, the key-home primary-denial regression in `rtdb-keys`, and the deploy keeper renewal and signed S3 parity fixtures.
- Run the IAM rendering parity tests and first-time control-register reads under the actual node and follower roles.
- Run the keeper-fleet Terraform policy fixture `keeper_hints_and_directories_stay_in_the_cell_and_storage_domain` and `cargo test --locked -p rtdb-deploy --lib logkeeper_heads_are_read_created_and_swapped_only_within_the_nodes_domain`: no keeper, node or follower list grant on hint or directory prefixes (revert of `13ee874c14`).
- Qualify initial pool-directory creation and first signed view under the fleet role. The pin includes Logkeeper `6145d033`, whose decoder accepts exactly the all-zero provisioned epoch-zero head; run the signed S3 parity regression that reads back `ViewFollower::provision`'s bytes through epochs one and two.
- Recapture the four never-placed writer fixtures in `rust/crates/writer/tests/fixtures/shard-n1` from the qualified format-25 build with `RTDB_N1_CURRENT=<output> cargo test --locked -p rtdb-writer --lib a_capture_is_deterministic`. The frame captures carry segment IDs and depend on signed genesis bytes. Run `n1_frames_keyring_names_and_units_equal_the_qualified_golden` on those captures.
- Hint trie v2 (contract 0.22.0): run `cargo test --locked -p rtdb-log --lib keeper::tier::tests` (provisioned zones, member lookup by leaf walk only, cached named splits) and `cargo test --locked -p rtdb-host --features hosted --lib logkeeper_logs::tests` (a deleted zone root fails the refresh).
  Qualify against a live fleet that a node's refresh fails until each zone's keeper rewrites its v1 root as v2, then succeeds.
- Hint trie failure semantics: run `cargo test --locked -p rtdb-host --features hosted --lib a_configured_zone_no_keeper_provisioned_fails_the_refresh_instead_of_reading_empty`, `cargo test --locked -p rtdb-deploy --lib mounted_s3_registers_and_logkeeper_use_independent_physical_namespaces` and `cargo test --locked -p rtdb-deploy --lib effective_register_bucket_policy_preserves_conditional_heads_and_annexes` (node reads of the zone trie root).
- Qualify the keeper's format-25 segment genesis and header vectors, segment wire D6, owner WAL `LKAOW2:` with store version 6, and the deliberate rejection of older head, segment and keeper store formats.

- Written and unrun: `cargo test --locked -p rtdb-adapter-api --lib fenced_database_evidence_requires_the_exact_settled_loss_and_live_reader`.
  It covers the settled writer generation and the reader's exclusive expiry on the checked cut passed to the image verifier.
