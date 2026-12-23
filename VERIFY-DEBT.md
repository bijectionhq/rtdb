# Verify debt

The owner ordered the full end-to-end implementation first, with build, test and proof deferred to one final qualification pass (2026-12-04).
This file is the endgame checklist for that pass.
The final pass works through it at one RTDB and Logkeeper SHA pair, checks every box, and deletes the file in the same commit as the last green run.
Every push to `main` is preceded by a manual `dev/check-static.sh` run.

## Ledger rules

- A commit that lands behaviour with unrun tests or proofs appends one bullet to [Incoming](#incoming): the commit subject, the exact commands, and any qualification a passing test does not show.
- Everything after the Incoming heading is untriaged, whatever its heading level.
- A triage folds Incoming into the sections above: commands into the crate sweep (§6) or the gates (§4), and qualifications that a green suite does not discharge into §8.
- A check whose crate, test target, named test or shell rule no longer exists is retired at triage, not carried.
- Never mark a box from a run on another SHA; record the SHA and date beside a box only as evidence for the final pass.
- `python3 verification/rtdb/debt.py` prints each owed check once, the one that blocks the most others first, with the command that records its pass.
  Its `--write` removes an entry that says nothing but checks when all of them passed on exactly the inputs of this checkout, whatever SHA they ran on, and notes under other entries which of their checks passed.
  Only Lean modules, Verus areas and Link areas leave such records.
- Resolve a rebase conflict in this file by hand: keep every bullet either side appended to Incoming, and drop any edit to text the triage archived rather than restoring it.

## Triage at ac5956bdde (2026-12-14)

- The per-commit ledger (5,260 entries, 2.30 MB) was consolidated into this checklist.
  Its full text, with every per-commit qualification note and `Verify:` trailer re-point, is preserved at [RTDB revision ac5956bdde](https://github.com/bijectionhq/rtdb/blob/ac5956bdde7e442bf09a880c6605cd0184357e36/VERIFY-DEBT.md); `L<n>` links below point into it.
- 3,975 cited checks no longer exist at ac5956bdde (the crate was deleted, or the test target, named test or shell rule is absent) and were retired; 427 entries cited nothing else.
  Most belong to mechanisms deleted with S3E and the placed runtime (`rtdb-shard`, `rtdb-multi`, `rtdb-node`, `rtdb-db`, `rtdb-e2e`, `rtdb-testkit`), the classic and owned-relation deletions, and the crate splits that renamed or rewrote tests.
- 10,537 cited checks still resolve; 932 of them name a test that moved to another crate and are counted under its current crate.
  Every one of them runs inside the crate sweep in §6 or the gates in §4.
- 710 entries carried no runnable check; the standing ones are in §1, §3, §7, §8 and §9, and the rest were historical notes (landing records, review summaries, superseded rulings).

## Run first

- [ ] **A key cannot be serialized, and one type holds a credential's text.** Nothing was compiled, tested or proved, and `dev/check-static.sh` was not run.
  `rtdb-outbound` no longer enables `zeroize`'s `serde` feature, so no `Zeroizing` in the workspace implements `Serialize`. `ClientIdentity`, which holds a private key, `TransportSecurity` and `TrustAnchors` lost theirs.
  Both lockfiles were edited by hand: `zeroize` lists no `serde`, and `rtdb-deploy` lists `rtdb-auth`. Check them with `cargo metadata --locked`. A `serde` that returns there names a dependency that enables the feature again.
  `cargo check --locked --workspace --all-targets`, then `cargo test --locked -p rtdb-outbound -p rtdb-deploy -p rtdb-auth -p rtdb-identity -p rtdb-keys -p rtdb-lineage -p rtdb-writer -p rtdb-flight-sql`.
  The lineage secret now comes back as a `DataKey`, and the credential key of Flight sessions, the simulation's key seed and the token file's text are zeroed. An invalid AWS token file is reported by line and column, because the parser's own text can quote a value.
  This workspace still pins a Logkeeper whose `keyhome` can put the raw answer of a failed KMS `Decrypt` in an error message. Logkeeper `c3ca0a18d` closes it: move the pin with the version-fence change that its `VERIFY-DEBT.md` asks for.
  Not zeroed: `ring`'s and `rcgen`'s own keys, the SDK's response buffers and the environment map of `SecretRef::Env`.
  A refused `ALTER USER .. WITH PASSWORD` printed its password in the refusal, by reading; the statement no longer keeps it. The capability chain of a PostgreSQL start is a `Zeroizing`.
  Run the tests of `rtdb-sql-syntax`, `rtdb-sql` and `rtdb-pgwire`; both lockfiles got `zeroize` for `rtdb-pgwire` by hand.
  Bijection's `verification/gate/credential_fields.py --rtdb PATH` reads this repository's sources and lockfiles.

- [ ] **A regional replacement of a source with signed row addresses opens.** Before `fix(history, database)!: a line says from which version its row addresses are signed`, `imported_birth` kept addresses that name the source, and the opening of the image refused them, so a lost region could not come back. Nothing below was compiled or run.
  `cargo test --locked -p rtdb-writer pipeline::fork::import` (new: `a_replacement_opens_with_the_addresses_its_source_signed`; every other test there opens a replacement of a source that signs, `a_replacement_reopens_from_its_first_root_over_its_whole_log` first).
  `cargo test --locked -p rtdb-fold-persisted history` (new: `a_checkpoint_says_from_which_version_its_line_is_signed`, `a_line_is_signed_from_the_first_commit_after_its_schema_is_admitted`, `a_fork_is_signed_from_the_commit_after_the_cut_it_inherits`, `a_filtered_fork_is_signed_from_the_first_commit_of_its_own_log`, `a_replacement_keeps_what_its_source_signed_under_the_sources_id`, `a_replacement_of_a_fork_is_signed_from_where_the_fork_was`, `a_restore_in_place_drops_undone_addresses_and_keeps_where_the_line_is_signed_from`).
  `cargo test --locked -p rtdb-database adapter_changes` (new: `a_keyed_page_from_before_the_signed_line_is_refused_and_the_ordinary_feed_reads_every_row`).
  Verus `feed_delivery` (new source `signed_line.rs`, 5 laws, 6 controls), the shell gate `row-addresses` with its 9 new mutants, the census, and the builds of `rtdb-tx`, `rtdb-adapter-server` and `rtdb-host`.
  The checkpoint format changed: `rtdb.fold.RowAddressHistory` gains `signed_from = 2` and `continued = 3`. Its schema id in `placed-only-descriptors-frozen.json` (`open_schema_ids`) and `tools/crate-graph/persisted-names.json` are not regenerated. A checkpoint written before the change does not open.

- [ ] **Every change of a typed row signs an address, and a page of several places leaves out no receipt before its end.** Nothing was compiled, tested or proved.
  `cargo test --locked -p rtdb-tx db_writer` (new: `only_a_typed_row_is_never_erased_whole`) and the erase suites of `rtdb-tx`, `rtdb-writer` and `rtdb-host`: a record with the whole-row erase of a typed row is refused now.
  `cargo test --locked -p rtdb-database adapter_changes` for the pages that `keep` fills, Verus `feed_delivery` (2 new laws, 2 new controls), and the shell gate `row-addresses` (4 new mutants).

- [ ] **A grant over one database creates that database and splits it.** Nothing was compiled, tested or proved.
  `cargo test --locked -p rtdb-trust` (changed: `erase_and_export_under_the_assignment_root_apply_only_where_the_birth_names_the_stable_key`).
  `cargo test --locked -p rtdb-adapter-server hosted` (new: `a_grant_over_one_database_creates_only_the_database_that_it_names`, `a_create_without_a_feed_key_is_compared_under_the_id`; changed: `a_grant_over_one_database_is_refused_on_every_other_also_under_its_name`, `a_hosted_caller_forks_attaches_and_splits_only_a_database_that_it_reaches`).
  Verus `lifecycle_access` (law `a_chain_over_one_database_creates_with_recover_and_splits_with_shape` and control `recover_splits_the_database` replace two others), and the shell gate `lifecycle-receipts` (2 new rules, 5 new mutants).
  A split whose children were forked from another database now needs the caller in the audience of that database, under every grant.
  Only comments changed in `rust/proto/cell/lifecycle.proto`; its generated descriptors were not regenerated.

## 1. Release blockers

- [ ] **EQUIV-RECOVER (security, with the owner)** [L127] [L131] [L344].
  If a segment's signing key is held by a second party, a failover's fence-and-recover adopts whatever the keepers accepted under that key, so a keyed retry can settle against forged history.
  RTDB records the keeper-verified held chain, quarantines the database before ordinary recovery, and can accept an exact fenced end or terminally drop the database without replay.
  The bounded Hot seal selects only an exact fenced quorum and refuses a prefix-only quorum or an intervening replacement.
  The rootless Drop source selects the exact incident with a keeper-fenced terminal cut and checks the published Drop before fresh admission.
  Absent held evidence gives authority to delete and none to clear.
  That Drop fences the segment and ends it empty, or at a batch that a fenced quorum holds as its last.
  No authority is produced for insufficient matching keepers, unreadable openings or a gap before that segment.
  Two keepers that hold different last batches at the same position, with the third below it, leave no such batch.
  That Drop is refused on every retry, because Logkeeper repairs no lagging keeper toward a chosen batch.
  Qualify the selected-CAS and publication interruption cuts, replay-free generation coverage, journal restart after key loss and disagreement between key homes.
  The incident does not identify which writer was honest or prove physical deletion.
  Exercise distinct incident digests, conflicting tips, signed higher commits, lost installation replies and repeated replacement before qualification.
  Until then the `WriterEquivocation` incident names the position after which history is unverified.
- [ ] **LKVIEW-v1 paired rollout (deploy blocker, audit-4 B4)** [L125] [L345].
  FORMAT 193 pins LKVIEW-v1 on Logkeeper main.
  Before rollout, build and run the paired revisions and verify source delivery, membership fencing, and split and merge continuity with the production directory enabled on every acceptor.
- [ ] **Authorization noninterference findings S1, S3 and C3: closed in code, awaiting the qualification run** [L6888].
  No `rtdb-host` contract carries an `OPEN` marker, so all three run by default.
  `fix(query): project the admitted catalog for restricted readers` closes S1 (`restricted_catalog_projects_the_visible_schema`).
  `fix(query): admit no metric sample to a restricted reader` closes S3 (`hidden_writes_do_not_change_reported_metric_values`).
  `test(host): enforce tenant membership proof without the OPEN marker` enables C3 (`tenant_membership_requires_proof_of_the_account`), which session admission already enforced.
  Run `cargo test --locked -p rtdb-host --test authz_noninterference`, `cargo test --locked -p rtdb-host --test sql_search_visibility`, `cargo test --locked -p rtdb-host --test catalog` and `cargo test --locked -p rtdb-plan --lib system_catalog_columns_are_ordered_alphabetically_and_place_demands_match_families`.
  `check_two_worlds` now compares answered catalog relations for the restricted reader instead of two refusals.
  The S1 contract's 7 `visible_rows` columns (`_id`, `body`, `divisor` and the four temporal columns) come from reading the source, not from a run.
  Process series without a database tag still reflect every attachment's work for an unrestricted reader; the suite does not compare them across tenants.
- [ ] **Whole-Cell recovery (RG-833) before production use** [L7759].
  The deploy provider wires `ReplicaRecoveryKeys`, `KeyHomeRecoveryKeys`, `KeeperTenures`, `MaterialEvidence`, `RegionalFamilyMaterial` and `WitnessRecoveryAuthority`.
  Cell assembly supplies `WitnessCaptureBinding`, `ImportedRoots` and `RegionalReplacementInstaller`.
  `RecoveryActivation::require` still refuses pending owner qualification of MRSC, regional custody, keeper evidence and the full capture, exposure and installation path.
  Exercise delayed exposure after a newer revision, changed erase obligations at the same cut, witness loss between settlement and admission, and same-node takeover during writer open.
  Qualify the regional correspondence across independent operator and pool routes before activation.
  Exercise a changed catalog at the same certified cut, missing closures, missing genesis, expired readers, reassignment and signer rotation.
  The Control receipt binds the reopened Empty-based root, the imported singleton commits that root, and the pool seals the observed head.
  Store lineage retains the singleton header digest separately.
  Then regenerate and exercise the Bijection adapter against the three Cell recovery RPCs and the typed `DeclaredLossBirth` wire arm.
  Do not open `RecoveryActivation::require` before each of these is closed:
  - The replaced source's bytes have an owner: the operator who destroys them and states it with `rtdb destroyed-region`. Until then the status answers pending and names the region. No request reaches a source that returned, and no evidence backs the statement.
  - An image still lists the family's retirement effects at the capture as reflected by its base (`WitnessCaptureBinding::bind`), with no evidence from the export. Every closure is masked and owed from birth, so no erased unit is readable through it. Nothing commits a retirement today, and the caller that will must supply that evidence.
  - The birth root of a replacement lists every erase by unit its family ever issued. Nothing bounds that list.
    It sits in the root bytes of the `Cold` head value, so a large family may pass the register store's item limit and have its birth refused every time (inferred; the limit was not read).
    The first writer also appends one resolution per closure before `require_family_resolved` allows a first root, and `birth_masks` are not counted against `erase_ledger_bytes`.
    Keep the list in an object of its own with its digest in the root, or certify a compact set of closed units. Drop no retired erase without evidence that the image no longer holds its units.
  - What the import's masking does to a unit under legal hold has not been checked.
  - A database with a punctured file or archived run that no rewrite has replaced yet can be exported. The export reads each object whole under its own keys and follows no successor, so it is refused until a rewrite drops the object. Name what recovers such a database.
  - `EraseLedger::prepare_family_erase_seal` has a production caller. Only a test calls it today.
- [ ] **Hold rework** [L5530].
  §2.10-H.1.3 requires correspondence for the exclusive mask publication phase of the family-root hold fence and its drain of registered descendant append claims (PROOF-TASKS `§2.10-H H-c` and `H-h`).
  Add regressions for a root erase strictly between lease renewals and the byte-identical reservation checkpoints.

## 2. Owner decisions in force

These are rulings, not debt; they stay true until the owner changes them [L126].

- Azure and GCS object-store backends are kept: no lane deletes `rust/crates/azure`, `rust/crates/gcs` or the edges that back them.
- EQUIV-RECOVER is approved as designed and in implementation.
- Owned relations, worlds and hosted controls stay deleted.
- In SQL, NaN is the greatest number and equals itself, as in PostgreSQL, and every NaN bit pattern is one value (2026-12-22; `spec/sql.allium` Equality and order).
- GROUP BY, DISTINCT and set operations keep local and zoned timestamps apart, while filters and joins compare their instants (2026-12-22; `spec/sql.allium` Equality and order).
- Schema erasure of field names that themselves contain personal data awaits an owner decision (c7, 2026-12-04; PROOF-TASKS `Open product items`).

## 3. Ignored and environment-gated tests

The tree carries four `#[ignore]` tests besides the `rtdb-acceptance` launcher service, after the three `OPEN` authorization contracts were enabled (§1); every placed-Multi suite the ledger listed as ignored was deleted with its crate.

- [ ] `rtdb-s3` MinIO contracts `blob_store_contract_over_minio`, `blob_store_operations_over_minio_without_the_lifecycle_probe` and `register_contract_over_minio`: run `dev/s3-contract-minio.sh` against a disposable MinIO with TLS.
  The local rerun passed strict open and the register contract.
  The blob contract passed multipart completion, completion lookup, and paginated listing, then failed when MinIO accepted a stale `If-Match` on `DeleteObject`.
  The matching-tag delete and final read after deletion were not reached.
- [ ] `rtdb-conformance` `adapter_server` in `tests/adapter.rs`: needs the disposable Store fixture owned by Atlas.
- [ ] FFI suites on a real cell [L159]: stand up a cell (registers, a Logkeeper deployment with its keeper hints, the control process) and name its node identities in `RTDB_FFI_CELL`, then run `cargo test --locked -p rtdb-ffi`.

## 4. Static and proof gates

- [ ] `dev/check-static.sh` and `python3 -B dev/test_check_static.py`.
  Evidence: passed at `55ada49984` (2026-12-14) and before every push since.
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
  Later on 2026-12-14 it failed on two unclassified shells, `verification/rtdb/shells/aws-credential-composition.json` and `oidc-issuer-exchange.json`, which their landing lanes must classify.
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

### Open at the end of the pass of 2026-12-22

None of these is started. Each needs a change to the product, and no test in this file closes it.

- [ ] **A read suspension that is relied on has no alert and no runbook.**
  `relied_on` (`cell-records/src/records/restore_step.rs`) keeps a caller from lifting a suspension that a judged Drop rests on.
  A Drop that was judged and never repeated, or whose hold came late, leaves the database stopped, and only an operator can give it back.
  Owed: the operator's view shows `relied_on` and what it rests on, the caller can withdraw its Drop safely, an incident stands while such a suspension is older than a Drop takes, and a runbook.
- [ ] **A living child is told as Gone after a lost receipt.**
  The replay of a one-step fork whose child was born, but whose receipt was not written before the parent ended, answers Gone though the child lives.
  A caller would order a second fork.
- [ ] **The alert of a masking mark that no writer can decide does not stand.**
  Such a mark (`writer/src/pipeline/erasure.rs`, `put_mark_back`) stops new readers and erases until a person acts, and it is told once for each writer.
  Owed: the alert stands until its cause is gone and carries the operator's instruction.
- [ ] **The register accesses of a node were compared with its policy only for a pool move.**
  That table is in `dev/architecture/control-plane.md`, with the test `a_node_may_do_all_that_a_pool_move_asks_of_it`.
  Owed: the same for loss, replacement, disposal, review and the balancer, and a static check that compares each access with `deploy/src/iam.rs`.
  Known: a node's deletes of pool-mutable, cell-mutable and domain-mutable keys carry no If-Match condition in the policy. A missing key in another pool reads as 403 and not as absent. Not known: whether the deadline index of fd5efa5d56 was refused on AWS after 5e069406e7 took the grant of its raw keys.
- [ ] **Q12: the row key is not shown to order as the layout of a point says.**
  The row stands as missing in `verification/rtdb/TRACE.md`.
  Owed: contracts on `row_key_into`, `split_key` and `place_key_range` in `value/src/place.rs`, a Lean statement and a control. The length of a place is written in 16 bits, so a place over 65,535 bytes would alias another one unless a caller refuses it first.
- [ ] **The erase mask's order has no contract.**
  Owed: contracts on `EraseMark::covers` and `ErasedIids::slot` (`fold-core/src/erasure/mask.rs`), and a Lean statement that compares time, version and ordinal together.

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
  - Exercise the E4 issuer-ledger seal through the mounted family witness and verify that a reopened recovery image carries the erase to its replacement.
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
  - Qualify the assembled witness, regional key and material readers, barrier and shipping journal, image builder and signed birth installer under RG-833 above. [L7762]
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

- feat(crate-graph): deciding crates use only approved third-party crates.
  By reading only; the check and its controls have not run, and each library was placed by its purpose without an audit of its source.
  Run `python3 -I -B tools/crate-graph/tools/test_ideal.py` and `python3 -I -B tools/crate-graph/ideal.py --check`.
  Parquet lost its `snap` and `lz4` codecs, because every file RTDB writes is ZSTD or uncompressed, and Arrow's `ffi` is on only for `rtdb-ffi`.
  Run `cargo metadata --locked` in the root and in `bench`, then the tests of `rtdb-format` and `rtdb-ffi`.
- feat(verify): rank and drain this ledger (`debt.py`), and record each Lean module that a build reached.
  No line of `debt.py`, `debt_estate.py` or `debt_selftest.py` has run, and nothing was drained.
  Run `python3 -B verification/rtdb/debt_selftest.py`, `python3 verification/rtdb/link/run.py --selftest` (the texts and the key of an area moved into `area_texts` and `area_key`), then `python3 verification/rtdb/debt.py --limit 0` and compare its queue with this file.
  Run one Lean module and one Link area with `verify_changed.py`, and check on another machine that `debt.py` reports both as passed.
  Read the diff of the first `debt.py --write` before it lands.
  TLA+ suites, crate tests, shell rules and dependency areas leave no record that it reads.
- build(lint): deny a lock or `RefCell` guard held across an await, in every crate that takes the workspace lints.
  Run `cargo clippy --locked --workspace --all-targets`. No guard was found by reading; Clippy has not run. `bench` and `lang/rust` keep their own lints.
- fix(lineage): keep a hold lease unknown until its last write is answered.
  Run `cargo test --locked -p rtdb-lineage hold_fence`, `cargo test --locked -p rtdb-writer pipeline::tests`, `python3 verification/rtdb/census.py` (`census.tsv` counts the functions of `hold_fence/gate.rs` and was not regenerated) and shell `hold-gate-store-down`, whose pattern now names `lease.held()`, with its mutants.
  No test drops a lease write in flight; the tests store the write and discard its answer.
- refactor(deps): crates declare only the libraries that their code names.
  Written by reading only, and the edges of `Cargo.lock` and `bench/Cargo.lock` were computed from the manifests.
  Resolve both workspaces with `--locked`, then build and test `rtdb-auth`, `rtdb-azure`, `rtdb-budget`, `rtdb-catalog`, `rtdb-deploy`, `rtdb-erasure`, `rtdb-eval`, `rtdb-flight-sql`, `rtdb-gcs`, `rtdb-host`, `rtdb-identity-aws`, `rtdb-native-api`, `rtdb-outbound`, `rtdb-pgwire`, `rtdb-plan`, `rtdb-read-tiers`, `rtdb-scratch`, `rtdb-store`, `rtdb-tx`, `rtdb-typed-memory` and `rtdb-unit-store`.
  Build each of them once without its tests, because some dependencies moved to `[dev-dependencies]`.
- fix(log, unit-store, erase-ledger, erasure, reclaim-ledger): open every stored object behind the tag of its format and version.
  Ten kinds of stored object had no version: annex control records, seal preparations, installed keepers, object admissions, the held-answer fence, erase entries and pages, erase retirements and their head, erase progress, erase metadata patches and the restore version pointer. Staged payload custody read its fields before its version. `dev/architecture/version-fence.md` holds the audit.
  Written by inspection only. Nothing was compiled, tested, proved or linted, and `census.tsv` was not regenerated.
  Run `python3 verification/rtdb/census.py`, the shell checks with their mutants (`format-tags`, `shared-reach`, `restore-scales`), the Verus areas `format_tag`, `page_reach`, `physical_admission`, `erase_mark` and `system_time` with their controls, and `cargo test --locked -p rtdb-value -p rtdb-log -p rtdb-unit-store -p rtdb-erase-ledger -p rtdb-erasure -p rtdb-reclaim-ledger -p rtdb-writer -p rtdb-cell`.
  Every object of these kinds written before this commit is refused, so an existing store has to be created again.
  The next Logkeeper pin at or after `938ae0279` versions the two scan positions. It changes `log/src/scoped_head.rs` `put_directory` and `put_cursor` with their raw sixteen-byte tests, `scoped_head/annex_records.rs` `provision_annex`, which writes sixteen zero bytes for both cursors, and the pass-through in `log/src/seat.rs`.
- fix(link): rename the seven spec functions whose name a method repeats, so that their areas can be translated.
  The translator refuses a source that declares a registered name twice. `needs`, `ended`, `bears`, `opens`, `admits`, `leaves` and `timed` now end in `_spec` in the contracts, laws, controls and equivalences. The methods keep their names.
  Run `python3 verification/rtdb/link/run.py --no-cache --area cap_settlement --area lineage_membership --area root_cover`, the Verus areas `cap_settlement`, `lineage_membership` and `root_cover` with their controls, and `cargo test --locked -p rtdb-fold-persisted -p rtdb-lineage`.
- docs(verification): render the index tables of `TRACE.md`, `SHELL-LAWS.md` and `link/inventory.md` from the spec, the manifests, the shells and the markers.
  Nothing was run, so three regions say "Not rendered yet" and the table of link theorems still has its old rows (7 areas missing, 15 out of date).
  Run `python3 verification/rtdb/test_proof_index.py`, then `python3 verification/rtdb/proof_index.py --write`, read the diff, and run it with `--check`.
  The old premises of `DeclaredLoss` named `LossDeclaration.UnendedTailClaimSettlesByFrontier`, which the guarantee's `premises:` line does not have and which the spec says needs no premise.
- refactor(link): read registrations from `lean-link` comments in the Rust source (`4a340ab3b9`, `0ef3cac630`).
  Run `python3 verification/rtdb/link/run.py --selftest`, `python3 verification/rtdb/link/run.py --no-cache` over every area with its controls, the Verus areas whose sources gained a marker, `python3 verification/rtdb/census.py` and the shell checks.
  Not shown by a passing run: that the four `logkeeper/` entries left in `specs.json` match the Logkeeper sources at the pin.
- refactor(index, fold-persisted): hold clearance sections and changed pages in key order.
  Run `cargo test --locked -p rtdb-index total::clearance`, `cargo test --locked -p rtdb-fold-persisted history::clearance`, `cargo test --locked -p rtdb-fold-persisted catalog::pages`, `cargo clippy --locked -p <crate> --all-targets -- -D warnings` for `rtdb-index`, `rtdb-fold-persisted`, `rtdb-catalog`, `rtdb-cow-tree`, `rtdb-erase-ledger`, `rtdb-fold-core` and `rtdb-row-deadlines`, which now deny `clippy::disallowed_types`, and `python3 -I -B tools/crate-graph/purity.py --selftest` and `--check`.
  Not measured: the cost of `OrdMap` against the hashed map in `ClearanceSection` for a table with many groups.
- refactor(tx, format, columnar, query): hold no hash order in the crates that decide.
  Run `cargo test --locked` for `rtdb-columnar`, `rtdb-format`, `rtdb-tx`, `rtdb-resolve`, `rtdb-eval`, `rtdb-plan`, `rtdb-query-operators` and `rtdb-geometry`, `cargo test --locked -p rtdb-writer pipeline::replay` and `cargo test --locked -p rtdb-reclaim-ledger collection`, Clippy with `--all-targets -- -D warnings` on every crate that `DECIDING` in `tools/crate-graph/purity.py` names, and `python3 -I -B tools/crate-graph/purity.py --selftest` and `--check`.
  No test asserts that the owners of a decoded dictionary column come in dictionary id order. Not measured: the ordered maps in the gather, unnest and LIKE_REGEX paths against the hashed ones.
- fix(writer): never answer a write the log may hold as not applied (P3-05, lane 05).
  Run `cargo test --locked -p rtdb-writer recovery::tests`, `cargo test --locked -p rtdb-writer submission::tests`, `cargo test --locked -p rtdb-value error::tests` and `cargo test --locked -p rtdb-host --features hosted --test flight v1_contract`, then the `group-commit`, `append-witness` and `fired-row-dues` shell rules after their P3-05 re-points.
  Qualify a burst whose batch splits across keeper groups, with the second group refused `Fenced`, `PastEnd` or `Expired` after the first committed: every write of the batch answers `rtdb.writer/write-outcome-unknown` (`MAY_HAVE_APPLIED`, `40003` on pgwire) and a same-key retry after the writer recovers returns the first receipt. Qualify an injected equivocation reaching a native client as `MAY_HAVE_APPLIED` with no retry.
- pc-d37 named-writer absence and exact recovery basis (slice 3).
  Run `cargo test --locked -p rtdb-cell --lib the_writers_own_advertisement_key_settles_its_named_absence`, `cargo test --locked -p rtdb-cell --lib a_renewal_after_the_listed_lease_defeats_the_summary_negative`, `cargo test --locked -p rtdb-cell --lib a_wake_of_a_head_another_node_writes_redirects_unless_the_exact_writer_is_absent` and `cargo test --locked -p rtdb-cell --lib an_absence_of_another_predecessor_or_writer_seals_nothing`.
  Run `cargo test --locked -p rtdb-cell --test lifecycle`, `cargo test --locked -p rtdb-cell --test declared_loss`, `cargo test --locked -p rtdb-cell --test lifecycle_cutover` and `cargo test --locked -p rtdb-host --features hosted --test cell a_killed_writers_acknowledged_write_is_served_by_the_node_that_fails_it_over` (the failover now settles on the expired exact advertisement of the bound writer node).
  Qualify SHARD's millisecond renewal trace (failed renewals at -1900 and -900, list at -10, publication at 0 with expiry 100 and refresh 2000, renewal at 50 to 3050, lookup at 150), an uncertified-miss provider, a read settling at its key or caller deadline, a lease live at read start that expires in flight, a writer added after enumeration, a head revision change between nomination and seal, ABA with the same writer key at a new epoch, a lost keeper response, and an unverifiable writer binding.
  Qualify the awake timer on a live remote writer (Done without a fence), an unresolved writer (NotYet), and this node's withdrawn handoff writer (reseal), and the receiving `SealAbsent` with a sibling provider failure. Run the `tenure-fences` source mutation controls for the new and rebound laws.

- Coordinated Logkeeper 0.23.0 repin (`83970bd3`): `build(log): pin Logkeeper 83970bd3 (contract 0.23.0)`.
  Verify the root and bench lockfiles with Cargo under the pinned revision (both were edited by hand: rev and `logkeeper-contract` 0.22.0 to 0.23.0; upstream dependency sets unchanged).
  Run `cargo check --locked -p rtdb-log -p rtdb-host -p rtdb-cell -p rtdb-adapter-server --all-targets` for the `HeadRegister` split (`ScopedHeadRegisters` is a `HeadRegister`, not an `Objects`), `KeeperStore`, the `PoolFeed` trait methods and `SegmentReads::quorum_fence` in every mock.
  Run `cargo test --locked -p rtdb-log --lib seat::tests` (`takeover_of_an_uninstalled_placed_frame_refuses_after_one_put`, `roll_recovery_stops_at_the_first_judge_refusal`, now counted above the judge), `cargo test --locked -p rtdb-log --lib scoped_head`, `cargo test --locked -p rtdb-log --lib keeper::tier::tests`, `cargo test --locked -p rtdb-log --lib memory` and `cargo test --locked -p rtdb-host --lib logkeeper_logs`.
  Run `python3 verification/rtdb/shell_gate.py --logkeeper-root <83970bd3 checkout>` and `--selftest` with the same root: the frame-commitment, restorable-floor and unborn-retirement dependency laws were rebound to the windowed keeper history and the `HeadRegister` field (`self.register`); `logkeeper-seat-roll.json` "the segment key write is create only" already failed at `ad94dcf1` and still does.
  Qualify keeper store version 7 (a checkpointed tombstone keeps its genesis scope and writer key) and the refusal of version 6 keeper media, and a `Bucket` that reports object sizes (`list_sizes`) skipping key-home tombstones without a GET.

- PC-D37 awake recovery over a certified quorum fence: `fix(cell): recover a live member's failed handoff only over a certified quorum fence`.
  Run `cargo test --locked -p rtdb-log --lib keeper::tier::tests::a_quorum_fence_is_certified_at_the_fenced_end_only_once_a_quorum_fenced_and_writes_nothing` and `cargo test --locked -p rtdb-log --lib keeper::tier::tests::a_quorum_fence_acts_only_on_a_certificate_that_verifies_again_here`.
  Superseded in the cell by `fix(cell): redirect the awake due to a live writer before any quorum-fence round` (next entry).
  Run the `tenure-fences` source mutation controls for the four new and rebound laws.

- PC-D37 awake live redirect before the quorum fence: `fix(cell): redirect the awake due to a live writer before any quorum-fence round`.
  Run `cargo test --locked -p rtdb-cell --lib due_runner::node_executor::tests` (`a_live_writer_redirects_and_the_awake_due_is_done_without_a_quorum_round`, `an_unresolved_writer_is_recovered_only_by_proving_its_segment_fence`, `a_not_live_writer_under_a_certified_quorum_fence_is_seated_over_its_exact_revision`, `a_not_live_writer_under_an_unknown_quorum_fence_leaves_the_awake_due_to_retry`, `a_certificate_for_another_segment_is_corrupted_never_a_basis`, `a_contradicting_fence_round_surfaces_as_the_typed_corrupted_refusal`).
  Qualify end to end on a hosted cell: a healthy remote writer (live at read start: the awake due redirects and answers Done, and no quorum-fence round is read); a writer whose exact read is Unknown and whose segment a quorum fenced (seated at the exact Hot revision); the same with one keeper unreachable (Unknown round: the due retries, no seal); a settled absence (fenced through the wake as before); and a writer's own roll racing the recovery (one exact CAS wins).
  Run the `tenure-fences` source mutation controls for the restored live-redirect law and the rebound quorum-fence law.

## RG-833 certified Cell projection

- `feat(keys): project each certified database with its live bucket end and witness time`: written and unrun `cargo test --locked -p rtdb-adapter-api --lib evidence::recovery_certificate::tests::wire_recovery_rejects_an_omitted_database_stale_chain_and_destroyed_or_expired_generation` and `cargo check --locked -p rtdb-keys -p rtdb-adapter-api -p rtdb-adapter-server -p rtdb-cell --tests`.
  The test checks that `VerifiedCellCut::certified` returns the manifest entry with the live window's bucket end and the verifying view's witness time, and refuses a database outside the cut.
  Before Control consumes it, map each certified database to Bijection's `VerifiedRecoveryCertificate` and check the bucket end against a changed class window and the witness time against an older view.

- E2 stays disabled until the final owner phase checks the Lean `RTDB.Erase.FamilyHead` model (`verification/rtdb/RTDB/Erase/FamilyHead.lean`) with its baseline, negative controls and reachability witnesses in `verification/cases/lean-FamilyHead.json`, qualifies the DynamoDB MRSC recovery witness table across its three regions (strongly consistent reads and version-conditioned puts from both replicas, refusal by an isolated replica under AWS FIS region isolation), and passes concrete runtime fault tests for an isolated region, a replicated write conflict on the lost writer fence and the loss of the serving region.
- E4 stays disabled until the final owner phase checks the Lean `RTDB.Erase.FamilyHead` model (`verification/rtdb/RTDB/Erase/FamilyHead.lean`) with its baseline, negative controls and reachability witnesses in `verification/cases/lean-FamilyHead.json`.

- Written and unrun: `cargo test --locked -p rtdb-adapter-api --lib fenced_database_evidence_requires_the_exact_settled_loss_and_live_reader`.
  It covers the settled writer generation and the reader's exclusive expiry on the checked cut passed to the image verifier.

- `rtdb-deploy` build break, found by source review at `8664418e5c`: `decode_with_environment` in `rust/crates/deploy/src/config.rs` still matches `CloudObjects::Azure`, which 3fb80a9bb8 removed (`CloudObjects` now has only `S3`); eb3e6afbbe brought the match back on rebase.
  Remove the Azure branch and its `azure_managed_identity` helper in `rust/crates/deploy/src/secret.rs`, then run `cargo check --locked -p rtdb-deploy --all-targets` and `cargo test --locked -p rtdb-deploy` (unrun).

## RG-833 recovery witness on DynamoDB MRSC

- Built: no. Nothing below was compiled, run or planned; the lockfiles were edited by hand (`aws-sdk-dynamodb` 1.140.0 added with its crates.io checksum and dependencies resolved to locked versions; `aws-sdk-dynamodb` added to `rtdb-s3` and `rtdb-deploy`, `aws-sdk-sts` to `rtdb-deploy`). Verify with `cargo metadata --locked` and the bench lockfile.
- Written and unrun: `cargo test --locked -p rtdb-keys --lib family_head::recovery::witness::tests` (`a_lost_writer_fence_has_one_winner_across_a_cross_region_write_conflict`, `stale_witness_reads_are_refused_rather_than_served`, `a_replayed_exposure_registers_one_replacement_birth_per_loss_and_source`, `a_lost_region_leaves_coverage_fence_and_family_reads_and_writes_in_the_two_survivors`, `family_successors_commit_once_per_revision_and_reads_probe_past_the_tip_hint`).
- Written and unrun: `cargo test --locked -p rtdb-s3 --lib witness_registers::tests::only_the_exact_witness_item_shape_decodes`.
- Written and unrun: `cargo test --locked -p rtdb-deploy --lib providers::recovery::tests::the_reader_session_policy_grants_only_the_admitted_prefix_before_its_expiry` and `cargo test --locked -p rtdb-deploy --lib config::tests::a_cloud_document_names_its_media_and_its_node`.
- Updated and unrun: `cargo test --locked -p rtdb-identity-aws --lib network::tests::every_service_scope_admits_only_its_own_regional_origins`.
- Then `cargo check --locked -p rtdb-keys -p rtdb-s3 -p rtdb-deploy -p rtdb-identity-aws -p rtdb-cli --all-targets` and `cargo check --locked -p rtdb-keys --features test-support`.
- `membership.rs` and its `WitnessMembership` port were deleted: DynamoDB owns replica membership and lost-region recovery, so RTDB keeps no voter roster.
- Terraform: run `terraform init` and `terraform test` in `aws/terraform/rtdb-cell` (`the_recovery_witness_is_one_strongly_consistent_table_across_three_regions`, `the_recovery_witness_needs_a_third_distinct_region`, and the replica-region run that now also expects the witness precondition), then `terraform plan` against a staging account. The module now requires `hashicorp/aws` >= 6.22 for `global_table_witness` and `replica.consistency_mode`, and a `witness_region` input.
- Qualify on the deployed table: strongly consistent reads and conditional puts from both replicas, a `ReplicatedWriteConflictException` on concurrent puts to one item from two regions, refusal of strong reads by an isolated replica (AWS FIS), service in the two survivors after the serving region is isolated, the resource policies denying every other data-plane operation and every other principal, and the declared-loss reader session policy against the history bucket policy in `recovery_reader.tf`.
- The reader now holds `s3:ListBucket` conditioned on `s3:prefix` under the covered prefix, and settles a denied read by listing exactly that key (`rtdb.deploy/recovery-object-missing` when absent).
  Written and unrun: `cargo test --locked -p rtdb-deploy --lib providers::recovery::tests` (`only_no_such_key_or_an_exact_listing_without_the_key_reads_as_missing` and the three-statement session policy) and `terraform test` in `aws/terraform/rtdb-cell` (`nothing_static_binds_a_declared_loss_operation`; the static prefix binding is gone).
- Serving writer generation and reader grant renewal (lane rg-833-e2e-claude): `CellRecoveryView::writer` is the `WriterGeneration` of the same Cell record observation (wire `CellRecoveryView.writer` oneof: `writer_fence` = 6 or the new `serving_writer` = 7, `RecoveryServingWriter` with its `RecoveryAdmittedLoss`), so `ReadCellRecovery` gives Control the expected writer generation; `RecoveryWitness::admit_loss` and `JournalWriterAuthority::fence` accept a strictly later, live reader expiry for the same loss while the writer serves (`CellChange::RenewReader`), never lower a recorded expiry, and refuse a later expiry once the fence settles.
  Built: no. Run `cargo check --locked -p rtdb-keys -p rtdb-adapter-api -p rtdb-adapter-server -p rtdb-cell --tests` (prost now generates `cell_recovery_view::Writer`).
  Written and unrun: `cargo test --locked -p rtdb-keys --lib family_head::recovery::witness::tests` (`the_recovery_view_carries_the_serving_generation_and_its_admitted_loss`, `an_unfenced_loss_renews_its_reader_grant_only_later_and_never_after_the_fence`), `cargo test --locked -p rtdb-keys --lib family_head::recovery::cell::tests` (`a_renewed_reader_grant_fences_the_unfenced_writer_once_and_no_renewal_follows`, `an_admitted_loss_with_an_earlier_reader_grant_is_fenced_before_the_writer_retires`), `cargo test --locked -p rtdb-adapter-api --lib evidence::recovery_certificate::tests::the_wire_view_carries_the_serving_generation_its_admitted_loss_or_the_settled_fence`, `cargo test --locked -p rtdb-cell --lib region_recovery`.
  Residual: a renewal links a change into the Cell record, so a `FenceRegionLoss` retry must carry a certificate whose successor links reach the current head (re-read through `ReadCellRecovery`).
  Qualify on the deployed bucket: a missing key under the prefix answers 403 to `GetObject` and an empty exact listing, a present key answers its bytes, a listing with any prefix outside the cover or after expiry is denied, and a listing without a prefix is denied.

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

## Root authorization · fresh-cell authority activation

- Written and unrun: `cargo test --locked -p rtdb-cell --lib records::authority_cut`. It covers fresh activation with an idempotent restart, legacy closure for each evidence family scope, crash completion of the durable fresh plan, and closure of legacy, foreign-owner and unscanned plans.
- Compile-check `rtdb-host` for the Control start call to `open_authority_epoch` before the grant-root genesis.

## Root authorization · grant-root stream incarnation and configured grant ids

- Written and unrun: `cargo test --locked -p rtdb-cell --lib grant_roots` (the stream stays closed before activation, the installed incarnation and positions 0 and 1, refusal of the format 6 snapshot) and `cargo test --locked -p rtdb-cell --lib records::authority_cut` (activation installs the version-zero stream).
- Written and unrun: `cargo test --locked -p rtdb-trust export_admission_needs_the_whole_exact_source_and_explicit_assignment` (recorded position, stream substitution ignored, an observation outside the epoch records nothing) and `cargo test --locked -p rtdb-trust a_configured_grant_id_is_stable_and_names_every_coordinate`.
- Written and unrun: `cargo test --locked -p rtdb-auth a_configured_grant_id_names_the_deciding_entry`.
- Compile and rerun the adapter-server route and cell-verb tests and the host flight adapter tests, which now install the test epoch through the `rtdb-cell/test-support` feature before writing grant roots.
## PC-D29 admitted Cell peer channels and framed operator Permit (slice 2a)

- Built: no. `rtdb-trust` gains `uuid` as a dev-dependency (lockfile edited by hand); confirm with `cargo check --locked -p rtdb-identity -p rtdb-trust -p rtdb-cell`.
- Run `cargo test --locked -p rtdb-trust --lib operator` (one decision: foreign cell, cutoff equality, foreign observation and revoked member refused; renewal keeps principal and revocation identity).
- Run `cargo test --locked -p rtdb-identity --lib network_caps::cell` (only a control member of the admitting cell yields a `ControlOperator`).
- Run `cargo test --locked -p rtdb-cell --lib control::framed control::tests::framed_admin peer::tests` (typed operation per Admin arm, permit-derived caller, receipt and audience, and the migrated listener, dialer, fence-recovery and expiry tests).
- Rerun `cargo test --locked -p rtdb-host --lib memory::tests` (framed Create, stale-work bound and foreign operator over the real listener) and the cell handoff and gossip peer tests.
- Mutation controls for the rebound `framed-admin-authority`, `cell-ingress`, `n1-idle-floor`, `tenure-fences`, `membership`, `member-network-ipv6`, `member-account-readback` and `terminal-principal-revocations` laws pass in the static selftest; the Rust-level mutants remain unrun.

## Root authorization · writer-issued capability provenance and receipt release

- Written and unrun: `cargo test --locked -p rtdb-trust a_write_permit_keeps_the_raw_write_labels_when_protected_reads_are_absent` (read-only, foreign-realm and unassigned-key actors refused; recorded position and chain member) and `cargo test --locked -p rtdb-trust a_write_permit_outside_the_active_authority_epoch_records_no_provenance`.
- Written and unrun: `cargo test --locked -p rtdb-tx --lib transact::peer` (forwarded tag and evidence must agree; a tag without evidence and a swapped evidence are refused; untagged evidence survives) and `cargo test --locked -p rtdb-tx --lib ordered_admission_bytes_stay_with_application_events_after_replay` (the decided receipt releases exactly the committed evidence).
- Verus: `verification/verus/capability_admission` with the new `write_admission` decision, the `write_provenance_needs_a_write_permit_its_exact_actor_and_observed_position` law and its three named mutation controls.
- Compile-check every crate touched by the `GuardedWrite.write_admission` field, the `Receipt.admission`, `AdapterReceipt.admission` and `NativeReceipt.admission` fields, and the renamed `write_admission` parameters (`rtdb-tx`, `rtdb-writer`, `rtdb-database`, `rtdb-session`, `rtdb-native-api`, `rtdb-adapter-server`, `rtdb-cell` tests, `rtdb-host` tests).
- Rerun the host Flight v1 contract receipt comparisons under a capability principal: a TxStatus or retained replay carries no `write_admission`, so a comparison against the original reply must account for the field.
## Fence lineages keyed by the authenticated stable actor (lane fence-actor)

- Built: no. Run `cargo check --locked -p rtdb-trust -p rtdb-auth -p rtdb-typed -p rtdb-tx -p rtdb-writer -p rtdb-cell -p rtdb-adapter-server`.
- Run `cargo test --locked -p rtdb-trust terminal_tombstones_do_not_cross_realms_issuers_or_key_actor_kinds`.
- Run `cargo test --locked -p rtdb-auth a_service_keeps_one_fence_actor_across_its_grants_and_key_rotation` (two grants and a rotated process key under one first-delegated key share the actor; another key or cell does not; an unproved name has none).
- Run `cargo test --locked -p rtdb-typed fence::tests`, `cargo test --locked -p rtdb-tx a_fence_lineage_travels_in_the_canonical_request_with_its_bound_actor_and_scopes_the_fingerprint`, `cargo test --locked -p rtdb-tx an_ordered_fence_end_has_no_row_writes_and_replays_its_receipt`.
- Run `cargo test --locked -p rtdb-writer a_fence_write_acts_in_its_bound_stable_actors_lineage_whatever_its_receipt_principal`, `cargo test --locked -p rtdb-writer fence_`, `cargo test --locked -p rtdb-writer one_principal_fences_under_independent_named_lineages`.
- Run `cargo test --locked -p rtdb-cell fences::tests a_fence_register_rebuild_names_one_actor_and_one_lineage` and `cargo test --locked -p rtdb-adapter-server protocol::fences`.
- Qualify end to end that a key-only service's ledger grant and data grant swap, enroll and write fences in one lineage, and that a configured named account and a pool-signed ticket are refused `rtdb.auth/no-stable-actor`.
- Qualify that a fence-writing request's canonical bytes start with `\xffrtdb.fence-lineage.v2\0`, the 32-byte fence actor and the name, and every other request's bytes are unchanged.

## Stable fence actor digest reads (lane fence-actor)

- Built: no. Run `cargo check --locked -p rtdb-auth -p rtdb-adapter-api -p rtdb-adapter-server` (new prost fields `SwapFenceLineageReply.fence_actor`, `ListFenceEnrollmentsReply.fence_actor`, messages `ReadFenceActor*`, `ResolveFenceActor*`; `protocol::fences::reply` now takes the actor; `decode::cell::identity_selector` extracted).
- Run `cargo test --locked -p rtdb-auth an_operator_named_actor_resolves_only_inside_its_own_realm` and `cargo test --locked -p rtdb-auth a_service_keeps_one_fence_actor_across_its_grants_and_key_rotation` (now also checks the operator-named first-delegated key resolves the service's own actor).
- Run `cargo test --locked -p rtdb-adapter-server protocol::fences` (`a_swap_reply_carries_the_lineage_namespace_and_its_fence_actor`, `a_forced_swap_reports_the_operator_named_actor_and_its_lineage`), `cargo test --locked -p rtdb-adapter-server fence_enrollment_list_resumes_after_the_last_returned_pair`, `cargo test --locked -p rtdb-adapter-server a_bound_principal_reports_the_fence_actor_its_lineages_are_keyed_by`, `cargo test --locked -p rtdb-adapter-server admin::cell_operator` (`the_operator_fence_actor_read_resolves_the_digest_a_capability_holder_derives_for_itself`, `a_fence_actor_read_needs_the_control_plane`), `cargo test --locked -p rtdb-adapter-server refusal_verbs_cover_every_adapter_rpc`.
- Run `cargo test --locked -p rtdb-adapter-api every_data_rpc_travels_on_its_own_path every_cell_rpc_travels_on_its_own_path`.
- Qualify end to end: a key-only service's `Data.ReadFenceActor`, its swap reply `fence_actor`, its enrollment listing `fence_actor` and the operator's `Cell.ResolveFenceActor{capability_key{cell, first-delegated key}}` all return the same 32 bytes, and a forced swap with that digest touches the service's lineage.
- Owed advisory: `dev/lint-vocabulary.sh` (invokes cargo metadata).
## Root authorization · retained receipt admission disclosure

- Written and unrun: `cargo test --locked -p rtdb-writer an_exact_retry_and_tx_status_disclose_the_admission_committed_at_the_receipts_position` (the retry and TxStatus read the committed entry; an unadmitted write discloses none).
- Owed: a regression that a receipt whose entry is below the log floor or trimmed discloses no evidence, and that a position holding another decision is refused `rtdb/entry-metadata`.
- Non-Home anchored receipts (`TxStatusAt` at a shard place) are not disclosed: they read a shard owner's state, and the sharded path is scheduled for deletion.
## Adapter installation and lifecycle actors through `Principal::stable_actor` (lane gate-debt3)

- Built: no. Run `cargo check --locked -p rtdb-adapter-server`.
- Run `cargo test --locked -p rtdb-adapter-server admin` and `cargo test --locked -p rtdb-adapter-server cell::lifecycle` (behaviour-preserving: the installation actor and the lifecycle creator are the same selector, with the same refusals).

## Root authorization · explicit Erase/Export ceilings

- Written and unrun: `cargo test --locked -p rtdb-trust erase_and_export_under_the_assignment_root_apply_only_where_the_birth_names_the_stable_key`, `cargo test --locked -p rtdb-cell operator_create_spells_explicit_ceilings_as_exact_rights_of_one_capability_key`, and the extended desk test `cargo test --locked -p rtdb-cell --lib lifecycle::desk::tests` (an extension outside the audience refuses before dispatch).
- Compile-check every crate touched by the new `authorize_database`/`authorize_copy_export` ceilings parameter, `TenantAccess::Restricted.ceilings`, `AttachmentAccess::Restricted.ceilings`, `PlacedCreate.ceilings`, `PlacedAttach.ceilings`, `LifecycleRequest::{Create,Attach}.ceilings`, `ForkPublication.ceilings`, `GenesisDatabase.explicit_ceilings`, admin `Request::Create.explicit_ceilings` and `RestrictedTenant.explicit_ceilings` (`rtdb-domain`, `rtdb-trust`, `rtdb-auth`, `rtdb-database`, `rtdb-cell-records`, `rtdb-cell`, `rtdb-session`, `rtdb-adapter-server`, `rtdb-host`).
- Owed: an end-to-end Cell Create with `explicit_ceilings` followed by a capability Erase and Export, an inherited Attach that keeps the source's extensions, and a fresh-audience Attach that carries only its own; `terraform validate` and the `cell.tftest.hcl` run for `genesis_databases[].explicit_ceilings`.

## Root authorization · live original-slot selection for name-only Native keys

- Built: no. Run `cargo check --locked -p rtdb-native-api -p rtdb-host -p rtdb-cell-records`.
- Written and unrun: `cargo test --locked -p rtdb-native-api a_rebound_key_is_never_admitted_as_fresh_work_and_its_outcome_stays_indeterminate` and `cargo test --locked -p rtdb-host a_key_bound_to_another_birth_of_the_name_is_rebound_and_an_absent_binding_is_unbound`.
- Owed: an end-to-end cell case where a Native Transact's reply is lost, the name is dropped and re-created at a new birth, and the retry under the same key answers indeterminate (prior use unknown) rather than applying; a TxStatus of that key at the new birth answers the same; and a first Transact on a database created without a feed key binds (the Control first-claim check now compares the at-birth key).
- Not yet built: reading the original birth's receipt from another node to replay it, or to answer the definite `retry_birth_rebound` (150) on proven absence; both currently answer indeterminate, which keeps the law "a lost-reply retry across a name rebind never admits fresh work".

## One access-policy input and distinct refusal identities (lane policy-codes)

Written, not run (no cargo, no terraform under the owner rule):
- `cargo test --locked -p rtdb-value --lib error` (the two Forbidden leaves keep their family's category, retry and effect).
- `cargo test --locked -p rtdb-wire --lib error_codec` (`stable_actor_and_configuration_drift_refusals_carry_their_native_codes` and the kind table).
- `cargo test --locked -p rtdb-trust --lib errors`; `cargo test --locked -p rtdb-cell-records --lib grant_roots`; `cargo test --locked -p rtdb-auth --lib` (drift kind on configured reads and writes; `NO_STABLE_ACTOR` is its kind's code).
- `cargo test --locked -p rtdb-adapter-server --lib protocol::status` (`stable_actor_and_configuration_drift_refusals_are_distinct_definite_permission_refusals`, `all_reasons`).
- `cargo test --locked -p rtdb-pgwire --lib sqlstate`; `cargo check --locked -p rtdb-adapter-api -p rtdb-adapter-server` (exhaustive `Reason` and `ForbiddenKind` matches).
- `terraform test` in `aws/terraform/rtdb-cell` (`control_and_every_pool_take_the_one_configured_access_policy`, `a_cell_without_configured_access_states_the_empty_policy_once`) and `aws/terraform/rtdb-pool` (node `RTDB_AUTHN`).
- Qualify end to end: a node rendered with a secret that states `authn` refuses to start on the duplicate key; a fence-writing Submit from a pool-signed ticket returns `Refusal.no_stable_actor`; a hand-drifted node returns `ERROR_KIND_FORBIDDEN_CONFIGURATION_DRIFT` with NOT_APPLIED.
- `dev/lint-vocabulary.sh` and `tools/crate-graph/persisted.py --check` (cargo metadata) are owed.
## RG-833 certified recovery images and the commissioned replacement installer

- Built: no. Run `cargo check --locked -p rtdb-keys -p rtdb-cell-records -p rtdb-cell --tests` (new `family_head::recovery::image`, `lifecycle::region_recovery::{installer, shipping}`, `ControlFamily::RegionImport`, `OperatorRecovery::commissioned`).
- Written and unrun: `cargo test --locked -p rtdb-keys --lib family_head::recovery::image` (exact round trip, the builder's certified cut, image/certificate mismatch refusals, closure ordering, per-attempt scopes) and `cargo test --locked -p rtdb-keys --lib a_stale_cell_certificate_is_refused_for_recovery`.
- Written and unrun: `cargo test --locked -p rtdb-cell --lib region_recovery::installer` (idempotent replay of the same birth, a second birth against a different fence, generation or replacement refused as fenced, an image or intent that disagrees with the certificate refused before any claim).
- Written and unrun: `cargo test --locked -p rtdb-cell-records every_control_family_has_unique_name_and_rtdb_cell_owner`, `cargo test --locked -p rtdb-deploy --lib iam` and `cargo test --locked -p rtdb-cell --lib disposal` for the new `region-import` family.
- `ImageShipper` has no unit test and no host wiring: nothing constructs a `RecoveryActivation`, so it stays unreachable until the gate opens.

## RG-833 recovery image data plane, birth facts and replacement history

- Built: no. Run `cargo check --locked -p rtdb-domain -p rtdb-keys -p rtdb-writer -p rtdb-cell --tests` (`ImageBirth`, `root_publish` in `ImageBase`, the `rtdb-keys -> rtdb-domain` edge with its hand-edited Cargo.lock line, `rtdb_writer::image_export`, `region_recovery::{source, history}`).
- Written and unrun: `cargo test --locked -p rtdb-domain --lib tenant::tests` (a rebuilt Cell keeps every stable key ceiling and its erase grant).
- Written and unrun: `cargo test --locked -p rtdb-keys --lib family_head::recovery::image` (birth round trip for every access and class, a ceiling outside its audience and a missing publication refused, a replacement keeping the source's explicit ceilings and erase grant).
- Written and unrun: `cargo test --locked -p rtdb-writer --lib image_export` (an uncommitted cut and a cut at another recorded time refused, a cut below the first root refused, an export equal to what a reader at that cut sees).
- Written and unrun: `cargo test --locked -p rtdb-cell --lib region_recovery::history` (exact retry of bear idempotent and a later cut fenced, nothing served before admit, the source's explicit ceilings and erase grant kept, a ledger refused) and `cargo test --locked -p rtdb-cell --lib region_recovery::installer` (updated image fixture).
- `WriterImageSource` has no unit test: exercise the production `WitnessCaptureBinding` through `SourceRecoveryPorts::held_images`.
- `ReplacementRoot` now has its production implementation (see "RG-833 production replacement root"); a partner Cell's Control commissions `OperatorRecovery` only behind `RecoveryActivation`.
## RG-833 replacement image binding

- Built: no. Run `cargo check --locked -p rtdb-keys -p rtdb-cell --tests` (`ImageBinding`, `CertifiedImage::check_certified` returning it, `ReplacementBirth::binding`, `BornReplacement::binding`).
- Written and unrun: `cargo test --locked -p rtdb-keys --lib family_head::recovery::image` (`the_certified_image_binds_its_certificate_inventoried_base_and_cut`: the binding names the inventoried base digest, and each field changes its digest).
- Written and unrun: `cargo test --locked -p rtdb-cell --lib region_recovery::history` (`a_birth_whose_binding_disagrees_with_its_image_is_refused_before_the_storage_plane`, `a_retry_from_another_base_or_certificate_is_fenced`) and `cargo test --locked -p rtdb-cell --lib region_recovery::installer` (the installer passes the checked binding).
- Production `ReplacementRoot` landed (see "RG-833 production replacement root").

## RG-833 production replacement root

- Built: no. Nothing was compiled, run, generated or planned. Run `cargo check --locked -p rtdb-fold-persisted -p rtdb-tx -p rtdb-writer -p rtdb-erasure -p rtdb-cell --tests` (`ColdRoot::Imported` and `ImportedRoot` at root tag 5, `roots::open_imported_birth`, `DbHead::imported_birth`, `whole_rows_at_cut`, `Committed::over_published`, `GenesisAppend::Imported` and `OpenedBody::Imported`, `Projection`/`Selection` in `writer::pipeline::fork`, `DatabaseOpener::import_image`, `region_recovery::root::ImportedRoots`, `Seats::replacement_root`, every cold-root consumer's new arm).
- Written and unrun: `cargo test --locked -p rtdb-fold-persisted --lib durable_roots` (`an_imported_root_round_trips_and_names_its_own_catalog_at_position_zero`, `an_imported_root_off_its_certified_cut_is_refused`, `an_imported_birth_joins_the_inherited_family_and_a_repeat_is_a_retry`).
- Written and unrun: `cargo test --locked -p rtdb-tx --lib log_entry` (`a_replacements_imported_genesis_sits_above_its_certified_cut`).
- Written and unrun: `cargo test --locked -p rtdb-writer --lib pipeline::fork::import` (`a_sealed_replacement_reads_equal_the_image_at_the_cut`, `the_suffix_fold_preserves_versions_and_times`, `an_exact_retry_of_a_birth_root_is_idempotent`, `a_base_digest_mismatch_is_refused`, `erasure_of_the_replacement_reaches_every_imported_object`, `collection_never_collects_imported_objects_while_they_are_reachable`), then `cargo test --locked -p rtdb-writer --test erasure_suite` for the widened newest-root match.
  These cases import into a member of the source's own family in the same storage domain; the partner-domain case is under "RG-833 replacement closures, pending-flush files and partner domain".
- Written and unrun: `cargo test --locked -p rtdb-cell --lib region_recovery::root::tests::an_exact_retry_returns_the_first_birth_and_a_head_on_another_root_is_fenced` (`ImportedRoots::bear` directly over the hosted test Cell, same storage domain as its source; not through `ImportedHistory`).
- Settled by source inspection (Logkeeper fe4dd34c, no change): Logkeeper admits a replacement's first segment on an `Empty` predecessor at base one (`SegmentGenesis::well_formed_with_replication`, `keeper` `predecessor_holds`, `RootBasis::check` for `Empty` at through zero, `EMPTY_CHAIN`, masking zero); the batch is opaque to it, so the `SucceedsLoss { At(point) }` birth and the aligned offset are RTDB framing, checked by `rtdb-tx` `GenesisAppend::Imported` and `agrees_with_header` (Imported arm: position one, version above one). The `AlignedFacts` reader of that offset (`succession_first`) is deleted with the composed loss successor (kernel3 lane 11); no restore chain ends at a birth. `rtdb-cell` `loss_predecessor` names no predecessor for a regional imported birth, so `Seat::seal_hot` never looks for the source's `End` in the partner domain. Behavioural confirmation is the unrun writer cases above.
- Closed: closure effects, pending-flush files and the partner-domain case; see "RG-833 replacement closures, pending-flush files and partner domain".
- The host passes `Seats::replacement_root` to the designated recovery node's `PartnerRecovery` (see "RG-833 partner recovery on the designated node"), behind the closed `RecoveryActivation`.

## RG-833 replacement closures, pending-flush files and partner domain

- Built: no. Nothing was compiled, run, generated or proved. Run `cargo check --locked -p rtdb-catalog -p rtdb-keys -p rtdb-erase-ledger -p rtdb-fold-persisted -p rtdb-writer --tests` (`FamilyEraseEffect` and `FamilyClosure::erase` in `family_state.rs`, `AppliedClosure` holding the decoded erase, `ImportedRoot::owed` in the root tag 5 body, `BirthOwedErase` and `ErasureReader::owe_from_birth`, `WriterCore::hold_birth_erases`, `PublishRecord::object_names`, the export's `publications`).
- Written and unrun: `cargo test --locked -p rtdb-keys --lib family_head::recovery::family_state` (`a_family_erase_effect_round_trips_canonically_and_refuses_an_empty_or_unordered_one`, `a_closure_carries_only_a_family_erase_and_its_digest_names_exactly_those_bytes`, and the existing cases on real effects) and `-p rtdb-keys --lib family_head::recovery::image` (`closures_apply_only_in_advancing_issuer_order_above_the_base_marks`, `a_closure_whose_effect_is_no_family_erase_is_refused_and_leaves_the_image_unchanged`).
- Written and unrun: `cargo test --locked -p rtdb-fold-persisted --lib durable_roots` (`an_imported_root_carries_the_family_erases_its_database_owes_from_birth`).
- Written and unrun: `cargo test --locked -p rtdb-writer --lib pipeline::fork::import` (`a_suffix_publishing_a_flush_whose_root_the_export_does_not_find_ships_its_files_with_the_closure`, `a_replacement_imported_into_a_partner_domain_reads_equal_the_image_and_holds_no_source_object`, `a_certified_image_replays_a_sealed_ledger_erase_and_its_replacement_owes_it_from_birth`).
  The pending-flush case models the pending root object by losing the second flush's root object; if the export's reader seat cannot open past a lost root object, model it instead with a flush stopped between its `CatalogPublish` and its root object write.
  The partner-domain case uses a second fixture Cell (its own leaf, key home and logs); both fixtures derive the fixed memory lineage secret, which stands in for the family key the partner adopts (adoption itself is covered by `rtdb-keys` `keyrings::lineage_secrets` and the erasure suite).
- The gated E4 erase seal now produces `FamilyEraseEffect` from the exact published issuer ledger entry and commits it through `FamilyClosure::erase` and `FamilyHeads`.
  The import case runs the production committed-image check from the partner's material against a certificate body at the seal's committed revision, then checks the birth root, the initial reader mask and the writer's ordinary resolution.
- Resolved: every reader opened on the imported root holds its owed erases: `open_reader`, and now `open_sealed_reader` (an `End` head retaining the imported root of a replacement that never flushed) and `open_ended_member_reader` (a final suffix replayed over that root) through `WriterCore::hold_birth_erases`.
  Written and unrun: `cargo test --locked -p rtdb-writer --lib pipeline::fork::import::tests::a_sealed_replacement_that_never_flushed_holds_its_birth_owed_erases`. The ended-member path over a fenced suffix has no case of its own; it needs a woken replacement ended without a flush.

## RG-833 E4 erase seal

- Written and unrun: `cargo test --locked -p rtdb-keys --lib family_head::tests` covers the issuer position and committed regional interval, refusal while quorum is unavailable, the original prepared and reconstructed retry after a later advance, and rejection of a different append group at that position.
- Written and unrun: `cargo test --locked -p rtdb-writer --lib a_certified_image_replays_a_sealed_ledger_erase_and_its_replacement_owes_it_from_birth` covers the real issuer ledger and imported replacement.
- Unrun: `cargo check --locked -p rtdb-keys -p rtdb-erase-ledger -p rtdb-writer --tests`.
- Unrun: the `family-erase-seal` mutation cases in `python3 -B verification/rtdb/shell_gate.py --selftest`.
- Both activation gates remain closed. Mounting the E4 custody and admission ports, process-loss recovery of a durable preparation, and the E4 proof and runtime qualification remain due.

## RG-833 replacement lineage inheritance

- Built: no. Run `cargo check --locked -p rtdb-keys -p rtdb-lineage -p rtdb-erasure -p rtdb-cell --tests` (`RecoveryAuthority::inherited_lineage`, `LineageKey`, `LineageSecrets::{adopt_recovered, held}`, `keyrings::Key32` re-export, `ImageBinding::lineage`, `lineage_secrets::{inherit_birth, family_root}`, `KeyHomeLineageSecrets::{adopt, holds}` and `destroy_last_member(database, founder)`, the removed `is_founder`, `ReplacementInstaller::install` taking the lineage key, `ImportedHistory::new` taking the key home).
- Written and unrun: `cargo test --locked -p rtdb-keys --lib keyrings::lineage_secrets` (`an_adopted_family_key_derives_the_source_secret_and_is_destroyed_like_any_family_key`) and `-p rtdb-keys --lib family_head::recovery::image` (the binding names the certified founder).
- Written and unrun: `cargo test --locked -p rtdb-lineage --lib lineage_secrets` (`a_replacement_inherits_a_family_founded_elsewhere_and_roots_it_here`).
- Written and unrun: `cargo test --locked -p rtdb-cell --lib region_recovery::history` (`a_replacement_inherits_the_certified_source_lineage_under_this_cell_key_home`, `a_lineage_key_for_another_family_is_refused_before_anything_is_written`, `a_replacement_refuses_a_family_key_other_than_the_one_this_cell_holds`, the flipped founder-inheritance assertions) and `-p rtdb-cell --lib region_recovery::installer`.
- Written and unrun: `cargo test --locked -p rtdb-writer --test erasure_suite disposing_an_inherited_family_root_retires_the_adopted_lineage_key` (it re-records an empty-born database into the inherited family until the production imported birth root lands).

## RG-833 signed logical version and inherited founder authority

- Built: no. Run `cargo check --locked -p rtdb-keys -p rtdb-adapter-api -p rtdb-cell-records -p rtdb-cell -p rtdb-writer --tests` (`CertificateBody::through_version`, `DatabaseCut`/`BirthBinding::covered_version`, the proto fields `RecoveryDatabaseCut.covered_version=7`, `CoveredCut.covered_version=4`, `DeclaredLossBirth.covered_version=8`, `ImportIntent`/`ImportRecord::covered_version`, `ImageBase::founder` and `FounderBound`, `ControlRecords::inherit_founder_authority`, `FounderCommission` and `ImportedHistory::new` taking it, `WriterImageSource` reading the founder entry).
- The proto change needs the generated `rtdb.cell.v1` bindings and `tools/crate-graph/persisted.py --write` for the three new persisted names; neither ran.
- Written and unrun: `cargo test --locked -p rtdb-keys --lib family_head::recovery` (a cut with another logical version at the same keeper position refused by the image, the founder bound round trip and a bound on an unregistered founder refused).
- Written and unrun: `cargo test --locked -p rtdb-adapter-api --lib evidence::recovery_certificate` (a changed `covered_version` fails birth verification).
- Written and unrun: `cargo test --locked -p rtdb-cell-records --lib founder_authority` (`an_inherited_family_reads_and_raises_its_founder_bound_in_the_partner_cell`).
- Written and unrun: `cargo test --locked -p rtdb-cell --lib region_recovery` (`a_replacement_re_establishes_its_family_founder_bound_from_the_certified_image`, the installer refusing an intent naming another version).
- `WriterImageSource::founder` has no unit test, like the rest of the source capture.
## fence-rebuild · operator lineage rebuild, frozen census and disposal receipts

- Built: no. Run `cargo check --locked -p rtdb-value -p rtdb-wire -p rtdb-typed -p rtdb-cell-records -p rtdb-cell -p rtdb-adapter-api -p rtdb-adapter-server -p rtdb-pgwire -p rtdb-host` (new kinds `Busy(FenceCensusUnsettled)`, `NotFound(FenceRebuildUnknown)`, `Conflict(FenceRebuildConflict)`; new cell.v1 messages and RPCs; `AdmittedOperatorStream` replaces the raw operator `NetStream` queue; the framed `Request::RebuildFenceRegisters` and `Reply::FenceRegistersRebuilt` are gone).
- Written and unrun: `cargo test --locked -p rtdb-cell-records fences::census`, `cargo test --locked -p rtdb-cell-records an_enrollment_is_refused_while_its_lineage_drains`, `cargo test --locked -p rtdb-cell the_census_is_the_union_of_the_index_and_the_projection`, `cargo test --locked -p rtdb-cell the_framed_fence_register_rebuild_is_retired`, `cargo test --locked -p rtdb-adapter-server admin::cell_operator::fence_rebuild`, `cargo test --locked -p rtdb-adapter-server root_admin_grpc_translates` (now through `AdmittedOperatorStream::fixture`, which needs `rtdb-cell/test-support`), `cargo test --locked -p rtdb-adapter-api every_cell_rpc`, and the extended kind tables `cargo test --locked -p rtdb-wire` and `-p rtdb-pgwire busy`.
- Owed end to end: a Cell with a lineage holding a routed member, an unrouted fork child, an in-flight unborn fork and an ended member; `Cell.RebuildFenceRegisters` over the operator listener answers a frozen census of all four with their standings; a fork birth inheriting the lineage during the drain is refused and is visible in the census only as unborn; a retried rebuild returns the same census; `Cell.DisposeFenceRebuildMember` drops the routed and unrouted members, records `ALREADY_ENDED`, refuses the unborn one until its discard retires it (then `RETIRED_UNBORN`), and a retry with another caller label refuses `rtdb/fence-rebuild-conflict`; `Cell.ReadFenceRebuild` returns the receipts after a Control restart; a revoked control member is refused on each call.
- Owed: `dev/lint-vocabulary.sh` (runs cargo metadata).

## RG-833 partner recovery on the designated node

- Built: no. Nothing was compiled, run, generated, planned or applied. Run `cargo check --locked -p rtdb-keys -p rtdb-adapter-api -p rtdb-adapter-server -p rtdb-cell -p rtdb-deploy -p rtdb-host --tests` (`CertificateReadReport`, `region_recovery::partner`, `peer::Request::PartnerRecovery`, `ControlRecoveryPorts::commission` and `control::partner_node`, the non-generic `RecoveryLifecycle` and `ReplacementInstaller`, `ImportedHistory` over `PartnerNode`, `DesignatedRecoveryPorts`, `PartnerOpeningPorts::assemble`, `RecoveryPartner` in the deployment, `NodeServing::table`, `key_home::{medium, bucket, kms_client}`).
- Written and unrun: `cargo test --locked -p rtdb-cell --lib region_recovery::history` (rewritten over an in-process `PartnerNode` running `ReplacementPlane`), `cargo test --locked -p rtdb-cell --lib region_recovery::installer`, `cargo test --locked -p rtdb-cell --lib region_recovery::buckets`, `cargo test --locked -p rtdb-cell --lib region_recovery::root`.
- Written and unrun: `terraform -chdir=aws/terraform/rtdb-cell test` (`a_cell_without_a_designated_recovery_node_ships_nothing`, `the_designated_recovery_node_alone_ships_to_its_encrypted_serving_bucket`, `a_partner_cells_roles_read_only_their_commissioned_source`, `a_recovery_source_names_another_cell`) and `terraform -chdir=aws/terraform/rtdb-pool test` (`a_pool_runs_no_recovery_shipping_unless_designated`, `the_designated_recovery_pool_runs_exactly_one_shipping_node`; their `merge(var.cell, ...)` run variables are unchecked).
- Resolved by per-writer capture (see "RG-833 per-writer recovery capture"): each database ships on the node holding its writer seat, and the designated node only coordinates.
- Resolved: the partner Control may put exactly the source Cell's witness record on the recovery-region replica (`dynamodb:LeadingKeys` = `cell/<hex of the source Cell>`), granted by the partner's `control_recovery_source` identity policy and the source's replica resource policy (`WitnessLossFenceForRecoveryPartnerControls`, `DenyRecoveryPartnerControlsOtherWitnessItems`, and `DenyWitnessWritesOutsideCellRoles` now excepting the partner Controls on that replica alone).
  Written and unrun: `terraform -chdir=aws/terraform/rtdb-cell test` (`commissioned_recovery_partners_read_only_the_source_keys_key_replica_and_witness_replica`, `a_partner_cells_roles_read_only_their_commissioned_source`).
  Residual: the grant admits any conditional put of that record, so a compromised partner Control could rewrite the source record over the version it read; the record's linked change chain is what readers check. Whether IAM evaluates `dynamodb:LeadingKeys` against a resource-policy principal of another account exactly as against an identity policy is unverified against AWS.
- Resolved: the partner's designated node registers each restore exposure on the source witness replica (`WitnessRecoveryAuthority::register_exposure`, item `exposure/<hex source cell>/<operation>/<database>`) under an exposure-scoped put on both sides: the partner's `RegisterSourceRestoreExposures` node grant and the source replica's `WitnessExposuresForRecoveryPartnerNodes` and `DenyRecoveryPartnerNodesOtherWitnessItems` (`ForAllValues:StringLike` / `ForAnyValue:StringNotLike` on `dynamodb:LeadingKeys` = `exposure/<hex source cell>/*`), with `DenyWitnessWritesOutsideCellRoles` excepting only the designated node role `rtdb.<cell>.<pool>.node` on that replica.
  Written and unrun: `terraform -chdir=aws/terraform/rtdb-cell test` (`commissioned_recovery_partners_read_only_the_source_keys_key_replica_and_witness_replica`, `a_partner_cells_roles_read_only_their_commissioned_source`).
  Residual: the designated node may overwrite any exposure of the source over the version it read; `register_exposure_record` refuses to rebind an exposure to another replacement or cut, but only for honest writers. Whether `dynamodb:LeadingKeys` with `StringLike` is evaluated per key for a cross-account resource-policy principal is unverified against AWS.
- Resolved: `rtdb-cell` `recovery_reader.tf` creates the source's `role/rtdb-loss/<cell>` whenever partners are commissioned, trusting only each partner's designated node role `rtdb.<cell>.<pool>.node` (account root principal with `aws:PrincipalArn`, `aws:PrincipalAccount`, `aws:PrincipalTag/rtdb_pool` and `sts:RoleSessionName` `rtdb-loss-*` conditions); `recovery_partners` entries now name the partner's designated `pool`, `declared_loss_reader` drops its `role_arn` and binds only the prefix and expiry to that role, and a partner's `recovery_source.reader_role_arn` must be that exact role.
  Written and unrun: `terraform -chdir=aws/terraform/rtdb-cell test` (`only_the_commissioned_partners_designated_nodes_assume_the_declared_loss_reader`, `a_cell_without_recovery_partners_has_no_declared_loss_reader`).
- Resolved (hard cutover): the `declared_loss_reader` variable and its bucket and replica-key statements (`DeclaredLossRead`, `DeclaredLossListCover`, `DenyDeclaredLossListOutsideCover`, `DenyDeclaredLossReadOutsideCover`, `DenyExpiredDeclaredLossRead`, `DeclaredLossDecryptThroughHistoryBucket`) are gone; the operation's prefix and reader expiry live only in the session policy `DeclaredLossSource` mints from the admitted loss, and the bucket keeps only `DenyDeclaredLossOtherAccess`. The role and its trust are unchanged.
  Written and unrun: `terraform -chdir=aws/terraform/rtdb-cell test` (`nothing_static_binds_a_declared_loss_operation`, `only_the_commissioned_partners_designated_nodes_assume_the_declared_loss_reader`).
  Residual: the reader role alone (without a session policy) reads every history object of the lost Cell until its session ends; only the partner's designated node can assume it, and `DeclaredLossSource` always passes the scoped session policy.
  Residual: the trust's `aws:PrincipalTag/rtdb_pool` assumes the partner's pool roles carry the `rtdb_pool` tag as `rtdb-pool` iam.tf sets it; whether `aws:PrincipalArn` in a cross-account trust matches the role ARN rather than the assumed-role session is per AWS documentation and unverified here.
- Owed: a partner Cell's designated pool must run in the Cell's home account (rtdb-pool precondition), whose node roles the source names; every node role, a member's included, now reaches the serving bucket.

## RG-833 per-writer recovery capture

- Built: no. Nothing was compiled, run, generated, planned or applied. Run `cargo check --locked -p rtdb-keys -p rtdb-cell -p rtdb-deploy -p rtdb-host --tests` (`confirm_shipped_cut`, `ShippedDatabaseCut::into_cut`, `HeldShipment`, `HeldImages`, `ImageHolders`, `peer::image_holders::PeerImageHolders` over `HomeRoute::peer_of`, `peer::Request::ShipRecoveryImage` and `Answer::RecoveryImageShipped`, `barrier::CellDatabaseLogs`, `ShippingRecoveryPorts`/`ShippingRole` replacing `DesignatedRecoveryPorts`, `SourceRecoveryPorts::held_images`, `NodeHandler::images`, `RecoveryShipping::pool` and the removed `RecoveryPartner::pool`).
- Written and unrun: `cargo test --locked -p rtdb-keys --lib family_head::recovery::tests::certificate_retry_reseals_the_first_regions_signed_winner_under_the_partner_generation` (now also confirms the published cut and refuses altered cuts and a partner copy sealed under the source generation).
- Written and unrun: `cargo test --locked -p rtdb-cell --lib region_recovery::shipping` (`only_the_designated_pools_member_asks_a_node_to_ship`, `a_held_shipment_names_exactly_one_cut_of_its_witnessed_barrier`, `the_coordinator_admits_only_its_barrier_databases_exact_cut_under_the_barrier_prefix`) and `cargo test --locked -p rtdb-cell --lib peer::tests::recovery_image_shipments_go_from_a_data_pool_node_to_a_data_pool_node`.
- Written and unrun: `cargo test --locked -p rtdb-deploy --lib config::tests` (`every_process_of_a_shipping_cell_names_its_designated_pool`, `a_partner_cell_names_its_source_in_its_own_region_beside_its_shipping`).
- Written and unrun: `terraform -chdir=aws/terraform/rtdb-cell test` (`every_node_of_a_shipping_cell_seals_into_its_encrypted_serving_bucket`, the updated `a_cell_without_a_designated_recovery_node_ships_nothing` and `a_partner_cells_roles_read_only_their_commissioned_source`) and `terraform -chdir=aws/terraform/rtdb-pool test` (`a_pool_runs_no_recovery_coordinator_unless_designated`, `the_designated_recovery_pool_runs_exactly_one_coordinating_node`, `a_partner_cells_designated_pool_alone_carries_the_source_grants`).
- Owed end to end: a two-pool source Cell whose databases' writers sit on three nodes; one pass ships each database on its holder and publishes one manifest whose certificates verify under each holder's recorded tenure; a seat moved between reservation and capture makes the pass publish nothing and the next barrier certify the new writer's cut; a node of another pool asking for a shipment is refused.
- The census, bucket lifecycle and holder resolution read each database in its routed pool.
  A database with a birth record and no route still refuses the barrier by name with `Busy(UncertifiedCoverage)` because its committed history and keeper tenure cannot be established.
  A routed Cold database selects the publication of its exact park checkpoint, and a wake invalidates subsequent reuse.
- Holder shipments run concurrently and the coordinator dials with a timeout of one shipping period; a capture longer than the period abandons the pass, as before.

## RG-833 parked database coverage

- Built: no. Run `cargo check --locked -p rtdb-writer -p rtdb-cell -p rtdb-cell-membership -p rtdb-keys -p rtdb-adapter-api -p rtdb-deploy -p rtdb-host --tests`.
- Written and unrun: `cargo test --locked -p rtdb-writer --lib image_export` (the park exports the final root while its tenure still owns the cut, and a wake plus write produces a new park).
- Written and unrun: `cargo test --locked -p rtdb-cell --lib region_recovery` (the coordinator uses a parked certificate without a holder, refuses a substituted certificate, and requests refresh when a successor bucket starts).
- Written and unrun: `cargo test --locked -p rtdb-cell --lib recovery_rotation_seats_the_selected_cold_version` (the rotation request seats and parks under one turn and refuses a superseded Cold version).
- Written and unrun: `cargo test --locked -p rtdb-keys --lib family_head::recovery` (barriers reuse the same park certificate until the bucket expires, the old park is absent under another segment, and a certificate signed by a different key is refused).
- Written and unrun: `cargo test --locked -p rtdb-adapter-api --lib recovery_certificate` (the recovery attestation binds bucket time separately from the logical cut).
- Owed end to end: run an activated multi-pool fixture through real Park, barrier, GET and loss import, then Wake plus write and a bucket-triggered wake and re-park without client traffic.
  Exercise suspension, recovery-media outage before the park fence, interrupted rotation after seating, and expiration racing the witness compare.
  A quarantined or otherwise unseatable Cold database can block coverage when its certificate cannot be reused.
- The certificate, Cell manifest, peer and protobuf contracts are hard cutovers.
  Generated protobuf outputs await regeneration through an authorized build.

## RG-833 recovery wiring (lane rg-833-wire)

- Built: no. Nothing below was compiled, run, generated or planned.
- Written and unrun: `cargo test --locked -p rtdb-keys --lib family_head::recovery::witness::tests` (`recovery_keys_derive_one_bucket_key_per_regional_generation_and_open_only_their_own`, `the_source_lineage_opens_only_behind_a_settled_fence_on_a_live_bucket`), then `cargo check --locked -p rtdb-keys -p rtdb-cell -p rtdb-deploy --tests`.
- Bucket lifecycle (lane rg-833-e2e): `BucketSchedule` and `BucketGenerations` in `rtdb-keys` `family_head::recovery::buckets`, `RecoveryBuckets` in `rtdb-cell` `region_recovery::buckets`, and `DatabaseOpener::founder` in `rtdb-writer`.
  Written and unrun: `cargo test --locked -p rtdb-keys --lib family_head::recovery::buckets` (`consecutive_buckets_tile_witnessed_time_with_dense_disjoint_generations`, `bucket_generations_live_outside_the_token_key_series`, `a_schedule_refuses_one_region_or_a_window_shorter_than_its_width`) and `cargo test --locked -p rtdb-cell --lib region_recovery::buckets` (`the_cadence_keeps_two_shipping_periods_inside_each_buckets_live_tail`, `a_pass_raises_only_its_databases_lower_floors_and_closes_only_expired_buckets`), then `cargo check --locked -p rtdb-keys -p rtdb-writer -p rtdb-cell --tests`.
  Written and unrun: `cargo test --locked -p rtdb-cell --lib region_recovery::buckets::tests::a_full_pass_registers_raises_destroys_and_never_registers_a_closed_epoch_again` (the witness and key-home half, `BucketLedger`, over the in-memory witness and file key media; the census half is not exercised). Recovery bucket generations moved from the catalog token-key space to their own space, so no stored generation needs migration (zero users).
- Family head state root (lane rg-833-e2e): `FamilyState`, `RegionalMedium`, `RegionalFamilyMaterial`, `FamilyHeads` and `MaterialEvidence` in `rtdb-keys`.
  Written and unrun: `cargo test --locked -p rtdb-keys --lib family_head::recovery::family_state` (`a_family_state_round_trips_canonically_and_its_root_names_its_exact_bytes`, `a_successor_refuses_a_closure_that_skips_or_replaces_its_issuers_committed_mark`, `family_heads_found_once_and_advance_through_the_witness_with_material_in_both_regions`, `regional_material_refuses_a_header_whose_state_was_never_staged_or_was_replaced`), then `cargo check --locked -p rtdb-keys --tests`.
  Proof debt: the Lean `RTDB.Erase.FamilyHead` docstring records the managed-witness premise and the never-reclaimed material; the model was not edited beyond that note and no prover ran.
- Per-region sealing (lane rg-833-e2e): each region's copy is sealed under that region's own bucket generation, the inventory names plaintext digests and lengths, and the Cell manifest records the signed certificate's digest.
  Written and unrun: `cargo test --locked -p rtdb-keys --lib family_head::recovery::tests` (`certificate_retry_reseals_the_first_regions_signed_winner_under_the_partner_generation`, `recovery_object_copies_are_bound_to_the_exact_bucket_and_locator`, `a_sealed_certificate_checks_cose_signer_tenure_and_inventory`), `cargo test --locked -p rtdb-keys --lib family_head::recovery::witness::tests::recovery_keys_derive_one_bucket_key_per_regional_generation_and_never_the_escrow`, `cargo test --locked -p rtdb-keys --lib family_head::recovery::image`, then `cargo check --locked -p rtdb-keys -p rtdb-adapter-api -p rtdb-adapter-server -p rtdb-cell --tests`.
  The wire field `sealed_certificate` (data and cell administration protos) now carries the signed certificate; its name was kept to leave the persisted descriptors unchanged.
- Recovery-region keys and writer tenure (lane rg-833-e2e-claude, Logkeeper fe4dd34c: `keyhome::RecoveryReplica`, `TenureSigner`, `TenureEvidence`):
  the partner opens the lost source domain's keys through `ReplicaRecoveryKeys` (`RegionalGenerations` over the recovery-region key bucket and domain-key replica, `ReplicaLineageKeys` over `keyhome::RecoveryReplica`); certificates are signed by the Logkeeper segment key as a `logkeeper/tenure/v1` statement (`WriterTenureSigner`, `Signed::verify_in_context`); `ResidentTenures` (cell) lends the held seat's signer after recording its `TenureEvidence` in the witness, and `KeeperTenures` (keys) verifies the recorded evidence under the source Cell's trust anchors for every reader; the tenure is looked up by the certified cut, since one writer epoch spans several segments.
  Written and unrun: `cargo test --locked -p rtdb-crypto --lib signed::tests`, `cargo test --locked -p rtdb-keys --lib bucket::tests::a_regional_reader_derives_from_its_region_alone_and_nothing_once_destroyed`, `cargo test --locked -p rtdb-keys --lib keyrings::lineage_secrets`, `cargo test --locked -p rtdb-keys --lib family_head::recovery` (`a_certificate_opens_only_as_the_segment_keys_tenure_statement`, `recovery_keys_open_from_the_recovery_region_alone_and_refuse_another_domains_reader`, `tenures::a_recorded_keeper_tenure_opens_the_segment_key_in_the_recovery_region`), `cargo test --locked -p rtdb-log --lib seat::tests::a_seat_lends_its_segment_key_with_that_segments_tenure_evidence`, `cargo test --locked -p rtdb-cell --lib region_recovery::source::tests`, then `cargo check --locked -p rtdb-crypto -p rtdb-keys -p rtdb-log -p rtdb-cell -p rtdb-deploy --tests`.
  Deploy and host now wire them (see "RG-833 partner recovery on the designated node"); the source Cell's resource policies admit each commissioned partner (`recovery_partners.tf`) and the partner's identity grants are in `recovery_node.tf`.
  Written and unrun: `terraform -chdir=aws/terraform/rtdb-cell test -filter=tests/cell.tftest.hcl` (`commissioned_recovery_partners_read_only_the_source_keys_key_replica_and_witness_replica`, `a_cell_without_recovery_partners_grants_no_cross_cell_recovery_reads`, `recovery_partners_are_distinct_other_cells_with_their_accounts`).
- Production ports awaiting qualification:
  `CommittedEvidence::committed_state`, `closure_interval` and the production `FamilyMaterial`/`FamilyMaterialRead` now exist (`MaterialEvidence`, `RegionalFamilyMaterial`, lane rg-833-e2e);
  `register_bucket`, `advance_floor` and `close_bucket` now have their owner, `RecoveryBuckets` (lane rg-833-e2e).
  Source-side wiring (lane rg-833-e2e): deploy builds `SourceRecoveryPorts` (regional custody, family heads, bucket generations, witness authority over `KeyHomeRecoveryKeys` and `MaterialEvidence`) on the designated recovery node, behind `RecoveryActivation`, and the host spawns `SourceRecovery` (shipper and bucket lifecycle) over `ResidentTenures`. `RecoveryFoundations` is gone: nothing but `RecoveryActivation` holds the assembly closed.
  Written and unrun: `cargo test --locked -p rtdb-keys --lib family_head::recovery::custody` and `cargo test --locked -p rtdb-cell --lib region_recovery::source::tests`, then `cargo check --locked -p rtdb-keys -p rtdb-cell -p rtdb-deploy -p rtdb-host --tests`.
- Qualify the managed per-item MRSC assumptions of `RTDB.Erase.FamilyHead`, including a lost tip update, failed successor read and delayed exposure registration.
  The revised proof and negative controls are unexecuted.
- fix(session): keep a commit in doubt until a recorded decision answers its key (lane rtdb-kernel2 02, M17).
  Written and unrun: `cargo test --locked -p rtdb-session --lib txn::tests`, `cargo test --locked -p rtdb-session --lib connection::write_retry::tests`, `cargo test --locked -p rtdb-pgwire --lib error::tests`.
  Qualification a green suite does not show: that RTDB transport can deliver an earlier send after a later reply (the premise the fix guards against); Flight SQL keeps the reason's gRPC code and carries `MAY_HAVE_APPLIED` only in `rtdb-error-bin`.
- fix(session): scope SQL retry keys by the principal's receipt namespace (lane rtdb-kernel2 02, 13 X-A5).
  Written and unrun: `cargo test --locked -p rtdb-session --lib txn::tests::a_wire_key_is_stable_per_principal_namespace_nonce_and_kind`, `cargo test --locked -p rtdb-session --lib connection::write_retry::tests`, then `cargo check --locked -p rtdb-session --tests`.
  Qualification a green suite does not show: a label-scoped principal whose database has no authenticated birth key is now refused KeyMissing at SQL commit, as Native admission already refuses it.
- fix(read): native query continuations seal and re-admit their erasure state (lane rtdb-kernel2 05).
  Run `cargo test --locked -p rtdb-unit-store --lib page_tokens`, `cargo test --locked -p rtdb-host --test session_serving a_continuation_resumed_after_an_erase_is_refused_before_it_reads_a_row` and `cargo test --locked -p rtdb-host --test session_serving a_later_page_below_a_raised_history_floor_is_refused_as_a_fresh_read_is`, then `cargo check --locked -p rtdb-value -p rtdb-unit-store -p rtdb-database -p rtdb-native-api --all-targets` (new `PageToken.erasure` field, `HeldRead::{erasure_fingerprint, require_erasure}`, and the compile-time delivery-window premise in `database/src/delivery.rs`).
  Run `cargo test --locked -p rtdb-host --test held_query_delivery` and `cargo check --locked -p rtdb-session --all-targets` (`HeldQueryDelivery::new` now takes a mandatory `InflightBasis`).
  Run `python3 verification/rtdb/shell_gate.py` for the five new `captured-erasure` rules.
  Qualify an end-to-end native gRPC `Query` page resumed across an erase on the same database (refused `rtdb/erased-since-basis`, no row frame emitted) and across an ancestor erase on a fork child; neither is covered by the written tests.
- fix(trust)!: clear decision observations before any row is read (M26/X12, DecisionClearance).
  Run `cargo test --locked -p rtdb-value --lib a_restricted_decision_clears_only_readable_or_written_support`, `cargo test --locked -p rtdb-tx --lib adapter::tests::a_restricted_guard_beyond_readable_or_written_support_refuses_whatever_the_table_holds`, `cargo test --locked -p rtdb-tx --lib adapter::tests::a_guard_at_readable_places_is_judged_on_content`, `cargo test --locked -p rtdb-tx --lib adapter::tests::a_guard_pinned_to_keys_the_request_writes_with_admitted_labels_may_disclose_them`, `cargo test --locked -p rtdb-tx --lib adapter::tests::a_written_key_guard_is_not_refused_by_a_hidden_image_it_does_not_match`, `cargo test --locked -p rtdb-tx --lib transact::tests::a_restricted_condition_is_cleared_only_at_rows_put_with_a_writable_label` and `cargo test --locked -p rtdb-host --test session_serving`.
  Run the `decisions-refuse` and `funded-clock-range` shell rules and their source mutation controls in `verification/rtdb/shell_tests/system.py` and `writer.py`.
  Qualify a label-scoped SQL read-write transaction over a governed table (now refused at scan open), a scoped typed guard over a `_place` family, and the embedded `typed-memory` scoped submit paths, which inherit the typed judge.
- fix(trust)!: one receipt namespace per stable actor on every surface (lane rtdb-kernel3 06, 13 N12).
  Written and unrun: `cargo test --locked -p rtdb-trust --lib receipt_namespace::tests`, `cargo test --locked -p rtdb-auth --lib tests::a_grant_or_label_change_keeps_the_actors_receipt_namespace`, `cargo test --locked -p rtdb-auth --lib tests::capability_admission_refuses_anonymous_and_keeps_one_receipt_namespace_per_actor_across_credentials`, `cargo test --locked -p rtdb-host --test flight a_labelled_principals_tx_status_finds_its_own_write`, then `cargo check --locked -p rtdb-trust -p rtdb-auth -p rtdb-session -p rtdb-typed -p rtdb-adapter-server -p rtdb-host --all-targets` (deleted `Principal::receipt_namespace_for`, `trust::receipt_namespace::{for_capability, capability_database, configured, ConfiguredAccount}`, `typed::submit::principal_digest`).
  Also unrun: `cargo test --locked -p rtdb-host --lib key_births::tests::another_incarnations_binding_is_unknown_and_never_absent`, and `python3 -B verification/rtdb/shell_gate.py` with `--selftest` over the re-pointed shells `authz-receipt-birth`, `view-cache`, `funded-clock-range`, `authz-configured-construction` and `authz-deny-by-default`. The session key-birth commit landed without its re-points, so those rules were stale on main until this commit.
  Qualification a green suite does not show: a Native and a SQL retry of one key across a narrowed grant answer the first receipt (or `RetryUnverifiable` when undisclosable) on a hosted cell; two OIDC issuers' `alice` submit one Data retry key and both apply; the `anchored-receipts` shell needs re-pointing (P3-06-stable-retry-identity).
- refactor(history)!: retire the composed loss successor and the restore chain's succession end (kernel3 lane 11).
  Run `cargo check --locked -p rtdb-history -p rtdb-log -p rtdb-tx -p rtdb-fold-persisted -p rtdb-cell-records -p rtdb-cell -p rtdb-adapter-server --tests` (deleted `SuccessorGenesis`, `HeaderInput::SuccessorGenesis`, `RecordProtection::{successor_genesis, encode_successor_genesis}`, `ForkGenesis::{composed_root, with_composed_root}`, `AlignedFacts::succession_first`, `VerifiedOpening::opens_birth_of`, `DbHead::{with_succession, birth_succession, with_carried_holds}`, `Predecessor`, `ChainEnd::Succession`, `VerifiedChainEnd::Succession`, `verify_succession_birth`; `RestoreChainPage` field 5 reserved).
  Run `cargo test --locked -p rtdb-history --lib frame_header::tests::placed_is_bit_0x80_and_only_the_continuing_variant_carries_it`, then `cargo test --locked -p rtdb-adapter-server --lib protocol::seal_evidence` and `cargo test --locked -p rtdb-tx --lib log_entry`.
  Run the `restore-chain`, `restore-scales`, `frame-facts`, `frame-commitment`, `mark-fold` and `r60-birth` shells and the controls in `verification/rtdb/shell_tests/{log,history,writer}.py` (`test_a_restore_predecessor_is_only_an_indexed_restored_opening_strictly_below`, the PLACED variant mutants, the r60 replay line mutant).
  Regenerate `tools/crate-graph/persisted-names.json`, which still lists `rtdb.cell.v1.RestoreChainPage.succession=5` (generation not run).
  Qualify: a placed genesis frame now fails header decode (`FRAME_HEADER`) instead of decoding as an unsupported extension; no producer ever wrote one, so no accepted log changes reading. Bijection `crates/rtdb` drops its `End::Succession` arm with the pin that carries this commit.
- fix(session)!: bind SQL client keys to their original birth in the Native ledger slot (lane rtdb-kernel4 07, N3.2).
  Written and unrun: `cargo test --locked -p rtdb-session --lib txn::tests::a_ledger_key_is_stable_per_nonce_and_kind` (replaces `a_wire_key_is_stable_per_principal_namespace_nonce_and_kind`), `cargo test --locked -p rtdb-session --lib connection::write_retry::tests`, `cargo test --locked -p rtdb-session --lib key_births::tests`, then `cargo check --locked -p rtdb-session -p rtdb-native-api -p rtdb-host --all-targets` (moved `rtdb_native_api::grpc::{KeyBirths, KeyOrigin, OriginalReceipt}` to `rtdb_session::key_births`; deleted `NativeService::with_key_births`, `SubmissionKey::wire_key`, `Writer::tx_status`).
  Qualification a green suite does not show: on a hosted cell, a SQL commit under a client key whose reply is lost, retried after `DROP` and re-create of the name, answers the first receipt, `RetryBirthRebound` or indeterminate, never a second apply; a named development account's keyed SQL commit is now refused before any effect, as Native already refused it; SQL receipts written before this cut are no longer addressed (hard cutover of slot bytes).
- fix(auth)!: give every configured local account an incarnation in its receipt namespace and the policy digest (lane rtdb-kernel4 07, 13 N-L).
  Written and unrun: `cargo test --locked -p rtdb-trust --lib receipt_namespace::tests`, `cargo test --locked -p rtdb-auth --lib tests::a_reassigned_local_name_is_another_key_space_and_a_password_change_is_not`, `cargo test --locked -p rtdb-auth --lib tests::the_configured_policy_digest_names_every_grant_and_nothing_else`, `cargo test --locked -p rtdb-auth --test authentication`, `cargo test --locked -p rtdb-host --test config`, `cargo test --locked -p rtdb-host --lib config`, then `cargo check --locked -p rtdb-auth -p rtdb-trust -p rtdb-host -p rtdb-adapter-server -p rtdb-ffi --all-targets` (`AuthConfig::UserList.users` is now `BTreeMap<String, LocalAccount>`; `AccountIdentity::Local` is a struct variant; `receipt_namespace::Owner::Actor` is replaced by `LocalAccount`, `Oidc` and `CapabilityKey`).
  Qualification a green suite does not show: every deployed `!UserList` configuration must be rewritten as `{incarnation, password}` per account and the cell's configured-access revision re-recorded (the digest now binds incarnations); local-account receipts written before the cut are unaddressed; a reassigned local name retrying its predecessor's key on a hosted cell answers indeterminate, never the predecessor's receipt.

- fix(auth)!: name a local account by its incarnation in every selector (lane rtdb-kernel5 07, 13 N-L2).
  Written and unrun: the commands and regression sources of `P5-07-local-selector-incarnation` in `PROOF-TASKS.md`, and `terraform test` in `aws/terraform/rtdb-cell`.
  The F2 golden digest in `receipt_namespace::f2::tests` was recomputed by an independent SHA-256 model that first reproduced the previous golden digest; the Rust derivation itself has not run.
  The shell rules listed in that task are stale until the proof owner re-points them, and `tools/crate-graph/persisted-names.json` is stale until regenerated.
  Qualification a green suite does not show: cells are reset, since name-binding (11), fork-disposition (5), principal-receipt-birth (4) and genesis-database (3) records and recovery image bases (v4) of the previous formats are refused; every local tenant grant, installation administrator and genesis creator in a deployed configuration must state its incarnation.
- refactor(tx)!: drop the structural epoch expectation of a submit (db-execution lane 10).
  Written and unrun: `cargo test --locked -p rtdb-adapter-server --lib data::service::tests::a_read_checks_the_epochs_persisted_at_its_cut`, `cargo test --locked -p rtdb-typed-memory --lib memory::tests::structural_epochs`, `cargo test --locked -p rtdb-value --lib epochs::tests`, `cargo test --locked -p rtdb-fold-persisted --lib structural_epochs_survive_a_checkpoint_and_restores_advance_every_epoch` and `cargo test --locked -p rtdb-writer --lib a_queued_group_replays_a_retained_receipt_after_the_basis_ends`, then `cargo check --locked -p rtdb-value -p rtdb-fold-persisted -p rtdb-tx -p rtdb-typed-memory -p rtdb-writer -p rtdb-adapter-api -p rtdb-adapter-server -p rtdb-conformance --all-targets` (deleted `SubmitRequest.expect_epochs`, `FreshPremises::epochs`, `AdapterSubmitOptions::epochs`, `MemoryDatabase::submit_ordered_with_epochs`, `IndexHead::check_structural_epochs`, `EpochRefusal::into_anomaly`, `EpochMismatch::{into_anomaly, of_anomaly}` and `STRUCTURAL_EPOCHS_MOVED`).
  Regenerate `tools/crate-graph/persisted-names.json`, which still lists `rtdb.data.v1.SubmitRequest.expect_epochs=35` and `rtdb.epochs/moved` (generation not run).
- fix(proof): bind successor pages to acknowledged Logkeeper operations (P8-11).
  In `verification/rtdb` run `lake build RTDB.Log.Logkeeper RTDB.Log.LogkeeperControls RTDB.System.Multi.Logkeeper` at the pinned Logkeeper revision during the authorized proof pass.
  The page result assumes an operation binding, an injective chain, a covering verified page and no declared loss of the original segment.
  Connecting the production acknowledgement path to that binding and discharging the remaining P8-11 obligations are still pending.
- fix(proof): cover an acknowledged segment range through successor readback (P8-11).
  For the authorized proof pass run `cd verification/rtdb && lake build RTDB.Log.Logkeeper RTDB.Log.LogkeeperControls RTDB.System.Multi.Logkeeper`.
  The abstract result needs the end binding, the submitted chain digest, a fresh post-sync round for time and a non-lost continuation for reads.
  Constructing the binding from the actual checked Rust group and obtaining a page remain separate obligations.
- fix(proof): fence the original writer epoch after reopening (P8-10, P8-11).
  For the authorized proof pass run `cd verification/rtdb && lake build RTDB.Log.Logkeeper RTDB.System.Multi.Logkeeper`.
  The argument restricts a single final tenure assignment to the actual earlier installation prefix.
  Relating that assignment to persisted opening versions and authenticated roll edges still needs the implementation binding.
- fix(proof): derive keeper or checkpoint coverage for an acknowledged range (P8-11).
  For the authorized proof pass run `cd verification/rtdb && lake build RTDB.Log.Logkeeper RTDB.Log.LogkeeperControls RTDB.System.Multi.Logkeeper`.
  The model requires no declared loss of the segment and fewer than a quorum of wipes until key erasure.
  An earlier verified checkpoint alone gives no guarantee that a fetch completes. Retention, service progress,
  the actual verified group binding and the clock witness selection still need separate evidence.
- feat(proto,adapter-api,database,adapter-server): carry authenticated conservative fleet ClockBoundsEvidence on ReadPage, PinFeedReply, and PlaceCensusReply (Bijection Phase 1T Lane 05, F06-01; see `P1T-05-wire-clock-bounds-evidence` in `PROOF-TASKS.md`).
  Written and unrun: `cargo test --locked -p rtdb-adapter-api --lib evidence::clock_bounds::tests`, `cargo test --locked -p rtdb-adapter-server --lib adapter_read_page_validates_clock_bounds_evidence`, `cargo test --locked -p rtdb-adapter-server --lib ordinary_committed_read_emits_conservative_fleet_clock_bounds_without_idle_beacons`, and `cargo check --locked -p rtdb-writer -p rtdb-database -p rtdb-cell -p rtdb-adapter-api -p rtdb-adapter-server --all-targets`.
  Wire-only additive protobuf fields (`ClockBoundsEvidence`, `ReadPage.clock_bounds=19`, `PinFeedReply.clock_bounds=3`, `PlaceCensusReply.clock_bounds=9`); zero persisted log/frame/store format changes. `tools/crate-graph/persisted-names.json` regeneration and any RTDB proof/shell bindings under `verification/**` remain owed to a build/proof-authorized pass.
- feat(release): judge upstream proof evidence through Logkeeper's signed history in release manifest schema 2 (`proof.evidence`, `proof.assumptions`).
  Written and unrun: `cd rust/release && python3 -I -B -m unittest test_upstream_evidence test_manifest` (needs `git` and `ssh-keygen`).
  The release-manifest job's depth-1 fetches, its full-history fetch when trust revisions differ, its lookup of every other release's manifest and their `--previous` hand-over have not run.
  The reader mirrors Logkeeper c938152d `verification/verus/run.py` (retired keys bounded by `evidence-retired.json`) from source, and is stricter: it replays every statement's admissions of a judged unit and refuses a trust revision behind an earlier release's; no store written by that runner has been read.
  Logkeeper b9fd3089, which RTDB links in Cargo, the keeper fleet and Lake, supplies the schema 3 runner. Its evidence signer list is empty, the remote advertises no `refs/logkeeper/evidence`, and RTDB's trust revision is unset. A local pass alone cannot make an assumption `current`. That requires published evidence covering the linked commit and a trusted signer.
  Removing `record` from `verification/verus/foreign_contracts/leaves.json` changed an input of RTDB's own `pin_charge` and `reclaim_kernel_step` Verus evidence; both need a rerun.
  Every premise on a relied function reads `premised` because RTDB states no claim that meets one, and `reliance` is a name scan that never claims completeness.
- refactor(recovery): select checkpoint and admission basis in one verified scan.
  The Verus fold area covered the production selector and basis transfer.
  The native cases remain unrun (`cargo test --locked -p rtdb-tx --lib replay::checkpoint::tests` and `cargo test --locked -p rtdb-tx --lib a_future_root_at_the_basis_publication_position_cannot_supply_missing_admissions`).
  The caller bindings and mutations in `native-decisions`, `retained-trust-predecessor` and `multi-replay` await the shell pass.
  No proof here authenticates the frame decoder or installs a catalog object.
- refactor(history): verify the signed version line and strict checkpoint publication cut.
  The Verus fold area covered the production arithmetic and its composition.
  The native regression `cargo test --locked -p rtdb-history --lib a_publication_checks_the_physical_cut_before_its_version` remains unrun.
  The revised caller bindings in `frame-address`, `multi-replay` and `native-decisions` await the shell pass.
- fix(lean): bound frame addresses and distinguish unfiltered and imported births.
  The updated `frame-commitment` bindings and mutations covering `ForkedBirth::imported` and `opens_import` await the shell pass.
- fix(recovery): bind catalog readback to the physical publication and recorded time.
  The Verus fold area checks the production decisions and the physical readback composition.
  The native cases `cargo test --locked -p rtdb-tx --lib a_cached_catalog_cannot_stand_for_another_cut_or_time` and `cargo test --locked -p rtdb-fold-persisted --lib catalog_sections_round_trip_and_refuse_malformed_wire` remain unrun.
  The revised `multi-replay` and `boundary-basis` bindings await the shell pass.
- refactor(log): verify page admission and cursor delivery through replay.
  The native stream cases remain unrun (`cargo test --locked -p rtdb-log --lib segment_log::scan::tests`).
  The caller substitutions in `multi-replay` and `suspension` await `cd verification/rtdb && python3 -B -m unittest shell_tests.writer.WriterShellTests.test_retained_replay_requires_every_evidenced_position shell_tests.writer.WriterShellTests.test_record_scan_carries_the_admitted_next_position_and_preserves_unread_results`.
  Verus proves the mounted production decisions and finite scan composition, leaving the asynchronous stream, keeper response authenticity and physical I/O outside the proof.
- refactor(replay): verify the initial warm cursor and one-time anchor comparison.
  The native replay cases remain unrun (`cargo test --locked -p rtdb-tx --lib replay::`).
  The new resume substitutions await `cd verification/rtdb && python3 -B -m unittest shell_tests.writer.WriterShellTests.test_record_scan_carries_the_admitted_next_position_and_preserves_unread_results`.
  The anchor comparison and I/O remain external to the verified cursor.
- fix(log): verify served claims before releasing a reader.
  The new native case `cargo test --locked -p rtdb-log --lib an_untrusted_served_ack_withholds_the_read_and_requires_replay` and the keeper, scoped-head and restart cases remain unrun.
  The verifier is supplied by each log owner. The asynchronous append, replay and identity wiring remain outside RTDB's proof.
- fix(replay): verify anchor identity and reuse the checked digest.
  The native cases remain unrun (`cargo test --locked -p rtdb-tx --lib replay::` and `cargo test --locked -p rtdb-writer --lib prewarmed_reader`).
  The caller mutations await `cd verification/rtdb && python3 -B -m unittest shell_tests.writer.WriterShellTests.test_record_scan_carries_the_admitted_next_position_and_preserves_unread_results`.
  The proof now covers the comparison and its digest result given the decoder, data projections and digest computation.
- fix(replay): preserve exact frame digests across takeover and trim.
  The new native case `cargo test --locked -p rtdb-tx --lib recovered_frames_cannot_shadow_or_displace_a_resident_digest` and writer publication, restore and recovery cases remain unrun.
  The caller mutations await `cd verification/rtdb && python3 -B -m unittest shell_tests.writer.WriterShellTests.test_root_chain_requires_exact_resident_digests shell_tests.writer.WriterShellTests.test_publication_requires_checked_application_before_receipt_release`.
  Verus covers the run decisions and surviving bytes. The ordered map, buffer mutations, authenticated frame origin and asynchronous callers remain separate proof obligations.
- test(replay): bind overlap controls to the live anchor caller.
  The retired `AppliedLogHead` has no caller. The replacement controls await `cd verification/rtdb && python3 -B -m unittest shell_tests.writer.WriterShellTests.test_multi_replay_resume_checks_digest_epoch_and_payload`.
- fix(read): require strict Count contributor positions on every delivered page.
  The native cases await `cargo test --locked -p rtdb-typed --lib count_contributors::` and `cargo test --locked -p rtdb-typed-memory --lib complete_count_combines_section_fragments_and_witnesses_the_last_contributor`.
  The caller mutations await `cd verification/rtdb && python3 -B -m unittest shell_tests.transaction.TransactionShellTests.test_held_count_contributor_admission_and_page_boundaries`.
  Verus checked the production cursor and Lean checked the numerical links and complete-chain coverage theorem.
  The source projections, asynchronous selection and host consumption remain separate obligations.
- fix(replay): assemble complete resident frame ranges across recovery runs.
  The expanded native case `cargo test --locked -p rtdb-tx --lib recovered_frames_cannot_shadow_or_displace_a_resident_digest`, writer recovery cases and `shell_tests.writer.WriterShellTests.test_root_chain_requires_exact_resident_digests` remain unrun.
  Verus now covers the ordered index and vector operations. The asynchronous callers and chain fold remain separate obligations.
- refactor(writer): verify the checkpoint chain over the complete resident suffix.
  The new native case `cargo test --locked -p rtdb-writer --lib resident_chain_consumes_only_complete_digests_in_physical_order` and the revised `root-chain` substitutions remain unrun.
  The proof composes the resident index and ordered fold under a total deterministic chain link. Hash computation and asynchronous consumers remain external.
- refactor(log): verify retained pass scheduling and carry partial evidence across trim.
  The native cases await `cargo test --locked -p rtdb-log --lib retained_range_` and `cargo test --locked -p rtdb-log --lib read_retained_prefix_crosses_multiple_segments_to_the_actual_log_head`.
  The caller mutations await `cd verification/rtdb && python3 -B -m unittest shell_tests.writer.WriterShellTests.test_retained_replay_requires_every_evidenced_position`.
  Verus checked the pass decisions and finite reply composition, and Lean checked the links and completed drain bound.
  The async caller, provider evidence and decoder remain separate obligations.
- refactor(replay): clip retained lookahead after checkpoint selection and require exact release.
  The new native cases await `cargo test --locked -p rtdb-tx --lib replay::checkpoint::tests`.
  The caller mutations await `cd verification/rtdb && python3 -B -m unittest shell_tests.writer.WriterShellTests.test_retained_lookahead_and_exact_replay_release shell_tests.native_decisions.NativeDecisions.test_native_callers shell_tests.log.LogShellTests.test_opaque_frame_admission_and_replay_keep_the_checked_prefix`.
  The asynchronous replay callers, decoder, admission fold and physical page evidence remain separate obligations.
- fix(writer): authenticate retained packets before backfilling the recovered prefix.
  The new native case `cargo test --locked -p rtdb-tx --lib takeover_binds_only_the_requested_part_of_each_packet`, takeover integration cases and `shell_tests.writer.WriterShellTests.test_root_chain_requires_exact_resident_digests` remain unrun.
  The proof covers index operations on supplied packet projections and readback. The log verifier, actual header projection and asynchronous takeover caller remain separate obligations.
- fix(history): bind point reads, signed packets and seal packs to one placement law.
  Run `cargo test --locked -p rtdb-log --lib signed_birth_has_the_same_placement_in_a_point_packet_and_archive` and `cd verification/rtdb && python3 -B -m unittest shell_tests.history.HistoryShellTests.test_frame_reads_check_the_signed_opening_and_do_not_reseal shell_tests.protocols.ProtocolsShellTests.test_receipt_seals_follow_the_original_cut_until_its_pack_retires shell_tests.log.LogShellTests.test_log_evidence_checks_take_the_replication_policy_of_their_verifier`.
  The scalar proofs cover membership and identity on supplied coordinates. Header decoding, field projection, policy selection, signed evidence and the loop over paths still require separate correspondence proofs.
- refactor(replay): check retained selection and clipping in one production call.
  The combined native cases await `cargo test --locked -p rtdb-tx --lib replay::checkpoint::tests`.
  The updated caller mutations await `cd verification/rtdb && python3 -B -m unittest shell_tests.writer.WriterShellTests.test_retained_lookahead_and_exact_replay_release shell_tests.native_decisions.NativeDecisions.test_native_callers`.
  The checkpoint projection supplied by the asynchronous caller still requires refinement.
- refactor(replay): check the current tip with one ordinary page member.
  Run `cargo test --locked -p rtdb-log --lib record_scan_unchanged_tail_requires_the_same_head_floor_and_position` and `cd verification/rtdb && python3 -B -m unittest shell_tests.writer.WriterShellTests.test_record_scan_carries_the_admitted_next_position_and_preserves_unread_results`.
  The page selector and comparison compose on supplied position, head and digest observations. Provider calls, freshness of those observations, field projection and byte identity still need separate proofs.
- fix(log): require a retained trim to pass the first unread position.
  Native examples await `cargo test --locked -p rtdb-log --lib retained_range_carries_partial_evidence_over_trim_but_does_not_chase_new_writes`.
  Caller mutations await `cd verification/rtdb && python3 -B -m unittest shell_tests.writer.WriterShellTests.test_retained_replay_requires_every_evidenced_position`.
  The proofs count decoded frames, trim restarts, passes and responses in one completed read. They assume authentic pages from a common history and exclude provider work and abandoned invocations.
- refactor(writer): prove admission and exact segment opening against replay.
  Run `cargo test --locked -p rtdb-writer --lib a_takeover_flushes_only_the_sibling_above_the_interrupted_publication` and `cd verification/rtdb && python3 -B -m unittest shell_tests.native_decisions.NativeDecisions.test_opening_and_reservation`.
  The proof compares physical adjacency with replay of the actual boundary cut. Projection from the live seat and the asynchronous refresh remain outside that proof.
- fix(writer): require the exact predecessor before probing an empty fenced segment.
  Run `cargo test --locked -p rtdb-writer --lib a_fenced_`, `cargo test --locked -p rtdb-writer --lib an_expired_segment_refuses_every_write_without_withdrawing_its_writer_until_it_reseals` and `cd verification/rtdb && python3 -B -m unittest shell_tests.native_decisions.NativeDecisions.test_failed_refresh`.
  The failure decision handles arbitrary supplied prefix, writer and error observations. Live projections, the Hot register read, actual withdrawal and subsequent ledger refresh remain caller obligations.
- refactor(tx): preserve uncertain receipt failures through one status projection.
  Run `cargo test --locked -p rtdb-tx --lib only_a_certain_selected_history_miss_is_an_empty_receipt`, `cargo test --locked -p rtdb-session --lib only_the_selected_history_miss_allows_resolution_after_a_failed_lookup`, `cargo test --locked -p rtdb-writer --lib recovering_seat_cannot_answer_a_miss_from_the_previous_prefix`, `cargo test --locked -p rtdb-value --lib error::tests` and `cd verification/rtdb && python3 -B -m unittest shell_tests.native_decisions.NativeDecisions.test_selected_receipt_status`.
  The proof checks the diagnostics and the receipt decision over supplied code identity. Extraction of that identity, asynchronous callbacks, error serialization and completeness of the selected history remain outside it.
- fix(session): retain uncertainty before yielding on a returned send.
  Run `cargo test --locked -p rtdb-session --lib txn::tests`, `cargo test --locked -p rtdb-session --lib connection::write_retry::tests` and `cd verification/rtdb && python3 -B -m unittest shell_tests.native_decisions.NativeDecisions.test_pending_call`.
  The proof checks the standing transitions, in-flight state, original reply and final diagnostics for every unresolved prefix. Runtime polling and the projection of anomaly kinds to uncertain sends remain outside the proof.
- refactor(log): derive the exact page limit at every scan cursor.
  Native cases await `cargo test --locked -p rtdb-log --lib page_limit_covers_the_last_position_without_overflow` and `cargo test --locked -p rtdb-log --lib record_scan_limits_full_then_singleton_requests_at_the_last_lsn`.
  Caller mutations await `cd verification/rtdb && python3 -B -m unittest shell_tests.writer.WriterShellTests.test_record_scan_carries_the_admitted_next_position_and_preserves_unread_results`.
  Provider compliance, the segment projection and asynchronous delivery remain separate obligations.
- refactor(log): select the newest retained segment and its exact sealed end.
  The native tie and terminal position case awaits `cargo test --locked -p rtdb-log --lib newest_segment_uses_its_immediate_successor_after_empty_rolls`.
  Caller mutations await `cd verification/rtdb && python3 -B -m unittest shell_tests.writer.WriterShellTests.test_retained_segment_uses_the_same_stand_and_successor`.
  The selector proof uses the supplied stand. Authority, genesis authentication and the asynchronous segment read require separate refinement.
- fix(changes): read a feed place at its pinned rows when every interest of it pins row ids.
  Not compiled or run: `cargo test --locked -p rtdb-adapter-server --lib a_place_pins_its_rows_only_while_every_interest_of_it_pins_one` and `cargo test --locked -p rtdb-host --test session_serving adapter_changes_of_one_place_page_by_its_own_receipts_and_equal_the_table_feed`.
  The page still walks the place's in-memory postings in the window; only the opened histories shrink to the pinned rows.
- refactor(value): share the full signed timestamp distance with retry admission.
  Run `cargo test --locked -p rtdb-value --lib distance_covers_the_entire_signed_line`.
- fix(tx): preserve the full delay to a pending window.
  Run `cargo test --locked -p rtdb-tx --lib pending_window_names_the_exact_delay_across_the_epoch` and `cd verification/rtdb && python3 -B -m unittest shell_tests.writer.WriterShellTests.test_a_write_before_its_window_is_pending_without_a_position_or_a_receipt`.
  The proof covers timestamp distance. Delay conversion and reply delivery need separate checks.
- fix(session): retain the exact remaining distance to a retry deadline.
  Run `cargo test --locked -p rtdb-session --lib txn::tests` and `cd verification/rtdb && python3 -B -m unittest shell_tests.native_decisions.NativeDecisions.test_retry_budget`.
  Key decoding and elapsed, wall and wait inputs are covered by the proof. Runtime sampling and duration conversions remain caller obligations.
- fix(session): charge each completed retry at its planned minimum.
  Run `cargo test --locked -p rtdb-session --lib txn::tests` and `cd verification/rtdb && python3 -B -m unittest shell_tests.native_decisions.NativeDecisions.test_retry_budget`.
  The checked bound ranges over arbitrary samples, hints and completed waits. It does not bound a blocked send or imply that a real clock yields the least-cost schedule.
- fix(log): admit exactly the requested packet members before opening.
  Run `cargo test --locked -p rtdb-log --lib packet_`, `cargo test --locked -p rtdb-log --lib a_point_page_requires_one_record_and_evidence_for_the_whole_packet` and `cd verification/rtdb && python3 -B -m unittest shell_tests.protocols.ProtocolsShellTests.test_signed_packet_pages_preserve_the_member_bound shell_tests.protocols.ProtocolsShellTests.test_receipt_seals_follow_the_original_cut_until_its_pack_retires`.
  The checked decision starts with the observed head and page, leaving the provider and live segment projection outside the proof.
- proof(history): bind imported cuts to their unique physical address.
  Run `cargo test --locked -p rtdb-history --lib imported_genesis_commits_the_root_and_refuses_empty_or_filtered_history`, `cargo test --locked -p rtdb-tx --lib a_replacements_imported_genesis_sits_above_its_certified_cut` and `cd verification/rtdb && python3 -B -m unittest shell_tests.history.HistoryShellTests.test_restored_records_open_canonically_and_are_never_punctured shell_tests.protocols.ProtocolsShellTests.test_replay_charges_the_original_wire_size_once shell_tests.writer.WriterShellTests.test_import_origin_is_checked_on_both_replay_paths`.
  The checked placement consumes supplied physical coordinates. The native caller projections and catalog retrieval remain separate.
- refactor(history): retain one checked predecessor across import, replay and restore.
  Run `cargo test --locked -p rtdb-history --lib imported_genesis_commits_the_root_and_refuses_empty_or_filtered_history`, `cargo test --locked -p rtdb-tx --lib a_replayed_import_requires_the_opened_predecessor_and_recorded_time`, `cargo test --locked -p rtdb-tx --lib a_replacements_imported_genesis_sits_above_its_certified_cut` and `cd verification/rtdb && python3 -B -m unittest shell_tests.history.HistoryShellTests.test_restored_records_open_canonically_and_are_never_punctured shell_tests.protocols.ProtocolsShellTests.test_replay_charges_the_original_wire_size_once shell_tests.writer.WriterShellTests.test_import_origin_is_checked_on_both_replay_paths`.
  The checked import constructor, fields, agreement and first-position selection use supplied identifiers. Native projection of header and catalog fields and the storage read remain separate.
- proof(replay): verify imported image agreement and refusal order.
  Run `cargo test --locked -p rtdb-tx --lib a_replayed_import_requires_the_opened_predecessor_and_recorded_time`, `cargo test --locked -p rtdb-tx --lib a_replacements_imported_genesis_sits_above_its_certified_cut` and `cd verification/rtdb && python3 -B -m unittest shell_tests.writer.WriterShellTests.test_import_origin_is_checked_on_both_replay_paths`.
  The checked decision takes supplied projections. The selected catalog, typed birth projection and async caller are separate obligations.
- refactor(replay): retain the opening through transaction decode.
  Run `cargo test --locked -p rtdb-tx --lib a_replayed_import_requires_the_opened_predecessor_and_recorded_time`, `cargo test --locked -p rtdb-writer --lib promoted_group_shares_staged_rows_and_matches_replay_of_the_acknowledged_frames` and `cd verification/rtdb && python3 -B -m unittest shell_tests.protocols.ProtocolsShellTests.test_replay_charges_the_original_wire_size_once shell_tests.writer.WriterShellTests.test_import_origin_is_checked_on_both_replay_paths`.
  The byte proof leaves the typed opening, transaction projection and asynchronous caller execution outside its boundary.
- refactor(log): derive both frame representations and replay charge from one opening.
  Run `cargo test --locked -p rtdb-log --lib stored_and_opened_frames_fit_their_genesis_and_continuing_overhead_bounds`, `cargo test --locked -p rtdb-writer --lib promoted_group_shares_staged_rows_and_matches_replay_of_the_acknowledged_frames` and `cd verification/rtdb && python3 -B -m unittest shell_tests.protocols.ProtocolsShellTests.test_replay_charges_the_original_wire_size_once`.
  The checked byte framing uses supplied opening bytes. Typed opening interpretation and the asynchronous record source remain separate.
- fix(log): select the record codec from the entry tag and prove exact replay.
  Run `cargo test --locked -p rtdb-log --lib segment_log::tests`, `cargo test --locked -p rtdb-tx --lib idle_beacon_payload_body_and_check_idle_witness_enforce_exact_widened_lower_bound` and `cd verification/rtdb && python3 -B -m unittest shell_tests.protocols.ProtocolsShellTests.test_v4_entries_preserve_epoch_witnesses_and_payload`.
  This is a hard cut to v4. The proof assumes a faithful selected Zstd round trip and native conversions of wire intervals.
- refactor(log): verify ordered packet assembly and clipped resident readback.
  Run `cargo test --locked -p rtdb-log --lib a_packet_page_appends_in_order_or_returns_the_first_decode_error` and `cd verification/rtdb && python3 -B -m unittest shell_tests.protocols.ProtocolsShellTests.test_signed_packet_pages_preserve_the_member_bound`.
  The checked trace uses supplied decode results. Runtime reads and the decoder's correspondence to stored bytes remain separate obligations.
- refactor(writer): decide fenced probes from the segment opening.
  Run `cargo test --locked -p rtdb-writer --lib a_fenced_refresh_probes_only_at_the_exact_predecessor` and `cd verification/rtdb && python3 -B -m unittest shell_tests.native_decisions.NativeDecisions.test_failed_refresh`.
  The proof checks agreement with replay on the supplied seat. The live seat projection and asynchronous register read remain outside it.
- fix(log): require the scheduling and serving stands to agree before ending an empty probe.
  Native cases await `cargo test --locked -p rtdb-log --lib replacement_seal_cannot_end_an_active_probe` and `cargo test --locked -p rtdb-log --lib only_an_empty_probe_below_the_requested_position_can_finish_early`.
  Caller mutations await `cd verification/rtdb && python3 -B -m unittest shell_tests.writer.WriterShellTests.test_retained_replay_requires_every_evidenced_position`.
  The serving stand, authenticated quorum, invocation order and asynchronous record delivery remain external to the checked guard.
- refactor(log): apply one verified occurrence check to rejected records and unsupported openings.
  The native extension case awaits `cargo test --locked -p rtdb-log --lib resumed_extension_must_name_the_first_unread_occurrence`.
  Caller mutations await `cd verification/rtdb && python3 -B -m unittest shell_tests.writer.WriterShellTests.test_retained_replay_requires_every_evidenced_position`.
  The error kind projection and asynchronous delivery of the page and collector state remain external to the proof.
- refactor(log): retain the exact owned path for signed packet adjacency at Logkeeper f3d170b7.
  Native cases await `cargo test --locked -p rtdb-log --lib consecutive_packets_cross_only_the_complete_owned_path_of_empty_rolls`, `cargo test --locked -p rtdb-log --lib rolled_end_derives_authentic_predecessor_end_and_refuses_evicted_or_unrelated_segments` and `cargo test --locked -p rtdb-log --lib recovery_history::segments::tests`.
  Caller mutations await `cd verification/rtdb && python3 -B -m unittest shell_tests.log.LogShellTests.test_packet_adjacency_uses_the_owned_path_from_the_sending_stand shell_tests.log.LogShellTests.test_completion_retains_each_committed_range_until_ordered_observation`.
  The Verus slice proof takes the owned link projection as input. Opening custody and authenticated keeper observations remain external.
- refactor(log): select the exact unspent seal path during ordered packet observation.
  Native cases await `cargo test --locked -p rtdb-log --lib a_shorter_reply_cannot_hide_a_conflicting_covering_seal` and `cargo test --locked -p rtdb-log --lib covering_reply_index_refuses_invalid_offsets_and_resets_at_a_roll`.
  Caller mutations await `cd verification/rtdb && python3 -B -m unittest shell_tests.log.LogShellTests.test_completion_retains_each_committed_range_until_ordered_observation shell_tests.log.LogShellTests.test_packet_adjacency_uses_the_owned_path_from_the_sending_stand`.
  Packet custody, same-segment classification, authority and adjacency remain outside the checked overlap and source selection.
- refactor(log): verify the ordered settlement walk through every reply and roll.
  Native empty, single, short, spent and conflicting prefix cases await `cargo test --locked -p rtdb-log --lib a_shorter_reply_cannot_hide_a_conflicting_covering_seal`.
  Caller mutations await `cd verification/rtdb && python3 -B -m unittest shell_tests.log.LogShellTests.test_packet_adjacency_uses_the_owned_path_from_the_sending_stand`.
  The Verus loop takes the link and adjacency projections from the caller.
- refactor(log): transfer verified packet evidence at Logkeeper 8c29bf1d.
  The original link vector's address awaits `cargo test --locked -p rtdb-log --lib a_shorter_reply_cannot_hide_a_conflicting_covering_seal`.
  Witness and pinned re-signature mutations await `cd verification/rtdb && python3 -B shell_gate.py --selftest --logkeeper-root .lake/packages/logkeeper`.
  The mounted contract verifies the returned contents. The native witness update and allocation identity remain outside that proof.
- refactor(log): advance the covering receipt across reserved deadline groups.
  The native cases await `cargo test --locked -p rtdb-log --lib -- matching_chains_cannot_bridge_two_openings_of_one_segment a_shorter_reply_cannot_hide_a_conflicting_covering_seal ordered_delivery_rejects_a_gap_and_a_changed_opening_on_the_same_segment covering_reply_index_refuses_invalid_offsets_and_resets_at_a_roll`.
  Reservation, cancellation and historical authority await `cargo test --locked -p rtdb-writer --lib deadline_writer_`.
  Caller mutations await `cd verification/rtdb && python3 -B -m unittest shell_tests.log.LogShellTests.test_completion_retains_each_committed_range_until_ordered_observation shell_tests.log.LogShellTests.test_packet_adjacency_uses_the_owned_path_from_the_sending_stand shell_tests.writer.WriterShellTests.test_settlement_survives_each_await_and_requires_the_entire_roll shell_tests.writer.WriterShellTests.test_reserved_keeper_groups_use_their_own_acknowledged_witness shell_tests.writer.WriterShellTests.test_row_deadlines_group_with_neighbours_and_settle_each_keeper_append`.
- fix(log): reject unclaimable positions before a split append.
  Empty input, gaps, endpoint exhaustion beyond the first group and the largest valid final group await `cargo test --locked -p rtdb-log --lib keeper_limits_`.
  The handoff to the verified loop awaits `cd verification/rtdb && python3 -B -m unittest shell_tests.log.LogShellTests.test_group_ranges_are_validated_before_the_first_send`.
- fix(erasure): name a removal to a reader of a slice it ended beside a masked one.
  Native cases await `cargo test --locked -p rtdb-database --lib a_removal_over_a_masked_and_a_readable_slice` and `cargo test --locked -p rtdb-typed-memory --lib a_removal_over_a_masked_and_a_readable_slice`.
  The admission mutant awaits `cd verification/rtdb && python3 -B -m unittest shell_tests.read`; its law pattern in `shells/authz-feed-admission.json` had already drifted from the shipped projection elsewhere and is changed only where this commit moves it.
- feat(release): declare what shipped code relies on in Logkeeper's proof units.
  Written and unrun: `cd rust/release && python3 -I -B -m unittest test_upstream_evidence test_manifest` (needs `git` and `ssh-keygen`).
  `rust/release/upstream_evidence.py` is an input of `verification/rtdb/dependencies/receipt_lifetime`, whose evidence awaits its rerun.
- fix(history): open canonical writer receipts under their typed batch.
  Run `cargo test --locked -p rtdb-history --lib writer_receipts_open_the_birth_and_agree_with_continuing_certificates` and `cd verification/rtdb && python3 -B -m unittest shell_tests.protocols.ProtocolsShellTests.test_exact_frame_coordinates_require_seal_inclusion`.
  Bijection receipt integration, caller projections, header codec and supplied inclusion evidence still need independent correspondence.
- refactor(log): reconstruct the sender's partition and ordered digest at settlement.
  Native coverage and digest correspondence await `cargo test --locked -p rtdb-log --lib -- prepared_claim_uses_the_original_positions_order_and_limit coverage_rejects_a_foreign_middle_even_with_matching_roots_and_endpoints matching_plain_claim_cannot_substitute_stored_bytes_or_masking`.
  Callback bindings await `cd verification/rtdb && python3 -B -m unittest shell_tests.log.LogShellTests.test_group_ranges_are_validated_before_the_first_send shell_tests.log.LogShellTests.test_completion_retains_each_committed_range_until_ordered_observation shell_tests.writer.WriterShellTests.test_settlement_survives_each_await_and_requires_the_entire_roll`.
- refactor(log): use Logkeeper's positioned record request at 0d84e228.
  Correspondence with the ordinary send at the largest valid final position awaits `cargo test --locked -p rtdb-log --lib keeper_limits_refuse_an_unclaimable_suffix_before_the_first_group`.
  The new caller mutation awaits `cd verification/rtdb && python3 -B -m unittest shell_tests.log.LogShellTests.test_completion_retains_each_committed_range_until_ordered_observation`.
- refactor(writer): reserve once beyond the mapped head and durable decisions.
  Run `cargo test --locked -p rtdb-writer --lib recovery::tests` and `cd verification/rtdb && python3 -B -m unittest shell_tests.writer.WriterShellTests.test_the_home_grant_is_todays_reservation`.
  The Verus result uses supplied head and decision values. Native alignment, anomaly mapping and actual selection of the pipeline cut remain separate.
- refactor(log): check each held sender position and reconstruct its claim at settlement.
  Direct submission with a gap, descriptor order, shared backing bytes and ceiling agreement await `cargo test --locked -p rtdb-log --lib keeper_limits_`.
  Held dispatch and refinement wiring await `cd verification/rtdb && python3 -B -m unittest shell_tests.log.LogShellTests.test_held_sender_binds_the_original_descriptors_and_ceiling`.
- refactor(tx): verify typed grant assignment and exact time window judgments.
  Run `cargo test --locked -p rtdb-tx --lib time_window::tests` and `cd verification/rtdb && python3 -B -m unittest shell_tests.transaction.TransactionShellTests.test_a_time_window_is_filled_at_grant_and_an_impossible_one_is_refused_by_kind`.
  Verus checked the typed methods on supplied inputs and all 14 system_time controls. Native behavior and witness selection still require separate evidence.
- refactor(typed): share verified primary order between row queries and Count cursors.
  The native regression awaits `cargo test --locked -p rtdb-typed --lib primary_order_reverses_keys_but_preserves_the_whole_valid_timeline`.
  Verus checked primary comparison, the single-key future-slice law and all 32 contributor page controls.
  Projection and traversal of every eligible row, completion of the search and native performance on long common prefixes remain unmeasured or unproved.
- refactor(writer): issue a single checked interval of witnessed grants.
  Run `cargo test --locked -p rtdb-writer --lib sequencer::tests`, `cargo test --locked -p rtdb-writer --lib witnessed_write_grant_advances_only_after_position_validation` and `cd verification/rtdb && python3 -B -m unittest shell_tests.writer shell_tests.transaction`.
  Verus checked the production grant loop with 27 controls. Lean checked the witnessed specialization and physical successor rule. Native allocation, selection of samples, the actual staged append and shell mutations await separate checks.
- refactor(typed): verify row expiry and the typed liveness predicate together.
  The native boundary cases await `cargo test --locked -p rtdb-typed --lib a_row_is_live_strictly_before_its_expiry_and_always_without_one`.
  The updated shell mutations await `cd verification/rtdb && python3 -B -m unittest shell_tests.transaction.TransactionShellTests.test_an_expired_row_is_absent_to_every_read_and_decision_and_no_write_lands_one`.
  Verus checked the production row clock comparison and constructor, including agreement under a typed projection of the expression semantics.
  The generic `Filter::matches_columns` evaluator and caller selection of physical operands remain separate obligations.
- refactor(value): shared signed transaction keys. Run `signed_keys_round_trip_only_on_the_shared_range`
  and the native checkpoint, fork, write, SQL basis and session receipt regressions when authorized.
  The segment boundary proof covers conversion and one staged tail. Native caller execution remains unrun.
- refactor(writer): run the sequencer tests, parallel adapter wave regressions and `funded-clock-range`
  shell controls when authorized. Verus establishes the iterator and adjacent staged key laws.
  The native caller still needs execution with prefetched inputs and its worker scheduler.
- feat(adapter): state the linked Logkeeper commit in `Capabilities.logkeeper_revision` and `rtdb --build-info`.
  Written and unrun: `capabilities_state_each_compiled_commit_and_leave_an_unsupplied_one_empty` in `rtdb-adapter-server`, the `rtdb-cli` provenance test and `test_compiled_executable_reports_must_match_selected_tzdb_and_revision` in `rust/release/test_build.py`.
  Regenerate `tools/crate-graph/persisted-names.json`, which lacks `rtdb.data.v1.Capabilities.logkeeper_revision=7` (generation not run).
  The shell rules in `verification/rtdb/shells` that read `rust/proto/data/read.proto` or the adapter's `verbs.rs` need a rerun.
  No image was built, so the compiled value has not been compared with the image label.
- refactor(writer): run `the_parallel_clock_reconstructs_raw_predecessors_only_on_success`,
  the transaction clock tests and the `funded-clock-range` and `version-time` shell controls
  when authorized. The Verus kernel proofs cover the signed code, successful round trips
  and both batch passes. The native tests and shell controls remain unexecuted.
- refactor(tx): run `an_order_rejects_stray_clock_fields_stale_assignments_and_wrapped_positions`,
  the existing Submit frame and split rebind regressions and `version-time` shell controls when authorized.
  The Verus proof covers the scalar fields after extraction, including exact recovery from a successful
  rebind. The Protobuf codec and the native callers remain unexecuted.
- refactor(tx): run `a_checked_receipt_allows_controls_and_preserves_local_predecessor_time`,
  the ordinary and staged receipt replay regressions, value cut serialization tests and
  `version-time` shell controls when authorized. The Verus proof covers actual cut fields
  and replay comparisons. These native tests and shell controls remain unexecuted.
- refactor(writer): run the fold clock unit test, the idle and scoped restore regressions,
  and `n1-idle-floor`, `hosted-history-basis` and `witnessed-assignment` shell controls when authorized.
  The Verus proof covers the maximum of the supplied clocks, its effect on assignments and
  resumed capacity. Native clock extraction and shell checks remain unexecuted.
- refactor(tx): run `control_records_change_the_frontier_and_keep_the_decision_time`,
  witness and first-write-after-restart tests, and `version-time`, `funded-clock-range`
  and `derived-read-footprint` shell controls when authorized. Verus proves the typed
  frontier, first order and rebind conditions. Native callers remain unexecuted.
- fix(tx): preserve clock refusals before recording a reaction retirement.
  Native regressions in `model/granted.rs`, the affected decision and sync fixtures and
  the funded-clock-range, timed-global, adapter-judge-step, adapter-window, shard-expiry
  and authz-firing-gate shell mutations were not run during the kernel proof work.
- refactor(writer): carry each sealed write, stored charge and identity together.
  Run the native acknowledgment, stage, deadline, burst, busy retry and multi-frame
  publication regressions when authorized. The group-commit, append-witness,
  hold-lease-unknown-tail, native-decisions and multi-replay shell checks and
  mutations remain unexecuted. Verus covers the ordered frame vector given the
  position and epoch projection. The async callers are outside the harness.
- fix(writer): take the longest contiguous queue prefix without saturating its
  position or byte sum. Native queue, stage and burst tests plus group-commit
  shell mutations remain unexecuted. Verify the estimate and stamp supplied
  by submission separately from the checked queue and acknowledgment bodies.
- refactor(writer): select the unique serial receipt and answer every burst
  waiter at its own position by the complete retry ledger word. The signed-offset
  regression, wrong-key and missing-row publication cases, serial issuance tests
  and group-commit source mutations remain unexecuted. Verus checks typed key
  comparison and receipt selection for arbitrary ordered waiter requests.
  Projection of receipt fields, conversion to a deque and the async delivery
  of the result remain outside that proof.
- fix(writer): bind every staged request to its caller before Apply. Native
  request comparison and burst publication tests and group-commit source
  mutations remain unexecuted. Verus checks the pairing loop and comparison
  on the supplied fields, including failure of the canonical encoder. The
  caller's projections, namespace selection and the encoder itself remain open.
- refactor(tx): take the receipt namespace directly from the ordering authority
  across prefetch, retry, decision and publication. Native transaction and writer
  tests and the group-commit and window-pending source controls are unexecuted.
  The supplied namespace comparison is verified separately from its selection.
- refactor(value): use one slot comparison across staged publication, promotion,
  physical rows and recovered receipt bodies. Native transaction and writer
  tests, the unscoped slot case and the anchored-receipts shell mutations are
  unexecuted. Projection from callers and the physical placement of a row
  remain separate from the checked predicate.
- refactor(writer): derive pending position from its cut, check rebound
  footprints and share staged identity through individual and group adoption.
  The native overflow, scope, replay and footprint regressions and group-commit,
  multi-replay, window-pending and xact-grouped shell controls are unexecuted.
  Extraction of the staged values and physical publication remain outside the
  checked identity and signed translation laws.
- refactor(writer): select the exact pending prefix from its count and
  endpoint. Native mixed retirement, stale-candidate and withdrawal regressions
  and the group-commit, multi-replay, reservation-order, scoped-erase,
  window-pending and xact-grouped shell controls are unexecuted.
  Caller-side installation, metadata updates and the deciding-key index
  still need refinement to the checked pending-deque transitions.
- fix(tx): preserve an unmodified receipt across application and exclude
  request-local answers from durable records, rows, staging and original-frame
  matching. Native guard and replay regressions, receipt-extension, group-commit,
  multi-replay, version-time and window-pending shell controls are unexecuted.
  Classification of the typed adapter variant and extraction of caller fields
  still require refinement to the checked request-only predicate.
- refactor(tx): store only original answers in both canonical receipt forms.
  Internal field 5 is reserved. The TxBatch descriptor and dependent identities
  must move together at the next hard cutover. No generation or deployment ran.
  Native frozen bytes, marker rejection and schema comparisons and the
  receipt-extension shell controls are unexecuted. Projection from the native
  evidence enum and derivation of the public replay flag from lookup remain
  outside the checked answer codec and request-only predicate.
- `fix(writer): verify the carried packet when a checkpoint covers the predecessor` and `fix(writer): bind replay images to the segment whose rows they replace`.
  Pending native runs are `cargo test --locked -p rtdb-writer a_boundary_root_is_recovered_from_the_sealed_predecessor_with_no_writer_of_the_hot_segment`,
  `cargo test --locked -p rtdb-writer a_writer_appends_nothing_until_the_head_names_its_segment` and
  `cargo test --locked -p rtdb-writer fold_recovery_refuses_a_continuation_without_a_quorum_fence`.
  The unexecuted caller checks are `python3.14 -B verification/rtdb/shell_gate.py seal-evidence` and `python3.14 -B verification/rtdb/shell_gate.py --selftest`.
  The checked placement and boundary decisions assume authenticated header extraction and still need the asynchronous walk and installation proofs.
- `refactor(reclaim): resolve publications and their seals in one verified scan`.
  Pending native and caller checks are `cargo test --locked -p rtdb-reclaim-ledger published_objects_keep_seals_with_their_catalog_and_exclude_pending_twins`,
  `cargo test --locked -p rtdb-fold-persisted a_drop_rests_on_the_published_root_not_a_newer_unpublished_one`,
  `cargo test --locked -p rtdb-erasure a_listed_root_the_register_does_not_publish_discharges_no_log_tail`,
  `python3.14 -B verification/rtdb/shell_gate.py retained-trust-predecessor` and `python3.14 -B verification/rtdb/shell_gate.py --selftest`.
  Register persistence, enumeration, object digest provenance and the drop path remain outside the checked register observation.
- refactor(writer): bind waiters directly to the staged Receipt.
  The native request and admission regression, group-commit, version-time
  and receipt-extension shell controls are unexecuted.
  The typed receipt and evidence projection is checked with independent
  opaque carriers for unread nested payloads. Capturing the transaction
  fields and caller serialization still require refinement.
- `fix(recovery): retain the installed seal through fork and restore selection`.
  Pending native runs include `cargo test --locked -p rtdb-fold-persisted fork_selection_survives_a_later_certification_of_the_same_catalog` and
  `cargo test --locked -p rtdb-fold-persisted retained_root_after_purge_refuses_a_candidate_removed_before_its_pin`.
  Unexecuted caller checks include `python3.14 -B verification/rtdb/shell_gate.py registered-retained-roots retained-root-after-purge floor-raise terminal-successor erase-shards`
  and `python3.14 -B verification/rtdb/shell_gate.py --selftest`.
  Verus covers the retained selector and full Logkeeper reference comparison. It does not cover the native pin loop, publication enumeration or correspondence of image bytes to verified checkpoint evidence.
- refactor(tx): move the retained receipt into each lookup response.
  Native replay, publication and expiry regressions and affected shell controls
  remain unexecuted. The typed responder and source comparison are checked
  separately. Wire-to-typed projection, admission precedence in the native
  dispatcher and all outer callers still require refinement.
  The source fixture for the reserved field is maintained by hand. No generated
  descriptor or runtime release was produced.
- refactor(database): forward the original transaction receipt through the writer port.
  Native transaction regressions for request-local guard preservation and
  frameless projection, plus anchored-receipts, authz-firing-gate and view-cache
  shell controls, remain unexecuted. Verus checks the typed answer projector
  given a deterministic error projection. The concrete error kind and the
  asynchronous call sites have had source review only.
- `fix(recovery): retain the opening publication when trimming an advanced history`.
  The unexecuted native regressions are `cargo test --locked -p rtdb-reclaim-ledger trim_keeps_the_publication_needed_by_an_opening_before_a_later_publish`
  and `cargo test --locked -p rtdb-reclaim-ledger a_checkpoint_cannot_supply_a_publication_at_or_before_its_catalog_cut`.
  Unexecuted shell checks include `python3.14 -B verification/rtdb/shell_gate.py registered-retained-roots` and `python3.14 -B verification/rtdb/shell_gate.py --selftest`.
  The checked publication theorem assumes strict order and image positions below their publications. It does not establish log order, availability of required covered roots or full replay.
- refactor(writer): bind serial and burst dispatch directly to typed receipts.
  Pending native runs include only_the_original_at_the_waiters_offset_can_answer_publication
  and the burst guard regression. The group-commit source controls remain unexecuted.
  Verus compares both production selectors on identical inputs. The vector to
  deque conversion, extraction of the confirmed interval from the database and
  asynchronous waiter notification remain outside the checked code.
- refactor(writer): retain the exact delay to the next pending receipt.
  The native interior-hole and post-exhaustion cases in
  only_the_original_at_the_waiters_offset_can_answer_publication remain unexecuted.
  The checked cursor quotient observes receipt replies and misses. It excludes
  time, allocation and scheduling. The 64-bit lower bound uses the selector's
  full signed offset range and does not presume such a writer configuration.
- refactor(tx): check staged ownership on the supplied receipt itself.
  Native matches_staged regressions and window-pending caller controls
  remain unexecuted. Projection from the staged batch to its namespace
  and from the live-index write to the transaction key remains open.
- `refactor(recovery): verify coverage replay and installed winner replacement`.
  Unexecuted native scenarios include `cargo test --locked -p rtdb-reclaim-ledger installing_an_interior_winner_preserves_both_neighbors_and_suppresses_the_racing_log`
  and `cargo test --locked -p rtdb-reclaim-ledger sparse_and_full_cuts_agree_across_late_coverage_and_replacement`.
  Unexecuted source guards include `python3.14 -B verification/rtdb/shell_gate.py registered-retained-roots` and `python3.14 -B verification/rtdb/shell_gate.py --selftest`.
  The Verus composition assumes ordered publications and an authorized installed predecessor. It checks the presented coverage records and leaves their selection, persistence, authentication and asynchronous register dispatch open.
- `refactor(recovery): verify register staging and promotion across retries`.
  Unexecuted native scenarios include `cargo test --locked -p rtdb-reclaim-ledger boundary_retry_distinguishes_the_incumbent_a_staged_loser_and_a_newer_cut`
  and `cargo test --locked -p rtdb-reclaim-ledger a_matching_catalog_retry_cannot_replace_the_installed_object`.
  Unexecuted source guards include `python3.14 -B verification/rtdb/shell_gate.py registered-retained-roots` and `python3.14 -B verification/rtdb/shell_gate.py --selftest`.
  Verus checks the in-memory transitions and the reader after replay at an unchanged installation. Decoding, cloning, tagged writes, ambiguous provider outcomes and authentication of the checkpoint remain separate obligations.
- refactor(writer): retire applied records only after a checked installation.
  The native changed-extension, replay, reorder, short, empty, stale and policy
  cases in applied_group_checks_every_receipt_before_retiring_the_prefix and
  caller controls for window-pending, group-commit and multi-replay remain
  unexecuted. The proof takes the staged and head projections and full receipt
  equality as inputs. Durable replacement is checked. Deriving its successor
  catalog and erasure policy, conflict bookkeeping and updating remaining
  witness metadata need separate caller proofs. Native
  decide_group_and_apply_staged_group_fast_promotes_typed_adapter_writes
  and erasure-removal caller controls also remain unexecuted.
- `refactor(recovery): verify register validation with one key per entry`.
  Unexecuted native scenarios include `cargo test --locked -p rtdb-reclaim-ledger register_validation_keeps_every_pending_catalog_byte_and_the_physical_position`
  and `cargo test --locked -p rtdb-reclaim-ledger a_malformed_inventory_cannot_nominate_a_winner_or_supply_a_cas_predecessor`.
  Unexecuted shell checks include `python3.14 -B verification/rtdb/shell_gate.py registered-retained-roots` and `python3.14 -B verification/rtdb/shell_gate.py --selftest`.
  The Verus composition checks arbitrary decoded entries and both edits. The borrowed wire encoder, decoder and successful persistence remain external. The key byte count excludes tree overhead.
- refactor(fold): retain the observable applied basis on each read head.
  Native absence_at_the_recorded_cut_precedes_the_inherited_answer_and_survives_only_its_version,
  refreshing_statistics_preserves_staged_index_declarations and
  event_residency_preserves_the_cut_and_outlives_cache_eviction remain unexecuted.
  Caller controls for hosted-history-basis and funded-clock-range remain unexecuted.
  The proof covers input observations and basis transitions. It leaves journal
  selection, physical snapshot replacement and asynchronous fallback open.
- `fix(recovery): reject unbound checkpoint publications`.
  Unexecuted native scenarios include `cargo test --locked -p rtdb-fold-persisted unbound_checkpoints_leave_the_staged_root_unpublished`,
  `cargo test --locked -p rtdb-reclaim-ledger a_frozen_seal_requires_an_object_and_a_successor_position`,
  `cargo test --locked -p rtdb-reclaim-ledger register_validation_keeps_every_pending_catalog_byte_and_the_physical_position`
  and `cargo test --locked -p rtdb-erasure a_listed_root_the_register_does_not_publish_discharges_no_log_tail`.
  Unexecuted shell checks include `python3.14 -B verification/rtdb/shell_gate.py registered-retained-roots` and `python3.14 -B verification/rtdb/shell_gate.py --selftest`.
  Verus uses the pinned Logkeeper checkpoint with its unused feed key and writer node represented opaquely.
  Authenticating and reading the exact object, recovering its catalog, retaining its bytes and delivering the register edit still need caller proofs.
- fix(verification): attribute standard trait postconditions to the unique local implementation.
  The runner's unit self-test for missing and ambiguous Verus spans remains unexecuted.
  Native comparison mutations exercised the positive attribution path.
- refactor(tx): share the verified byte order between primary queries and retry slots.
  The native regression retry_slots_follow_namespace_then_the_complete_ledger_word remains unexecuted.
  The comparison contract supplies the order laws required by the standard library.
  It leaves the collection implementation and the writer's queue maintenance separate.
- `refactor(recovery): verify takeover and isolate the observable register state`.
  Unexecuted native scenarios include `cargo test --locked -p rtdb-reclaim-ledger only_installed_objects_distinguish_valid_registers_on_recovery`,
  `cargo test --locked -p rtdb-reclaim-ledger a_sealed_winner_excludes_the_hot_rival_before_and_after_replay`
  and `cargo test --locked -p rtdb-reclaim-ledger root_history::tests`.
  Unexecuted shell checks include `python3.14 -B verification/rtdb/shell_gate.py registered-retained-roots` and `python3.14 -B verification/rtdb/shell_gate.py --selftest`.
  The production Verus controls for `RootCheckpoint::open`, `RootHistory::resume_seal` and `RootRegister::resume_seals` replace source patterns inside these functions.
  The theorem observes arbitrary independent decoded inputs. Fetching, decoding, authenticating and selecting the two inputs remain separate obligations.
- refactor(writer): make the pending queue own its exact retry index.
  The native scenarios a_deciding_slot_outlives_generation_changes_until_adoption,
  the_prefix_endpoint_is_exact_across_gaps_and_mixed_retirements and
  failed_adoption_keeps_the_suffix_and_retry_identity_until_withdrawal remain unexecuted.
  Caller controls for funded-clock-range, group-commit, multi-replay, reservation-order,
  scoped-erase, window-pending, witnessed-assignment and xact-grouped remain unexecuted.
  The slot and order proofs use Verus standard collection contracts.
  The outer actor's operation selection, edits and receipt dispatch remain separate.
- fix(writer): withdraw on every failed acknowledgement installation.
  The native regression a_failed_control_after_a_witness_withdraws_only_the_writer
  and multi-replay caller controls remain unexecuted.
  The change to Publication::install and Writes::acknowledge_publication has source review only.
- `refactor(recovery): verify minimal checkpoint selection and narrowing`.
  Unexecuted native scenarios include `cargo test --locked -p rtdb-reclaim-ledger sparse_and_full_cuts_agree_across_late_coverage_and_replacement`
  and `cargo test --locked -p rtdb-reclaim-ledger a_wider_request_can_distinguish_equal_checkpoints`.
  Unexecuted shell checks include `python3.14 -B verification/rtdb/shell_gate.py registered-retained-roots` and `python3.14 -B verification/rtdb/shell_gate.py --selftest`.
  Direct Verus coverage replaces the old checkpoint selection patterns. The proof uses the pinned standard library specifications for ordered sets and their iterators.
  The caller still owes the selection of required segment boundaries, clock and physical cut. The size result counts ordered entries, excluding encoding costs.

- `fix(recovery): preserve writer holds in place on identical retries`.
  Unexecuted native scenarios include `cargo test --locked -p rtdb-reclaim-ledger repeated_writer_requests_store_one_pending_order_and_keep_the_write_tag`
  and `cargo test --locked -p rtdb-reclaim-ledger hot_replacement_reselects_the_boundary_winner_and_pending_files_after_a_tag_conflict`.
  Unexecuted shell checks include `python3.14 -B verification/rtdb/shell_gate.py registered-retained-roots` and `python3.14 -B verification/rtdb/shell_gate.py --selftest`.
  Verus checks the writer holds against a validated sequence of winners. The exact tagged persistence decision and the construction of that sequence remain external.
- `fix(writer): adopt anchored decisions as one checked prefix`.
  Unexecuted native scenarios include `a_late_adoption_error_keeps_the_entire_prefix_and_its_slots`,
  `failed_adoption_keeps_the_suffix_and_retry_identity_until_withdrawal`, the transaction
  staged-adoption and adapter tests, and `vopr_sync`. The `xact-grouped` caller controls
  also remain unexecuted. Verus checks the production serial loop against the supplied
  clone and fold contracts. Proving the native transaction fold, transaction state copy,
  actor projections and cache handling remains open.
- `refactor(index): check kept declarations without constructing section keys`.
  Unexecuted checks include `cargo test --locked -p rtdb-index kept_total`,
  `cargo test --locked -p rtdb-tx covered_totals_preserve_projection_and_validation_precedence`,
  `python3.14 -B verification/rtdb/shell_gate.py kept-total-erasure` and
  `python3.14 -B verification/rtdb/shell_gate.py --selftest`.
  Direct Verus checked the production name scans with standard string ordering and valid sets.
  The definition walk, resolution of sum names and types, generation selection and error routing remain open.
- `refactor(tx): adopt grouped writes directly from the checked frames`.
  Unexecuted native scenarios include `catalog_replacement_invalidates_an_empty_boundary_publication`
  and `a_substituted_batch_leaves_the_entire_prefix_and_frames_available_for_replay`.
  The `retained-trust-predecessor` and `multi-replay` shell checks and mutations remain unexecuted.
  Verus checks the typed promotion and signed-position predicates. The actor projections,
  caller-supplied write and metadata, witness handling and live-index installation remain open.

- `refactor(recovery): consume register winners once and prove writer restart`.
  Unexecuted native scenarios include `cargo test --locked -p rtdb-reclaim-ledger writer_merges_register_and_replay_and_consumes_each_request_once`
  and `cargo test --locked -p rtdb-reclaim-ledger sparse_and_full_cuts_agree_across_late_coverage_and_replacement`.
  Unexecuted shell checks include `python3.14 -B verification/rtdb/shell_gate.py registered-retained-roots` and `python3.14 -B verification/rtdb/shell_gate.py --selftest`.
  Verus now covers the winner choice, epoch transition, seal replay and repeated register edit directly.
  The proof starts with decoded inputs and counts explicit position entries. Serialization, tagged storage, demands from the live seat and the physical installation sequence still require refinement.

- refactor(writer): exercise the late version mismatch and substituted batch in
  `a_substituted_batch_leaves_the_entire_prefix_and_frames_available_for_replay`,
  the typed grouped promotion comparison and the `multi-replay` shell controls.
  These remain unexecuted. Verus checks pairing under the pending decision projection contract.
  The prepared append now supplies its entry directly. The writer future-size tests using that type remain unexecuted.

- `refactor(recovery): store only observable root constraints in the register`.
  Unexecuted native scenarios include `cargo test --locked -p rtdb-reclaim-ledger register_forgets_control_times_while_history_keeps_their_visibility`
  and `cargo test --locked -p rtdb-reclaim-ledger compact_register_refuses_impossible_positions_and_missing_evidence`.
  Unexecuted shell checks include `python3.14 -B verification/rtdb/shell_gate.py registered-retained-roots` and `python3.14 -B verification/rtdb/shell_gate.py --selftest`.
  Verus covers the typed entry representation, readback, structural validation and repeated writer request.
  Version 4 serialization, write identities and provider operations remain external.

- refactor(writer): ordinary Rust builds, the native group-commit tests and the
  `append-witness` caller shell remain unexecuted after the stamp and entry move.
  Verus checks the writer epoch and physical stamp in the prepared append,
  using RTDB's local physical-position carrier for the Logkeeper number.
- `feat(cell): admit only the RTDB builds a cell records to write`.
  Nothing was compiled. Written and unrun: `cargo test --locked -p rtdb-domain revision`,
  `cargo test --locked -p rtdb-adapter-api requirement`, `cargo test --locked -p rtdb-adapter-api client`,
  `cargo test --locked -p rtdb-cell-records store_admission`, `cargo test --locked -p rtdb-cell store_admission`,
  `cargo test --locked -p rtdb-log a_writer_that_pauses_after_its_check_is_refused_by_the_keepers`,
  `cargo test --locked -p rtdb-writer each_send_takes_the_bound_the_cell_allows_at_that_send`,
  `cargo test --locked -p rtdb-cli store_admission`, the operator RPC classification in `rtdb-adapter-server`, the IAM and disposal family tests,
  and `python3.14 -m unittest rust/release/test_build.py` for the capability list.
  Every append of a node now carries a keeper ceiling, so group commit, idle beacons, erase holds, restore and row-deadline appends need a rerun, and their latency was not measured.
  No test excludes a running node: the drain, the refusal to start and the loop that observes the record are source only.
  No clock wider than the default bounds was tried against the 20 second term.
  Shell rules that read `append.rs`, `seat.rs`, `segment_log.rs`, `restore.rs`, `agent.rs` or `process.rs` need a rerun.
  Two `group-commit` rules now name `member_ceiling`, and their mutants were not run.
  `tools/crate-graph/persisted-names.json` owes the `store-admission` family and its record.

- `feat(adapter): hold each Data call to the RTDB commits its caller accepts`.
  Written and unrun: `cargo test --locked -p rtdb-adapter-api requirement`,
  `cargo test --locked -p rtdb-adapter-server served_revision`,
  `cargo test --locked -p rtdb-adapter-server an_unmet_requirement_leaves_an_earlier_keyed_write_unsettled`,
  `cargo test --locked -p rtdb-adapter-server a_cell_call_keeps_ignoring_plain_data_features`
  and `python3.14 -m unittest rust/release/test_build.py` for the capability list.
  The shell rules that read `data/service.rs`, `data/service/publication.rs`, `cell/service.rs`, `protocol/status.rs`, `verbs.rs` or `capabilities.json` need a rerun, including `owner-feed-routed`, `suspension`, `staged-publication`, `speculative-submit-settlement` and `home-unit-prefix`.
  No test sends a keyed write through a pool that changes process between its attempts, and no build with `RTDB_REVISION` set has judged a set.

- refactor(writer): verify the binder the writer calls on settlement.
  `bind_settled` and the ghost-argument form of `acknowledged::bind` are unbuilt; the writer tests
  and `acknowledged` unit tests remain unexecuted. The `append-witness` rule
  "the sending seat admits the verified head before acknowledgement" now names `bind_settled` and
  `install_committed(state, observed)` (stale since `da7ebe1f22`). Its regex matches the source and
  rejects the `through` mutation under a direct `re.search`. The shell gate itself was not run.

- refactor(writer): decide writer succession guards in Verus.
  `recovery/cursor.rs` `lost` and `serves` and their calls in `recover_prefix` are unbuilt; the writer recovery tests remain unexecuted.
  The two `funded-clock-range` recovery rules now bind the calls; their regexes match the source and reject the five call-site mutants under a direct `re.search`, but the shell gate itself was not run.

- refactor(replay): decide the checkpoint opening in Verus.
  `checkpoint::opening` and its call in `Committed::open` are unbuilt; `cargo test --locked -p rtdb-tx --lib replay::checkpoint::tests` and the replay recovery cases remain unrun.
  The `native-decisions` and `multi-replay` rules that read the open now name `opening`; their regexes match the source and reject the two revised mutants under a direct `re.search`, but the shell gate itself was not run.

- refactor(writer): carry the publish order in verified stage tokens.
  `stages/publish_order.rs`, the `Discharged` returns of `cut_evidence` and the rewritten `publish_staged_with_evidence`
  and `acknowledge_publication` are unbuilt; `cargo test --locked -p rtdb-writer` (append, group-commit and recovery tests,
  including `a_failed_control_after_a_witness_withdraws_only_the_writer`, which now confirms its group through the tokens)
  remains unrun. The ordering clause of the `append-witness` rule "the sending seat admits the verified head before
  acknowledgement" is deleted; the new law "the publication stages take each input from the sending seat, the install and
  the due evidence" binds only the stage inputs. `native-decisions` now binds only the pre-apply ownership check, and
  `multi-replay` and `owner-seal-archive` were rebound. The touched shell test methods pass and a run of every shell
  manifest shows no new failure against the parent, but the full shell gate (with 505 failures already present on the
  parent) was not run.

- refactor(fold): refuse a captured head whose row cut is beyond the capture.
  `HeadState::captured_at` now advances the basis to the row cut before the checked capture; unbuilt, and the
  `rtdb-fold-persisted` head tests, the writer recovery tests and `basis_head::tests` remain unrun. Verus
  `segment_boundary` now also checks `persisted/basis_head.rs` (besides `own_cut`, which was not re-run) and
  `laws::succession` proves the boundary cut is always the successor's first record. The `hosted-history-basis` rule
  was rebound and its two mutants are rejected; the full shell gate was not run.

- verify(link): link the checkpoint opening to the Lean replay premise.
  No production change. `checkpoint_readback` link run: equivalences and axiom audit pass and all 15 controls are
  rejected at their theorem (3 new for `link_opening`); the link selftest passes. Only the modules the link imports were
  built; the full RTDB Lean default target was not rebuilt after `CheckpointReadback.opening` and `opening_image` landed.

- refactor(fold): keep a head's applied basis above its row cut as a type invariant.
  `HeadState.meta` is now a `HeadMeta` only `HeadState` forms (read through `Deref`), and its basis is the Verus-checked
  `AppliedBasis`, whose type invariant keeps the applied position at or above the metadata's row cut; the advance added to
  `captured_at` is deleted. The direct `head.meta =` writes in `tx` `replay.rs` (cold genesis, schema admission, one test)
  and `writer` `fork/import.rs` now go through `with_meta`, which also refreshes the snapshot's cold archives and erase
  history; `with_census` and `with_edited_census` rebase through `replacing_meta`. Unbuilt: the `HeadMeta` deref coercions
  at every reader (`(**head.meta)`, `&*head.meta` in `map_or`) and the `rtdb-fold-persisted`, `rtdb-tx` and
  `rtdb-writer` tests remain unchecked by rustc. Verus `segment_boundary` baseline and the 15 `succession_*` controls
  (4 new, 1 replaced) match; `own_cut` (which mounts `basis_head.rs`) baseline and its 42 controls ran. Five shell rules
  were rebound (`hosted-history-basis`, `captured-erasure`, `edep-birth-stamp`, `funded-clock-range`,
  `text-statistics-epoch`); the full manifest run shows no new failure against the parent and the touched shell test
  methods pass.

- fix(adapter-server): leave a keyed write unsettled until its receipt is compared.
  Nothing was compiled or run.
  `cargo test --locked -p rtdb-grpc`, `cargo test --locked -p rtdb-adapter-server`, `cargo test --locked -p rtdb-database`, `cargo test --locked -p rtdb-writer` and `cargo test --locked -p rtdb-host --test flight adapter`.
  `python3 verification/rtdb/shell_gate.py` for the rebound laws of `staged-publication`, `authz-client-admission-ingress`, `authz-erasure`, `generation-floor`, `speculative-submit-settlement`, `suspension` and `adapter-erase`, and the shell tests that carry their controls.
  Neither a cancelled call nor a closing attachment before the first poll of a keyed write has its own test.
  A peer of an earlier build can still answer a relayed Publish with a definite status raised before its receipt lookup.

- refactor(writer): decide the due packs on the authorized publication token.
  `Authorized::due` decides the due packs by the verified R79 rule (`cut_evidence/packs.rs` `packs_due`, formerly
  unverified in `cut_evidence.rs`) over the group's own end; `Due::kept` takes `RolledEvidence` and `FullEvidence`, which
  only the `cut_evidence` evidence calls construct and which name the writer epoch (and, for full packs, the end) they
  kept, so a swapped, foreign or short evidence value is refused. The `packs_due` and `kept` argument bindings of the
  `append-witness` stage law are deleted; `owner-seal-archive` keeps only the provenance of `before` and `segment_base`.
  Unbuilt: `cut_evidence.rs`, `packs.rs`, `stages.rs`, `publish_order.rs`, `append.rs` (including the
  `a_failed_control_after_a_witness_withdraws_only_the_writer` test, which now confirms through `due(through, 0)`), and
  the `rtdb-writer` append and group-commit tests remain unrun. Verus `retained_watch_ack` baseline and the 18
  `publish_*`/`packs_*` controls match (10 new, 2 rewritten); the full suite was not re-run before landing. Touched shell
  test methods pass and the full manifest run shows no new failure.

- refactor(writer): carry writer succession through verified recovery tokens.
  `recovery/cursor.rs` `kept` returns the `Kept` head (or the lost end) and `Kept::serving` the `Serving` token;
  `recover_prefix` replays through `Kept::head` and installs `acknowledged` and the resume cursor from `Serving::head`.
  Unbuilt: `cursor.rs` and `recovery.rs`, and the writer recovery tests remain unrun. Verus `segment_boundary` baseline
  and all `succession_*` controls match (4 new, 2 contract controls now also fail at the tokens); the `fold` and
  `system_time` baselines, which mount `cursor.rs`, verify. Five shell rules were rebound (`funded-clock-range` x4,
  `append-witness`, `registered-retained-roots`, `restore-chain`); the full manifest run shows no new failure and the
  touched shell test methods pass. Type invariants on the tokens were tried and deleted: the constructors' contracts
  already give every bound the law uses.

- fix(writer): keep an unpublished restore's record until the head holds its evidence.
  `receipt_seals::keep_restore_opening`, `WriterCore::last_restore_debt`, `require_settled_restore` and their calls in
  `drop_prepared_segments` and `park_cold_with` are unbuilt, as is `settle_last_restore` before them;
  `cargo test --locked -p rtdb-writer -p rtdb-reclaim-ledger -p rtdb-log` remains unrun, and the tests added since for an unpublished
  restore, rival seals and a replaced writer are unrun. Verus `restore_spans` verified 203 functions and rejected its 97 controls before
  the rebase onto the `Kept` and `Serving` recovery tokens; `reclaim::resume` now goes through them and that version, with
  its `resume_unsettled` control, has not been checked. The `receipt_lifetime` controls were not run. The
  `restore-chain` laws match the source and reject their new mutants under a direct `re.search`; the shell gate was not run.

- refactor(writer): serve a successor only at the prefix replayed to its kept head.
  `Kept::serving` takes the replayed prefix's head and forms `Serving` only when it equals the kept head;
  Verus `laws::retry_after_succession` shows a retry after a lost acknowledgement reads the original transaction.
  Owes: cargo check/test -p rtdb-writer; Verus segment_boundary (baseline + succession_*); shell funded-clock-range and group-commit tests.

- refactor(writer): decide writer succession by guards linked to the Lean recovery model.
  `cursor::admits` replaces `cursor::lost` inside `kept`; link area `writer_recovery` proves `admits` and `serves` equal to
  `Schedule.recoveryAdmits` and `SeatRecovery.Recovery.prefixAdmits`; the lost-head withdrawal text rule is deleted.
  Owes: cargo check -p rtdb-writer; Verus segment_boundary (succession_*); link run --area writer_recovery; shell funded-clock-range tests.

- fix(verify): name the Logkeeper owners the pinned source laws moved to.
  The 28 stale patterns under `verification/rtdb/dependencies/` and the mutation controls in `shell_tests/logkeeper.py` that quoted the same text now
  name source at Logkeeper b22b3c76. This was found by text search alone: neither
  `verification/rtdb/shell_gate.py --logkeeper-root <checkout>` nor its `--selftest` was run, and no mutant was applied.

- fix(typed): settle a bound with the change its crossings were judged on.
  Nothing was compiled, tested or proved. Run `cargo test --locked -p rtdb-typed judge::bounds`, `cargo test --locked -p rtdb-tx --lib adapter::tests::bounds`, `cargo test --locked -p rtdb-typed-memory` and `cargo check --locked --workspace --all-targets` for the removed `Predecessor::bound_owner`.
  Run Verus `adapter_submit_judge` with its controls, including the new `debit_settles_first_group`, for `Prefix::total`, `Histories::settled` and `settled_change`.
  Run the `bound-attribution` and `bound-judge` shell rules and their mutation tests in `shell_tests/transaction.py`; five laws were re-pointed, two of them renamed.
  A passing test does not show that a ledger opened over existing rows, or one whose rows change with valid time, equals the stored quantity.

- refactor(writer): keep the succession guards private to the recovery tokens.
  `cursor::admits` and `cursor::serves` are private; `laws::succession` reasons from `kept` and `Kept::serving` alone (new control `succession_serving_contract_without_floor`).
  Owes: cargo check -p rtdb-writer; Verus segment_boundary (succession_*), restore_spans, fold and system_time baselines.

- fix(tx): refund a bound for the rows a family erase resolution ends.
  Nothing was compiled or run. Run the `rtdb-tx` library tests `a_family_erase_resolution_refunds_the_bound_of_each_row_it_ends_once` and `an_erase_no_submit_makes_settles_as_an_erase_by_unit_does`, the rest of `adapter::tests::bounds`, and the `rtdb-writer` family erase tests.
  Run the `expiry-folded-total` shell rule and its mutation test; the resolution law now binds the whole cut.
  A passing test does not cover a row inherited from the issuer's history: its mask hides the row and the member's bound stays charged for it.
  Replay checks a resolution's request and its one `FamilyErase` effect, and does not recompute the ledger rows it carries.

- refactor(reclaim): store root register winners and holds in one order.
  `winners::retain` is one ordered merge, `RootRegister::hold` inserts at the one place of a root and `valid_entries` compares neighbours.
  Unbuilt and unverified: `cargo test --locked -p rtdb-reclaim-ledger collection::tests`, the Verus `segment_collection` baseline and its controls.
  16 controls were rewritten and 8 deleted with the machinery they mutated; the categories they expect are read from source, not observed.

- refactor(read): charge a contributor page the exact bytes of its encoded rows.
  Nothing was executed. `count_contributors/{frame,row}.rs`, `cursor::whole`, `Page::charge` and the `CountContributorPage.frames` wire form are unbuilt.
  Owes: `cargo test --locked -p rtdb-typed --lib count_contributors::`, `cargo test --locked -p rtdb-adapter-api --lib count_contributor`,
  `cargo test --locked -p rtdb-adapter-api --lib remaining_answer_payloads`, and the held count cases of `rtdb-typed-memory`, `rtdb-adapter-server` and `rtdb-conformance`;
  Verus `contributor_page` (baseline, `same_charge`, `prefix_charge`, `one_byte_short` and the controls `frame_*` and `whole_accepts_prefix`);
  shell `test_held_count_contributor_admission_and_page_boundaries`, whose row cap and byte cap mutants named code that no longer existed and now target the live calls.

- fix(writer): settle a restore's row deadlines with its record and finish the rest on start and recovery.
  `RestoredDeadlines`, `Append::rewind`, `finish_restore`, `end_unreadable_answers`, `restored_deadlines`,
  `report_restored_deadlines`, `owes_birth_copy` and `ensure_durable_birth` are unbuilt, as are the new tests in
  `pipeline/tests/seated.rs` and `pipeline/tests/adapter.rs` and the ported `rtdb-row-deadlines` tests;
  `cargo test --locked -p rtdb-writer -p rtdb-row-deadlines -p rtdb-log -p rtdb-reclaim-ledger -p rtdb-adapter-server`
  remains unrun. Verus `retained_watch_ack` has a new opaque `RestoredDeadlines` stub and was not checked. The changed
  laws in `shells/{inherited-restore,keyed-changes,reaction-debt,restore-chain,row-deadline-head,staged-publication}.json`
  and their mutants were not run. No test covers a created birth whose first writer stops before publishing it, nor a
  crash between a floor raise and the end of its held answers.

- feat(fold): refuse a log or checkpoint another fold encoder wrote.
  Root format 20 and the decode refusal `rtdb/fold-encoder` are unbuilt. `RootPublish.codec` left the Rust struct in the literals of seven crates.
  Owes: `cargo test --locked -p rtdb-fold-persisted --lib durable_roots::`, `cargo test --locked -p rtdb-fold-persisted --lib sections::catalog::`,
  `cargo test --locked -p rtdb-tx --lib replay::`, `cargo test --locked -p rtdb-tx --test boundary_republish`, and a build of every crate that names `RootPublish`;
  shell pin "the root publication records the aggregate and compaction rechecks the local horizon".
  The tests decode foreign bases. None opens a whole foreign log, and none can show that a fold change advances the constant.

- test(deploy): a node reads its cell's keeper build admission and never writes it.
  Not run: `cargo test --locked -p rtdb-deploy --lib iam`.

- refactor(writer): answer a status inquiry from the durable summary, the principal and the query alone.
  Owes: cargo check/test -p rtdb-writer (current_tx_status via `inquiry::answer`, SpeculativeHead::tx_status deleted); Verus segment_boundary baseline + `recovered_inquiry_*` controls; Lean `RTDB.Recovery.CheckpointReadback` (`recovered_answers`, `epoch_answer_differs`); shell window-pending + writer.py mutants.

- refactor(reclaim): take the writer epoch and register inputs from one opening.
  `rtdb_log::AppendAuthority` cannot be built from a number outside `rtdb-log`; `WriterRoots` carries the history, newest root, upload and required positions together.
  Unbuilt and untested: `cargo check --locked --workspace --all-targets`, `cargo test --locked -p rtdb-reclaim-ledger collection::tests`, `cargo test --locked -p rtdb-fold-persisted durable_roots`, `cargo test --locked -p rtdb-writer pipeline::tests::seated`, and the cold restore tests of `rtdb-writer`.
  The edited shell rules (`registered-retained-roots`, `seat-roll`, `inherited-restore`, `frame-extension`, `hold-private-rewind`) and their mutants in `shell_tests/{history,storage}.py` were matched as text only.
  A new refusal needs a run: an upload past the applied prefix answers `rtdb/root-registry`.

- refactor(writer): build the successor's pipeline from the serving token.
  Owes: cargo check/test -p rtdb-writer (WriteView::pipeline_from, successor_pipeline, recovery tests); Verus segment_boundary, restore_spans, fold, system_time baselines (cursor.rs gains `Serving::captures`); shell funded-clock-range + append-witness and the writer.py mutants (rule "recovery builds the pipeline from the committed prefix before serving" deleted).

- feat(log): hold a process without a member certificate to its own served log.
  Superseded by "feat(log): keep a follower's served claims on a node of its pool" below: such a process now writes nothing.
  `MemberCertificate` and `KeeperWrites` stay unbuilt.

- fix(writer): admit every trim through one checkpoint decision and answer unknown after a durable write.
  `TrimBasis`, `WriteView::trim_basis` and its uses in `flush.rs` and `cut_evidence.rs`, the keyed lookup error rule and the
  erase acknowledgement block in `decisions.rs` are unbuilt. `cargo test --locked -p rtdb-writer` remains unrun, including
  `a_keyed_retry_answers_from_the_checkpoint_after_its_record_is_dropped_and_its_writer_replaced`.
  The changed laws in `shells/{captured-erasure,frame-commitment,group-commit,retained-trust-predecessor,reverse-birth,shard-disposal,suspension,window-pending}.json`
  match the source by regular expression; the shell gate and its mutants were not run.

- refactor(writer): keep a serving pipeline's durable state moving forward.
  Owes: cargo check/test -p rtdb-writer (Publication::install post-check, follow_successors check, SpeculativeHead::durable_position); Verus segment_boundary baseline + `succession_durable_moves_back`, `succession_captures_any_prefix`, `succession_serving_contract_without_catch_up` (control `succession_retry_reads_below_prefix` retired: its premise is now proved); shell multi-replay + writer.py installation mutants.
- refactor(reclaim): delete the root hold and file scan of the retired first split.
  `RootRegister` loses its scan field and moves to format 7. Nothing was built, tested or proved.
  Owes: `cargo test --locked -p rtdb-reclaim-ledger collection::`, `cargo test --locked -p rtdb-erasure passes::collection::`, `cargo check --locked -p rtdb-maintenance --all-targets`,
  the Verus area `segment_collection` with its controls (the codec's last field is now the pending list, so `take_fields` owns the trailing-byte refusal), and
  `python3.14 -B verification/rtdb/shell_gate.py lost-roots registered-retained-roots held-copy-subject-erase`.
  `verification/rtdb/census.tsv` still lists `maintenance/src/unit_backfill.rs` until the census is next generated.

- verify(lean): a Logkeeper-backed deployment backend that proves Bijection's journal clauses.
  Owes: Lean `RTDB.Log.Logkeeper` (`journal_init_empty`, `journal_getElem?_some`, `journal_slot`; `List.getElem?_ofFn` form unchecked) and `RTDB.System.Compose.LogkeeperJournal` (`reachable`, `emptyAtStart`, `frameAtPosition`, `readBackAtPosition`); RTDB default Lean target (new import in `RTDB.System.Compose`); `check_inventory.py`.

- refactor(reclaim): let every segment drop, a resumed one included, take only a decided trim basis.
  `reclaim-ledger/src/collection/trim.rs`, `drop_journalled_segment`, `settle_segment_drops` and their writer callers are unbuilt.
  Owes `cargo test --locked -p rtdb-reclaim-ledger -p rtdb-fold-persisted -p rtdb-writer`, including
  `a_journalled_drop_resumes_under_the_root_registered_since` and `a_resumed_segment_drop_asks_the_keepers_to_drop_the_bytes_under_its_basis`,
  and the shell gate with the rebound `restorable-floor`, `shard-disposal`, `suspension`, `frame-commitment`, `reverse-birth` and
  `retained-trust-predecessor` laws and mutants.

- docs(verify): refine the trim decision of a segment drop to the replacement's retirement.
  `RTDB.System.Multi.RegisteredDrop` has not been elaborated. Owes: its Lean build and the inventory and trace checks over its rows.

- fix(writer): settle a birth, a fork edge and re-signed evidence that a stopped writer left behind.
  `birth_segment`, `can_hold_birth`, `Archive::keep`, `seal_pack::same_batches` and `RecordedRestore::witnesses_record_of` are unbuilt.
  Owes `cargo test --locked -p rtdb-log -p rtdb-reclaim-ledger -p rtdb-writer`, including
  `a_replacement_publishes_the_birth_its_creator_only_appended`, `a_birth_on_the_segment_after_an_empty_first_one_is_kept_before_its_records_go`,
  `an_interrupted_parked_restore_resumes_after_its_receipt_or_its_evidence_is_kept`,
  `evidence_of_a_batch_signed_again_resolves_to_the_evidence_kept_first` and `a_new_writer_ends_the_held_answers_of_a_raise_its_predecessor_did_not_finish`,
  and the shell gate with the `reverse-birth`, `restore-chain` and `inherited-restore` laws and mutants.

- refactor(tx): the receipt row holds its write admission, so admission disclosure answers from the durable summary.
  Owes: cargo check/test -p rtdb-fold-core -p rtdb-tx -p rtdb-writer (ReceiptRow.admission column, receipt_at tuple, check_write_admission equality, disclose_admission deleted); Lean `RTDB.Recovery.CheckpointReadback` (`retained_log_disclosure_differs`); shell gate seal-evidence authz-ordered-admission anchored-receipts + transaction.py mutants.

- verify(lean): LogkeeperJournal.frameAtPosition holds with no addressing premise (the journal names each record at its keeper position).
  Owes: Lean `RTDB.System.Compose.LogkeeperJournal` (`addressAt_pos`, `addressed`, `emptyAtStart`, `frameAtPosition`, `readBackAtPosition`; `List.getElem?_mapIdx` / `List.length_mapIdx` / `List.mapIdx_nil` forms unchecked) and Bijection's RTDBSubstrate instantiation (the premise argument is gone).

- verify(lean): the Logkeeper-backed backend authenticates the keeper coordinates of claim and head replies.
  Owes: Lean `RTDB.System.Compose.LogkeeperJournal` (`ClaimHeld`, `HeadSampled`, `journalOf` match, `claimHeld`, `headSampled`) and the Bijection instantiations that build `others` (claim/head observations now also need the keeper facts).
- refactor(log): take every row from Logkeeper's `AcceptedPage`; the pin was f57f7a708 and is now daaf3721 (entry below).
  The pin moved in `Cargo.toml`, `Cargo.lock`, `bench/Cargo.lock`, the RTDB Lean lakefile and manifest, the keeper fleet `UPSTREAM` and
  `tools/crate-graph/logkeeper-persisted.json`; none was resolved by cargo or lake, and nothing here was compiled.
  Owes `cargo check --workspace --all-targets --locked`, `cargo test --locked -p rtdb-log -p rtdb-writer -p rtdb-pool-feed -p rtdb-host`,
  `a_writer_key_under_another_pools_certificate_is_refused_not_in_scope`, which now trims with evidence,
  Verus `fold` with the rewritten `packet::page`, `packet_point`, `packet_progress`, `packet_trace` and their five changed controls,
  the shell gate with `--logkeeper-root`, whose rules and mutants for replay, puncture, live points, restore, the watch and fourteen
  Logkeeper sites were matched by text search only, and the RTDB Lean build at the new pin.
  A deployment needs keepers at this pin with empty media (log format 30, store version 18, wire format 0xD2) that have provisioned `hint/<cell>/_admission`.

- fix(fold): fold encoder 2 names the receipt row's admission column, and a keyed retry is compared by its whole reply.
  Unbuilt and unrun. Stored logs and roots of encoder 1 are refused with `rtdb/fold-encoder`.
  Owes `cargo test --locked -p rtdb-fold-persisted -p rtdb-writer`, including
  `a_keyed_retry_answers_from_the_checkpoint_after_its_record_is_dropped_and_its_writer_replaced`,
  `an_exact_retry_returns_the_whole_reply_after_its_segment_is_dropped_and_its_writer_replaced` and
  `an_exact_retry_and_tx_status_disclose_the_admission_committed_at_the_receipts_position`, and any frozen bytes that hold a `RootPublish` codec or a receipt row.

- test(log): cover a keeper build removal and an unread admission through the keeper directory.
  Owes `cargo test --locked -p rtdb-log --lib keeper::tier`: two new cases, and the wake cost, which now counts the seal's one admission read.
  Their calls and expected refusals were read against Logkeeper 52c2eeee; nothing was compiled or run.

  The deployed follower role (`deploy/src/iam.rs`) grants no write under `head/` or `head-annex/`, so on AWS a follower cannot open its served log; no test shows it.

- feat(typed): bound a Period table at every valid instant.
  Nothing was compiled, tested, model checked or proved. `tx/proto/outcome.proto` gains `Lineage.Evolves.bounds`, whose Rust types `tx/build.rs` generates.
  Run `cargo check --locked --workspace --all-targets`, `cargo test --locked -p rtdb-typed --lib bound::`, `cargo test --locked -p rtdb-typed --lib model::`,
  `cargo test --locked -p rtdb-tx --lib adapter::`, `cargo test --locked -p rtdb-tx --lib transact::`, `cargo test --locked -p rtdb-fold-persisted --lib persisted::read_set`,
  `cargo test --locked -p rtdb-typed-memory` and `cargo test --locked -p rtdb-writer --lib pipeline::tests::adapter`.
  Run Verus `adapter_submit_judge` with its controls, including the new `timeline_at_the_limit` and `timeline_join_without_offset`, for `bound/timeline/span.rs`, `timeline_is_stored`, `one_timeline` and `timeline_refusal`.
  Run the `bound-judge`, `bound-attribution` and `total-bound` shell rules and their mutation tests in `shell_tests/transaction.py`. Their patterns match the source by inspection; no mutant was applied.
  Stored databases that declare a bound must be reset: ledger identities grow from 32 to 48 bytes and a stored definition without `bounds` cannot be charged.
  A passing test does not show that the resolver reads every visible slice of a bounded row, that a family erase settles a `Period` table (no test drives `resolution_ops` over one), or the read rounds of a deep timeline.
  The ledger rows of ended generations are not reclaimed.

- fix(cell): a Drop ends a Hot head directly when no Hot install fits and its writer cannot park.
  Unbuilt and unrun. A new Terminal control body, `HotDrop`, that an older node cannot decode.
  Owes `cargo test --locked -p rtdb-cell`, including `a_drop_ends_a_hot_head_directly_once_only_its_terminal_reserve_is_left`,
  `a_drop_ends_a_hot_head_that_no_node_can_seat_or_park` and the two `held_drop_reopens_*` tests, and the shell gate with
  `terminal-successor`, `standing`, `drop-deadline` and `seal-evidence`.

- fix(cell): a Drop ends another node's Hot head only once its writer is proved gone.
  Unbuilt and unrun.
  Owes `cargo test --locked -p rtdb-cell`, including `a_drop_ends_a_hot_head_that_no_node_can_seat_or_park` and
  `a_drop_elsewhere_leaves_an_idle_writer_its_park_at_the_last_versions`, a build of the `rtdb-adapter-server` and
  `rtdb-host` test fixtures, and the shell gate with `terminal-successor` and `tenure-fences`.

- fix(cell): a last Park repeats its seal with the root it cut before it releases the writer.
  Unbuilt and unrun.
  Owes `cargo test --locked -p rtdb-cell`, including `a_drop_at_the_last_versions_keeps_the_root_its_park_cut_across_refused_seals`,
  and the shell gate with `terminal-successor`, `suspension`, `shard-due-route` and `seal-evidence`.
  An outage longer than the bounded attempts still ends the head without a root, and no test covers that end.

- fix(cell): a Drop ends a quarantined database whose incident records no held batch.
  Unbuilt and unrun. `HotDrop` gains `sent`, a hard cutover.
  Owes `cargo test --locked -p rtdb-cell`, including `a_drop_without_a_held_batch_ends_at_the_fenced_tail_and_binds_its_incident`,
  `a_drop_without_a_held_batch_ends_an_empty_disputed_segment`, `another_node_finishes_a_disputed_drop_that_stopped_after_its_fence`,
  `two_concurrent_disputed_drops_commit_one_end`, `a_disputed_drop_refuses_a_live_writer_and_any_other_incident_version_or_epoch`,
  `a_disputed_drop_waits_until_one_batch_has_a_fenced_quorum`, `a_disputed_drop_ends_at_the_quorum_batch_even_when_the_writer_did_not_send_it`,
  `no_seal_clears_an_incident_that_records_no_held_batch`, `a_quarantined_drop_leaves_the_instance_its_database_issued_to_its_disposal`
  and the existing `held_drop_reopens_*` tests, whose fixture changed.
  Owes the shell gate with `terminal-successor`, `standing`, `drop-deadline` and `seal-evidence`.
  No test covers disposal of an empty disputed segment, or keepers that hold different chains at one position.

- verify(lean): the Logkeeper-backed backend consumes one exact request per served step and serves above RTDB's checkpoint floor.
  Owes: Lean `RTDB.System.Compose.LogkeeperJournal` (Serves/Moves case patterns, `journal_step` omega over `min`, `reachable`/`floor_mono` through `Next.log_project`, `headFresh` via `t2i_fresh_read_covers_acks`) and `RTDB.Log.Logkeeper.journal_eq_view`; Bijection's port onto the new `Service` state and `Act` labels.

- verify(lean): a recovery tail reply over the keeper journal refines a recovered-image page.
  Owes: Lean `RTDB.System.Multi.TailPage` (`tail_record` index arithmetic and prefix lift, `replyPage` via `VerifiedPage.ofHistory`, `Page.ofReply`, `Run.ofReply`) and the RTDB default target (new import in `RTDB.System.Multi`).

- fix(verify): window-pending accepts the receipt that already holds its admission.
  The shell gate was not run. Owes the shell gate with `window-pending`.
- feat(log): keep a follower's served claims on a node of its pool.
  Unbuilt and unrun: `log/src/served.rs` (`ClaimKeeper`, `ServedStanding`, `PoolLog::keep_for_reader`), `log/src/keeper/read_only.rs`,
  the lapse in `database/src/replica.rs`, `cell/src/peer/served_claims.rs` with the requests `OpenServedClaims` and `KeepServedClaim`,
  `Membership::admits_reader`, and the start of the follower and the stateless analytical reader.
  Owes `cargo test --locked -p rtdb-log --lib keeper::tier::`, `cargo test --locked -p rtdb-database --lib replica::`,
  `cargo test --locked -p rtdb-cell --lib peer::`, `cargo test --locked -p rtdb-host --lib`, and `cargo test --locked -p rtdb-host --test sim --test cell`.
  No test covers `keep_for_reader`, a lost reply, a refusal by every node, or a follower that finds no node.
  No proof relates the lease to the claim: the claim is durable before the answer, so the lease bounds only how long one answer is used.

- fix(writer): an Exact retry whose cut an explicit floor raise passed is refused `CutRetired` at once, never by what the archive still holds.
  Owes `cargo test --locked -p rtdb-fold-persisted -p rtdb-writer -p rtdb-adapter-server`, including
  `an_exact_retry_below_a_raised_floor_keeps_its_evidence_until_its_horizon` and
  `a_write_whose_receipt_outlived_its_cut_names_that_cut`, and regeneration of the committed descriptor of `rust/proto/data` (comments only).
- refactor(cell): refuse a quarantine held seal that ends before the withdrawn writer's sent batch, and state RTDB's side of Logkeeper's successor-cut contract.
  `Seats::quarantined` now decodes `evidence.sent` and refuses (QUARANTINE_OUTSIDE_BOUND) unless `reaches_acknowledged(held.last, sent.previous_last)`; unbuilt. Owes `cargo test --locked -p rtdb-cell` (a quarantine fixture with a valid sent seal), Lean `RTDB.System.SuccessorCut` against Logkeeper 2edb7c2, and a Verus carving of `reaches_acknowledged` with a link to `reachesAcknowledged`.

- refactor(writer): only a child's own disposal removes its last tombstone.
  Owes `cargo test --locked -p rtdb-writer -p rtdb-erasure`, including `a_child_disposal_can_resume_after_removing_its_lineage_and_birth`.

- proof(writer): state the succession tokens and the receipt check in Lean.
  `System/Multi/SuccessionTokens.lean`, `SeatRecovery.prefix_iff` and the `kept_token` and `serving_token` link theorems were not elaborated.
  Owes the Lean build of `RTDB.System.Multi.SuccessionTokens` and `link/run.py --area writer_recovery`.

  A passing test does not show that the resolver reads every visible slice of a bounded row, or the read rounds of a deep timeline.

- feat(writer): reclaim ended bound generations in pages.
  Nothing was compiled, tested or proved. `tx/proto/outcome.proto` gains `Mutation.ReclaimBounds`, whose Rust types `tx/build.rs` generates.
  `tools/crate-graph/persisted-names.json` holds the new error code by hand. Its proto names, this commit's and those of `Lineage.Evolves.bounds`, need the persisted-names generator.
  Run `cargo check --locked --workspace --all-targets`, `cargo test --locked -p rtdb-tx --lib adapter::tests::bounds`, `cargo test --locked -p rtdb-tx --lib transact::tests`
  and `cargo test --locked -p rtdb-writer --lib pipeline::tests::adapter`.
  Build `RTDB.Core.Timeline` with `lake build RTDB` and audit its axioms.
  Run the `bound-judge`, `generation-floor` and `host-maintenance-authority` shell rules and their mutation tests.
  A passing test does not show how long an ended generation waits on a busy writer, nor reclamation in an embedded database, which has none.

- verify(lean): state the reader floor and the trim basis as `Logkeeper.Licence`.
  Unbuilt.
  Owes: Lean `RTDB.Reclaim.ReleaseBeforeDeletion` (`Closed.licence`, `sent`, `late_session_loses`), `RTDB.System.Multi.RegisteredDrop` (`reachingStable`, `Trim.licence`, `unregisteredLoses`) and `check_inventory.py`.
  The register's side is stated by the next entry.

- fix(reclaim-ledger): refuse a root register edit that lowers the newest covered cut.
  Nothing was compiled, tested or proved. `tools/crate-graph/persisted-names.json` holds the new error code by hand.
  Owes `cargo test --locked -p rtdb-reclaim-ledger -p rtdb-fold-persisted -p rtdb-erasure -p rtdb-writer -p rtdb-maintenance`, whose fixtures now delete a register before lowering it,
  the Verus area `segment_collection` (`RootRegister::{keeps_newest,park,for_writer}`, `winners::{crowned,retained}`) with its controls `newest_oldest` and `newest_equal`,
  the Lean module `RTDB.System.Multi.RegisteredDrop` (`newest`, `reachingStable`, `ownEntryEnds`), the `registered-retained-roots` shell gate with its control, and `check_inventory.py`.
  Open: the async callers are outside Verus, so `winners::carried` and the park's bound are argued by reading and enforced by the refusal.

- fix(writer): refuse a park below the newest covered root before its fence.
  Nothing was compiled, tested or proved.
  Owes `cargo test --locked -p rtdb-reclaim-ledger -p rtdb-writer`, the Verus area `segment_collection` (`RootRegister::admits_park`) with its control `park_admits_any`,
  and the `restore-chain`, `scoped-delivery`, `seal-evidence`, `seat-roll` and `terminal-successor` shell gates, which read `writer/src/pipeline/park.rs`.
  A restore has the same check since the next entry.

- feat(erase-ledger): a ledger with entries and no masking mark is refused.
  Nothing was compiled, tested or run through a gate.
  Owes `cargo test --locked -p rtdb-erase-ledger -p rtdb-erasure -p rtdb-writer`, including `a_ledger_with_entries_and_no_mark_is_refused_and_every_first_entry_has_one`,
  and the `captured-erasure` gate with its mutant.

- feat(log): the calls that destroy log records take the trim decision, and a park admission belongs to one writer.
  Nothing was compiled, tested, proved, elaborated or run through a gate.
  Owes `cargo test --locked -p rtdb-log -p rtdb-reclaim-ledger -p rtdb-fold-persisted -p rtdb-writer -p rtdb-cell -p rtdb-cell-records -p rtdb-host`, including
  `a_park_admitted_for_another_writer_is_refused_before_its_seal` and
  `a_declared_loss_names_a_successor_at_the_newest_durable_root_and_reports_the_writes_above_it_lost`,
  the Verus area `segment_collection` (`TrimCut::{held,covers,limit}`, `RootRegister::admit_park`, `ParkAdmission::{belongs_to,names}` `basis::never_released`, and the harnesses `admitted_park`, `still_put_first`, `replayed_object`, `brought_object`) with its controls `admission_moves` and `admission_of_any_writer`,
  the gates `registered-retained-roots`, `restorable-floor`, `shard-disposal`, `frame-commitment` and `record-extension` with their mutants, the Lean module `RTDB.System.Multi.RegisteredDrop` (`uprightStable`, `Past.root`, `Trim.root`), and `check_inventory.py`.
  `DatabaseLog::confirm_trim`, the checks in the three destroying calls and the pool hold are plain Rust, outside Verus.

- feat(reclaim-ledger): one verified function edits the root register and one makes a trim basis.
  Nothing was compiled, tested, proved, elaborated or run through a gate.
  Owes `cargo test --locked -p rtdb-reclaim-ledger -p rtdb-fold-persisted -p rtdb-erasure -p rtdb-writer -p rtdb-cell -p rtdb-maintenance`, including
  `a_sealed_head_registers_after_its_object_and_only_at_its_admitted_cut`, `a_trim_basis_outlives_the_entry_it_was_decided_on` and
  `a_restore_below_the_newest_covered_root_is_refused_with_the_parked_head_in_place`,
  the Verus area `segment_collection` (`RootRegister::{edited,admit_park,select,newest_cut,keeps_newest,selects_seal}`, `basis::*`, `boundary::{newest_decides,extended,kept_by_cuts}`, `winners::sourced` and the harnesses `trim_then_edit`, `carried_takeover`, `admitted_park`) with its controls `newest_*`, `edit_*`, `admission_moves`, `select_*`, `basis_ignores_opened`, `covers_*` and `limit_past_end`,
  the link area `register_edit` with its two controls, the Lean module `RTDB.System.Multi.RegisteredDrop` (`shelvedStable`, `shelved`, `reachingStable`, `Trim.licence`, `ownEntryEnds`, `unstoredLoses`),
  the shell gates `registered-retained-roots`, `restorable-floor`, `frame-commitment`, `edep-restore-head-stamp`, `frame-extension`, `hold-private-rewind`, `inherited-restore`, `seal-evidence`, `seat-roll` and `terminal-successor`, and `check_inventory.py`.
  A takeover whose replay lacks a logged entry (`winners::carried`) is refused. `replayed_takeover` in the entry below derives the fact from the replay token.
  That a logged entry's object was stored before its publication rests on `Stored` and `PublishableNow` at the append, and no proof joins them to `RootEdit::brings`.
  `ParkedObject` and the two joins in `CollectionRecords::{park_checkpoint,trim_basis}` are plain Rust, outside Verus.

- fix(fold-persisted): keep a batch time live until the batch-time table holds it.
  Nothing was compiled or tested.
  Owes `cargo test --locked -p rtdb-fold-persisted -p rtdb-tx -p rtdb-writer -p rtdb-database -p rtdb-query`. Fixtures that publish a table without its batch times now keep those times live.
  Owes the `native-decisions` and `shard-flush-erasure` shell gates and `lake build RTDB` for the comment in `GroupCut`.
  Open: no writer test replays a group without its batch-time row, and `GroupCut` does not model it.

- verify(lean): make the root register an instance of `Logkeeper.Seat`.
  Unbuilt.
  Owes: Lean `RTDB.System.Multi.RegisterWinner` (`register`, `fence`, `refused_unchanged`, `successor_fences`, `winner_source`) and `check_inventory.py`.
  No root file imports the module yet.

- fix(log): delete a segment key only with one evidence value read from the public head register (serves the `rtdb` assumption).
  `HistoryGivenUp` with a checked `End`, or `PreBarrierAuthorization` with a fully checked chain, makes the private `DeadSegmentKey` that the only deletion takes; a restore's private view is refused.
  Owes `cargo test --locked -p rtdb-log -p rtdb-reclaim-ledger -p rtdb-cell -p rtdb-erasure -p rtdb-writer` and the `restorable-floor` and `lost-roots` shell gates with their controls. Nothing was built or run.
- refactor(writer, cell): the withdrawn writer reports its held seal only within its acknowledged bound; carve the quarantine bound into Verus and link it.
  Owes `cargo test --locked -p rtdb-writer -p rtdb-cell`, Verus `quarantine_bound` (baseline + 7 controls), link `--area quarantine_bound` (3 controls), Lean `RTDB.System.SuccessorCut`.

- fix(log): pin Logkeeper daaf372177e79a7946dad690ebf81ac7c3b2e928 for Rust, and hold the head lease in Logkeeper's own types.
  Lean stays at 2edb7c2, which contains it. No Logkeeper manifest changed between f57f7a708 and daaf3721,
  so `Cargo.lock` and `bench/Cargo.lock` were edited by hand to the revision only; `cargo metadata --locked` and lake resolution are unrun.
  `seat.rs` keeps `LeaseClock`, `LeaseStart` and `HeadLease`; its own clock history and send record are deleted. Unbuilt.
  Owes `cargo check --workspace --all-targets --locked`, `cargo test --locked -p rtdb-log -p rtdb-writer -p rtdb-host`, the shell gate with `--logkeeper-root`
  (seven moved Logkeeper rules, two new election rules, the lease start rule and their mutants were matched by text search only),
  the Verus area `packet_cover`, and the RTDB Lean build at the new pin.
  Keepers need empty media as above: log format 30, store version 18 and wire 0xD2 are unchanged from f57f7a708.
- verify(lean): LogkeeperJournal head rounds bound to the inquiry they answer (Service.heads, HeadAnswers, headBound, heads_bound).
  Owes Lean `RTDB.System.Compose.LogkeeperJournal` (risks: `split at` in inv_none_back, `generalize` over run states in heads_bound).
- verify(lean): LogkeeperJournal backend per-database (backend H d0 home others; Moves.own, journal_other, isolated).
  Owes Lean `RTDB.System.Compose.LogkeeperJournal` (risks: `simp only [database_journal]` in journal_step, `case neg` after by_cases).

- fix(writer): a stored receipt answers only with evidence that the writer owns the head and owes no row that could redact or undo it.
  Nothing was compiled or run. Owes `cargo test --locked -p rtdb-log -p rtdb-tx -p rtdb-writer`, including
  `a_writer_that_owes_a_stored_row_replays_nothing_until_it_applies_it`, `a_recovering_writer_that_owes_no_row_still_replays`,
  `a_retry_that_joined_a_deposed_writer_is_unknown_and_the_original_still_answers` and `a_deposed_writer_reopens_no_frame_once_its_lease_lapses`.
  Owes the shell gate with `adapter-erase`, `host-maintenance-authority`, `multi-replay`, `seat-roll`, `seal-evidence` and `window-pending`,
  and the Lean build of `RTDB.System.Multi.SuccessionTokens` with `floor_bound`, `own_head_serves` and `burst_answer`.

- fix(trust): a host suspend no longer extends the root freshness window or a capability's projected proof time. Unbuilt.
  Owes `cargo test --locked -p rtdb-value -p rtdb-trust -p rtdb-auth -p rtdb-cell -p rtdb-adapter-server`, including
  `a_suspend_ends_root_freshness_though_the_ticks_did_not_move` and `a_suspend_counts_against_a_holder_whose_ticks_stopped`, a compile of the host tests
  (every root install now passes `RootReadStart`), and the `scoped-delivery` and `authz-root-observation-cell` shell gates with their controls.
- verify(lean): LogkeeperWitness, a concrete log trace of LogkeeperJournal.backend for the flagship (claim, two appends, answered head round, sealTo replacement, checkpoint release, trims); Quiet relaxed to declared segments.
  Owes Lean `RTDB.System.Compose.LogkeeperWitness` (risks: anonymous constructors against Cert/Replicated/NextOk/KeyReady, the 23-deep Reachable term, `decide` over concrete keeper states, literal-pattern reduction of `states`/`acts` at n + 26).
- fix(evidence): the signed birth binds the database class, ServingScope answers both, and reply evidence checks its writer against the cell authority.
  Owes `cargo` tests of rtdb-history, rtdb-fold-persisted, rtdb-tx, rtdb-writer, rtdb-cell, rtdb-adapter-api and rtdb-adapter-server, and the authz-read-release, founder-authority, frame-commitment, route-journal and shard-lifecycle-guard shell gates.
  The cold root format moved from 20 to 21 and the birth encoding gained its class, so an existing database does not open.

  (every root install now passes `rtdb_effects::HeldSince`), and the `scoped-delivery` and `authz-root-observation-cell` shell gates with their controls.

- fix(blob): a host suspend brings a read lease's provider cutoff nearer, and `ReleaseHold` carries that lease from admission. Unbuilt.
  Owes `cargo test --locked -p rtdb-blob -p rtdb-delivery -p rtdb-database -p rtdb-query -p rtdb-session`, including
  `a_suspend_brings_a_provider_cutoff_nearer_though_the_ticks_stopped`, and the `view-cache` and `change-feed` shell gates.

- fix(auth): a host suspend spends an OIDC access token's lifetime (`rtdb_effects::HeldSince`), so a revoked account's session is asked again at the wake. Unbuilt.
  Owes `cargo test --locked -p rtdb-auth --test oidc`, including `a_token_expires_during_a_host_suspend_though_the_ticks_did_not_move`, and the `oidc-validity` shell gate.
- fix(database): a pool node's served claim lapses across a host suspend. Unbuilt.
  Owes `cargo test --locked -p rtdb-effects -p rtdb-log -p rtdb-database`, including `a_pool_nodes_claim_is_asked_again_before_it_lapses_and_for_every_new_position`.
- verify(lean): recovery's checkpoint store premises assembled from production decisions (NativeOpening: Published from the
  verified RootRegister::publication answer, Opened from the store read, Logkeeper root completion, codecs and the linked readback).
  Owes Lean `RTDB.System.Multi.NativeOpening` (risks: `List.pairwise_cons` unfolding through `Positioned`, `rw` of the iff in
  publication_occupant, anonymous `Opened` construction) and Verus `RootRegister::publication_occupies` (reclaim-ledger collection).

- fix(log): pin Logkeeper c6516f9b381dbd7f91a4eaa0519163a7ddbcee38 for Rust and take key deletion and sealed reads from its own admissions.
  Lean stays at 2edb7c2. No Logkeeper manifest changed since daaf3721, so both lock files were edited by hand to the revision only. Unbuilt.
  `PreBarrierAuthorization` holds `CoveredKeys`, `EndedLog` holds `EndedKeys`, and a parked puncture or probe reads under a `NamedCheckpoint`; RTDB's own key ceiling is deleted.
  Owes `cargo check --workspace --all-targets --locked`, `cargo test --locked -p rtdb-log -p rtdb-reclaim-ledger -p rtdb-writer -p rtdb-cell -p rtdb-host -p rtdb-adapter-server`,
  and the shell gate with `--logkeeper-root` (four Logkeeper rules and five RTDB rules were re-pointed and matched by text search only).
  Keepers need the same Logkeeper revision and empty media: log format 30 and store version 18 are unchanged, and the segment wire is 0xD1.
- feat(tx): a recorded typed decision's frame header signs its outcome (`HeaderCommitment::Decision`), with the salt in the entry section and the receipt row. Unbuilt.
  Owes `cargo test --locked -p rtdb-typed -p rtdb-history -p rtdb-log -p rtdb-fold-persisted -p rtdb-tx -p rtdb-writer -p rtdb-session`, including `every_part_of_an_outcome_changes_its_commitment`, the `rtdb-tx` Verus recipes over `transact/receipts` and `model/receipt.rs`, and the `frame-commitment`, `frame-address`, `dated-unit-frame`, `anchored-receipts`, `authz-ordered-admission`, `authz-client-admission-ingress`, `adapter-erase` and `fence-actor` shell gates with their mutants.
- refactor(writer): a withdrawn writer acknowledges nothing more (Confirmed::acknowledge, Verus final_acknowledgement discharges SuccessorCut.Final).
  Owes `cargo test --locked -p rtdb-writer`, Verus `retained_watch_ack` (baseline + publish_acknowledge_any_epoch, publish_acknowledge_backwards,
  publish_acknowledge_contract_without_order, final_without_withdrawal), and the shell gate with `multi-replay`.

- fix(writer): settle an append that every keeper refused as definite, and roll before the retry.
  `SegmentLogError::Refused` maps Logkeeper's `Definite(Busy)` for a sent append only. A burst does not resend the refused frames.
  Owes `cargo test --locked -p rtdb-log -p rtdb-writer`, including `a_sent_append_that_every_member_refused_is_definite_and_names_no_outage`
  and `an_append_every_member_refused_is_answered_as_not_applied_and_the_writer_rolls`. Unbuilt.
  The test injects the refusal. It does not show that real keepers short of space give it.
  Owes the `group-commit` shell gate with its new mutant, which drops the `!refused` guard.
- verify(lean): LogkeeperWitness head_observed / head_covers / reach18 (the lost-ack inquiry reply is observed and covers both appends).
  Owes Lean `RTDB.System.Compose.LogkeeperWitness` (risks: `rw [journalFor_home rfl]`, `show` through `states c 18`, `List.Mem` paths into
  `(k18 c).facts`, `decide` on keeper times).
- feat(adapter-api): an Exact applied reply opens its signed decision and `ReplyVerifier::applied` checks every stated part. Unbuilt.
  Owes `cargo test --locked -p rtdb-adapter-api -p rtdb-adapter-server -p rtdb-database -p rtdb-typed`, including `an_applied_reply_is_refused_when_any_stated_part_differs_from_the_signed_outcome`.

- refactor(writer): SeatOccupancy holds/releases verified in pipeline/seat/occupancy.rs (law residency_release).
  Owes `cargo test --locked -p rtdb-writer -p rtdb-cell` and Verus `retained_watch_ack` (baseline + occupancy_holds_any_epoch,
  occupancy_releases_handed_off, occupancy_releases_contract_handed_off).
- feat(tx): count the bytes the writer's own segment holds. Unbuilt and unproved.
  Owes `cargo test --locked -p rtdb-log -p rtdb-tx -p rtdb-fold-persisted -p rtdb-writer` and the Verus area that mounts
  `tx/src/replay/charges.rs`, for the new `Charges::leading` and its lemma `leading_fits`.
- fix(log): pin Logkeeper 6f8d451c071bfeed6d3fe3af4de1656ecc4da231. A live settlement returns the quorum's round, and the seat refuses a round of another segment.
  Owes `cargo test --locked -p rtdb-log -p rtdb-writer`, the `logkeeper-seat-roll` dependency gate with its mutants, and at this
  revision the checks of the previous pin, listed next. Nothing was compiled or run. Rule texts were matched against the source by a script only.
- fix(log): pin Logkeeper 79d8aa4c962a82acd15d195edaa001caef9f0e45 and reclaim only under a checkpoint the public head names.
  Owes `cargo test --locked -p rtdb-log -p rtdb-fold-persisted -p rtdb-reclaim-ledger -p rtdb-writer -p rtdb-erasure -p rtdb-cell -p rtdb-adapter-server -p rtdb-host`,
  the `restorable-floor`, `shard-disposal`, `frame-commitment`, `seal-evidence`, `retained-trust-predecessor` and `suspension` shell gates with their mutants,
  and the `logkeeper-frame-commitment` and `logkeeper-seat-roll` dependency gates with their mutants.
  Nothing was compiled or run. Rule texts were matched against both sources by a script only.
  A restore now drops its parked segment before it claims its private view. No test yet stops a restore between that drop and the claim.

- fix(writer): roll the log by its bytes and relieve pressure in one path. Unbuilt.
  Owes `cargo test --locked -p rtdb-log -p rtdb-writer -p rtdb-cell -p rtdb-host`, including `pipeline::log_pressure`, `pipeline::tests::log_pressure`,
  `a_held_segment_stops_the_rolls_and_refuses_clients_until_it_is_released` and `crowded_keepers_refuse_only_what_can_wait`, and the
  `boundary-basis` shell gate.
  No test crowds real keepers: `KeeperCell` has no hook for it, so the crowded path is covered by the decision's table only.
  The writer loop now publishes a boundary cut left pending over a sealed segment at once, where it used to wait for the next write. Tests that
  expect it to stay pending under a running loop need their gate.
- feat(evidence): sign the digest of the request in each typed decision and verify replies against the caller's own request and principal.
  Owes `cargo test --locked -p rtdb-adapter-api -p rtdb-typed -p rtdb-tx -p rtdb-format -p rtdb-fold-persisted -p rtdb-writer -p rtdb-database -p rtdb-adapter-server`,
  the `r79-applied`, `staged-publication`, `seal-evidence` and `anchored-receipts` shell gates with their mutants, and Verus `retained_watch_ack`.
  Nothing was compiled or run.

- verify(lean): the relief path ends, releases what it can and loses no acknowledged record. Unbuilt.
  Owes Lean `RTDB.Writer.LogRelief` (risks: `rfl` and `decide` over 1024 Boolean cases in four theorems, `cases moves` argument names).
  It assumes that each step's checkpoint completes, and says nothing of writes admitted between two steps. It is a hand model of
  `LogLoad::relief`, checked against the code by reading only.
- fix(log): let no single keeper trim, condemn or block a segment shipment.
  Owes `cargo test --locked -p rtdb-log recovery_history` and the `restorable-floor` shell gate. Nothing was compiled or run.
- verify(reclaim-ledger): RootRegister::publication_occupies is checked in the segment_collection dependency area (it mounts collection/boundary.rs; winner_at merged into it).
  Owes Verus `segment_collection` (baseline + occupies_without_membership, occupies_unordered).
- verify(recovery): Opened needs no Logkeeper root completion (matched only); masking admission carved to catalog::readback::admits_masking, used by durable_roots::ColdImage.
  Owes Lean NativeOpening + RecoveredImage importers, link `checkpoint_readback` (link_admits_masking + 2 controls), Verus `fold` (masking_raise_committed) and `page_reach`, `cargo test --locked -p rtdb-fold-persisted`.
- refactor(writer): the seat starts a writer only above every epoch it served (SeatEpochs::occupy); final_acknowledgement derives "the withdrawn epoch is never served again".
  Owes Verus `retained_watch_ack` (baseline + final_without_withdrawal, seat_epochs_*), `cargo test --locked -p rtdb-writer`.
- refactor(writer, reclaim-ledger): the live pre-barrier settlement decision is collection::settles_before_barrier (Verus, reclaim_kernel), called by flush.rs ResidualSweep.
  Owes Verus `reclaim_kernel` (baseline + settle_reaching_barrier, settle_past_limit), cargo -p rtdb-reclaim-ledger -p rtdb-writer.
- feat(evidence): prove a recorded refusal to the caller it answers.
  Owes `cargo test --locked -p rtdb-adapter-api -p rtdb-writer -p rtdb-adapter-server` and the `seal-evidence`, `restorable-floor` and `saturating-adds` shell gates with their mutants.
  Nothing was compiled or run.
- refactor(log): the seat's prior-roll answer (fence first, recovered end, owned unknown) is selection::prior_roll, verified in segment_boundary.
  Owes Verus `segment_boundary` (baseline + prior_roll_after_fence, prior_roll_owned_fenced) and `packet_cover`, cargo -p rtdb-log.
- feat(submit): say whether an applied reply is original or replayed.
  Owes `cargo test --locked -p rtdb-adapter-server -p rtdb-database`. Nothing was compiled or run.
- fix(writer): every stored receipt opens with evidence of the prefix it was read at, and a seat counts the rows it owes from its opening.
  Nothing was compiled or run. Owes `cargo test --locked -p rtdb-log -p rtdb-tx -p rtdb-writer -p rtdb-host`, including
  `a_seat_owes_its_predecessor_every_append_in_flight_and_every_lost_one`, `a_receipt_opens_only_with_the_evidence_of_its_own_prefix`,
  `a_reader_of_a_live_segment_has_no_evidence_once_its_writer_appends`, `several_appends_in_flight_land_in_order_and_a_withdrawal_waits_for_them`
  and `original_receipt_directory_confirms_a_remote_claim_and_replays_only_its_slot`.
  Owes Verus `receipt_evidence` (baseline and 15 controls) and `receipt_visibility` (`above_floor` and its two new controls), link `--area receipt_evidence` (4 controls),
  the Lean build of `RTDB.System.Multi.SuccessionTokens` (risks: the `rw ... <;> rfl` steps of `serving_answer`, `rfl` in `lapses`),
  and the shell gate with `adapter-erase`, `anchored-receipts`, `authz-receipt-birth`, `multi-replay`, `native-decisions`, `seat-roll` and `window-pending`.
- perf(writer): prove a fresh reply from the records its writer just acknowledged.
  Owes `cargo test --locked -p rtdb-writer` and the `append-witness`, `native-decisions` and `seal-evidence` shell gates. Nothing was compiled or run.
  Owes measurements: the encoded size of a production segment genesis, which every Exact reply inlines, and the commit latency before and after.
- fix(writer): a miss answers only with the evidence of a stored receipt, and a refusal decided after a miss says not applied only with it.
  Nothing was compiled or run. Owes `cargo test --locked -p rtdb-writer -p rtdb-cell -p rtdb-adapter-server`, including `a_deposed_writer_refuses_no_retry_as_not_applied`,
  the Lean build of `RTDB.System.Multi.SuccessionTokens` (`never_absent`, `unseen`), and the `group-commit`, `multi-replay` and `seal-evidence` shell gates with their mutants.
- feat(fold-persisted, tx, writer): one decision names a cut's files, its absorption and its root; a root is appended only from its stored object. Nothing was built, tested or proved.
  Owes `cargo test --locked -p rtdb-fold-persisted -p rtdb-tx -p rtdb-writer -p rtdb-database`, Verus `root_cover` (baseline + 10 controls), link `--area root_cover` (4 controls), Lean `RTDB.System.Compose.CutCoverage` and the shell gates `registered-retained-roots`, `fold-subfolds`, `multi-replay` and `native-decisions`.

- fix(reclaim): let one trim basis hold Logkeeper's named checkpoint, and cut a new root when the head cannot name the newest one.
  Unbuilt. Owes `cargo test --locked -p rtdb-log -p rtdb-reclaim-ledger -p rtdb-writer`, first `a_root_the_head_cannot_name_makes_one_new_root_due` and `a_parked_probe_propagates_failed_sealed_reads`,
  and the `restorable-floor`, `shard-disposal`, `frame-commitment`, `image-frontier`, `retained-trust-predecessor` and `suspension` shell gates with their mutants (matched by text only).
  No test drives `TrimRefusal::Unnamed` from a keeper that lost an intermediate genesis. The test sets `unnamed_root` directly.
- feat(evidence): type a decision as committed only under a signed commit that reaches it.
  Owes `cargo test --locked -p rtdb-history -p rtdb-log -p rtdb-adapter-api -p rtdb-writer -p rtdb-adapter-server` and the `seal-evidence` shell gate. Nothing was compiled or run.
  No test yet reads a frame back through `WriteView::commit_shown` from keepers, a sealed predecessor or the archive.
- verify(writer): final_acknowledgement takes no ownership premise; the seat machine (occupy, withdraw, take/reoccupy token, ack) proves it in Verus and Lean SuccessorCut.
  Owes Verus `retained_watch_ack` (baseline + final_without_withdrawal, seat_epochs_contract_reoccupy, seat_token_forged, seat_token_reused, seat_take_untracked) and Lean `RTDB.System.SuccessorCut`.
- verify(lean): decode a control suffix with any number of tables and no claim row. Unelaborated.
  Owes the Lean build of `RTDB.System.Multi.SecondDecode` and `RTDB.System.Multi.FourthDecode` (risks: the `simp` steps over `placed` rows,
  and the metavariables of `decode_settlement` and `decode_opening` when they are given a list tail).
- verify(compose): LogkeeperWitness.headRequest is the successor's issuable inquiry (seen 0, applied 0); head_answers/head_observed restated on it, successor_learns_version added.
  Owes Lean `RTDB.System.Compose.LogkeeperWitness` and its importers.

- feat(adapter): say when a refused keyed write appended nothing, and never read a missing class as Data.
  Owes `cargo test --locked -p rtdb-adapter-api -p rtdb-adapter-server -p rtdb-tx -p rtdb-writer -p rtdb-cell-records -p rtdb-host`, Lean `RTDB.Transaction.AppendedNothing`, Verus `system_time`, `receipt_visibility` and `retained_watch_ack`, and the `group-commit`, `window-pending`, `cell-ingress`, `suspension`, `adapter-erase`, `saturating-adds`, `speculative-submit-settlement` and `staged-publication` shell gates with their mutants.
  The Lean model is not linked to the Rust: that `unpublished` in `writer/src/speculation.rs` is the only source of an append candidate is a source rule.
  Nothing was compiled or run.

- fix(writer): let a successor open over a deferred parked segment whose seal the root register has moved past.
  Unbuilt, found by reading. Owes `cargo test --locked -p rtdb-writer`, first `a_successor_opens_over_a_deferred_parked_segment_whose_seal_the_register_no_longer_selects` and
  `a_write_a_deposed_writer_could_not_append_is_applied_once_by_the_successor`. Neither was run, and the first writes the register directly to reach the state.
- refactor(reclaim-ledger): RootRegister::decode reads through the verified RootRegister::stored (exact encoding of a consistent register); Lean NativeOpening.StoredRegister, UnitStoreRegister, Projected.ofStored.
  Owes Verus `segment_collection` (baseline + stored_unvalidated, stored_refuses_consistent), Lean `RTDB.System.Multi.NativeOpening`, `cargo test --locked -p rtdb-reclaim-ledger`.
- verify(query): add the relational reference of the query core (Lean RTDB.Query.Relational).
  Owes `lake build RTDB.Query.Relational` and `RTDB.Query.All` in verification/rtdb (risks: `decide` over the local `forallTruth` instance, `simp_all` in `select_conj`, `omega` after `simp` in `select_partition`, `select_cross` simp order). Nothing was built.
- fix(writer): an anchored status reports a key still being decided as pending. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-writer`, including `every_status_reports_a_key_still_being_decided_as_pending`, and the `window-pending`, `multi-replay` and `anchored-receipts` shell gates with their mutants.
- docs(verification): TRACE.md gains the RTDB trusted base (#rtdb-trusted-base), every flagship assumption with file:line and its discharge.
  Owes nothing to run; the Verus trust-site scan it cites is a source scan.
- refactor(writer): the residual pre-barrier sweep's cursor decision is reclaim-ledger retirement.rs sweep_step (verified in reclaim_kernel).
  Owes Verus reclaim_kernel (baseline + sweep_settles_dirty, sweep_carries_dirty_wrap), cargo -p rtdb-reclaim-ledger -p rtdb-writer.

- fix(cell): refuse to fork, restore or succeed a database whose class is unrecorded.
  Owes `cargo test --locked -p rtdb-cell-records -p rtdb-cell -p rtdb-adapter-server -p rtdb-host` and the `suspension` shell gate.
  Fixtures that rebuild a database without a birth record now fail; those found by reading were given one.

- verify(evidence): contracts on the commit a reply shows. `shown` and `settle` in `history/src/writer_evidence/commit.rs` decide `CommitProof::commits` and the `Commitment` of `ReplyVerifier`.
  Nothing was compiled or proved. Owes `python3 verification/rtdb/run_area.py packet_cover --logkeeper-objects <objects>` with its eight new controls, `lake build RTDB.Log.CommitEvidence`,
  and `a_batch_counts_as_committed_only_under_a_signed_commit_that_reaches_it` in `rtdb-adapter-server`.
- fix(writer): a root rebuilt from a whole state writes every live table and batch time, or is refused.
  Unbuilt. Owes `cargo test --locked -p rtdb-fold-persisted -p rtdb-writer`, first `a_boundary_root_holds_a_table_no_flush_ever_wrote`, `a_replacement_holds_a_table_its_source_never_flushed`, `a_filtered_fork_re_roots_and_keeps_its_cut_rows_through_parent_collection_and_child_wake` and `a_rebuilt_root_is_refused_while_one_live_table_or_batch_time_has_no_file`,
  Verus `root_cover` (baseline + 12 controls) and the shell gates `inherited-restore` and `staging-disposal` (matched by text only).
- fix(read): never prune a version that bounds an answered slice, nor a table another read of the batch depends on.
  Owes `cargo test --locked -p rtdb-format zone_map`, `cargo test --locked -p rtdb-fold-persisted seek_projected_with_zone_map_matches_unpruned`, `cargo test --locked -p rtdb-fold-persisted seek_with_zone_map` and `cargo test --locked -p rtdb-database adapter_read`.
  No test drives the registry and recorded-answer half end to end: it needs a flushed registry, a membership query and a direct read of that registry in one recorded batch.
  Nothing was compiled or run.
- refactor(value): decide SQL's three-valued AND, OR, NOT and the definite tests in the verified rtdb_value::truth, for rows and 64-row words.
  Owes Verus `three_valued` (baseline + 9 controls), link `--area three_valued` (4 controls), `cargo test --locked -p rtdb-value truth` and `-p rtdb-eval -p rtdb-query-operators vectorized`. Nothing was compiled or run.
- feat(cell): refuse a Drop order that does not say what the owner of the legal holds decided. Unbuilt.
  Owes `cargo test --locked -p rtdb-wire -p rtdb-cell-records -p rtdb-cell -p rtdb-adapter-api -p rtdb-adapter-server -p rtdb-cli -p rtdb-host`, including
  `a_drop_record_without_its_hold_decision_is_refused`, `drop_carries_the_admitted_writer_epoch_caller_label_and_hold_decision` and
  `drop_reopens_the_original_plan_after_the_binding_is_gone`, and the `cell-lifecycle-requests`, `drop-deadline` and `tenure-fences` shell gates with their mutants.
  Regenerate `tools/crate-graph/persisted-names.json` for `rtdb.admission.v1.HoldDecision` and the three `holds` fields.
  Rule texts were matched against the source by a script only. A drop recorded before this change does not decode, so a cell that holds one needs a reset.
- refactor(log): the pool's X-7 clock envelope is one verified ClockEnvelope (log/src/clock_envelope.rs, packet_cover).
  Owes Verus packet_cover (baseline + clock_floor_from_observation, clock_floor_narrows, clock_invalid_widens), cargo -p rtdb-log.
- fix(cell): a seat refuses a head whose Standing changed since its grant was judged, and never writes Standing. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-log` (including `a_takeover_refuses_a_head_whose_standing_changed_after_it_was_read`), `-p rtdb-cell -p rtdb-host -p rtdb-adapter-server`, and the `inherited-restore`, `tenure-fences` and `seal-evidence` shell gates with their mutants.
- refactor(sql-index): read a bound written before its column through the verified Comparison::mirrored.
  Owes Verus `ordered_selection` (baseline + mirror_keeps_the_direction, mirror_drops_equality), `cargo test --locked -p rtdb-sql-indexes`. Nothing was compiled or run.
- fix(cell): read a feed page after every wait, including one that elapsed. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-adapter-server a_subscription_reads_the_feed_after_every_wait_including_one_that_elapsed` and the `pool-feed` shell gate.
- fix(sql-ident): parse a qualified name as the inverse of quote_ident, and delete the unused lexicon predicates.
  Owes `cargo test --locked -p rtdb-sql-ident` (`a_quoted_qualified_name_parses_back_to_its_parts`) and `-p rtdb-lang`. Nothing was compiled or run.
  The round trip is tested on cases, not proved.
- refactor(query): fold nested SQL equality and `= ANY` through rtdb_value::truth.
  Owes `cargo test --locked -p rtdb-value order -p rtdb-lang -p rtdb-query-operators batch_join`. Nothing was compiled or run.
- verify(lean): KeeperRun, every framed run of the keepers is a log trace of LogkeeperJournal.backend; Quiet now admits a write to a segment the head no longer names. Nothing was compiled or run.
  Owes Lean `RTDB.System.Compose.KeeperRun` (risks: constructor field counts in `step_shape`, unfolding `path` at `n + 1` in `realizes`), `LogkeeperJournal`, `LogkeeperWitness.quiet_genesis`, Bijection's `LostAckDeployment` against the new `Quiet`, and `check_inventory.py`.
- fix(erasure): bound a member's covered log frames only by a root that reflects the erase.
  Nothing was compiled, proved or run. Owes Verus `frame_bound` with its three controls, `lake build RTDB.Erase.FrameBound`, `cargo test --locked -p rtdb-erasure frame_bound`,
  and `cargo test --locked -p rtdb-writer --test erasure_suite`, first `a_member_that_wrote_before_it_resolved_a_unit_erase_keeps_its_log_line_owed`, which moves the fixture's keeper clock back once to stand for a leading member.
  A `FramesDestroyed` recorded before this change is not judged again. It needs no migration, since there are no users and the cells are being reset.
- fix(writer): a rebuilt root keeps each table's latest erase.
  Unbuilt. Owes `cargo test --locked -p rtdb-fold-persisted -p rtdb-writer`, first `a_rebuilt_catalog_keeps_the_latest_erase_of_a_table_with_or_without_a_file`, `a_recovered_boundary_root_holds_no_row_an_erase_below_the_sealed_end_removed`, and the shell gate `inherited-restore`.
- fix(recovery): replay only from a root the register still supplies, and refuse to hold a released one again.
  Owes `cargo test --locked -p rtdb-reclaim-ledger -p rtdb-fold-persisted -p rtdb-writer`, first `a_failover_skips_a_released_root_whose_object_is_still_listed`,
  `an_open_from_a_root_released_since_the_walk_is_refused_and_the_next_recovery_skips_it` and `an_open_cannot_hold_again_a_root_the_register_released`,
  Verus `segment_collection` (baseline + replay_released, replay_below_covered, replay_drops_pending, edit_holds_released) and the `seal-evidence`, `retained-trust-predecessor` and
  `registered-retained-roots` shell gates with their mutants. Regenerate `tools/crate-graph/persisted-names.json` for `rtdb/root-released`. Nothing was compiled or run.
- verify(query): one SQL truth in Lean; OuterJoin and ScalarTrace use RTDB.Query.Relational's.
  Owes `lake build RTDB.Query.All` (OuterJoin, ScalarTrace, SearchVisibility; risks: `decide` in `moving_nullable_side_where_can_create_a_row`, simp over `some (above ..)` in `word_exact` and the stock selection). Nothing was built.
- refactor(read): decide what a primary page still owes in functions under contract.
  Owes `python3 verification/rtdb/run_area.py primary_walk` with its controls, the other areas that mount `lex.rs` or `primary_order.rs` only if those files change, `python3 verification/rtdb/check_verus_bindings.py` and the `primary-row-page` shell gate with its mutants.
  Owes `cargo test --locked -p rtdb-format`, `cargo test --locked -p rtdb-typed primary`, `cargo test --locked -p rtdb-fold-persisted read_set` and `cargo test --locked -p rtdb-database adapter_read`.
  Settle and frontier comparisons use the byte loop of `lex::compare`; its cost on long keys was not measured.
  Nothing was compiled, proved or run.
- verify(keys): refuse to store or read a keyring whose cover derives a page it punctured.
  Nothing was compiled, proved or run. Owes Verus `puncture_cover` with its two controls, `lake build RTDB.Erase.PunctureCover` and `cargo test --locked -p rtdb-keys keyrings`,
  first `a_cover_excludes_every_puncture_it_took_and_no_other_cover_does`. `Subtree::span` is linked to the Lean `Subtree.width` by reading only.

- fix(retry): a retry keeps its evidence below a raised floor. `lapse::answering` decides when an archive pack may go; `Archive::evidence_bound` applies it and the writer archives below the floor.
  Nothing was compiled or proved. Owes `python3 verification/rtdb/run_area.py receipt_lifetime` with the controls `evidence_silence`, `evidence_origin` and `evidence_overflow`,
  `lake build RTDB.Serve.RestorableFloor`, the changed shell rules with their mutants, `an_exact_retry_below_a_raised_floor_keeps_its_evidence_until_its_horizon`,
  `archived_birth_evidence_is_collected_strictly_below_the_committed_floor_or_on_disposal` and `floor_raise` in `rtdb-writer`, and the unit tests of `rtdb-reclaim-ledger` and `rtdb-erasure`.
- verify(fold-persisted): the fold encoder check releases a base's contents only to a build with the encoder it names (X-12). Nothing was compiled or run.
  Owes Verus `fold_encoder` (baseline and 2 controls; risk: `call_ensures` on the generic `admit::<()>`), `cargo test --locked -p rtdb-fold-persisted` (the two foreign-encoder tests), and `check_inventory.py`.
- fix(adapter): a database subscription reports what committed between its starting cut and its first feed sample. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-cell -p rtdb-adapter-server`, Verus `watch_opening` (baseline + 3 controls), link `--area watch_opening` (2 controls), Lean `RTDB.Read.WatchOpening`, and the `pool-feed` and `resumable-tokens` shell gates.
  No test splits the first page of a streaming pool feed that names no starting position.
- fix(catalog): every catalog page decoder (decode, decode_top, decode_table, decode_schema) accepts stored bytes only when they equal the encoding of the page they decode to (verified catalog/pages/canonical.rs is_encoding); delta schema pages read through decode_schema; Lean RTDB.Recovery.CanonicalPages.
  Owes Verus `codec` (baseline + canonical_skips_first_byte), Lean `RTDB.Recovery.CanonicalPages`, `cargo test --locked -p rtdb-fold-persisted catalog::pages`.
- fix(writer): a refusal after a missed lookup says not applied only with the evidence of that miss, and the owner lends that evidence as values (log/src/seat/owned.rs, seat/owed.rs `lend`).
  Owes Verus receipt_evidence with its controls (new: word_lent_while_owing, word_reaches_any_prefix, unowned_head_lent, head_of_any_database), link receipt_evidence, `cargo test --locked -p rtdb-log seat::`, `cargo test --locked -p rtdb-writer` (new: `a_burst_that_staged_with_no_head_lease_fails_its_keys_as_unknown`, `a_lost_database_opens_no_receipt_directory`; extended: `a_deposed_writer_refuses_no_retry_as_not_applied`), and the adapter-erase, multi-replay and speculative-submit-settlement shell rules with their mutants.
- refactor(keys): the two-region key buckets decide creation and reported destruction through the verified key_state. No behaviour changes.
  Nothing was compiled, proved or run. Owes Verus `key_state` with its three controls, `lake build RTDB.Erase.Keys` and `cargo test --locked -p rtdb-keys bucket`.
- refactor(cell): a residency holds a seat only under a `Tenure` that a verified check constructs (`lifecycle/tenure.rs`), and the writer absence verdict is `membership/absence_step.rs`. Nothing was compiled, proved or run.
  Owes Verus `seat_ownership` (baseline + 10 controls), its link area (6 theorems, 6 controls), `lake build RTDB.System.Multi.SeatOwnership`, `cargo test --locked -p rtdb-cell -p rtdb-cell-membership -p rtdb-host`,
  the `multi-replay`, `suspension` and `tenure-fences` shell gates with their mutants, and a regenerated `census.tsv`.
- refactor(writer): the replay walk hands out its fenced tail only from `recovery::tail::FencedTail`, which takes adjacent segments and a root that reaches them. Nothing was compiled or run.
  Owes Verus `recovery_tail` (baseline and 2 controls), the `seal-evidence` shell gate (three patterns moved with the code), `cargo test --locked -p rtdb-writer recovery`, and `check_inventory.py`.
- fix(changes): put every surviving valid-time slice again after a range erase. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-database adapter_changes`, first `an_erase_puts_every_surviving_slice_of_a_row_again`, and the `version-time` shell gate with its mutants.
- feat(cell): read each followed database's head once a period, independent of its range's owner. Nothing was compiled, proved or run.
  Owes Verus `feed_freshness` (baseline + head_version_ignored, unread_advance_forgotten, silence_is_delivery, late_advance_excused),
  `cargo test --locked -p rtdb-pool-feed head_read`, `cargo test --locked -p rtdb-adapter-server an_owner_that_never_reports_an_advance_cannot_hide_it` and the rest of `-p rtdb-adapter-server -p rtdb-cell`,
  the `pool-feed`, `seal-evidence`, `authz-read-release` and `fork-filter-opening` shell gates, and a regenerated `verification/rtdb/census.tsv` for `pool-feed/src/head_read.rs`.
  No test drives a streaming pool feed through a hidden advance, nor a head read across a segment roll.
- verify(recovery): a crash between any two durable writes recovers the acknowledged prefix (Lean `RTDB.System.Compose.CrashRecovery`). Unelaborated.
  Owes `lake build RTDB.System.Compose.CrashRecovery` and `RTDB.System.Compose` in verification/rtdb (risks: the alternative names in `cases one`, the `rfl` steps of `Control`).
  It has no link area.
- fix(writer): one token from the log's acknowledgement of the judged records is the only way to answer applied.
  Nothing was compiled or run. Owes `cargo test --locked -p rtdb-tx -p rtdb-writer`, including `catalog_replacement_invalidates_an_empty_boundary_publication`,
  `an_acknowledgment_of_other_bytes_at_the_same_positions_is_not_this_groups`, `a_refusal_judged_on_a_staged_write_waits_for_that_write`,
  the exhaustive failure table in `recovery::tests`, and the future size budgets of `commit_one`, `commit_group` and the burst.
  Owes Verus `retained_watch_ack` (baseline and all controls, 16 of them new; risks: the closure models of `acknowledged::stored` and `staged::bound`, `spec` reads through the mutable borrow in `StagedFrame`, array equality in `same_commit`),
  and the shell gate with `adapter-erase`, `append-witness`, `erased-units`, `group-commit`, `multi-replay`, `native-decisions`, `owner-seal-archive`,
  `reservation-order`, `retained-trust-predecessor`, `speculative-submit-settlement`, `unit-binding-retirement` and `window-pending`. The census is not regenerated.
- fix(writer): a filtered fork takes over no erase position of its parent, whose version line is not the child's.
  Nothing was compiled or run. Owes `cargo test --locked -p rtdb-writer`, first `a_filtered_fork_of_an_imported_parent_is_born_below_the_parents_last_erase`, and the shell gate `inherited-restore`.
- refactor(fold): the head-level shard composition is gone, with the address and counter carriage only it used.
  Nothing was compiled or run. Owes a workspace build with warnings denied, the `keyed-merge-carriage` shell gate and its mutant.
- test(read): a batch never prunes what a recorded answer depends on; history resolution keeps an all-erased page.
  Owes `cargo test --locked -p rtdb-host --test session_serving a_batch_never_prunes_what_a_recorded_answer_depends_on` and `cargo test --locked -p rtdb-format zone_map`.
  Check that the host test fails with the membership loop of `populate_table_zone_maps` removed, and with `&fallback_queries` in place of `queries`: it proves nothing if its compaction writes no page summaries.
  Nothing was compiled or run.

- feat(typed): seed a bound begun on a table with rows before a define may declare it.
  Owes `cargo test --locked -p rtdb-typed -p rtdb-tx -p rtdb-writer -p rtdb-conformance` and the `bound-judge` and `generation-floor` shell gates with their mutants.
  A passing run does not show that a page's key list is complete: replay trusts the writer's scan, and no law states that the ledger equals S over the rows up to the seed.
  Nothing was compiled or run. Owes a workspace build with warnings denied, the `keyed-merge-carriage` and `merge-readmission` shell gates and their mutants.
- verify(lean)!: pin Logkeeper 3743879ee3e703bb2449d53e9f3bda307f625283 in Rust and Lean, and state every chain premise over the inputs one run hashed (Logkeeper `ChainHash`).
  Nothing was compiled or proved. Both lock files and the lake manifest changed by hand in their revision strings only; no Logkeeper manifest changed since 6f8d451c0.
  Owes `lake build RTDB` with the axiom audit. Most likely to need repair: `Log.Logkeeper.installedRecord` (`PacketCompared.records`), `preparedInputs` (`Folded.tail`), `VerifiedPage.ofHistory`,
  the `rfl` steps through `HistoryA.hash`, `NativeHistory.link` and `LogkeeperWitness.hash`, which are now `ChainHash.all` values (heartbeats, `<;> rfl` in the page proofs), `Verified` literals in NativeHistory,
  `SecondDecode` and `FourthDecode` (`RecoveredInterval.sound` with `Folded` and `Hashed`), and coercion of a `ChainHash` to a function in `foldl`.
  Owes the Logkeeper source laws (`dependencies/logkeeper-frame-commitment.json` follows the renamed split release) and `cargo test --locked` for the crates that depend on Logkeeper.
- fix(reclaim): the keepers' bytes of a dropped segment are owed in a row of their own until every genesis member answers, asked by the segment's own pool only, and a pool cannot retire while it owes them. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-log -p rtdb-reclaim-ledger -p rtdb-cell-records -p rtdb-cell -p rtdb-erasure -p rtdb-writer -p rtdb-adapter-server -p rtdb-deploy -p rtdb-cli -p rtdb-host` (including `a_dropped_segments_key_leaves_its_keeper_bytes_unreadable`, `a_pool_move_rehomes_one_head_with_continuous_versions`, `a_pool_with_segments_left_behind_does_not_retire` and `a_destroyed_store_never_covers_its_replacement`), Verus `reclaim_kernel` (baseline + `release_forgets_missed_member`, `release_on_key_tombstone`, `release_before_key`), the persisted-names check and the allium check.
- fix(writer): a retry that joined a failed write reports prior use unknown.
  Owes `cargo test --locked -p rtdb-writer submission::tests` (extended: `a_burst_that_staged_with_no_head_lease_fails_its_keys_as_unknown`).
- refactor(catalog): `CatalogEvent::BatchTouch` is gone; no production path ever folded one.
  Nothing was compiled, proved or run. Owes `cargo test --locked -p rtdb-catalog -p rtdb-fold-persisted -p rtdb-maintenance`, first `checkpoint_pages_follow_table_addition_rewrite_and_removal_without_reopening_scalar_edits`,
  and Lean `RTDB.Repr.Catalog.Bounded`, `RTDB.System.Multi.ExplicitCompaction` and `RTDB.System.Multi.GuardedClock`.
- verify(query): SQL equality is the comparison order's (Relational compared_ne, compared_eq_le_ge, compared_eq_refl, nan_equals_nan, ieee_equality_is_no_order); query-operators list-key equality folds through truth::and.
  Owes `lake build RTDB.Query.Relational` (risks: `show` unfolding `compared`, `rfl` on `compare` over Nat ranks), Verus `three_valued`, `cargo test --locked -p rtdb-query-operators keys`. Nothing was built.
- refactor(query): the null rule of comparisons is the verified `truth::compared` / `compared_words`, linked to Relational.decided (`compared_decided`); lang `<`, `<=`, `>`, `>=`, `<>`, the Arrow comparison kernel, eval BETWEEN and the vectorized null masks call it.
  Owes Verus `three_valued` (baseline + 3 new controls), link `--area three_valued` (link_compared, 2 new controls; new mappings `Order`, `Relation`, import `RTDB.Query.Relational`), `cargo test --locked -p rtdb-value truth -p rtdb-lang -p rtdb-eval -p rtdb-query-operators`. Nothing was compiled or run.
- refactor(submit)!: every Submit and Publish reply carries its own frame; the Covering write form, `SubmitSeal` and both `seal_evidence` fields are gone.
  Owes a workspace build with warnings denied, `cargo test --locked -p rtdb-adapter-server verbs`, `-p rtdb-adapter-api evidence::request`, `-p rtdb-writer pipeline::tests::adapter`, `-p rtdb-host --test session_serving --test sealed_changes --test flight`, and the changed shell gates with their mutants.
  In-process tests that took no frame now look one up, so watch for fixtures whose log shows no commit.
  Nothing was compiled or run.
- verify(format): page key bounds are built, joined and tested by functions under contract, and the files of a complete cut hold every row at or below it. Unexecuted.
  Owes the `primary_walk` area with controls `page_keeps_its_first_key_as_least`, `joined_page_keeps_one_leaf` and `range_misses_the_last_key`, the `root_cover` area with `inventory_whole`, and `cargo test -p rtdb-format key_bound statistics` and `-p rtdb-fold-persisted page_reader`.
- verify(recovery): the frame of a root object has one reading (`durable_roots/object_frame.rs`). Unexecuted.
  Owes the `root_frame` area with its three controls and `cargo test -p rtdb-fold-persisted durable_roots`. The bytes of the format are unchanged.
- fix(tx): every head installed over another keeps the keeper bound the replaced head folded, and a replaced pipeline must cover it.
  Nothing was compiled, proved or run. Owes `cargo test --locked -p rtdb-fold-persisted -p rtdb-tx -p rtdb-writer`,
  `run_area.py retry_identity` and `run_area.py receipt_lifetime`, each with the controls `replacement_forgets_floor` and `silent_replacement_covers`,
  `lake build RTDB.Core.DecidedOnce`, and the shell gates `window-pending` and `multi-replay`.
- verify(read): a seek and an exact point read report every key they pass (`primary_walk` laws 9 to 13, `key_bound::{is_point, may_hold_row, walk_step}`), and `lex_native::compare` states the library order as a trusted contract.
  Owes `python3 verification/rtdb/run_area.py primary_walk` with all its controls, `python3 verification/rtdb/check_verus_bindings.py`, a regenerated `census.tsv` with the new trusted function, and `cargo test --locked -p rtdb-value lex_native`, `-p rtdb-format key_bound`, `-p rtdb-format statistics` and `-p rtdb-fold-persisted seek`.
  Nothing was compiled, proved or run.
- refactor(value): the sort order's decisions (family rank, null placement, direction) are verified `rtdb_value::key_order` functions linked to Relational byRank/byAbsence/directed; Relational proves ranked/sorted reflexive and antisymmetric. OrderKey::cmp, Direction::compare_key, compare_row and sql_eq call them.
  Owes Verus `key_order` (new area, baseline + 3 controls), link `--area key_order` (3 theorems, 3 controls), `lake build RTDB.Query.Relational` (risks: `simp` with `Nat.lt_asymm` in `ranked_swap`, the three-way `match` in `sorted`), `cargo test --locked -p rtdb-value key_order order`. Nothing was compiled or run.
- fix(erasure): settle an erase only over the whole scope, read again after the walk.
  Nothing was compiled, proved or run. Owes `cargo test --locked -p rtdb-erasure`, `cargo test --locked -p rtdb-writer --test erasure_suite`, `lake build RTDB.Erase.Answers RTDB.Erase.ForkScope`,
  and the `answer-guard` and `page-successors` shell gates with their mutants (patterns matched by eye only).
- verify(history): a frame header names exactly the recorded decision, by one verified rule for the writer and every opening.
  Nothing was compiled, proved or run. Owes `cargo test --locked -p rtdb-history -p rtdb-log -p rtdb-tx`, `run_area.py header_commitment` with its 3 controls,
  `lake build RTDB.System.Compose.SignedLog`, and the shell gate `frame-commitment` with its mutants in `shell_tests/history.py`.
- fix(changes): an exact erase puts every surviving slice of its row again, in the hosted and the embedded feed, through `rtdb_typed::changes::surviving_slices`.
  Owes `cargo test --locked -p rtdb-typed changes -p rtdb-database adapter_changes -p rtdb-typed-memory -p rtdb-host session_serving`, Verus `after_erase` (baseline + 3 controls), link `--area after_erase` (2 controls), Lean `RTDB.Read.EraseRepair`, and the `version-time` and `sealed-changes` shell gates. Nothing was compiled or run.
- feat(submit)!: a retry whose answer was erased hears that its key was decided (`SubmitReply.answer_erased`, `ReplyVerifier::erased`, `writer_evidence::attests`).
  Owes `python3 verification/rtdb/run_area.py packet_cover` with the controls `erased_undecided` and `erased_overstated`, `lake build RTDB.Log.CommitEvidence`, and `cargo test --locked -p rtdb-adapter-server erased_answer`, `-p rtdb-adapter-server stale_keyed_order`, `-p rtdb-writer a_conditional_erase_withholds_its_branch` and `-p rtdb-writer pipeline::tests::adapter`.
- verify(read): a page ends the chain only with no range left, and an id condition narrows to exactly its keys (`primary_walk` laws 14 to 16, `key_walk::{narrow, leaves_keys, window_end}`).
  Owes `python3 verification/rtdb/run_area.py primary_walk` with all its controls, the `primary-row-page` shell gate with its mutants, and the `key_walk` and `primary` unit tests of `rtdb-typed`.
  Nothing was compiled, proved or run.
- feat(receipts): a keyed request whose original birth ended in a declared loss is answered from the successor, or refused `RetryHistoryLost`.
  Owes `cargo test --locked -p rtdb-value -p rtdb-wire -p rtdb-log -p rtdb-session -p rtdb-host -p rtdb-adapter-api -p rtdb-adapter-server -p rtdb-pgwire -p rtdb-writer` (new: `a_successor_answers_only_the_receipts_that_survived_the_declared_loss`, `a_loss_chain_follows_each_loss_to_a_new_successor_only`), the Verus area `receipt_visibility` with its new control `successor_origin`, the shell test `test_original_receipt_birth_mutants`, and the regeneration of `tools/crate-graph/persisted-names.json` for `retry_history_lost = 162` and `ERROR_KIND_CONFLICT_RETRY_HISTORY_LOST = 193`.
- feat(writer): one token to serve on every path, formed from a fresh claim and a finished replay.
  Nothing was compiled, tested, proved, elaborated or run through a gate. Rule texts, mutants and control texts were matched against the source by a script only.
  Owes `cargo test --locked -p rtdb-log -p rtdb-tx -p rtdb-writer -p rtdb-cell`, first `a_token_forms_only_at_the_claimed_head_and_the_claimed_epoch`, `takeover_replays_coverage_after_the_reply_and_projection_are_lost` and the three tests in `tx/src/replay/visit.rs`,
  the Verus areas `fold`, `segment_boundary`, `restore_spans`, `system_time` and `segment_collection` (`replayed_takeover` and its control `replay_answers_without_its_coverage`), with the new `visit_*` controls in `fold` and `succession_*` controls in `segment_boundary`,
  the link area `writer_recovery`, the Lean module `RTDB.System.Multi.SuccessionTokens` (`claimed_some`, `Replay.state`, `serving_state`),
  the shell gates `boundary-basis`, `funded-clock-range`, `multi-replay`, `registered-retained-roots`, `restore-chain`, `retained-trust-predecessor`, `seat-roll` and `shard-records` with their mutants, `check_inventory.py`, and a regenerated `verification/rtdb/census.tsv`.
  Open: the asynchronous replay loops are outside Verus. That each visited position folded the log's own record is `Committed::fold_entry`, by reading.
- fix(writer): a rebuilt root is refused while one live row is in no file of its own; the walk that read the rows is no longer the evidence.
  Nothing was compiled, proved or run. Owes `cargo test --locked -p rtdb-fold-persisted -p rtdb-writer`, first `a_rebuilt_root_is_refused_when_its_walk_dropped_one_live_row`, Verus `root_cover` (new law `rebuilt_iff`) with its controls, and the shell gate `inherited-restore`.
- fix(catalog): a file descriptor with an unnamed object is refused where a record or a catalog is decoded, and a rebuilt root is refused unless its catalog names exactly the objects stored for it.
  Nothing was compiled, proved or run. Owes the unit tests of `rtdb-catalog` (first `a_file_with_an_unnamed_object_is_refused_rather_than_named_in_part`), `rtdb-erasure` and `rtdb-writer` (`pipeline::fork`).
- refactor(query): word IN, constant truths and boolean columns go through verified truth::within_words, constant_words and compared_words (Relational within_membership, link_membership); SQL name resolution decides each scope through verified rtdb_sql::scoping::scoping (Lean RTDB.Query.Scoping resolve_innermost, link sql_scoping).
  Owes Verus `three_valued` (+2 controls) and new `sql_scoping` (2 controls), link `--area three_valued` (link_membership, +1 control) and `--area sql_scoping` (1 control), Lean build of `RTDB.Query.Relational` and `RTDB.Query.Scoping` (risks: `show` unfolding in `within_present`, `simp only` match reduction in `found_named`), `cargo test --locked -p rtdb-value truth -p rtdb-query-operators vectorized -p rtdb-sql`. Nothing was compiled or run.
- refactor(log): a retained read is one verified value that can only end with an unbroken range (`segment_log/retained/reading.rs`).
  Nothing was compiled, proved or run. Owes `cargo test --locked -p rtdb-log -p rtdb-tx`, `run_area.py fold` with the controls `retained_take_skips`,
  `retained_restart_owes_nothing` and `retained_gap_completes`, `lake build RTDB.Recovery.Tail` (`loaded_of_covers`, `retained_at_head`),
  and the shell gate `multi-replay` with its mutants in `shell_tests/writer.py`.
- feat(read): one signed cut says which database, cut and writer an answer that is not a commit comes from (`adapter-api/src/evidence/{cut,answer}.rs`).
  Nothing was compiled, proved or run. Owes Verus `answer_evidence` (baseline and 8 controls) and a workspace build with warnings denied.
  Owes the tests of `rtdb-adapter-api evidence`, `rtdb-adapter-server` (first `a_signed_cut_names_its_database_and_writer_and_reaches_only_a_committed_cut` and `a_signed_cut_omits_only_the_genesis_of_the_segment_the_caller_holds`),
  `rtdb-database`, `rtdb-conformance`, and in `rtdb-host --test flight` the head read on a node that does not write its database.
  Owes the `certified-read-index`, `seal-evidence` and `global-expectation` shell gates with their mutants, `persisted-names`, and a regenerated `verification/rtdb/census.tsv`.
  No end-to-end test verifies `pending_erase`, `pin_register` or `global_generations` against a served reply under a capability.
- fix(erasure): a released root object goes before any file, and a delayed upload writes no released root. Unexecuted.
  Owes `cargo test -p rtdb-erasure collection` (new: `no_file_goes_before_the_object_of_a_released_root`, `one_pass_deletes_a_released_root_and_then_its_files`), `-p rtdb-fold-persisted durable_roots` (new: `a_released_root_is_not_written_late`), `-p rtdb-writer image_export` and the Lean build of `CrashRecovery`.
  Superseded root objects are now retired at the start of a pass. No proof covers the order of calls in the collector.
- fix(log)!: pin Logkeeper 323ed95452925ee460adc0d0a9383be32b483608 in Rust and Lean, and state every data-pool certificate's Logkeeper access (B29).
  Logkeeper `4dbdd2cc` names a data-pool caller only under `urn:logkeeper:role:writer` or `urn:logkeeper:role:reader` and deletes `Role::Pool` and `Role::Control`: the Logkeeper subject codec now writes `role:writer` for a member and `role:reader` for a follower or analytical reader and refuses a data-pool certificate whose access is missing or other than its role's; the in-memory keepers call as `Role::Writer`, the cell test fixture as writer or reader by the certificate's role, and the owner-feed outsider is a writer of another domain.
  Nothing was compiled or proved. Lock files, lake manifest and crate-graph revision edited by hand (no Logkeeper manifest changed since 6f8d451c0); the Lean changes since 3743879e touch no module RTDB imports.
  Owes `cargo test --locked -p rtdb-identity subject -p rtdb-log -p rtdb-host -p rtdb-acceptance`, `lake build RTDB`, and the Logkeeper source laws under `verification/rtdb/dependencies`.
- feat(writer)!: retry evidence kept below the history floor has a per-database limit, and new client writes wait at it (`Archive::bytes_below`, `evidence_has_room`, `rtdb/evidence-full`).
  Owes the area `retained_watch_ack` with the controls `evidence_limit_inclusive` and `evidence_unlimited`, `lake build RTDB.Writer.LogHeadroom`, and `cargo test --locked -p rtdb-reclaim-ledger seal_archive`, `-p rtdb-writer full_evidence`, `-p rtdb-writer pipeline::tests::log_pressure` and `-p rtdb-writer --test erasure_suite`.
  The seal archive manifest is version 2, so an existing archive does not open.
  Nothing was compiled, proved or run.

- refactor(erasure): the family receipt settles through `receipt::window` and the image review through `retained::Retained`, both with contracts.
  Nothing was compiled, proved or run. Owes Verus `purge_window` and `retained_images` (baselines and 3 controls each; risks: the closed specs of `Retained` across the module boundary, the existential in its loop invariant),
  `lake build RTDB.Erase.Images RTDB.Erase.Review`, `cargo test --locked -p rtdb-erasure`, the `purge-receipt` shell gate with its mutants, and a regenerated `census.tsv`.
  `images_through` still assembles the roots, claims and records itself, so no contract covers the order it reads them in.
- fix(restore, cold): the caps of a restore or fork are dropped by one decision over the live head, its catalog files and its cold archive (`history/settlement/decision.rs`).
  Owes Verus `cap_settlement` (baseline + 5 controls), link `--area cap_settlement` (2 controls), `lake build RTDB.System.Compose.CapSettlement`, a regenerated `census.tsv`,
  `cargo test --locked -p rtdb-fold-persisted settlement -p rtdb-maintenance -p rtdb-writer pipeline`, and the `owned-mask` shell gate with its mutants. Nothing was compiled, proved or run.
- fix(fork): a capped fork's genesis names the persisted census of its cut, and every later record folds over it.
  Owes `cargo test --locked -p rtdb-fold-persisted -p rtdb-tx -p rtdb-writer` and the `frame-commitment` shell gate. Nothing was compiled or run.
- fix(writer): an erase that releases a staged part signs the evidence its record holds, not the evidence it was first decided with.
  Nothing was compiled, proved or run. Owes `cargo test --locked -p rtdb-writer an_erase_that_releases_a_staged_part_signs_the_evidence_it_records`
  and the shell gate `staged-publication` with its mutants in `shell_tests/transaction.py`.

- verify(erasure): an acknowledged erase is hidden from every later view over crash, retry, replacement, recovery and birth (Lean `RTDB.Erase.Lifetime`).
  Nothing was compiled or proved. Owes `lake build RTDB.Erase.Lifetime` (risks: the constructor names in `cases`, the `simp` in `mem_mask`, `rfl` patterns on record literals).
  It has no link area: that each production step is one of its steps is an argument from the source.
- feat(feed): a pool feed page names its start and is stated by the pool signer; `evidence::cut::pool_page` accepts only the reader's next page.
  Nothing was compiled, proved or run. Owes Verus `answer_evidence` (now 4 functions and 10 controls), the tests of `rtdb-adapter-api evidence`, `rtdb-trust trust_roots`,
  `rtdb-adapter-server cell::heads::route` and every `rtdb-host` test that reads a pool feed, the `pool-feed`, `adapter-erase`, `adapter-controls` and `view-cache` shell gates with their mutants and `persisted-names`.
  No test drives a streaming feed under an open pool signer through `pool_page`, nor across a signer rotation.
- fix(cell): record every equivocation before its writer is let go, quarantine a replaced writer's successor only if its history can hold the disputed batch, and make every quarantine resolvable. Nothing was compiled, proved or run.
  Owes Verus `quarantine_bound` (baseline + 11 controls; new `dispute` module and 2 laws), `cargo test --locked -p rtdb-cell -p rtdb-host`, and the `standing`, `terminal-successor`, `drop-deadline`, `route-journal`, `seal-evidence`, `due-report` and `membership` shell gates with their mutants, and a regenerated `census.tsv`.
  Also unrun: `a_clear_accepts_a_cold_head_that_ends_at_the_held_batch_and_no_other`, `an_unnamed_quarantined_database_is_dropped_without_an_order`, `a_quarantined_unnamed_database_is_dropped_by_its_timer`,
  `a_fork_quarantined_after_its_adoption_attaches_and_is_dropped`, `a_fork_quarantined_before_its_move_is_ended_by_its_attach_or_its_expiry`, and `an_ended_forks_placement_frees_its_name_and_lets_its_pool_retire` in `rtdb-cell-records`.
  The Lean link area covers neither `excludes` nor its laws.
- verify(recovery): a root object decodes only from its own encoding, and NativeOpening `Decoded` is the theorem `Decoded.ofCodecs` over the canonical decoders.
  `RootObject::decode` and `checked_root` end with the shared verified `catalog::is_encoding` (re-exported from `catalog/pages/canonical.rs`, no copy). Nothing was compiled or proved.
  Owes `cargo test --locked -p rtdb-fold-persisted durable_roots` (every writer-encoded root object still decodes; risk: an encoder whose output is not a fixed point of decode-then-encode, e.g. a `RootBasis` field normalised on decode), `lake build RTDB.System.Multi.NativeOpening`, Verus `codec` and `root_frame`.
- fix(adapter): the writer-port unary reads and `SubscribeGlobalChanges` leave only under a release and with their closure check or a named reason they owe none.
  Owes a build of `rtdb-database` and `rtdb-adapter-server`, the `cleared` unit tests of `rtdb-database`, the `rtdb-adapter-server` unit tests, the host tests `flight` (global generations) and `session_serving`,
  the shell gates `authz-read-release`, `global-expectation` and `section-coverage` with their mutants, and the release-path export of `verification/authz`.
  Open: a reply relayed from a peer writer carries no relay witness, so the hop that forwards it does not bound its delivery.
  Nothing was compiled, proved or run.
- refactor(adapter): change feed frames, sealed changes pages and sealed reads leave only as `Cleared`, minted by the closure check of their own basis or by a named reason they owe none.
  Owes a build of `rtdb-database`, `rtdb-cell` and `rtdb-adapter-server` (its tests now enable `rtdb-database/test-support`), the unit tests of `rtdb-adapter-server` (`verbs`, `data::adapter`), the host tests `sealed_changes`, `flight` and `noninterference`,
  the shell gates `authz-read-release`, `change-feed`, `sealed-changes`, `owner-archive-passive`, `sub-reader-common-to`, `sub-reader-pin-bound` and `suspension` with their mutants, and the release-path export of `verification/authz` (`ReleasedFrames::cleared` wraps `release`).
  Nothing was compiled, proved or run.
- test(shells): the row expiry, covered slice and float list laws follow the shared timeline and the truth fold.
  Owes the shell gates `row-expiry`, `answer-guard` and `page-exclusion`, with the mutants of the first two; `page-exclusion` has none for this law. Matched as text only.
- fix(session): each frame of a label scoped `rtdb.v1` change page is judged against the erases that followed its read.
  Owes a build of `rtdb-database`, `rtdb-session` and `rtdb-host`, the host tests `held_query_delivery` (one new test, which fails without the fix by reading) and `session_serving`,
  and the shell gates `change-feed` and `queries-filter` with their mutants.
  Nothing was compiled or run.
- refactor(adapter): every unary answer leaves only as `Cleared`: checked, exempt by a named reason (`NoErasable`), or listed as an open gap (`Unjudged`).
  Owes a build of `rtdb-database`, `rtdb-cell` and `rtdb-adapter-server` with their unit tests, the host tests `sealed_changes`, `flight` and `noninterference`,
  the shell gates `authz-read-release`, `fence-actor`, `pending-dues-scope`, `reaction-debt` and `route-journal` with their mutants, and the release-path export of `verification/authz`.
  Nothing was compiled, proved or run.
- fix(cell): armed deadlines, fired deadlines and pool feed row dues list only rows that stand under the family mask in force, and a census confirms its masks last.
  Owes a build of `rtdb-database`, `rtdb-cell` and `rtdb-adapter-server` with their unit tests (new: `head_access::listed_deadlines::tests`, whose fork test fails without the fix by reading),
  the host test `sealed_changes`, and the shell gates `authz-read-release` and `fired-row-dues` with their mutants.
  Unmeasured: the replay a page pays for each distinct fork it lists. Nothing was compiled or run.
- refactor(writer): production code outside the writer reads an `AppliedFrontier` in place of the whole applied head.
  Owes a build of `rtdb-fold-persisted`, `rtdb-writer`, `rtdb-database`, `rtdb-cell` and `rtdb-host` with and without `test-support`, a lock file check, the fork, restore, move and terminal seal suites and the edited shell gates. Nothing was compiled or run.
- fix(data): a writer-port read relayed from a peer leaves under the witness its origin took, at the relaying node and at the cell ingress.
  Owes a build of `rtdb-adapter-server` and `rtdb-host`, the Flight adapter suite (`pool_data_calls_route_many_databases_locally_and_relay_the_write`), the ingress suites and the shell gate `authz-read-release`.
  Unmeasured: the keeper round a relayed reply now waits for. Open: relayed `SubscribeGlobalChanges` pages carry no witness. Nothing was compiled or run.
- fix(session): each frame of a Flight statement on an analytical reader node is judged against the erases that followed its capture.
  Owes a build of `rtdb-cell`, `rtdb-session`, `rtdb-flight-sql` and `rtdb-host`, the unit test `cut_views::tests::cut_views_open_without_a_writer_seat_or_replica_and_refuse_writes`
  (extended with an erase after the capture), the Flight SQL suites and the shell gate `authz-read-release`. No test streams a whole Flight statement across an erase on such a node.
  Whether that node role stays is the owner's decision. Nothing was compiled or run.
- refactor(delivery)!: a transport takes a grant only with the evidence of its closure check, and every statement names its delivery guard.
  Owes a build of `rtdb-query`, `rtdb-resolve`, `rtdb-session`, `rtdb-database`, `rtdb-adapter-server`, `rtdb-native-api`, `rtdb-pgwire`, `rtdb-flight-sql`, `rtdb-sql`, `rtdb-xtql` and `rtdb-host` with their tests,
  the shell gates `authz-read-release`, `change-feed`, `queries-filter`, `decisions-refuse` and `view-cache` with their mutants, and the release-path export of `verification/authz`.
  The evidence for a statement rests on its guard's own check (`HeldQueryDelivery`, `ViewedQueryDelivery`), read but not proved. Nothing was compiled or run.
- verify(read): the walk of an instant series takes every start of its window once. `read/series/step.rs` holds the arithmetic of `candidate` and `select`.
  Owes the new Verus area `series_walk` with its two controls, a build of `rtdb-typed` with its `read::series` unit tests, the shell gate `primary-row-page` with its new series rule and mutants, and a regenerated `census.tsv`.
  Premises, read and not proved: a source answers the nearest unmasked start of the gap it is asked for, and the selection visits each matching address once. Nothing was compiled, proved or run.
- verify(read): a count over an ordered index adds each entry once and is the number of versions that stand at the cut. `section/blocks.rs` holds the block arithmetic of `Section::summarize` and `Section::candidates`.
  Owes the new Verus area `section_blocks` with its three controls, the Lean build of `RTDB.Read.SignedCount`, a build of `rtdb-index` with its `section` and `section::blocks` unit tests, the shell gate `section-coverage` with its mutants, and a regenerated `census.tsv`.
  Premises, read and not proved, are listed in TRACE "Counts over an ordered index". Nothing was compiled, proved or run.
- verify(read): the walk of a unit's rows reports every entry of the unit once (`PRIMARY-WALK-20..22`). `key_walk::{unit_entry, entry_row}` carry the entry's shape and `unit_page` continues with `key_walk::after`.
  Owes Verus `primary_walk` with its new controls `a_unit_entry_drops_a_key_byte` and `a_unit_window_claims_past_its_last`, the shell gates `primary-row-page` and `placed-typed-reads` with their mutants, a regenerated `census.tsv`, the unit tests of `rtdb-typed`, and `rtdb-typed-memory` `memory::tests::a_unit_page_passes_the_windows_that_hold_none_of_its_rows`.
  Premises, read and not proved: a source answers the first visible entries of a range, up to the number asked, and every put of a row with the unit writes its entry. Nothing was compiled, proved or run.
- perf(cell): pages of listed deadlines share the fork replica the node follows, and one page opens at most 8 forks.
  Owes a build of `rtdb-cell-records`, `rtdb-cell`, `rtdb-adapter-server` and `rtdb-host`, the unit tests `head_access::listed_deadlines::tests` (new: `pages_share_one_followed_fork_and_still_see_a_later_erase`, `a_page_opens_a_bounded_number_of_forks_and_names_the_rest`), the host test `sealed_changes`, and the shell gate `fired-row-dues` with its mutants.
  Unmeasured: the first replay of a fork, which its unflushed-log quota bounds, and the replay that follows each change of its head register. Nothing was compiled or run.
  Also owes the Lean build of `RTDB.Erase.StandingSlot`.
- verify(read): an id condition keeps exactly the keys that meet it. `key_walk::{compared, begun}` carry the contracts and `place_range` only names the comparison.
  Owes Verus `primary_walk` with its new controls `an_id_above_starts_at_its_own_key` and `a_prefix_ends_at_its_own_key`, the shell gate `primary-row-page` with its mutants, a regenerated `census.tsv`, and the `key_walk` and `primary` unit tests of `rtdb-typed`.
  Open: that `row_key` is the place's part followed by the id, and the loop over the conjuncts, are read and not proved. Nothing was compiled, proved or run.
- fix(writer)!: a writer that opens a woken segment takes only the image its genesis names, on a basis that verifies.
  Nothing was compiled, tested, proved or run through a gate.
  Owes `cargo test --locked -p rtdb-writer pipeline::tests::seated` (new: `a_wake_opens_only_from_the_image_its_genesis_names`), `cargo test --locked -p rtdb-cell -p rtdb-adapter-server -p rtdb-host`,
  the Verus area `segment_boundary` with the new controls `succession_opens_an_unnamed_image`, `succession_opens_below_the_segment` and `succession_serves_another_opening`, and the shell gate `multi-replay` with its mutants.
- refactor(query): key null equality is verified truth::absent_equality (NullEquality moved to rtdb_value::truth), called by DirectKey::equal, equal_value, Key::equal_at and OrderKey::same_group; Lean RTDB.Query.Operators (projection, key joins, grouping over bags) and two OuterJoin laws.
  Owes Verus `three_valued` (+1 control), link `--area three_valued` (link_absent_equality, +1 control; new mapping `NullEquality`, import `RTDB.Query.Operators`), Lean build of `RTDB.Query.Operators` and `RTDB.Query.OuterJoin` (risks: `simp [h, ih]` normal forms in `select_project` and `place_size`, `List.mem_flatMap` name), `cargo test --locked -p rtdb-value -p rtdb-query-operators keys`. Nothing was compiled or run.
- fix(writer): a grant is strictly after every erase the lineage chain issued and this database holds.
  Nothing was compiled, proved or run. Owes Verus `system_time` with its `omit_inherited_erase` control, the shell gates `witnessed-assignment` and `n1-idle-floor` with their mutants,
  and the tests of `rtdb-fold-core`, `rtdb-fold-persisted` and the `rtdb-writer` erasure suite.
- fix(restore): two wrong answers after a restore or a fork. Unexecuted.
  A rewrite of a capped historical file kept its old date, so later reads skipped a row the cap had made current again.
  A filtered fork kept its parent's cold archive, which held rows outside its filter. An imported database kept its source's archive without the caps.
  Owes `cargo test -p rtdb-maintenance`, `-p rtdb-writer` fork, filtered and import suites, and one end-to-end restore test with a cold manifest. None exists yet.
- fix(erasure): a rewrite refuses an ancestor's ledger that has entries and no masking mark, as every read does.
  Nothing was compiled or run. Owes the tests of `rtdb-erase-ledger` (`an_ancestors_entry_past_its_mark_counts_for_no_rewrite` now covers it).
- fix(maintenance): a rewrite publishes only when it accounts for every row its inputs record.
  Nothing was compiled or run. Owes the tests of `rtdb-maintenance` (new in `compact::account`, and `merge` now counts), a run of compaction on flushed, forked, masked and cold files to show that each file's recorded row count is the count of its pages, Lean `RTDB.Repr.Account`, Verus `compaction_step` with the controls `prune_without_a_horizon`, `lose_a_row_for_no_reason` and `skip_a_page`, and the link control `superseded_rows_do_not_count`.
- verify(read): `RTDB.Read.FileReach` says that a read opens every file and page that holds a current row.
  Nothing was checked. Owes Lean `RTDB.Read.FileReach` with its axiom report, Verus `dated_file` with the new controls `a_stale_page_brings_no_other_page` and `a_page_past_one_time_is_skipped`, and the link `dated_file` with its control.
- fix(maintenance): a slot rewrite gets an epoch above its base and is admitted as a cap rewrite, and the masking marks are a required argument of `DomainJobs::new`.
  Nothing was compiled or run. Owes the tests of `rtdb-maintenance` (new: `the_publication_of_a_slots_rewrite_is_a_cap_rewrite`), and a build of `rtdb-host`, `rtdb-writer`, `rtdb-cell` and `rtdb-adapter-server` with their tests.
- fix(scan): a filtered SQL scan no longer reads a page past its date without the page that superseded its rows.
  Nothing was compiled or run. Owes the tests of `rtdb-format` (new in `trie_contracts`: `a_page_past_its_date_is_never_read_without_the_page_that_superseded_it`, `two_pages_past_their_dates_bring_the_page_of_the_deletion_only_when_they_are_read`, `a_filtered_selection_answers_as_a_read_of_every_page`), `rtdb-catalog`, `rtdb-query-scan` and `rtdb-query`.
- fix(maintenance): the merge itself refuses to copy a date from a capped file (`compact/kept_date.rs`), whatever job names it.
  Nothing was compiled, proved or run. Owes Verus `compaction_step` with its new control `copy_a_capped_date`, `cargo test -p rtdb-maintenance layout_preserves_stored_recency` and
  `cargo test -p rtdb-writer made_current_again`: the two end-to-end tests of the dated file, after a restore and after a fork below its root.
- fix(identity)!: control, ingress and keeper are kinds of their own, and no process is a writing member by default.
  Owes `cargo test --locked -p rtdb-identity -p rtdb-identity-aws -p rtdb-cell-records -p rtdb-cell-membership -p rtdb-cell -p rtdb-host` and the shell gates `cell-ingress`, `founder-authority`, `membership`, `remote-port` and `keeper-zone-issuance` with their mutants.
  Nothing was compiled or run.
- fix(terraform): the key buckets admit a put without encryption headers, as the data buckets do; before, their policy denied every key-home put.
  Nothing was planned, applied or run. Owes `terraform -chdir=aws/terraform/rtdb-cell init -backend=false`, `validate` and `test` (new run `every_storage_bucket_admits_a_put_that_takes_its_default_encryption`), `terraform fmt -check`, and one header-less conditional put against real S3 under the applied policy.
- refactor(cell): every seat seal needs a `SealOver`, which only a verified check of the writer evidence constructs, and a fork refuses a quarantined parent. Nothing was compiled, proved or run.
  Owes Verus `seat_ownership` (now 14 controls), `cargo test --locked -p rtdb-cell`, and the `membership`, `inherited-restore`, `suspension`, `standing`, `tenure-fences` and `terminal-successor` shell gates with their mutants.
  A fork of a quarantined parent is tested by `a_quarantined_parent_is_not_forked` (unrun).
- fix(feed): a pool watch page names the databases whose fired row deadlines it does not list in full.
  Nothing was compiled or run. Owes the `rtdb-cell` row deadline tests, `rtdb-adapter-server`, the shell gate `fired-row-dues` and the persisted-name snapshot check, whose one new line was written by hand.
- verify(sql-ident): quoted identifiers are written and read by verified rtdb_sql_ident::quoting::quote and read_quoted, and Verus round_trip proves a quoted identifier reads back; quote_ident and parse_qualified use them.
  Owes Verus `sql_ident` (new area, baseline + 3 controls; risks: `escaped` fuel in `escaped_push`, the `continued` invariant in `read_quoted`), `cargo test --locked -p rtdb-sql-ident -p rtdb-lang`. Nothing was compiled or run. The unquoted path of the round trip remains a unit test.
- fix(recovery): a regional replacement starts with no staged publication, and a Publish it cannot place says that the history was lost.
  Nothing was compiled, proved or run. Owes `cargo test --locked -p rtdb-fold-persisted fork_child -p rtdb-writer publication`, first `a_replacement_names_no_staged_publication_of_its_source`
  and `a_loss_successor_does_not_say_that_an_unknown_publication_was_not_applied`.
  Open: no function makes the replaced source's own objects unreadable. Its staged payload keys are retired by its writer (`retire_staged_payload_keys`), its disposal (`retire_disposed_payloads`) or an in-Cell loss (`Collector::retire_unheld_lost_payloads`),
  each over the source's own storage domain. After a regional replacement none of them is driven, and `ErasePlan` with `frames::lost_databases` in the replacement sees its own domain only. An erase the source still owed at the cut, or one ordered later in the replacement, therefore leaves the source's staged parts and files under live source keys.
- verify(log): every run of the ideal keepers from the initial state is a Timeline (`Timeline.ofSteps`, `Numbered.next`), and every Moves trace gives one over its keeper states (`Timeline.ofMoves`), for Bijection's `LogRun`.
  Nothing was proved. Owes `lake build RTDB.Log.Logkeeper RTDB.System.Compose.LogkeeperJournal`. Risks: `cases step` naming the pre-state `a`, the `(same rfl).elim` arms (every Step constructor other than `sealTo .hot` and `wake` must keep `installed` definitionally), `show` through `extendNewEpoch`'s `let`, and defeq of `numberedRun` at `t + 1` in `Timeline.ofHistory`'s step argument.
- fix(terraform): the serving recovery bucket admits a put without encryption headers, by the storage buckets' rule.
  Nothing was planned, applied or run. Owes the `rtdb-cell` module checks named above; run `every_node_of_a_shipping_cell_seals_into_its_encrypted_serving_bucket` holds the new assertion.
- refactor(catalog)!: no table records a last write, and `Decision::HorizonUnflushed` is gone. No fold ever set the last write apart from the flushed version, so neither decided anything.
  The top page is format 30 and the fold encoder 3; stored databases must be reset.
  Nothing was compiled, proved or run. Owes `cargo test --locked -p rtdb-catalog -p rtdb-fold-persisted -p rtdb-maintenance -p rtdb-writer`, the `image-frontier` shell gate with its mutants,
  Verus `fold_encoder`, and `lake build` of `RTDB.Repr.Flush`, `RTDB.Repr.HomeFlush`, `RTDB.Repr.Catalog.Bounded`, `RTDB.System.Multi.GuardedClock`, `RTDB.System.Multi.ExplicitCompaction` and `RTDB.System.Multi.AdvanceRoot`.
  The writer does not itself check a worker's pruning certificate against the floor of the root it was planned from: it trusts the planner.
- fix(cell): a held seat stops answering once its head is quarantined, a quarantined head is never rolled, and a withdrawn member never advertises again. Nothing was compiled, proved or run.
  Owes Verus `seat_ownership` (`confirm` now takes the observed version), `cargo test --locked -p rtdb-cell -p rtdb-cell-membership` and `-p rtdb-host --test cell` (new: `a_takeover_decided_before_a_quarantine_never_erases_it`, `a_wake_never_accepts_over_a_held_seat_whose_head_is_quarantined`),
  and the `membership`, `standing`, `tenure-fences` and `multi-replay` shell gates with their mutants. A mark during a roll is tested by `a_mark_that_lands_during_a_roll_refuses_it_and_stays_resolvable` (unrun).
- fix(typed-memory): a guard over rows a pending ancestor erase masks has no evidence that they are unchanged.
  Nothing was compiled or run. Owes the `rtdb-typed-memory` suite, the `rtdb-tx` guard tests and the shell gate `version-time`. No hosted test covers a guard pinned by id beside an inherited erase.
- refactor(tx): a recorded decision and its body are one value, `RecordedDecision`, and `encode_decided` signs and seals it; `commitment` is applied to the record's own binding, key and outcome in transact/stated.rs.
  Owes Verus `header_commitment` (+3 controls) and `retained_watch_ack` (stub renamed), `cargo test --locked -p rtdb-tx -p rtdb-writer`, and the shell gates window-pending, timed-global, group-commit, staged-publication, dated-unit-frame, row-deadline-head, suspension and shard-clock with their mutants. Nothing was compiled or run.
- fix(fork, recovery, cold): a rebuilt root names no archived run of the state it was rebuilt from (`DbHead::rebuilt`).
  Nothing was compiled, proved or run. Owes `cargo test --locked -p rtdb-fold-persisted catalog::pages -p rtdb-writer pipeline`, first `a_filtered_fork_holds_the_archived_versions_it_selects_and_no_other`, and the `inherited-restore` shell gate with its mutants.
  Open: nothing in production removes a cold manifest from a head (`ColdArchiveIndex::retire_compartment` has only test callers), so the cap of a restore over an archive, and a fork's parent edge, last until a root is rebuilt. A job that rewrites the archive under its cap would end them.
- verify(format): a dated file is skipped only when no version in it can answer. Unexecuted.
  Owes the `dated_file` area with its two controls, the Lean build of `RTDB.Read.DatedFile`, and `cargo test -p rtdb-format persistence statistics metadata`.
  A column that holds both lists and sets pruned pages by its lists alone. It now prunes nothing (`a_column_of_lists_and_sets_has_no_one_element_summary`).
- verify(recovery): the step a recovery walk takes is one function under contract, and a root object is read back before it is stored. Unexecuted.
  Owes the `recovery_tail` area with `a_root_below_the_walk_is_opened`, the `compaction_step` area with `a_closed_cell_is_never_read`, and `cargo test -p rtdb-writer recovery`, `-p rtdb-fold-persisted durable_roots` and `-p rtdb-maintenance route`.
  A birth root object ends with a digest over its database, root and basis. It detects damage and a foreign birth. A
  replacement by someone who can write the bucket and computes the digest again is not detected and stays under X-8.
- fix(typed-memory): an embedded member's purge refunds the bounds of its own erased rows.
  Nothing was compiled or run. Owes the `rtdb-typed-memory` suite with `vopr_tree`.
- fix(tx)!: a log that starts at its first position with no published root opens only from its stored birth root; an absent one is refused, and an empty birth's window, census and lost predecessor are kept on that path.
  Owes Verus `codec` (+controls `birth_foreign`, `birth_lost`), `cargo test --locked -p rtdb-tx -p rtdb-writer -p rtdb-database -p rtdb-cell` (new: `a_log_whose_birth_root_is_lost_is_refused_rather_than_opened_as_new`; a fixture that opens a log without a birth object now fails). Nothing was compiled or run.
- fix(writer): an erase no longer waits at the kept evidence limit; it has a counted reserve that no other write spends (`spent_past_limit`, `LogAppend::Erasure`).
  Owes the area `retained_watch_ack` with the controls `evidence_reserve_for_any_write` and `evidence_reserve_unbounded`, `lake build RTDB.Writer.LogHeadroom`, and `cargo test --locked -p rtdb-writer full_evidence`, `-p rtdb-writer log_headroom` and `-p rtdb-writer pipeline::tests::log_pressure`.
  Nothing was compiled, proved or run.
- refactor(cell): one verified file, `cell/src/lifecycle/succession.rs`, decides where a head leaves an act, how it may end, what a declared loss does and how a pool move settles. Nothing was compiled, proved or run.
  Owes Verus `seat_ownership` (now 19 controls, 7 new laws), `lake build RTDB.System.Multi.SeatOwnership` (`install` takes the observed version), its link area, `cargo test --locked -p rtdb-cell`, the `terminal-successor` and `standing` shell gates with their mutants, and a regenerated `census.tsv`.
  `RTDB.System.Multi.SeatOwnership` does not state these decisions: Logkeeper's seal order carries the pool-move and End steps.
- refactor(cell): `require_rebuildable` gives out `Rebuildable`, which a fork, a prepared fork, a restore and a declared loss need for their first effect; a declared loss now checks the class before it settles an earlier resume.
  Owes Verus `rebuildable` (new area, 2 controls), `cargo test --locked -p rtdb-cell-records -p rtdb-cell -p rtdb-host`, and the shell gate suspension. Nothing was compiled or run.
- fix(writer): a parked restore's marker follows every inherited erase, and either restore rebuilds its census and row deadlines under the lineage masks.
  Nothing was compiled or run. Owes the shell gate `hosted-history-basis` with its mutants and the `rtdb-writer` erasure suite.

- fix(log)!: pin Logkeeper c8d4b69c8c8d7df7d8672c5882f25b5daa5e6512 in Rust and Lean, without the keepers' trim request.
  Owes `cargo test --locked -p rtdb-log -p rtdb-writer -p rtdb-reclaim-ledger -p rtdb-cell -p rtdb-host -p rtdb-adapter-server`, `lake build RTDB`, and `python3 tools/crate-graph/persisted.py` against the new snapshot.
  Segment wire 0xD0 and keeper store version 19 open no earlier media, so every keeper needs empty media and pools and keepers must run this revision together.
  Logkeeper's plaintext tree laws now assume injectivity only over the inputs a run hashed. The RTDB archive and position proofs were ported by reading: `lake build RTDB.System.Multi.RetirementA RTDB.System.Multi.RewriteArchive RTDB.System.Multi.Logkeeper` is the first check to run.
- fix(read): a row starts where an archived newer version ended, and every reader folds a row's versions through one verified timeline.
  Before, a read of a past-bounded window left closed an archived run whose version bounds a shown row's start, so the row was reported from too early an instant, and an index page could drop or repeat it.
  Owes Verus `visible_slices` (new area, 6 controls; risks: `join` and the `uncovered` loop invariant in `coverage.rs`), and the unit tests of `rtdb-index`, `rtdb-typed`, `rtdb-tx`, `rtdb-catalog`, `rtdb-fold-persisted` (new: `a_row_starts_where_an_archived_newer_version_ended`) and `rtdb-database`.
  Nothing was compiled, proved or run.
- verify(replay): root naming (`names`), the two-root rotation (`rotate`), the trim of the older root (`keeps_older`) and the journalled-publication test (`journals`) are the verified `tx/src/replay/roots.rs`; the Lean reclamation placement is production's `root_name` (`HistoryReclamation.rootPlacement`, `fromRoots`), so `PublicationCycle.Path.publish` takes only the catalog space.
  Nothing was compiled or proved. Owes `cargo check -p rtdb-tx` and `cargo test -p rtdb-tx --test boundary_republish`, Verus `fold` baseline plus controls `roots_*` (5), `lake build RTDB.System.Multi.HistoryReclamation RTDB.System.Multi.PublicationCycle`.
- verify(evidence): a reply's verdict is one contracted function, `writer_evidence::check`, whose answers are those of Bijection's Lean `ReplyEvidence.check`.
  Owes the dependency area `packet_cover` with its ten new controls (`reply_other_time`, `reply_no_batch`, `reply_other_database`, `writer_uncertified`, `writer_other_cell`, `writer_other_database`, `check_uncertified`, `check_unshown_original`, `check_overstated`, `check_other_decision`), and `cargo test --locked -p rtdb-history`, `-p rtdb-adapter-api evidence` and `-p rtdb-adapter-server verbs`.
  Nothing was compiled, proved or run. Risks: the nested existentials in the contract of `check`, and slice and array equality in `admit_segment` and `at_cut`.
- fix(recovery, erasure): a recovery image claims no issuer mark, and `import_image` masks what it writes under every closure of the family and owes each from birth.
  Nothing was compiled, proved or run. Owes the `family_head` tests of `rtdb-keys`, `pipeline::fork` of `rtdb-writer`, `region_recovery` of `rtdb-cell` and the `rtdb-erase-ledger` tests, first `a_replacement_writes_no_cell_that_an_unpurged_erase_closed`, and the `recovery-certificate` shell gate.
- fix(database): a change page reports each valid instant of an entity once per batch, by the last write covering it.
  Nothing was compiled or run. Owes the tests of `rtdb-database` and `rtdb-session`.
- refactor(writer): the seat's `Ack` step reads its serving epoch off the occupant's credential (`Phase::serving_epoch`), which `acknowledge_publication` hands to `Confirmed::acknowledge` in place of the speculation's own writer epoch.
  Nothing was compiled or proved. Owes `cargo check -p rtdb-writer`, Verus `retained_watch_ack` baseline plus `seat_ack_off_the_credential`, shell rule `multi-replay` (rebound, direct regex match only).
- refactor(typed): an absent or unchanged guard passes only on a verified composition of what the predecessor showed.
  Owes Verus `adapter_submit_judge` (3 new controls; risk: the closure triggers in `any_matches` and `first_change`) and `receipt_visibility`, which mounts the same file, the shell gates `adapter-judge-step`, `row-expiry` and `decisions-refuse` with their mutants, and the unit tests of `rtdb-typed`, `rtdb-typed-memory` and `rtdb-tx`.
  Nothing was compiled, proved or run.
- refactor(tx): the receipt lookup is refined to `RTDB.Core.DecidedOnce`. `retained::selected_row` answers absence only from an empty row at the head's own cut, and `inherited_bound` raises the bound a fork or a declared loss passes on.
  Owes Verus `decided_once` (new area, 4 controls), `receipt_visibility`, `receipt_lifetime` and `retry_identity` (shared files), Lean `RTDB.Core.DecidedOnce` (comment only), `cargo test --locked -p rtdb-tx -p rtdb-fold-persisted -p rtdb-writer`. Nothing was compiled or run.
- verify(recovery): `Protected`'s masking fields (`raised`, `bounded`, `park`) come from the writer's `admits_masking` decision in `durable_roots::ColdImage::of` (`NativeOpening.ColdImageAdmits`, `Protected.ofColdImage`).
  Nothing was proved. Owes `lake build RTDB.System.Multi.NativeOpening`.
- fix(recovery, cold): an export ships the cold archive, from the roots and from the suffix records that install a manifest.
  Nothing was compiled, proved or run. Owes the `image_export` and `pipeline::fork::import` tests of `rtdb-writer`, first `an_image_ships_the_archive_and_its_replacement_holds_every_archived_version`, the `rtdb-erasure` collection tests and the `recovery-certificate` shell gate. The export closure has a source rule and no Verus contract: its body reads streams and storage.
- refactor(value)!: one comparison semantics for every family (774c88df3b). URIs order by the normal form of their equality (`UriParts::compare`); a local time beside an instant compares by its session-zone place for `=` too (`compare_operand`, `compare_scalar` deleted). Nothing was compiled, proved or run.
  Owes `lake build RTDB.Query.Relational` (`via_eq`, `own_equality_breaks_eq_le_ge`, `shared_instant_is_no_order`), `cargo test --locked -p rtdb-value order uri`, `-p rtdb-lang`, `-p rtdb-query-operators`, `-p rtdb-sql --test uri`.
- refactor(value): the order within each scalar family is verified `rtdb_value::scalar_order` (`integers`, `bools`, `then`) linked to `Relational.byValue`, `boolOrder`, `Ordering.then`; byte families use `lex_native::compare`. Nothing was compiled, proved or run.
  Owes Verus `scalar_order` (new area, 3 controls), link `--area scalar_order` (3 theorems, 3 controls), `lake build RTDB.Query.Relational` (`byValue_swap`, `contracted_swap`), `cargo test --locked -p rtdb-value scalar_order order`.
- refactor(writer): a fresh read answers only when a verified step finds the round's head applied, also after a catch-up.
  Owes Verus `fresh_cut` (new area, 3 controls), `cargo test --locked -p rtdb-writer` (new: `a_database_answers_only_from_a_prefix_that_holds_the_head`), and the shell gates `seat-roll`, `erased-units` and `certified-read-index` with their mutants.
  Nothing was compiled, proved or run.
- fix(maintenance): a rewrite applies an ancestor's erase only once its masking mark covers it, as reads do, and the writer refuses a job that applied more (`PublicationAdmission::Uncounted`).
  Nothing was compiled or run. Owes the tests of `rtdb-fold-core`, `rtdb-erase-ledger` (new: `an_ancestors_entry_past_its_mark_counts_for_no_rewrite`), `rtdb-maintenance` and the `rtdb-writer` erasure suite.
- verify(spine): RTDB.Writer.Port.TenureKind merged into RTDB.Core.TenureKind; root_frame, restore_spans and page_reach name the attached laws they refine.
  Nothing was proved. Owes the Lean build of RTDB.Writer.Policy and the importers of RTDB.Writer.Port.
- verify(read): state what a served page says, `RTDB.Read.ServedPage`, and list each step of a read with what is still taken by reading.
  Owes the Lean target `RTDB.Read.ServedPage` (risk: the `simp only [primaryAt, ...]` rewrite under `Option.getD`, and `decide` in the two controls). Nothing was proved.
- feat(writer): a file record is appended only from `Publishable<FileRecords>`, formed beside the objects put for it or found at the provider for a worker's record; `append_sections`, `append_section_group`, `append_restore` and the row-deadline append refuse a raw one. The comparison of live rows with a rebuilt file is `lacking`, and of names `all_stored` and `names_agree`.
  Owes Verus `root_cover` (3 new laws, 4 new controls), `cargo test --locked -p rtdb-fold-persisted -p rtdb-writer -p rtdb-host` (new: `a_record_is_encoded_only_beside_the_objects_it_names`, `a_workers_record_is_refused_once_one_of_its_objects_is_gone`, `a_derived_job_whose_object_was_collected_appends_nothing`), and the shell gates `erasure-removal`, `inherited-restore`, `native-decisions`, `owner-catalog-maintenance`, `page-successors`, `shard-flush-erasure` and `staged-publication` with their mutants (matched by text only).
  Nothing was compiled, proved or run for this change.
- feat(reclaim)!: pin Logkeeper 2c26ad799a3ecc982450cf9513d8ee9e65a13b57 in Rust, and forget an ended database only after its keepers gave up every segment.
  Owes `cargo test --locked -p rtdb-log -p rtdb-reclaim-ledger -p rtdb-erasure -p rtdb-cell -p rtdb-writer -p rtdb-host -p rtdb-adapter-server -p rtdb-acceptance` (changed: `a_dropped_parent_is_reclaimed_around_what_its_live_fork_child_still_reads`; new: `an_ended_database_is_forgotten_only_after_its_keys_and_its_keepers`), a locked resolve of `bench/Cargo.lock`, and the Verus area `reclaim_kernel` with the new control `database_forgotten_while_keepers_owe`.
  Owes `terraform fmt`, `validate` and `test` for `aws/terraform/rtdb-cell` and its `keeper-fleet`, and `keeper-fleet/tests/identity.sh`. No keeper has asked a live key bucket: a `HeadObject` with only `s3:GetObject` on `keys/<domain>/db/*/seg/*` and no KMS permission is to be observed in staging, in both regions.
  The Lean package moved to the same revision in the later commit "pin Logkeeper 2c26ad79 in Lean".
  `NotFound` settles a member and is unsigned, so a replacement store under the same keeper identity could give it; no proof covers that, nor the removal of the bytes on a disk.
  Owes the shell gates `floor-evidence`, `restorable-floor` and `shard-disposal` with their mutants, whose patterns follow the new code.
  This pin also changes every `keyhome::seal` envelope, segment keys to format 5: an existing key home cannot be opened, so each environment has to be reset with it.
  Lock files edited by hand. Nothing was compiled, proved or run.

- fix(typed-memory): a member settles the ancestor erases it owes before it decides a write (`MemoryDatabase::resolve_before_write`), so a write over an erased row refunds the bound that row held. The pending-erase evidence in `PredecessorView` is deleted.
  Unrun: `a_write_settles_a_pending_ancestor_erase_before_it_judges_its_guards`, the overwrite case of `a_member_purge_refunds_the_bound_of_its_own_rows_alone`, and the tree explorer in `typed-memory/tests/vopr_tree.rs` with its modelled resolution cut.
- fix(database, typed-memory): an erase that leaves no label of a row ends a label-scoped feed over it as incomplete history. Both feeds passed it in silence, so the reader kept the erased row.
  Unrun: `an_erase_that_leaves_no_label_ends_a_label_scoped_feed_instead_of_passing_in_silence` and `a_scoped_feed_refuses_an_erase_of_a_row_it_can_no_longer_prove_readable`.
- fix(cell,writer): make an equivocation durable before the writer answers a write of the refused batch, and report a fork the writer's own recovery or roll reads. Nothing was compiled, proved or run.
  Owes `cargo test --locked -p rtdb-writer -p rtdb-cell -p rtdb-host` (new: `an_equivocation_is_recorded_before_the_refused_write_is_answered`, `the_writers_recorder_marks_the_head_before_the_writer_answers`, `a_report_the_writer_recorded_is_never_recorded_again`), and the `inherited-restore`, `terminal-successor`, `group-commit` and `seat-roll` shell gates with their mutants.
  A fork read by `recover_append` or a roll is tested by `a_fork_read_by_the_writers_own_recovery_or_roll_is_recorded_before_it_answers` (unrun). A crash before the record, or an outage longer than the 5 s wait followed by a crash, still loses the evidence: only a keeper that stores its refusal closes that.
  A fork that another node reads while it fences for a wake or a failover is refused and not marked.
- refactor(log): the seat sends only sealed frames. `SealedRecord` is made from an encoded `StoredFrame`, and `SealedRows`, `SealedGroup` and `Claimed` carry it to `Seat::send_on`. Raw records need `test-fixtures`.
  Owes the build of every crate that depends on `rtdb-log` with and without `test-fixtures`, `cargo test --locked -p rtdb-log -p rtdb-writer -p rtdb-host -p rtdb-adapter-server`, dependency areas `append_groups` and `packet_cover`, and the shell gates `append-witness`, `seat-roll` and `frame-commitment` with their mutants. Nothing was compiled, proved or run.
- refactor(query): hash join null extension decided by verified `join_sides` (`keeps_probe`, `tracks_build`, `extends_probe`) linked to `OuterJoin`; residual join keys fold through `truth::and`/`absent_equality`; groups hash URIs by normal form and both zeros alike (raw-hash URI gate deleted). Nothing was compiled, proved or run.
  Owes Verus `join_sides` (3 controls), link `--area join_sides` (3 theorems, 3 controls), `lake build RTDB.Query.OuterJoin` (`probe_output_is_match`, `left_probe_is_left_join`), `cargo test --locked -p rtdb-query-operators keys batch_join`, `-p rtdb-query --test join_keys`, `-p rtdb-sql --test uri`.

- fix(log): refuse every wake, roll, takeover, park and private restore over a quarantined head, Hot or Cold, at the register (`scoped_head::ownership::held_back`), and compare a head with a seat only through `Named` and `HeldTenure`.
  Owes Verus `seat_ownership` (new module `ownership`, 5 new laws, 5 new controls and 4 changed ones), link `--area seat_ownership` (3 new theorems and controls, 3 changed), `lake build RTDB.System.Multi.Succession RTDB.System.Multi.SeatOwnership RTDB.System.WriterReplacement`,
  the shell gates `control-writer`, `inherited-restore`, `multi-replay`, `restore-chain`, `scoped-delivery`, `seal-evidence`, `seat-roll`, `suspension` and `terminal-successor` with their mutants (matched by text only),
  and `cargo test --locked -p rtdb-log no_seal_but_a_resolution_passes_a_quarantined_head`, `-p rtdb-writer a_roll_for_space_of_a_quarantined_head` and `-p rtdb-cell-records standing`, and the full suites of those crates and `rtdb-cell`.
  `commit_head` takes for a seal only a `Replaced`, which `release` forms from the object the write names (`scoped_head/replaced.rs`).
  Nothing was compiled, proved or run.
- refactor(tx)!: a decision and the rows staged from it are one value from staging to promotion.
  Nothing was compiled or run. Owes a workspace build with warnings denied and `cargo test --locked -p rtdb-tx -p rtdb-writer`, first every user of `adopt_and_replay` in `transact::tests`,
  which now replays the decoded entry and compares all staged tables, `adoption_rejects_a_time_or_metadata_from_a_competing_grant`, `judged::tests` and the rebinding comparisons in `speculation::tests`.
  Owes Verus `retained_watch_ack` (baseline and all controls, 4 of them new; risks: the `uninterp` relation `staged_from`, field writes under the type invariant in `Judged::settle`, `FnOnce` contracts over `Result` and `Option`),
  and the shell gate with `authz-ordered-admission`, `binding-copy-vacancy`, `funded-clock-range`, `group-commit`, `multi-replay`, `native-decisions`, `receipt-handoff`, `retained-trust-predecessor`, `window-pending` and `xact-grouped`.
  The census is not regenerated.
- test(writer): a settled erase is never served from its outdated receipt row. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-writer --lib a_settled_erase_is_never_served_from_its_outdated_receipt_row`, `a_failed_control_after_a_witness_withdraws_only_the_writer`
  (its call did not follow the changed signature of `acknowledge_publication` and could not compile since 023a6a78), and the shell gates `fold-meta` and `multi-replay`.
- verify(sql-ident): the unquoted path of `parse_qualified`, `fold_unquoted_ident` and `is_unquoted_identifier` runs on verified `sql_ident::unquoted` (`skip_spaces`, `part_end`, `trim_end`, `admits`, `fold`, `simple`, proof `simple_reads_back`). Whitespace around a part is now SQL whitespace (ASCII), not Unicode White_Space. Nothing was compiled, proved or run.
  Owes Verus `sql_ident` (second module `unquoted`, 4 new controls), `cargo test --locked -p rtdb-sql-ident`, `-p rtdb-sql` (callers of `parse_qualified`).
- refactor(writer): a root's `chain` comes from `FrameChain::covering` at the root's own cut, so it is the seed linked over every frame below it.
  Owes Verus `fold` (10 new required functions, 3 new controls; risk: `linked_frames` and the length arithmetic of `extended`), Lean `RTDB.Multi.RootChain` (comment only), shell gate `root-chain` with its mutants, and `cargo test --locked -p rtdb-writer`. Nothing was compiled, proved or run.
- proof(compose): the Logkeeper witness run holds for every chain digest and genesis value, and `checkpoint_covers` names injectivity as its premise. Nothing was compiled or proved.
  Owes `lake build RTDB` in `verification/rtdb`.
- fix(verification): pin Logkeeper 2c26ad79 in Lean, and restate the source laws whose Logkeeper text moved. Nothing was compiled, proved or run.
  Owes `lake build RTDB` in `verification/rtdb`, `python3 dev/check-logkeeper-pin.py`, and the `logkeeper-frame-commitment`, `logkeeper-seat-roll` and `logkeeper-restorable-floor` dependency gates with their mutants against that Logkeeper source.
  The patterns and mutants were only matched as text against that revision. No RTDB Lean law changed for the pin: by diff, the Logkeeper modules it imports gained theorems and comments, and one stronger constructor that RTDB does not use.

- fix(lineage): a finished disposal leaves the database's lineage manifest as a permanent tombstone, and a birth asks whether a disposal was ever admitted, not whether its temporary tombstone is still there.
  Unrun: `an_id_whose_disposal_finished_is_never_born_again`, the `placed-ever` shell and its mutants in `shell_tests/storage.py`.
- verify(evidence): a decision commitment binds every field it is given. `encoding` has a contract stating its whole byte layout, linked to the Lean grammar `RTDB.Transaction.DecisionEncoding`.
  Owes `lake build RTDB.Transaction.DecisionEncoding`, the new Verus area `decision_encoding` (9 controls), the new link area of the same name (`python3 verification/rtdb/link/run.py --area decision_encoding`, 5 controls), the areas `header_commitment` and `retained_watch_ack`, and `cargo test --locked -p rtdb-typed decision`. The bytes hashed are meant to be unchanged.
  Nothing was compiled, proved or run. Risks: termination of `payload` and `put_value` through a list and a record, the sequence equality at the end of `encoding`, and the mutual recursion of `Value.sep`.

- verify(read): a held head lease covers every acknowledged commit (`RTDB.Read.HeadLease`), and `confirm_leased` answers through verified `leased`.
  Owes the Lean build of `RTDB.Read.HeadLease` with its axiom audit, Verus `fresh_cut` with its new control `a_lapsed_lease_answers`, the `certified-read-index` shell gate with its mutants, and the `rtdb-writer` tests of leased reads.
  Nothing was compiled, proved or run.
- feat(evidence): `ReplyVerifier::unrecorded` names what RTDB says in an answer no record holds (`UnrecordedAnswer`) and refuses a recorded answer stripped of its proof.
  Owes `cargo test --locked -p rtdb-adapter-server an_answer_without_a_record_is_named_as_rtdbs_word_and_a_stripped_record_is_not`. Nothing was compiled or run.
- feat(writer): a root record is appended only by `append_root_record`, from `Publishable<RootPublish>`; the manifest an offload or a cold succession installs is found and compared before the append (`InStore::find`); an upload whose sealed file changed on the local disk is refused by the uploader.
  Owes `cargo test --locked -p rtdb-catalog -p rtdb-unit-store -p rtdb-fold-persisted -p rtdb-maintenance -p rtdb-writer`, Verus `root_cover`, and the shell gates `native-decisions`, `owner-catalog-maintenance`, `page-successors`, `registered-retained-roots` and `staged-publication` with their mutants (matched by text only). Nothing was compiled, proved or run for these three changes.
- refactor(plan): one-sided selection pushdown below joins gated on verified `join_push::pushes_into` (from `Preserved`), linked to Lean `OuterJoin.pushesInto`; new Lean `select_pushes_into_carried`, `left_join_carries`, `pushes_into_left`. Semi and anti joins now also admit a right-side move (unreachable: their output holds no right column). Nothing was compiled, proved or run.
  Owes Verus `join_push` (3 controls), link `--area join_push` (2 theorems, 3 controls), `lake build RTDB.Query.OuterJoin`, `cargo test --locked -p rtdb-plan` (optimize, join_push).
- fix(log): pin Logkeeper dbda2a60 in Rust, Lean and the keeper fleet (from 2c26ad79: additive page-row and signed-commit contracts, D_SEG lifetime cap; SurvivingPages and SuccessorCustody archived, not imported by RTDB); the test key bucket forwards `put_retired`; TRACE `#rtdb-trusted-base` states that the RootBasis `RoundTrips` row holds only on the encodable domain.
  Nothing was compiled, proved or run. Owes a Rust check of rtdb-host (feature sim), the Lean build of RTDB at the new pin, and dev/check-logkeeper-pin.py.

- feat(evidence): a commit proof may carry the votes of the keeper quorum that held the batch (`CommitProof::held`, `CommitEvidence.held`).
  Owes `python3 verification/rtdb/run_area.py packet_cover` with the new controls `commit_other_votes` and `commit_votes_dropped`, `lake build RTDB.Log.CommitEvidence`, and `cargo test --locked -p rtdb-adapter-server a_batch_counts_as_committed`.
  Nothing was compiled, proved or run. `HeldVotes::check` is Logkeeper's: RTDB relies on it that the votes are a quorum's for the batch it is given.
- verify(recovery): `Protected.emitted` is the theorem `ColdImageReference.emitted` (what `ColdImage::of` checks of the reference), and `Protected.ofWriter` takes canonical/encoded from the codecs; control `ColdImageReference.other_root_refused`.
  Nothing was proved. Owes the Lean build of RTDB.System.Multi.NativeOpening (risk: the closing `rfl` of the `rw` chain needs structure eta on `RootRef`).
  The refusal of a settled decision whose folded head stands at another cut has no test. The census is not regenerated.
- feat(reclaim)!: a dropped database with a range that can never be read is destroyed under one contracted decision, `kernel_step::unread_step`. Nothing was compiled, proved or run.
  Owes Verus `reclaim_kernel_step` (8 new controls), the Lean build of `RTDB.Reclaim.Kernel`, `RTDB.Reclaim.UnreadDisposal`, `RTDB.Reclaim.Provider` and `RTDB.System.RetentionSafety` (risks: the `split` nesting of `gone_cases` and `retire_cases`, `coverageSettled_cases`),
  the link area `reclaim_kernel_step` (new `link_unread_code`), the shell gate with its mutants for every manifest this change edits, first `disposal-tombstone` and `reclaim-kernel-step`,
  and `cargo test --locked -p rtdb-reclaim -p rtdb-log unread -p rtdb-lineage unread -p rtdb-erase-ledger masking_mark -p rtdb-erasure -p rtdb-cell -p rtdb-writer --test erasure_suite`.
  Premises: a keeper without a segment of an ended log does not get it back; `HoldDecision::NoneStands` and `Released` come from a complete list of holds.
  The correction after review (exact stores, `Unnamed`, the last segment, `accounted` without a reader) changes `unread_step`, `unreadStep`, `unread_code`, `excused_needs` and the two `only_when_excused` theorems, and adds `Keepers.a_replaced_store_proves_nothing`, so all of the above is owed on it too, with the shell gate's five new mutants and `cargo test --locked -p rtdb-cell held_drop`.
  The guard for branches adds `hold_current` to `unread_step`, `unreadStep`, `unread_code` and the same three theorems, `Orders.an_originals_decision_stays_current`, `Orders.a_branch_is_held_after_its_order`, one Verus law and one control, four shell mutants, and the test `only_a_proven_original_is_closed_to_later_holds`. All owed.
  `HoldDecision::BranchRetired` adds `later_holds_step` with `laterHolds`, `Orders.a_decision_is_final_only_with_its_origin`, `Orders.the_end_of_another_branch_says_nothing`, two Verus laws, three Verus controls, the link theorems `link_later_code_without_an_end` and `link_later_code_with_an_end` with two controls, four shell mutants (three of them replaced), and the tests `an_order_stays_true_only_for_an_original_or_for_the_branch_whose_end_it_names`, `only_a_proven_original_or_a_branch_with_a_recorded_end_is_free_of_later_holds` and `a_drop_names_the_end_of_its_own_branch_in_its_own_parent`. All owed.
  Risks: the translation of `Option<nat>` arguments in `later_code`, and `->Some_0` in the new laws. `tools/crate-graph/persisted-names.json` is owed a regeneration for `BranchRetired`. The test `only_a_proven_original_is_closed_to_later_holds` named above was renamed.
  No test disposes of a branch with an uncertified range through the collector.
  No test drives a passing error through `dispose_until`, or raises the alert of a lost mark under a standing instance.
  No hosted test covers a living relative with a silent keeper, a keeper that returns, or an owed erase in a range that still opens. No operator command reads the flags of a relative yet.
- fix(cell-records,log,cell): a quarantine releases the selection of a Resume that has not completed. The register refuses every seal over a selected Resume, so such a database could not be dropped, and could not be cleared without a corroborated held batch. Nothing was compiled, proved or run.
  Owes `cargo test --locked -p rtdb-cell-records standing`, `-p rtdb-log`, `-p rtdb-writer`, `-p rtdb-cell` and `-p rtdb-host --test cell`.
  New tests: `a_resume_marked_before_it_completes_is_dropped_without_a_held_batch`, `a_mark_that_lands_during_a_roll_refuses_it_and_stays_resolvable`, `seal_absent_leaves_a_quarantined_head_to_its_resolution`,
  `an_equivocating_writer_is_marked_before_it_answers_and_released_by_its_tick` and `a_live_successor_stops_at_its_next_standing_read_and_clear_keeps_what_it_acknowledged`.
  Owes the `standing`, `suspension`, `tenure-fences`, `authz-read-release`, `group-commit` and `seat-roll` shell gates with their mutants.

- verify(shells): bind 14 source rules to the code they moved with.
  Owes `python3 verification/rtdb/shell_gate.py` and `python3 verification/rtdb/shell_gate.py --selftest`. The rules and most of their mutants were matched as text by a script. Nothing was run.
- feat(reclaim)!: record a segment's keepers before the head swap that installs it, and turn the record into a keeper-release row before any sweep deletes a listed key. Nothing was compiled, proved or run.
  Owes `cargo test --locked -p rtdb-log -p rtdb-reclaim-ledger -p rtdb-writer -p rtdb-cell -p rtdb-host -p rtdb-erasure` (new: `an_entry_names_its_own_pool_and_goes_only_by_name`, `one_segment_never_changes_its_members`, `a_journal_settles_a_log_only_without_a_segment_outside_it`), Verus `reclaim_kernel` with its controls, `lake build RTDB` for `RTDB.Reclaim.SegmentCustody`, and the `shard-disposal`, `restorable-floor`, `floor-evidence` and `terminal-successor` shell gates with their mutants.
  A database born before this change has no `installed-keepers` object, and its next wake or roll is refused as unprovisioned. Installations are reset, so none is migrated.
  No test ends a log whose keepers are all unreachable while an older segment is still live. The added write on each wake and roll is not measured.

- fix(erasure, keys): a late fork delays settlement a bounded number of passes, every visit that leaves an erase owed near its deadline pages, and a destroyed key series mints nothing.
  Nothing was compiled, proved or run. Owes `cargo test --locked -p rtdb-erasure -p rtdb-keys -p rtdb-unit-store -p rtdb-cell`,
  `cargo test --locked -p rtdb-writer --test erasure_suite a_fork_born_during_a_pass`, `-p rtdb-writer released_lost_predecessor`,
  `lake build RTDB.Erase`, Verus `erase_joins`, `erase_deadline`, `frame_bound` and `retained_images` with their controls, link `--area erase_review` with its controls, a regenerated `census.tsv`,
  and the shell gates `answer-guard`, `captured-erasure`, `custody-destroy`, `erase-retirement`, `keyring-lease`, `owner-mask-fence`, `page-successors`, `predicate-erasure`, `purge-receipt`, `reclaim-wiring` and `shared-reach` with their mutants.
  No test drives a disposal whose root object stays while its files could go, a review that fails near the deadline, or a mint that overlaps a destruction. That each pass collects its walk whole is an argument from the source.

- feat(evidence): the votes of a segment's last acknowledged append are stored before the segment is fenced (`log/src/held_votes.rs`), and a retry's commit proof carries them.
  Owes `cargo test --locked -p rtdb-log held_votes the_votes_of_a_quorum_are_stored`, the writer, cell and host suites, and the shell gate with its mutants for `seat-roll` and `scoped-delivery`.
  Nothing was compiled, proved or run. Source only: that each fence is preceded by a store attempt, and that a stored set is the segment's latest. A reader verifies every set it uses, so a wrong or lost one costs evidence and nothing else.
  No hosted test covers a node role reading a missing object under `head-annex/`, which RTDB takes as absent when the store denies it, or measures how much a roll or a takeover waits.
- verify(replay): the replay publication step. Owes: cargo check -p rtdb-tx; Verus fold baseline + roots_positioned_off_by_one; link run.py --area fold (link_publication_positioned, 2 controls); lake build RTDB.System.Multi.PublicationStep RTDB.System.Multi.PublicationCycle.
- fix(lineage): a link whose child ended is withdrawn, a disposal spends the id before its keys go and waits for a child that joined after its verdict, and a spent id takes no child or edge. The decisions are `lineage/membership.rs`.
  Unrun: `a_link_promised_to_an_ended_child_is_withdrawn_by_whoever_comes_next`, `a_database_with_a_linked_child_is_not_spent_until_the_child_ends`, `a_child_that_was_never_linked_is_spent_under_its_parents_manifest_and_leaves_the_count`, `every_helper_of_a_refused_unlink_reads_the_refusal`, the tests in `membership.rs`, and the expectations repaired after the permanent tombstone in `rtdb-lineage`, `rtdb-writer` and `rtdb-host`.
  Owes the shell gates `placed-ever`, `erase-shards`, `terminal-successor`, `disposal-tombstone` and `erase-retirement` with their mutants. The patterns were only matched as text.
- refactor(reclaim)!: a root register goes, and a log is given up, only with a `StoredEnding` or a `Tombstone` read back from the store. A released loss also needs its record to name a declared loss.
  Owes `cargo test --locked -p rtdb-log -p rtdb-reclaim-ledger -p rtdb-cell -p rtdb-erasure -p rtdb-writer` and the shell gate `restorable-floor` with its mutants. Nothing was compiled, proved or run.
- verify(recovery): check_reference decides the owned root's reference with the verified reference_agrees. Owes: cargo check -p rtdb-fold-persisted (+ cargo test durable_roots); Verus fold + reference_drops_the_root_cut; link run.py --area cold_image_reference (3 controls); Lean NativeOpening.
- verify(typed,index,tx): a guard's predecessor returns every change at its places, and a condition's guards pass through the guard fold. Nothing was compiled, proved or run.
  Owes Verus `change_images`, `change_reach`, `change_posting`, `ordered_selection` and `adapter_submit_judge` with their controls, the generated census, and the `adapter-judge-step` shell gate with its mutants.
  Owes `cargo test --locked -p rtdb-index moves`, `-p rtdb-typed seek`, `-p rtdb-typed judge` and `-p rtdb-tx adapter_resolve`.
  Watch for a valid guard now refused as unavailable evidence: a named row whose events show no change was passed over before.

- fix(writer): a database without a recovered prefix refuses its head (`WriterCore::applied_head`), and reads no erase ledger without the ancestors the prefix names.
  Owes `cargo test --locked -p rtdb-writer a_database_without_a_recovered_prefix`, the writer, cell and host suites, and the shell gate with its mutants for `database-runtime`, `view-cache`, `page-successors`, `change-feed`, `predicate-erasure`, `reservation-order`, `erasure-removal`, `owned-mask` and `version-time`.
  Nothing was compiled or run. The other callers of `WriterCore::state` still panic without a prefix.
- A submit that erases a stored version draws on the erasure reserve whole. Nothing was compiled, proved or run.
  Owes the tests `rtdb-writer log_pressure` and `rtdb-history frame_header`, the Verus area `retained_watch_ack` with its new controls `evidence_reserve_by_idle_erase` and `evidence_reserve_splits_an_erase`, and Lean `RTDB.Writer.LogHeadroom`.
- fix(trust,net): a host suspend ends root freshness in an answer release and ends a peer channel at its certificate's expiry, each counted from before it was judged. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-effects -p rtdb-trust -p rtdb-net -p rtdb-auth -p rtdb-database -p rtdb-adapter-server --lib` (new: `a_suspend_past_peer_expiry_closes_the_channel_with_neither_clock_past_it`; changed: every count of a capability release's windows), and the `authz-read-release`, `scoped-delivery` and `peer-io-lifetime` shell gates with their mutants (the rules were matched as text).
  A port that keeps no suspend count mints no capability release. The transport refused such a release before.
- verify(replay): a replayed RootPublish names the stream version of its cut through the verified on_stream. Owes: cargo check -p rtdb-tx; Verus fold + roots_on_stream_ignores_the_frontier; link --area fold (link_publication_on_stream, control publication_on_stream_ignores_the_frontier); Lean NativeOpening.
- fix(log)!: pin Logkeeper 7336a984 in Rust, Lean and the keeper fleet (from dbda2a60). Segment wire 0xCE and WAL kind LKSGW5. A keeper-release member settles only on its store's `SignedDrop`.
  Unrun: `a_member_is_released_only_by_its_own_stores_signed_answer_that_nothing_is_left`, the changed tests of `rtdb-reclaim-ledger` and `rtdb-host --test cell`, the Lean build at the new pin, the `logkeeper-*` dependency gates with their mutants, and dev/check-logkeeper-pin.py. The patterns were only matched as text.
- feat(verification): state succession, the seal permission and the register's quarantine rule in Lean over any sequence of register writes. Nothing was compiled, proved or run.
  Owes `lake build RTDB.System.Multi.Succession`, link `--area seat_ownership` (11 theorems, 11 controls) and Verus `seat_ownership` (19 controls; the contracts of `succession.rs` are now single equalities).
  `put_head` decides its quarantine check by `ownership::held_back`, which the link ties to `Reg.apply`.
- fix(query-scan): SQL and `rtdb.v1` change pages treat a row whose `_expires` has passed as absent, by `expiry_live_at` at the last instant of the scan's system window. `Scan` gains `includes_expired`, set only for the target of a SQL `ERASE`; `rtdb-query-scan` now depends on `rtdb-typed`. With refactor(columnar): `ArrowCell::timestamp_micros` replaces two copies.
  Owes `cargo test --locked -p rtdb-columnar -p rtdb-plan -p rtdb-query-scan -p rtdb-query -p rtdb-fold-persisted -p rtdb-resolve -p rtdb-sql -p rtdb-database -p rtdb-tx`, and `-p rtdb-host --test session_serving --test sql_search_visibility --test search`.
  New tests: `scan::tests::expiry`, `only_the_target_of_an_erase_includes_expired_rows`, `a_statement_acts_on_no_expired_row_before_its_sweep`, `a_change_row_shows_no_image_of_a_row_expired_at_its_batch`, `sql_and_typed_reads_of_one_cut_agree_on_expired_rows`, `an_expired_document_changes_no_rank_and_no_corpus_statistic`.
  Untested by any case: the calibrated vector top-K over a table with a lifetime, a peer fragment, and an `ERASE` that reaches an expired row end to end. Nothing was compiled, proved or run.
- fix(log): the test keepers sign a drop, and a replaced store no longer answers for the one it replaced. Nothing was compiled or run.
  Owes the tests of `rtdb-log`, `rtdb-erasure`, `rtdb-writer`, `rtdb-cell`, `rtdb-adapter-server` and `rtdb-host`.
  The in-process keepers on disk sign `Dropped` in place of `Erasing`, because the real store signs only after its 30 s checkpoint and has no setting for it. Only the simulated keepers take that checkpoint and sign themselves.
- verify(format,value): a data page decodes to what was written or is refused. Nothing was compiled, proved or run.
  Owes Verus `event_page` with its controls, Lean `RTDB.Read.PageBytes`, the generated census, and `cargo test --locked -p rtdb-format batch`, `-p rtdb-value time` and `-p rtdb-fold-persisted`.
- refactor(writer): carve the cut admission into the verified cut_action.rs. Owes: cargo check/test -p rtdb-writer (cut_lifecycle_starts_idle); Verus retained_watch_ack + cut_erasure_beside_checkpoint; link --area cut_action (2 controls); Lean RTDB.Writer.CutAdmission.
- fix(cell-records): a fence lineage installation left pending beside a rebuilt lineage is settled by the next installation instead of hiding that lineage for good. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-cell-records fences`. An installation left pending without a lineage now passes to the next ledger, and a rebuild starts over it and records its own: `a_pending_installation_without_a_lineage_passes_to_the_next_ledger`, `a_rebuild_settles_a_pending_installation_and_records_its_own`.
  Open: a rebuild of an identity whose ledgers hold no stamp cannot recover a lineage, and its drain then refuses that identity.
- feat(cell): a takeover refused by contradicting fences raises an incident at every attempt and marks nothing. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-cell` (new: `a_takeover_over_rival_batches_is_an_incident_and_marks_nothing`, which checks the refusal and its log line) and the `tenure-fences` shell gate with its mutants.
  Known limit: a rival batch below the recovered end reads as an unreachable keeper and raises none, until Logkeeper keeps the refusal of its repair (`spec/log.allium`).
- fix(cell-records)!: a founder entry's act answers only at the trust revision the entry stands over. The register gains `settled`. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-cell-records founder_authority` (new: `a_founder_entry_that_lands_after_a_trust_rotation_is_signed_again_before_its_act_answers`) and the `founder-authority` and `tenure-fences` shell gates with their mutants.
- proof(lifecycle): the lifecycle of a store's databases as one law over the lineage registers, `RTDB.System.Compose.Lifecycle`, with the contracts of `lineage/membership.rs`. `refuse_birth` admits an id that something links to, and `lineage::remove` spends the id itself.
  Nothing was compiled, elaborated, proved or run. Owes `lake build RTDB`, Verus `lineage_membership` with its 8 controls, link `--area lineage_membership` with its 3 controls, the shell gates of the entry before, `cargo test --locked -p rtdb-lineage`, and a regenerated `census.tsv`.
  Not in the law: that a fork reads its parent at the cut, that masks reach a child, and that objects outlive their readers. Those are `RTDB.Reclaim`, `RTDB.Erase` and `RTDB.System.Compose.CapSettlement`.
- verify(compose): `System/Compose/ReplacedWriter.lean` derives the `Register` and `ImageFolds` premises of Logkeeper's `replaced_writer`, and `DecidedOnce.Run.judged` gives the check at each keyed write. Lean was not run.
  Owes `lake build RTDB.System.Compose RTDB.Core.DecidedOnce` and the inventory check.
- fix(cell): attach a prepared fork whose head was quarantined after its destination adopted it, so that its move ends and it can be dropped. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-cell` and the `route-journal` shell gate.
- refactor(log,reclaim)!: `commit_head` takes a `KeepersOnRecord`, and `hand_over_installed` is the only path that forgets an installed segment. Nothing was compiled, proved or run.
  Owes the Verus area `segment_collection` (new: `annex_step::{is, accounted, installs}`, control `unrecorded_install`), the shell gates `shard-disposal`, `restorable-floor`, `scoped-head-cas`, `seal-evidence`, `terminal-successor`, `inherited-restore`, `frame-facts` and `row-deadline-head` with their mutants, the Lean build of `SegmentCustody` (text only), the census, and the tests of `rtdb-log` and `rtdb-reclaim-ledger`.
- fix(tx,writer)!: a published root is applied only if it names the chain of the frames replayed through its cut. Nothing was compiled, proved or run.
  Owes the Verus area `fold` with its new controls `replay_adopts_a_chain_over_a_gap`, `publication_names_another_chain` and `publication_names_a_chain_of_another_cut`, the shell gates `root-chain`, `native-decisions` and `retained-trust-predecessor` with their mutants, and `cargo test -p rtdb-tx -p rtdb-writer`.
  New: `a_replacement_reopens_from_its_first_root_over_its_whole_log`. `verification/rtdb/census.tsv` still lists `writer/src/pipeline/flush/resident.rs`, now `tx/src/replay/chain.rs`.
- fix(observe)!: logs, spans and panic output carry no text that can quote a row. `query.text` is gone from every span.
  Unrun: `cargo check` of the changed crates, `a_panic_prints_no_text_that_was_formatted_from_a_value`, the changed span tests in `rtdb-query` and `rtdb-host` (`flight`, `flight_trace_parent`, `wire`), and the shell gates `plaintext-egress`, `prepared-execution` and `staging-disposal` with their mutants. The patterns were only matched as text.
- fix(tx): a SQL write judges `_expires` at its transaction's time, and its claim fails when a claimed row expired before the commit (`ClaimEvidence::judged_at`, `decide::crosses_expiry`, also in the plain point rebind). An ordinary put refuses an `_expires` that is not a timestamp.
  Owes `cargo test --locked -p rtdb-keys -p rtdb-tx -p rtdb-fold-persisted -p rtdb-query-scan -p rtdb-query -p rtdb-resolve -p rtdb-unit-store -p rtdb-native-api`, `-p rtdb-host --test flight --test ordered --test vector --test session_serving`, and the `funded-clock-range` shell gate with its mutants (matched by text only).
  New tests: `a_sql_claim_fails_once_a_row_it_judged_alive_has_expired`, `a_put_refuses_a_lifetime_no_read_can_judge`, `flight_sql_counts_and_copies_no_row_whose_lifetime_ended`, `an_erase_reaches_a_row_whose_lifetime_ended`, `a_nearest_row_whose_lifetime_ended_takes_no_place_in_the_top_k`.
  `RTDB.Writer.SessionClaim` does not model a lifetime. No test reaches a calibrated SQL vector router, which needs more than 256 rows and a trained model. Nothing was compiled, proved or run.
- verify(replay): the opening scan reads a frame by the contracted `checkpoint::announced`. Nothing was compiled, proved or run.
  Owes Verus `fold` with `scan_passes_over_an_inexact_publication` and `announcement_at_another_position`, the shell gates `multi-replay` and `native-decisions` with their mutants, and `cargo check -p rtdb-tx`.
- verify(erase): when every plaintext copy of a retired segment key is gone. Nothing was compiled, proved or run.
  Owes the Lean build of `RTDB.Erase.SegmentKeyCopies` and the `keyring-lease` shell gate with its new forbid law and mutant.
  Owes `rtdb-log`, `rtdb-writer`, `rtdb-erasure`, `rtdb-cell` and `rtdb-host` tests: `after_segment_key` waits 35 s, and three `seated` tests, one `floor_raise` test and three `erasure_suite` tests now move their clock past the longer wait. Others may need the same.
- verify(sql-ident): the keyword lookup is verified `lexicon::position` over the generated spelling table (`spells_keyword`, `first_is_only`); the duplicate generated `match` and the uppercase buffer are deleted, and spelling distinctness is a compile-time assertion. Nothing was compiled, proved or run.
  Owes Verus `sql_ident` (third module `lexicon`, 3 new controls) and `cargo test --locked -p rtdb-sql-ident -p rtdb-sql-syntax` (the const assertion is checked by rustc).
- fix(cell,database): a followed replica that ended, or could not read its log for ten minutes, leaves memory at once.
  Unrun: `cargo test --locked -p rtdb-cell followers` (new: `an_ended_replica_leaves_memory_though_nobody_reads_its_database_again`), `-p rtdb-database replica`. Nothing was compiled. No test covers the ten-minute rule.
- verify(read): the fields of `ServedPage.Served` from the Verus laws. New Lean `RTDB.Read.PageLaws` and `RTDB.Read.KeyLog`, link area `served_page`, and one statement file shared by the areas `primary_walk`, `root_cover` and `visible_slices`. Nothing was compiled, proved or run.
  Owes the Lean build of `RTDB`, link `--area served_page` with its 3 controls, Verus `primary_walk`, `root_cover` and `visible_slices` with their new controls `a_page_answers_past_its_frontier`, `a_page_reads_the_files_alone` and `a_read_counts_a_version_above_its_cut`, and a regenerated `census.tsv`.
- verify(replay): the publication step's admission is production's (`roots::refused`, `roots::lease_within`; links `link_publication_facts_admit`, `link_publication_lease_within`), and `version_line::version`/`alignment` are `StreamBasis.version`/`alignedAt` (new link area `version_line`). Nothing was compiled, elaborated, proved or run.
  Owes `cargo check -p rtdb-tx -p rtdb-history`, `cargo test --locked -p rtdb-tx --test boundary_republish`, Verus `fold` (controls `roots_refused_admits_a_dirty_rename`, `roots_lease_above_the_floor`) and `retained_watch_ack`, link `--area fold` and `--area version_line`, `lake build RTDB.System.Multi.PublicationStep`.

- proof(system): state writer replacement over Logkeeper's native run. No Lean file was elaborated.
  Owes `lake build RTDB.Log.Logkeeper RTDB.System.WriterReplacement RTDB.System.Compose` and the inventory check.
  `Timeline.ofSteps` keeps its statement and now follows from `Timeline.ofRun`. `SuccessorCut.Route` has eight more constructors. A passing build does not show that production calls are the events of the execution, nor KEEPER-ONLY.
- verify(erase): `RTDB.Erase.PlaintextPlaces` is unelaborated. Run `lake build RTDB.Erase.PlaintextPlaces`.
- fix(fork): a valid-time fork keeps each inherited receipt whole, and no erase excuses a receipt a rewrite lost. Nothing was compiled, proved or run.
  Owes Verus `decided_once` (`fork_cap.rs` mounted; new controls `a_valid_time_cuts_a_receipt`, `the_loosest_birth_wins`, `the_cut_excludes_its_own_receipt`) and `compaction_step` (`mask_drops_a_receipt`), the shell gates `fold-subfolds` and `version-time` with their mutants, and `cargo test --locked -p rtdb-catalog -p rtdb-fold-persisted -p rtdb-maintenance -p rtdb-writer` (`bitemporal_fork_isolates_parent_events_on_both_axes_while_child_writes_succeed_uncapped`, `a_restore_caps_no_receipt_file_and_a_fork_still_does`, `an_erase_excuses_no_missing_receipt`).

- fix(erasure, cell-due)!: an erase is purged only once the row keys its ended deadlines left are gone: timer payloads, fired entries, reaction checkpoints and superseded index pages, of every member and of a disposed one.
  Nothing was compiled, proved or run. Owes `cargo test --locked -p rtdb-row-deadlines ended_copies`, `-p rtdb-cell row_deadline`, `-p rtdb-cell-due`, `-p rtdb-erasure`, `-p rtdb-writer row_deadline`,
  `lake build RTDB.Erase` and the shell gate `deadline-copies`, which has no mutant yet.
  No test drives the clearance from a hosted erase, a busy writer that moves the head on every round, or a pool move. A reader of roots two transitions old can now find a page missing and has to read the head again.
  A process that read a slot before the erase, stopped, and then ended between its write and its own withdrawal leaves one timer or fired entry.
- verify(log): a sealed record leaves the writer only when its bytes decode to its frame (`canonical::decodes_to`), and an idle Beacon carries append rounds under no nonce. Nothing was compiled, proved or run.
  Owes Verus `codec` (new control `any_decoded_value_reads_back`), the shell gates `standing`, `frame-commitment` and `frame-overhead` with their mutants, and `cargo test --locked -p rtdb-value -p rtdb-log`. The check decodes one header per append; its cost is unmeasured.
- fix(recovery): a checkpoint's keeper chain is compared with the packets its image folded. `ConsumedTo` (`log/src/segment_log/consumed.rs`) comes only from a verified page, `Committed::stand_on` keeps it along replay, and `certify_root`, `writerless_boundary` and `park_cold` refuse a checkpoint that names another chain. `System/Compose/ImageChain.lean` derives `correct` of `CrashRecovery.Step.put` from that comparison. Nothing was compiled, elaborated or run.
  Owes the Rust tests of `rtdb-log`, `rtdb-tx` and `rtdb-writer`, the Lean build of `RTDB.System.Compose`, the shell gates `image-chain`, `multi-replay`, `native-decisions`, `boundary-basis`, `registered-retained-roots`, `restorable-floor` and `seal-evidence` with their mutants, and a regenerated `census.tsv`.
  Not compared: a cut whose last record the writer applied from its own acknowledged group. `Committed` needs the end of the last settled packet there.
- verify(read,typed,format): `window_closure` chooses its versions in the verified `changes/window_step.rs`, and `TrieKey::may_hold_at` turns a date into a time in `dated_file::date_end`. `ScannedVersions` replaces `HeadersByValid`. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-typed`, `rtdb-typed-memory`, `rtdb-fold-persisted` and `rtdb-format`, Verus `visible_slices` with the new controls `a_bound_after_the_window_is_dropped`, `a_page_that_could_bound_is_skipped` and `the_first_end_bounds_the_slice`, and Verus `dated_file` with the new control `a_date_is_read_in_milliseconds` and the repaired `a_stale_page_brings_no_other_page`, whose text occurred twice.
- refactor(writer): `can_use_append_witness` decides its time window through the verified `witness_time.rs` `WitnessTime::of`, linked to Lean `AppendWitness.time` (`admitted_within_bounds`). Nothing was compiled, elaborated, proved or run.
  Owes a Rust check of rtdb-writer, Verus `retained_watch_ack` (controls `witness_time_at_the_before_bound`, `witness_time_unwitnessed_lower`), link `--area cut_action` (2 new controls), `lake build RTDB.Writer.AppendWitness`.
- feat(lifecycle)!: every signed birth carries a 32-byte statement, and `RTDB.Cell.FixedAudience` states that a database's audience and statement never change.
  Nothing was compiled, elaborated, proved or run. Owes `lake build RTDB`, Verus `codec` with its 4 new controls (`statement_audience`, `statement_unsent`, `statement_dropped`, `statement_unset`), a regenerated `census.tsv`, `just check`, `cargo test --locked` for `rtdb-history`, `rtdb-fold-persisted`, `rtdb-keys`, `rtdb-writer`, `rtdb-tx`, `rtdb-cell-records`, `rtdb-cell`, `rtdb-adapter-server`, `rtdb-host` and `rtdb-deploy`, the generated wire code, and `terraform test` in `aws/terraform/rtdb-cell`.
- fix(tx): a SQL claim judges valid-time boundaries from `judged_at`, as it judges expiry, so a passed boundary on a quiet database no longer fails every retry. A commit time below `judged_at` is checked the other way round.
  Owes `cargo test --locked -p rtdb-tx a_sql_claim` (new: `a_sql_claim_holds_past_a_valid_time_boundary_its_statement_already_read`) and the `funded-clock-range` shell gate with its mutants (matched by text only). Nothing was compiled, proved or run.
- fix(typed)!: a text read whose predicate requires rows alive at `t` ranks against the corpus alive at `t` (`Predicate::live_instant`), and its witness keeps `t` (`DerivedFootprint::live_at`). The witness encodings moved up one version.
  Owes `cargo test --locked -p rtdb-typed -p rtdb-index-witness -p rtdb-typed-memory -p rtdb-tx -p rtdb-database` (new: `a_text_score_counts_no_document_expired_at_the_readers_instant`, `a_text_witness_ignores_the_withdrawal_of_a_row_expired_when_it_was_read`) and the shell gates `text-statistics-epoch`, `shard-text-epochs` and `answer-guard` with their mutants (matched by text only). No test covers the durable epoch fallback at a later instant. Nothing was compiled, proved or run.

- spec(erasure): row keys are erased content, and an erase is hidden, then acknowledged, then purged. New obligation of the reclaim code: `DisposalKeepsOwedErases`.
  Read only, and not repaired here. Main breaks the obligation on the certified path. `Collector::drive_disposal` closes the masking mark (`settle_issuer`) before any verdict, and `Reader::observe_disposal` reads `owes_erase` only while coverage is unknown.
  History: P has a living fork C. The writer of P commits an erase E and dies before it raises the mark, so E is durable and unacknowledged. A Drop ends P from Hot without a writer (`drop_selected`, routes LastHot and Disputed), and nothing on those routes publishes the owed notice: `finish_sealed_erasure` has one caller, the fork boundary.
  The disposal closes the mark below E. `certify_held_tail` opens the last segment and coverage is known, so P is retired and its segment keys go. C never masks E, and no incident, flag or wait names it.
  A disposal that did report `UnreadWait::OwedErase` loses that wait the same way, once a later pass certifies the tail.
  To check by the owner of the reclaim code: a declared-loss successor S that is dropped while an erase it published is not purged in a fork taken from the lost database before the loss. That fork is no child of S, so it is no lineage hold, and `sweep_disposed` keeps S only for a patch that already exists.
  `unresolved_issuer`, `resume_archive` and `reviewed` then take the settled disposal of S as the end of the erase.
- verify(compose): `RTDB.System.Compose.RecoveryStore` reads the recovery store off the deployment object store (`Reading.store`, `State.recoveryStore`, `stored_root`, `stored_pages`, `root_other_key`). Nothing was elaborated or proved.
  Owes the Lean build of `RTDB.System.Compose.RecoveryStore` (risk: `Option.bind_eq_some_iff` name, `cases step` on the put constructors) and the inventory check.
- verify(value): binary64 bit-level specs linked to Lean. New Lean `RTDB.Query.Binary64` (decode, word, numeric, keyRelation_decode, predicateRelation_decode, numeric_adjacent, bits_predicate_coarsens_key, non-vacuity zeros/NaN), Verus `float_bits::arithmetic` with arithmetic specs, link area `float_bits` (4 theorems, 3 controls). Nothing was compiled, proved or run.
  Owes `lake build RTDB.Query.Binary64 RTDB.Query.All`, link `--area float_bits` (3 controls), Verus `scalar_order` (bit_vector facts with `(bits + s) as u64` in `arithmetic`).
- verify(maintenance): `compact/fate_step.rs` decides from a version's cells whether a merge keeps it and until when it can be current, and `historical_partition` keeps a row out of a dated file whose date does not pass it. `TrieKey::may_hold_at` widens the date to `i128`. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-maintenance` and `rtdb-format`, Verus `compaction_step` with the new laws `a_dated_output_bounds_its_rows` and `a_merge_keeps_the_newest` and the new controls `the_last_cell_decides`, `a_version_is_dated_by_its_last_cell`, `a_marker_is_dropped`, `a_date_before_its_rows` and `an_unreadable_cut_is_served`, Verus `dated_file`, and the shell gate `version-time`.
- fix(log)!: pin Logkeeper 849aff46 (Rust, both locks, crate-graph persisted names with LOG_FORMAT=31, keeper fleet UPSTREAM, Lean lakefile and manifest); keeper releases go through `Maintenance::release`; RTDB sends no Drop or Fence of its own for a release. Nothing was compiled, elaborated or run.
  Owes the Rust check and tests of rtdb-log, rtdb-reclaim-ledger, rtdb-host, rtdb-cell, rtdb-adapter-server, rtdb-writer (new trait method forwarded in six test ports), the `disposal-tombstone` shell gate, the Lean build at the pin (ProtocolBasis, ReplacedWriter, ReplacedWriterNative, QuorumDurability changed), dev/check-logkeeper-pin.py. Golden bytes of Logkeeper format 31 may change RTDB fixtures.
- fix(tx,typed): a guard whose history is gone is refused as `BasisRetired` with the predecessor judged (`judge_step::newer_basis`), not as unavailable evidence, and a plain `Unchanged` guard below the raised floor is refused too. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-typed`, `rtdb-typed-memory` and `rtdb-tx`, the conformance run of guards after a floor raise and after an inherited erase, Verus `adapter_submit_judge` with the new control `a_guard_is_told_its_own_basis`, and the shell gates `adapter-judge-step` and `version-time`.
- fix(maintenance)!: a file no rewrite accounts for raises an incident, is left out of merges, and no longer stops its table. Refused files are tried apart.
  Nothing was compiled or run. Owes the tests of `rtdb-maintenance` (new in `failure`, `jobs::refusals`, `jobs::integration_tests` and `merge`), and a build of `rtdb-writer`, `rtdb-cell`, `rtdb-host` and `rtdb-fold-persisted`.
  Owes one end-to-end test that does not exist: a writer over a table with one level-0 file whose recorded count is wrong flushes more than 16 times, and its writes, erasures and roll-ups go on while the incident repeats.
- fix(maintenance)!: files that are refused together only leave their table unmerged for an hour, a slot is one trial, and trials follow the good files' roll-up. The job request carries `held`.
  Nothing was compiled or run. Owes the tests of `rtdb-maintenance` (`jobs::refusals`, `jobs::integration_tests`, `failure`) and the builds of `rtdb-host` and `rtdb-cell` with their tests.
- fix(maintenance)!: a table whose files are refused together is an incident of its own, and two refusals at one root do not make one. `CompactionObserver::refused` takes `Refused`.
  Nothing was compiled or run. Owes the tests of `rtdb-maintenance` (`jobs::refusals`, `failure`) and the build of `rtdb-writer`.

- refactor(log): replace a head only through `HeadActs::replace`. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-log` and the builds of every crate whose tests seal by hand (`rtdb-writer`, `rtdb-cell`, `rtdb-host`, `rtdb-adapter-server`, `rtdb-erasure`, `rtdb-fold-persisted`, `rtdb-database`), the Lean build of `SuccessorCut`, the census, and the shell gates `seal-evidence`, `membership`, `terminal-successor`, `seat-roll`, `row-deadline-head` and `hold-private-rewind` with their mutants (matched by text only).
  New test: `a_route_admits_only_its_own_transition`.
- verify(tx): a transaction state changes its head only through `held`, which refuses a replacement at another cut and records that do not start at the held cut or end at the new one. Nothing was compiled, proved or run.
  Owes Verus `decided_once` (it now mounts `held.rs`, `granted.rs`, `system_time.rs` and the cut types; new controls `another_cut_takes_the_place`, `records_skip_a_decision`, `a_group_with_a_gap`) and `system_time` (`RecordOrder::cuts`), the shell gates `fold-meta`, `multi-replay`, `window-pending`, `mark-fold-inputs`, `authz-ordered-admission` and `retained-trust-predecessor` with their mutants, and `cargo test --locked -p rtdb-tx -p rtdb-writer`.
- fix(repo): d70f6cbd63 landed from an older tree and took back five commits: bf902fa2d8, cc7d2fdba5, e605ad94bd, 5d5f12ebbc and 80c8c6a203. They are applied again, and 2000d4ed12 restored c423f4e8c1. Nothing was compiled, proved or run.
  Owes what each of them owes. It took back 30ed7236f4 too (`compact/fate_step.rs`, `a_merge_keeps_the_newest`), which 9be43c0b then restored in place of `compact/row_date.rs`.
- verify(header): a signed header names the decision that a reader of its body finds, given the codec premise `keeps_the_statement`. Nothing was compiled, proved or run.
  Owes Verus `header_commitment` (`names_what_its_body_reads`).
- fix(typed)!: a user predicate follows SQL on null. A comparison, membership, prefix or containment test beside a null is unknown, `Not` keeps it unknown, and only `IsNull` asks for a null, in typed filters (row and column evaluators), guards, feeds and joined tuple predicates. Keys, groups, partitions and orders are unchanged. `Read.Visibility.decided_iff_truth` states the evaluators' rule as `Query.Relational` truth.
  Owes the build and tests of `rtdb-typed`, `rtdb-typed-memory`, `rtdb-host` (`guard_vectors`) and `lake build RTDB.Read.Visibility`. Nothing was compiled, proved or run.
- fix(log)!: a lost segment no longer writes off the older ones it hides. `DatabaseLog::below_lost` opens each older recorded segment or asks its own keepers. Nothing was compiled, proved or run.
  Owes `lake build RTDB.Reclaim.UnreadDisposal` (new `Chain`), the shell gate `disposal-tombstone` with its new mutant, and `cargo test --locked -p rtdb-log unread` with `a_lost_segment_does_not_write_off_the_older_ones_it_hides`.
  No test opens an older segment past a lost one: `latest_seal` of a fenced segment is relied on for its end.
- fix(typed): a decimal average is the exact sum over the exact count, rounded once by `rtdb_value::exact_sum::decimal_mean`, which `DecimalSum::average_f64` now shares. It rounded the sum, the power of ten and each quotient. Nothing was compiled or run.
  Owes the tests of `rtdb-value` (`exact_sum`) and `rtdb-typed` (`count_distinct_bounds_decimal_widening_average_and_atomic_overflow_recovery`).
- fix(feed)!: an erase ends the feed of a reader who may hold the row, with the answer of an expired cursor, and is passed for every other reader, in the hosted, embedded and both SQL feeds (`erase_notice`). Nothing was compiled, elaborated, proved or run.
  Owes Verus `erase_notice` (controls `unproven_erase_passed`, `erase_told_to_every_reader`, `contract_dropped`), link `--area erase_notice` (3 controls), `lake build RTDB.Read.EraseNotice`, and the tests of `rtdb-typed-memory` (`a_scoped_feed_ends_at_an_erase_only_for_a_reader_who_may_hold_the_row`), `rtdb-database` (`an_erase_that_leaves_no_label_ends_only_the_feed_of_a_reader_who_may_hold_the_row`) and `rtdb-host` (`an_erase_ends_the_feed_of_a_reader_who_may_hold_the_row_and_no_other`).
- verify(checkpoint): a published root carries the digest of the journal's fold through its cut. Nothing was compiled, proved or run.
  Owes Lean `RTDB.Recovery.CheckpointReadback` (`Reads.view_eq`, `published_of_reads`, `unbound_digest_misreads`).

- feat(erasure, adapter)!: a Submit whose erase misses its acknowledgement bound answers `ErasedLate`, with the recorded decision and its proof, and counts `rtdb_erase_acknowledged_late_total`. Nothing was compiled or run.
  Owes the generated `rtdb.data.v1` code for `ErasedLate` and `SubmitReply.erased_late`, the `rtdb-writer` test `an_erase_retried_past_its_acknowledgement_bound_stands_but_is_not_acknowledged`,
  the `rtdb-adapter-server` tests of `seal_evidence`, and a build of `rtdb-adapter-api` and `rtdb-conformance`.
  No test sends a late erase through a hosted Submit: that needs a hosted clock past the bound between the commit and the reply, and on the retry.
- verify(typed): `seek/row_postings.rs` makes the unit and expiry entries of a row write and decides which entries a sweep ends, `reach::expiring_at` and `field::ordered_instant` are verified, and `RTDB.Read.IndexPostings` is new. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-value`, `rtdb-typed`, `rtdb-typed-memory` and `rtdb-tx`, Verus `change_reach` with five new controls, `ordered_selection`, the Lean build of `RTDB`, and the shell gates `expiry-sweep` and `held-image-erasure`.
- verify(query): aggregates and windows. New Lean `RTDB.Query.Aggregates` (SUM/AVG/COUNT over bags with NULL rules and merge/permutation invariance, one-shot overflow narrowing, MIN/MAX fold laws, DISTINCT, ROW_NUMBER/LEAD/LAG targets); verified `query-operators::extremum::replaces` called by every MIN/MAX site of `reduction.rs`; Verus area `extremum` (2 controls), link area `extremum` (1 control). Nothing was compiled, proved or run.
  Owes `lake build RTDB.Query.Aggregates RTDB.Query.All`, Verus `extremum`, link `--area extremum`, `cargo test --locked -p rtdb-query-operators` (aggregate page tests).

- fix(log)!: pin Logkeeper dfc79942, and let a test keeper sign a drop only after its own checkpoint. Nothing was compiled or run.
  Owes `cargo check --locked --workspace --all-targets` and the same in `bench` (both locks were edited by hand: the revision, and `zeroize` for `keyhome`), the release and collection tests of `rtdb-log`, `rtdb-reclaim-ledger`, `rtdb-erasure`, `rtdb-cell`, `rtdb-host` and `rtdb-adapter-server`, the Lean build at the pin, and `pin check`.
  No test covers an embedded cell (`rtdb-ffi`), whose keepers now answer `Erasing` until their own checkpoint.
- fix(roots): the root object frame is 2, which with root format 22 (`d70f6cbd`) refuses a database from before `429dad05` by format on every path. `root_keys` and `require_root_key` refuse a name they do not know, and `Seats::derive` refuses a database without any root. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-fold-persisted`, `rtdb-erasure`, `rtdb-cell`, `rtdb-adapter-server` and `rtdb-host`, Verus `root_frame`, and the shell gates over `durable_roots.rs`, `collection.rs` and `seats.rs`. No test asks `Seats::derive` about a database that lost its birth object.
- fix(lineage, reclaim): a birth written after the disposal's sweep is withdrawn and no longer holds the disposal receipt, and a parent's collection removes the index entry of an ended child. Nothing was compiled, proved or run.
  Owes the tests of `rtdb-lineage` (`an_entry_a_stopped_helper_left_for_an_ended_child_is_removed_and_a_live_childs_stays`), `rtdb-reclaim-ledger` (`a_birth_written_after_the_sweep_does_not_hold_the_receipt`), `rtdb-fold-persisted` (`a_create_attempt_after_the_disposal_is_refused_and_leaves_nothing`) and `rtdb-host` (`a_late_fork_holds_its_parents_disposal_or_is_refused_at_every_pass`), and the shell gates over `collection.rs`.
  d0ea210ccb also carries the label cover of a batch (`ended_labels`, field 16 of the outcome record, a stored format change), which its message does not name.
- verify(read): `RTDB.Read.Answer` composes FileReach and Relational into the read verb's answer (Owed, owed_is_select, point/scan/index_answers, range_admits) for Bijection's spine S.storage. Nothing was elaborated or run.
  Owes `lake build RTDB.Read.Answer` (and `RTDB`).
- verify(compose): production's root upload is the deployment `.object` step `Reading.putRoot`; `State.root_put`, `State.root_put_reads_back`, `Run.root_put_read` (every later state of a run reads the uploaded root until its placement is touched), `Next.objects_other`, control `State.root_deleted`. Nothing was elaborated.
  Owes `lake build RTDB.System.Compose.RecoveryStore` (risks: `cases step` on the `.object` index through `putRoot`, the `replica` case of `objects_other` through `applyCommand`'s pair match, `Compose.Run` vs the opened `RecoveredImage.Run`).

- proof(system): state that RTDB's calls are the events of the execution. Nothing was elaborated or run.
  Owes the Lean build of `RTDB.System.LogCalls`, `RTDB.System.WriterReplacement` and `RTDB.System.SuccessorCut` with their `#print axioms`, `cargo test --locked -p rtdb-log` for `keeper_release`, and the shell gate `disposal-tombstone` (3 new rules without mutants).
- verify(format,fold-persisted): `leaf_find_step::rows_of_iid` replaces two hand-written searches of a leaf, `event_revision::claim` assigns event ordinals, and `RTDB.Read.LiveFold` is new. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-format`, `rtdb-fold-persisted` and `rtdb-query-scan`, Verus `trie_leaf_merge` and `system_time` with three new controls, and the Lean build of `RTDB`.
  Five controls whose text no longer occurred exactly once were given a unique one: `weak_clock`, `witness_time_at_the_before_bound`, `checkpoint_substitutes_a_later_image`, `roots_rename_drops_older` and `roots_rename_keeps_current`. Owes `system_time`, `retained_watch_ack` and `fold`.
- fix(erasure,writer)!: a dropped log publishes the erase it still owes before its masking mark closes, or flags its living relatives. Nothing was compiled, proved or run.
  Owes Verus `reclaim_kernel_step` (`owed_step`, three laws, three new controls), the Lean build of `RTDB.Reclaim.UnreadDisposal` (new `Owed`; risk: the `split` nesting of `a_closed_mark_hides_no_owed_erase`) and of every user of the renamed `gone_only_with_certified_or_excused_evidence`,
  the link area `reclaim_kernel_step` (new `link_owed_code` with a control), the shell gates `disposal-tombstone` and `terminal-disposal` with their mutants,
  and `cargo test --locked -p rtdb-reclaim -p rtdb-lineage -p rtdb-erase-ledger -p rtdb-erasure -p rtdb-cell -p rtdb-writer`, first `an_ended_log_publishes_the_erase_it_still_owes` and `a_dropped_parent_publishes_its_owed_erase_to_a_living_fork_before_its_mark_closes`.
  Every disposal of a rootless End with a masking record and a relative now replays the log once.
- fix(erasure): a refused publication never closes the masking mark of a whole log. Nothing was compiled, proved or run.
  Owes the Lean build of `RTDB.Reclaim.UnreadDisposal` (`Owed.World` has one more field, and `Owed.a_closed_mark_hides_no_owed_erase` one more conclusion), Verus `reclaim_kernel_step` (a renamed law and control), the shell gate `disposal-tombstone` with its two mutants, and `cargo test --locked -p rtdb-erasure -p rtdb-reclaim -p rtdb-keys`.

- Unrun: `RestoreLink::below_floor` in the `restore_spans` area with its control `collected_early`, the contract of `RestoreLink::follows` that a floor above a marker stands above every older one, and the writer test `a_legal_hold_reads_what_every_restore_of_the_window_undid_whatever_their_number`. That collection deletes a restored root only below the floor its database's head folded is a premise of `capture_undone_cuts`, discharged by root retirement and not by this contract.

- feat(cell)!: a drop's hold decision names the database it allows to drop. Nothing was compiled, proved or run.
  Owes `cargo test --locked -p rtdb-wire -p rtdb-cell-records -p rtdb-cell -p rtdb-adapter-server -p rtdb-host`, the Lean build of `RTDB.Reclaim.UnreadDisposal` (`Orders.clears`) and the shell gates `disposal-tombstone` and `drop-deadline` with their mutants.
  Regenerate `tools/crate-graph/persisted-names.json` for `rtdb.admission.v1.HoldDecision.dropped_database_id=5`. A drop recorded before this change does not decode, so a cell that holds one needs a reset.

- fix(log): a restore's private log ends its key-holding calls at the same limit. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-log`, the restore suites of `rtdb-cell` and `rtdb-host`, and the shell gate `hold-private-rewind`.
  No test holds a restore's seal or page read past the limit.
- fix(log,verify): follow Logkeeper's reading ticks (`LEASE_PRECISION_US` 1_002) and its new refusal `KeyUnavailable`, which the pins 849aff46 and dfc79942 brought in. Nothing was compiled, elaborated or proved.
  Owes `cargo check --locked --workspace --all-targets`, Verus `segment_collection` and every area that mounts `lapse/deadline.rs`, and `lake build RTDB.Read.HeadLease RTDB.Serve.ScopedDelivery RTDB.System.Assumptions.KeyLease` (and `RTDB`).

- verify(erasure): `joins::collect` decides what a walk records, and `erase_joins` proves that both facts a later join relies on hold of it. A late erase that withheld its own answer is `AnswerErased` at once. Nothing was compiled, proved or run.
  Owes Verus `erase_joins` (`collect`, `a_collected_walk_proves_clean_births`, 4 new controls), the shell gate `answer-guard`, and the `rtdb-erasure` test `a_walk_names_the_resolved_roots_of_its_own_database_and_no_other`.
  Premises: `current_roots_unbounded` and `root_objects` list every root the database retains, `images::resolved` holds only of an image without a covered row, and a writer publishes no covered root after one that resolved the erase.
- fix(history,row-deadlines,tx,fold-persisted): the folded table `rtdb.row_deadlines` names a row by table and IID and stores no row key (`FoldedRow`). It used to store the key of every armed, deleted and erased row after `Purged`, in `_id` and in `v`. Nothing was compiled, tested or run.
  A restore (`folded_row_deadlines`) and a removal (`held_deadlines`) read the key from the application row. That read also makes the receipt of a table drop depend on the rows whose keys it lists, so a later erase of one redacts that receipt.
  Not chosen: the key in `Armed` under a SUBJECT dependency. `closes_dependency` also closes for the erase of one old version, which would remove the live deadline of a row that stays.
  A table drop no longer lists the deadline of a row that no version names any more (erased, or its last version physically removed). The deadline still ends, by the table prefix of the index.
  The format of the table's entries changed (`FOLDED_ROW_DEADLINE_FORMAT`), and an entry in the old form is refused: reset installations that hold row deadlines.
  Owes the build and tests of `rtdb-history`, `rtdb-row-deadlines`, `rtdb-fold-persisted`, `rtdb-tx` and `rtdb-writer` (`an_erase_of_a_row_s_visible_version_and_a_table_drop_...`, `in_place_restore_rewinds_row_deadlines_...`), the `rtdb-host` test `no_object_left_after_a_purge_holds_the_key_of_an_erased_row_that_had_a_deadline`, and the shell gate `typed-place`.
- A replaced region: `ReplacedRegionIsOutstanding` (spec/erasure.allium). An erase of an imported family names each lost region and is purged only once an operator's signed statement says that each one's storage is destroyed. RTDB cannot check that statement, so the receipt names it.
- verify(typed): `seek/term.rs` gives a comparison one meaning for the row matcher and the expiry seek, and bounds the seek under contract. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-typed` and `rtdb-tx`, Verus `change_reach` with three new controls, and the Lean build of `RTDB`.
- fix(erasure,reclaim): a disposal counts a fork whose edge stands before its birth is registered (`unborn_fork`), and a dropped successor of a declared loss keeps its ledger and its link while a fork taken before the loss still needs an unarchived erase (`lineage::read_beside_loss`, `erase_ledger::holds_unarchived`). The second history is the one that 5d5f12ebbc left to the owner of the reclaim code. It is older than a0822b0e0c.
  History of the first: P pins a fork C and opens its edge, its writer commits an erase and dies before the mark rises, and P is dropped from Hot. The family register does not name C yet, so nobody else seemed to read, and the mark closed below the erase. C is born later, inherits the row and no erase, and carries no flag.
  Second review of the owed-erase hold, by reading, at 6166e62207 with this change.
  a0822b0e0c: unsafe alone, because an outage could count as a loss (repaired by e09063deed and eb32c40029) and a branch could be held after its order (cc7d2fdba5). Safe with them.
  91880d3255: unsafe alone. It removed the publication instance that had blocked the Drop of a quarantined database, and asked no certified range for the unpublished erase. Safe with 9f964f4540 and this change.
  Corrected: this review missed four histories, so no commit from d347098b81 up to the last bullet of this file about `close_to_readers` is safe either.
  e09063deed, cc7d2fdba5, 5d5f12ebbc, eb32c40029, 34f8849bf3 and a0a7d8c2a6: no other history found that hides an owed erase.
  9f964f4540: it repairs the history of 5d5f12ebbc, and is complete only with this change.
  The verdicts rest on reading and on these premises: a root is cut only after the erases at or below it were published (`resolve_flush_erasures` before `seal_tip`, `finish_owed_erasure` in `park.rs`, `require_boundary_masked` in `fork/boundary.rs`), and an operator's statement about a destroyed store is true.
  Not decided: a fork of a flagged relative carries no flag of its own, only the incident of the dropped database names the relative. A fork that opens its edge without the parent's writer, between the close of the mark and the retirement, is not excluded by a check. A pending deadline append on an ended head keeps the erases of that member pending until it is disposed.
  Owes the Rust build and `cargo test --locked -p rtdb-lineage -p rtdb-reclaim -p rtdb-erase-ledger -p rtdb-erasure` (new: `a_fork_of_a_lost_database_reads_the_erases_of_every_later_successor`, `a_fork_whose_edge_stands_counts_before_its_birth_is_registered`) and the shell gates `disposal-tombstone` and `reclaim-wiring`. No hosted test drops a successor with an open erase beside an older fork. Nothing was compiled, proved or run.
- feat(lifecycle)!: every birth signs the digest of its audience, `PrepareFork` states it for a fork, and Attach binds no other audience. Nothing was compiled, elaborated, proved or run.
  Owes `lake build RTDB.Cell.FixedAudience`, Verus `codec` with its controls `statement_audience`, `statement_unsent`, `statement_dropped`, `audience_unsigned` and `audience_unchecked`, the generated wire code and `census.tsv`, `just check`, the shell gates whose birth rules moved, and the tests of `rtdb-history`, `rtdb-fold-persisted`, `rtdb-keys`, `rtdb-writer`, `rtdb-tx`, `rtdb-database`, `rtdb-cell-records`, `rtdb-cell`, `rtdb-adapter-api`, `rtdb-adapter-server` and `rtdb-host`.
- fix(tx): a cell nested deeper than prost decodes was acknowledged and made its database unopenable. `canonical_request` now refuses it, and a `RecordedDecision` is made only after `check_opens` made an opening's checks on it. The decoded request and frame are kept for the fold, so the append decodes each once. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-tx`, `rtdb-writer` and `rtdb-database`, Verus `record_nesting` with two controls, and the shell gates `generation-floor`, `r97-shard-anchor`, `version-time` and `window-pending`.

- fix(cell,writer,fold-persisted,seal,log): bounded plaintext in a running process. Nothing was compiled, proved or run.
  Owes the Lean build of `RTDB.Erase.PlaintextPlaces` and `RTDB.Erase.SegmentKeyCopies`, the shell gate `plaintext-egress` with its mutants, and the tests of `rtdb-seal`, `rtdb-unit-store`, `rtdb-fold-persisted`, `rtdb-writer`, `rtdb-cell`, `rtdb-erasure` and `rtdb-log`.
  No test cuts a held seat off for ten minutes.
- verify(feed, census): the last write of a batch reports an instant (`batch_order`), a census of a cut counts no later commit (`cut_census`), and a page of fired deadlines says when it is not whole (`due_page`). Nothing was compiled, elaborated, proved or run.
  Owes Verus `batch_order` (3 controls), `cut_census` (4) and `due_page` (2), link `--area batch_order` (2 controls) and `--area cut_census` (3), the Lean modules `RTDB.Read.BatchOrder` and `RTDB.Read.CutCensus`, and the feed and census tests of `rtdb-database`, `rtdb-fold-persisted`, `rtdb-writer` and `rtdb-cell`.
  The refund of an erase is not proved end to end: `judge/bounds/debits.rs` carries the arithmetic of one charge, and that every erased slice is charged back once is tested only.
- fix(query)!: EVERY/ANY refuse a non-boolean, non-null input at bind (`require_boolean_input`) and at execution, and fold the verified step `rtdb_value::junction::joins` (row and grouped paths); `rtdb.query/boolean-setter` retired. Nothing was compiled, proved or run.
  Owes `lake build RTDB.Query.Aggregates`, Verus `junction` (+3 controls), link `--area junction` (+1 control), `cargo test -p rtdb-value -p rtdb-lang -p rtdb-query-operators` (`every_and_any_refuse_a_non_boolean_input_wherever_it_appears`), persisted-name check.
- fix(writer,tx): the writer appends a `RootPublish` only after its applied prefix admitted it (`Committed::admit_publication`), by the function a replay installs it with. Before, a publication that replay refuses was acknowledged first. Lean `CheckpointReadback` has `Reads.of_steps`, `Journal.admitted` and `published_of_journal`. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-tx` and `rtdb-writer`, the Lean build of `RTDB.Recovery.CheckpointReadback` and `RTDB.System.Multi.PublicationStep`, Verus `fold`, and the shell gates `boundary-basis` and `native-decisions`.
- fix(typed): a series read takes `Filter::live_at(t)` and judges expiry at the later of `t` and the clock, at capture and at replay, so an attempt on a quiet database can commit past a sample's expiry. A reservation ignores postings expired at its text guard's instant. Nothing was compiled or run.
  Owes the tests of `rtdb-typed` (`a_read_for_a_later_instant_holds_no_sample_expired_there`, `a_series_read_takes_no_filter_but_the_instant_its_samples_are_live_at`, `a_reservation_ignores_the_withdrawal_of_a_posting_expired_when_its_guard_read`), `rtdb-typed-memory` (`a_series_answer_for_a_later_instant_commits_on_a_quiet_database`, `an_expired_row_takes_no_place_in_an_exact_nearest_page`) and `rtdb-host` (`a_text_read_past_an_expiry_leaves_the_published_epochs`), and the shell mutants of `embedded-reservation` and `text-statistics-epoch`.
  The seated writer replays a series through the same `series::select`, but only the embedded engine has a test of the quiet database.
- verify(system): Lean `SignedLog.Batches` states what a signature owes, one field for each owner, and `Batches.recorded` gives it in the form of Bijection's `OwnLog`. Nothing was run.
  Owes the Lean build of `RTDB.System.Compose.SignedLog`. Bijection's `ReplyPremises` owes the instance once its pin has this file.
- feat(columnar): every writer of a stored union places its rows with the verified `UnionPlaces`, and every run-end writer takes its ends from the verified `RunEnds`. Nothing was compiled, proved or run.
  Owes Verus `value_columns` with its three controls, Lean `RTDB.Read.ValueColumns`, the generated census, and the build and tests of `rtdb-columnar`, `rtdb-format` and `rtdb-maintenance`.
  `RunEnds` keeps each end as a `usize` until the column is written, so `copy_runs` takes up to six bytes more for each run than before; the tests that bound a copy's memory are owed.
- fix(replica): a replica shows only positions whose served claim was kept, and a pool read of the log head is held to the cut of its round. Nothing was compiled, elaborated, proved or run.
  Owes Verus `replica_publication` (3 controls), link `--area replica_publication` (2), the Lean module `RTDB.Read.ReplicaPublication`, the crates `rtdb-database` and `rtdb-cell`, and the test `a_replica_never_shows_a_position_whose_claim_was_refused_even_once_it_ended`.
- verify(writer): `sealed_tail` checks each frame's position through the contracted `stamped::carries`. No behaviour changes. This is the statement that Bijection's `AppendedFrames.Stamps` and `Fits` ask of RTDB.
  Owes Verus `segment_boundary` (`carries`, `a_group_is_stamped`, control `frame_position_unchecked`), `cargo test --locked -p rtdb-writer sealed_span_rejects` and the census of the area. Nothing was compiled, proved or run.
  By reading only: `self.next` is one above the end of the log, `encode_one_captured` seals the frame under `write.at`, and a birth, a boundary and an import write one frame each without this check.
- verify(query): LEAD/LAG targets decided by verified `query-operators::window_target::lead`/`lag` (per-row and span paths of `window.rs`; `shifted_index` replaced by `target` and `refuse_offset`), linked to `Aggregates.leadReads`/`lagReads`. Nothing was compiled, proved or run.
  Owes lake build of `RTDB.Query.Aggregates`, Verus `window_target` (3 controls), link `--area window_target` (2 controls), `cargo test -p rtdb-query-operators` (window page tests) and `-p rtdb-sql` (`windows.rs`). `shifted_runs` stays call-site reading.
- fix(recovery): a writer that applies its own acknowledged group stands on the packets the quorum signed for it, so every certification compares the image with the keeper chain. A packet over another chain withdraws the writer, and an image that ends at no packet certifies nothing. Nothing was compiled, elaborated, proved or run.
  Owes the Lean build of `RTDB.System.Compose.ImageChain` (new `Consumed.acknowledged`, `Control.another_chain_is_no_group`), the tests of `rtdb-log` (new: `an_acknowledged_packet_extends_only_the_packet_its_signed_chain_continues`, `an_image_that_no_packet_names_certifies_nothing_but_an_empty_segment`), `rtdb-tx` and `rtdb-writer`, and the shell gates `image-chain`, `boundary-basis` and `native-decisions` with their mutants.
  Owes one test that does not exist: a group held at the end of its segment and cut there, whose packets lie in two segments. The cut right after a restore has its test, unexecuted: `a_root_cut_right_after_a_restore_names_the_restores_own_packet`.
- verify(value): a receipt key hashes exactly `receiptBytes` and keeps `lead` of its retry key. Nothing was compiled, elaborated, proved or run.
  Owes `lake build RTDB.Transaction.ReplyHashes`, Verus `reply_inputs` (+2 controls), `decision_encoding` (framing moved to `rtdb-value`) and `retry_identity`, link `--area decision_encoding` (+2 controls), `cargo test -p rtdb-value -p rtdb-typed` (`a_receipt_key_hashes_the_principal_and_the_whole_original`), census regeneration.
- verify(tx): a fold ends with `quiet::reaches_its_decision`: the head's cut names the newest decision of the log it applied, or the replay refuses the image. Nothing was compiled, proved or run.
  Owes Verus `decided_once` (`reaches_its_decision`, `folds_a_record`, `decides_at_its_own_head` over the decisions in flight, control `an_image_that_lost_a_decision`), the Lean build of `RTDB.Read.LiveFold`, and the replay tests of `rtdb-tx` and `rtdb-writer`.

- proof(system): LK-16 is carried into the drop, and the shell rules `receipt-handoff` and `restorable-floor` match their sources again. Nothing was compiled, elaborated or run.
  Owes `lake build RTDB.System.PublishedPoint`, the shell gates `receipt-handoff`, `restorable-floor` and `disposal-tombstone`, and `python3 -m unittest` over `verification/rtdb/shell_tests` for `test_every_change_of_a_keeper_or_a_key_has_one_hand` and the changed history mutants.
  Not shown by a passing build: Logkeeper's admission of covered keys reaches each segment's end (`Rested.reach`), a deletion after a final `End` has no event in Logkeeper's model, and no event stands for a puncture.
- proof(system): a replaced writer is refused from the two register reads, without `Installed.observed`. Nothing was elaborated.
  Owes `lake build RTDB.System.WriterReplacement`. That each observation shows the register's own state (`Reads`) stays a premise.
- fix(host): a follower, analytical reader, worker or control process that lost its member record ends; `MembershipAgent::run` returns the loss as an error. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-cell-membership`, `rtdb-cell` and `rtdb-host` (new: `a_process_whose_member_record_is_anothers_stops_serving`) and the shell gate `membership` with its mutants.
- verify(trust, adapter-api): a receipt namespace hashes its owner's exact layout and a request digest its domain and message, and `framing::apart` compares the domains of one hash at compile time. Nothing was compiled, elaborated, proved or run.
  Owes `lake build RTDB.Transaction.ReplyHashes`, Verus `reply_inputs` (+4 controls) and `decision_encoding`, link `--area decision_encoding` (+2 controls), `cargo test -p rtdb-trust -p rtdb-adapter-api` (`owners_of_distinct_actors_never_share_a_namespace`, the two request digest tests), census regeneration.

- fix(database)!: a source hands on its head as `UnopenedHead`, and only a read admission opens it to rows. A loss successor's local write cut no longer skips the masks of its lost predecessor. Nothing was compiled or run.
  Owes the build and tests of `rtdb-database`, `rtdb-cell`, `rtdb-cell-due`, `rtdb-session`, `rtdb-adapter-server` and `rtdb-host` (new: `a_head_opens_alone_only_without_a_fork_or_a_lost_predecessor`), and the shell gates `owner-family-admission`, `view-cache`, `read-reply-edep`, `keyed-changes`, `erased-units` and `typed-place-hint` with their mutants.
  No hosted test erases a row at a lost predecessor and then writes through its successor.
- fix(log,keys): the wait for a retired keyring counts `KEY_WATCH`, as the wait for a segment key does, and the lease cache of `rtdb-keys` clears an expired keyring within it. Nothing was compiled, elaborated or run.
  `after_key_lease` waited `L_KEY` alone, and the cache slept for a whole lease, so after a suspend an expired keyring stayed in memory for up to 30 s of running time. No use passed the lease before or after this change.
  Owes the build and tests of `rtdb-log`, `rtdb-keys`, `rtdb-erasure`, `rtdb-writer` and `rtdb-cell` (new: `a_key_whose_lease_ended_in_a_suspend_leaves_memory_within_the_watch`; every key-lease wait is 5 s longer), the Lean build of `RTDB.Erase`, and the shell gate `keyring-lease` with its two new mutants.
  An operation in progress holds its keyring until it ends, also past the lease, and can use it no more.
- DisposalKeepsOwedErases, blocks lifting the Bijection hold on a0822b0e0c and 91880d3255 at any commit before d347098b81. Found and checked by reading only.
  History: P has a living fork C. P's writer commits erase E and dies before `publish_mask_in` opens the publication instance. P is dropped straight from Hot, because it is quarantined or only its terminal reserve is left (`lifecycle/node_heads.rs` `SealOp::Drop`, `lifecycle/pool_heads.rs` `drop_selected`, `drop_disputed`), so no park publishes E. `require_hold_drained` finds no instance. The disposal certifies the last segment and closes the mark below E. C never masks E, and nothing reports it.
  9f964f4540 repairs it (`Collector::admit_close`, `finish_ended_erasure`), and d347098b81 adds a fork that is not registered yet. That was not enough: a fork could still read through P unseen after d347098b81 (see `close_to_readers` below), so the hold may not be lifted at d347098b81.
  The history is older than the two commits. At d8215d46f0, Bijection's pin, the End already strands E: no writer follows an End, `finish_sealed_erasure` runs only at a fork boundary below a standing Hot head, and `disposal_of` retires on certified coverage without asking what the log owes. The two commits only made the closed mark permanent and let the quarantined Drop pass a standing instance.
  The second history, a dropped successor of a declared loss beside an older fork, was unconfirmed here. d347098b81 confirms it and repairs it.
- fix(history): `FrameHeader::commitment` refuses a header whose bytes do not read back as itself, and hashes exactly `commitBytes`. Nothing was compiled, elaborated, proved or run.
  Owes `lake build RTDB.Transaction.ReplyHashes`, Verus `reply_inputs` (+1 control), link `--area decision_encoding` (+1 control), shell `frame-commitment`, `cargo test -p rtdb-history -p rtdb-log -p rtdb-writer` (`a_header_that_its_bytes_do_not_read_back_has_no_commitment`, `the_plain_commitment_uses_rtdbs_header_domain`), census regeneration.
- feat(erasure,cell): the record of an erase that is lost for good names it, an operator can read the records of a living database, and a deferred disposal backs off to 15 minutes. Nothing was compiled, proved or run.
  Owes `cargo test --locked -p rtdb-lineage -p rtdb-erasure -p rtdb-cell -p rtdb-writer -p rtdb-host -p rtdb-adapter-server`, first `a_quarantined_drop_publishes_the_owed_erase_of_its_held_batch_before_its_mark_closes` (risk: whether the ended reader opens a last segment that no successor fenced), and a regeneration of `tools/crate-graph/persisted-names.json` for the new names.
  A test that counts on a disposal pass every 30 seconds after the first deferral waits longer now.
- verify(roots): the marks and the leading numbers of a stored root are in `fold-persisted/src/durable_roots/root_layout.rs`, proved in the Verus area `root_frame`, and `ColdRoot::decode` refuses a root that is not its own encoding for every caller, a cold head and a wake included. Nothing was compiled, proved or run.
  Owes the area `root_frame` with its controls (new: `a_mark_occurs_twice`, `a_mark_cut_short_is_no_mark`, `the_masking_is_read_as_the_depth`), and the `rtdb-fold-persisted` tests (new: `marks_read_back_in_their_one_order_and_no_other`, `a_position_reads_back_and_a_shortened_one_does_not`, `a_mark_on_a_root_that_carries_none_is_refused`, `a_root_spelled_another_way_is_refused_wherever_it_is_read`).
- fix(erasure,cell): a pass that lost the race for the masking mark records no false loss, and a census disposal compares the dropped database before it claims an operator permit. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-erasure -p rtdb-cell` and the shell gate `disposal-tombstone`.
- test(log): two runs of the record of installed keepers, a crash before the head swap and an ended log whose newer segment nobody describes. Neither was compiled or run.
  Owes `a_crash_between_the_record_and_the_swap_leaves_no_installed_segment_off_the_record` and `an_ended_log_owes_an_older_segment_that_its_unreachable_successor_hides` in `rtdb-log`.
- verify(history, adapter-api, typed): the functions a reply's `check` receives have contracts: `open_at_cut`, `sealed_at`, and `layout::commitment` over the hashed statement. Nothing was compiled, elaborated, proved or run.
  Owes Verus `packet_cover` (+2 controls) and `decision_encoding` (+1 control), shell `frame-commitment` with its mutants, `cargo test -p rtdb-history -p rtdb-log -p rtdb-typed -p rtdb-adapter-api -p rtdb-adapter-server` (`seal_evidence`, `every_part_of_an_outcome_changes_its_commitment`), census regeneration.
- fix(writer): `WriterCore` has no accessor that panics without a recovered prefix. Production reads it only through `require_prefix`, which refuses as `applied_head` does. Nothing was compiled or run.
  Owes the build of `rtdb-writer` and its dependents, its tests (`a_database_without_a_recovered_prefix_answers_no_head_instead_of_an_empty_one`), and the shell gates and mutants whose text this changed.
- fix(maintenance): the rows a merge removes on purpose are the ones every reader hides, and a merge no longer redacts receipts for good under a family erase that is only waiting for its resolution (`LineageErasures::lasting`). `mask_step.rs`, `same_time_step.rs` and `ForkCap::clip` are carved out of code that behaves as before.
  Owes the Lean build of `RTDB.Read.Removal`, Verus `compaction_step` (seven new controls) and `decided_once` (`a_cap_hides_its_last_instant`), the tests of `rtdb-fold-core`, `rtdb-fold-persisted`, `rtdb-catalog` and `rtdb-maintenance`, the shell gates and the census. Nothing was compiled, proved or run.
- fix(adapter-api)!: a point's coordinates are optional on the wire, so -0.0 keeps its sign and a missing coordinate is refused; a struct value that names a field twice is refused. Nothing was compiled or run.
  Owes `cargo test -p rtdb-adapter-api -p rtdb-adapter-server` (`a_value_keeps_the_sign_of_its_zeros_and_no_field_is_dropped`).
- fix(flight-sql,identity): one caller leases at most three quarters of 8192 Flight sessions, transactions and prepared statements, and one node keeps at most three quarters of a worker's member connections. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-identity -p rtdb-flight-sql -p rtdb-host` (`one_member_that_keeps_its_connections_leaves_some_for_another`, `one_caller_leases_at_most_its_share_and_a_closed_handle_returns_its_place`) and `tools/crate-graph` for the new edge from `rtdb-identity` to `rtdb-budget`.
- refactor(log,writer): the register seals only with a `Replaced` that `release` formed from the object the write names, and a head names a seat only through the `RecordedTenure` of the one object read. `HotTenure::require_standing` compares through `matches_recorded_tenure`. Nothing was compiled, proved or run.
  Owes the tests of `rtdb-log`, `rtdb-writer` and `rtdb-cell`, first `no_seal_but_a_resolution_passes_a_quarantined_head` and the tenure test of `scoped_head.rs`, which now edits an observation, and the shell gates `frame-facts`, `inherited-restore`, `restorable-floor`, `row-deadline-head`, `scoped-head-cas`, `seal-evidence` and `terminal-successor` with their mutants (matched as text).
  By reading only: `Replaced::unsealed` has three callers, and none of them installs a head that no seal was judged for. The seat comparison decodes the head once more for each observation.
- fix(cell): a birth attempt stops writing a minute before the timer it armed, and that timer removes what the attempt wrote for a disposed id. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-cell` (`unbound_and_fork_expiry_retire_abandoned_unborn_births_and_protect_accepted_loss_successors`). No test sleeps an attempt past its bound. A create that stops between arming its timer and starting its attempt counts its bound from the start of the attempt.
- verify(read): a page's sorted block of entity ids answers a point, a range and a selection exactly (`format/src/iid_block.rs`, new Verus area `iid_block`). `intersects_iids` is now the verified search instead of the first match of `matching_iid_rows`. Nothing was compiled, proved, run or measured.
  Owes the area `iid_block` with its controls, the `rtdb-format` tests (new: `a_block_answers_as_a_scan_of_its_keys_does`, `a_block_out_of_order_is_refused`), and a measurement of `intersects_iids` on a page that interleaves with a long selection and holds none of it: the old search compared with vector instructions.
- Unrun: `RestoreLink::below_floor` in the `restore_spans` area with its control `collected_early`, and the writer test `a_legal_hold_passes_an_evicted_restore_only_once_the_floor_reaches_its_marker`. That collection deletes a restored root only below the floor its database's head folded is a premise of `capture_undone_cuts`, discharged by root retirement and not by this contract.
- refactor(writer): the cut's phase moves by the verified machine `CutPhase::next` (`cut_next`, law `checkpoint_follows_files`); every begin takes an `IdleSlot`; Lean `CutAdmission.next`, `checkpoint_follows_files`. Nothing was compiled, proved or run.
  Owes `cargo check/test -p rtdb-writer` (start_cut test sites, `cut_lifecycle_starts_idle`), Verus `retained_watch_ack` (controls `cut_advance_from_idle`, `cut_begin_beside_a_cut`), link `--area cut_action` (controls `cut_next_advances_idle`, `cut_next_handoff_from_files`), `lake build RTDB.Writer.CutAdmission`.
- verify(writer): `Final` linked. `publish_order::ack_move` is the step `Confirmed::acknowledge` ensures; Verus `acked_end` folds it; link area `acknowledged_end` (`link_ack_move`, `link_acked_end`). Nothing was compiled, proved or run.
  Owes Verus `retained_watch_ack` (control `ack_move_backwards`; `acknowledge_step` and `final_acknowledgement` over the new `acked_end` body), link `--area acknowledged_end` (2 controls).
- verify(compose): the served history has no holes. `KeeperRun.served_framed` (every slot of every database's served history in every Logkeeper-backed deployment run is a frame) from `StepKeepsHoleFree` (keeper premise), `holeFree_init`, `Moves.framed` (`framed_of_quiet`, `framed_written`, `framed_invoked`, `framed_claim`). Nothing was elaborated.
  Owes `lake build RTDB.System.Compose.KeeperRun` (risks: catch-all `Step` cases reducing `wlen` by defeq in `framed_claim`; `List.getElem_mapIdx`/`List.getElem_mem ..` names); and a proof of `StepKeepsHoleFree` over the ideal steps (a newly committed position was written while its segment was hot).
- verify(query): integer SUM rules carved into verified `rtdb_value::sum_total` (`integer_total`, `narrow`), called by `LinearSum::total`, `reduction::linear_value` and the vectorized `SumI64`, linked to Lean `Aggregates.measured`/`fits` (`sum_measured`; `sumNarrowed` narrows by `fits`). Nothing was compiled, proved or run.
  Owes lake build of `RTDB.Query.Aggregates`, Verus `sum_total` (3 controls), link `--area sum_total` (2 controls), `cargo test -p rtdb-value -p rtdb-query-operators`.
- verify(sql-syntax): operator precedence carved into verified `sql-syntax::precedence` (`Level`, `left`, `right`, `binds_at`); every literal binding power in `parser.rs` and `parser/query.rs` now names its level. New Lean `RTDB.Query.Precedence` (binds_right_iff, binds_left_iff, left_associative, binds_top, control). Nothing was compiled, proved or run.
  Owes lake build of `RTDB.Query.Precedence` and `RTDB.Query.All`, Verus `sql_precedence` (3 controls), link `--area sql_precedence` (2 controls), `cargo test -p rtdb-sql-syntax -p rtdb-sql`.
- refactor(typed): `try_compare_values` orders two floats by `rtdb_value::float_order::ieee_f64` (verified `scalar_order::ieee`), not `f64::partial_cmp`; same IEEE answers, one owner. Nothing was compiled, proved or run.
  Owes `cargo test -p rtdb-typed` (predicate float tests).
- verify(erase): the longest hold of each place that keeps a copy of an erased value is one shipped table, `rtdb_effects::plaintext_hold`, equal to Lean `PlaintextPlaces.seconds`. The page cache and a followed replica have 660 s there, not 600 s, since the timer turn, the log wait and the clock rate come on top of their periods. The published bound stays 900 s. Nothing was compiled, elaborated, proved or run.
  Owes Verus `plaintext_hold` (3 controls), link `--area plaintext_hold` (2 controls), the Lean build of `RTDB.Erase.PlaintextPlaces`, the builds of `rtdb-effects`, `rtdb-log`, `rtdb-query`, `rtdb-fold-persisted`, `rtdb-database`, `rtdb-cell` and `rtdb-grpc`, whose constants are asserted at compile time, and the census.
- fix(database): a followed replica owns its rows with the start of the last read of its log's end and drops them itself after ten minutes, also while commands arrive all the time, while a read hangs, once it was fenced, and while its claims are refused. Nothing was compiled, elaborated, proved or run.
  Owes `cargo test -p rtdb-cell a_replica_that_reads_no_log_drops_its_rows`, `cargo test -p rtdb-effects -p rtdb-database`, Verus `plaintext_hold` (4 controls), link `--area plaintext_hold` (3 controls), the Lean build of `RTDB.Erase.PlaintextPlaces`.
- feat(history, cell)!: a birth signs the terms of the record that is written, and the audience digest hashes the shared framing under a contract. Nothing was compiled, elaborated, proved or run.
  Owes Lean `RTDB.Cell.AudienceBytes`, Verus `reply_inputs` (+3 controls) and `decision_encoding`, link `decision_encoding` (+5 theorems, +2 controls), shell `birth-audience` and `scoped-delivery` with their mutants, `cargo test -p rtdb-value -p rtdb-typed -p rtdb-history -p rtdb-database -p rtdb-cell-records -p rtdb-cell -p rtdb-host`, census regeneration.
- verify(reclaim): the premise behind a hold decision is about the owner's read and every attempt of the order, and not about a frozen writer alone. Nothing was compiled, elaborated or run.
  Owes the Lean build of `RTDB.Reclaim.UnreadDisposal` (new: `Orders.a_sent_order_carries_a_current_decision`).
- fix(typed): series bucket extrema (`series_buckets.rs` `Number::compare`) order mixed and float operands by `rtdb_value::order::TotalF64` (key relation over numeric forms), not `partial_cmp().unwrap_or(Equal)`, under which a NaN tied with every number. Nothing was compiled or run.
  Owes the rtdb-typed unit tests (`number_order_is_total_with_nan_last_and_zeros_equal`).
- verify(query): `window.rs` `shifted_runs` splits each run into NULLs and targets by verified `window_target::lead_run_end`/`lag_run_start` (ensures stated by `lead_reads`/`lag_reads`) and takes the targets from `target`; its own saturating arithmetic is gone. Nothing was compiled, proved or run.
  Owes Verus `window_target` (5 controls), link `--area window_target`, the rtdb-query-operators unit tests (window page tests, `a_run_bound_is_the_per_row_decision`).
- fix(native-api,tx)!: a tracked query's claim carries the two instants its statement judged time at (`ClaimEvidence::live_at`, `valid_at`). Nothing was compiled, elaborated or run.
  Owes `cargo test --locked -p rtdb-keys -p rtdb-tx -p rtdb-resolve -p rtdb-unit-store -p rtdb-database -p rtdb-session -p rtdb-native-api`, `-p rtdb-host --test flight --test session_serving --test held_query_delivery --test noninterference`, the Lean build of `RTDB.Writer.SessionClaim` (new `TimedRead`), and the shell gate `funded-clock-range` with 5 new mutants.
  New test: `a_tracked_querys_claim_judges_a_lifetime_from_its_cut_and_valid_time_from_its_clock`. No hosted test runs a tracked query whose node clock is past a boundary and commits its claim.
  By reading only: a label-scoped query as of a time runs at the node's clock and not at that time, as before, and its claim says so.
- proof(read): what a read node owes a caller is one Lean law, tied to `replica::answer`, `cut_selection`, `replica::publication` and `renew_step`. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-database` and `rtdb-cell-membership`, Verus areas `replica_publication` and `membership_step` with their new controls, Lean `RTDB.Read.ReadNode`, the Link areas of the same names, and shell gate `membership.json`.
  `admitted` and its wait now take one decision from `replica/answer.rs`. The refusals and their order are the same.
- fix(maintenance,typed,index)!: a pruning merge no longer splits a version's index entries from the archive's half, a version that starts at the last instant is refused, and the pair of assertion and retraction is a contracted step. Nothing was compiled, elaborated, proved or run.
  Before this, a table with an index and an archived run counted a row twice, or not at all, after the first pruning merge past the version the archive holds. No error showed it. Sections that an older build pruned stay wrong until they are rebuilt.
  Owes the build and tests of `rtdb-index`, `rtdb-typed`, `rtdb-fold-persisted`, `rtdb-maintenance`, `rtdb-tx` and `rtdb-typed-memory` (new: `what_ends_and_what_survives_add_up_to_what_is_left`, `a_merge_beside_an_archive_nets_each_version_only_over_its_whole_history`, `a_pruning_merge_keeps_whole_only_the_rows_an_archived_run_also_holds`), Verus `ended_slices` (3 controls) and `section_blocks` (+3 controls), `lake build RTDB.Read.PairedEntries`, and the shell gate `signed-slice-replacement` with its mutants.
  No test runs a pruning job over a catalog with an archived run. Its cost is one read of the history of each row of a merge task, only for a table that has both an archive and an index.
- fix(tx,resolve): no client transaction writes the schemas `rtdb` and `store`, and staging refuses a record whose effects name the receipts table. Found by reading: only `xt`, `information_schema` and `pg_catalog` were reserved, so an unrestricted `DELETE FROM rtdb.receipts` removed a receipt and its key could decide again. Nothing was compiled or run.
  Owes the build and tests of `rtdb-tx` and `rtdb-resolve` (`a_native_arm_cannot_write_or_redeclare_legal_hold_or_receipt_storage`, `reserved_tables_in_resolution_retain_the_table_reference`), the shell gates `anchored-receipts` and `erased-units`, and a hosted test that sends such a statement.
- verify(writer,tx): a decision is sealed only after `TimedCut::follows` places it at or after the last decision of its log, and `RTDB.Read.JournalFacts` gives the order of the whole journal and the rows of a slot. Nothing was compiled, proved or run.
  Owes Verus `decided_once` (`appends_in_time`, `applies_in_time`, `a_recovered_log_rises`, control `a_decision_before_the_last_one`, repaired control `the_cut_excludes_its_own_receipt`), `retained_watch_ack` (`candidate_position`, `staged_origin`, control `candidate_goes_back`), `system_time` and `restore_pages` (they mount `coord/cut.rs`), the Lean build of `RTDB.Read.JournalFacts`, the test of `rtdb-writer` (`materialized_footprints_must_move_with_the_issued_version`), and the shell gate `group-commit`.
- fix(maintenance,erasure,fold-persisted): a merge, a derived build, an erase patch, feed resume, entity histories and the erase audit hold each Arrow page to its published digest (`ArrowFile::hold_to`, `PatchBasis::pages`, `every_page_of`), and a Parquet file read whole is held to its object's. The search for held copies now has the directory, so its skip by zone map, which never ran before, does run.
  Owes Verus `event_page` (`frame_is`, two new controls), the tests of `rtdb-format`, `rtdb-fold-persisted`, `rtdb-maintenance`, `rtdb-erasure`, `rtdb-writer` and `rtdb-query`, the shell gates and the census. Nothing was compiled, proved or run.
  A merge or derived-build fixture that publishes an Arrow file without a page directory is now refused. Three were changed. Tests that count reads or charge exact memory over these paths may need new numbers: each open now also reads the metadata object.
- proof(system): the commit step and the lost reply over one native execution. Written against Logkeeper dfc79942 by reading. Nothing was elaborated or run.
  Owes `lake build RTDB.Log.WrittenPrefix RTDB.System.CommitStep RTDB.System.LostReply RTDB.System.PresentedImage RTDB.System` in `verification/rtdb`, with the axioms that `#print axioms` lists for the main theorems.
  A passing build does not show that production meets `Judges`, `Remembers` or `Acknowledged`: no link area ties them to the Rust code.
- fix(history,writer): a filtered fork carries no named global of its parent and no census declaration that its parent had replaced. Nothing was compiled or run.
  Owes the tests of `rtdb-fold-persisted` (new: `a_filtered_head_tells_of_no_named_global`, `a_filtered_head_names_no_group_of_a_replaced_declaration`) and `rtdb-writer`.
  Still disclosed, by reading: the names and selectors of the declaration in force, to whoever may read the child's census, and their digest on every page the child serves; and the time of every batch of the parent through the cut, to whoever may read the child at a past time. A caller that declares a group under a value of its rows discloses that value.
- fix(outbound,s3): an AWS call that nobody answers ends after 10 s plus its upload instead of 120 s, a client's read timeout no longer cuts a body, and the DynamoDB witness sends a conditional write once. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-outbound -p rtdb-s3 -p rtdb-identity-aws -p rtdb-deploy` (new: `an_unanswered_exchange_ends_before_a_body_that_still_arrives`, `a_service_has_ten_seconds_to_answer_after_the_upload_and_never_more_than_the_exchange`).
  The 10 s, 60 s and 1 MiB/s are chosen, not measured.
- fix(tx,writer): a restore to the head that carries a custody dependency moves the head's cut through `Held::restored_to_its_end`, and a restore record that the fold refuses before it is sent ends the attempt (`fold_restore_record`). Nothing was compiled, proved or run.
  Owes Verus `decided_once` (`restores_to_its_end`, `a_restore_to_its_end_does_not_go_back`, `a_control_record_keeps_the_cut`, controls `a_restore_moves_the_cut_elsewhere`, `a_restore_moves_the_cut_back`), the Lean build of `RTDB.Core.DecidedOnce`, the census, the shell gates `edep-restore-head-stamp` and `multi-replay`, and `cargo test --locked -p rtdb-tx -p rtdb-writer` (`a_stamped_restore_to_the_head_moves_its_cut_and_no_other_control_record_does`, `stamped_head_restore_appends_one_beacon_and_replays_its_receipt`).
  By reading only: no other record moves the cut without a transaction.
- proof(erase): an erase gives a bound back each slice it hides exactly once, and an embedded member resolves the erases it owes before a write by one contracted step. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-typed-memory`, Lean `RTDB.Erase.SliceRefund`, Verus area `erase_turn` (3 controls) and the new law and control of `visible_slices`.
  By reading only: both resolutions pass `settle_erased` every visible slice of the versions they erase and no other. A row of another member, masked and never ended here, stays charged by design.
- fix(adapter-api, fold-persisted, typed)!: a zero that lets a reader conclude something is stated. Nothing was compiled, generated or run.
  Owes the builds of `rtdb-adapter-api`, `rtdb-adapter-server`, `rtdb-conformance`, `rtdb-fold-persisted` and `rtdb-typed`, the manifest test in `persisted/timeseries_store.rs` that forgets each zone map field, and the reaction debt test in `host/tests/sealed_changes.rs`.
- verify(plan): new Lean `RTDB.Query.Decorrelate` (rule 9: `matched_of_left_join`, `filtered_rejected`, `rule9`, `unmatched_aggregates_empty`, `present_absent`, `count_absent`, `sum_absent`, `Controls.unfiltered_count_star_counts_the_extension`), cited by `decorrelate::empty_group_safe`/`reflexive_key`. Nothing was elaborated.
  Owes the Lean build of `RTDB.Query.Decorrelate` and `RTDB.Query.All`.
- fix(writer, format): the firing gate reads a source's ordinal from its change key and refuses a key it cannot place. Nothing was compiled or run.
  Owes the builds of `rtdb-format` and `rtdb-writer`, the test `a_writer_change_key_states_its_ordinal`, the firing gate tests, and shell `authz-firing-gate` with its new mutant.
- verify(fold-persisted): the live trie build reads each row's IID through the verified `row_address::last_started_chunk` (Verus `live_row_address`, Lean `RTDB.Repr.Layout.LiveRowAddress`); `row_address` is compiled outside tests. Nothing was compiled or run.
  Owes Verus `live_row_address` and `live_iid_contents` (baseline + controls), `cargo test -p rtdb-fold-persisted live` (trie build), `cargo check -p rtdb-fold-persisted` (dead-code allow on `append_chunk`/`replace_last_two`).
- verify(erase): `SegmentKeyCopies.recorded_hold` says that no process uses a retired segment key after the wait, and that the bytes are gone only where the timers that clear them ran (`Watched`). `Step.tick` no longer assumes the drop. Nothing was elaborated.
  Owes the Lean build of `RTDB.Erase.SegmentKeyCopies` and `RTDB.Erase.PlaintextPlaces`. No code changed.
- fix(reclaim,cell)!: an original whose drop names no writer epoch waits for certified coverage (`HoldOrigin::writer_epoch`). Nothing was compiled, elaborated or run.
  Owes Verus `reclaim_kernel_step` (new law and new control), link `--area reclaim_kernel_step` (both `link_later_code` theorems changed, new control), the Lean build of `RTDB.Reclaim.UnreadDisposal`, the shell gate `disposal-tombstone` with 2 new mutants, and the generated output of `rtdb.admission.v1.proto` (comment only).
  Owes `cargo test --locked -p rtdb-reclaim -p rtdb-erasure -p rtdb-cell`, and `-p rtdb-writer` for `a_lone_dropped_database_with_a_gap_goes_only_on_a_hold_decision_and_leaves_its_incident`.
- test(maintenance): a pruning job over a catalog with an archived run keeps each row both hold, and every row counts once. Nothing was compiled, proved or run.
  Owes the test `a_pruning_job_over_an_archived_run_counts_every_row_once` of `rtdb-maintenance` and Verus `compaction_step` with the law `a_row_held_outside_loses_no_version`.
  `history_pruned_through` therefore does not say that every old version is gone: versions of a row that an archived run also holds stay.
- verify(query): vectorized MIN/MAX (BIGINT, DOUBLE, and the row-tracking DOUBLE path) decide by verified `extremum::replaces` through one generic `vectorized_agg::accumulate_extremum` (order `Ord::cmp` / `cmp_f64`); the chunked and per-mapping copies are gone. The TEXT accumulator and `merge_from`'s tie-by-row rule stay call-site reading. Nothing was compiled or run.
  Owes Verus `extremum` (callers), link `--area extremum`, the rtdb-query-operators unit and vectorized aggregate tests.
- fix(maintenance,unit-store): a merge's and a derived build's Parquet input, and their metadata objects, are hashed while they are copied to scratch and refused if the digest is not the published one (`UnitStore::published_stream`, `digest_step::digest_is`). A cached copy that names a punctured key is read again at the provider. Nothing was compiled, proved or run.
  Owes Verus `event_page` (`digest_is`, control `a_changed_object_is_admitted`), the tests of `rtdb-unit-store` (new: `a_unit_read_through_is_held_to_the_digest_of_its_stored_bytes`) and `rtdb-maintenance` (new: `an_input_that_is_downloaded_is_held_to_its_published_digest`), the shell gate `page-successors` and the census.
  A large Parquet input is now copied to scratch where the node has a disk cache, which costs its size in scratch once per merge. A Parquet input or a metadata object without a recorded digest is refused, so a fixture that omits it fails.
- verify(query): `keys/batch.rs` nested list, float vector and vector-against-value equality fold through one `rtdb_value::truth::conjoin` (verified `and` per step, stop at false); Lean `Relational.conjAll`, `conjUntilFalse`, `foldl_conj_false`, `conjUntilFalse_eq`, `conjUntilFalse_conjAll`, `conjAll_cons`. Nothing was compiled or elaborated.
  Owes the Lean build of `RTDB.Query.Relational` and importers, the rtdb-value and rtdb-query-operators unit tests (keys equality).
- feat(reclaim): a segment drop and its punctures need the archive's account of every record (`KeptRecords`), joined to the published root in Lean `System.DroppedRecord`. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-reclaim-ledger -p rtdb-writer` (new: `a_segment_is_kept_only_when_its_packs_leave_no_gap`, `kept_records_answer_only_for_their_own_range`, `a_parked_segment_stays_while_the_archive_lacks_its_records`), Verus area `segment_collection` with its four new controls, `lake build RTDB.System.DroppedRecord`, the shell tests of `log.py`, `protocols.py` and `writer.py`, and `verification/rtdb/census.tsv` for the new file.
- verify(format): a time series block's retraction deltas are read through one verified cut rule, `timeseries::retraction_cut::seen_at` (Verus `retraction_cut`, Lean `RTDB.Read.Changes.seenAt` / `seen_prefix_is_filter`); every `VersionedRetractions` operation takes its prefix. Nothing was compiled, proved or run.
  Owes Verus `retraction_cut` (baseline + 3 controls), the Lean build of `RTDB.Read.Changes`, the `rtdb-format` build and its timeseries unit tests (VersionedRetractions record/compact/truncate/rewind).
- verify(query): the vectorized TEXT MIN/MAX accumulator decides by `extremum::replaces` over byte order too; only `merge_from`'s tie-by-row rule stays call-site reading. Nothing was compiled or run.
  Owes the rtdb-query-operators vectorized aggregate tests.
- fix(query, value, plan): a group puts NULL with NULL at any depth, and `NullEquality` has two rules. Nothing was compiled, elaborated, proved or run.
  Owes the tests of `rtdb-value`, `rtdb-lang`, `rtdb-query-operators`, `rtdb-plan`, `rtdb-query` and `rtdb-sql`, Lean `RTDB.Query.Operators` and `RTDB.Query.Decorrelate`, Verus and link `three_valued`, and shell `page-exclusion` with its mutants.
- fix(erasure,row-deadlines,cell-due,writer)!: a reaction's place and a section built after its file no longer outlive an erase. Nothing was compiled, elaborated, proved or run, except the text scan of the shell rules.
  Reaction progress is keyed by `change_place` under the lineage secret, so an installation that holds reaction progress has to be reset. A wake whose newest change is at or before an erase keeps the erase pending (`wake_of_erased`).
  An index backfill beside rows later than the erase is now reached (`footprint::may_end`): a child can retract an inherited version before it applies the mask.
  Owes `cargo test --locked -p rtdb-row-deadlines -p rtdb-cell-due -p rtdb-erasure -p rtdb-cell row_deadline -p rtdb-writer reaction -p rtdb-host --test sealed_changes`, and mutants for the four new rules of `deadline-copies`.
  No test drives a hosted erase whose reaction handler never consumes, or a fork whose child retracts an inherited version before the mask. No law states either rule.
  The census register is unchanged: a `CensusCounter.key` and a group's named places are operator configuration and can still name an erased row, in the register history of every kept image. No incident names them yet.
- An untyped write (a SQL statement, a bulk load or a native Transact) is refused the schemas `app` and `sys` as well as the engine's own (`refuses_untyped_write`). Owed: compile rtdb-tx, rtdb-resolve, rtdb-writer and rtdb-host; run `an_untyped_arm_cannot_write_or_redeclare_a_system_or_typed_table`, `whole_typed_replay_consumes_the_inherited_ttl_tail_even_without_a_live_put`, the writer's `pipeline::tests::adapter` tests that now delete and erase through typed submissions, the host tests `no_spelling_of_a_reserved_table_is_written_by_a_statement_or_a_copy` (wire) and `reserved_names` (flight), and the shell gates `held-image-erasure` and `shard-holder-reads` with their mutants.
- verify(fold-persisted): the rows that an applied record or group adds to the live tables have a law. `LiveIndex::apply` and `apply_group` share one install, `live/install.rs`: each table is built once from all of its writes in order, and its batches take row addresses with no hole and no overlap. Nothing was compiled, elaborated, proved or run.
  Owes Verus `live_install` (5 controls), shell `native-decisions`, `cargo test -p rtdb-fold-persisted` and the census.
- proof(system): a head opened from a checkpoint remembers every decision it must. Nothing was elaborated.
  Owes the Lean build of `RTDB.System.OpenedHead` and `RTDB.System.CommitStep` (comments only there).
  A green build does not show that a merge drops receipts only by its planning root's bound, or that no merge is published between a cut and its root. Both are premises that rest on reading.
- fix(cell,cell-records): the evidence of an equivocation outlives its database, a fork that never published gives up its name and placement at its disposal, and three last-write decisions have contracts. Nothing was compiled, proved or run.
  Owes `cargo test --locked -p rtdb-cell-records -p rtdb-cell -p rtdb-writer`, first `the_disposal_of_a_fork_gives_up_what_its_unanswered_attach_held`, `a_fork_quarantined_before_its_move_is_ended_by_its_attach_or_its_expiry`, `a_quarantined_parent_is_not_forked`, `a_takeover_over_rival_batches_is_an_incident_and_marks_nothing`, `a_fork_read_by_the_writers_own_recovery_or_roll_is_recorded_before_it_answers` and the disposal tests,
  the Verus areas `control_settlement` (new, 5 laws, 4 controls), `seat_ownership` and `quarantine_bound`, `lake build` of `RTDB.Cell.Settlement`, `RTDB.System.SuccessorCut` and `RTDB.System.Multi.Succession`, the link areas `control_settlement` (new), `seat_ownership` and `quarantine_bound` with their controls,
  the shell gates `tenure-fences`, `founder-authority` and `route-journal` with their mutants, and `check_inventory.py`.
  By reading only: `FenceLineages::install` and `settle_founder` read before each write and write at the tag they read.
  Open: a declared lineage loss that no stamp can repair keeps its drain (`dev/architecture/control-plane.md`, "Open operator decision").
- fix(writer): every upload of a writer that can hold a row has a claim that ends. Without keeper time an upload is refused, where it used to be claimed for as long as the writer lived. Nothing was compiled or run.
  Owes the tests of `rtdb-writer` (new: `every_claim_on_an_upload_that_can_hold_a_row_has_an_end`; changed callers of `publication_pages` and `retirement_owners_leased`), its restore, park and boundary suites, and the simulations of `rtdb-host`. A job root is now an error, not an unleased root, while the keepers answer no time.
- verify(typed,value): typed `Compare::holds_partial` is the verified `rtdb_value::truth::holds_partial` (spec `admits_partial`, linked to Lean `Relational.Comparison.holdsPartial` by `link_holds_partial`). Nothing was compiled, proved or run.
  Owes Verus `three_valued` (+1 control), link `--area three_valued` (+1 control), the rtdb-typed unit tests (predicate floats).
- verify(query): `ROW_NUMBER` is verified `window_target::row_number` (spec `numbers`: `lower + number == index + 1`), linked to Lean `Aggregates.rowNumber` by `link_numbers`; `window.rs` calls it. Nothing was compiled, proved or run.
  Owes Verus `window_target` (+1 control), link `--area window_target` (+1 control), the rtdb-query-operators unit tests and SQL window tests.
- fix(erasure): a root that names an archived run is never certified as collected. Nothing was compiled or run.
  Owes the build and tests of `rtdb-erasure` and `rtdb-fold-persisted`, and the shell gate `restorable-floor` with its mutants.
  Owes the new `rtdb-writer` test `a_raised_floor_beside_an_archived_run_is_never_certified_as_collected`, which runs the same passes with and without the archive. With `domainStorage.coldTier` enabled, a raise stays pending once a run is archived, since nothing removes a cold manifest.
- verify(read): the pages of one cursor are the whole answer at its cut (`RTDB.Read.WholeAnswer`). No production code changed. Nothing was elaborated or run.
  Owes the Lean build of `RTDB.Read.WholeAnswer` and `RTDB`, and the census.
- fix(query): one group has one hash, and a direct key comparison answers as SQL equality. Nothing was compiled, elaborated, proved or run.
  Owes the tests of `rtdb-query-operators`, Lean `RTDB.Query.KeyHash`, Verus `scalar_order` with its new control, and shell `page-exclusion` with its new mutant.
- fix(erasure)!: an erase waits for a census counter that names its row, and raises `rtdb_erasure_census_key_erased_total` with the counter's name. Nothing was compiled, proved or run, except the text scan of the shell rules.
  Owes `cargo test --locked -p rtdb-erasure -p rtdb-reclaim -p rtdb-fold-persisted`, and a mutant for the new rule of `deadline-copies`. No hosted test edits a register between an erase and its purge.
  A replaced declaration leaves the history only at a later register edit (`with_edited_census`), so the operator needs two edits, the second after the history window. A floor raise that dropped it would need only one.
  Not covered: the places a census group names, and a counter whose row an erase by unit emptied version by version.
- verify(erase): the step of a masking mark and the head fence of the deadline sweep are leaf modules with Verus contracts (`mark_step.rs`, `head_fence.rs`, area `erase_fences`). Nothing was proved, elaborated, compiled or run.
  Owes Verus `erase_fences` with its four controls, and `cargo test --locked -p rtdb-erase-ledger mark_step`. `Lifetime.lean` changed only in its header comment.
  Of `Lifetime.Step` only `mark` is linked. `acknowledge` (`EraseInflight::require_acknowledged`) and `open_` (`read_masks`) are not.
- fix(erasure,writer): no root keeps the footprint of a lapsed dedicated turn, and an erase waits for a kept root without a turn from before it (`ImagesHeld::Turns`). Nothing was compiled, elaborated, proved or run.
  Every head checkpoint, flush cut and park records `Lapsed` for each stored turn that ended (`record_lapsed_turns`, `writer/src/pipeline/turns.rs`). A quiet member is driven by its image review (`node_dues.rs`).
  Owes `cargo test --locked -p rtdb-fold-persisted reservation` (new: `a_checkpoint_after_the_lapses_names_no_footprint_and_still_refuses_the_turn`), `-p rtdb-writer` (new: `a_root_holds_no_lapsed_turn_and_a_writer_opened_from_it_still_refuses_and_replays`, `an_erase_waits_for_a_root_without_a_turn_from_before_it_on_a_quiet_database`), the builds of `rtdb-erasure` and `rtdb-cell`,
  and the shell gates `reservation-order`, `deadline-copies`, `native-decisions`, `image-frontier`, `s3e-typed-refusals` and `scope-mail-deleted` with their mutants. No law states the rule yet, and no test drives it through `destroy_frames`.
  `LineageMask.rows` has no such copy: `capture_masked_rows` is called only by a test, and the production mask (`lineage_masks.rs`) writes no rows. If several shards fill it again, its `place` lies in a frame the frame review destroys.
- verify(tx): a replay carries the cut that its records give the head, and moves the applied position only when the head is at that cut (`replay/standing.rs`). The check at the end of `fold_entry` is now this step, and a promoted group passes through it too. Nothing was compiled, elaborated, proved or run.
  Owes Verus `fold` (3 new controls) and `decided_once` (`quiet::moved`, `folds_a_record`, control `an_image_that_lost_a_decision`), `cargo test -p rtdb-tx -p rtdb-writer` and the census.
- fix(cell,deploy)!: a deployment whose keepers' `quietMs` is above 29849 is refused, because a declared loss waits the window twice inside its 120 s call. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-cell` and `rtdb-deploy` (new: `two_loss_waits_take_at_most_half_of_a_call`, `a_quiet_window_leaves_a_declared_loss_room_to_answer`), Verus `seat_ownership` (1 new control), link `--area seat_ownership` (1 new control), the Lean build of `RTDB.System.Multi.Succession`, and the Terraform tests of `rtdb-cell`.
  The law does not bound the fences, the birth and the head write, which have the other half of the call.
- fix(feeds): a keyed page of one event that resumes inside a commit reaches the next receipt, and one rule (`rtdb_typed::changes::owed`) decides what lies after a feed cursor. Nothing was compiled, proved or run.
  Owes Verus `feed_delivery` (new area, 5 controls), Verus `restore_spans` (a caller of `UndoneSpan::contains` changed), the Lean build of `RTDB.Read.WholeAnswer`, the shell gate `change-feed` with its mutants, and the census.
  Owes the tests of `rtdb-typed`, `rtdb-database` (extended: `a_hosted_lane_bounds_pages_by_matching_receipts_and_resumes_after_its_own_cursor`), `rtdb-fold-persisted` and `rtdb-adapter-server`.
- fix(writer,log): one owner (`RestoreAttempt`) ends every parked restore. Whatever stops it before its append declines it, with its segment fenced and shown to be empty. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-log` and `rtdb-writer` (new: `a_restore_that_stops_before_its_append_leaves_the_parked_head`; changed: `stamped_head_restore_appends_one_beacon_and_replays_its_receipt`), Verus `segment_collection` (`settled`, `fence_fixes`, `crashed_attempt`, `a_look_does_not_decide`, controls `crash_after_append`, `crash_late_append`), the shell gates `hold-private-rewind`, `edep-restore-head-stamp`, `frame-extension`, `registered-retained-roots` and `suspension` with their mutants, and the census.
  No test loses the reply to the seal of the private segment, or refuses the append before it is claimed.
- fix(erase, writer): a status reports an erase only once its masking mark is raised, and a mark passes no erase it had not reached (`masking_mark/decision.rs`). Nothing was compiled, elaborated, proved or run.
  Owes Verus `erase_mark` (baseline + 4 controls), link `--area erase_mark` (3 controls), `lake build RTDB.System.Compose.EraseMark`, a regenerated `census.tsv`, the shell gates `ledger-partition-follows-place`, `captured-erasure`, `multi-replay`, `placed-erase-receipt`, `root-publication-exclusive` and `window-pending` with their mutants,
  and the tests of `rtdb-erase-ledger`, `rtdb-catalog`, `rtdb-tx`, `rtdb-erasure`, `rtdb-cell` and `rtdb-writer` (new: `a_status_reports_an_erase_only_once_its_mark_is_raised`, `a_mark_waits_for_the_erase_before_it`, and those of `masking_mark/decision.rs`).
- proof(query): the block sums of a section, the slices an edit ends and the walk of a series are linked to their Lean models. Nothing was elaborated or proved.
  Owes Verus `section_blocks` (new laws 5 and 6) and `ended_slices` (law 1 now also concludes `takes`), the Lean build of `RTDB.Read.PairedEntries` and `RTDB.Read.SeriesInstant`, and the link areas `section_blocks`, `ended_slices` and `series_walk` with their controls.
- fix(tx): a refused log entry leaves the root history as it was. `fold_entry` edits it last, after the comparison of the head with its decisions. Nothing was compiled or run.
  Owes the replay tests of `rtdb-tx`.
- fix(writer): a record that a decision appends on its own waits for the writes in flight. Nothing was compiled, proved or run.
  Owes the tests of `rtdb-writer`, Verus `retained_watch_ack` with its new control, and the shell gates `group-commit`, `multi-replay` and `staged-publication` with their mutants.
  No test drives a whole burst whose kept authority is opened again after such a record.
- fix(log)!: pin Logkeeper f3afdae3 (Rust, both locks, crate-graph persisted names with LOG_FORMAT=32, keeper fleet UPSTREAM, Lean lakefile and manifest). Every environment must be recreated, keeper media included. Owed: the build of both workspaces; the tests of `rtdb-log`, `rtdb-cell`, `rtdb-adapter-server` and `rtdb-host`; `shell_gate.py --logkeeper-root` with its self-test, for the twelve dependency rules that follow the new sources; the Verus areas under `dependencies/`, whose Logkeeper modules changed; every Lean module that imports `Logkeeper`, first `Log.Logkeeper` (`dropped_segment_covered` has a second case), `System.LogCalls` (`Performed` lost the field `annex`) and `System.PublishedPoint` (`reach_of_ceiling`). Nothing was compiled, elaborated, proved or run.
- fix(cell-due, writer)!: a timer is cleared only at the write it was listed at and after a head that cannot name it, so a restore that arms an ended deadline again keeps it. Nothing was compiled, elaborated or run.
  Owes the builds of `rtdb-cell-due`, `rtdb-row-deadlines`, `rtdb-writer` and `rtdb-cell`, their row deadline tests, Lean `RTDB.Erase.DeadlineTimers` with its three controls, and shells `deadline-copies` (five new mutants), `due-report`, `fired-row-dues`, `shard-due-route` and `group-commit`.
  No test drives the races through a whole restore, a reaction conversion or a crash between exposure and reconciliation.
  A fired entry has no conditional forget: a review or an ended write that races a restore of the same fired slot can still drop its listing. A cell without scoped heads publishes a parked restore's roots after exposure.
- fix(tx,erasure)!: a frame keeps only the part of a request its answer judged. The record of a request refused by its window or a fence, of an arm that was not selected and of a native write holds a commitment instead of the content. Nothing was compiled, proved or run.
  Owes the builds of `rtdb-tx`, `rtdb-writer` and `rtdb-erasure`; the tests `a_frame_after_an_erase_carries_no_content_of_the_closed_unit`, `a_capacity_refusal_keeps_only_an_arm_whose_units_were_open` and `family::request::recorded::tests`; the whole suites of `rtdb-tx` and `rtdb-writer`, because every record changed; shell `recorded-request` with its mutants and every shell this commit edits; the Lean build of `RTDB.Erase.FrameBound` (`recorded_requests_refuse`, `a_whole_request_leaves_a_covered_frame`); Verus `retained_watch_ack` and `frame_bound`.
  Regenerate `tools/crate-graph/persisted-names.json` (`rtdb.tx.TransactionRecord.recorded_request=17`, field 8 retired, and the messages `RequestArm`, `RequestPremises`, `SubmitCommitments`, `RecordedSubmission`, `RecordedRequest`) and the `outcome.proto` and `rtdb.fold.TxBatch` digests in `shells/placed-only-descriptors-frozen.json`, whose `outcome.proto` digest was already out of date before this commit.
  The `TxBatch` schema identity and every typed fingerprint changed (`rtdb.data.v2/submit`). A log written before is refused as BehindSchema: recreate the store.
  Open: a commitment is a plain digest, so whoever holds a retained frame can test a guess of a whole withheld part until the frame's segment is dropped.
- fix(log,writer): an idle writer that cannot read its segment key again refuses the write as not applied (`rtdb/segment-key-unavailable`) and keeps its seat, without a write recovery. Nothing was compiled, proved or run, except the text scan of one shell rule.
  Owes the tests of `rtdb-log` (new: `a_send_that_waits_for_the_segment_key_is_definite_and_names_no_lost_write`) and `rtdb-writer` (new: `a_write_that_finds_the_key_home_out_is_not_applied_and_costs_the_writer_no_recovery`), Verus `retained_watch_ack` (its source file is unchanged) and the shell gate `group-commit` with its mutants. `persisted.py --write` has one new error code to record.
  A later group of a batch whose first group was sent still ends unknown and recovers.
- fix(log)!: pin Logkeeper 72415d05. Nothing was compiled, proved or run, and both locks were edited by hand. It owes what the bullet of the pin f3afdae3 lists, at this revision.
  No test of RTDB meets a takeover that Logkeeper refuses `Equivocated` because of a rival batch found by a repair.
- verify(writer,tx): the writer places each decision after its own last one, and each row effect of a record stages one row. Nothing was compiled, proved or run.
  Owes the tests of `rtdb-writer`, `rtdb-tx` and `rtdb-fold-persisted`, Verus `retained_watch_ack` and `decided_once` with their six new controls, and the shell gates `group-commit` and `anchored-receipts` with their mutants.
  If a replay refuses a record as invalid after `RowStep::after`, an effect stages more or fewer rows than `Effect::stages_row` says.
  No test covers the archived run at `certify_history_collection`: it needs a raised floor beside an offloaded run. With `domainStorage.coldTier` enabled, a raise stays pending once a run is archived, since nothing removes a cold manifest.
- feat(reclaim)!: a deletion takes whole listings that were read after its probe, as values (`rtdb_blob::{Listing, Dated, ReadSince, Observed}`, `RetirementProbe::close_after`). Nothing was compiled, elaborated, proved or run, except the text scan of the shell rules.
  Owes `cargo test --locked -p rtdb-blob -p rtdb-unit-store -p rtdb-lineage -p rtdb-erase-ledger -p rtdb-reclaim-ledger -p rtdb-fold-persisted -p rtdb-reclaim -p rtdb-erasure -p rtdb-writer` (new: `only_a_listing_with_its_last_page_is_whole`, `a_truncated_listing_is_refused`, `a_failed_page_never_reads_as_an_empty_one`, `a_reading_that_began_before_the_probe_does_not_follow_it`, `a_deletion_holds_only_from_the_earliest_of_its_readings`, `a_member_whose_births_were_not_listed_is_missing_evidence_and_not_childless`),
  Verus `page_reach` with its five new controls, `lake build RTDB.Reclaim.ProbedReading`, the shell gates `complete-listing` (new), `reclaim-wiring`, `reverse-birth`, `shared-reach`, `lost-roots`, `keyring-lease` and `disposal-tombstone` with their mutants, and the census row of `object/gathering.rs`.
  A disposal sweep lists the claims of the database once more for each object, and an orphan pass that probes lists the active erases twice.
- fix(read): the fold of a grouped read, the merger of its pages and `LiveMin` share one order of values and one verified extremum rule, which moved to `rtdb_value::extremum`. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-value`, `rtdb-query-operators` and `rtdb-typed` (new: `pages_put_keys_together_as_one_fold_does`), Verus and link area `extremum` at the new path, the Lean build of `RTDB.Read.WholeAggregate` (new), and the census.
  No law covers the pages of a spatial or nearest join.
- fix(writer): a waiting family resolution closes the burst's intake, and the drained writer resolves it. Nothing was compiled, proved or run.
  Owes the tests of `rtdb-writer`, with `a_full_pipeline_drains_for_a_family_resolution` and the two burst tests that now share `test_support::gated`, Verus `retained_watch_ack` with its new control, and shell `group-commit` with its new mutants.
- fix(writer): the evidence of kept packs names its database, writer and segment, and is decided from the archive's index (`packs::archived`). Nothing was compiled, proved or run.
  Owes Verus `retained_watch_ack` with its new `packs_*` and `publish_kept_*` controls, the shell gates `owner-seal-archive`, `restorable-floor` and `multi-replay` with their mutants, and the tests of `rtdb-writer` (new: `an_open_segment_owes_full_packs_and_a_closed_one_owes_every_pack`, `rolled_evidence_needs_the_closed_packs_of_each_fenced_segment_of_its_own_database_and_writer`).
- verify(fold-persisted): joining small batches moves, drops and repeats no row of a live table. Nothing was compiled or run.
  Owes Verus `live_install` (new module `relation`, four new controls), `live_row_address` and `live_iid_contents` (both reduced to the search), and the tests of `rtdb-fold-persisted`, among them `every_row_keeps_its_address_while_small_batches_join`.
- fix(reclaim-ledger): collection of archive packs stops at a gap in the index (`whole_prefix`). Nothing was compiled, proved or run.
  Owes the tests of `rtdb-reclaim-ledger` (new: `collection_passes_no_gap_between_packs`, `collection_stops_at_a_gap_until_its_pack_arrives`), Verus `segment_collection` with controls `collection_passes_a_gap` and `collection_guesses_the_start`, `lake build RTDB.System.DroppedRecord` (comments only), the shell gate `restorable-floor`, and the archive tests of `rtdb-writer` and `rtdb-host`.
- fix(typed,tx)!: no request names an entry of a receipt as an erasure unit. Nothing was compiled, proved or run.
  Owes the tests of `rtdb-value`, `rtdb-fold-core`, `rtdb-typed` and `rtdb-tx`, and the shell gate `erased-units` with its mutants.
  No hosted test sends such a unit yet.
- fix(cell-due, writer, log)!: a fired entry is forgotten only at the writes it was listed at, and a restore or a birth records the fires it brings back before anyone relies on them. Nothing was compiled, elaborated or run.
  Owes the builds of `rtdb-log`, `rtdb-row-deadlines`, `rtdb-writer`, `rtdb-cell-due` and `rtdb-cell`, their row deadline and fired index tests, Lean `RTDB.Erase.DeadlineTimers`, and shells `deadline-copies` (four more mutants) and `fired-row-dues`.
  No test drives a restore that undoes a claim, a fork that inherits a pending fire, or the refusal of a parked restore over a log without scoped heads.
- fix(log): the question whether a member stores nothing is Logkeeper's read-only `Absence`. Nothing was compiled, proved or run.
  Owes the tests of `rtdb-log` and `rtdb-host` (`--test cell`), shell `disposal-tombstone` with its changed mutants, and the Lean build of `RTDB.System.LogCalls`.
- fix(log,reclaim-ledger,writer)!: the key sweep before a purged segment needs the archive's account of the whole history below it (`AccountedHistory`). Nothing was compiled, elaborated, proved or run.
  Owes the tests of `rtdb-log`, `rtdb-reclaim-ledger` (new: `a_history_is_accounted_for_only_up_to_its_first_gap`) and `rtdb-writer`, Verus `segment_collection` with control `a_history_is_accounted_past_a_gap`, `lake build RTDB.System.DroppedRecord` (comments only), and the shell gate `restorable-floor` with its mutants.
  No test drives the sweep of a writer over an archive that misses a pack.
- fix(writer): a feed hold or history window that needs no record is confirmed only after a log read. Nothing was compiled, proved or run.
  Owes the tests of `rtdb-writer` (new: `a_deposed_writer_does_not_confirm_a_window_its_successor_replaced` and `a_deposed_writer_does_not_confirm_a_feed_hold_its_successor_released`) and shell `pin-floor` with its new mutants.
- verify(rtdb): the state recovered after a crash is the fold of the history (`RTDB.System.RecoveredState.recovered_state`), and the two comparisons of an image's end have a Verus area and a link area. Nothing was compiled, elaborated, proved or run.
  Owes the Lean build of `RTDB.System.{RecoveredState,PresentedImage}` and `RTDB.System.Compose.{ImageChain,ReplacedWriter}`, Verus `image_end` (new, 5 controls), link `--area image_end` (new, 2 controls), the build and tests of `rtdb-log`, the shell gate `image-chain` with its mutants, and the census.
  `ImageChain.Injective`, `chain_injective`, `consumed_exactly`, `faithful` and `successor` are gone: they took a chain step with no collision on any input, which no digest of fixed width is.
- verify(fold-persisted): `append_group` calls the one function whose contract says what an append adds. Nothing was compiled or run.
  Owes Verus `live_install` (`relation::append`, `run_end`, new control `run-past-the-end`) and the tests of `rtdb-fold-persisted`.
- fix(database, adapter-server): erase status denies an erase only from a confirmed head, and only by its own code. Nothing was compiled, proved or run.
  Owes the tests of `rtdb-database` and `rtdb-adapter-server` (new: `a_deposed_writer_does_not_deny_an_erase_above_its_head`) and the shells `adapter-erase` and `adapter-controls` with their new mutants.
- proof(read)!: the served change feed is `RTDB.Read.Changes.changes` (`RTDB.Read.FeedPage`). `feeds/retained_changes.rs` is deleted: nothing called it, and it was the only code linked to that law. Nothing was compiled, elaborated, proved or run.
  Owes the build of `rtdb-database`, the Lean build of `RTDB.Read.FeedPage` and `RTDB`, link `--area feed_delivery` (new, 2 controls), the shell gate `change-feed` and the census.
  By reading only: each version of a selected row inside a page gives one touch, at its recorded version, and a page ends no later than any of its scans.
- fix(feeds)!: a pool feed page says a range is complete only as far as a sweep of the followed heads showed (`rtdb_pool_feed::HeadSweeps`), not on the range owner's word. A poll claims nothing. Nothing was compiled, proved or run.
  Owes Verus `feed_freshness` (new laws `a_sweep_proves_only_what_was_delivered` and `a_claim_needs_both`, 2 new controls), the shell gate `pool-feed` with its mutants, and the tests of `rtdb-pool-feed` and `rtdb-adapter-server` (new: `an_owner_that_hides_an_advance_cannot_have_the_feed_claim_to_be_complete`; changed: `pool_feed_repairs_expired_keeper_range_inline_and_reports_refused_gap_as_cursor_expired`).
  A database that no page has named stays the range owner's word, for its existence and for the completeness of its range.
- fix(cell-due)!: the time index refuses pre-cutover erase keys (DueSelection::Retired and retired_erase_key deleted; first_ready_at reads the first entry). Nothing was compiled or run.
  Owes the `rtdb-cell-due` unit tests (time index refusal, repair pages, armed deadlines, first_ready_at).
- verify(repr): `MemoryTrie.chunk_iid_is_flat` / `live_lookup_reads_the_flat_history` consume `LiveRowAddress` (the live trie build reads IIDs through chunk addresses). Nothing was proved.
  Owes the Lean build of `RTDB.Repr.Layout.MemoryTrie` and its importers (`RTDB.Repr.Layout`, `RTDB.Query.RangeObservation`).
- test(maintenance): the cold-run Parquet assert in `jobs/domain.rs` names the verified `rtdb_format::detect_format`. Nothing was compiled or run.
  Owes the `rtdb-maintenance` jobs domain tests.
- perf(format): the search of a page's block of entity ids compares two ids as big-endian numbers (`iid_native::before`), under a trusted contract, and calls no slice comparison. Nothing was compiled, proved, run or measured.
  Owes Verus `iid_block` with its controls, a regenerated `census.tsv` with the new trusted function, the build and tests of `rtdb-format` (new: `the_number_order_is_the_verified_order`), and a measurement of a selection over many pages.
- feat(maintenance, writer)!: a rewrite's inputs and a flush's tail are published only from the evidence that the files record every row kept. Nothing was compiled, proved or run.
  Owes the builds of `rtdb-unit-store`, `rtdb-maintenance` and `rtdb-writer`, the merge, domain job and flush tests, the host fold fixture, and Verus `compaction_step` with its four new controls.
  Run a flush of masked rows first: a flush whose file records another count than its frozen table now fails instead of publishing.
- feat(catalog, fold-persisted, maintenance, writer)!: a publication record carries the count of its rows, and the writer decides the count again. Nothing was compiled, generated, proved or run.
  Owes the builds and tests of `rtdb-catalog`, `rtdb-fold-persisted`, `rtdb-maintenance`, `rtdb-tx`, `rtdb-writer` and `rtdb-database`, and the host tests that rewrite files. Test fixtures now use `PublishRecord::fixture` behind the feature `test-support` of `rtdb-catalog`.
  Owes Verus `compaction_step` (`account.rs` moved to `rtdb-catalog`; new laws `the_net_is_what_was_kept` and `what_the_catalog_held_is_in_the_files`; 3 new controls, and 3 whose failing function changed), its link, and the shell gates `fold-subfolds`, `page-successors`, `shard-flush-erasure` and `placed-only-descriptors-frozen`.
  Owes the regeneration of `census.tsv` and `tools/crate-graph/persisted-names.json`. The frozen digest of `publication.proto` did not match the file before this change either; it is now that of the file.
  Run a rewrite of a file that an erase patched first: the check rests on a patched page keeping the number of its rows.
- refactor(maintenance): one function decides and counts what becomes of each row a rewrite read (`compact/row_fate.rs`). Nothing was compiled, elaborated, proved or run.
  Owes Verus `compaction_step` (new module `row_fate`, 5 new laws, 4 new controls), the tests of `rtdb-maintenance` (new: `a_row_goes_only_for_what_was_found_of_it`, `each_row_is_counted_once_under_the_reason_it_went_for`), the shell gates `version-time`, `erasure-removal`, `held-image-erasure`, `owned-mask` and `signed-slice-replacement` with their mutants, the Lean build of `RTDB.Repr.Account`, and the census.
- test(erasure,cell,s3): the runs that the owed erase and the witness put lacked. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-writer --test erasure_suite` (`a_refused_publication_over_a_whole_log_only_makes_the_disposal_wait`, `an_owed_erase_in_a_lost_range_above_the_root_is_named_on_the_living_fork`, `a_pass_that_loses_the_race_for_the_mark_records_no_lost_erase`), `-p rtdb-cell --test lifecycle` (`the_lost_erases_of_a_database_are_read_from_the_records_its_disposed_relatives_left`) and `-p rtdb-s3` (`a_witness_put_whose_reply_is_lost_is_sent_once_and_settled_by_reading_it_back`, `a_witness_put_that_is_not_found_afterwards_stays_unknown`).
  Risk: the lost range rests on replaced in-process keepers that refuse or disown the old segment. A keeper that answered for it would make the disposal wait instead.
- verify(format): an insertion into the row trie loses, repeats and misplaces no row. Nothing was compiled or run.
  Owes Verus `trie_insert` (new) and `iid_partition` (the split now also says that its tree is sound; control `swap_child_positions` expects one more failure), and the tests of `rtdb-format`, among them `trie_contracts`, and of `rtdb-fold-persisted`.
- fix(cell, writer): a restore fails while the timers of its restored head cannot be read, and an entry whose census moment cannot be read is refused. Nothing was compiled, proved or run.
  Owes the tests of `rtdb-cell` and `rtdb-writer` (new: `a_restore_does_not_answer_over_timers_whose_head_it_cannot_read`, `an_entry_without_a_readable_census_moment_is_refused_under_a_fence`) and the shells `inherited-restore` and `group-commit` with their new mutants.
- verify(system): `CallReceipts` starts the writer replacement and the commit step from the answers of `HeadActs::replace` and `Seat::send_on`. `OpenedHead.recovered_head_remembers` joins `RecoveredState.recovered_state` with the receipts, and `OpenedHead.Turns` refuses a lapsed turn after a recovery. The `group-commit` rule on a waiting family resolution is two rules, one for each file, and two stale mutants of `shard-shares` and `kept-settlement` name the present source. Nothing was elaborated, compiled or run.
  Owes the Lean build of `RTDB.System`, and shells `group-commit`, `shard-shares` and `kept-settlement` with their mutants. A script matched the rules against the source, and each mutant breaks its rule.
- refactor(typed): one decision clears every client write, typed or untyped, and staging takes only what it cleared. Nothing was compiled, proved or run.
  Owes the builds of `rtdb-typed`, `rtdb-tx`, `rtdb-resolve`, `rtdb-typed-memory` and `rtdb-writer` with their tests, Verus area `client_write` with its eleven controls, and shells `adapter-judge-step`, `adapter-window`, `bound-judge`, `erased-units`, `expiry-folded-total`, `expiry-sweep`, `generation-floor`, `held-image-erasure`, `receipt-handoff`, `shard-expiry`, `staged-publication`, `system-xact`, `timed-global` and `unit-binding-retirement`.
  That `client_write::owner` and `unit_name` read a name into its owner is tested and not proved.
- proof(read): the log of a key by version, for a forked or restored database (`RTDB.Read.VersionLog`), and the refusal of a token above the end of the log (`RTDB.Read.ReadNode`). Nothing was elaborated or proved.
  Owes the Lean build of `RTDB.Read.VersionLog`, `RTDB.Read.ReadNode` and `RTDB`, and the census.
  By reading only: after a restore a store holds the standing writes and no others, and the marker's record writes no row.
- verify(fold-persisted): `with_writes` calls one function whose contract says what every live table shows afterwards. Nothing was compiled or run.
  Owes Verus `live_install` (`install::install`, controls `last-write-skipped` and `built-table-not-shown`), shell `native-decisions` and the tests of `rtdb-fold-persisted`.
- fix(cell,reclaim,adapter-server)!: every order that drops a database names the writer epoch that was suspended, and the End compares it with the suspension (`drop_writer_step`). Nothing was compiled, elaborated or run.
  Owes Verus `reclaim_kernel_step` (new step, law, projection and 2 controls), link `--area reclaim_kernel_step` (new `link_writer_code` and control), the Lean build of `RTDB.Reclaim.Kernel` and `RTDB.Reclaim.UnreadDisposal`, the shell gates `suspension` (2 new rules and mutants), `drop-deadline` and `disposal-tombstone`.
  Owes `cargo test --locked -p rtdb-reclaim -p rtdb-erasure -p rtdb-cell-records -p rtdb-cell -p rtdb-writer -p rtdb-adapter-server -p rtdb-cli`, and `-p rtdb-host --test flight --test noninterference`.
  Regenerate `tools/crate-graph/persisted-names.json` for `rtdb.admin.v1.DeleteInstallationRequest.writer_epoch=3`.
  No hosted test suspends a database through the wire and then drops it with the suspended epoch. That path was refused before this change.
- fix(errors)!: a refusal is Gone only for a database that its own record says is absent. Nothing was compiled, generated, proved or run.
  Owes the generated code of `rtdb.error.v1` (`ERROR_KIND_NOT_FOUND_NOT_RETAINED`), the tests of `rtdb-value`, `rtdb-wire`, `rtdb-log`, `rtdb-adapter-api`, `rtdb-adapter-server`, `rtdb-pgwire`, `rtdb-database`, `rtdb-cell` and `rtdb-host` (new: `only_a_database_that_is_absent_is_refused_gone`, `a_refusal_of_a_segment_never_says_that_the_database_does_not_exist`, `a_bare_not_found_does_not_say_that_the_database_is_gone`), and the shells `typed-busy` and `route-journal` with their new mutants.
- fix(writer,typed): a conflict decided before an erase and redeemed after it gets a turn over whole tables and index sections, so no log frame or root after the erase names an erased key. Nothing was compiled, elaborated, proved or run.
  Owes `cargo test --locked -p rtdb-typed reservation` (new: `a_widened_footprint_covers_the_original_and_names_no_key`), `-p rtdb-fold-persisted` (extended: `raised_floor_keeps_the_reflected_prefix_and_each_surviving_admission`), `-p rtdb-writer` (new: `a_conflict_from_before_an_erase_redeems_for_a_turn_that_names_no_key`) and the shell gate `reservation-order` with its mutants.
  No law states that `Footprint::widened` covers `Footprint::changed`; a unit test samples it. No writer test redeems across an inherited erase.
- fix(lineage): the chain of ledgers a database reads refuses a lost register, and its closure is a contracted function (`lineage/chain.rs`). Nothing was compiled, elaborated, proved or run.
  Owes Verus `lineage_chain` (baseline + 7 controls), link `--area lineage_chain` (4 controls), `lake build RTDB.System.Compose.LineageChain`, a regenerated `census.tsv`, the shell gate `page-successors` with its mutants,
  and the tests of `rtdb-lineage`, `rtdb-maintenance`, `rtdb-erasure` and `rtdb-writer` (new: `a_chain_with_a_lost_register_is_refused_and_one_with_a_lost_listing_is_whole`, `a_successor_without_ancestors_whose_register_was_lost_is_refused_and_a_replacement_is_not` and those of `lineage/chain.rs`).
- verify(typed): one verified ranked window (`request_limit::ranked_window`: keeps `limit + lookahead`, reads one past, refused when the read leaves `usize`); ranked_state validation, seed page sizes, page loops, suggested page bytes and `top_k` take it, replacing three saturating and five checked copies. Nothing was compiled, proved or run.
  Owes Verus `request_limit` (3 new laws, 3 new controls), Lean `RTDB.Read.Changes` (`rankedRead_tells_more`, `rankedRead_keeps_a_prefix`, `keptRead_cannot_tell`) and `cargo test -p rtdb-typed request_limit maintained`.
- refactor(writer,lineage)!: the log-pinned fork is deleted (`WriterHandle::fork_at`, `Forks::fork`, `EdgeOwner::LogPin`, `lineage::open_edge`, and the settling and release of such edges). Only tests called it. Nothing was compiled or run.
  Owes the builds and tests of `rtdb-lineage`, `rtdb-erasure`, `rtdb-writer`, `rtdb-cell` and `rtdb-host`, the shells `restore-chain` and `registered-retained-roots` with their mutants, and `persisted-names.json`.
  Risk: about 90 tests lost a `ForkPinned` record of the parent and now rest on the birth reference, or on a birth edge that they open, so a test that counts records or collection passes can need another count.
  Left: `ForkPinned`, `ForkReleased` and `ForkPins` still decode and fold, and `floor_clamp` still reads them, but nothing writes them. Their removal changes the frozen descriptors of `rtdb.history`, which must be regenerated.
- verify(log,tx): the judgment of a retained append claim is `seat/settlement.rs` `judge`, under a contract that Lean `Log.Settle.judgeClaim` states, and link area `decided_once` ties `CommitStep.Remembers` and `Judged` to the head and the lookup of Verus `decided_once`. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-log` (`seat::settlement::tests` and the `settlement_agrees` tests in `seat.rs`), Verus `append_settlement` (new, 3 controls) and `decided_once` (one new control), link `--area append_settlement` and `--area decided_once` (new, 2 controls each), the Lean build of `RTDB.Log.Settle` and `RTDB.System.LostReply`, and the census.
- fix(database)!: an answer about the present takes `rtdb_database::confirmed_head::ConfirmedHead`. `current_head` is now `applied_head`, and `DatabaseHandle::linearizable_head` returns the new type. Nothing was compiled, proved or run.
  Owes the tests of `rtdb-database`, `rtdb-session`, `rtdb-ffi`, `rtdb-cell`, `rtdb-cell-due`, `rtdb-adapter-server` (new: `a_deposed_writer_claims_nothing_about_the_present`) and `rtdb-host`, and the shell gates `view-cache` (4 new checks, 5 new mutants), `owner-family-admission`, `read-consistency`, `change-feed`, `typed-place-hint`, `erased-units`, `fired-row-dues` and `read-reply-edep` with their mutants.
- refactor(fold-persisted): `LiveTable::append_batches` is the one edit of a live table's rows; a single write and a merge of two segments take it too. Nothing was compiled or run.
  Owes the tests of `rtdb-fold-persisted` (live tables, sealed merges, binary keys) and the live apply benchmark for a single write.
- verify(value,fold-persisted,tx): a removal by address is refused unless the address is that of the row it names, a typed put is keyed by the buffer, and `Snapshot::with_applied` is shown to be the step of `RTDB.Read.LiveFold`. Nothing was compiled, proved or run.
  Owes the builds and tests of `rtdb-value`, `rtdb-fold-persisted`, `rtdb-tx`, `rtdb-resolve`, `rtdb-database`, `rtdb-cell` and `rtdb-query`, Verus area `placed_address` with its three controls, the Lean build of `RTDB.Read.LiveFold`, and shells `anchored-receipts`, `authz-ordered-admission` and `placed-row-keys`.
  Open: for a SQL table placed by another column, a record's own place for a removed row is not checked against the row.
- proof(tx): the predicate of an admitted `unchanged` guard selects at the commit what it selected at the read (`RTDB.Transaction.UnchangedAnswer`). Nothing was elaborated or proved.
  Owes the Lean build of `RTDB.Transaction.UnchangedAnswer` and `RTDB`, and the census. No link relates its premises to the Verus areas `change_images` and `adapter_submit_judge`.
  By reading only: the change index names every key written after the basis, and the read's present is not before the time of its cut.
- test(host): an erase over gRPC that names an entry of a receipt is refused in either arm, and the retry it would have redacted still replays. Nothing was compiled or run.
  Owes `rtdb-host` test `flight`, `no_erase_over_grpc_names_an_entry_of_a_receipt_in_either_arm`.
- fix(writer, tx, log): the evidence of a writer's recovery names its database. Nothing was compiled, proved or run.
  Owes the builds and tests of `rtdb-log`, `rtdb-tx` and `rtdb-writer` (new `a_claim_takes_no_opening_and_no_replay_of_another_database`), Verus areas `segment_boundary` (new controls `succession_serves_another_database`, `succession_opens_from_another_database`, `succession_keeps_a_foreign_settlement`, `succession_starts_over_another_database`, `succession_starts_at_another_epoch`), `fold` (new control `visit_forgets_its_database`), `restore_spans`, `system_time`, `receipt_evidence` and `segment_collection`, and link area `writer_recovery`.
  No test drives a settlement of another database into `cursor::kept`: only the log crate forms one.
- fix(feeds)!: a pool feed's claim of completeness is about acknowledgement and names its databases (`PoolFeedShardHorizon.named_in_pages`). `OwnerWord` and `Claim` make a sweep the only source of a claim. Nothing was compiled, proved, generated or run.
  Owes Verus `feed_freshness` (one new law, 2 new controls, changed contracts of `HeadSweeps`), the tests of `rtdb-pool-feed` and `rtdb-adapter-server`, the persisted-names check, and the shell gate `pool-feed` with its mutants.
- fix(proof): the Lean sources use the names that 4.35 keeps (`ite_eq_left`, `ite_eq_right`, `dite_eq_left`, `dite_eq_right`, `ite_true`, `ite_false`). A deprecated name is a warning, and the package makes a warning an error, so each new use of `if_pos` or `if_neg` stops the build. Nothing was compiled, elaborated, proved or run.
  Owes the elaboration of `RTDB` and of the link areas `float_bits`, `section_blocks` and `watch_opening`. Only names that the toolchain marks as deprecated, `seal` as a name and `by cases h,` inside an anonymous constructor were looked for.
- fix(cell-records,cell): a database that left a pool is gone only when its head ended, and a fence census records already-ended only from that head. Nothing was compiled, proved or run.
  Owes the builds and tests of `rtdb-cell-records`, `rtdb-cell` and `rtdb-adapter-server`, `rtdb-cell-records` test `a_departed_database_is_gone_only_at_its_end_and_a_stale_pool_learns_the_current_one`, Verus area `departure` with its two controls, and shells `tenure-fences`, `seal-evidence`, `cell-published-audience` and `route-journal`.
  Open: no test drives a census Drop around two moves, and no Lean statement stands behind `departure_step`.
- refactor(log,store,cell-records): a decision and the write it leads to name one object. `HeadObject` (`scoped_head/replaced.rs`) holds the key, bytes and tag of one read or of one write that succeeded; `commit_head` writes over it, and refuses a write that judged no mark and changes the public epoch, last seal or head (`ownership::unsealed`). `Register::observe` and `replace_observed` do the same for a control register, used by `FenceLineages::install`, `settle_installation` and `settle_founder`.
  Owes Verus `seat_ownership` (1 new function, law and control), the build of `rtdb-store`, `rtdb-log` and `rtdb-cell-records` with and without `sim` and `test-fixtures`, their unit tests (new: `a_decision_is_installed_only_over_the_value_it_was_made_from`, `a_write_that_judged_no_mark_keeps_the_public_tenure`, `a_write_without_a_seal_keeps_the_tenure_or_ends_a_private_restore`),
  and the shell gates `due-report`, `fork-filter-opening`, `founder-authority`, `frame-facts`, `hold-private-rewind`, `inherited-restore`, `membership`, `native-decisions`, `pool-feed`, `restorable-floor`, `reverse-birth`, `row-deadline-head`, `scoped-delivery`, `scoped-head-cas`, `seal-evidence`, `tenure-fences` and `terminal-successor` with their mutants (matched by text only).
  Open: the other direct `Register::cas` calls of `rtdb-cell-records` still take a tag from the caller. Nothing was compiled, proved or run.
- fix(cell): the expiry of a prepared fork settles in the pool that the fork left. Nothing was compiled or run.
  Owes the build and tests of `rtdb-cell`, first `a_fork_that_left_its_reservation_pool_settles_its_expiry_there`.
- fix(writer): the key of a restore marker is not destroyed after an error that leaves open what the record is. Nothing was compiled or run.
  Owes the build and tests of `rtdb-writer` and shell `frame-commitment` with its mutants.
  Open: no test injects a failure between the two opens of one puncture.
- verify(compose): `served_framed` has no keeper premise. `StepKeepsHoleFree` was false (an unframed write to the hot segment, then the admission that commits it, which is a framed step) and is deleted with `holeFree_init`; the inductive invariant is `KeeperRun.Clean` (sealed history framed through the frontier, hot segment framed above it through `wlen`, an uninstalled segment unwritten above its base): `Clean.init`, `Clean.step` (every ideal step; the framed premise serves `write`), `Clean.holeFree` (through `journal_head_iff` and `Inv.effective_written`). `served_framed` now takes only `H-inj`. Nothing was elaborated.
  Owes `lake build RTDB.System.Compose.KeeperRun` (risks: `subst S` direction in the write case, `injection ... with` shadowing, the catch-all `Step` case rebuilt by defeq, `unfold HeadOk; rw` on the match, the 9-field `lost_ok` pattern, unused pattern names under warningAsError).
- refactor(log): `continuation_of`'s pure part is `segment_continuity/carried.rs` `carried_end` with law `carried_end_is_carried` (closure row 4). Nothing was compiled or proved.
  Owes Verus `packet_cover` (baseline and controls `carried_gap_unchecked`, `carried_members_ignored`, `carried_checkpoint_any_end`), `cargo test --locked -p rtdb-log segment_continuity`, shell `seal-evidence` with its three rebound rules and new mutants. Risks: the generic enum `Carried<C>` without derives under Verus, the `forall|end: u64, chain: C|` quantifier.
- verify(writer): `ack_step` lives in `seat/phase.rs` beside `seat_step`; link area `seat_machine` proves `link_ack_step` (= Lean `SeatEvent.ackStep`). Nothing was elaborated or proved.
  Owes link `seat_machine` (new theorem and control `ack_step_own_epoch`) and Verus `retained_watch_ack` over the moved spec.
- refactor(writer): `advance_cut` returns `CutStep` (Advance, Handoff, Retire); `finish_cut` runs a step only where `CutPhase::next` admits it. Nothing was compiled or run.
  Owes `cargo test --locked -p rtdb-writer` (the flush cut tests now take `.task()`).
- fix(writer): an archiving task that stops without an answer is a failed archive, reported as a warning. Nothing was compiled or run.
  Owes the tests of `rtdb-writer` (new: `an_archiving_task_that_stops_without_an_answer_is_a_failed_archive`).
- fix(writer): a restore whose started append is refused for certain is declined, and an error that leaves the mark says that the restore may have been applied. Nothing was compiled, proved or run.
  Owes the tests of `rtdb-writer` (new: `a_started_append_that_the_log_refuses_for_certain_returns_the_head`, `a_started_append_with_an_unknown_outcome_keeps_the_mark`, `a_refusal_over_a_segment_that_holds_the_record_keeps_the_mark`) and shell `hold-private-rewind` with its three new mutants.
  No test refuses a started append with an equivocation.
- feat(cell)!: a declared loss needs the operator's retry key, and one key gives one successor. Nothing was compiled, elaborated, proved or run.
  Owes `cargo test -p rtdb-cell-records -p rtdb-cell -p rtdb-cli` and `-p rtdb-host --test cell` (new: `calls_under_one_loss_key_share_one_successor_and_one_outcome`, `two_calls_that_race_for_a_fresh_loss_key_dispatch_one_plan`, `a_loss_key_refuses_another_statement_and_another_form`, `two_calls_for_one_recorded_loss_answer_one_outcome`, `a_loss_recorded_for_an_earlier_head_is_refused_before_it_waits_or_births`).
  Owes Verus `seat_ownership` and link `--area seat_ownership` (new `loss_can_land`, 1 control each), the Lean build of `RTDB.System.Multi.Succession`, and the shell gates `lifecycle-receipts`, `scoped-delivery` and `authz-deny-by-default` with their mutants.
  Regenerate `tools/crate-graph/persisted-names.json` for `ReceiptRecord.loss_plan`, `LossPlan`, `NamedRecord.succeeds_at` and `LifecycleOutcome::Lost.{writer_epoch,pool}`.
  No test runs a loss through the control process, restarts it inside a wait and repeats the key.
- refactor(fold)!: `fold-core/src/intake.rs` is deleted with its Verus functions and links, and the catalog digest takes the last folded batch as a `Coord`. The bytes under the digest do not change. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-fold-core`, `rtdb-value` and `rtdb-fold-persisted` (`fold_metadata_and_sigma_cat_are_restored_by_install`), Verus `fold`, link `--area fold`, shell `multi-replay`, and the census.
- verify(system): `OneDecision.one_decision_per_slot` says that the settled history decides a slot at one position at every later instant, and `lapsed_stays_refused` that a key whose bound was reached stays refused after a recovery. Not elaborated.
  Owes the Lean build of `RTDB.System`.
- verify(fold-persisted)!: a live row leaves only with the value that `decide` forms, and along a replay every row stays live or in a file. Nothing was compiled, proved or run.
  Owes Verus `root_cover` (new laws and three new controls), the tests of `rtdb-fold-persisted` (`live_index_tests` moved from `tests/`) and `rtdb-query` (now with the feature `test-support`), and the shell tests of `history`.
- proof(tx,read): what each guard of an admitted commit says (`RTDB.Transaction.GuardAnswers`), the link of the `unchanged` guard to production, and one delivery for each stored version of a feed page. `rtdb_typed::changes::within` decides the scan's window. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-typed` and `rtdb-database`, Verus `change_images` (new law `every_moved_slice_is_an_image`), `feed_delivery` (`within`, 1 new control) and `adapter_submit_judge` (`Observed::holds` is now `saw_nothing`), the Lean build of `RTDB.Transaction.GuardAnswers`, `RTDB.Read.FeedPage` and `RTDB`, links `--area unchanged_guard` (new, 3 controls) and `--area feed_delivery` (1 new control), the shell gate `sealed-changes` with 3 new mutants, and the census.
  By reading only: the seek of an `absent` guard holds every version the predicate can select, a witness's matcher passes only commits that leave its footprint as it was, and the generation history of a global rises.
  An indexed place set over a registry with valid time is resolved at the guard's basis. No guard judges that time moved it.
- fix(typed): a nearest join refuses a list that a byte ceiling cut short (`request_limit::is_whole_list`), and joins, the live minimum and instant series have their page laws (`RTDB.Read.JoinPages`, `WholeAggregate.a_live_minimum`). Nothing was compiled, elaborated, proved or run.
  Owes the Lean build of both modules, Verus `request_limit` (one new law, one new control), a regenerated `census.tsv`, the tests of `rtdb-typed` (new: `a_list_that_names_more_must_be_full`) and `rtdb-typed-memory` (the nearest join test reads under byte ceilings), and the shell gate that binds the check.
- verify(value): one exact integer/double comparison, verified `scalar_order::int_float` (spec `int_float_order` over `float_bits::scaled_of`, the value times 2^1074; Lean `Binary64.intFloat`, `intFloat_decode`, `intFloat_eq_iff`, `exact_above_2_53`). `OrderKey` (`compare_int_float` and `compare_u128_dyadic` deleted), the decimal/double scale-0 shortcut and typed series buckets (`Number::compare` through `OrderKey`, `decimal_key_parts` deleted) call it. Nothing was compiled or run.
  Owes Verus `scalar_order` (+10 functions, +3 controls), link `--area float_bits` (+7 theorems, +3 controls), lake build `RTDB.Query.Binary64`, the rtdb-value `scalar_order` tests and the rtdb-typed `series_buckets` tests.
- fix(typed): every unit and write label of an arm is judged before the arm is denied, those of its bindings included. A closed binding now wins over a full bound, a fit that fails and a taken unique tuple. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-typed`, `rtdb-tx` (new: `a_full_bound_denies_no_arm_before_its_bindings_are_judged`) and `rtdb-typed-memory` (new: `a_closed_binding_wins_over_a_full_bound_whatever_chooses_the_alternative`), the Lean build of `RTDB.Erase.FrameBound` and `RTDB` with a new census,
  and the shell gates `erased-units`, `unit-binding-retirement`, `unit-lineage-attach` and `recorded-request` (one new law, nine new mutants). No test reaches the exit of a scoped tuple.
- docs(cell): premise X-29 names the time of a declared loss outside its two waits, and the standalone keeper fleet bounds `quiet_ms` as the cell does. Nothing was elaborated, planned or measured.
  Owes the Lean build of `RTDB.System.Multi.Succession` (`a_declared_loss_answers_its_call`, `two_slow_register_operations_do_not_fit`) and the Terraform validation of `rtdb-cell/keeper-fleet`.
  Open: the owner has not accepted X-29. No measurement of a whole DeclareLoss call exists.
- fix(cell): the form of a loss retry key is part of the contract, with its own refusal `rtdb.multi/loss-retry-key`. Nothing was compiled or run.
  Owes the tests of `rtdb-cell` (`a_loss_key_refuses_another_statement_and_another_form`) and the shell gate `lifecycle-receipts` with its new mutant.
- feat(erasure)!: a reaction wake holds an erase only where its place is that of an erased row, compared by keyed digest, and the late alert names its enrollment (`ImagesHeld::Wake`). The erase ledger's pages carry the place digests, so an entry written before this change is refused. Nothing was compiled, elaborated, proved or run.
  Owes the builds of `rtdb-keys`, `rtdb-log`, `rtdb-catalog`, `rtdb-erase-ledger`, `rtdb-tx`, `rtdb-row-deadlines`, `rtdb-cell-due`, `rtdb-writer`, `rtdb-erasure`, `rtdb-cell`, `cargo test --locked -p rtdb-tx an_erase_owes_the_place_digest` (new), `-p rtdb-row-deadlines ended_copies` (changed: `a_wake_at_or_before_the_erase_holds_the_review_until_no_kept_root_has_it`), `-p rtdb-erase-ledger` (changed: the entry tests), `-p rtdb-cell row_deadline`, and the shell gate `deadline-copies` with its two new mutants.
  No law states that the recorded places are complete: they are read off the record's erase effects. No test reviews a member whose resolution names the places. Each review names one enrollment, the first it finds. A wake on another table's place that spells the same bytes does not hold.
- fix(log)!: pin Logkeeper 0f06f7fc, and `LogCalls.Made.recovered` names a packet that a keeper had synced and serves after a restart. Nothing was compiled, elaborated or run, and both locks were edited by hand. It owes what the bullet of the pin f3afdae3 lists, at this revision, and the Lean build of `RTDB.System`.
  A passing test does not show that a deployed keeper refuses a disk that was put back, or waits for the hint bucket.
- verify(query): `vectorized_agg::merge_from` joins partial MIN/MAX answers (BIGINT, DOUBLE, TEXT) through verified `extremum::replaces`; the DOUBLE row tie is the order (value, then earlier row) through `scalar_order::then`, so `WholeAggregate.extremum_append` over (value, row) pairs states it. Nothing was compiled or run.
  Owes the rtdb-query-operators vectorized aggregate and parallel merge tests.
- refactor(format)!: the export and import of the live trie, its codec and its order check are deleted, which only tests called, and a table that an append fails on is dropped by type. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-format` and `rtdb-fold-persisted`, the Verus area `trie_leaf_merge` and `live_install`, the Lean build of `RTDB.Repr.Layout` with a new census, the link run without `trie_leaf_load`, and `tools/crate-graph/persisted.py --write` for five retired error codes.
  Open: the messages `HashTrie`, `HashTrieNode`, `Branch` and `Leaf` stay in `trie.proto` with no user. The descriptor of `TxBatch` closes over that file and is pinned, so their removal needs a generation run.
- proof(system): `RTDB.System.KeptOutcome` and `RTDB.System.CommittedRead` join the pieces of two promises over a whole execution: a decided key keeps its one position and its outcome, and a page at a cut shows the committed rows of that cut minus the erased ones. Nothing was elaborated.
  Owes the elaboration of `RTDB` with both modules, and the absence of `sorryAx` in their printed axioms.
  Open in the first: `tells` for an erased receipt, and the promised time as the true time (X-7). Open in the second: that a restore drops the undone rows, are read in the source.
- verify(read,compose): B1 link gaps 1 and 7, RTDB's halves. `KeyLog.served_client_log`: a page that fits the Verus laws (`PageLaws.Seen`, `served_by`) serves the client's log of each key over a journal of its entries (`key_log_of_writes`), which is Bijection's `ServedRows` `Served` premise. `Compose.Realization`: `Realizes` (deployed starts are model starts, each deployed step is a model step between views, stutters are `idle`), `realizedRun` (the `Run` Bijection's `RTDBSubstrate.run` takes), `deployed_invariant`, `Realizes.through`. Nothing was elaborated.
  Owes `lake build RTDB.Read.KeyLog RTDB.System.Compose.Realization RTDB.System.Compose`. Risks: `rw [same]` on a lambda in `served_client_log`; the `▸` direction in `stutter`; defeq of `(machine backend).next` with `Next` in `realizedRun.next` and `deployed_invariant`. Open: `Realizes.step` for each production step (gap 1 proper), and Bijection's `GrantPage.reads` (that the grant point is the row of a served page).
- verify(reclaim, writer): a pin or a cursor taken after the newest root was written is safe from the ranking, which cannot see it. `history::admits_hold` decides its admission. The Lean model of the deleted block engine (`CheckpointMetadataRetention`) is replaced by `RTDB.Reclaim.HoldAdmission`. Nothing was compiled, elaborated, proved or run.
  Owes Verus `reclaim_kernel` (new `admits_hold`, 2 controls) and `reclaim_kernel_step` (new law `the_anchor_serves_a_hold_it_never_saw`, 1 control), the Lean build of `RTDB.Reclaim` with the five cases of `lean-HoldAdmission.json`, the shells `pin-floor`, `floor-raise` and `writer-base-homes` with their mutants, and the tests of `rtdb-reclaim` and `rtdb-writer`.
- fix(reclaim, erasure, maintenance): a walk over successors is whole or gapped, and a gapped walk authorises no deletion, closing or completion. Nothing was compiled, elaborated, proved or run.
  Owes the tests of `rtdb-blob` (`walked`), `rtdb-reclaim` (`a_root_that_names_a_replacement_directly_keeps_it_after_its_original_went`), `rtdb-erasure` (`a_retired_object_lost_without_a_removal_keeps_its_record_open`, `a_replacement_goes_before_its_original_and_holds_it_while_it_waits`, and every test that removes a retired object without its admission), `rtdb-maintenance` (`jobs::domain`) and `rtdb-writer` (`reclaim`), the Lean build of `RTDB.Reclaim.SharedReach` (`Reached.past_gap`, `Unreached.of_gap`), and the shells `reverse-birth`, `shared-reach`, `reclaim-wiring`, `reclaim-kernel-step` and `page-successors` with their mutants.
  No test drives a cold offload that names a replacement while a fork's birth names the collected original.
- fix(database)!: a statement as of a time takes a head that settles the time, or the writer's confirmed head (`DatabaseHandle::statement_head`). Nothing was compiled, proved or run.
  Owes Verus `system_time` (one new function, one law, one control), the tests of `rtdb-tx`, `rtdb-database`, `rtdb-session` and `rtdb-host` (new: `a_read_as_of_a_time_is_never_served_short`), and the shell gate `view-cache` with its mutants.
- fix(pool-feed): a head whose birth cannot be read is refused in a feed and in a head read. It was told as a head without a birth, so a fork reached its reader as a database that was never forked.
  Owes the build and tests of `rtdb-pool-feed` (new: `an_unreadable_birth_is_refused_only_for_selected_advances`), `rtdb-cell`, `rtdb-host` and `rtdb-adapter-server`.
  No test writes a damaged birth into a head and reads the feed.
- fix(adapter): `ServingScope` answers `Unauthorized` only after a refusal. A register that could not be read refused the caller for good, although nothing had judged its capability.
  Owes the build and tests of `rtdb-adapter-server` (new: `only_a_refusal_says_that_a_pool_does_not_admit_the_caller`). No test fails the register read of a served call.
- fix(cell): the receipt of a discarded fork records the fence as its type. It recorded raw bytes for an unborn child and JSON for a born one, and the reply took bytes that did not parse for the proof of an unborn child.
  Owes the build and tests of `rtdb-cell-records`, `rtdb-cell`, `rtdb-host` and `rtdb-adapter-server`. Receipts written before this change do not decode.
- fix(log): `lost_end` refuses a database whose register holds no head. It answered `None`, "not lost", and the disposal of a declared-loss successor then went on without releasing the roots of the database it succeeds.
  Owes the build and tests of `rtdb-log`, `rtdb-erasure`, `rtdb-host` and `rtdb-writer` (extended: the loss chain test asks for a database without a head), and the gate `lost-roots` with its two new mutants.
- feat(erasure): a census group that spells an erased row's place holds the erase as a counter does, and a key or place that a live row has holds none (`passes/erasure/census_names.rs`). Nothing was compiled, elaborated, proved or run.
  Owes the builds of `rtdb-fold-persisted`, `rtdb-erasure`, `rtdb-writer`, `cargo test --locked -p rtdb-erasure census_names` (three new, one moved from `images`), `-p rtdb-writer` (new: `a_census_group_that_spells_an_erased_place_holds_the_erase_until_a_live_row_is_there`), and the shell gate `deadline-copies` with its two new mutants.
  No law covers either rule. No test reviews a rewritten counter against stored roots, since a typed erase names versions and no whole row. A group of several places on an unplaced table holds every erase at one of them until the operator splits it. A family whose name is only the first part of an erased place does not hold.
- fix(writer): a key that is still being decided is answered as one whose write may have been applied, and so is a status whose lookup stopped or whose projection failed. Nothing was compiled or run.
  Owes the tests of `rtdb-writer` (`every_status_reports_a_key_still_being_decided_as_pending` asserts the effect) and shells `window-pending` and `multi-replay` with four new mutants.
  No test stops a status lookup for want of memory.
- refactor(writer)!: a receipt takes the word of the seat's mode that a writer serves now (`seat/mode.rs` `ServesNow`), not the lasting token `Serving`. `WriterMode` and `RecoveryCause` moved there. `of_owner` and `opened_receipt` read `ServesNow::owner` for the token's database. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-writer`, Verus `receipt_evidence` (two functions, the law `a_recovering_writer_gives_no_ground`, two new controls), shell `multi-replay` and the census.
- docs(evidence): permanent evidence says what happened and not what is stored now. A birth and a boundary root publish rows without `KeptRows`; `RebuildAccount` counts the rows of their source's files (see below).
- fix(reclaim-ledger): the last commit time of an evidence pack is refused when its newest frame is of an unknown kind. The frame was skipped, so an earlier time could end the retention of the pack too soon.
  Owes the build and tests of `rtdb-reclaim-ledger` (new: `a_frame_of_an_unknown_kind_hides_the_last_time_of_its_pack`) and the gate `restorable-floor`.
  No test runs a collection pass over a pack that holds such a frame.
- proof(system): `RTDB.System.StandingImage` states the two duties that Logkeeper's closing theorem leaves to RTDB: the image behind each deleted key stands, and a child begins over its parent's records. The laws that end in `CheckpointCovers` now say that it promises no stored image. Nothing was elaborated.
  Owes the elaboration of `RTDB`, with no `sorryAx` in the printed axioms of the module.
  Open: that every data file landed before its root (`Presents.names`) and that `Heads::birth` writes exactly the image of `ColdImage::cut` are read in the source. The order between `Backed.images` and the deletions is not stated as an induction. At a Logkeeper pin with `AcknowledgedRecord`, its case `Stored.image` should be joined to this theorem.
- verify(read,format): a Lean page builder over `FileReach.File` (`Read.PageBuilder`): a page's ranges are `Repr.Summary.summarize` of its rows' headers, so every row lies in them (`page_covers`, erases widened to all time for 64-bit rows) and the page is `Described` (`page_described`); the writer over runs keeps exactly its events in described files (`build_keeps`, `build_described`, Bijection's `Builds`); a checkpoint catalog (`RecoveredImage.Material`) that lists its pages holds the prefix's events, described (`listed_keeps`, `listed_described`). `summary_step.rs` `join_time` and `join_iid` now ensure their exact ends (`maximum_bound` = Lean `upperBound`, link `page_summary`). Nothing was elaborated or verified.
  Owes `lake build RTDB.Read.PageBuilder RTDB.Repr.Summary`, link `page_summary` (new `link_maximum_bound`, control `keeps_earlier_upper_bound`), Verus `page_summary` (new control `join_time_keeps_left_upper`). Risks: omega over `Int.toNat` and the `Span.all` atoms in `page_covers`; `simp at` leaving the normalized header's fields; `partial_history_bounds`' result shape (copied from Bijection's unchecked `SpineStore.page_described`). Open: `metadata.rs` `summarize`'s `reduce` as `summarizeDerived` and a record opening to its digest's page are read.
- fix(cell,cell-records,adapter-server)!: a suspension keeps the exact seal of its fence, and a drop with a stale writer epoch is refused `WriterEpochStale`. Nothing was compiled, elaborated, proved or run.
  Owes `cargo test --locked -p rtdb-cell-records -p rtdb-cell -p rtdb-writer -p rtdb-adapter-server` and `-p rtdb-host --test cell`, the shell gates `suspension` (8 changed rules, 2 new mutants) and `standing`.
  Regenerate `tools/crate-graph/persisted-names.json` for `Service::Suspended.fence_sealed` and `LifecycleOutcome::Suspended.sealed`.
  No test suspends a database whose seal is held only by the archive, or one whose fence has no exact seal. The seal is not in the Lean model of `Standing`.
- verify(typed): two indexed values compare as their index keys sort (`index_key::compare_scalars`, READ-KEY-7), and `compare_values` uses it. Nothing was compiled, proved or run.
  Owes Verus `ordered_selection` (two new functions, one law, two controls, `lex_native` mounted), a regenerated `census.tsv`, the tests of `rtdb-value` and `rtdb-typed`, and the shell gate `ordered-tuple-key` with its new mutants.
- verify(format): what a page's column summary says of one kind is the verified `kind_summary::kind_held` (metadata.rs `unrecorded_kind` folded into it). Nothing was compiled, proved or run.
  Owes Verus `kind_summary` (6 laws, 4 controls), Lean `RTDB.Read.FileReach` (`kindHeld_covers`, `holdsOnly_sound`, `incomplete_summary_misses`) and `cargo test -p rtdb-format kind_summary metadata` plus `-p rtdb-query-scan page_metadata`.
- fix(log): a pool keeps its hold on a database whose register shows no head. `keeps_segments_in_this_pool` answered "none", which let the pool release the hold that protects the segments on its keepers.
  Owes the build and tests of `rtdb-log`, `rtdb-cell` and `rtdb-host`. No test holds a database without a head.
- fix(adapter): a recorded name that does not parse refuses a lifecycle act, where policy judged the database under its id. Owes the build of `rtdb-adapter-server`.
- fix(writer): a published object's claim that ends before the send costs no recovery. Nothing was compiled or run.
  Owes the tests of `rtdb-writer` (`witnessed_lower_subtracts_seat_max_ahead_us_before_admit_before_refusal`) and the shell `native-decisions` with its mutants. No test lets a claim end between the last question about it and the append.
- verify(compose): `Monotone` and `Stamps` from the writer's stamping (`Compose.StampedHistory`): a history whose batches `History.Time.assign` stamped over the previous batch's time (`Stamped`) and whose slots hold their positions (`Positioned`, `RTDBSubstrate.frameAtPosition`) has batch frames strictly increasing in time and position (`monotone`, `served_monotone`); `eventsOf` decodes a frame's table events at its time and position (`stamps`). Control `a_repeated_time_is_not_stamped`. Nothing was elaborated.
  Owes `lake build RTDB.System.Compose.StampedHistory`. Risks: defeq unfolding of `Stamped`/`batchFrames` on `none :: rest`; `split at made` over the three-arm match in `stamps`; the `| _ =>` alternative of `cases`. Open: Bijection's `SpineStore.Monotone` is stated over every frame with `<=` on time; it holds over the frames that carry events (`batchFrames`), which is what `filesOf_ordered` uses; that the writer passes its last batch's time as `previous` is read.
- docs(verification): the table of errors that become answers, with the shell rule `error-as-answer` and its three mutants.
  Owes the gate and its self-tests, unrun. The verdicts rest on reading, and no tool keeps the table complete.
- fix(writer, erase): no new root covers an erase whose masking mark was not raised, so a fork waits for that mark too (`ToldThrough`), and a refusal about a key whose write may stand says so. Nothing was compiled, elaborated, proved or run.
  Owes Verus `erase_mark` (`told_through`, control `a_root_passes_an_unmarked_erase_below_it`; the area now mounts `value/src/coord`), `lake build RTDB.System.Compose.EraseMark` (`root_is_told`, `unmarked_root`), the shell gates `shard-flush-erasure` and `multi-replay` with their mutants, the census,
  and the tests of `rtdb-erase-ledger` (new: `a_root_waits_for_the_mark_of_every_erase_that_its_state_folded`) and `rtdb-writer` (new: `a_head_root_and_a_fork_wait_for_the_mark_of_the_erase_below_them`; extended: `a_status_reports_an_erase_only_once_its_mark_is_raised`).
  That a state holds the notice of the newest erase it folded, and that its position is applied, are read at the call sites. No test drives the parked root, the parked restore or the boundary root over an unmarked erase.
- verify(lang)!: SQL integer `/` and `%` decide through verified `rtdb_value::division::{quotient, remainder}` (truncation toward zero; `%` keeps the dividend's sign, a hard cutover from the floored remainder; zero divisor refused; only `MIN / -1` overflows). Lean `RTDB.Query.Arithmetic` (`truncates`, `quotient_truncates`, `truncates_unique`, `quotient_within`, controls), spec `sql.allium` states the rule, `math_catalogue` MOD expectations follow it. Nothing was compiled or run.
  Owes Verus `division` (5 functions, 3 controls), link `--area division` (1 theorem, 1 control), lake build `RTDB.Query.Arithmetic`/`All`, rtdb-value division tests, rtdb-lang and rtdb-sql `math_catalogue` tests.
- fix(typed): the pass that reads an arm's bindings before a denial refuses a unit that must exist when another unit is live at its point, and parks on an undecided erase. Follows 843dc6de5e. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-typed` and `rtdb-tx` (`a_full_bound_denies_no_arm_before_its_bindings_are_judged`, with three new histories), the Lean build of `RTDB.Erase.FrameBound` and `RTDB` with a new census, and the shell gate `recorded-request` (one changed law, two new mutants, one rewritten).
- verify(index,typed): the rings of a distance read miss no leaf (`index::spatial::leaf_range`). Nothing was compiled, proved or run.
  Owes Verus `leaf_cover` (new area, two controls), Lean `RTDB.Read.JoinPages` (two theorems and a control), a regenerated `census.tsv`, the tests of `rtdb-index` and `rtdb-typed`, and the shell gate `distance-rings` with its mutants.
- refactor(log): the epoch that a seal records is one decision, `ownership::sealed_epoch`, and the Lean history takes its epochs from the heads (`RTDB.Log.RecordedEpochs`). Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-log`, Verus `seat_ownership` (new control `foreign_roll_opens_a_tenure`), link area `seat_ownership` (new `link_sealed_epoch`, `link_unsealed` and two controls), Lean `RTDB.Log.RecordedEpochs`, `RTDB.Log.Logkeeper` and `RTDB.System.WriterReplacement`, and the shell gates `founder-authority`, `seal-evidence` and `restorable-floor` with their mutants.
  Not shown by a passing build: that the store returns an object that it held and that it decodes to what the swap wrote (`WriterReplacement.Shown`).
- fix(compaction): the writer decides the erase-marker reason from the inputs' own `may_hold_erase` and the planned ledgers, a page patch that changes the number of rows is refused before it is published, and an unusable worker's reply is a refusal of its rewrite (`rtdb.jobs/unusable-reply`). Nothing was compiled, proved or run.
  Owes the builds and tests of `rtdb-catalog` (new: `an_erase_that_one_input_records_covers_the_rows_of_every_input`), `rtdb-fold-persisted` (changed: `a_reason_stays_open_only_where_the_head_or_the_ledgers_give_it`), `rtdb-maintenance` (new: `a_page_patched_by_either_slot_and_patched_again_keeps_its_rows`, `a_reply_that_cannot_be_used_is_a_refusal_of_every_file_of_its_rewrite`; changed: the dispatch test) and `rtdb-writer`, the persisted-name and error-code censuses, and every golden digest over a merge output's descriptor, which now holds `may_hold_erase`.
  By reading: only an entry of a ledger of the lineage patches a page. No test drives `rewrite_inherited_files` past a refused job.
- feat(host): a node exports `logkeeper_writer_key_rival_batches_total`, and `RtdbWriterKeyStolen` fires on any increase. Nothing was compiled or run.
  Owes the build and tests of `rtdb-host`, first `a_node_exports_the_rival_batches_of_its_writer_key`, and a load of `monitoring/rtdb-alerts.yml` in Prometheus.
- feat(cell)!: a loss successor owns every row deadline live at its inherited cut, armed under events of its own, and every other fork is a branch, which inherits no deadline and no reaction. A birth records its purpose and the version that ends inherited armings in the slot root (`KeyNamespace::Birth`), so child slot roots written before this change are refused on a replayed birth. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-history` (new: `a_floor_drops_the_armings_written_at_or_below_it`), `rtdb-row-deadlines` (new: `a_continuing_child_owns_every_deadline_live_at_the_cut_and_no_other`, `a_continuing_child_of_a_parent_that_holds_no_slot_root_takes_its_armings`, `an_arming_a_branch_did_not_inherit_stays_ended_across_its_restore_and_its_loss`, `an_arming_an_ancestor_mask_ended_stays_ended_in_a_continuing_child`), `rtdb-log` (`decided_row_deadline_roots_keeps_lapsed_lost_dropped_released_and_pending_a_retry`), `rtdb-writer` and `rtdb-cell`, the shell gates `birth-deadlines`, `fork-reaction-version`, `registered-retained-roots` and `tenure-fences`, `tools/crate-graph/persisted.py --write` for one new hash domain, and Verus `image_end` (its law named a field that did not exist).
  Open: no test births a successor through `Seats::birth` over a lost log and fires its deadline. An append reserved at or below the loss cut is still read from the lost segment, and a successor waits where that read fails.
- verify(system): `RTDB.System.KeptImage` derives `StandingImage.Presents.runs` from what each deletion carries. Lean was not run on it.
  Owes the Lean build of `RTDB.System` and the inventory and census checks. The match to the code is by reading.
- verify(query): the two steps by which a key hash takes in its members are `keys::member_hash`, and `RTDB.Query.KeyHash` covers sets, maps, dates and times.
  Owes the build and tests of `rtdb-query-operators`, Verus `member_hash` with its two controls, and Lean `RTDB.Query.KeyHash`. Nothing was run.
- verify(cow-tree): the copy-on-write writer's cut is carved into `split_step.rs`: `page_width` (was `split_width`, now `/` and `%` without `div_ceil`) ensures spec `split_width`, linked to Lean `Repr.CowSplit.splitWidth` (link area `cow_split`), which `splitWidth_eq` writes as Bijection's `Theory.CowLayout.splitWidth`; `cut_pages` ensures page `i` holds the items from `i * width` to the next page's start, none empty, covering the run, and `Writer::leaves`/`branches` write its pages in order; Lean `cut_places`: item `k` lands on page `k / width`. Nothing was compiled, elaborated or verified.
  Owes `cargo test --locked -p rtdb-cow-tree`, Verus `cow_split` (controls `width_without_the_page_floor`, `last_page_dropped`), link `cow_split` (controls `an_exact_run_takes_an_extra_page`, `an_empty_run_takes_no_page`), `lake build RTDB.Repr.CowSplit`. Risks: the nonlinear hints in `ceil_div` and `cut_pages` (`page_end` of middle pages, coverage), the generated shape of `rounded_up` for `rfl`, `Nat.div_eq_of_lt_le`'s `succ` form in `ceilDiv_eq`.
- fix(erasure): a census counter holds an erase by unit that emptied its row, and every review reads the entries of the whole chain (`images.rs` `naming_entries`). Before, a counter matched whole-row erases only, and a fork below another fork missed the rows that only the middle one's resolution names, for wakes and groups too. Nothing was compiled or run.
  Owes the tests of `rtdb-erasure` (`census_names`, one new, three changed), of `rtdb-writer` (new: `a_counter_on_a_row_that_an_erase_by_unit_emptied_holds_the_erase_until_a_live_row_has_the_key`), and the shell gate `deadline-copies` with three new mutants.
  No test reviews a fork, or a fork below a fork, whose resolution supplies the rows. No law covers the completeness of `naming_entries`. A deleted counted row that keeps a version outside the erase holds until the operator drops the counter.
- verify(log,compose): closure row 5, first half. `Compose.TrimRelease`: a floor released through a `TrimCut` whose checkpoint Logkeeper verified is covered (`released_covered`, `CheckpointCovers.of_verified` at `limit`), a trim-basis release is `KeeperRun.Execution.next`'s floor arm (`released_step`), and every keeper state of an execution is reachable (`execution_reachable`). `TrimCut::limit` ensures spec `trim_limit`, linked to `TrimRelease.limit` (link area `trim_release`). Nothing was elaborated or verified.
  Owes `lake build RTDB.System.Compose.TrimRelease`, link `trim_release` (control `a_trim_past_the_checkpoint`), Verus `segment_collection` (mounts `trim_cut.rs`; `limit`'s ensures now goes through `trim_limit`). Risks: the emitter over `trim_cut.rs` (closed spec `named`, foreign `Checkpoint` type); the `[DecidableEq K]` instance for `CheckpointCovers.of_verified`. Open: `confirm_trim`'s `name_checkpoint` as `Checkpoint.Verified` (Logkeeper `cp.Verified`), and the codec round trip of row 5.
- verify(identity): which process may write is `identity::pool_role`: what a certificate states, which role a process runs under, and who gets the right to write (X-23, account row Q29).
  Owes the build and tests of `rtdb-identity`, `rtdb-cell-records`, `rtdb-cell-membership` and `rtdb-host`, Verus `pool_role` with its five controls, and the shell gate `certificate-role` with its seven mutants. Nothing was run.
- fix(typed)!: groups and distinct counts of native typed reads keep the two zeros apart, and SQL keeps its own groups (`OrderKey::same_sql_group`). The predicate of a joined read stays IEEE 754. Nothing was compiled, proved or run.
  Owes the build of `RTDB.Read.WholeAggregate`, `RTDB.Query.{Relational,Operators,KeyHash}` and link area `three_valued`, Verus `scalar_order`, `extremum` and `three_valued`, and the tests of `rtdb-value`, `rtdb-lang`, `rtdb-query-operators`, `rtdb-typed` and `rtdb-database`.
- proof(compaction): one law over all six questions of a merge, Verus `compaction_step::merge_order::every_row_is_written_or_left_for_a_true_reason`, linked to Lean `Repr.Account.nothing_lost` by `a_rewrite_loses_nothing`. Nothing was proved, elaborated or run.
  Owes Verus `compaction_step` (7 new functions, 2 new controls), the Lean build of `RTDB.Repr.Account` and `RTDB` with a new census, and link `--area compaction_step` (`link_in_merge_order`, `link_kept_count`, 2 new controls).
  By reading: that `merge.rs` takes its rows in merge order, asks them as the walk does and writes each kept row, in every output file.
- fix(writer, cell): a move that fails before its fence keeps the writer and the seat (`seat/occupancy.rs` `move_keeps_writer`). Nothing was compiled, proved, elaborated or run.
  Owes the tests of `rtdb-writer` (new: `a_move_that_fails_before_its_fence_keeps_the_writer`) and `rtdb-cell`, Verus `retained_watch_ack` (2 new controls), link `seat_machine` (2 new controls), the Lean build of `RTDB.System.SuccessorCut`, and the shell gate `membership` with its mutants.
- fix(fold-persisted,writer)!: the reservation book drops receipts that no redemption can ask for and refuses a grant that a root could not carry, `write_root` reads every root back before it stores a page, and the area `reservation_grants` states that an image and its log agree on every grant. Nothing was compiled, proved or run.
  Owes the area `reservation_grants` with its controls, the shell rules and mutants of `reservation-order`, and the tests of `rtdb-fold-persisted`, `rtdb-writer`, `rtdb-tx` and `rtdb-maintenance`, first `a_book_takes_no_more_than_a_root_carries`, `a_grant_drops_the_receipts_that_no_redemption_can_ask_for` and `a_root_that_no_reader_opens_is_not_stored`.
  Open: a book that is full of live receipts empties only when the history floor rises.
- proof(system): control writes, evidence and a private restore have an author in `LogCalls.Made`, and the version of the stored head follows the model's (`Performed.counted`, `timeline_of_calls`). `RTDB.System.PrivateRestore` is new. Nothing was elaborated or run.
  Owes the Lean build of `RTDB.System.PrivateRestore` and `RTDB.System.LogCalls` with their `#print axioms` (risks: `cases` over `Landed` with `rename_i after`, and the `rfl` alternatives of `version_of_moved`), and the link area `seat_ownership` with `link_cancels` and its control `nonempty_restore_cancelled`.
  Not shown: the order of public reads between a private restore's claim and its publication, and that the restore's handle touches only its own segments.
- feat(cell)!: a fork request names its purpose, `CONTINUE` or `BRANCH`, and one that names none is refused. `ForkRequest.purpose` is field 19, a continuing child takes no filter, a replay under another purpose is refused, and the embedded store takes `ForkShare`. Nothing was compiled, elaborated, proved or run.
  Owes the builds of every crate that names `PreparedFork`, `ForkRequest` or `MemoryDatabase::fork`, the tests of `rtdb-typed-memory` (new: `a_continuing_fork_owns_the_deadlines_live_at_the_cut_and_a_branch_owns_none`), `rtdb-adapter-server` (`fork_decodes_a_sealed_parent_cut_and_refuses_another_position_or_unbounded_filter`), `rtdb-cell` `lifecycle_cutover` and `rtdb-host` (`a_suspended_parent_replays_a_prepared_fork_and_refuses_a_fresh_fork`), the shell gate `birth-deadlines` with its new mutants, and `tools/crate-graph/persisted.py --write` for the field, the enum and one hash domain.
  RTDB does not check that the caller of a continuing fork stopped the parent. Bijection must send the purpose at its next pin.
- fix(receipts): a key is decided and looked up only at the anchor of its first use, and a request at another anchor is refused `RetryAnotherPlace`.
  Nothing was compiled, tested, proved or generated.
  Owes `cargo test --locked -p rtdb-value -p rtdb-wire -p rtdb-session -p rtdb-host -p rtdb-native-api -p rtdb-adapter-api -p rtdb-adapter-server -p rtdb-pgwire` (new: `a_node_without_bindings_keeps_every_receipt_at_home`, `a_key_bound_at_one_anchor_is_refused_at_every_other`), the shell test `test_native_key_birth_selection_mutants`, the generation of the wire types, and the regeneration of `tools/crate-graph/persisted-names.json` for `retry_another_place = 163` and `ERROR_KIND_CONFLICT_RETRY_ANOTHER_PLACE = 195`.
- proof(writer): `RTDB.Writer.WidenedTurn` states that every commit that changes a turn's original footprint changes its widened one, so a commit that would yield still yields. Nothing was elaborated, compiled or run.
  Owes the elaboration of `RTDB.Writer.WidenedTurn`, the tests of `rtdb-typed` (new: `a_commit_that_changes_a_footprint_of_any_shape_changes_it_widened`) and of `rtdb-writer` (new: `a_conflict_from_before_an_inherited_erase_redeems_for_a_turn_that_names_no_key`), and the shell gate `reservation-order` with two new mutants.
  The model of `Footprint::changed` and `DerivedMatcher::commit` is read from the source and not linked. A census interval combined with another dependency answers every commit and its widened form does not. No code builds one, and nothing refuses one.
- fix(log,writer,cell): a later wake, restore or drop ends the restore that another caller left pending, by the fence of its segment, and finishes one whose record is committed. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-log` (new: `another_node_ends_a_restore_only_when_the_fence_shows_its_segment_empty`), `rtdb-writer` (new: `a_later_act_ends_or_finishes_the_restore_another_caller_left`) and `rtdb-cell` (new: `a_wake_a_restore_and_a_drop_settle_the_restore_another_caller_left`), and the gates `hold-private-rewind` and `suspension` with their mutants.
  Open: no test stops between the private park and the exposure, where the finisher reads its order from the stored receipt. If the finisher stops after the exposure, the stale timers of the restored row deadlines wait for the first caller's retry, as before.
- fix(erasure): `run_erasures` reports each owed erase near its deadline under its own reason (`PassState::Blocked` carries the code), and an erase that already raised its incident no longer silences the others of the same pass. Nothing was compiled or run.
  Owes the build and tests of `rtdb-erasure` (changed: `an_interruption_keeps_each_blocked_current_and_unread_position_once`) and `writer/tests/erasure_suite`, and the shell rules `page-successors`, `erase-retirement` and `owner-mask-fence` with their rejected replacements in `shell_tests/reclamation.py` and `read.py`.
  Open: no test runs a pass with one erase of lost pages and a second erase near its deadline.
- fix(maintenance), proof(read): an indexed table's aged runs go to the cold archive with their sections, and the bounds of a maintenance publication are one contracted step. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-fold-persisted` and `rtdb-maintenance` (changed: `an_aged_historical_run_is_offloaded_with_the_index_sections_it_carries`), Lean `RTDB.Read.MaintenanceStep`, Verus area `compaction_step` with 2 new controls, and its link `link_bounds_hold`.
  No test archives a run of an indexed table through a whole job and then reads the index.
- fix(recovery): a regional replacement drops a selector that already named its Cell, which the lost Cell had refused.
  Nothing was compiled, tested, proved or generated.
  Owes `cargo test --locked -p rtdb-domain -p rtdb-keys -p rtdb-fold-persisted -p rtdb-writer -p rtdb-cell` (new: `a_rebuilt_cell_admits_no_selector_that_the_lost_cell_refused`), Verus area `audience_renaming` with its three controls, Lean `RTDB.Cell.FixedAudience` (new: `moved_iff`, `replacement_admits`, `replacement_rights`) and the shell test `test_birth_audience_mutants`.
- feat(records): a reserved fork's disposition is replaced only by the completion of its own claim, so an attach publishes the binding it claimed.
  Nothing was compiled, tested, proved or generated.
  Owes `cargo test --locked -p rtdb-cell-records -p rtdb-cell` (new: `a_fork_binding_is_written_once`), Verus area `fork_step` with its three controls and the shell test `test_birth_audience_mutants`.
- refactor(cell): each call that declares a loss is decided by `succession::loss_call`, in the control process and on the node. Nothing was compiled, proved, elaborated or run.
  Owes the tests of `rtdb-cell` (new: `a_loss_call_acts_only_with_its_recorded_plan`), Verus and link `seat_ownership` (new `loss_call`: 2 Verus controls, 1 link control), the Lean build of `RTDB.System.Multi.Succession`, and the shell gates `lifecycle-receipts` and `scoped-delivery` with their mutants.
- verify(typed): a filter keeps a row exactly where its three-valued meaning is true (`filter/meaning.rs`, account row Q11). Nothing was compiled, proved or run.
  Owes Verus `filter_meaning` (new area, 8 functions, 3 controls), a regenerated `census.tsv`, the tests of `rtdb-typed`, and the shell gate `row-filter` with its mutants.
  Risks: the mutual recursion of `decided`, `each` and `one` under the trait `Cell`, and the generic `shown::<V, R>` in loop invariants.
- proof(system): `RTDB.System.Compose.RecordedJournal` is the deployment whose requests carry the epoch that the head records, with a roll that keeps it. It stands beside `LogkeeperJournal`, whose run theorems are now proved of log traces (`LogkeeperJournal.Trace`) and keep their statements. Nothing was elaborated or run.
  Owes the Lean build of `RTDB.System.Compose.LogkeeperJournal`, `KeeperRun` and `RecordedJournal` with their `#print axioms`, and of everything that imports the first two.
  Open: the old machine is still there. `Database.Session` drives both, and no run of the new one with a roll is exhibited.
- feat(typed)!: a Submit can carry a blinding value, a receipt depends on the arm its bound denied, and the embedded engine journals and installs a decision that keeps no arm (`DecidedSubmit`). `outcome.proto` gains `Submit.blinding`, `RecordedSubmission.blinding` and `RecordedSubmission.names_binding`, `SubmitRequest` gains field 37, and the embedded snapshot format is 3. Nothing was generated, compiled, elaborated, proved or run.
  Owes the generated schema ids of `TxBatch` and every closure over `outcome.proto`, `tools/crate-graph/persisted-names.json`, the build and tests of `rtdb-typed`, `rtdb-typed-memory` (`decided_submits`, `a_closed_binding_wins_over_a_taken_scoped_tuple`), `rtdb-tx` (`an_erase_redacts_the_receipt_of_an_arm_a_bound_denied`, `a_record_says_that_a_withheld_arm_names_a_binding`), `rtdb-adapter-api` and `rtdb-adapter-server`, the Lean build of `RTDB.Erase.FrameBound` and `RTDB` with a new census, and the shell gates `recorded-request`, `embedded-reservation`, `generation-floor`, `receipt-handoff`, `row-deadline-head` and `placed-only-descriptors-frozen`.
  Two tests of 843dc6de5e and d3c3a6224d expected an error for a full bound, which is a recorded refusal. They are corrected here.
- feat(reclaim,unit-store,erasure)!: a deletion takes evidence that names its database, its object and the place of its readings, and uses it up (`rtdb_reclaim::Unneeded`). Nothing was compiled, elaborated, proved or run.
  Owes Verus `reclaim_kernel_step` (new module `unneeded`, one law, 4 controls) and `page_reach` (`ReadSince`, 1 control), the shells `complete-listing`, `reclaim-wiring`, `reverse-birth`, `shared-reach` and `keyring-lease` with their mutants, the crate graph (`rtdb-unit-store` now uses `rtdb-reclaim`), and the tests of `rtdb-blob`, `rtdb-reclaim`, `rtdb-unit-store`, `rtdb-reclaim-ledger`, `rtdb-erasure` and `rtdb-writer` (`reclaim`).
  `a_patch_that_a_fork_beside_a_loss_takes_up_after_the_first_walk_stays` was written later and has not run.
- feat(writer): `fence_for_move` takes a `MoveBasis`. `Unread` settles no erase and reads no record, and every move now checks its fence's end against what the writer applied (`occupancy::fence_follows`). Nothing was compiled, proved or run.
  Owes the build of `rtdb-writer` and `rtdb-cell` with their tests (new: `a_move_without_a_tail_read_hands_over_every_acknowledged_write`, `a_fence_follows_only_the_history_that_its_writer_applied`), Verus `retained_watch_ack` (new `fence_follows`, 1 control), and the shell gates `membership`, `scoped-delivery` and `seat-roll` with their mutants.
  Open: no production caller uses `Unread` yet. It waits for a successor's proof through Logkeeper `Log::probe_keys` (`dbfd3dc2b`), which the pinned revision does not have. No test moves a writer that is recovering an append.
- test(writer): `a_refused_serving_token_spends_no_epoch`. Not compiled or run. Owes the tests of `rtdb-writer`.
- proof(lifecycle): the source rules say that `Manifest::swap` is the one write of a lineage register (`placed-ever`). `Lifecycle.lean` no longer says that a disposal sweeps objects after the id is spent: only the keys and the birth record wait for it. Nothing was elaborated or run.
  Owes the `placed-ever` shell gate with its two new mutants.
- feat(tx): replay refuses a merge whose recorded retry floor is above the one its state folded. `reclaims_below` is shared by the ordering check and replay. Nothing was compiled, elaborated, proved or run.
  Owes the builds of `rtdb-fold-persisted` and `rtdb-tx`, the existing test `a_receipt_is_reclaimed_only_below_the_time_the_writer_witnessed`, the extended test `a_continuing_child_owns_every_deadline_live_at_the_cut_and_no_other` in `rtdb-row-deadlines`, and the shell gate `fold-subfolds` with its new mutant. No test replays a log over a root with a lowered floor.
  A root whose floor is wrong and whose merge frame was trimmed is still not found: the catalog keeps no floor per table to compare with. A lapsed key would then be decided again if the keeper's next lower bound is also below its horizon.
- docs(transaction): the client chooses the anchor of a retry key, and the spec says which retries are safe. The Verus `Slot` of `decided_once` names the anchor. Nothing was compiled, proved or run.
  Owes the Verus area `decided_once` with its controls, the link run for it, and the Lean build of `RTDB.System.CommitStep` (comments only).
  A passing proof does not show once per key across anchors. That rests on the binding in Control (`host/src/key_births.rs`) and on `require_home` outside a cell, which no Lean theorem states.
  Owes the Verus area `decided_once` with its controls, the link run for it, and the Lean build of `RTDB.System.CommitStep` and `RTDB.System.OneDecision` (comments only).
  A passing proof does not show once per key across anchors. In a cell that rests on the binding in Control (`host/src/key_births.rs`), which no Lean theorem states.
- fix(log-lines): a log line tells a refusal by its code and a stopped task by its kind. Nothing was compiled or run.
  Owes the build and tests of `rtdb-effects` (`a_stopped_task_is_told_without_the_text_of_its_panic`), `rtdb-lineage` (`the_text_of_a_named_erase_shows_no_row_id_and_no_unit_digest`), `rtdb-blob`, `rtdb-read-tiers`, `rtdb-scratch`, `rtdb-cli`, `rtdb-ffi`, `rtdb-host`, `rtdb-pgwire`, `rtdb-session`, `rtdb-writer`, `rtdb-unit-store` and `rtdb-erasure`, and the shell `plaintext-egress` with its mutants.
  The shell reads names in the source: an error held under a name it does not list, or an enum whose text quotes a value, passes it.
- fix(log)!: pin Logkeeper 1cd64096, whose keeper copies, syncs and renames its last log before it replays it, and holds a file `reserve` for that copy. Nothing was compiled, elaborated or run, and both locks were edited by hand. It owes what the bullet of the pin f3afdae3 lists, at this revision, and the shell gates `logkeeper-restorable-floor`, `logkeeper-seat-roll` and `logkeeper-unborn-retirement` with their mutants.
  Logkeeper's simulated disk now drops dirty pages on half of its failed file syncs and draws once more from the seed, so pinned seeds and coverage floors in RTDB's simulations can shift. A changed seed result is not by itself a fault.
  Not shown by a passing test: that a deployed keeper has the memory and disk for the copy, 68 MiB or 136 MiB in the buffered mode of the fleet.
- fix(columnar,tx,fold-persisted)!: a write whose column types, joined with those of its table, fit no page is refused before its record is appended, an Arrow schema is written at most 60 levels deep, which is what its readers open, and `write_root` reads the schema and stats pages back. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-columnar`, `rtdb-format` (new: `the_deepest_schema_that_is_written_is_the_deepest_that_is_read`), `rtdb-fold-persisted`, `rtdb-tx` and `rtdb-writer` (new: `a_write_whose_types_no_page_can_hold_is_refused_and_the_table_still_flushes`), and the shell gate `capacity-refusal` with two new mutants.
  Open: no fixed bound on the number of columns of an undeclared table. A flush whose schema needs more memory than the node has is refused as exhausted; the author asks for the same memory first, but another node may have less. No test nests lists to the depth limit through a whole flush. The step is not in Verus.
- fix(cell-records,adapter-server)!: a lifecycle retry key without an issue time is refused `rtdb.multi/retry-key-time`, and an expired one answers `KeyExpired`. Nothing was compiled or run.
  Owes the tests of `rtdb-adapter-server` (`an_order_under_a_key_without_a_time_records_nothing` and the other hosted lifecycle tests, whose keys now carry a time) and of `rtdb-cell-records`, and the shell `lifecycle-receipts` with its three new mutants. Bijection sends such keys only once its own change is on its main; no pin takes this commit before.
- fix(writer,fold-persisted,catalog): a rebuild of a whole state accounts for every row that the files and the live index of its source record, and takes a row that is in both once. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-catalog` (new: module `rebuild_account`), `rtdb-fold-persisted` (changed: `a_rebuilt_root_is_refused_when_its_walk_dropped_one_live_row`) and `rtdb-writer` (new: `a_rebuild_takes_a_row_once_while_its_flush_is_not_absorbed`; changed: the filtered fork, boundary and import tests), Verus `compaction_step` (module `rebuild_account`, two laws, seven new controls), the gate `inherited-restore` with its mutants, and the census.
  A filtered fork reads the key column of each file it selects from once more. No measurement was made.
  No test damages a source file's record so that a real rebuild is refused.
- proof(read): the version an instant shows is the one of the greatest recorded time, then transaction, then ordinal. Laws 9 and 10 of `visible_slices` and the new link area `slice_winner`. No production file changed. Nothing was compiled, proved or run.
  Owes Verus `visible_slices` with the new controls `the_oldest_version_is_taken_first` and `a_version_is_placed_before_a_newer_one`, the Lean build of `RTDB.Core.Temporal.OrderedRead`, and link `--area slice_winner` with its 2 controls.
- fix(format): the page schema of one table needs at most 64 MiB, asked before the append with the other layout limits, so a node cannot admit columns that the node which flushes them cannot lay out. Nothing was compiled or run.
  Owes the build and tests of `rtdb-format` (new: `the_columns_of_a_table_fit_one_page_schema_or_are_refused_alike_on_every_node`) and the regeneration of `tools/crate-graph/persisted-names.json` for `rtdb.format/layout-size`.
  Open: a node configured with an execution budget of a few times 64 MiB or less can still fail to flush such a table. Nothing refuses that configuration.
- fix(fold-persisted, typed-memory)!: a restore in place keeps the copies under a legal hold. One function, `rtdb_value::id::survives_restore`, names the tables that no restore caps. Nothing was compiled, proved, elaborated or run.
  Owes the tests of `rtdb-value`, `rtdb-catalog`, `rtdb-fold-persisted`, `rtdb-typed-memory` and `rtdb-writer` (new: `a_restore_keeps_a_held_copy_until_its_release_and_brings_none_back`, durable and embedded), Verus `decided_once` (1 new control), the Lean build of `RTDB.Erase.HeldCopy` and `RTDB` with a new census, and the shell gate `fold-subfolds` with its 4 new mutants.
  Limit: a fork cut at or below the cap of such a restore starts with no copy, and the issuer of the hold keeps the only one.
- fix(maintenance, writer): a job that is no compaction and gets no usable reply waits an hour (`Refusals::waits`), and the alert and the throttle of a late removal name the refused files. Nothing was compiled or run.
  Owes the build and tests of `rtdb-maintenance` (new: `a_job_without_a_usable_reply_waits_as_a_refused_file_does`, `a_late_removal_names_the_refused_files_that_it_waits_for`) and `rtdb-writer`, the metric census, and a load of the alerts `RtdbJobUnusableReply` and `RtdbRewriteUnaccounted` in Prometheus.
  By reading: no test drives `DomainJobs::askable` through a dispatcher. A waiting job still takes a place in the plan that found it.
  Open: a file that no build can rewrite holds a removal without end. The way out is a recorded decision of the operator, which needs a stored form.
- fix(erase)!: a masking mark that was lost is refused by every reader, and only the writer that owns the head puts it back, at the newest erase it folded (`ProvedMark`). An erase commits only once the one before it was told. Nothing was compiled, elaborated, proved or run.
  Owes Verus `erase_mark` (nine more functions, five more controls), `lake build RTDB.System.Compose.EraseMark` (`honest_run`, `put_back`, `reopened_mark`, `half_put_back`), link `--area erase_mark` (`link_honest`, `link_enters`, two controls), the census,
  the shell gates `captured-erasure`, `custody-destroy`, `lazy-mask-per-unit`, `multi-replay`, `placed-erase-receipt`, `predicate-erasure` and `view-cache` with their mutants,
  and the tests of `rtdb-erase-ledger`, `rtdb-fold-persisted`, `rtdb-lineage` (new: `a_lost_mark_is_on_record_with_what_its_writer_made_of_it`), `rtdb-cell`, `rtdb-erasure`, `rtdb-tx` and `rtdb-writer` (new: `a_writer_puts_a_lost_masking_mark_back_and_stores_the_incident_first`).
  Read at the call sites only: `after` is the erase before, the head names every erase that was told and is not yet dropped, and an erase is the one write in flight.
  Open: a root that a binary before 3c604fa2 published, and the birth root of a regional import, took no `ToldThrough`, so `told_before` reads too much from them. No test drives a loss at an opening with a stopped writer's hold.
- feat(erasure,lineage)!: an import records the lost region of its fork family before the first birth, and no erase of that family is purged. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-lineage` (`every_member_of_an_imported_family_names_the_region_it_was_taken_from`, `a_replacement_inherits_a_family_founded_elsewhere_and_roots_it_here`), `rtdb-fold-persisted` (`an_imported_birth_joins_the_inherited_family_and_a_repeat_is_a_retry`), `rtdb-erasure` (`an_erase_of_an_imported_family_names_the_lost_region_and_never_reads_as_purged`), `rtdb-writer` (`import`, `erasure_suite`), `rtdb-cell` (`region_recovery`) and `rtdb-cell-records`, Lean `RTDB.Erase.ReplacedRegion`, Verus area `source_region` with 2 controls and its link `link_purges` with 1 control.
  An erase that waits for a lost region past its legal deadline raises no incident. The disposal of a replacement says nothing of the lost region.
- fix(panics): the binaries `rtdb` and `bootstrap` install one panic hook first in `main` (`rtdb_effects::panics`), and it always prints the stack. Nothing was compiled or run.
  Owes the build and tests of `rtdb-effects` (`a_panic_prints_no_text_that_was_formatted_from_a_value`), `rtdb-host`, `rtdb-cli` and `rtdb-identity-issuer`, the shells `plaintext-egress`, `seal-evidence` and `certified-read-index` with their mutants, and the Lean build of `RTDB.System.OneDecision` (comments only).
  No test starts a binary, panics in it and reads its stderr. What the C dependencies print when they abort was not read in their sources.
- docs(erase): the birth root of a regional import takes no `ToldThrough`. No code changed. Before regional import opens, the certificate has to state the source's masking mark, or the birth has to owe the newest erase of the image (`ReplacedRegionIsOutstanding`).
- proof(tx,fold-persisted): `staged_from` has a definition, and a frozen tail holds each row that a replaying node has live through the cut. No statement of production Rust changed. Nothing was compiled, proved or run.
  Owes Verus `root_cover` (new module `written`, fourteen laws, new controls `a_receipt_row_without_its_receipt`, `staged_rows_without_their_batch_time` and `a_tail_frozen_before_its_cut`) and `retained_watch_ack`, whose captured `judged.rs` changed.
  Stays a contract: that `db_writer::stage` writes the rows its record says. A test compares two stagings, and no proof reads the Arrow buffers.
- proof(compose): RTDB's half moves to the deployment with the recorded epochs. `RecordedRun.realizes`, `RecordedWitness.moves` (a run with a roll), `ReplacedWriter.register_of_recorded_moves`, `TrimRelease.released_moves` and `WriterReplacement.writer_replacement_by_records` are new. No earlier statement changed. Not elaborated.
  Owes `lake build RTDB` for those five modules and `check_inventory.py`.
  Open: `RecordedWitness` is a trace of the log. No run of the whole deployment with its sessions is exhibited. The old machine goes when Bijection's pin of RTDB has moved.
- fix(lineage,erasure)!: a disposal closes its database to children before it deletes the first object of the erase ledger. A fork whose attempt outlived its edge could be linked after the sweep read that nothing holds the parent. If the sweep had taken only an older entry by then, the fork showed that erase's rows; with the newest entry gone it could not be read. The fault is at least as old as `7799c8f693` (2026-12-05), and `d8215d46f0` has it. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-lineage` (new: `a_closed_database_takes_no_child_and_no_edge_and_one_with_a_child_is_never_closed`, `a_link_that_races_the_closing_is_counted_or_refused`, `a_register_closes_only_when_nothing_links_to_it_and_then_takes_no_child`) and `rtdb-erasure` (new: `a_fork_is_linked_before_the_sweep_and_keeps_the_ledger_or_after_it_and_is_refused`), the hosted test `a_late_fork_holds_its_parents_disposal_or_is_refused_at_every_pass`, Verus `lineage_membership` with two new controls, the Lean build of `RTDB.Erase.ClosedLineage`, the gates `placed-ever` (five new mutants) and `terminal-successor`, and the census.
- feat(index-witness,typed): a place census interval stands beside no other dependency, refused where a footprint is built and where it is decoded, and the step that decides what a widened footprint names is a function of its own with a Verus contract. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-index-witness` (new: `a_place_census_stands_beside_no_other_dependency`) and `rtdb-typed`, the new Verus area `widened_turn` with three controls, the Lean build of `RTDB.Writer.WidenedTurn` (comments only), the gate `reservation-order` with its new mutants, and the census.
  Runs owed by earlier commits of this lane that only a report named: the build and tests of `rtdb-maintenance`, and the gates `owner-family-admission` and `plaintext-egress` with their mutants.
  Not stated by a contract: that `Footprint::widened` turns each named table into a guard over all its rows and each named section into one over its whole range. A source rule and the test `a_commit_that_changes_a_footprint_of_any_shape_changes_it_widened` cover it.
- The source rule `captured-erasure` follows the read decision that `63ba6ebb4b` moved into `Reader::judge`, and says in a new law that a judged row is masked first. Owes that gate with its two changed mutants.
- verify(read): the keys of a seek leave through `RangeWalk` alone, and a history gathered in any order holds the newest version of every instant (`visible/gather.rs`, VISIBLE-SLICES-11 to 13). The two seek loops of `seek_projecting_with_zone_map` share the walk now, with the same reads and charges.
  Nothing was compiled, tested, proved or generated.
  Owes the build and tests of `rtdb-fold-persisted` (new: `a_walk_gives_out_every_key_once_and_in_order_whichever_source_holds_it`; also `persisted::visible` and `persisted::read_set`), Verus `visible_slices` with the new controls `a_settled_history_takes_no_newer_version`, `a_page_at_the_last_time_is_skipped`, `a_version_goes_before_newer_ones` and `the_settling_version_is_dropped`, Verus `primary_walk`, the binding check of the areas, a regenerated `census.tsv`, and the shells `primary-row-page`, `placed-typed-reads` and `version-time` with their mutants.
  Risks: the borrow of `allowance` in the closures of `walk.turn` and `walk.read_page`, `Send` of the walk across an await, the `with Ghost(view)` calls in `gather`, and the triggers of `descends` in `place`.
- fix(cell): a pool move and a declared loss end a restore that another caller left pending, and a loss whose caller stopped between the seal and the name record is finished by any later caller. Nothing was compiled or run.
  Owes the build and tests of `rtdb-cell` (new: `a_move_and_a_declared_loss_settle_the_restore_another_caller_left`, `a_loss_whose_caller_stopped_after_the_seal_is_finished_by_any_later_caller`, `a_new_loss_key_for_a_sealed_loss_plans_the_sealed_successor`), of `rtdb-writer` and `rtdb-cli`, the shell gates `hold-private-rewind`, `scoped-delivery` and `lifecycle-receipts` with five new mutants, and the regeneration of `tools/crate-graph/persisted-names.json` for `LifecycleRead::Basis`.
  Open: a pending restore whose own segment has lost its keepers for good cannot be ended, so its database stays Busy. To release it on the operator's word, a restore receipt that was stored before the exposure must first stop counting as a finished restore.
- fix(lineage)!: a chain of ledgers is refused where the register of an ancestor or of a lost database records no birth and its birth record does not say that it has none (`is_born_above`). Nothing was compiled, elaborated, proved or run.
  Owes Verus `lineage_chain` (`is_born_above`, control `a_rewritten_register_above_is_no_loss`), `lake build RTDB.System.Compose.LineageChain` (`register_above`, `rewritten_register`), link `--area lineage_chain` (`link_born_above`, one control), the census, the shell gate `page-successors` with its mutants,
  and the tests of `rtdb-lineage` (extended: `a_chain_with_a_lost_register_is_refused_and_one_with_a_lost_listing_is_whole`), `rtdb-writer`, `rtdb-erasure`, `rtdb-maintenance` and `rtdb-database`: a fixture that links a child without birth records is refused now.
  Each chain of a fork reads the birth record of its founder once more. Open: a successor in an imported family that is reached over a loss only, whose predecessor never published a root (regional recovery is closed).
- proof(tx,log): the record that a replay opens from an entry has the fields that the writer encoded. No production file changed. Nothing was compiled, proved or run.
  Owes Verus `codec` (new module `read_back`, changed `entry_round_trip`, new controls `a_batch_codec_that_changes_its_record` and `a_compression_that_is_not_undone`).
  Stays a contract: the protobuf codec of `TxBatch` and of the effects, zstd, and the plaintext commitment. No proof says that decoded effects equal the encoded ones.
- verify(publication): Publish gathers every row of every staged part once, in manifest order (Verus area `gathered_parts`). Nothing was compiled, proved or run.
  Owes Verus `gathered_parts` (2 controls), the shell gate `staged-publication` with its mutants, `check_inventory.py`, the census, and the tests of `rtdb-tx` and `rtdb-writer`.
- fix(typed-memory)!: a decided submission names the log it was decided on, and its form name is held to its shape. The record is form v2 and both snapshots are format 4. Nothing was compiled or run.
  Owes the build and tests of `rtdb-typed-memory` (`decided_submits`, three new), and the shell gate `embedded-reservation` with its two new mutants and `test_a_positional_form_changes_its_name_with_its_shape`. The recorded digest was taken with the gate's own function, outside the gate.
- feat(log,cell,writer)!: a region that was lost and replaced answers no read when it returns. A node of a cell with regional recovery reads its writer generation from the recovery witness before it serves and once a second, and answers under an observation for at most 30 seconds. A node of a replaced cell starts, so that its maintenance runs. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-log`, `rtdb-cell` (new: `region_recovery::enrollment::tests`; changed: `the_region_loss_enrollment_must_hold_as_well`), `rtdb-writer`, `rtdb-database`, `rtdb-host` and `rtdb-deploy`, Verus area `region_answer` with 3 controls and its link `link_serves` with 1 control, the Lean build of `RTDB.Read.ReturnedRegion`, and the shells `region-answer`, `change-feed` and `read-consistency` with their mutants.
  By reading only: every answer that can hold a row passes `WriterHandle::read_masks`, `confirm_recorded_masks`, `speculative_read_admission`, `adapter_clear_feed` or `clear_deadlines`. No type makes a new path do so.
  No node is hosted with a witness in any test, since `RecoveryActivation` stays closed.
- feat(erasure)!: the late alert of a review that a census declaration holds lists the counters and groups to drop, and a law says that the entries `naming_entries` reads name every row an erase by unit ended. Nothing was compiled, elaborated or run.
  Owes the build and tests of `rtdb-erasure` (new: `the_entries_that_name_a_members_rows_include_the_resolution_of_the_fork_between`), `rtdb-writer` (new: `a_row_inherited_from_the_fork_between_is_named_by_whichever_of_the_two_resolves_first`; changed: the two tests of a census group and a counter) and `rtdb-cell`, the Lean build of `RTDB.Erase.NamingEntries`, the gate `deadline-copies` with two new mutants, and the census.
  No theorem says that `apply_resolution` leaves out only what the chain hides. A row that another erase had ended first is named by that erase's entry only, so only the review of that erase asks for its key and place.
- fix(erasure,lineage)!: a disposal closes a database to new readers before it asks who reads it, by one conditional write of the lineage manifest that admits its forks. Four histories lost an owed erase in silence at d347098b81 and at every later commit before this one. A fresh reviewer found three by reading. Nothing was compiled, elaborated, proved or run.
  1. A fork under way registered, linked and closed its edge between the read of the family register and the read of the edges, and the disposal did not look at the live children. The scan of the staging by the parent's id never found a fork, because staging is keyed by the child.
  2. A fork prepared before the drop opened its edge after the mark had closed over the erase.
  3. A fork whose edge expired and was pruned was invisible, and its birth still succeeded.
  4. While a retention hold kept the database, the mark closed because nobody read it, and a fork of the retained database was then admitted.
  `closed` in the manifest, `Membership::{opens, admits}` and `disposal_evidence::relatives` are the one rule for all four. `everyone_below_descends_from_a_named_one` is its law, with a counterexample for the children (1), the door (2) and the ticket (3). The fourth is by reading: a database that is not closed answers `Relatives::Open`, which is never "nobody".
  A fork inherits the flags of its ancestors, a declared loss flags every living relative before its release and says what it cannot name, and a process without masking marks refuses to dispose.
  Formats: lineage manifests 8 (`closed`), `OwedErase` and `DisposedUnread` records 3 (`declared_lost`). Reset installations.
  It joins `close_to_children` of ae53e97dff, which closed the same flag at the sweep, and only when nothing was linked. `Membership::closes` no longer takes a closed register for a free one, because a fork under way can still link after the early close. `RTDB.Erase.ClosedLineage` has both phases.
  Premises by reading: the reads of `relatives` are in the order that the law assumes, a listed child count equals the register's, and a member enters the family register before its link is promised.
  Costs: a release of a declared loss waits while a fork of the lost database is under way, and for ever where the founder was born in another storage domain. It raises `rtdb_erasure_disposal_waits_total` then. An erase that is lost for good keeps the mark of a retained drop open until the hold ends.
  No test covers the fourth history through a real retained End, nor two nodes that race a real `arm_fork_edge` against a disposal. The two crash tests start from the registers.
  Owes the build of the workspace; the tests of `rtdb-lineage`, `rtdb-log`, `rtdb-erasure`, `rtdb-fold-persisted`, `rtdb-writer`, `rtdb-cell` and `rtdb-host` (new: `a_disposal_misses_no_fork_that_was_under_way_and_admits_none_after_it_closed`, `a_fork_born_during_the_disposal_of_its_parent_gets_the_owed_erase`, `a_fork_prepared_before_the_disposal_is_not_born_after_its_mark_closed`, `a_release_waits_for_a_fork_under_way_and_admits_no_other`; the test storages now carry masking marks, so each disposal test judges the mark); `lake build RTDB.System.Compose.Lifecycle RTDB.Erase.ClosedLineage` and `RTDB`; Verus `lineage_membership` with two new controls; link `--area lineage_membership` with two new controls; the shell gates `disposal-tombstone`, `terminal-disposal`, `placed-ever` and `erase-shards` with their mutants; census regeneration.
- fix(log,cell): a declared loss decides a reserved row deadline append from the durable point and settles it in the End, without reading the lost segment (`roots_at_durable_point`). Nothing was compiled, proved or run.
  Owes the builds of `rtdb-log` and `rtdb-cell`, the extended test `decided_row_deadline_roots_keeps_lapsed_lost_dropped_released_and_pending_a_retry`, and the shell gates `birth-deadlines`, `row-deadline-head` and `seal-evidence` with their mutants.
  That the record at a reserved position is the reserved group rests on the writer sending nothing else there before it cancels (`writer/row_deadlines.rs`), which no model states.
- proof(system): one run carries the promises of the commit path, and its images are derived. `OneRun.one_run`, `InOrder.up_to`, `InOrder.backed`, `Grown.made` and `rule_of_act` are new. No earlier statement changed. Not elaborated.
  Owes `lake build RTDB.System.OneRun` with its `#print axioms`, and `check_inventory.py`.
  Open: no execution is exhibited that meets `InOrder` and the other premises at once, so a pass does not show that they can hold together. `InOrder.early` and `Performed.hands` are read from the code.
- refactor(erase-ledger, unit-store): the units of a retired erase are deleted on `Unneeded`, which `rtdb_reclaim::decide_retired_erase` forms from the retirement record read after each probe. `RetirementProbe::close` is for tests only (feature `test-support` of `rtdb-unit-store`). Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-reclaim`, `rtdb-unit-store`, `rtdb-erase-ledger`, `rtdb-erasure`, `rtdb-fold-persisted`, `rtdb-tx`, `rtdb-writer` and `rtdb-blob`, and the shells `erase-retirement` and `complete-listing`.
  New test: `a_patch_that_a_fork_beside_a_loss_takes_up_after_the_first_walk_stays` (writer erasure suite), with its control. It moves the fork's root register by hand and deletes the ledger entry by hand, so it shows the order of the walks and not how a fork comes to that state. Without the second walk of `sweep_disposed` its first case must fail.
- feat(cell): `succession::key_act` decides when a node that cannot read its segment's key asks the ranked successor, hands the database over, or only alarms. No production caller yet: the node's side waits for Logkeeper's `Log::probe_keys`. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-cell` (new: `a_node_without_its_key_moves_a_database_only_on_a_fresh_proof`), Verus `seat_ownership` (3 new controls), link `--area seat_ownership` (1 new control), the Lean build of `RTDB.System.Multi.Succession`, and `check_inventory.py`.
- proof(lifecycle): each write of a lineage register is a step of `Lifecycle.Step`. `lineage/membership.rs` now returns the whole value to store, under contract (`bear`, `begin`, `finish`, `spend`, `spend_unborn`, `close`, `end`), and `lineage.rs` stores it with `Lineage::decide`. `Lifecycle` has a theorem for each, and `a_child_waits_for_its_parent` says that an older reading of the child still holds at the write. `Manifest::remove` refuses an id that is not spent. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-lineage` and `rtdb-erasure`, Verus `lineage_membership` with its 16 controls, `lake build RTDB`, link `--area lineage_membership` with its 7 controls, the gates `placed-ever`, `erase-shards` and `terminal-successor` with the mutants in `storage.py` and `history.py`, and the census.
  Open: opening and closing a fork edge still write their fields in `lineage.rs` without a contract. That an index entry stands for a counted child is by reading.
- proof(system): `ReplayedRows` states which rows a replay shows, from the step contracts of `root_cover` and `live_install`, with the clauses that Bijection's `ReplayStep` asks. Nothing was elaborated or proved.
  Owes the Lean build of `RTDB.System.Multi.ReplayedRows` and `check_inventory.py`.
- feat(lineage,erasure,cell)!: the wait of an erase for a lost region ends by a signed operator statement, and a second loss keeps the first region. Nothing was compiled, tested, proved or run.
  Stored and wire formats: `lineage/<founder>/replaced-regions` (format 2, was `replaced-region`), `lineage/lost-regions/<loss>`, image base `v7`, `PurgeReceipt.lost_regions` (19) and its seal, `Operator.RecordDestroyedRegion`.
  Owes the build and tests of `rtdb-keys` (new: `replaced`), `rtdb-lineage` (new: `a_destruction_is_recorded_for_a_loss_of_the_family_and_covers_no_other`), `rtdb-erasure` (`an_erase_of_an_imported_family_names_each_lost_region_until_it_is_stated_destroyed`), `rtdb-cell` (new: `a_second_loss_keeps_the_first_region_until_each_is_stated_destroyed`), `rtdb-typed`, `rtdb-adapter-api`, `rtdb-adapter-server`, `rtdb` (the CLI), `rtdb-writer`, `rtdb-fold-persisted` and `rtdb-cell-records`, Lean `RTDB.Erase.ReplacedRegion`, Verus `source_region`, its link, the shell `lost-regions` with five mutants, the census and `persisted-names.json`.
  The test `an_erase_of_an_imported_family_...` of `f3227f6759` did not compile: its entry had no `after`.
  No test drives `RecordDestroyedRegion` from the operator listener to the recovery node, since `RecoveryActivation` stays closed.
- feat(evidence)!: the cut a continuing database was born at opens by its signed birth record (`ReadCutEvidence.birth`, `verify_birth_cut`), and a stated version is checked against its frame's version instead of a log position. Nothing was compiled, generated or run.
  Owes the protocol code generation, the builds of `rtdb-history`, `rtdb-writer`, `rtdb-database`, `rtdb-adapter-api`, `rtdb-adapter-server` and `rtdb-host`, the new tests of the module `birth_cut` in `seal_evidence/tests.rs`, `a_replacement_opens_the_cut_it_was_born_at_by_its_birth_record` and `a_loss_successor_opens_at_the_surviving_cut_with_evidence`, and the shell gate `seal-evidence` with its mutants.
  That the rows served at the cut are those of the birth root rests on the serving node, as for every read. No law states it.
- feat(erasure,cell): an erase that waits for a lost region pages near its deadline, and a drop names the lost region. Nothing was compiled, tested, proved or run.
  Owes the build and tests of `rtdb-reclaim`, `rtdb-erasure` (the test of the imported family is longer) and `rtdb-cell`, Lean `RTDB.Erase.ReplacedRegion` (`a_row_absent_from_the_image_may_be_held_by_the_source`), and the shell `lost-regions` with two more mutants.
  No test fires the follow-up of an issuer whose frames and images are settled while a lost region is outstanding.
- proof(system): `PublishedRestore` derives from the writes of the head object what Logkeeper's `PublicReads.Published` asks: no public head write lands from the claim of a restore to its publication, and the published head is the working head. `PrivateRestore` no longer says that every reader sees the parked base meanwhile. Nothing was elaborated or run.
  Owes the Lean build of `RTDB.System.PublishedRestore` with its `#print axioms`, the gate `hold-private-rewind` with its three new mutants in `writer.py`, and `check_inventory.py`.
  Open: apply `reads_in_order` once RTDB's Logkeeper pin reaches 86c985e5. The example shows that the premises can hold together, on traces that are no executions.
- fix(lineage, erasure, cell): a fork edge, a birth reference and a disposing child are released by a function that reads the deciding register itself (`Membership::settles_edge`, `Membership::settles_reference`, `CollectionRecords::release_disposed_child`). Nothing was compiled, tested or proved.
  Owes Verus `lineage_membership` with its two new controls, the build and tests of `rtdb-lineage` (new: `a_birth_under_way_keeps_its_edge_and_its_reference`, and the new feature `test-support`), `rtdb-reclaim-ledger`, `rtdb-erasure`, `rtdb-fold-persisted`, `rtdb-cell` and `rtdb-writer`, and the shell gates `reverse-birth`, `erase-retirement` and `disposal-tombstone` with their mutants.
  Later: the two patterns of `lost-roots` that `settle_birth_attempts` broke match again, with one more mutant.
- proof(system): one execution meets every premise of `one_run`. `OneRunWitness.in_order`, `one_run_holds`, `every_promise_applies` and `lost_reply_settles` are new. No earlier statement changed. Not elaborated.
  Owes `lake build RTDB.System.OneRunWitness` with its `#print axioms`, and `check_inventory.py`.
  Open: the states are evaluated by `rfl` and `decide` through up to 41 events, so the limits set in the file can be too low. A pass shows that the premises can hold together in this execution, and not that the code makes it. The page of the recovery is given by its rows, without the checks of `PageTaken`.
- fix(erase-ledger)!: a masking mark is raised only over an entry with every unit of the log's record (`closes_the_record`). Nothing was compiled, elaborated, proved or run.
  Owes Verus `erase_mark` (2 new controls), the Lean build of `RTDB.System.Compose.EraseMark` (`opened_enters`, `entered_units`, `short_entry`), the shell gates `placed-erase-receipt`, `root-publication-exclusive` and `erased-units` with their mutants, the census, and the tests of `rtdb-erase-ledger`, `rtdb-erasure` and `rtdb-writer`.
  The pages of an entry are not compared with the record: its whole subjects, its exact versions and its places.
- feat(evidence)!: a change page that ends in inherited history carries the birth record (`RowChangePage.inherited`, `verify_inherited_page`), so a reaction lane of a fork or a loss successor passes its birth. Nothing was compiled, generated or run.
  Owes the protocol code generation, the builds named in the entry above, `a_lane_that_starts_below_the_birth_passes_it`, the extended host and import tests, and the shell gate `seal-evidence` with its mutants. No test drives a real keyed lane across a birth through the wire.
- fix(tx): a record gives back each keyword as it was written. The decoder parsed it again, so a replay dropped a leading colon or refused an acknowledged record. Nothing was compiled or run.
  Owes the build and tests of `rtdb-tx` (new: `every_value_reads_back_as_it_was_written`, `every_row_id_reads_back_as_it_was_written`, `an_effect_without_cells_reads_back_as_it_was_written`), and Verus `record_nesting` and `receipt_visibility`, whose areas read `family.rs`.
- fix(writer)!: the retry key of an expiry sweep, a bound reclaim and a bound seed is drawn and ends after 60 seconds, where it was a perpetual digest of the rows the page names. Nothing was compiled or run.
  Owes the build and tests of `rtdb-typed`, `rtdb-typed-memory`, `rtdb-tx` and `rtdb-writer` (the last sweep test orders the same page twice), and the shell gate `host-maintenance-authority` with its three new mutants.
- refactor(reclaim-ledger, unit-store, erasure, writer): a census upload's log-tail claim is replaced by one function (`commit_log_tail`), and the erase swap releases a claim only on an object it deleted or landed. The releases that ask nothing are for tests only. Nothing was compiled, tested or proved.
  Owes the build and tests of `rtdb-unit-store`, `rtdb-reclaim-ledger` (new: `a_committed_log_tail_replaces_its_own_claim_and_no_other`), `rtdb-erasure` and `rtdb-writer`, and the shell gates `shared-reach` and `page-successors`.
- feat(log,cell,writer)!: a node knows how many commits the loss of its region would cost each database, shows it, and refuses past `maxUncoveredCommits`. Nothing was compiled, tested, elaborated, proved or run.
  Owes the protocol code generation, the build and tests of `rtdb-log`, `rtdb-cell` (new: `a_node_knows_what_its_newest_valid_cut_covers_and_keeps_it_while_the_witness_is_away`), `rtdb-writer` (new: `a_write_waits_for_a_newer_recovery_image_once_a_loss_would_cost_the_limit`, `a_wave_counts_the_members_admitted_before_each_one`), `rtdb-database`, `rtdb-session`, `rtdb-adapter-api` and `rtdb-deploy`, the Terraform tests of `rtdb-cell`, Verus area `uncovered` with 3 controls, its link `link_admits` with 1 control, Lean `RTDB.Writer.RegionExposure`, the shell `region-exposure` with 5 mutants, the alert rules and `persisted-names.json`.
  No test reads the two gauges, and none hosts a node with a witness.
- proof(system): `RTDB.System.RegionLoss.a_region_loss` states the loss of a region as one law, with the returned region and the second loss as counterexamples. Nothing was elaborated.
  Owes the Lean build of `RTDB.System.RegionLoss` with its `#print axioms`, and `check_inventory.py`.
  That the current region shows no masked row is a definition there, not a consequence of `RTDB.Read`.
- fix(cell,reclaim,log)!: a suspension freezes the head as it is, serving or parked, under any epoch that no resume retired (`suspend_writer_step`), and a drop is accepted only under the suspension that names its epoch (`drop_writer_step` with `barred`). Nothing was compiled, elaborated, proved or run.
  Owes Verus `reclaim_kernel_step` (1 new step, 2 new laws, 1 new projection, 3 new controls, `drop_writer_of` changed), link `--area reclaim_kernel_step` (new `link_suspend_code`, `link_writer_code` changed, 2 new controls), the Lean build of `RTDB.Reclaim.Kernel` and `RTDB.Reclaim.UnreadDisposal`, `cargo test --locked -p rtdb-reclaim -p rtdb-log -p rtdb-cell`, `-p rtdb-host --test cell` (new: `a_parked_database_is_suspended_with_the_epoch_it_was_served_at`), and the shell gates `suspension` (6 changed and 1 new rule, 5 new mutants) and `standing`.
  Statement changed: `no_hold_follows_a_frozen_writer_that_the_order_names` no longer covers an original that is only parked, because such an order is refused now, and it covers a suspension under an older epoch.
  Premises by reading: `HeadObservation` compares the whole head object, so a wake and the suspension of a parked head cannot both win. The archive has the exact frame of a parked head's position, because a park drops its segment only once the archive accounts for every record and collection keeps every pack that reaches the restorable floor.
  No test suspends a loss successor that nobody opened, nor races the suspension of a parked head with a wake.
- fix(cell,cell-records,adapter-server)!: the disposal of a fence rebuild member suspends it first and waits for the hold decision, which names the frozen epoch. A second suspension under another key is refused `Suspended`, as the wire contract says. Nothing was compiled, elaborated, proved or run.
  Owes the build of the workspace with the changed `rtdb.operator.v1` schema, `cargo test --locked -p rtdb-cell-records -p rtdb-cell -p rtdb-adapter-server` (new: `a_drop_is_ordered_only_over_the_epoch_that_the_member_is_frozen_at`), and the shell gate `tenure-fences` (3 changed and 1 new rule, 1 new mutant).
  Stored `MemberDisposal` records changed: reset installations that hold a rebuild under way. Regenerate `tools/crate-graph/persisted-names.json`.
  No hosted test disposes a born member in the two calls, or one that was resumed in between. No operator call resumes a member that keeps a hold.
- fix(grpc,flight-sql): calls that need no credential have a quarter of the concurrent calls, one account that nobody can join has all of them, and `FlightSessions` with its sweeper is deleted, as nothing used it. Nothing was compiled or run.
  Owes the build and tests of `rtdb-budget`, `rtdb-auth`, `rtdb-grpc` (new: `calls_without_a_caller_leave_places_for_those_who_log_in`, `the_only_account_has_every_place`) and `rtdb-flight-sql`.
  Open: a call holds its place while its login runs, so callers with wrong credentials can still fill the limit for that time.
- fix(log)!: pin Logkeeper dd86e54a, whose segments name their quiet window (LOG_FORMAT 33) and whose keepers claim their entry before they serve (LK-PRESENCE4). The Lean pin moves from 3743879e to the same revision. Nothing was compiled, elaborated or run, and both locks were edited by hand.
  Owes the workspace and bench builds, and the tests of the crates whose segment fixtures gained `quiet_ms` (`rtdb-adapter-server`, `rtdb-cell`, `rtdb-history`, `rtdb-host`, `rtdb-keys`, `rtdb-log`, `rtdb-reclaim-ledger`, `rtdb-tx`, `rtdb-writer`), the dependency gates `logkeeper-*` with their mutants, `dev/check-static.sh`, the fleet's Terraform tests, and the Lean build of `RTDB.System` with `PublishedRestore.public_reads_in_order`.
  Not shown by a passing test: that the instance refresh of a second zone waits for `logkeeper_segments_shared`. No tool here enforces it, and the lifecycle hook does not run `logkeeper leave`. No RTDB test sets a node's window above its keepers'.
- fix(tx,log)!: a decision whose log record no append carries is refused before it is staged, as `LimitExceeded` with the new kind `LIMIT_KIND_RECORD_SIZE`. It was answered as an unknown outcome and put the writer into recovery. Nothing was compiled or run.
  Owes the protocol code generation, the build and tests of `rtdb-value`, `rtdb-log`, `rtdb-wire`, `rtdb-adapter-api`, `rtdb-tx` and `rtdb-writer` (new: `a_record_is_refused_by_its_stored_size_and_every_admitted_one_fits_an_append`, `a_submit_whose_record_no_append_carries_is_refused_alone_and_its_neighbours_commit`, `a_held_erase_whose_copies_no_append_carries_is_refused_and_leaves_every_row`), `tools/crate-graph/persisted-names.json`, and the shell gate `group-commit` with its two new mutants.
- fix(erase)!: a reader refuses an erase ledger that lacks any entry that its masking mark covers. The mark counts the entries, each entry carries its number, and the retirement head counts the retired ones. A process without masking marks commits no erase and refuses a ledger that is not empty. Nothing was compiled, proved, run or generated.
  Owes the build and tests of `rtdb-erase-ledger` (new: `a_ledger_that_lacks_any_marked_entry_is_refused_by_every_reader`, `retired_and_resolving_entries_keep_the_ledger_readable`, `a_lost_mark_does_not_go_back_over_a_ledger_that_lost_an_entry_too`, `no_erase_is_entered_or_purged_without_masking_marks`, `a_mark_counts_an_entry_only_as_the_next_one`, `retirement_passes_no_entry_that_is_missing_before_the_next_one`, `an_older_entry_that_is_missing_is_not_taken_for_a_retired_one`), `rtdb-erasure`, `rtdb-writer`, `rtdb-tx` and `rtdb-cell`.
  Owes the Lean build of `RTDB.Erase.LedgerCount`, the link area `erase_mark` with its new theorem `link_numbers` and control `numbers_a_short_ledger`, Verus `erase_mark` with its new control `a_ledger_without_an_older_entry_is_read`, the regeneration of `verification/rtdb/census.tsv`, and the shell gates `adopted-census`, `captured-erasure`, `custody-destroy`, `erase-retirement`, `erased-units`, `lazy-mask-per-unit`, `ledger-partition-follows-place`, `lost-roots`, `placed-erase-receipt`, `predicate-erasure`, `reverse-birth`, `row-deadline-head` and `view-cache` with their mutants.
- refactor(tx): the author of a typed put and a node that replays it encode its document with one function, from the cells of the record. The author's own encoder is gone. Nothing was compiled or run.
  Owes the build and tests of `rtdb-tx` (new: `a_put_has_one_document_before_and_after_the_record`), the shell laws `adapter-window`, `anchored-receipts`, `authz-ordered-admission`, `global-expectation`, `held-image-erasure`, `receipt-handoff`, `staged-publication` and `timed-global` with their mutants, the census, and a measurement of the commit path of a typed put and of a replay.
- fix(writer)!: a compaction or other derived file is published only after the database resolved every family erase (`publish_derived`). Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-writer` (new: `a_fork_resolves_a_family_erase_before_a_rewrite_that_leaves_out_its_own_row`), and the shell gate `k12-refreeze-after-clear` with its three new mutants.
  No Verus contract states the order: the shell rule and the test hold it.
- fix(host): a node or worker whose execution memory cannot hold the largest admitted page schema is refused at start, with both numbers. Nothing was compiled or run.
  Owes the build and tests of `rtdb-host` (new: `an_execution_budget_below_the_largest_page_schema_is_refused_with_both_numbers`), and of `rtdb-deploy` and `rtdb-ffi`, whose nodes start under the same check.
- fix(sql): a KEYWORD literal takes the spellings a cast takes. Nothing was compiled or run.
  Owes the build and tests of `rtdb-sql` (changed: `keyword_literals_accept_one_optional_leading_colon`).
- proof(shells): the rule `a public call is admitted before any credential or chain is read` follows `public` in `grpc/src/admission.rs`, which moved in 1778f63dd8. Its meaning holds. Owes the gate `threshold-root` with its mutants. Nothing was run.
- fix(tx): each frame of a promoted group is checked against the head the frame before it left. Nothing was compiled or run.
  Owes the build and tests of `rtdb-tx` (new: `a_group_whose_frames_use_what_an_earlier_one_defined_leaves_what_its_replay_leaves`) and `rtdb-writer`, the shells `version-time`, `window-pending`, `retained-trust-predecessor`, `authz-ordered-admission`, `section-coverage`, `share-row-addresses`, `erasure-removal` and `text-statistics-epoch` with their mutants, and Verus areas `decided_once` and `system_time`, whose caller sources changed.
- fix(fleet)!: a keeper's instance is terminated only once `logkeeper leave` permits it, and is retained otherwise. Nothing was planned, applied or run.
  Owes `terraform test` in `aws/terraform/rtdb-cell/keeper-fleet` and in `aws/terraform/rtdb-cell` with an AWS provider of at least 6.56, and `keeper-fleet/tests/leave.sh` on Linux with an empty directory.
  Not shown by a passing test: what Auto Scaling does. The retention after a timeout, the second termination of a retained instance and the value of `target-lifecycle-state` while an instance is retained are taken from the AWS guide or assumed, and need one refusal on a real group.
- fix(tx,fold): a text index that is maintained again after a gap starts without the statistics of its earlier life. Nothing was compiled or run.
  Owes the build and tests of `rtdb-fold-persisted` (new: `a_search_index_maintained_again_starts_without_the_statistics_of_its_earlier_life`), `rtdb-tx` and `rtdb-writer` (new: `a_text_index_maintained_again_counts_the_rows_written_while_it_was_not`).
  No test puts an erase and the return of the index in one record. No test does it at a place that several shards own. A total that keeps erased rows does not count those erased while its index was dropped.
- test(writer): `an_index_finds_an_ended_version_that_the_archive_holds` archives an indexed table's run by the whole job and reads the index before and after the version ended. Not compiled or run.
- `feat(fleet): alarm when a keeper's instance stays retained`: in `aws/terraform/rtdb-cell/keeper-fleet`, `terraform init -backend=false && terraform fmt -check && terraform test`; in `aws/terraform/rtdb-cell`, `terraform validate`. The test uses a mock provider. It does not show that Auto Scaling publishes `GroupTerminatingRetainedInstances` as a nonzero count for a refused termination, that the topic accepts CloudWatch, or that a message reaches a person: refuse one termination in a staging cell and wait for the message.
- refactor(lineage): `placed_ever` is gone with `mark_placed_ever` and `Bearing::Founder`. No production code ever wrote it, so no stored register changes and the guard decided nothing. Nothing was compiled, tested or proved.
  Owes the build and tests of `rtdb-lineage` (new: `a_founder_is_never_born_as_a_fork_of_another_family`), Verus `lineage_membership` with one control less, its link, the shell `lineage-register` (it was `placed-ever`) with its mutants in `storage.py`, `check_inventory.py`, the persisted names and the census.
- fix(cell, writer, log, adapter-server)!: a restore runs only under the suspension that its hold decision names, a lost reply is answered from the record, and a stored receipt counts only while the head lists its restore. Nothing was compiled, elaborated, proved, generated or run.
  Owes the builds and tests of `rtdb-log`, `rtdb-writer`, `rtdb-cell-records`, `rtdb-cell`, `rtdb-adapter-server`, `rtdb-host` and the CLI (new: `a_restore_runs_only_under_the_suspension_it_names_and_ends_it`, `a_restore_order_is_known_by_its_key_and_not_by_its_pool`, `a_restore_receipt_answers_after_a_later_restore_reached_below_its_cut`, `a_restore_dropped_by_a_later_one_is_covered_and_one_never_listed_is_absent` and the tests of `records/restore.rs`),
  Verus `restore_step` (baseline + 5 controls) and `restore_spans` (4 new functions, 2 new controls), and the shell gates `suspension`, `hold-private-rewind`, `terminal-successor`, `seat-roll`, `restore-scales`, `registered-retained-roots`, `inherited-restore`, `hold-undone-everywhere`, `edep-restore-head-stamp` and `authz-deny-by-default` with their mutants.
  Regenerate `tools/crate-graph/persisted-names.json` for `RestoreRequest` fields 9 to 12 and `RestoreHolds`, and `census.tsv`.
  Open: `RTDB.Cell.Standing` does not model `StandingEvent::Restore`. A restore order that was in flight over this change is not recognised, since its digest is computed anew.
- feat(cell): a node that cannot read the key of a segment it writes asks the ranked successor for a proof (`Request::ProbeKeys`), reads again and hands the database over (`cell/src/agent/key_watch.rs`). Each move doubles that node's wait within a day. Uses `Log::probe_keys` of the pinned Logkeeper dd86e54a. Owes a compile, `each_move_within_a_day_doubles_the_wait_and_eleven_fill_the_day`, `only_a_member_of_the_same_pool_asks_a_node_to_prove_its_keys`, `test_a_seat_without_its_key_moves_only_on_a_proof`, the shell rules of `membership.json` and the regeneration of `tools/crate-graph/persisted-names.json`. No test runs the whole move between two nodes with one key home away. The number of moves is kept in memory only, and no law covers the longer wait beyond `key_moves_are_a_wait_apart`, which holds for every wait.
- fix(cell): the timer of a birth attempt fires three minutes after the attempt gives up, not one, and an import attempt for a disposed replacement takes back its birth record. Nothing was compiled or run.
  Owes the build and tests of `rtdb-cell` (changed: `an_exact_retry_returns_the_first_birth_and_a_head_on_another_root_is_fenced`). No test holds a storage request past the end of its attempt. By reading only: a small create in S3 ends after 11 s, and one in Google Cloud Storage or Azure after 120 s.
- fix(writer)!: a root recovered without a writer keeps the rows that a pending family erase must still name (`LineageErasures::before_resolution`, `boundary_root`). Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-fold-core` (changed: `an_inherited_erase_closes_dependencies_below_its_reflection`) and `rtdb-writer` (new: `a_root_recovered_without_a_writer_keeps_the_row_a_pending_family_erase_must_name`), and the shell gate `k12-refreeze-after-clear` with its five new mutants.
  No Verus contract states it: the two shell rules and the test hold it.
- feat(terraform): both key bucket policies refuse a put from every role but the cell's nodes, workers and control process, a put without a precondition, every delete or rewrite of a key object, and lifecycle configuration. A plan over S3's 20 KiB fails. Nothing was formatted, validated, planned or applied.
  Owes `terraform fmt`, `validate` and `test` for `aws/terraform/rtdb-cell` (new: `only_rtdb_servers_write_the_key_buckets`, `the_longest_names_leave_room_in_the_key_bucket_policies`, `a_key_bucket_policy_over_20_kib_fails_the_plan`, and two more assertions in `member_accounts_share_one_domain_but_cannot_administer_its_keys`), and one plan of an existing member cell, whose key bucket statements are regrouped.
  The size check reserves 2560 bytes for the statements that name the domain key, because a first plan does not know that key. By a count over the source they take at most 2.3 KB, and the longest names with members and three partners give about 19.8 KB.
  To observe in staging: a put by another role of the account, a delete by a node, a tag change and a lifecycle rule by an administrator are refused, and a node, a worker and the control process still write their own keys.
- feat(cell, adapter-server, adapter-api): `WriterContinuation` answers from one head observation whether the serving writer continues an earlier one. Nothing was compiled, proved, generated or run.
  Owes the builds and tests of `rtdb-cell-records`, `rtdb-cell`, `rtdb-adapter-api` and `rtdb-adapter-server` (new: `a_later_writer_continues_an_earlier_one_until_a_resume_or_another_restore`, `a_later_writer_continues_an_earlier_one_from_one_read_of_the_head`), and Verus `writer_continuation` (baseline + 4 controls).
  Regenerate `tools/crate-graph/persisted-names.json` for `WriterContinuationRequest` and `WriterContinuationReply`, and `census.tsv`.
  It names another restore before a retired epoch. The test `a_restore_of_a_suspended_database_is_named_and_not_its_retired_epoch` was not run.
  No test asks over a head whose last restore a real rewind wrote.
- fix(query): a SQL or XTQL scan reads no version that ended at or below the history floor, for `FOR ALL SYSTEM_TIME` and every other system selector, and refuses `rtdb/history-window` for a selector that lies below the floor entirely. Only the target of an `ERASE` reaches the versions still stored below it. Nothing was compiled, tested or proved.
  Owes the build and tests of `rtdb-fold-core` (new: `a_system_window_starts_at_the_history_floor`), `rtdb-fold-persisted`, `rtdb-query-scan` and `rtdb-query` (new: `a_stored_version_that_ended_below_the_floor_is_not_read`), Verus `temporal` with the law `a_stored_version_that_ended_below_the_floor_is_never_read` and the controls `read_below_the_floor` and `answer_nothing_silently_below_the_floor`, and the shells `scan` and `sql-pinned-capture` with their mutants in `read.py`.
- fix(erasure,erase): a deletion checks an erase ledger against its mark before it takes an unnamed erase as finished. Over a gap it keeps what the erase jobs claimed and counts `rtdb_erasure_ledger_short_total`, unless the sweep of a disposal may have begun. A cold settlement refuses a ledger with a gap. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-erase-ledger` (`a_ledger_that_lacks_any_marked_entry_is_refused_by_every_reader` grew), `rtdb-reclaim`, `rtdb-lineage`, `rtdb-maintenance`, `rtdb-writer` and `rtdb-erasure` (new: `a_live_ledger_that_lost_an_entry_keeps_what_its_erase_jobs_claimed_and_says_so_in_every_pass`, `a_missing_entry_is_a_loss_until_the_sweep_of_a_disposal_may_have_begun`, `a_disposal_that_stopped_inside_the_ledger_finishes_without_an_incident`, `a_lost_entry_beside_a_loss_keeps_the_dropped_successor`).
  Owes the Lean build of `RTDB.Erase.LedgerCount` with its new section, the shell gate `captured-erasure` with eight new rules and twelve new mutants, the census, and `promtool check rules` on the alert.
  Not shown by a passing test: that a lost entry put back from a bucket version ends the state, and that no other code deletes an entry. Both are read in the source.
- fix(fold-persisted,row-deadlines,writer,log,keys,cell)!: the root format drops `intake_hw`, `t_through` and `history_floor` and keeps the highest retry floor that its merges reclaimed under. A head that records a lower floor opens nowhere. A certified regional image carries the source's deadline slots at its cut, a replacement is born with them, and so is the successor of a replacement lost before its first root. Nothing was compiled, elaborated, proved or run.
  Owes the build of the workspace, `cargo test --locked -p rtdb-fold-core -p rtdb-fold-persisted -p rtdb-row-deadlines -p rtdb-keys -p rtdb-log -p rtdb-writer -p rtdb-cell` (new: `an_image_keeps_its_highest_reclaimed_floor_and_refuses_a_head_below_it`, `the_successor_of_a_lost_log_fires_the_deadlines_its_durable_point_covers`, `a_replacement_and_its_unflushed_successor_keep_the_deadlines_of_the_certified_image`), Lean on `RTDB.Recovery.Image`, `RTDB.System.OneRun` and `RTDB.System.OneDecision`, and the shell gates `birth-deadlines` (7 new rules, 3 changed), `fold-subfolds` (2 new), `fork-reaction-version`, `keyed-changes`, `row-deadline-head` and `multi-replay` with their mutants.
  Stored formats changed: catalog pages 31, `rtdb.fold.catalog.v3`, image base v8, and the new inherited-deadlines value 11. Reset every database. Regenerate `tools/crate-graph/persisted-names.json` and `verification/rtdb/census.tsv`.
  Premises by reading: a head's retry floor covers every merge its image folds, because a merge names a floor its writer had folded; the source is fenced before a replacement is born, so no deadline fires on both sides.
- `fix(cell): a node that cannot read a segment key logs why by code`: `python3 verification/rtdb/shell_gate.py plaintext-egress`, the build of `rtdb-cell`. The rule does not follow a text through a `String` argument, so it does not show that no other incident detail carries an error text.
- fix(cell-records): a fence rebuild keeps the Drop that it ordered over a member when a later call finds the member frozen at the same epoch. The order was cleared, and a Drop that landed after it was recorded as `ALREADY_ENDED`. The `ForkEdge` timer without an attempt, which nothing armed, is gone. Nothing was compiled or run.
  Owes the build and tests of `rtdb-cell-records` (changed: `a_drop_is_ordered_only_over_the_epoch_that_the_member_is_frozen_at`), `rtdb-writer`, `rtdb-cell-due` and `rtdb-cell`.
- feat(log, writer, cell): a declared loss gives up a pending restore whose own segment lost its keepers, and declares nothing lost. Nothing was compiled, elaborated, proved or run.
  Owes the builds and tests of `rtdb-log` (new: `a_restore_whose_own_keepers_are_lost_is_given_up_only_under_evidence_of_them`), `rtdb-writer` (new: `a_restore_that_was_given_up_is_never_finished_from_its_record`) and `rtdb-cell` (new: `a_declared_loss_gives_up_a_restore_whose_own_keepers_are_lost_and_declares_nothing`), and the shell gates `hold-private-rewind`, `suspension`, `scoped-head-cas`, `edep-restore-head-stamp` and `inherited-restore` with their mutants.
  Regenerate `tools/crate-graph/persisted-names.json` for the receipt form `RTDB-RESTORE-GIVEN-UP` and the code `rtdb/restore-given-up`, and `census.tsv`.
  No test loses the keepers under a whole declaration with a real writer. No model states the release. A restore whose receipt is stored and whose head is not parked still needs its keepers.
- fix(lineage): a fork whose lineage register was lost keeps its reference to its parent's catalog, whether a later fork wrote the register again, the loss lies on a database it succeeds, or nobody wrote it again. The first two ask the birth record (`Membership::settles_reference` takes `founded`), the third asks for a stored root (`refuse_birth`). Nothing was compiled, tested or proved.
  Owes Verus `lineage_membership` with the new control `a_lost_register_passes_for_a_founder`, the build and tests of `rtdb-lineage` (new: `a_fork_whose_register_was_lost_and_written_again_keeps_its_catalog`, `a_successor_keeps_the_catalog_beyond_a_register_that_was_lost_and_written_again`, `a_fork_whose_register_was_lost_is_not_refused_as_an_unborn_attempt`), `rtdb-fold-persisted` and `rtdb-erasure`, and the shell `reverse-birth` with its mutants.
- refactor(fold-persisted, writer): `coverage::Leaving` names its database and `LiveIndex::leave` compares it, and a rebuilt root is written only for the database of its `Covered` and its fold metadata. Nothing was compiled, tested or proved.
  Owes Verus `root_cover` with its controls, the build and tests of `rtdb-fold-persisted` and `rtdb-writer`, and the shells `inherited-restore` and `staging-disposal` with their mutants.
- `verify(system): source rules bind each checkpoint, each lookup and each call of the log`: `python3 verification/rtdb/shell_gate.py --logkeeper-root <Logkeeper at the pin> checkpoint-made decision-lookup log-calls` and `python3 verification/rtdb/shell_gate.py --selftest --logkeeper-root <the same>`. A rule matches text. It does not show that a new path with other words is absent, that a store kept what it answered, or that the Lean words `shown` and `judged` mean what the matched code does. The first two need a contract on a type that only the checked path can make.
- fix(writer): a database that stopped writing asks the keepers for their space once per `flush_max_age` while its log holds work or a sealed segment, so it releases that log when they are full. Nothing was compiled, elaborated or run.
  Owes the build and tests of `rtdb-writer` (new: `a_quiet_writer_asks_when_the_log_needs_no_other_step`, `a_quiet_writer_asks_the_keepers_for_their_space_while_its_log_holds_work`) and of `rtdb-tx` (new: `a_merge_above_a_lowered_retry_floor_does_not_replay`), and Lean `RTDB.Writer.LogRelief` (comment only).
  Not shown: that a minute is soon enough. Busy databases that fill two WAL rings of a keeper faster stop appends before a quiet one asks. No test crowds real keepers, and none adds keepers after appends stopped.
- `verify(system): a lapsed retry key stays refused over the whole run`: `lake build RTDB.System.OneDecision RTDB.System.OneRun RTDB.System.OneRunWitness` in `verification/rtdb`. The law takes the recovered state as the exact fold, as `Holds.recovered` gives it. That a root's bytes decode to the fold stays a premise of `recovered_state`. A key that lapsed only on records that never settled can answer again.
- fix(cell,cell-records,log)!: a desk releases an admitted pool move only after its source refuses it for good. A quarantined source first names the move as retired in its standing, so no other desk can make it after the quarantine is cleared. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-cell-records` (new: `a_retired_move_outlives_the_quarantine_it_was_refused_under`), `rtdb-log`, `rtdb-adapter-server` and `rtdb-cell` (new: `a_refused_move_is_never_made_after_its_quarantine_is_cleared`, `a_move_that_can_still_be_made_is_not_refused`, `a_quarantine_alone_never_refuses_a_move`), the Verus area `seat_ownership` (new contract `move_refusal`), and the shell gates `route-journal` (2 new rules) and `standing` with their mutants.
  Stored formats changed: standing v2, and the move fence field `carried_standing`. Reset every database that does not have the default standing, or that a move fences. A peer act is new, so control and data nodes of two versions do not move databases together.
  A pool cannot close over an adopted head, because the route keeps naming it until the move is published or refused. `a_move_that_can_still_be_made_is_not_refused` checks it.
- fix(cell,cell-records): every control process finishes the lifecycle moves whose control process stopped, under their recorded order and principal, instead of waiting for the client. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-cell-records` and `rtdb-cell` (new: `a_move_whose_control_process_stopped_is_finished_without_its_client` with a stop at each of its three points, `only_a_move_that_two_scans_in_a_row_find_is_taken_up`) and the shell gate `route-journal` with its mutants.
- fix(database,typed)!: a feed from position 0 expires when the time floor passed a version. It was exempt, so a fork or an imported database whose source had pruned served a page without the pruned versions and did not say so. Both feed paths now ask `rtdb_typed::changes::expired`. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-typed`, `rtdb-database` (new: `the_first_cursor_expires_exactly_when_the_time_floor_passed_a_version`), `rtdb-writer` (new: `a_replacement_keeps_its_sources_time_floor_and_the_batch_times_below_it`) and `rtdb-host` (new: `a_forks_feed_from_position_0_expires_below_the_time_floor_it_inherits`), Verus `feed_delivery` (new law `an_admitted_cursor_has_every_later_version`, 1 new control), the Lean build of `RTDB.Read.FeedPage` and `RTDB`, link `--area feed_delivery` (`is_expired`, 1 new control), the shell gate `sealed-changes` with five new mutants, and `census.tsv`.
  No test reads the feed of an imported database end to end: the import test stops at the floor and the batch times that the rule reads.
- fix(erasure,writer): the reviews take an erase by unit as reflected on another history only past both its mask and a resolution that lies in that history (`frame_bound::ordered`, `images::Resolutions`). A family resolution is charged to the node's memory and no longer waits for room under the unpublished limit. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-erasure` (new: `a_mask_without_a_resolution_orders_no_erase_by_unit`) and `rtdb-writer` (new: `a_fork_without_unpublished_room_still_resolves_a_family_erase`), Verus `frame_bound` (`ordered`, `a_member_that_only_masks_has_no_bounding_root` and the control `order_by_the_mask_alone`), Lean `RTDB.Erase.FrameBound` with `an_ordered_image_holds_no_row`, the link `erase_review` with `link_ordered` and its control, and the shell gates `deadline-copies` (2 new rules), `answer-guard` and `erasure-removal` with their mutants.
  By reading: that a resolution entry outlives the erase it names, and that no history takes a row under the units after its resolution. `SourceCuts::ordering` still orders answer receipts by the mask alone, which is right only because the writer records a mask after the resolution (c4596955). A stored log of the old form does not reach it, because the release that brings that order starts every cell afresh.
- fix(cell, writer)!: an operator's restore names the last commit that the operator saw and undoes no later one, and a restore receipt still answers after a later restore covered it. Nothing was compiled, proved, generated or run.
  Owes the builds and tests of `rtdb-cell-records`, `rtdb-writer`, `rtdb-cell` and `rtdb-host` (new: `an_operator_undoes_no_commit_it_did_not_see`, `an_operators_restore_is_refused_after_a_commit_it_did_not_see`; changed: `a_restore_in_place_returns_the_database_to_a_past_cut_under_the_same_name`), Verus `restore_step` (baseline + 7 controls), and the shell gates `hold-private-rewind` and `restore-scales` with their mutants. Regenerate `census.tsv` and the persisted names.
  No test commits between the admission and the park. By reading: a covered receipt belongs to a restore that was shown, because it is written only over a fenced, committed record.
- `verify(shells): the Beacon of a quiet writer and the release of a lost restore are listed calls`: `python3 verification/rtdb/shell_gate.py log-calls standing change-feed` and `python3 verification/rtdb/shell_gate.py --selftest`. The rules match text: that `LostRestore::release` runs only after the key records the give-up is by reading.
- fix(adapter-server, cell): a hosted `Drop` or `Restore` needs the caller in the audience of the database it names. Coverage of the whole cell sufficed before, for any tenant's database. Nothing was compiled or run.
  Owes the build and tests of `rtdb-cell` and `rtdb-adapter-server` (new: `a_hosted_caller_drops_and_restores_only_a_database_of_its_own_audience`; changed: `confined_copy_checks_the_parent_even_when_both_births_name_the_same_exporter` takes its caller from a shared helper), and the shell gates `cell-lifecycle-requests`, `drop-deadline`, `authz-deny-by-default` and `lifecycle-receipts`.
  No shell rule binds the new check. `Fork`, `DiscardFork`, `Attach` and a splitting `SealTerminal` under coverage of the whole cell still ask for no audience.
- refactor(unit-store, erasure): a deletion answers with `retirement::Retired` and a keyring swap is sent through `publication::LandedSwaps`, and an erase attempt releases its upload claims on these two. Nothing was compiled, tested or proved.
  Owes the build and tests of `rtdb-unit-store` (changed: `provider_retirement_erases_closed_units_and_immutable_objects_and_refuses_a_register`), `rtdb-erase-ledger` and `rtdb-erasure` (changed: `skewed_rings_rebuild_above_the_highest_floor_and_recheck_a_raced_close`), and the shells `terminal-disposal`, `erase-retirement` and `page-successors` with their mutants.
- feat(cell,lineage,value,wire,adapter-api,adapter-server,pgwire)!: a fork whose child id is spent is refused as `ForkIdSpent`, for good. Nothing was compiled, elaborated, proved, generated or run.
  Owes the builds and tests of `rtdb-cell` (new: `a_refused_fork_is_final_only_when_nothing_can_bear_its_child_any_more`, `a_fork_retried_after_its_reservation_expired_learns_that_its_id_is_spent`), `rtdb-host` (new: `a_fork_of_a_closed_parent_is_refused_for_good_and_every_retry_says_so`), `rtdb-lineage`, `rtdb-value`, `rtdb-wire`, `rtdb-adapter-api`, `rtdb-adapter-server` and `rtdb-pgwire`, the elaboration of `RTDB.Erase.ForkRefusal`, and the gate `fork-discard-fence` with its mutants.
  Regenerate `tools/crate-graph/persisted-names.json` for `rtdb.multi/fork-id-spent`, `rtdb.error/conflict-fork-id-spent`, `Refusal.fork_id_spent=164`, `ERROR_KIND_CONFLICT_FORK_ID_SPENT=196` and the changed `LifecycleAct::PrepareFork`, and `census.tsv`.
  No test loses a reply between two processes. No model links `ForkRefusal` to the law of the lineage register.
- `fix(cli,identity-issuer): every command turns off core dumps first`: `cargo test -p rtdb-effects core_dumps`, the builds of `rtdb-cli`, `rtdb-identity-issuer`, `rtdb-host` and `rtdb-unit-store`, `python3 verification/rtdb/shell_gate.py plaintext-egress`. No test shows that Lambda lets the issuer set `PR_SET_DUMPABLE`. If it does not, the issuer does not start, so one start in a cell has to be seen before the release.
- fix(cell,reclaim,adapter-server)!: a hold decision that read a list of holds carries the fence position of the suspension it was taken over, and a drop under another suspension is refused (`drop_fence_step`). A position is compared only when it was read in the dropped database. Nothing was compiled, elaborated, proved or run.
  Owes Verus `reclaim_kernel_step` (1 new step, 1 new law, 1 new projection, 3 new controls), link `--area reclaim_kernel_step` (new `link_fence_code`, 2 new controls), the Lean build of `RTDB.Reclaim.Kernel` and `RTDB.Reclaim.UnreadDisposal` (3 new theorems), the builds and tests of `rtdb-reclaim`, `rtdb-cell-records` (new: `only_a_position_of_the_dropped_database_is_compared_with_its_fence`), `rtdb-cell` (changed: `a_drop_names_the_writer_that_the_suspension_froze`) and `rtdb-adapter-server`, and the shell gates `suspension` (1 changed and 1 new rule, 1 changed and 1 new mutant) and `tenure-fences` (1 changed rule).
  Regenerate `tools/crate-graph/persisted-names.json` and the wire bindings.
  Not shown: that the owner read the holds after the suspension. An owner that copies the fence into an older decision passes.
- fix(cell, log): a node in doubt about its segment keys tests them as it asks its successor to: it reads the stored key, then creates and deletes one (`own_keys_work`, `Log::probe_keys`). It only read the key before, so a node that could read but not create took back its own doubt, never moved the database and never told an operator. Nothing was compiled, tested or run, except the text scan of the shell rules.
  Owes the build and tests of `rtdb-log`, `rtdb-writer` and `rtdb-cell`, and the shell gate `membership` (new rule: `a node tests its own keys as it asks its successor to`) with its new mutant in `control_plane.py`. No test runs a node whose key home refuses only the create.
  The tests of one seat back off, 5, 10 and 20 s apart and then 35 s, and a node tests at most 64 seats every 5 s, so an outage of the key home does not bring every writer's test at once. Owes the two new unit tests of `key_watch.rs`. No test runs a node with more than 64 seats in doubt.
  Changed by it: a writer that owes a roll gets one key created and deleted at each test until the roll is done. After tests that worked, a failure can be seen up to 35 s later than before. A hot segment whose key is gone counts as a failed test and raises the alarm; before, it counted as read.
- fix(writer,cell,cell-due): a parked restore arms every timer it owes before its head is public, and the next due of a database finishes a restore that hides its head. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-writer` (new: `a_parked_restore_arms_its_first_row_expiry_before_its_head_is_public`), `rtdb-cell-due` (new: `a_restores_row_expiry_wakes_its_database_no_earlier_than_the_expiry`) and `rtdb-cell` (new: `a_due_finishes_the_restore_that_hides_its_head`), and the shell gates `deadline-copies`, `fired-row-dues`, `inherited-restore` and `hold-private-rewind` with their mutants.
  Open: a stop after the head is public and before the withdrawal leaves fired entries of undone fires in the pool's list until the order is repeated. Dues that do not read the head (erase, collection, receipt reclamation) settle nothing by themselves. No test restores a superseded reaction firing.
- refactor(erasure): collection releases upload claims on `Retired` or on `rooted::Rooted`, and refuses claims on another object. `puncture_then_delete` in the collection tests takes its sixth argument again, which 9b1682a63a left out. Nothing was compiled, tested or proved.
  Owes the build and tests of `rtdb-erasure` and the shells `shared-reach`, `reclaim-wiring`, `keyring-lease`, `reverse-birth` and `retained-trust-predecessor` with their mutants, two of which moved to laws on `collection/rooted.rs`.
- refactor(tx,writer,typed)!: a transaction record and a stored receipt no longer carry an extension. No code set one, and no replay could open a record with one. The codec law holds for the record that was encoded, not for every byte string, and for an entry that has sections after its batch. Nothing was compiled, proved or run.
  Ordinary records and receipts keep their bytes. A record or receipt that starts with a zero byte is refused as invalid, no longer as `RECORD_EXTENSION_UNSUPPORTED`.
  Owes the build and tests of `rtdb-tx`, `rtdb-typed`, `rtdb-writer`, `rtdb-adapter-server` and `rtdb-database` (new: `a_record_or_receipt_behind_a_zero_byte_is_refused`), Verus `codec` with the new control `the_last_section_is_taken_for_the_batch`, `receipt_visibility` and `receipt_lifetime`, and every shell gate that this commit changed, with its mutants. Regenerate `verification/rtdb/census.tsv`: it still names `transact/extension.rs`.
- proof(root_cover,system): a file record names one table, and `marks_follow` derives that a replaying node counts at least as much as flushed as the writer; it was assumed. `ReplayedRows` counts a row as let go only for a record that let it go, and names that rule and `reached` as premises. Nothing was proved or elaborated.
  Owes Verus `root_cover` with the controls `a_file_record_that_moves_another_table` and `two_nodes_that_file_different_tables`, and Lean on `RTDB.System.Multi.ReplayedRows`.
- fix(fold-persisted,erasure): one damaged root object no longer stops a search that another root answers, and it is never taken as absent. `newest_checkpoint`, `newest_object` and `newest_cold` pass over it with a warning and refuse when no other root answers, `root_images` keeps its place with the reason, a disposal counts it as stored, certifies nothing from it and retires it by its name, and an erase takes nothing from it as proved. A replay base and a durable point stay refused. `oldest_root_position` had no caller and is gone. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-fold-persisted` (new: `a_damaged_root_object_stops_no_search_that_another_root_answers`), `rtdb-erasure` and `rtdb-writer` (new: `a_root_cut_right_after_a_restore_names_the_restores_own_packet`), and the shell gates `reverse-birth`, `reclaim-wiring`, `retained-trust-predecessor` and `checkpoint-made` with their mutants.
  No test runs a disposal or an erase over a damaged root object; the rule `coverage is CertifiedGenerations::project over the stored roots and sealed packs` only matches the text. A damaged root of a live database holds an erase of it until the object is replaced or collected.
- fix(cell): a terminal seal and a fork end a restore that another caller left pending before they read the head. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-cell` (new: `a_terminal_seal_and_a_fork_settle_the_restore_another_caller_left`) and the shell gate `hold-private-rewind` with its mutants.
  A repeat of a prepared fork now waits for the parent's restore too, also when its image is already stored.
- verify(compose): B1 link gap 1, arm by arm. `Compose.ProductionSteps`: the deployed RTDB as the machine of its production steps (keeper, seat by `seat_step`, cut by `cut_next`, writer gated by its seat, ledger, object, crash, restart) realizes the model (`realizes`), `productionRun` is Bijection's run built from them, `serving_running` (a seat serves only on a running process); controls `unseated_submit_refused`, `begin_in_flight_refused`. Links `seat_machine` `production_seat_step`, `cut_action` `production_cut_step`. Nothing was elaborated.
  Owes `lake build RTDB.System.Compose.ProductionSteps RTDB.System.Compose`, link `seat_machine` and `cut_action`. Risks: `cases` over `Moves` with `@`-patterns and `dsimp only` on structure-update projections in `quiet_step`; `rfl` for `applyCommand_nodes` through the pair `let`. Open: the writer arm's `Writer.Session.step` has no linked Rust function.
- refactor(typed): the owner of a table follows from what its name says by one checked decision, and the engine's schemas are listed once.
  Nothing was compiled, tested, proved or generated.
  Owes `cargo test --locked -p rtdb-value -p rtdb-typed -p rtdb-tx`, Verus area `client_write` with its new law and two new controls, and the shell mutants of `erased-units`, `bound-judge` and `system-xact`.
- proof(system): a page hides the erases through the mark that its reader read, and `RTDB.System.CommittedRead` says so. It said that the page hides every erase the server folded, which production does not do between the commit of an erase and its mark. Nothing was elaborated.
  Owes the elaboration of `RTDB.System.CommittedRead`, and the absence of `sorryAx` in its printed axioms.
- fix(cell,cell-records): each leaving of a pool writes the segment hold anew (`PoolSegmentHold` is `CasThenDelete`), and `release_pool_segments` deletes only the hold that `held_pool_segments` read before the pool was found empty. Lean `RTDB.Erase.JudgedDelete` states the rule. Nothing was compiled, elaborated or run.
  Owes the build and tests of `rtdb-cell-records` (new: `a_stopped_release_does_not_end_the_hold_of_a_later_leaving`), `rtdb-cell` and `rtdb-host`, the Lean build of `RTDB.Erase`, and the inventory and census checks.
- fix(writer): the word that a restore was given up names no segment, so a declared loss can also give up a later segment of the same restore. Before, a writer that still ran could reserve a second one, and if that one lost its keepers too, no call could store its word again and the head stayed hidden. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-writer` (changed: `a_restore_that_was_given_up_is_never_finished_from_its_record`) and `rtdb-cell` (changed: `a_move_that_can_still_be_made_is_not_refused`), and the Lean build of `RTDB.System.PrivateRestore` (new: `release_keeps`, `given_up_restore_keeps`, `given_up_restore_keeps_answers`; risk: `NativeRun.dress` must unfold where `Cancelled.keeps` uses `inRun`).
  Stored format changed: the word under a restore's receipt key. Premises by reading: a restore is answered only after its exposure, and its receipt comes before any evidence by position.
- verify(log): a fresh read joins no round that was sent before it asked, by one checked decision.
  Nothing was compiled, tested, proved or generated.
  Owes `cargo test --locked -p rtdb-log -p rtdb-writer`, Verus area `fresh_cut` with its new function, law and two controls, and the shell mutants of `certified-read-index`.
- fix(history): evidence of a read or a change page exactly at the version of a database's birth record opens at the client. The server sent that frame as a record, and `SealedFrame::decode` and `open` refused every birth header, while the server's own check and `WriterSegment::open_frame` opened it. `open` now takes a birth at the start of its segment, for its own version only. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-history` (changed: `writer_receipts_open_the_birth_and_agree_with_continuing_certificates`), `rtdb-adapter-api` and `rtdb-adapter-server` (new: `a_birth_record_is_the_frame_of_its_own_version_and_of_no_other`), and the shell gate `cut-verifier` with its mutants.
  No test reads that version from a running node. Clients take the fix with their next pin of RTDB.
- `verify(feed): times do not fall along the version line`: Verus `feed_delivery` (`a_batch_joins_the_line`, `a_later_batch_is_no_older`, `an_admitted_cursor_has_every_later_version` changed, 1 new control) and `segment_boundary` (`a_group_continues_the_line`, 1 new control), and every area that reads `value/src/position/key.rs`, which has the new spec `rises`; the Lean build of `RTDB.Read.FeedPage`; `census.tsv`. No production code changed.
  By reading: `recorded_time` answers the last applied batch at or below a version, and a fork, an import and a new root continue the line of their source. No law relates the line of another owner to Home's.

- **A birth reference keeps no page (2026-12-22, unrun).** The collector kept the index pages of a birth catalog as long as the reference stood, also after the child had a root of its own. They now go with the last root that names them. A page that is gone is a gap in the walk of a birth, so the collector asks the child, and a disposed leaf is released on the answer of the catalog's owner.
  Owes Lean on `Reclaim.SharedReach`, `Erase.ReverseBirth` and `System.KeptImage`, whose statements changed; the shell rules `reverse-birth` and `reclaim-wiring` with their mutants; the tests of `rtdb-reclaim` (`a_birth_page_goes_once_the_child_has_a_root_of_its_own`, `a_leaf_is_released_only_when_its_owner_answers_for_every_kept_object`) and `rtdb-erasure` (`an_owner_answers_by_its_roots_and_by_its_open_records`, `a_birth_catalog_without_its_page_is_a_gap_and_a_current_root_without_it_refuses`, `a_born_child_that_lost_its_records_still_protects_its_birth_root`); and the erasure suite, whose `c14_4` now bears its forks whole.
  By reading: that an owner's record precedes the root that drops its objects and stays open while a member reads one of them; that a restore reads the birth root only while the database has published none; that the owner outlives the leaf.
  Not measured: once its pages are gone, a birth catalog filters nothing. Each candidate of a parent with 1,000 rooted branches then costs up to 1,000 member projections and at least 1,000 root walks, and the pass caches the names of 16 roots. A pass with 100 candidates walks about 100,000 roots, where a birth catalog that all branches share needed one walk for each object that they do not share.
  The cost is candidates times roots as soon as the roots no longer fit the cache, so from about 16 branches with a root of their own. By estimate it becomes a trouble at about 100 branches: a pass with 100 candidates then walks about 10,000 roots. The repair is one walk of each root for the whole set of candidates of a pass. Its answer must still be read after each of them was recorded for removal.
  Closed by fix(lineage, cell): an attempt that stalled past the deadline of its fork edge could store its birth object after the parent let the files go.
- proof(log): the signatures of a commit proof say the truth of the log, derived from Logkeeper's contracts.
  Nothing was compiled or proved.
  Owes the Lean build of `RTDB.Log.CommitEvidence` (its `Faithful` changed) and of the new `RTDB.Log.SignedCommits` against the Logkeeper pin of `verification/rtdb/lakefile.lean`.
- verify(writer,tx,log): a confirmed read is a value that only `confirm` and `leased` form. A read index, a planned head and a recorded receipt take it and ask it again of the prefix that they read. The end of a log that gives receipt evidence is the answer of a round, no longer a number.
  Nothing was compiled, tested, proved or generated.
  Owes `cargo test --locked -p rtdb-log -p rtdb-tx -p rtdb-writer`, Verus areas `fresh_cut` (new mounts, one new law, one new control, four changed) and `receipt_evidence` (new mount, `of_read`, two new controls), link area `receipt_evidence`, and the shell mutants of `certified-read-index`, `multi-replay`, `view-cache`, `page-successors`, `seat-roll`, `erased-units` and `decision-lookup`.
- verify(tx,typed): the walk of an `unchanged` guard over a row's history is `judge_step::Walk`, which holds the split itself, a table without valid time takes `moved_images` like one with it, and Verus states that a condition is the fold of its guards. Nothing was compiled, proved, tested or run.
  Owes the builds and tests of `rtdb-typed` and `rtdb-tx`, the Verus area `adapter_submit_judge` with the control `an_event_of_the_basis_follows_an_edit`, and the shell `adapter-judge-step` with its mutants.
- feat(fold-persisted, erasure): a replaced census declaration leaves the head and its roots as the read floor passes the edit that replaced it, so an operator edits the register once. Nothing was compiled, tested, proved or generated.
  Owes the build and tests of `rtdb-fold-persisted` (new: `a_replaced_declaration_leaves_once_the_floor_passed_the_edit_that_replaced_it`), `rtdb-tx`, `rtdb-erasure` and `rtdb-writer` (new: `one_register_edit_ends_the_wait_of_an_erase_once_the_history_floor_passed_it`), the Lean build of `RTDB.Erase.DeclarationHistory`, the shell gates `deadline-copies` with four new rules and five new mutants and `expiry-folded-total`, and `census.tsv`.
- verify(typed): `Filter::pinned_ids` takes the ids of a test from `filter::meaning::named_ids`, and Verus states that a row that a filter selects has an id that each pinning test of its conjunction names. Nothing was compiled, proved, tested or run.
  Owes the build and tests of `rtdb-typed`, the Verus area `filter_meaning` with the control `an_id_is_left_out`, and the shell `row-filter` with its mutants.
- fix(lineage): `refuse_birth` looks for a stored root in the whole `db/<database>/roots` (`Passthrough::roots`). It listed position 0 only, so a fork whose birth root was collected and whose lineage register was lost was refused as unborn, and its reference and birth record were removed. Nothing was compiled, tested or proved.
  Owes the build and tests of `rtdb-unit-store` and `rtdb-lineage` (new: `a_fork_whose_birth_root_was_collected_is_told_by_a_later_root`).
- **The work of a quiet member starts a day before the alert (2026-12-22, unrun).** The first visit that woke a parked member for an erase was also the first that raised the incident, so an alert came even where the wake was all that it took. A review now drives the member from a day before the deadline margin.
  Owes the build and tests of `rtdb-erasure` (new: `a_review_stops_at_the_start_of_the_work_before_it_stops_at_the_page`), `rtdb-cell` and the erasure suite of `rtdb-writer` (changed: `frames_still_held_at_the_deadline_margin_raise_an_incident_and_stay_owed`); Lean `Erase.Deadline`; Verus area `erase_deadline` with its new control; link area `erase_review` with its new control; and the rules of `deadline-copies`.
  Cost: a member that a wake does not settle is woken at each review, so about once an hour for that day. No test drives a node through the day.
- verify(typed)!: the typed join expression's `Int64` divide refuses a zero divisor (`ScalarError::ByZero`, maintained `Refusal::ByZero`) through verified `division::quotient`, and DATE_BIN's whole strides divide through it too (fa43940aef). Nothing was compiled or run.
  Owes `cargo test -p rtdb-typed` (`int64_division_by_zero_is_refused_and_min_over_neg_one_overflows`, maintained relational) and `-p rtdb-lang` (DATE_BIN), Verus `division` with its two new callers.
- verify(query): percentiles read their rows exactly. New verified `rtdb_value::percentile` (`fraction` reads a binary64 fraction as `significand / 2^shift`; `discrete`, `continuous` decide in integers) replaces `percentile_ranks`' float rank arithmetic; Lean `Aggregates.discreteRanks`/`continuousRanks` with existence, uniqueness, within-rows and two controls; link area `percentile`. Nothing was compiled, elaborated or run.
  Owes `lake build RTDB.Query.Aggregates`, Verus `percentile` (3 controls), link `--area percentile` (2 controls), `cargo test -p rtdb-query-operators` (percentile page tests) and `-p rtdb-sql`/`-p rtdb-query` (`percentiles.rs`). Risks: vstd `lemma_u128_shl_is_mul(1, shift)` and the `pow2` bounds in `beyond_u128`/`within_u128`; `nonlinear_arith` for `r < count` and `l <= positions`; Lean `omega` over the `* whole` atoms and `decide` on the unfolded controls.
- verify(typed): a columnar page is filtered by `filter::mask::masked` over the kernels of `filter/kernels.rs`, and Verus states that it selects the rows that `Filter::matches` selects. `read/primary.rs` has no evaluator of its own. Nothing was compiled, proved, tested or run.
  Owes the build and tests of `rtdb-typed`, the Verus area `filter_meaning` with the controls `a_page_keeps_a_null_outside_a_list` and `a_page_negates_a_conjunction_term_by_term`, the area `change_reach` with `a_negated_order_drops_a_tie`, and the shell `row-filter` with its mutants. The proofs of `within` and `joined` are the ones most likely to need a hint.
- fix(erasure): a page of a birth catalog that lost its key and is still stored is a gap in the walk of that catalog, like one that is gone. The final retirement of a dropped parent punctures a page before it deletes it. A pass that stopped between the two could never read past the page again, so the parent's disposal and the collection of its forks stood still. Nothing was compiled, tested or proved.
  Owes the build and tests of `rtdb-erasure` (extended: `a_birth_catalog_without_its_page_is_a_gap_and_a_current_root_without_it_refuses`) and the shell `reverse-birth` with its mutants.
- feat(log,writer,cell-due,cell)!: a parked restore arms a due of its own before it marks the head, and that due finishes the restore or takes it back. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-log` (new: `a_mark_never_lands_after_the_due_that_found_none`), `rtdb-cell-due` (new: `a_restores_due_stands_until_the_restore_is_settled`), `rtdb-writer` (changed: `a_parked_restore_arms_its_first_row_expiry_before_its_head_is_public`) and `rtdb-cell` (changed: `a_due_finishes_the_restore_that_hides_its_head`), and the shell gates `hold-private-rewind` (4 new rules with mutants), `scoped-delivery`, `scoped-head-cas`, `suspension`, `log-calls` and `pool-due-move`.
  Regenerate `tools/crate-graph/persisted-names.json` and `verification/rtdb/census.tsv`.
  No test stops a process between the mark and the append and lets only the new due run. No model has the order of read, arm, mark, claim and second write; it is argued in the documentation and matched as text.
- **A lost masking mark that nobody can decide is reported once (2026-12-22, unrun).** Every attempt of every writer stored the incident again and raised the metric again. The record now answers whether it says anything new, and only then the metric rises. The alert looks back over a day, because one rise is all there is.
  The way out for a person is written in `dev/architecture/erasure.md`: put the lost entry back, and the next writer decides by itself, or drop the database. By reading, not tried: that an entry put back with its own bytes makes `LostMark::proved` answer.
  Owes the build and tests of `rtdb-lineage` (changed: `a_lost_mark_is_on_record_with_what_its_writer_made_of_it`) and `rtdb-writer` (new: `a_loss_that_no_writer_can_decide_is_counted_once_and_ends_when_the_entry_is_back`), the rule of `placed-erase-receipt`, and a load of the alert file.
- **Each writer reports an undecided lost mark once (2026-12-22, unrun).** The record was stored before the count, and the count lives in the process. A process that stopped in between left a record that silenced every later writer, so no alert ever came. The same loss after a repair was silent too, when no writer had opened in between.
  Owes the build and tests of `rtdb-lineage` (changed: `a_lost_mark_is_on_record_with_what_its_writer_made_of_it`) and `rtdb-writer`, and a load of the alert file. No test stops a process between the record and the count, or opens a second writer over an undecided loss.
- fix(cell): a node that drains or whose certificate runs out hands a database over also when it cannot use its segment keys. Before, the ordinary move failed, the seat stayed and the database had no writer from the stop until the failover after `q`. Now the node tests its keys, asks the successor for the proof, tests them again and moves on that proof (`Mover::leave_without_key`), without the 35 s that a node that stays waits first. Nothing was compiled, tested or run, except the text scan of the shell rules.
  Owes the build and tests of `rtdb-writer` and `rtdb-cell` (new: `a_leaving_node_asks_at_once_and_still_moves_only_on_a_proof_and_its_own_failed_test`), and the shell gate `membership` (1 new rule) with its three new mutants in `control_plane.py`. No test drains a node whose key home refuses it.
  Not covered: a key home that hangs instead of refusing. The ordinary move of one database can then take up to 30 s before the second attempt begins, and the drain ends after 80 s, so the databases that it did not reach fail over after `q` as before.
- `verify(feed): a history has every version from the floor on`: Verus `iid_block` (new `selection_meets`, `intervals_meet`, laws IID-BLOCK-4 and 5, 2 new controls) and `compaction_step` (new `a_version_from_the_floor_on_stays`, 1 new control); the Lean builds of `RTDB.Read.MaintenanceStep` and `RTDB.Read.FileReach`; four new rules of the shell `sealed-changes` with their mutants; the tests of `rtdb-format` (new: `a_selection_meets_what_a_scan_of_its_ids_does`), `rtdb-maintenance` and `rtdb-fold-persisted`; `census.tsv`. Nothing was compiled, proved, run or measured.
  `EventSelection::meets` now takes the two verified searches instead of `partition_point`. It runs once for each row of a page, and its cost was not measured.
  By reading: the bounds that a file, a branch and a page record enclose their rows, `merge_routes` leaves disjoint intervals, the history floor never falls, no job drops a file except by a rewrite, and each batch has a key of its own that no erase names.
- fix(log)!: pin Logkeeper f1a34555, whose keepers check the fence quorum of a repair. Nothing was compiled, elaborated, tested, proved or generated.
  Owes the builds of every crate that names Logkeeper, the tests of `rtdb-log` and `rtdb-writer` (the test writers of both take the new `start` argument), the Lean estate over the new pin, and the shell gates `seat-roll`, `append-witness`, `suspension`, `decision-lookup` and `hold-private-rewind` with their mutants.
  The keeper wire goes from 0xCE to 0xCD, so nodes and keepers of a cell move together.
  A passing test does not show that every keeper of a deployed cell runs this revision.
- verify(value, fold-core, erase-ledger): the check of an erase acknowledgement is `lapse::before_reserve` and the reuse of a held erase ledger is `masking_mark::decision::is_held`, each with a contract and a link to Lean. Nothing was compiled, tested, proved or generated.
  Owes the build and tests of `rtdb-value`, `rtdb-fold-core` (changed: `an_acknowledgement_bound_past_the_timestamp_range_refuses`), `rtdb-erase-ledger` and `rtdb-writer`, the Lean build of `RTDB.Erase.HeldLedger`, Verus areas `receipt_lifetime` (two functions, two controls), `segment_collection` (mounts the same file) and `erase_mark` (one function, one control), link areas `erase_acknowledgement` and `held_ledger` with two controls each, the shell gate `captured-erasure` with its mutants, and `census.tsv`.
- verify(value): the steps of `ExactSum` and `LinearSum` moved to `exact_sum/state.rs` with a Verus contract: a state stands for the signed contributors that it took, whatever their order and their merges. Nothing was compiled, proved, tested or run.
  Owes the build and tests of `rtdb-value`, `rtdb-typed` and `rtdb-query-operators`, and the new Verus area `exact_sum` with its controls `a_merge_forgets_its_doubles`, `a_carry_is_dropped`, `a_retraction_adds` and `a_count_is_not_weighted`. The bit-vector steps of `widened` and the loop of `shift_in` are the ones most likely to need a hint. A benchmark of a sum of doubles is owed too: the limb loop is written anew.
- docs(cli,control-plane): what an operator does after a restore that gave no answer, and what they see while its due keeps failing. Nothing was compiled or run.
  Read in the code, not tried: `restore_points` answers `rtdb.multi/log-refused-busy` while a restore hides the head, and a landed restore moves `last_commit`.
  Open: no metric or alert says that a due has failed for long. `DueRunner::failures` counts them by kind and has no caller outside its tests.
- fix(row-deadlines,cell,erasure): the deadline index is named by cell and database (`INDEX_PAGES`), and no more by pool, so the end of a pool move deletes no index. A destination arms the timers and fired entries of a moved database only after it adopted the head. The whole index is deleted only with an `UnreadHead`, and an ended database is listed once more `REQUEST_IN_FLIGHT` after its key leases. Lean `RTDB.Erase.MovedCopies` and the extended `RTDB.Erase.DeadlineSweep` state the rules. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-store`, `rtdb-log`, `rtdb-row-deadlines`, `rtdb-cell-records`, `rtdb-cell-due`, `rtdb-writer`, `rtdb-erasure`, `rtdb-fold-persisted`, `rtdb-cell`, `rtdb-adapter-server` and `rtdb-host`. Changed: the move test and the review test in `row_deadline_tests.rs`, `trimming_keeps_the_floor_anchor_and_the_retained_checkpoint_roots`. Owes both Lean modules, the shell gates `row-deadline-move`, `pool-due-move`, `deadline-copies`, `fired-row-dues`, `terminal-successor`, `owner-mask-fence`, `birth-deadlines`, `disposal-tombstone`, `terminal-disposal`, `shard-due-route` and `pending-dues-scope` with their mutants, and the Verus areas that read a changed file.
  A cutover starts from empty registers. A deployment that keeps its register bucket has to delete the objects under `due/<pool>/row-deadlines/` in that reset, because no code reads or lists them any more and they hold row keys.
  No test suspends a stager across a second move, or a writer between its head read and its page.
- fix(cell): a hosted caller suspends a database, reads its suspension and resumes it with Recover and in the database's audience, and resumes only what its own order began (`SuspensionId.began_by`, `ResumeRequest.suspension_retry_key`). Nothing was compiled, generated, proved, tested or run.
  Owes the build of every crate that names `SuspensionId`, `LifecycleRequest::{Suspend, Resume}` or `ResumeRequest`, the protobuf code for the new field, and the tests of `rtdb-trust`, `rtdb-cell-records`, `rtdb-cell` (new: `a_caller_resumes_only_the_suspension_that_its_own_order_began`, `a_resume_of_a_retired_epoch_is_gone_under_a_later_suspension`) and `rtdb-adapter-server` (new: `a_hosted_caller_suspends_and_resumes_only_a_database_of_its_own_audience_under_recover`).
  Owes the Verus areas `lifecycle_access` (new, three controls) and `restore_step` (four new controls), the Lean module `RTDB.Cell.HostedSuspension`, and the shells `lifecycle-receipts` and `suspension` with their mutants.
  No test drives the three verbs as the configured operator through a listener.
- fix(cell,cell-records)!: the act that settled a head whose move the route had released is gone, because no run leaves such a head and a stale read let it send a route back to a pool that had passed the database on. A source mark that another control finished first answers done. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-cell-records` and `rtdb-cell` (new: `a_stopped_move_is_finished_once_when_its_client_comes_back_during_the_recovery`; changed: `a_move_whose_control_process_stopped_is_finished_without_its_client`), Lean `RTDB.System.Multi.MoveStates`, `RTDB.System.Multi.Succession` and `RTDB.Cell.Standing`, Verus `seat_ownership` with its laws `a_quarantine_alone_never_refuses_a_move` and `a_retired_move_stays_refused` and the control `quarantine_refuses_a_move`, the link `seat_ownership` with `link_move_refusal` and the control `quarantine_alone_refuses`, and the shell gates `route-journal` (2 new rules, 2 changed) and `pool-due-move` (1 changed) with their mutants.
  The steps of `MoveStates` restate the code by reading; only `moveRefusal` is linked. The new test takes turns at each act and not inside one, so it does not reach two marks between one read of the head and its write.
- verify(typed): a maintained ranked window places each entry through the verified `window_step::place` and answers only when `window_step::certified` says so. The seed and the batches share one path, and the flag `complete` is gone: a window without a cutoff is complete. Nothing was compiled, proved, tested or run.
  Owes the build and tests of `rtdb-typed` (`maintained::top_k` and its callers), the new Verus area `ranked_window` with its three controls, and the shell `ranked-window`.
- fix(erasure, fold-persisted, reclaim): a damaged root object of a live database stops no collection pass, goes by its name under a later root that opens, and is stored again by the wake of a parked database. Nothing was compiled, tested, proved or generated.
  Owes the builds and tests of `rtdb-reclaim` (new: `a_damaged_root_object_goes_only_under_a_later_root_that_opens`), `rtdb-fold-persisted`, `rtdb-erasure` (changed: `a_damaged_object_of_a_released_root_stops_no_pass`), `rtdb-cell` and `rtdb-writer` (new in `erasure_suite`: `a_disposal_over_damaged_root_objects_waits_for_certification_and_then_retires_them`, `an_erase_does_not_wait_for_a_damaged_root_object_that_a_later_root_replaced`, `an_erase_over_a_parked_database_with_every_root_object_damaged_ends_with_a_wake`), and the shell gates `reverse-birth`, `reclaim-wiring`, `retained-trust-predecessor`, `lost-roots` and `checkpoint-made` with their mutants.
  Open: no law states that a root's version and time are at most those of the next root (`superseded_damaged` rests on it).
- proof(erase): `RTDB.Erase.HeldTurns` states that a member that retired its images for an erase holds no turn, in a kept or a later root, that names what was read before the erase. A cell test fires the due of a typed erase through `destroy_frames`. Nothing was compiled, tested, proved or generated.
  Owes the Lean build of `RTDB.Erase.HeldTurns`, the test of `rtdb-cell` (new: `the_due_of_a_typed_erase_is_done_only_once_the_frames_and_images_of_its_member_are_gone`), and the shell gate `deadline-copies` with two new rules and four new mutants.
- verify(typed): `maintained/window.rs` holds the two maps of a ranked window, and Verus states that `retract` and `offer` keep it the window of its source. An entry is measured once, when it is offered, and its bytes stay beside its row. Nothing was compiled, proved, tested or run.
  Owes the build and tests of `rtdb-typed` (`maintained::top_k`), the Verus area `ranked_window` with its four controls (they replace the three of 83487d6624), and the shell `ranked-window`. The proof of `offer` is the one most likely to need a hint.
- `verify(feed): a history floor never falls, and only a rewrite drops a file`: Verus `compaction_step` (new source `floor_step.rs`, laws `the_floor_never_falls` and `no_rewrite_dropped_from_the_floor_on`, 4 new controls); seven new blocks of the shell `sealed-changes` with their mutants; the builds and tests of `rtdb-catalog`, `rtdb-fold-persisted` (new: `an_image_records_the_floor_raised_since_the_last_one`) and `rtdb-writer`; `census.tsv`. Nothing was compiled, proved or run.
  `TableTries::holds` now answers true only when the warm files of the table are listed, so a table with a cold archive is loaded before a read. The cold tier is off, so no test of a running cell covers it.
  By reading: `compose_merge` carries the giver's floor and not its reclaimed bound (`reclaimed_through`). Only tests call it.
- refactor(tx): a decision that appends takes the lookup that found its key free, as a value. Nothing was compiled, tested, proved or generated.
  Owes the build and tests of `rtdb-tx` and `rtdb-writer`, the Lean build of `RTDB.System` (comments only), and the shell gates `decision-lookup`, `anchored-receipts`, `window-pending`, `native-decisions`, `ordered-principal-revocations`, `tenure-fences`, `timed-global`, `authz-ordered-admission` and `authz-firing-gate` with their mutants.
  The compiler must accept `prepare` for every view lifetime. If it does not, the brand of `Vacant` is what to look at.
  Not shown by a type: that a decision moved to a later position still has a free key. `decision-lookup` binds it by text.
- fix(lineage, fold-persisted, cell, erasure): a fork edge goes only after the birth behind it is settled. The register of the child decides the birth once: borne, after a root object is stored (`confirm_birth`), or refused for good when the deadline of the edge has passed (`settle_birth`). Only that decision makes the `SettledBirth` that `drop_edge` takes. An attempt that failed no longer closes its edge, because its put may still land; the timer of the edge and the parent's collection settle it. A retry reports a fork from the register (`born_object`) and no longer from the object alone. An expired edge that cannot be settled stays open and raises an incident. The law is `RTDB.System.Compose.BornFork.a_reported_fork_keeps_its_files`, with a control for an edge that closes on failure or on time alone and one for a late object that is taken for a birth. Nothing was compiled, tested, elaborated or proved.
  Changed for callers: a fork whose attempts failed, and that nobody retried for seven minutes, can no longer be born under the same child id. `ForkEdge.loss` exempts the successor of a declared loss, whose retry keeps its id.
  Owes the build and tests of `rtdb-lineage`, `rtdb-fold-persisted`, `rtdb-erasure`, `rtdb-writer`, `rtdb-cell` and `rtdb-host` (new: `a_birth_is_decided_once`, `an_edge_goes_only_after_its_birth_is_settled_and_a_late_root_object_makes_nothing`, `no_deadline_refuses_the_successor_of_a_declared_loss`), the elaboration of `RTDB.System.Compose.BornFork`, Verus `lineage_membership` with its changed control and two new ones, the shell gates `lineage-register`, `reverse-birth`, `shard-lifecycle-guard` and `fork-discard-fence` with their mutants, the census, and `tools/crate-graph/persisted-names.json` for `Lineage.birth`, `Fate` and `ForkEdge.loss`.
  Closed by fix(reclaim, erasure): a pass could read the child before its parent. No test lands a real put after the timer.
- feat(cell,cell-due,host): a restore that stays unfinished for an hour alerts with its age and the last error (`rtdb_restore_unfinished_total`, `RtdbRestoreUnfinished`). Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-cell-due`, `rtdb-cell` (changed: `a_due_finishes_the_restore_that_hides_its_head`), `rtdb-adapter-server` and `rtdb-host`, and the shell gate `hold-private-rewind` (1 new rule with 2 mutants). No rule engine read the alert.
- verify(system): `RTDB.System.DurableWrites` derives `RecoveredState.Stored` from what each durable write checked at its own instant (`Writes.stored`), and `recovered_from_writes` is recovery after any crash from those writes. `RecoveredState.from_page` takes a replayed record from Logkeeper's `ReadCalls.page_read`, and the constructor `FromLog.sealed`, which assumed its own conclusion and which no replay uses, is gone. Nothing was elaborated.
  Owes `lake build RTDB.System.RecoveredState RTDB.System.OneRun RTDB.System.DurableWrites RTDB.System.OneRunWitness` with their `#print axioms`, `check_inventory.py`, and the build of `rtdb-format` and of the crates that compile `cell/lifecycle.proto` (comments only).
  Open: no link ties `Writes` to the Rust code. That a replay reads only through `SegmentLog::page` is read from the source.
- test(erase): a reaction that never consumes its wake keeps an erase pending until its enrollment is withdrawn, and a section beside a version that a fork ended before its mask is punctured. Both run typed erases on hosted databases. Nothing was compiled, tested, proved or generated.
  Owes the tests of `rtdb-cell` (new: `a_wake_that_is_never_consumed_keeps_an_erase_pending_until_its_enrollment_is_withdrawn`) and of `rtdb-writer` (new: `a_section_beside_a_version_that_a_fork_ended_before_its_mask_is_punctured`), and the shell gate `deadline-copies` with its new mutants.
- verify(value)!: the total and the mean of an exact sum are the exact value rounded once, stated against every finite double. The choice of the part that answers, the limbs' rounding, the ratio and the digits of the text are functions of `exact_sum/` that Verus reads. `round_ratio_to_f64` is gone, and `decimal_mean` rounds through `ratio.rs`. Nothing was compiled, proved, tested or run.
  Owes the build and tests of `rtdb-value`, `rtdb-typed` and `rtdb-query-operators`, and the Verus area `exact_sum` with its eight controls. The proofs of `window`, `odd_part` and `rounded_ratio` are the ones most likely to need a hint. A benchmark of `SUM` and `AVG` over doubles with many groups is owed: a ratio now shifts both sides, and the highest bit is found in six steps.
- fix(cell-due,erasure,cell): a late stager clears what the head does not name, a late finisher removes only what its own move left, and an index goes whole only on a record that nothing reads the database again. New `SelectedMove`, `NamedCopies` and `CopyBasis`; `UnreadHead` comes from a `LogEnded`, a `DisposalSettled` or the `FinalRetirement` of a declared loss, and no more from a head. Lean `RTDB.Erase.MovedCopies` has three more laws with one control each. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-log`, `rtdb-row-deadlines`, `rtdb-reclaim-ledger`, `rtdb-cell-due`, `rtdb-writer`, `rtdb-erasure` and `rtdb-cell`. Changed: the move test and the review test in `row_deadline_tests.rs`, and `a_pool_move_copies_one_occurrence_and_waits_out_a_source_claim`. Owes the Lean module, and the shells `deadline-copies`, `pool-due-move`, `row-deadline-move`, `route-journal`, `owner-mask-fence`, `disposal-tombstone` and `terminal-disposal` with their mutants.
  A stager that stops for ever after its write leaves its last copy, and a discharge that runs in another pool than the End does not see a late timer there. Neither copy names a row since the deadline index is sealed.
- proof(standing): `RTDB.Cell.Standing` has the restore event. Nothing was elaborated or run.
  Owes `lake build` of `RTDB.Cell.Standing`, `StandingActs` and `System.Multi.ServingAuthority`, and the shell gate `standing` (1 new rule with 1 mutant). `a_suspension_keeps_its_identity` now excludes the restore.
- fix(erasure): a pass warns with the child's id when it keeps a catalog for a born child that lost its lineage register and its birth record. Nothing was compiled or run.
  Owes the build of `rtdb-erasure`. The warning is written each time the list of protected roots is read, so more than once in a pass that retires several roots. No test reads it.
- feat(cell,adapter-server): `FiredDeadlines` with `one_per_database` lists the first fired, unclaimed deadline of each database that has one, of any table and purpose. Nothing was compiled, generated, tested, proved or run.
  Owes the protobuf code for `FiredDeadlinesRequest.one_per_database = 9` and a new `tools/crate-graph/persisted-names.json`, the builds of every crate that builds a `FiredDeadlinesRequest`, and the tests of `rtdb-store` (new: `listing_directories_names_each_once_however_many_keys_it_holds`), `rtdb-cell-due` (new: `the_databases_with_a_fire_are_walked_once_each_whatever_they_hold`, `a_database_position_names_only_its_own_form`), `rtdb-cell` (new: `a_withheld_due_ends_the_page_where_the_walk_goes_on`; extended: `the_pool_lists_fired_unclaimed_deadlines_by_table_purpose_and_prefix_until_claimed_or_rearmed`) and `rtdb-adapter-server` (extended: `fired_deadline_prefix_pages_skip_unreadable_tables_before_counting_or_resuming`, `a_fired_deadline_page_names_its_pool_table_and_one_purpose_and_at_most_128_dues`, `fired_deadline_continuations_bind_the_cell_pool_and_selection`).
  Owes the shell gates `fired-row-dues` (3 new rules with 4 mutants) and `shard-holder-reads`.
  By reading: the index entry stands before a fire, a restore, a fork or a pool move lets anybody claim it, and goes only after it ended (`rtdb_cell_due::fired_dues`). No model joins the walk to that order, and no test stops a birth or a move between its head and its entries.
  Open: a page reads all names under `db/`, 1000 in one store request, so a pool with very many unclaimed fires pays that listing for each page. No test damages one database of a page: by reading, `clear_deadlines` now leaves it out with a warning, where it refused the whole page.
- verify(fold,replay): closure row 3, the catalog match is an `Admission` field. Lean `PublicationStep.Admission.imageMatches` (read as `CheckpointReadback.sameImage` of the installed image's top and fold digests against the publication's), `read_admits` with the two digest equalities, control `other_image_refused`. `admit_image` checks the match once on the image it installs (the existing root's or the built one; the built one is checked twice, once inside `for_publication`); boundary-basis rule rebound. Nothing was compiled, elaborated or run.
  Owes lake build RTDB.System.Multi.PublicationStep (and its importers PublicationCycle, link area fold, Bijection SpineServed), cargo check -p rtdb-tx, shell gate boundary-basis.
- docs(trace): closure rows 5 and 6. Row 5's codec round trip is the Verus `codec` law `a_record_is_read_back` as 6111c418f4 restated it (owed there: Verus `codec`); row 6 scoped: the seat's opened-base evidence is an `Opened<ColdRoot>` taken by `Committed::from_cold`, and an encoder number derived from the fold needs a generator. Text only.
- prove(read): `CommittedRead.Store` is born with the rows of the cut of its birth, and `Store.fork` gives a fork its parent's rows there. A reader hides what the databases before this one in its chain erased (`hidden`). Lean was not run.
  Owes `lake build RTDB.System.CommittedRead` with the new control `a_fork_without_the_parents_erases_shows_one`. `Store.on` and `Store.wider` are the inductions most likely to need a hint.
- `verify(read): no bound of a file, a branch or a page hides a row`: the new Verus area `iid_bounds` with its 7 controls, and `iid_block` and `iid_partition` again; five new blocks of the shell `sealed-changes` with their mutants; the builds and tests of `rtdb-format` (new: `the_ends_of_a_path_hold_what_follows_it_and_nothing_beside_it`, `a_page_is_refused_when_one_row_stands_elsewhere`, `a_file_with_a_row_that_no_reader_would_find_is_refused`), `rtdb-writer`, `rtdb-maintenance` and `rtdb-fold-persisted`; `census.tsv`. Nothing was compiled, proved, run or measured.
  A flush and a merge now refuse a file with a misplaced row. Each row costs about four comparisons of 16 bytes more when it is written.
  `trie_predecessor` reads on while a page may hold a larger id. No test covers two pages of one path.
- fix(reclaim, erasure): a fork under way is read again after everyone who could have let its files go. An erase starts a walk at every member of its scope. A walk that began at a fork under way read it without a root, then found its parent after the fork was born and its edge had closed, and left both readings for the next file of the same pass, which could delete a file of the living fork. `rtdb_reclaim::reach` now takes a member without a root for no reader only if it was read after every visited member with a root, and the paged walk `Reachability::walk_closure` reads such members again until none with a root was read since. Reading a member also looks at its register once more when it finds no birth object, because its first publication lets that object go. The law is `RTDB.System.Compose.BornFork.a_fork_without_a_root_is_read_after_its_parent` with the control `a_fork_read_before_its_parent_is_missed`. Nothing was compiled, tested, elaborated or proved.
  A lost fork that never flushed and its successor are siblings under one catalog, and the order of their ids no longer decides which of them counts first.
  Owes the build and tests of `rtdb-reclaim` (new: `a_fork_under_way_is_read_again_after_everyone_who_could_have_let_its_files_go`), `rtdb-erasure` and `rtdb-writer`, the elaboration of `RTDB.System.Compose.BornFork`, and the shell gates `reverse-birth`, `reclaim-wiring` and `lost-roots` with their mutants.
  By reading: a parent is visited whenever its fork under way is. The rule of `reach` is tested and linked by no proof, and no test drives the paged walk through a birth.
- fix(reclaim, erasure): the births of a member are listed again after one of them was found ended. A lost fork that never flushed and its successor both stand under the owner of their catalog. A pass could list only the lost one, the successor could then be born and publish a root, the lost one could be released, and its reading then showed no root: the successor was never visited, and a file of the owner that it reads could be deleted. `rtdb_reclaim::reach` now takes a list for whole only if it was read after every visited birth on it that had ended (`ReachEvidence::ended`), and `Reachability::walk_closure` lists that owner again. Nothing was compiled, tested or proved.
  Owes the build and tests of `rtdb-reclaim` (new: `a_list_is_read_again_after_a_member_that_it_names_was_found_ended`) and `rtdb-erasure`, and the shell gates `reverse-birth`, `reclaim-wiring` and `lost-roots` with their mutants.
  By reading: a successor on the same catalog is referenced before the lost database can end, and only an ended one lets that catalog go. `RTDB.System.Compose.BornFork` has one fork and does not model the sibling. No test drives a declared loss through the paged walk.
- fix(cell-due): every due timer is paced by the verified `cell_due::pacing::pacing_millis` (earliest millisecond at or after the deadline); `due.rs` had a floor copy that armed erase, collect, pin-expiry and dispose timers up to 999 microseconds before their deadlines. Nothing was compiled, proved or run.
  Owes Verus `due_pacing` (4 laws, 3 controls), Lean `RTDB.System.Units` (`floor_pacing_fires_early`), `cargo test -p rtdb-cell-due` and `-p rtdb-cell` (row deadlines, node dues, mover).
- verify(cell-due): a timer's due bucket is decided by the verified `cell_due::bucket_bits` (root digits, routing digit, depth admission); `due_queue.rs` `DueMarker::prefix`, `DueBucket::{parent,children,child}` and `ArmedDeadlinePosition::from_parts` call it. Nothing was compiled, proved or run.
  Owes Verus `due_bucket` (5 functions, 3 laws, 4 controls) and `cargo test -p rtdb-cell-due` (bucket_bits, due_queue split and route tests).
- verify(cell-due): the T34 backoff and escalation are the verified `cell_due::backoff::{escalated, backoff_factor}`; `firing.rs` `record_failure`, `retry_delay` and the failed-fire branch call them (three copies of `attempts >= max_attempts` and the shift rule gone). Nothing was compiled, proved or run.
  Owes Verus `due_backoff` (2 functions, 5 laws, 4 controls), `cargo test -p rtdb-cell-due` (backoff, due_runner record_failure tests) and the shell gate `due-report` (regex moved to `crate::backoff::escalated`).
- verify(cell-due): `armed_row_deadlines` asks each list for the verified `cell_due::scan_step::scan_request` and ends a shard by `list_reached_end`, so a page examines at most its scan budget. Nothing was compiled, proved or run.
  Owes Verus `due_scan` (2 functions, 2 laws, 3 controls) and `cargo test -p rtdb-cell-due` plus the cell armed-deadline window tests.
- fix(erasure): the late alert of an erase that a kept root holds names what keeps the root (`RootHolder`): the root register, a fork edge, the owner of an inherited root, or that it is the newest one. It named pins, scoped holds, the restore window and births, which keep no root that the review asks for. Nothing was compiled, tested or run.
  Owes the builds of `rtdb-fold-persisted`, `rtdb-erasure`, `rtdb-cell`, `cargo test --locked -p rtdb-erasure holders` (new: `a_root_below_the_newest_one_is_held_by_the_register_or_by_no_need_of_the_member`), `-p rtdb-writer` (new: `a_live_pin_from_before_an_erase_does_not_hold_its_review`; `an_erase_reports_its_stored_images_retired_only_after_the_older_census_is_deleted`, `an_unregistered_catalog_page_holds_the_evidence_of_an_erase`), and the census.
  The names are advice and decide nothing. By reading: a park leaves one root in the register, and no pin adds one. No test covers the inherited root.
- fix(cell, cell-records)!: a fork attach whose client stopped is finished without it. An attach that moved a prepared fork to another pool and stopped before the source was marked left the head on that move for good: the recovery of moves lists lifecycle moves of the route only, and the fork's timer finds the claim and is settled. The fork's rows then never expired, and every erase that reached it stayed open. The claim now records the placement before the attach changes anything, `complete_attach` reads everything from the claim, and `ControlPlane::recover_attaches` finishes each claim that two scans in a row find. The law is `RTDB.System.Multi.ForkPlacement.one_call_ends_a_claimed_attach`, with a control for an attach that nobody finishes and one for a claim without a placement. Nothing was compiled, tested, elaborated or proved.
  Changed for callers: a placement that is closed, or of another class or storage domain, is refused before the claim, so the fork can still be attached elsewhere. If the recorded pool closes before the attach reserved it, the fork is published in its preparation pool. A retry under another key that names another placement follows the recorded one, and so does the control process that chooses one.
  Owes the build and tests of `rtdb-cell-records` (changed: `a_fork_binding_is_written_once`), `rtdb-cell` (renamed and extended: `a_prepared_fork_is_adopted_before_its_route_and_a_stopped_attach_ends_without_its_client`) and `rtdb-host`, the elaboration of `RTDB.System.Multi.ForkPlacement`, the shell gates `route-journal` and `authz-copy-publication` with their mutants, the census, and `tools/crate-graph/persisted-names.json` for `ForkPublication.placement`. A cutover starts from empty fork dispositions (format 7).
  Open: each control process reads every fork disposition of a pool, at most 256 in five seconds, also those of forks that were attached long ago.
- fix(erasure,reclaim-ledger,log): the review of a lost database clears its deadline index and timers only after the last write of the fenced writer can have landed, as a disposal does. `FinalRetirement` carries `lease_deadline`, taken after the log ended, and `UnreadHead::of_released_loss` is gone. Lean `RTDB.Erase.MovedCopies` states that wait and the order in which a move empties its source before it ends, with one control each. Nothing was compiled, elaborated, tested or run.
  Owes the build and tests of `rtdb-log`, `rtdb-reclaim-ledger`, `rtdb-row-deadlines`, `rtdb-erasure`, `rtdb-writer` and `rtdb-cell` (changed: `the_copies_of_an_ended_deadline_are_cleared_and_a_live_one_keeps_its_own`), the Lean module, the shell gate `deadline-copies` (2 new rules with 2 mutants) and a new `tools/crate-graph/persisted-names.json`. The stored form of `FinalRetirement` changed, so the next deployment needs the reset that is planned for it.

- fix(pool-feed,adapter-server)!: a `PoolHeadReplay` names its start. Without `after`, or with an `after` that holds no feed position, it is refused as an invalid request, also when it carries a continuation. Before, it answered an empty complete page, which a reader took for an inventory. Nothing was compiled, tested or run.
  Owes the builds and tests of `rtdb-pool-feed` and `rtdb-adapter-server` (changed: `completion_restores_sample_order_but_cannot_hide_a_duplicate_original_start`, `pool_head_replay_names_one_interval_and_requires_a_sampled_horizon`, `pool_feed_resumes_a_sampled_position_and_reads_on_a_range_signal`), and the shell gate `pool-feed` (1 changed rule, 1 new rule, each with its mutant).
- fix(feed)!: a change page that a restore holds back is incomplete, a descending one is refused, and a scoped position is never given twice (`changes/coverage.rs`, `changes/scoped_number.rs`). Nothing was compiled or run.
  Owes the build and tests of `rtdb-typed`, `rtdb-fold-persisted`, `rtdb-database`, `rtdb-session`, `rtdb-native-api` and `rtdb-host` (`session_batches`), and the Verus area `feed_delivery` with its four new controls.
- test(writer): the local head of a writer started after a restore below an erase hides the erased row, from a log tail and from a parked root (`the_local_head_of_a_writer_started_after_a_restore_below_an_erase_hides_the_erased_row`). Nothing was compiled or run.
  Open: it reads the head that `admit_local_write_cut` opens, not through that function. It does not show that the row would be read without the ledger's masks.
- fix(erasure, database, erase-ledger): a published purge receipt is the answer of its erase from then on. Nothing was compiled, elaborated, proved or run. The changed laws and their controls were matched as text.
  Owes the builds and tests of `rtdb-erase-ledger`, `rtdb-reclaim`, `rtdb-erasure` (extended: the test of an imported family adds a member after publication, and `live_status_needs_the_committed_child_and_reports_the_captured_backup_count`), `rtdb-database` and `rtdb-host` (extended: the family window test in `tests/cell.rs`), and the erase-retirement shell.
  No test makes an audit fail after publication, so `rtdb_erasure_reached_after_purge_total` rests on the text law alone.
- fix(cell-records): the recovery page cancels a balance reservation that landed after its class work was dropped for a closed destination. The Lean standing now ends a selected Resume under a mark, as the code does. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-cell-records` (new: `due_recovery_cancels_a_balance_reservation_that_landed_after_its_work_was_dropped`), Lean `RTDB.System.Multi.BalanceReservation` (new), `RTDB.Cell.Standing`, `RTDB.Cell.StandingActs` and `RTDB.System.Multi.ServingAuthority`, and the shells `route-journal` (one new rule, one changed, three new mutants) and `standing`.
  `BalanceReservation` restates the balancer and the route slot by reading. The model of `Standing` leaves out `ResumeBusy`, so it admits a floor raise, a clearance and an `End` over a selected Resume, which the code refuses. `no_event_lowers_the_retired_epoch` now assumes that a selected Resume stands above the retired epochs, and `every_event_keeps_a_resume_ordered` keeps that.
- fix(writer, erasure, cell, cell-due): the collection that meets the damaged object of the newest root names that root to the writer, on this node or another, and the writer cuts one new root in its place without a write. The writer reads no root object for it. Nothing was compiled, tested or run, except the text scan of the shell rules.
  Owes the builds and tests of `rtdb-writer` (new in `erasure_suite`: `an_erase_over_an_awake_database_with_every_root_object_damaged_ends_without_a_write`; changed: two tests of `floor_raise.rs`), `rtdb-erasure`, `rtdb-cell` and `rtdb-cell-due`, the shell gates `image-frontier` and `restorable-floor` with one new mutant each, and `tools/crate-graph/persisted-names.json` for `MaintenanceWork::ReplaceDamagedRoot`.
  No test sends the request to a writer on another node.
- fix(erase-ledger, writer): a mark is raised only over an entry whose stored pages say what the record says (`Issued.rows`, `rows_by_table`, `table_digests`). The pages are read back as a descendant reads them, and one digest for each table goes through the contracted `closes_the_record`. The split, order and encoding of the pages are no part of it, and no stored form changes. Nothing was compiled, elaborated, proved or run.
  Owes the builds and tests of `rtdb-erase-ledger` (new: `a_mark_is_raised_only_over_the_rows_of_the_record`, `a_mark_is_raised_over_pages_of_another_form`), `rtdb-tx`, `rtdb-writer` and `rtdb-erasure`, the elaboration of `RTDB.System.Compose.EraseMark` (changed: `Act`, `opened_enters`, `entered_units`; new: `short_rows`), and the shell gates `placed-erase-receipt`, `captured-erasure` and `predicate-erasure` with their mutants.
  Premises: SHA-256 has no collision, and two programs that fold one record name the same rows and places. The fold encoder guards the second: a program refuses a log of another one. No contract covers `rows_by_table` or `table_digests`.
- feat(cell-due,host)!: a due of any kind that fails for an hour alerts with its kind (`rtdb_due_failures_total`, `RtdbDueOverdue`), counted from the first failure since its last success, which the due's own record now keeps (`DUE_FORMAT` 9). An erase that fails near its deadline alerts (`RtdbErasureNearDeadline`). Nothing was compiled, tested, proved or run.
  Owes the build and tests of `rtdb-cell-due` (new: `a_due_that_fails_for_an_hour_without_a_success_counts_as_overdue`; changed: `a_retime_counts_failures_and_keeps_the_original_deadline`, `timer_failures_report_under_the_recorded_kind_and_phase`, `timer_failure_counters_are_owner_held_and_isolated`) and of `rtdb-host` (new: `each_kind_of_due_has_an_overdue_series_that_names_only_the_kind`), the builds of the crates over them, the shell gates `due-report` (2 new rules, 4 mutants) and `drop-deadline`, and the census. No rule engine read the alerts.
- fix(cell-due): the end of a pool move arms in the destination each due that it finds in the source, before it removes it. A due that another pool armed there after the destination read the queue, such as the rewrite of a condemned file for a fork, was lost before. New law `RTDB.Erase.MovedCopies.Handover.every_accepted_due_is_kept` with control 8. Nothing was compiled, proved or run.
  Run `cargo test -p rtdb-cell-due a_pool_move_copies_one_occurrence_and_waits_out_a_source_claim`, `lake build RTDB.Erase.MovedCopies` and the `pool-due-move` shell with its mutants.
  A due that the destination ran between the adoption and the end of the move runs there once more. The call writes the destination's queue from where the source's is removed, so the grants of both queues must admit it.
- fix(erasure, reclaim)!: an erase punctures nothing that a fork under way would read. The walk for the readers outside an erase skipped a disposed ancestor of the issuer with every root that its open fork edges pin, and skipped a database that had no root yet. A second fork of that ancestor, still being born, was therefore no reader, and the swap punctured pages of a file that it was born with. The walk is now a value of the pure crate, `rtdb_reclaim::OutsideWalk`: it takes an answer from each database that it reaches, an open birth ends it without a result, and only a finished walk makes a `PunctureScope`. An open edge of a skipped ancestor is read before its births. The image of a member is taken for missing only after its register was read once more, because its first publication lets the birth object go. The births are listed again when a database on them was found ended, because a list from before its end can lack its successor. The law is `RTDB.System.Compose.BornFork.a_fork_that_an_erase_did_not_find_is_never_born` with the control `a_skipped_edge_hides_a_fork`. Nothing was compiled, tested, elaborated or proved.
  An erase now waits, with the retryable `rtdb.multi/erase-birth-under-way`, for such a birth: until the bound of its edge has passed and a pass settled it, and for the successor of a declared loss until that successor is born or refused. A fork that the issuer or a descendant of it is bearing holds up nothing, because the erase reaches it.
  Owes the build and tests of `rtdb-reclaim` (new: the four tests of `outside.rs`), `rtdb-erasure` (new: `an_erase_waits_for_a_fork_that_a_disposed_parent_is_bearing`), `rtdb-writer` and `rtdb-host`, the elaboration of `RTDB.System.Compose.BornFork`, the shell gates `reverse-birth` and `erase-shards` with their mutants, the census with a row for `rust/crates/reclaim/src/outside.rs`, and `tools/crate-graph/persisted-names.json` for the new code.
  By reading: a disposed database takes no new fork edge, a birth reference is written before its edge can close, and the relatives that `passes/reach.rs` hands to the walk are all that share a file. No test runs a real erase beside a real birth.
- refactor(log,writer,cell): a park seals only a root and an end that were compared. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-log` (new: `a_fence_is_compared_with_the_image_before_it_can_park`, `a_root_parks_only_at_the_end_that_was_compared`), `rtdb-fold-persisted`, `rtdb-writer` (changed: `a_park_sealed_on_a_chain_other_than_the_recovered_one_is_refused`), `rtdb-cell` (changed: `a_loss_end_carries_its_evidence_and_continuation`), `rtdb-host` and `rtdb-adapter-server`, and the shell gates `checkpoint-made`, `scoped-delivery`, `restore-chain`, `terminal-successor`, `seal-evidence`, `seat-roll`, `frame-extension` and `inherited-restore` with their mutants.
  Open: the log crate takes the position of a root's bytes from the writer, and a caller chooses the image that it compares. Rules bind both. A roll still takes its checkpoint by rule alone.
- feat(cell-due,cell): an unbound database that cannot end tells an operator after a day and then once a week, and each try names the lost database it waits for. Nothing was compiled, tested or run.
  Owes the build and tests of `rtdb-cell-due` (new: `an_unbound_database_that_cannot_end_tells_after_a_day_and_then_once_a_week`) and `rtdb-cell`, and the shell gates `due-report` (1 new rule, 1 changed, 2 new mutants) and `scoped-delivery`.
- fix(deploy)!: a pool's binding names the media of its storage domain, and a process opens no other. Nothing was compiled or run.
  Owes the build and tests of `rtdb-identity`, `rtdb-identity-issuer`, `rtdb-cell-records` (`domain_media`), `rtdb-cell-membership`, `rtdb-cell`, `rtdb-host`, `rtdb-deploy` and `rtdb-cli`.
  Owes the generated register policies: `rtdb iam-policy cell` and `rtdb iam-policy pool` (new statements `WorkerReadPoolDomain` and `ControlPoolList`). A worker deployed without them cannot read its binding and does not start.
- verify(keys): B1 link gap 8, RTDB half. `family_head/recovery/settlement.rs` `answer` is the Replica settlement decision, ensuring Bijection's `replicaAnswer` (pending wins; an outage at an extreme time reads as pending; settled needs every bucket's escrow expired, issued material settled and both regions settled); `from_frozen_shipments` takes its answer from it and only gathers the outage starts. `ReplicaJournal::bucket_settlement` states Bijection's `Reads` as its contract. Nothing was compiled, verified or run.
  Owes cargo check -p rtdb-keys and its tests (`recovery/tests.rs` replica cases), Verus `key_state` (controls `replica_settles_with_escrow_unexpired`, `replica_extreme_outage_is_an_outage`, `replica_outage_settles`).
- verify(lang): `compare`'s byte comparator is verified `rtdb_value::byte_difference::difference` (equal to spec `chunk_difference`), linked to Lean `Relational.chunkDifference`, whose sign is the lexicographic byte order (`chunkDifference_sign`, control `little_endian_misorders`). Nothing was compiled or run.
  Owes `lake build RTDB.Query.Relational`, Verus `byte_difference` (3 controls), link `--area byte_difference` (2 controls), `cargo test -p rtdb-value` (`the_first_differing_word_decides`) and `-p rtdb-lang` compare tests.
  Open: a collection pass that starts at a further ancestor which owns the files can meet the child before the parent. It then reads the child without a root and afterwards the parent without the edge, if the birth was settled in between. `BornFork` states the order of the two reads as a premise. No test lands a real put after the timer.
- fix(cell, trust, cell-records, adapter-server)!: which hosted caller may end a suspension, reach a database, and what its refusal says. A hosted Restore runs under the suspension of any hosted caller and never under one of an operator or of Control. No hosted caller ends a suspension once a judged Drop or a fence rebuild relies on it (`relied_on`); a freeze alone and a refused Drop leave it to be resumed. Every hosted verb on an existing database checks the audience and the grant before the desk. A grant over one database, compared by id and birth key, admits with Recover the lifecycle verbs of that database. A caller outside the audience gets its own receipt, else `KeyExpired`, else `Forbidden`. A restore that was given up has its own final answer, `RestoreGivenUp`. The law is `RTDB.Cell.HostedSuspension`.
  Changed for callers: `Forbidden` for a missing right or another coverage says nothing about an earlier attempt. Copy export no longer needs Recover (`Access::admits_copy_export`), and a copying grant must not carry it, because Recover over one database now also admits its Drop, Restore, Suspend and Resume.
  Wire: `ErrorKind` 197 `CONFLICT_RESTORE_GIVEN_UP` and `Refusal.restore_given_up` = 165. Records: `SuspensionId.began_by` is `SuspensionParty`, and `Service::Suspended` has `relied_on`. The request fingerprint of a SealTerminal no longer covers the name.
  Owes the generated protobuf code, `tools/crate-graph/persisted-names.json`, the build and tests of `rtdb-trust`, `rtdb-cell-records`, `rtdb-cell`, `rtdb-adapter-server`, `rtdb-adapter-api`, `rtdb-wire`, `rtdb-value`, `rtdb-pgwire`, `rtdb-writer` and `rtdb-host`, the elaboration of `RTDB.Cell.HostedSuspension`, the areas `restore_step`, `lifecycle_access` and `receipt_step` with their controls, and the shell gates with their mutants.
  Open: a Drop that was judged and is never repeated leaves the database stopped until any Drop ends it or an operator resumes it.
- fix(fold-persisted, erasure, writer, cell): a damaged birth object of a database that published no root holds no erase or deletion in its family for ever. The collection or the wake of a parked database stores a copy from the signed head (`restore_birth_object`), one that is awake cuts its first root, and a pass that a damaged relative stops arms that relative's collection (`ROOT_DAMAGED`). Before, no wake of such a database was possible and every pass over its family failed. Nothing was compiled, tested or run, except the text scan of the shell rules.
  Owes the builds and tests of `rtdb-unit-store`, `rtdb-fold-persisted` (new: `a_damaged_birth_object_is_answered_by_the_copy_its_head_gives`; changed: `root_names_sort_as_their_positions_then_their_publishers`), `rtdb-erasure`, `rtdb-writer` (new in `erasure_suite`: `an_erase_over_a_fork_with_a_damaged_birth_root_ends_parked_and_awake`), `rtdb-cell-due` and `rtdb-cell`, and the shell gates that read the changed files.
  Open: a writer that stops between its wake and its first root over a birth object that was damaged after the wake cannot be recovered, because only a parked head holds the root. A fork with a projected catalog, dropped in that state, waits for a person. No test fires the due of a damaged relative through `arming_damaged`.
- fix(format)!: the name of a census group or counter is 1 to 64 lowercase ASCII letters, digits, `_` or `-`, checked where a register is declared and decoded. An identifier in that form still passes. Nothing was compiled, tested, generated or run.
  Owes the build and tests of `rtdb-format` (new: `a_census_name_has_the_form_of_a_fixed_name`) and of the crates that declare a census in a test, and the build of the crates that compile `cell/lifecycle.proto` (comments only).
- verify(cow-tree): the writer collapses every single-child branch, not only a single-child root. `split_step::settle` (Verus `cow_split`: 2 new functions, `settle` and `tail_split`, lemmas `width_holds_two`, `lone_tail_width`, `rounded_up_covers`; `cut_pages` gains `joined`, width and length ensures; 3 new controls) publishes branch pages of 2..=split_width children and hands a lone child back; `Writer::graft`/`join`/`absorb` graft it onto a neighbour at its own height, and `lift` replaces `branches` and the root loop. Lean `Repr.CowSplit.tailCut`, `tailCut_two`, control `tail_needs_three`; link `tail_cut` + control.
  Owes Verus `cow_split` (and its controls), the `cow_split` link run, `lake build RTDB.Repr.CowSplit`, `cargo test -p rtdb-cow-tree` (new: `a_branch_left_with_one_child_is_grafted_onto_its_neighbour`) and the cow-tree users' tests (row-deadlines, fold-persisted). Not compiled.
- fix(cell, cell-records)!: three states of a fork attach that never ended now end. A Move of the fork between its publication and the mark at the source took the route while the head still selected the attach's own move, and each then waited for the other for good; `RouteStep::Reserve` now refuses while the attach is open. An attach whose name another database holds had already reserved a pool and could no longer expire; it now takes its name first, in the new state `Claimed`, and a taken name ends the claim. A pool no longer retires while an attach of a fork that was prepared in it is open. A slow pool or attach no longer holds up the recovery of the others, and an attach that fails for an hour is an incident in the control process's log. Nothing was compiled, tested, elaborated or proved.
  Owes the build and tests of `rtdb-cell-records` (new: `an_attach_whose_name_is_taken_gives_its_claim_up_and_holds_no_pool`, `a_fork_does_not_move_before_its_attach_has_ended`; changed: `a_fork_binding_is_written_once`, `the_disposal_of_a_fork_gives_up_what_its_unanswered_attach_held`), `rtdb-cell` and `rtdb-host`, the Verus area `fork_step` with its four controls, the elaboration of `RTDB.System.Multi.ForkPlacement` (new controls: a move inside an attach, and a pool reserved before the name), the shell gates `route-journal` and `birth-audience` with their mutants, the census and `tools/crate-graph/persisted-names.json` for `ForkDisposition::Claimed`. A cutover starts from empty fork dispositions (format 8).
  Open: a preparation pool without a live node keeps the open attaches of its forks. Only its own nodes seal the head there and take the mark: a node may not write the registers of another pool (`rtdb-deploy` `iam.rs`), and the control process, which may, holds no keeper client that could change a head. The incident is a log line, because the control process exports no metric. A fork that is prepared and not claimed does not hold its pool, and a claim that lands between the scan and the closure of a pool does not either. A second attach under another name after a refusal needs another reservation, since its receipt key is that of the first.
- verify(query): window.rs `refuse_offset` and `shifted_span` decide through verified `window_target::lead_refuses` and `run_span` (Lean `Aggregates.leadRefused`, `leadRefused_mono`, `runReads`, `runReads_iff`; link `link_lead_refused`, `link_run_reads`); the offset-0 span shortcut is gone. Nothing was compiled or run.
  Owes `lake build RTDB.Query.Aggregates`, Verus `window_target` (+2 fns, +3 controls), link `--area window_target` (+2 controls), `cargo test -p rtdb-query-operators` (window page tests, `a_run_reads_as_one_span_exactly_when_every_row_reads`).
- refactor(tx): a decision is a named trait, so prepare names no higher-ranked closure. Nothing was compiled, tested or run.
  Owes the build and tests of `rtdb-tx` and the shell gates `decision-lookup`, `window-pending`, `authz-ordered-admission`, `page-exclusion` and `scalar-trace` (1 new mutant in `scalar-trace`, 1 in `page-exclusion`, 1 in `decision-lookup`).
- verify(adapter-server): the shell `lifecycle-receipts` refuses a request in the hosted lifecycle dispatch that asks for no audience, asks after it reached the desk, or hides under a wildcard arm. `Create` and `Attach` are its two named exceptions. The rules and their mutants were compared with the source by a text script only.
  Owes the shell gate `lifecycle-receipts` with its mutants. The rule does not see a lifecycle call that bypasses `LifecycleApi::dispatch`.
- fix(trust, cell)!: a grant over one database binds only names of the form `<database id>.<rest>`, in an Attach and for the fork that a Restore keeps.
  Owes the build and tests of `rtdb-trust` (new: `a_name_belongs_to_the_owner_that_it_begins_with`) and `rtdb-adapter-server` (changed: `a_hosted_caller_forks_attaches_and_splits_only_a_database_that_it_reaches`), the Verus area `lifecycle_access` with its new contract `is_name_under`, its law and two controls, and the shell gate `lifecycle-receipts` with its mutants.

- feat(adapter-server): a pool feed follows databases that its request names by id, also idle ones, and says which of them it does not serve (`PoolWatchRequest.follow = 15`, `PoolWatchPage.not_covered = 15`). Nothing was compiled, generated, tested, proved or run.
  Owes the protobuf code, the builds of every crate that builds a `PoolWatchRequest` or a `PoolWatchPage` without `..`, and the tests of `rtdb-adapter-server` (new: `a_pool_feed_tells_the_head_of_an_idle_database_asked_for_by_id_and_no_reason_for_the_others`; extended: `pool_watch_rejects_duplicate_cursors`). Owes the shell gates `pool-feed` (2 new rules with 3 mutants, 2 changed), `fork-filter-opening` and `cell-published-audience`.
  No test moves a named database out of the pool or fails its head read. No model has a database that is asked for by id: `FollowedDatabase` in `spec/control-plane.allium` states it in prose.
- proof(rtdb): the source rule `durable-writes` ties `DurableWrites.Writes` to the code. It lists the functions that append a record, put a root object or hand a record to a state, and binds the checks that keep the cut of a root at or below the stored records. A text scan found each rule and mutant text in the source. The gate, its mutants and Lean were not run.
  Owes the shell gate with `test_the_writes_that_recovery_reads_are_the_listed_ones`, and Lean over `RTDB/System/DurableWrites.lean` (comments only).
  Open: the list of the deletions and the trims, and any proof that joins the listed functions to the model's steps.
- verify(system): each Logkeeper operation has its list of events, and each event its record. Nothing was compiled, tested or run.
  Owes the Lean build of `RTDB.System.OperationEvents`, `RTDB.System.LogCalls` and what imports it, the printed axioms of both, and the shell gate `log-calls` (2 new rules, 2 new mutants).
  A passing build does not show that the code makes the records of `OperationEvents.Event`. That is read from Logkeeper's code.
- fix(cell, erase-ledger): a wake, a takeover and a Resume over an erase ledger that lost an entry are refused before the head moves. A Drop ends a Hot head that no writer can open over such a ledger, for an order that names an epoch without commits. The status of an erase in such a ledger is refused, never answered as an unknown erase. Five more erase incidents near or past a deadline have alerts. `RTDB.Erase.HeldTurns` no longer assumes that every root is cut after the lapses are recorded. Nothing was compiled, tested, proved or generated.
  Owes the Lean build of `RTDB.Erase.UnopenedDrop` and `RTDB.Erase.HeldTurns`; the tests of `rtdb-erase-ledger`, `rtdb-cell-due` and `rtdb-cell` (new: `a_wake_over_a_lost_erase_entry_is_refused_before_it_moves_the_head`, `a_drop_ends_a_hot_head_directly_once_no_writer_can_open_over_a_lost_erase_entry`, `a_lost_erase_entry_leaves_the_order_to_the_suspension_that_stands`); a rule check of `monitoring/rtdb-alerts.yml`; and the shell gates `terminal-successor`, `suspension`, `captured-erasure`, `placed-erase-receipt` and `authz-read-release` with their mutants.
- fix(cell, writer)!: a fork, and the copy that a restore keeps, take the history window of their parent. Before, every hosted fork and every kept copy took the default window of the pool, seven days, whatever the parent kept. Nothing was compiled, tested or proved.
  Owes the builds of `rtdb-cell-records`, `rtdb-writer`, `rtdb-cell` and `rtdb-host` with their tests, `cargo test --locked -p rtdb-host --test cell a_fork_and_the_copy_a_restore_keeps_take_the_window_of_their_parent` (new), `cargo test --locked -p rtdb-cell-records a_fork_that_asks_for_no_window_takes_no_default` (new), and the plan test in `cell/src/lifecycle/desk/tests.rs` that now checks the window of both acts.
  `LifecycleAct::{Fork, PrepareFork, Restore}` carry an optional window, so the nodes and the control process of a Cell change together.
  The law `RTDB.Core.FoldMetaLaws.fork_keeps_readable_window` already said this for the fold. No source rule binds the act to it.

- fix(adapter-server)!: a pool feed, a poll and a replay leave out an advance of a database whose audience does not admit the reader (`HeldCursor.admitted`, `PageChanges.left_out`, `PoolWatch::member_birth_key`). A cursor that a request brings admits nobody, and the sweep asks the same decision for it before it reads the head. Nothing was compiled, generated, tested, proved or run.
  Owes the build and tests of `rtdb-adapter-server` (new: `a_pool_feed_leaves_out_an_advance_of_a_database_whose_audience_does_not_admit_the_reader`), and the shell gates `pool-feed` (2 new rules with 2 mutants, 5 changed), `cell-published-audience` and `fork-filter-opening`.
  No test attaches a reserved fork during a feed, or drops a database whose birth record is gone. A register that cannot be read ends the feed as unavailable instead of leaving the advance out; no test does that. One feed page reads the audiences one after another, and that delay is not measured.
- feat(rtdb): every written top page holds 32 random bytes, so a digest that outlives the page confirms no guess of the counter keys, places and turn footprints in it. Page format 32. A follower checks a published root against its page, one read for each adopted root, and opens on the newest root when that page was collected (`rtdb.catalog/root-collected`). Only source reading and text scans were run.
  Owes the build of every crate that uses `rtdb-fold-persisted`, the tests of `rtdb-fold-persisted` (new: `a_top_page_without_a_salt_is_neither_written_nor_opened`, `once_a_root_is_collected_no_stored_digest_confirms_a_guessed_counter_key`, `catalog_root_refuses_the_page_format_without_a_salt`), `rtdb-tx`, `rtdb-writer` (new: `a_follower_that_meets_the_record_of_a_collected_root_goes_on_from_a_newer_one`; changed: `roots_with_equal_images_at_different_positions_both_replay`), `rtdb-erasure`, `rtdb-database` and `rtdb-maintenance`, the shell gates `top-page-salt`, `boundary-basis`, `multi-replay` and `durable-writes` with their mutants, and the regeneration of `persisted-names.json`.
  Open: no test runs a whole erase and then searches every stored record for the digest. An audit proof that a reader was given holds the page with its salt.

- feat(log): a Drop can end a database whose head a restore hides, at the parked base and in one comparison with the marked object (`DatabaseLog::hidden_base`). Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-log` (new: `a_drop_ends_the_database_over_a_committed_restore_without_its_keepers`, `a_drop_over_a_restore_that_moved_or_went_changes_nothing`), the Verus area `segment_collection` (new: `restore::issue_end`, `restore::ends`, `an_end_names_one_object`), `lake build` of `RTDB.System.PrivateRestore` (new: `base_keeps`, `ended_restore_keeps_answers`) and `PublishedRestore` (`Write` and `History` take `Final`), and the shell gates `scoped-head-cas` (1 new rule with 5 mutants), `restorable-floor`, `seal-evidence`, `hold-private-rewind`, `inherited-restore` and `row-deadline-head` (changed rules).
  An ended log without a segment of its own now has its keys listed and deleted like any other, because a restore of a parked birth leaves a key that no head names. `TerminalSegments::Empty` is not answered any more. Owes the disposal tests of `rtdb-erasure` and `rtdb-writer`.
  By reading: only an exposure answers a restore, and the disposal of an ended log takes over the installed record before it deletes every listed key. No Drop calls `hidden_base` yet.
- fix(log): pin Logkeeper 74021c74, whose writers bound each append and their memory. Nothing was compiled, elaborated, tested, proved or generated.
  Owes the builds of every crate that names Logkeeper, the tests of `rtdb-log` (new: `a_wait_for_room_holds_up_no_roll_and_no_withdrawal`; extended: the test of `Scale::log_config` in `keeper/tier/tests.rs`; changed: the round times in `time.rs`), `rtdb-writer` and `rtdb-host`, and the Lean estate over the new pin.
  Owes the shell gates `seat-roll` (3 new rules, 6 new mutants), `certified-read-index`, `exact-before-fence`, `owner-segments` and `scoped-delivery`, and the gates over the pinned source `logkeeper-seat-roll` (1 new rule), `logkeeper-segment-continuity` (1 new rule) and `logkeeper-restorable-floor`, each with its mutants.
  A passing test does not show how a node behaves while a keeper is slow or its append memory is full. No test runs that through RTDB. The 256 MiB of `APPEND_MEMORY` were derived from the size of a node's task and not measured.
- fix(reclaim-ledger): the disposal of an ended log without a segment waits for the proof that its keys are gone. `TerminalSegments::Empty` and the `empty_log` argument are removed. Only an attempt that never bore its database is disposed of without that proof. Only source reading and text scans were run.
  Owes the build and tests of `rtdb-reclaim-ledger`, `rtdb-erasure`, `rtdb-cell` and `rtdb-writer` (new: `an_ended_log_without_a_segment_closes_only_once_the_key_of_a_given_up_restore_is_gone`), and the shell gates `restorable-floor` (1 new rule with a mutant, 1 changed rule), `shard-disposal` and `floor-evidence`.
- feat(cell, erasure): a Drop ends a database under a committed restore that no writer can finish over a lost erase entry (`base_under_lost_restore`, `SealOp::DropUnderRestore`, `PreparedTerminal::Drop.over_restore`). The disposal of such an end accepts evidence at the one position after it. Nothing was compiled, tested, proved or generated.
  Owes the build and tests of `rtdb-log`, `rtdb-cell` (new: `a_drop_ends_the_base_under_a_restore_that_nobody_can_finish_over_a_lost_erase_entry`, `a_drop_ends_a_database_under_a_restore_that_a_lost_erase_entry_keeps_from_finishing`) and `rtdb-erasure` (changed: `the_uncovered_ranges_of_a_drop_are_every_gap_through_its_end`), `tools/crate-graph/persisted-names.json`, and the shell gates `terminal-successor`, `drop-deadline`, `hold-private-rewind` and `standing` with their mutants.
  Open: no test disposes a database that ended this way with a pack past its end.
- fix(auth): a call takes its place only once its caller is known, on gRPC and on Flight SQL; an issuer that is down reads as unavailable instead of as a bad credential, and ends no session. A password hash keeps its turn until it ends, also when its caller leaves. Nothing was compiled or run.
  Owes the tests of `rtdb-grpc` (new: `logins_that_wait_leave_places_for_other_sources_and_for_those_already_proved`, `a_login_that_was_not_judged_does_not_read_as_a_bad_credential`, `callers_that_nobody_knows_yet_take_no_place_from_calls`), `rtdb-auth` (changed: `refresh_rotation_omission_and_failure_leave_a_retryable_complete_token`, `client_credentials_refresh_requires_expiry_and_uses_its_own_client`) and the Flight SQL host tests.
  No Verus contract states it: the order of the two functions and the tests hold it.
- fix(aws): a keeper host turns swap, crash kernels, cores and hibernation off before its keeper starts (`keep_memory_off_disk`), and the launch template refuses hibernation. Nothing was planned, applied or run.
  Owes the Terraform validation and tests of `rtdb-cell/keeper-fleet`, and one start of a host on the selected AMI.
- refactor(log,delivery,database,query,session)!: the region check returns a `RegionServed` that only `admit_region` makes, and every `Cleared` value an erase can reach, every release check and every delivery guard needs one. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-log`, `rtdb-delivery` (new edge to `rtdb-log`, `tools/crate-graph/ideal.py`), `rtdb-writer`, `rtdb-database` (the tests of `delivery/egress.rs` built a grant by a conversion that no longer exists), `rtdb-query`, `rtdb-session`, `rtdb-cell`, `rtdb-native-api`, `rtdb-grpc`, `rtdb-adapter-server` and `rtdb-host`, Verus `region_answer` (new: `admit_region`, two laws, the control `an_unwitnessed_region_clears_an_answer`), and the shells `region-answer` (one new rule), `authz-read-release`, `captured-erasure`, `change-feed`, `predicate-erasure`, `read-consistency` and `read-reply-edep` with their mutants.
  Not typed: that a pool log of an enrolled cell carries its fence, and that a caller asks for the region after it computed the value.
- fix(cell,writer): a restore refuses a parked base whose standing changed after its order was judged, and a suspension or a resume first ends a restore that another caller left, so it no longer answers busy or reports the dues of the head before the restore. One call in `seated.rs` lacked an argument and did not compile. Nothing was compiled or run.
  Owes the tests of `rtdb-cell` (changed: `an_act_settles_the_restore_another_caller_left`) and `rtdb-writer` (changed: the stamped restore over the head in `pipeline/tests/seated.rs`), and the shell `hold-private-rewind` with its mutants in `shell_tests/writer.py`.
- verify(fold-persisted): `LiveRelation::from_row` starts at `relation::first_from` (the verified `locate`, then the next batch only when the row is at or past the relation's end); its own `partition_point` over the persistent vector is deleted. Verus `live_install`: `first_from` (every earlier batch ends at or before the row; the first one returned ends after it), control `scan-skips-its-batch`.
  Owes Verus `live_install` (and the new control) and `cargo test -p rtdb-fold-persisted live`. Not compiled.
- verify(value): decimals with `i128` coefficients order through verified `rtdb_value::decimal_order::decimals` (spec `decimal_order`, Lean `Relational.decimalOrder`, `decimalOrder_rescale`, control `coefficients_misorder`); `order.rs` `compare_decimals` keeps only the big-integer fallback. Nothing was compiled or run.
  Owes `lake build RTDB.Query.Relational`, Verus `decimal_order` (3 controls), link `--area decimal_order` (2 controls), `cargo test -p rtdb-value` (`decimals_order_by_value_at_the_larger_scale`, order tests).
  Owes the builds and tests of `rtdb-value`, `rtdb-wire`, `rtdb-adapter-api`, `rtdb-adapter-server` and `rtdb-pgwire`, and the regeneration of `tools/crate-graph/persisted-names.json`.
  Open: nothing raises it yet. The pages of held copies will, in a later change.
- verify(cell-due): `backoff::failures_after` and `backoff::failure_phase` (with `CAPPED_ATTEMPT`, moved from `due_queue`) decide an item's consecutive failures and the phase a failure counts in; `pacing::summary_due` decides whether a shard summary has work due. Verus `due_backoff` +2 functions +2 laws +2 controls; `due_pacing` +1 function +1 control.
  Owes Verus `due_backoff`, `due_pacing` (and their controls) and `cargo test -p rtdb-cell-due`. Not compiled.
- feat(fold-persisted, adapter-server): a fork, a range split, a loss successor and a regional replacement carry the newest restore of their ancestors, and `PendingRowDuesPage.inherited_restore` tells it.
  Owes the build and tests of `rtdb-fold-persisted` (changed: `every_birth_inherits_the_undone_intervals_of_its_history`, `lineage_round_trips_its_edge_caps_pins_restores_and_kept_names`), `rtdb-cell` and `rtdb-adapter-server`, the Verus area `restore_spans` with its new contract `UndoneSpan::reaches` and control, the shell gate `restore-chain` with its new mutants, the protobuf code, and the regeneration of `tools/crate-graph/persisted-names.json` (new: `LineageSnapshot.inherited_restore=15`, `InheritedRestore`, `PendingRowDuesPage.inherited_restore=9`).
- fix(erase-ledger, writer): a page that a stopped writer left without an entry no longer stops the erase. A program that forms its pages in another way was refused with `ConflictingObject` at each opening, so the database got no writer again. It now stores its pages under the next set of names (`Entry::page_set`, left out of the stored form while it is the first). A lost page of a standing entry is put back from the record while the mark is owed. What the ledger still refuses is counted at each attempt (`rtdb_owed_erase_refused_total`, `RtdbOwedEraseRefused`). Nothing was compiled, proved or run.
  Owes the builds and tests of `rtdb-erase-ledger` (new: `a_page_of_another_form_without_an_entry_does_not_stop_the_erase`, `a_page_lost_before_the_mark_is_put_back_from_the_record`), `rtdb-writer` (changed: the page name in `erasure_suite`), `rtdb-erasure` and `rtdb-host`, and the shell gates `placed-erase-receipt` (one new rule, two changed, five new mutants), `erased-units`, `predicate-erasure` and `purge-receipt`.
  By reading: a unit of the erase ledger carries no upload claim, so collection removes neither the pages nor the keyring of a stopped writer. No contract covers `form_pages` or `store_pages`, and no test opens a database over a page of another form. An older program refuses an entry with a second set of names (`deny_unknown_fields`). The steps for an operator were not tried.
- fix(fold-core, writer, erasure): for a family resolution, another database's erase of a unit posting hides only the postings of the shared history (`LineageErasures::for_family_resolution_reads`, `before_resolution`, `rtdb_typed::seek::is_units`). Nothing was compiled, tested, proved or generated.
  Owes the build and tests of `rtdb-fold-core` (new: `a_resolution_finds_the_members_own_posting_under_an_ancestors_erase_of_the_same_key`), `rtdb-typed`, `rtdb-tx` and `rtdb-writer` (new: `a_fork_that_wrote_an_inherited_row_again_names_its_own_version_in_its_resolution`), the Lean builds of `RTDB.Erase.NamingEntries`, `RTDB.Erase.HeldLedger` and `RTDB.Erase.Lifetime`, and the shell gates `erased-units` and `k12-refreeze-after-clear` with their mutants.
- verify(lang,query): period CONTAINS, OVERLAPS and intersection, and batch_join's period join, decide through verified `rtdb_value::period_relation` (Lean `Periods.covers`, `covers_iff`, `Span.mem`, `Span.nonempty`). Nothing was compiled or run.
  Owes `lake build RTDB.Query.Periods` (+ `RTDB.Query.All`), Verus `period_relation` (3 controls), link `--area period_relation` (3 controls), `cargo test -p rtdb-value` (`periods_are_half_open`), `-p rtdb-lang` period tests and `-p rtdb-query-operators` period join tests.
- verify(cell-due): one due-marker token grammar, `marker_token` (new Verus area `due_marker`: 7 functions, 2 shape lemmas, 3 controls). `erase_token` and `scope_job_id` replace `is_after_erase`'s and `is_scope_job`'s string splits, and `hex_token` the queue's own copy (also the index-expiry and reaction-conversion checks); the round trip holds both ways. Shell mutant in `history.py` moved.
  Owes Verus `due_marker` (and controls), `cargo test -p rtdb-cell-due`, shell `s3e-typed-refusals`. Not compiled.
- fix(cell): a suspension and a resume take the dues under the turn that seals, after the version they replace, so a restore by another process cannot leave them older. Nothing was compiled or run.
  Owes the build and tests of `rtdb-cell` (new: `a_restore_during_the_wait_for_the_turn_changes_the_dues_that_an_act_seals`; one call in `logical_census/tests.rs` named an epoch where a `ResumeTarget` belongs and did not compile), and the gate `hold-private-rewind` with three changed mutants.
- feat(aws, monitoring): a metrics agent beside each pool process sends its series to the cell's Prometheus workspace (`pool_contract.metrics`, `rtdb-pool`), the new alert `RtdbPoolSilent`, and the region alerts group by `rtdb_cell`, the label that exists. Nothing was planned, applied or run.
  Owes the Terraform validation and tests of `rtdb-cell`, `rtdb-cell/keeper-fleet` and `rtdb-pool` (new: `a_metrics_agent_beside_each_process_can_neither_stop_nor_starve_it`), and `promtool check rules` over `monitoring/rtdb-alerts.yml`.
  Owes one Fargate task with the agent: that it accepts OTLP on `[::1]`, signs with the task role and starts again after a kill, and that RTDB goes on without it.
- feat(cell,lineage,erasure)!: the recorded end of a branch also drops the database that continues it after a declared loss. The desk follows `NamedRecord.succeeds`, the disposal `lineage::forked_from`, to the first database of the line and compares its parent. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-lineage`, `rtdb-erasure` (changed: `only_a_proven_original_or_a_branch_with_a_recorded_end_is_free_of_later_holds`), `rtdb-cell` and `rtdb-adapter-server` (changed: `a_drop_names_the_end_of_its_own_branch_in_its_own_parent`), Lean `RTDB.Reclaim.UnreadDisposal` (new: `forkedFrom`, `a_successor_has_the_origin_of_its_line`, `the_end_of_a_branch_settles_its_successor`, control `the_direct_parent_of_a_successor_settles_nothing`), the shell `disposal-tombstone` with its three new mutants, and `census.tsv`.
  Premise about the owner of the holds: an end that the original recorded covers each database that continues the branch, also after a loss declared later. Bijection's code does so since 3b8d81c5b51 and no single theorem there says it. Source rules carry the two walks; no contract does.
- verify(reclaim): one contracted function, `rtdb_reclaim::reading_order::again`, says when the answer of a reach walk counts, and `reach`, the paged walk of a collection pass and the walk of an erase all end only by it. Two old rules differed: the erase listed every birth again after any end, and did not do so for a skipped ancestor that was lost. An erase that waits for an open birth now names that database in the log. Nothing was compiled, proved or run.
  Owes Verus `reclaim_kernel_step` (new module `reading_order`: `again`, 3 controls) and `page_reach` (`Observed::latest`, `later`), `lake build RTDB.System.Compose.BornFork` (text only), the shells `reverse-birth` and `reclaim-kernel-step` with their mutants in `shell_tests/reclamation.py`, `cargo test -p rtdb-reclaim` (new: `a_skipped_ancestor_that_was_lost_has_its_owner_listed_again`; changed: the tests of `outside.rs`), `cargo test -p rtdb-erasure passes::reach` and the alert rules check.
  Not covered: that every word and place in a `Reading` is of the database it is filed under is by reading of the three callers, and the paged walk has no test through a birth.
- fix(cell-due,cell,writer): each arm of a due that follows its database goes through `DueStore::arm_database_dues`, which writes where the route names and reads the route again; `DueRegisters::arm` refuses such a kind, and `advance` is gone. A runner hands over a due whose database is elsewhere (`DuePlace`, `FireOutcome::HandedOver`), a finisher gives back what it wrote after its move ended (`retire_move`), and a root that dropped sketches keeps its erase jobs owed until they are armed. `CellDueReporter::new`, `DueRunnerParts` and `pool_ports` take the cell. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-cell-due` (new: `database_dues`, `a_due_left_in_a_pool_without_its_database_goes_to_the_pool_that_holds_it`, `a_due_whose_database_came_back_stays`), `rtdb-cell` (changed: `row_deadline_tests`, `disposal`, `node_dues`), `rtdb-writer`, `rtdb-adapter-server` and `rtdb-host`, `lake build RTDB.Erase.MovedCopies`, and the shells `pool-due-move` (four new rules), `due-report`, `deadline-copies`, `row-deadline-move`, `fired-row-dues` and `authz-receipt-birth` with their mutants.
  Not covered: a process that stops after such a write leaves a row deadline in a pool that no review lists, until its time. It names no row since the deadline index is sealed.
- feat(log, writer)!: a rewind whose receipt is stored is finished from the receipt and the parked base, so it needs no keeper of its private segment. The receipt format is `RTDB-RESTORED\x06`: it keeps the fence of that segment, the custody dependency and the newest erase of each ledger that the writer had read, and a finisher that read less is refused. The segment of the newest restore that a head shows is dropped without its keepers too, so its key is destroyed. Nothing was compiled, tested, proved or generated.
  Owes the builds of `rtdb-fold-core`, `rtdb-log`, `rtdb-writer` and `rtdb-cell`, and the tests of `rtdb-fold-core` (new: `a_mark_covers_another_only_when_it_reaches_every_ledger_of_it`), `rtdb-log` (new: `a_restore_is_parked_from_the_end_that_its_receipt_keeps`) and `rtdb-writer` (new: `a_rewind_is_finished_from_its_receipt_when_its_segment_lost_every_keeper`, `two_finishers_of_one_receipt_show_one_head`, `a_finisher_behind_the_erases_of_the_receipt_or_without_a_readable_one_is_refused`; changed: `a_restore_that_was_given_up_is_never_finished_from_its_record`).
  Owes the Lean build of `RTDB.System.ReceiptFinish` (new), and the shell gates `hold-private-rewind` (6 new rules with 7 mutants), `checkpoint-made`, `deadline-copies`, `durable-writes`, `frame-commitment`, `frame-extension`, `hold-lease-settle`, `inherited-restore`, `seat-roll`, `staged-publication`, `suspension` and `terminal-successor` (changed rules).
  Open: a stamp whose receipt is stored and whose segment then lost its keepers, and a restore whose receipt is proven unreadable, end only with a Drop of the database (next entry). The key of a lost restore segment is destroyed only while the head names that restore as its newest. An ordinary parked segment that lost every keeper has its own entry, at the end of this list.
- fix(cell-records, adapter-server): a hosted `DiscardFork` keeps its receipt under a key of its own, made from the fork's (`ForkRetryKey::discard_receipt_key`). The fork's receipt made a discard by the same caller a key conflict.
  Owes the build and tests of `rtdb-cell-records` (changed: `a_fork_reservation_names_exactly_one_retry_key`) and `rtdb-adapter-server` (new: `a_caller_discards_the_fork_that_it_ordered`), and the shell gate `lifecycle-receipts`.
  Not covered: a fork, its attach and its discard against a real pool.
- fix(writer): a root that dropped sketches is recorded as covered only when each erase job of its chain is armed again. The debt was in the writer's memory only, so a writer that stopped then lost it. Nothing was compiled or run.
  Owes the build and tests of `rtdb-writer` (new: `a_root_whose_erase_jobs_were_not_armed_again_is_withheld_from_its_successor`) and the shell `registered-retained-roots` with its new mutant.
- fix(typed, database, typed-memory, adapter-server): a reader at the cap of a restore who may hold a row that an erase of the undone interval removed gets the answer of an expired cursor, which names the restore, and no marker. `PastRestore`, without which no hosted or embedded feed can answer `Restored`, is made only by a function that judges the erases of `(cap, at]`. A feed over several tables or scopes passes only if each does. Nothing was compiled, proved or run.
  Owes the builds and tests of `rtdb-typed`, `rtdb-typed-memory` (new: `a_reader_at_the_cap_of_a_restore_rebuilds_over_an_erase_of_a_row_it_may_hold`), `rtdb-fold-core`, `rtdb-database`, `rtdb-adapter-server` and `rtdb-host` (new: `adapter_changes_give_no_marker_over_an_erase_the_reader_may_hold`; changed: `sealed_changes_refuses_undone_after_and_through_positions`), Verus `erase_notice` (new: `PastRestore::new`, four laws, the controls `erases_under_a_restore_not_read` and `only_erases_above_the_marker`), and the shells `sealed-changes` (one new rule) and `logkeeper-head-domains` with their mutants.
  By reading: the caller collects every erase of the interval; the contract starts at that list. A reader who only followed rows that were put and erased inside the interval rebuilds without need.
  Open: a feed of an instant series tells of no erased sample on its ordinary pages; over a restore any erase above the cap ends it.
- fix(writer,cell-due): a root that dropped sketches is recorded as covered only when each erase job of its chain is armed again or has run for it: a job that cannot be armed is run by the writer itself. This also repairs the calls of `row_deadlines::arm` and `reconcile_timers` that a64fd331c4 left without the cell, so that commit alone does not build. Nothing was compiled or run.
  Owes the build and tests of `rtdb-writer`, `rtdb-cell-due` and `rtdb-cell`, and the shells `registered-retained-roots` with its new mutant and `keyed-changes`. No test reaches the refused arming of a root that dropped sketches.
- fix(adapter): a signed cut, a sealed read and a sealed changes page name versions, also on a database restored from another region. `SignedCut.frame` (4), `SealedChangesRegistryChanged.frame` (4) and `.inherited` (5) are new wire fields. Nothing was compiled, generated, tested or run.
  Owes the builds and tests of `rtdb-history`, `rtdb-log`, `rtdb-writer`, `rtdb-database`, `rtdb-cell`, `rtdb-adapter-api`, `rtdb-adapter-server` and `rtdb-host` (new: `a_signed_cut_of_an_imported_database_reaches_the_versions_its_frame_states`, `an_inherited_cut_lies_at_or_below_the_birth`, `a_sealed_page_of_an_imported_database_is_judged_by_its_versions`, `the_signed_tip_of_a_replacement_reaches_its_versions`), Verus `answer_evidence` (comment only), and the shells `sealed-changes`, `seal-evidence` and `reader-refuses-below-cutover-floor` with the mutants in `shell_tests/protocols.py` and `shell_tests/read.py`.
  Open: no test reads an ended import over the wire.
- feat(keys,lineage,cell)!: a storage node ends a wait for a lost region only on a statement whose signature by its Cell's Control it checked (`CheckedDestruction`), and the certified image carries the statements its source had taken. Nothing was compiled, tested or run.
  Stored format: the image base is v9, the destruction record is format 2, and the signature domain is `destroyed-region/v2`. Earlier records and images are refused.
  Owes the builds and tests of `rtdb-keys` (`replaced`), `rtdb-unit-store`, `rtdb-lineage` (changed: `a_destruction_is_recorded_for_a_loss_of_the_family_and_covers_no_other`), `rtdb-cell-records` (changed: the founder trust rotation test), `rtdb-erasure`, `rtdb-cell` (new: `an_import_takes_over_the_statements_that_its_image_carries`), `rtdb-writer` and `rtdb-host`, the shells `lost-regions` (4 new rules with mutants, 1 changed) and `founder-authority` (1 changed), and the regeneration of `tools/crate-graph/persisted-names.json`.
  Open: a statement taken after the last base image is not carried, so its region stays outstanding in the second replacement until the operator repeats it. A worker has no Control records and reads no statement.
- fix(database, adapter-server): the refusal of an expired cursor says that no restore was missed only where the history was read (`MissedRestores`); the sealed owner feed, the live owner feed and the owner counter wakes now read it, and the refusals of a feed pin say nothing. The time of a version in an owner feed that no retained batch gives is an error and no longer the least time, and a cursor without a time expires there as in the other feeds. Nothing was compiled or run.
  Owes the builds and tests of `rtdb-database`, `rtdb-adapter-server` (changed: `the_counter_page_and_an_expired_cursor_report_the_same_optional_cap_time`) and `rtdb-host`, and the shell `restore-chain` (one new rule, two changed) with its mutants.
- verify(cow-tree)!: the single-child collapse (8364dd6ec0) is withdrawn (theory 65d9e4017931: its height bound is false and collapse below the root breaks uniform depth). `split_step::cut_balanced` (ceil(n/max) near-equal pages, never 63x64+1) replaces `cut_pages`/`page_width`; `rewrite` returns a page's uncut run and joins every run under max/2 with the next sibling's run (the previous one for the last child) at every height, a single-edge run being joined one level down (`Writer::join`); a root left with one child is that child. Verus `cow_split`: `cut_balanced`, `under_half`, `join_runs`, lemma `balanced_fill`, 3 controls; Lean `CowSplit.balancedSize`, `balancedSize_within`; link `balanced_size` + control. Tests `a_short_page_joins_its_sibling_at_every_height`, `a_balanced_cut_never_leaves_a_lone_tail`.
  Owes Verus `cow_split`, the `cow_split` link run, `lake build RTDB.Repr.CowSplit`, `cargo test -p rtdb-cow-tree`, Bijection `CowLayout.rtdb_page` restated for the balanced cut. Not compiled.
- feat(cell, log)!: pin Logkeeper 9ea3175c (LOG_FORMAT 34), and end a database whose last two segments both lost their keepers. `DeclareLoss` takes `replaced`, every member of the segment before the lost one. Nothing was compiled, elaborated, tested, proved or generated.
  Breaking: `LossEvidence.replaced` and `PreparedTerminal::Loss.survivor` are new stored fields, and the digest of a loss declaration is `v2`.
  Owes `cargo test` for `rtdb-log` (`lost_end`, `segment_continuity`, `seat`), `rtdb-cell` (`decide`, `desk`, `declared_loss`), `rtdb-erasure`, `rtdb-writer`, `rtdb-pool-feed`, `rtdb-host` and `rtdb-adapter-server`, the dependency laws of the pin, and the regeneration of `tools/crate-graph/persisted-names.json`.
  Open: no end-to-end test loses two segments in a row, or gives up a boundary, through `DeclareLoss`. RTDB raises no served-claim incident for the positions of the segment given up.
- fix(writer): the firing gate counts the changes of a reaction's place and not the versions of the database, admits a range that signed history shows to hold none, and takes a longer range in parts. Only source reading and text scans were run.
  Owes the build and tests of `rtdb-writer` (new in `firing_sources.rs`: `a_range_costs_the_changes_of_its_place_and_not_its_versions`, `a_range_over_the_limit_passes_in_parts_that_neither_skip_nor_repeat_a_commit`, `a_ranged_interest_counts_only_the_rows_it_selects`, `missing_history_is_refused_and_never_reads_as_a_range_without_a_change`; in `firing_gate.rs`: `a_range_without_a_source_still_needs_the_one_observation`; in `pipeline/tests/adapter.rs`: `a_firing_passes_after_more_quiet_versions_than_the_gate_takes_changes`, `a_firing_over_more_changes_than_the_limit_passes_in_parts`, `a_firing_steps_over_the_versions_that_a_restore_undid`, `a_firing_over_history_below_the_raised_floor_is_refused`), the build of `rtdb-database`, which reads `CHANGES_UNSIGNED` from `rtdb-writer` now, and the shell gate `authz-firing-gate` (5 new rules, 7 new mutants).
  No law states that the signed row addresses name every change that `ReactionInterests::decide` matches. That holds by reading only. No case runs the keyed arm over a range without a source, and none measures the time the gate holds the writer for 4,096 sources, which it reads from the log one by one.
- fix(aws, release): the metrics agent ships in the RTDB image (`/usr/local/bin/rtdb-metrics-agent`, from the public Prometheus v3.6.0 image pinned by digest), and `pool_contract.metrics` no longer names an image. Owes an image build for both platforms, `rust/release/test_build.py`, the Terraform tests of `rtdb-pool` and `rtdb-cell`, and one task that starts with the agent as user 20000. Nothing was built, planned, applied or run.
- feat(cell, lineage, adapter-server): `Cell.ListForks` names the living forks of a database, the attempts under way and the successor of a lost one, and says whether another fork can follow. A prepared fork judges its parent again once its edge is open, so none escapes the list of a suspended parent.
  Owes the build and tests of `rtdb-lineage` (new: `the_recorded_forks_are_the_children_and_every_attempt_under_way`), `rtdb-cell`, `rtdb-adapter-api` and `rtdb-adapter-server` (new: `a_fork_list_names_only_what_its_caller_reaches_and_counts_the_rest`), the Verus area `fork_list_step` with its two controls, `RTDB.Cell.ForkList`, the shell gates `suspension`, `lifecycle-receipts` and `terminal-disposal` with their mutants, the protobuf code, and the regeneration of `tools/crate-graph/persisted-names.json` (new: `Cell.ListForks`, its four messages, `LifecycleRead::Forks`, `LifecycleReadAnswer::Forks`). No test suspends a parent between the two judgments of a real `prepare_fork`.
- fix(cell, cell-due): the prune that a raised history floor owes on an awake database is sent to its writer (`MaintenanceWork::PruneHistory`). It ran only on the node that claimed the collection, and refused there as long as another node held the writer. Nothing was compiled, tested or run.
  Owes the builds and tests of `rtdb-cell-due` (extended: `maintenance_rearmed_during_a_claim_survives_its_settlement`) and `rtdb-cell`, and the shell `restorable-floor` with its mutants in `shell_tests/log.py`.
  Open: no test sends a prune to a writer on another node.
- fix(log): pin Logkeeper ed2b15cd. From 9ea3175c no format, wire or store version changes. A genesis whose replaced segment disagrees with its header is refused, and the reply of a member counts under the place it was asked at. Nothing was compiled, elaborated, tested, proved or generated.
  Owes the builds of every crate that names Logkeeper, with the test in `writer/src/record_protection.rs` that calls `StateRound::ask`, `cargo test -p rtdb-cell decide` (its replaced segments have ids other than their header's, which `well_formed` refuses now; no call of it on them was found by reading), the Lean estate over the new pin, and the gate `logkeeper-seat-roll` (1 changed rule, 1 new mutant) with the other gates over the pinned source.
- fix(cell,cell-due,writer): an import attempt arms a timer before it writes its birth record and before it publishes its birth root, and the timer takes both back for a replacement that was disposed meanwhile (`DueKind::LateBirth`, `ImportedRoots::recording`). It waits while the disposal is under way. Nothing was compiled, tested or run.
  Owes the build and tests of `rtdb-writer`, `rtdb-cell-due` and `rtdb-cell` (changed: the import test in `region_recovery/root.rs`, `unbound_and_fork_expiry_retire_abandoned_unborn_births_and_protect_accepted_loss_successors`), the shells `lost-regions` (2 new rules with mutants), `due-report`, `erase-follow-up-dues`, `pool-due-move` and `authz-receipt-birth` (1 changed rule each), and the regeneration of `tools/crate-graph/persisted-names.json` (new: `DueKind::late_birth`, `DuePurpose::LateBirth`, `DueKey::LateBirth`).
- fix(cell-due,writer,tx): a due that the pool of its database does not take is a failure (`FireOutcome::NotHandedOver`): it backs off and is told after an hour, also for an erase, whose own alerts come only from its runs. A sketch drop owes the chain's erase jobs from its own append on, in the writer and in a successor that replays it, and the next root's writer runs them. Nothing was compiled or run.
  Owes the build and tests of `rtdb-cell-due` (new: `a_due_that_its_databases_pool_refuses_fails_and_is_told_whatever_its_kind`), `rtdb-tx`, `rtdb-writer` (new: `a_sketch_drop_owes_the_chains_erase_jobs_before_any_root_follows_it`), `rtdb-cell` and `rtdb-host`, and the shells `pool-due-move`, `due-report`, `registered-retained-roots`, `image-frontier` and `shard-flush-erasure` with their mutants.
  Open: a root whose job answers an error because the erase waits lawfully stays withheld while the due of that job cannot be armed, which is the case of an ancestor in another pool on AWS. No alert tells of a root that stays withheld.
- verify(value,format): the time-series Int64 delta column codes its 128-bit deltas with verified `varint::zigzag_u128`/`unzigzag_u128` (arithmetic ZigZag, the same codes as the shift-and-xor helpers it deletes from `format/src/timeseries.rs`). Verus `varint`: 2 functions, specs `encoded_signed_u128`/`decoded_signed_u128`, controls `wide_negative_lands_on_even`, `wide_odd_code_read_positive`.
  Owes Verus `varint` and the rtdb-format time-series unit tests. Not compiled.
- fix(writer): the erase jobs of a sketch drop are armed as due items, and the writer runs them itself only where one cannot be armed, because commits wait while a job runs in its turn. Nothing was compiled or run.
  Owes the build and tests of `rtdb-writer` (new: `the_jobs_of_a_sketch_drop_are_armed_and_run_here_only_when_they_cannot_be`; changed: `a_sketch_drop_owes_the_chains_erase_jobs_before_any_root_follows_it`) and the shell `registered-retained-roots` with its mutants.
  Open: a job that runs in the writer's turn has no time bound: over a cut that an erase overtook, in a successor, and where an arm is refused. Commits wait for all of it, and each new root tries again without a pause.
- fix(cell, cell-records)!: no pool retires over a fork that is prepared or attached in it, and an attach whose fork ended leaves no reservation. A fork could be prepared in a pool that drained, whose nodes then left, so its timer never fired and an erase of its parent waited for good. The retirement now scans after its drain stands, and covers attaches and every timer; a preparation and a claim ask for the drain after their own record stands. The disposal of a fork deleted the attach's record, so a process that reserved for it later could not tell, and a stop in that window left the pool and the name held for good. The end is now a state, `ForkDisposition::Ended`. A loss declared between the publication and the mark let the recovery reserve a pool for the lost fork for good; it now ends the attach first. An attach whose name was taken was refused under every other name by its own unfinished receipt.
  Owes the builds and tests of `rtdb-cell-records` (new: `a_pool_does_not_retire_over_an_armed_timer`, `a_draining_pool_ends_a_claim_and_keeps_an_attach_that_goes_on`, `a_declared_loss_ends_the_attach_of_the_lost_fork`; changed: `the_disposal_of_a_fork_gives_up_what_its_unanswered_attach_held`, `pool_retirement_refuses_a_nonempty_pool_without_appending_a_closure`, `a_closed_destination_cancels_the_source_reservation_and_refuses_new_claims`, `retry_helps_a_move_after_either_partitions_cas_without_another_admission`), `rtdb-cell` (new: `a_fork_whose_name_was_taken_attaches_under_another_one_with_the_same_reservation`, `an_attach_whose_fork_ended_leaves_no_reservation`; changed: `pool_retirement_retries_share_one_receipt_and_closure`, `a_prepared_fork_is_adopted_before_its_route_and_a_stopped_attach_ends_without_its_client`, and the disposal test that lists the register families) and `rtdb-host`, the Verus area `fork_step` with its five controls, the elaboration of `RTDB.System.Multi.PoolRetirement` and `RTDB.System.Multi.ForkPlacement`, the shell gate `route-journal` with its mutants, the census and `tools/crate-graph/persisted-names.json` for `ForkDisposition::Ended` and `RouteWrite::KeepBirth`. A cutover starts from empty fork dispositions (format 9) and route slots (format 6).
  By reading: `prepare_fork` asks after `arm_named`, `name_attach` after the claim, and the journal scan follows the drain. The Lean law states the order and nothing derives it from the production bodies.
  Not covered: no test prepares a fork in a draining pool through the seats. A process that is paused for more than an hour between its read of an open attach and its reservation, and then stops for good, can still leave the reservation.
- fix(erase-ledger, unit-store, writer): an entry or a page of an owed erase that was sent to the recovery bucket and then lost here comes back from that copy with its own bytes. Sealed anew it had other bytes, and the copy refused them at each opening. Each standing refusal is counted now, also one by the copy, and a leftover page whose key is gone no longer stops the erase. Nothing was compiled, tested or run.
  Owes the builds of `rtdb-log`, `rtdb-reclaim-ledger`, `rtdb-unit-store`, `rtdb-erase-ledger` and `rtdb-writer`, the tests of `rtdb-erase-ledger` (new: `what_was_shipped_before_the_mark_comes_back_from_its_copy`), and the shell gate `placed-erase-receipt` (3 new rules and 1 changed, with 5 new mutants and 2 changed).
  Not covered: a store that lost the admission record of the name together with the object. Then nothing says that a copy exists, the object is sealed anew, and the copy refuses it. This is counted, and an operator puts the copy back.
- fix(shells, cli, docs): three source rules follow code that c529f66213 and 9004daef26 moved (the failure step of a due, the grammar of a due marker), and their mutants with them. The rule for a waiting due now also asks that it records no claim, as its name says. The help and the architecture text say what 5906b32b48 changed for a restore without keepers, and that an unchanged restore request can be sent again.
  Owes the shell gates `due-report` and `s3e-typed-refusals`. The patterns and their mutants were only compared with the source by a text scan. That an unchanged operator request is refused once its restore landed holds by reading `Forks::finish_from_receipt`, `restore_locked` and `AdmittedRestore::covers`; no test repeats one.
- fix(identity, cell-records, deploy, cli): one record of a storage domain names its media for all of its pools (`rtdb/domain/<domain>/domain-mutable/rtdb-cell/domain-media/names`), so no two pools of a domain open different media, and `move-domain-media` replaces that one record after it finds every pool bound to the domain. A local path is resolved before it is compared, and a cloud document is refused unless it spells the prefix, the Azure container and the GCS bucket as the provider holds them. Nothing was compiled or run.
  Owes the builds and tests of `rtdb-identity`, `rtdb-identity-issuer`, `rtdb-cell-records`, `rtdb-cell-membership`, `rtdb-cell`, `rtdb-deploy`, `rtdb-host` and `rtdb-cli`, the generated `registers-policy` templates of both Terraform roots with their size limits (`WorkerReadPoolDomain`, `ReadPoolDomain`, `BindPoolDomain`, `BreakGlassDomainRebind`, `DenyForeignPoolDomainWrites` and `DenyPoolDomainSwap` name one more resource), and the shell `logkeeper-head-domains` with its mutants.
- fix(cell-records): a refused retirement says what still needs the pool, and whether it drains. Nothing was compiled or run.
  Owes the build and tests of `rtdb-cell-records` (changed: `a_pool_does_not_retire_over_an_armed_timer`) and the shell gate `route-journal` with its mutants. By reading: the kind and the next time of a timer come from the first key of the time index, whose layout `rtdb-cell-due` writes. A key of another layout is told without them.
- fix(erasure,keys): an erase folds a file's chain of successors at 32 links, on its own path and before it adds its link, so the 65th separate erase of one file no longer makes the file unreadable. Only source reading and `git diff --check` were run.
  Owes the build and tests of `rtdb-keys` (new: `a_fold_replaces_exactly_the_successors_it_was_built_from`), `rtdb-erasure` (new in `passes/erasure/fold.rs`: six tests) and `rtdb-writer` (new in `erasure_suite`: `hundreds_of_erases_in_one_file_leave_it_readable_and_erasable_without_any_rewrite`, `a_parent_and_its_fork_that_erase_in_turn_in_one_shared_file_both_keep_their_views`, `a_pass_that_crashes_before_or_after_its_fold_leaves_every_view_as_it_was_and_a_rerun_completes`), and the shell `page-successors`.
  Open: `RTDB.Erase.PageSuccessors` has no theorem for the fold, and the shell has no rule for it. The history behind a fold still grows by one patch for each erase of the file, and an audit refuses more than 4,096 links of one file. A crash between the fold of the data pages and the one of the metadata, which needs two keyrings, has a test over the links (`a_crash_between_the_folds_of_the_data_and_of_the_metadata_moves_no_reader_and_the_rest_folds_later`) and none over a stored file.
- fix(reclaim,erasure): a walk for the readers of a file ends after 256 rounds and names a database that was still changing. Nothing was compiled or run.
  Owes the builds and tests of `rtdb-reclaim` (new: `a_walk_over_a_family_that_never_rests_ends_and_names_who_was_still_changing`) and `rtdb-erasure`, and the shell gate `reverse-birth` with its mutants (one new). By reading: the projected walk hands an object to the paged walk once one member was read again 256 times, and no test drives that. An outside database that reads nothing counts as ended, which lists its owner once more.
- fix(database): a reader of a label is told of every erase that another database of the family issued, without a look at the labels of the batch at the receiving version (`EraseLine::Inherited`). Nothing was compiled or run.
  Owes the build and tests of `rtdb-database` and `rtdb-host` (new: `a_forks_record_of_its_parents_erase_ends_the_feed_of_a_reader_of_a_label`), and the shells `sealed-changes` (one new rule, one changed) and `version-time` with their mutants.
- fix(cell): a fork in one step, which a Restore uses to keep the undone head, and the successor of a declared loss are refused once their parent has ended, so a fork list that says `never` is final. Before, a birth that stopped before its edge could go on after the Drop. A sealed parent whose cut is still retained can be forked in one step as before, now from the head that was judged.
  Owes the build and tests of `rtdb-cell` and `rtdb-host` (new: `a_birth_that_stalled_over_the_drop_of_its_parent_bears_nothing`), the area `fork_list_step`, the Lean module `RTDB.Cell.ForkList` (only its text changed) and the shell gate `suspension` with its mutants. Not covered: a repeat of a one-step fork whose child was born and whose receipt was not written, after the parent was dropped, answers Gone although the child lives until its unbound timer or its owner ends it.
- feat(writer,erase-ledger,tx): an erase whose ledger entry would lead above half of the 64 MiB that a reader holds is refused before it is recorded, and the operator is told from a quarter on. Before, the erase stood and then stopped every read and every later writer of its database. `WriterOptions::erase_backlog` is gone: nothing ever read it. Only source reading and `git diff --check` were run.
  Owes the builds of every crate that makes `WriterOptions` or `OpenerSettings`, and the tests of `rtdb-writer` (new: `an_erase_that_its_ledger_has_no_room_for_is_refused_before_it_is_recorded`; changed: `a_chain_whose_ledgers_hold_more_than_the_erase_ledger_bytes_is_overloaded_on_erase`), `rtdb-tx`, `rtdb-erase-ledger` and `rtdb-host`.
  Open: nothing shortens a ledger. No test counts `ledger_subjects` against `LineageErasures::subjects` over random erases.
- fix(persisted, tx, database): a version has one time, also after a restore and in a fork at an earlier cut (`surviving_data_time`); the raw batch lookup is bounded by the cap of the file and passes over a batch that a restore took back. Only source reading and text scans were run.
  Owes the build and tests of `rtdb-catalog`, `rtdb-fold-persisted` (new: `a_fork_knows_when_its_first_version_has_no_batch_of_its_own_history`; changed: the restore case of `open_basis.rs` and `batch_upper_bounds_keep_overlapping_and_unbounded_predecessors_across_gaps`), `rtdb-tx`, `rtdb-database`, `rtdb-cell` and `rtdb-writer` (new: `a_guard_at_a_restore_marker_sees_a_row_expire_before_the_batches_that_were_taken_back`).
  Owes Verus `segment_boundary` (`trailing_time`) and `decided_once` (`ForkCap::last_version`, `admits_its_prefix`) with one new control each, and the shells `version-time`, `terminal-successor`, `hosted-history-basis`, `owner-archive-passive` and `funded-clock-range` with their mutants.
  No end-to-end test reads one version of a capped fork before its first write, after it and after materialization. No law states that `Reader::batch` finds the newest batch that the history holds; that is by reading only.
- verify(sql)!: ORDER BY and window ORDER BY sort a decimal by itself through `OrderKey::cmp` (verified `decimal_order::decimals`), not by an F64 cast (`decimal_order_key` deleted); Lean `Relational.decimalOrder_value`, `decimalOrder_eq_iff`, `decimalOrder_shift`, `grid_key_ties`. Nothing was compiled or run.
  Owes `lake build RTDB.Query.Relational`, `cargo test -p rtdb-sql` (sort and window tests) and the acceptance case `direct-sql/ordered-decimal-keys.test`.
- verify(value): byte order is one proved order: Verus `lex::before_is_precedes` (`before` is the byte-at-a-time spec `precedes`) and link area `lex_order` (`link_precedes`: `precedes` is Lean `Relational.bytesBefore`). Nothing was compiled or run.
  Owes Verus on an area that mounts `value/src/lex.rs` (`ordered_selection`, `contributor_page`, `primary_walk`), link `--area lex_order` (2 controls).
- verify(query): vectorized MIN/MAX order by the verified owners: integers by `scalar_order::integers`, doubles by `scalar_order::floats` (the merge's earlier-row tie by `integers` and `reversed`), text by `lex_native::compare`; no `cmp` of its own is left in `vectorized_agg.rs`. Nothing was compiled or run.
  Owes `cargo test -p rtdb-query-operators` (vectorized aggregate tests), Verus `scalar_order` and `ordered_selection` caller sets.
- verify(query): the anti join's direct bucket probe admits a key pair by verified `join_sides::shares_buckets` over `KeyFamily` (`AntiKeyKind` and its hand table deleted); Lean `OuterJoin.sharesBuckets`, `share_of_common_rank`, `ranked_eq_rank`, `equal_keys_share_buckets`, `Controls.sound_rule_shares_numbers`. Nothing was compiled or run.
  Owes `lake build RTDB.Query.OuterJoin`, Verus `join_sides` (+2 controls), link `--area join_sides` (+1 control), `cargo test -p rtdb-query-operators` (join_sides and anti join tests).
- verify(value): `order.rs`'s last hand comparisons decide through the verified owners: a day against an instant (`scalar_order::then` over `integers`), a skipped reading's tie (`then`), a decimal coefficient's sign (`integers`) and two unparsable URIs (`lex_native::compare`). Nothing was compiled or run.
  Owes `cargo test -p rtdb-value` (order tests), Verus `scalar_order` caller set.
- refactor(writer): closure row 1, the publish path's two remaining choices are verified decisions. `publish_order::publication_kind` (Reload / Applied / Anchored: applied receipts only with one per frame and every anchor witnessed) and `publish_order::promotes` (the staged speculation stands for the replay only when it serves under the group's epoch at the applied head) replace the inline conditions in `publish_staged_with_evidence`; multi-replay rule rebound to the calls (its mutant on `receipts.len() == group_size` still applies; mutants on the `promotes` arguments are owed in shell_tests/writer.py, held back by the peer window). Nothing was compiled, verified or run.
  Owes cargo check -p rtdb-writer, Verus `retained_watch_ack` (new controls `publication_applied_in_part`, `publication_applied_unwitnessed`, `promotes_another_writers_speculation`, `promotes_a_speculation_off_the_head`), shell gate `multi-replay` with its mutants.
- feat(maintenance,writer): `rtdb_erasure_behind_total` and `rtdb_erasure_throttle_total` are counters with alerts and no longer only log fields, they rise once a minute while the state lasts, and a planning node warns from the removal rate that it measures. The refusal of writes is still judged at the configured rate. Only source reading and `git diff --check` were run.
  Owes the builds of `rtdb-maintenance`, `rtdb-writer` and `rtdb-host`, the tests of `rtdb-maintenance` (new in `jobs/removal_pace.rs`: three tests) and the shell `erasure-removal`.
  Open: no test takes a database through a planning round that falls behind and reads the counter. A restart forgets the measured rate. The state is told by the node that plans the database, so nothing is told while no node plans it.
- verify(cow-tree): Lean `Repr.CowBalanced` states where `cut_balanced` puts each item: `cutBalanced` (the cut at width base+1 of the first extra*(base+1) items, then at width base), `balanced_places` (item k on page `balancedPage` at place `balancedPlace`), `cut_length`, `balanced_extra_le`; control `uniform_misplaces` (4033 edges: the old k / splitWidth place of edge 4032 is 0, the balanced one 62). Bijection's `CowLayout.rtdb_page` is restated on it once its RTDB pin passes this commit.
  Owes `lake build RTDB.Repr.CowBalanced`. That `cutBalanced` is the list `cut_balanced` returns is read, not linked. Note for the cow_split owner: `CowSplit.balancedSize_within` uses `if_false`, deprecated in Lean v4.35 (`ite_false`); warnings are errors. Not elaborated.
- feat(cell, writer, log)!: an explicit Drop ends the parked base under a restore whose receipt is proven unreadable, and under a stamp with a receipt whose segment lost its keepers. The second needs the operator's `lost_keepers` in the drop order. The End record keeps the reason: `over_restore` of the terminal control record is now `null` or the reason instead of a boolean. Nothing was compiled, tested, proved or generated.
  Owes the builds of `rtdb-log`, `rtdb-writer`, `rtdb-cell`, `rtdb-adapter-server` and `rtdb-host`, and the tests of `rtdb-cell` (new: `a_drop_ends_the_base_under_a_restore_with_an_unreadable_receipt_or_a_stamp_without_keepers`, `a_drop_ends_a_database_under_a_stamp_only_with_evidence_of_its_lost_keepers`; changed: `an_operators_drop_names_the_writer_it_suspended`, `a_drop_ends_the_base_under_a_restore_that_nobody_can_finish_over_a_lost_erase_entry`).
  Also a fix: the keeper ids of a loss are stored as hexadecimal text. They were 128-bit integers inside an untagged JSON enum, which serde cannot read back, so the record of a declared loss with real keeper ids could not be read (new test: `a_terminal_record_keeps_keeper_ids_of_128_bits`).
  Owes the shell gates `hold-private-rewind` (3 new rules, 8 new mutants), `terminal-successor` and `drop-deadline` (changed rules).
  Premises by reading: a receipt of either kind is stored before the private head is parked, and it is written once and never deleted while the restore is pending. The private segment holds at most one record, and that record places and lifts no legal hold.
- fix(log): pin Logkeeper 38e817f0. From ed2b15cd no format, wire or store version changes. A keeper that cannot reach its register for one `hint_ttl_secs` (30 s) answers nobody, also for reads and fences, until it reaches it again. So an outage of the registers bucket stops reads that need a keeper. `TenureWait::begin` takes the loss evidence; RTDB does not call it. Nothing was compiled, elaborated, tested, proved or generated.
  Owes the builds of every crate that names Logkeeper, the Lean estate over the new pin, and the gates over the pinned source, whose 141 rules and 127 mutants were only searched as text.
- fix(log, cell, terraform): pin Logkeeper 42b38c20 and adopt what it says of a stopped keeper. The testkit of the earlier pin 38e817f0 did not compile (`TenureWait::begin`). From 38e817f0 no log format, wire or store version changes; the hint entry has a new state, `Stopped`, which older builds cannot read. `Bucket::put_retired` takes no bytes any more. A keeper's unit ends with 75 or 74 when its store stopped. `keeper.sh` reads `logkeeper/keeper-leave/v2`, and `keepers.leave_max_segments` passes `--max-segments` on. A declared loss that keepers did not answer names the hint bucket (`decide::loss_unanswered`). Nothing was compiled, elaborated, tested, proved or generated.
  Owes the builds of every crate that names Logkeeper, the tests of `rtdb-cell` (new: `a_loss_that_keepers_did_not_answer_names_the_hint_bucket`), `keeper-fleet/tests/leave.sh` (changed), the Terraform tests of `rtdb-cell` and `keeper-fleet`, the Lean estate over the new pin, and the gates over the pinned source.
- fix(tx, erasure, fold-persisted, catalog): an erase by unit and each fork's resolution name the rows of dropped tables and of earlier generations (`dropped_typed_tables`), and the purge finds the versions that a restore in place undid by their unit in the files (`Erased::undone_files`, `held_versions_of` over unit postings). Before, such an erase was reported purged while those rows were stored. No stored form changed. Nothing was compiled, tested, proved or generated.
  Owes the build and tests of `rtdb-typed`, `rtdb-catalog`, `rtdb-fold-persisted`, `rtdb-tx`, `rtdb-erasure` and `rtdb-writer` (new: `an_erase_names_and_purges_the_rows_of_a_dropped_table_and_of_an_earlier_generation`, `a_drop_between_an_erase_and_its_purge_keeps_no_stored_row`, `a_forks_resolution_names_the_rows_of_a_table_the_fork_dropped`, `a_purge_finds_the_version_a_restore_undid_that_no_erase_entry_names`; extended: `a_legal_hold_captures_a_retained_version_after_its_table_is_dropped`), the Lean builds of `RTDB.Erase.UndoneRows` and `RTDB.Erase.NamingEntries`, and the shell gates `erased-units`, `held-image-erasure`, `page-successors` and `segment-unit-filter` with their mutants.
- fix(cell, cell-records)!: the hour before an ended fork attach is forgotten counts from a time in its record (`ForkDisposition::Ended::seen_at_millis`, written once by the first recovery that sees the end; family format 10), so no restart of a control process starts it again. The refusal of a retirement over an armed timer says that only a node of that pool fires it. Two calls that declare the same loss answer the same end wherever the slower one fails after the faster one sealed: `declare_lost` judges the head again before it returns any error, and not only an error of the seal. Nothing was compiled, tested or proved.
  Owes the builds and tests of `rtdb-cell-records` (changed: `the_disposal_of_a_fork_gives_up_what_its_unanswered_attach_held`, `a_pool_does_not_retire_over_an_armed_timer`, `a_draining_pool_ends_a_claim_and_keeps_an_attach_that_goes_on`, `a_declared_loss_ends_the_attach_of_the_lost_fork`) and `rtdb-cell` (new: `a_call_whose_birth_finds_the_loss_sealed_answers_it` in `declared_loss`; changed: the desk's attach recovery and the disposal census), the Verus area `fork_step` with its five controls, the shell gates `route-journal` (one new mutant) and `scoped-delivery` with their mutants, and `persisted-names`.
- fix(cell, cell-records, adapter-server)!: a declared loss records the version that the lost database and its successor share (`Seats::surviving_cut`), and `Gone{Dropped}` is answered only for a recorded drop (`name_gone`, `head_evidence::ended`). Nothing was compiled or run.
  Owes the build and tests of `rtdb-cell-records` (changed: the loss case of the binding test), `rtdb-cell` (changed: `gone_tells_a_drop_a_loss_and_a_rebind_apart`, `a_loss_whose_caller_stopped_after_the_seal_is_finished_by_any_later_caller`; new: `only_the_end_of_a_drop_is_told_as_a_drop`), `rtdb-adapter-server` and `rtdb-host` (changed: `a_declared_loss_answers_the_prefix_its_successor_shares`), and the shell gate `scoped-delivery` with seven new mutants.
  Not covered: no test records the cut of a successor that was born from an offset fork or an imported root. That the register and the birth root of a living successor stay is by reading.
- feat(api)!: a page always says what it found of custody versions: `EdepEvidence.none_through` names the position up to which the server looked, and a page without evidence is refused (`rtdb_adapter_api::evidence::edep::admit`). Nothing was compiled, proved or run.
  Owes the generated protobuf code and descriptor of `rust/proto/data/evidence.proto`, the freshness of `tools/crate-graph/persisted-names.json` (one entry added by hand) and of `census.tsv`, the build and tests of `rtdb-adapter-api`, `rtdb-adapter-server`, `rtdb-database` and `rtdb-host`, the Verus area `erase_evidence` with three controls, and the shells `edep-mask-hit`, `edep-wire-cutover` and `read-reply-edep` with their mutants.
- fix(cell): give up a replaced segment only on proof. Any error of the boundary recovery gave up its records once the operator had named every member, an outage of the object store included. Now each member is asked in the birth and again right before the seal, silence counts only for a member named by its id, and any other answer refuses. The control record of the End names what was given up and who stated it. Nothing was compiled, tested, proved or generated.
  Owes `cargo test -p rtdb-log lost_end`, `cargo test -p rtdb-log a_replaced_segment_is_given_up`, `cargo test -p rtdb-cell decide`, the other tests of `rtdb-cell` (`tests/declared_loss.rs`, the desk and act tests, which take the new `stated_by`), `cargo test -p rtdb-host --test cell`, the doc test of `GivenUp`, and the gate `checkpoint-made` with its mutants in `shell_tests/log.py`.
  Open: no case drives a whole declaration over two lost segments. An error of the object store, a key or a permission is covered by its code in `keepers_gave_nothing` alone. A member that first answers during the seal's own fence round is not asked. No theorem states the half of X-4 about the replaced segment.
- feat(host, deploy, terraform)!: every incident line reaches an alert. The process counts the `ERROR` lines of `rtdb::incident` in its subscriber and writes them at every configured level, `rtdb_incident_lines_total` exports the count with every metric module, and `RtdbIncidentLogged` alerts on it. A control process takes `engine.modules` and exports, with role `control`; `rtdb-cell` gives its task the metrics agent of a pool's task when `keepers.metrics` is set. Without a metrics workspace a control process still has its log only. Nothing was compiled, tested, planned or applied.
  Owes the builds and tests of `rtdb-host` (new: `an_incident_is_written_and_counted_at_every_configured_level`; changed: the worker's OTLP test; `ControlSections` literals) and `rtdb-deploy` (new: `a_control_config_takes_its_metric_modules_and_no_other_engine_setting`), `tofu fmt` and `tofu test` in `aws/terraform/rtdb-cell` (new: `control_sends_its_metrics_to_the_keepers_workspace`), `promtool check rules monitoring/rtdb-alerts.yml`, the shell gates `authz-authority-cut`, `drop-deadline`, `membership` and `telemetry-network`, and `persisted-names`.
- fix(fold-persisted, writer, cell): a writer recovers below a damaged newest root object where an older kept root and the whole log answer, and otherwise is refused with the new code `rtdb/root-damaged`. `newest_replay_base` returns `ReplayBase`. New series `rtdb_root_object_damaged_total` with the alert `RtdbRootObjectDamaged`. Nothing was compiled, tested or run.
  Owes the builds and tests of `rtdb-fold-persisted` (changed: `a_damaged_object_of_a_released_root_stops_no_recovery`, `a_damaged_root_object_stops_no_search_that_another_root_answers`; new: `an_empty_birth_root_answers_below_a_damaged_first_root`), `rtdb-writer` (new: `a_writer_recovers_below_a_damaged_newest_root_from_the_whole_log`, `a_damaged_root_that_nothing_answers_for_is_refused_until_its_object_is_put_back`) and `rtdb-cell`, the shell `retained-trust-predecessor` with its mutants in `shell_tests/transaction.py`, and the regeneration of `tools/crate-graph/persisted-names.json`.
  Open: no proof covers `kept_below_damage`. The operator steps in `dev/architecture/writer.md` were read in the code and not tried.
- fix(host, cell, cell-membership): no component of a node, worker, follower or stateless reader starts before its pool was confirmed, after its first advertisement, to have the media it opened (`MembershipAgent::enter`, `HostDriver::enter_with`). Nothing was compiled or run.
  Owes the build and tests of `rtdb-cell-membership`, `rtdb-cell`, `rtdb-host` and `rtdb-cli` (new: `no_component_runs_and_nothing_serves_before_the_process_entered_its_pool`, changed: `a_process_enters_only_where_the_media_it_opened_are_its_pools`), the shell `logkeeper-head-domains`, and a test of a register outage between the advertisement and the confirmation, for which there is no store double.
- fix(adapter-server): an Attach that inherits its audience no longer asks for Read (`BoundLifecycle::run`). A grant with Shape and Recover over the cell, or with Recover over the parent, was refused each Attach, so whoever split a range could not publish its children. A fresh audience still asks for whole Read and Export. No wire or stored form changed. Nothing was compiled, tested or proved.
  Owes the build and tests of `rtdb-adapter-server` (new: `an_inherited_attach_needs_no_read`) and the shell gates `lifecycle-receipts` (one changed rule) and `authz-copy-publication`.
- verify(cow-tree)!: the writer's sibling merge and root rule are verified decisions, and no page below the root is written short (theory round 15 `Short(Run)`/`graft`). `split_step` (Verus `cow_split`): `full` is the guard of every non-root cut (of the page's level and at least max/2; `Writer::cut` refuses otherwise, `Writer::publish` is the root's unguarded cut); `placement` places a rewritten child's run (cut when full, carry a short one into the next sibling, join the last with the page before it, hand it up uncut, below the branch's level, when it is the branch's whole content); `join_step` concatenates runs of one level and grafts a lower run down the higher one's adjacent spine (first edge on the left, last on the right) until the levels meet; `top` makes no item no tree, one edge the root, and cuts and lifts anything else. Lemmas `one_root_page`, `lift_shrinks`, `join_keeps_full`; 4 new controls, `under_half` folded into `full`. The 6ac47ac335 write-then-reload of a single short page and the root's single-child descent are gone. A tree written before 6ac47ac335 may hold a short page below its root, which the guard refuses to graft into or cut short: reset such a store (zero-user rule).
  Owes Verus `cow_split` with its controls, the `rtdb-cow-tree` unit tests (`a_short_page_joins_its_sibling_at_every_height` traced by hand: root height 1, 34 children), Bijection `CowLayout` check of the landed shape (theory round 15). Not compiled.
- verify(value): the big-integer DECIMAL order is verified `decimal_order::numerals` (signs, leading-digit places, zero-padded digits; no power of ten built), so `compare_decimals` decides `decimal_order` on both paths; Lean `Relational.numeralValue`, `numeralText`, `numeralValue_append_zeros`, `numeralOrder_value`, control `unpadded_digits_misorder`. Trusted: `num-bigint` radix-10 text is a numeral. Nothing was compiled or run.
  Owes `lake build RTDB.Query.Relational`, Verus `decimal_order` (+4 controls), link `--area decimal_order` (+2 controls), `cargo test -p rtdb-value` (`numerals_order_by_value_at_any_size`, order tests).
- fix(writer,database): a database whose versions run ahead of its log has no child (`rtdb/fork-offset-source`), and a feed judges its witnesses and its deadline at the time its version has after a restore. Only source reading and text scans were run.
  Owes the build and tests of `rtdb-catalog`, `rtdb-writer` (new: `an_imported_database_has_no_child_yet`; changed: `an_erase_of_a_lost_replacement_reaches_every_unflushed_successor`), `rtdb-database` and `rtdb-host` (one new assertion on a restored database), the name snapshot `tools/crate-graph/persisted-names.json` (one new code), and the shells `registered-retained-roots` and `change-feed` with their mutants (four new).
  Open: no test waits on a feed over a restore whose cap lies before a deadline that the undone batch had passed.
- fix(reads): a keyed lane ends at an inherited erase, whose record signs no address (`check_unsigned_erases`), and an open feed is woken by it (`IndexHead::address_coverage`). Nothing was compiled or run.
  Owes the build and tests of `rtdb-fold-persisted`, `rtdb-database` and `rtdb-writer` (new: `a_lane_ends_at_an_erase_that_signed_no_address`), the Verus area `feed_delivery` (one new control) and the shells `row-addresses` and `authz-firing-gate`. The lane has no hosted test over a fork.
- verify(format): `VersionedRetractions::record_delta` places a delta through one verified step, `retraction_cut::slot_at` (Verus `retraction_cut`): the seen prefix it strips against, and a merge into the last seen delta exactly when one is recorded at that version; otherwise the new delta is inserted at the prefix's end and the deltas stay ascending (lemma `inserted_ascends`). 2 new controls.
  Owes Verus `retraction_cut` with its controls, the `rtdb-format` unit tests. Not compiled.
- refactor(typed): one contracted function, `judge_step::unchanged_conflict`, gives the verdict of an `unchanged` guard, and only it makes an `Observed`. The instants of a version are `filter/instants.rs`, which `ValidTime` and `ValidSelect` call. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-typed`, `rtdb-typed-memory` and `rtdb-tx`, Verus `adapter_submit_judge` (new controls `guard_found_expiry_is_dropped`, `guard_found_movement_is_dropped`, `guard_window_stops_before_the_commit`), `decided_once` and `receipt_visibility` (shared file), Lean `RTDB.Transaction.GuardAnswers`, link `--area unchanged_guard` (5 theorems, 3 controls) and the shell gates `row-expiry`, `adapter-judge-step` and `decisions-refuse` with their mutants.
  Open: no instance of `GuardAnswers.Evidence` exists.
- fix(erasure,writer): one fact, whether an audit judged a root, decides the erase pass, the purge receipt and a fork's clean birth. A pass skipped a pending root over files of older masks, a receipt could follow, and a fork above such a root was taken as clean. New progress records `RootOwed` and `RootsJudged`, `Walked.knew`, `WriterReclaim::owe_root`; Lean `RTDB.Erase.PendingRoot` (5 controls). Nothing was compiled or run.
  Owes `lake build RTDB.Erase.PendingRoot`, Verus `erase_joins` (controls `skip_an_unjudged_pending_root`, `pass_over_an_unjudged_root`, `trust_a_position_above_an_owed_root`), link area of `starts_clean`, shell gates `answer-guard`, `purge-receipt`, `placed-erase-receipt`, `owner-mask-fence`, `erase-retirement`, `registered-retained-roots`, `durable-writes`, `cargo test -p rtdb-erasure -p rtdb-writer` with `a_successor_owes_the_erase_jobs_over_files_its_predecessor_published_and_never_rooted` (it failed before this change), and the regenerated `tools/crate-graph/persisted-names.json`.
- fix(cell): a loss does not give up a segment over a root object that does not open. RTDB main did not compile since `f724a4c03a`, which read the answer of `newest_replay_base` as an image. A `ReplayBase` now gives the older root only together with the refusal of the newer one. Nothing was compiled, tested, proved or generated.
  Owes the builds and tests of `rtdb-fold-persisted` (one new assertion), `rtdb-writer` and `rtdb-cell` (new: `a_damaged_root_at_the_end_of_a_replaced_segment_is_no_loss`), and the gates `checkpoint-made`, `retained-trust-predecessor` and `seal-evidence` with their mutants (three new, two changed).
  Open: a root object that the register released is not looked at, whether it opens or not, because collection may have deleted its files.
- fix(cli, trust)!: `due-signing-key` refuses a pool without a storage domain and confirms the pool's media again between the storing and the activation of the key. Nothing was compiled or tested.
  Owes the builds and tests of `rtdb-trust` (changed: `signer_activation_publishes_only_the_key_reopened_from_custody`), `rtdb-cell-records`, `rtdb-auth`, `rtdb-adapter-server`, `rtdb-host` and `rtdb-cli`.
  Open: a key that is activated between the operator's copy of the keys and the start of `move-domain-media` is not in the new key home. The text of the command forbids it, and nothing checks it.
- fix(log, writer, cell): a parked segment that lost every keeper is dropped. The genesis comes from its archive pack, once each keeper signs that it stores nothing of the segment or an operator recorded its store as destroyed (`probe_parked_segment`, `DatabaseLog::probe_stored_nowhere`). A fenced segment whose records no keeper can return is dropped by the same proof (`segment_stored_nowhere`). No stored form changed. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-log` (new: `an_undecided_segment_is_not_lost_and_a_failed_proof_is_an_error`), `rtdb-writer` (new: `a_parked_segment_without_keepers_is_dropped_once_the_loss_of_their_stores_is_recorded`, `a_statement_never_drops_a_parked_segment_that_one_keeper_still_holds`), `rtdb-cell` and `rtdb-cli`, and the shells `disposal-tombstone` and `restorable-floor` with two new rules each and five new mutants.
  Not covered: the operator's statement is a premise. The next entry closes the other gaps that stood here.
- fix(writer, reclaim-ledger, erasure, keys)!: a segment that lost every keeper is dropped wherever it stands, and nothing reports an erase while a copy outside the keepers opens. Collection keeps the archive pack that describes a segment until its drop is settled (`segments_owed_a_drop`, incident `rtdb_erasure_segment_undropped_total`, alert `RtdbErasureSegmentUndropped`). An older rolled segment and the parked segment in `history_writer_needed` are described by the archive too (`SegmentDescriptions`). The drop destroys the key of the staged fork filter in the birth root, and a loss successor keeps no filter (`ForkRoot::after_loss`: the stored field may be empty there). A Drop ordered by a person also ends a restore whose receipt lost its unit key. Nothing was compiled, tested, proved or generated.
  Also a fix: a damaged or diverged key home was reported as a damaged unit (`corrupt-unit`), so a Drop could take a healthy receipt for an unreadable one. It has its own code now, `rtdb.storage/key-home-damaged`, and refuses the Drop.
  Owes the builds of `rtdb-blob`, `rtdb-keys`, `rtdb-log`, `rtdb-reclaim`, `rtdb-reclaim-ledger`, `rtdb-fold-persisted`, `rtdb-erasure`, `rtdb-writer` and `rtdb-cell`, and their tests. New: `a_pack_stays_until_the_drop_of_its_segment_is_settled`, `an_owed_pack_is_overdue_a_margin_after_its_last_retry_ended`, `a_segment_owes_its_drop_until_its_row_is_settled`, `the_archive_keeps_the_pack_of_an_undropped_segment_and_reports_it`, `a_replaced_segment_without_keepers_is_described_by_the_archive`, `the_staged_filter_alone_destroys_the_key_of_the_birth_record`. Changed: the error map of the key rings, the birth root codec test and `a_drop_ends_the_base_under_a_restore_with_an_unreadable_receipt_or_a_stamp_without_keepers`.
  Owes the shells `restorable-floor`, `reverse-birth`, `staging-disposal`, `disposal-tombstone` and `hold-private-rewind` with their mutants in `log.py`, `reclamation.py` and `writer.py`, and `promtool check rules` over `monitoring/rtdb-alerts.yml`.
  New since: `a_parked_segment_without_keepers_needs_the_history_writer_once_their_stores_are_stated_lost` and `the_drop_of_a_lost_birth_segment_takes_the_staged_filter_of_its_fork` (`rtdb-writer`).
  Not covered: that no other code stores a record's ciphertext is by reading every use of `StoredFrame.ciphertext`; no law says it.
  Open: two consecutive segments that both lost every keeper, the older one replaced and not parked, stay: Logkeeper finds the end of the older one through the newer. A segment that never held a record has no pack, so nothing describes it once its keepers are gone. The segments of an ended database are retired without a puncture, so the selection in the birth root of a filtered fork opens until its disposal, and so it does for a child that has not written its birth record.
- fix(adapter-api, adapter-server, reads): a page without a cut is admitted only for a family's subjects, a footprint states its page's custody dependency, an erase event from below a fork's cut is judged as inherited, and the refusals of sealed changes and owner feeds carry the erase that refused them. Nothing was compiled or run.
  Owes the build and tests of `rtdb-adapter-api`, `rtdb-adapter-server`, `rtdb-cell` and `rtdb-database` (new: `only_a_page_of_family_subjects_names_no_cut`, changed: `a_footprint_that_states_another_dependency_refuses_its_page`), the Verus area `erase_evidence` (one new control) and the shells `edep-wire-cutover`, `authz-read-release`, `owner-archive-passive` and `sealed-changes`. No test holds a filtered fork whose row keeps an inherited erase event.
- fix(cell, adapter-server): `PendingRowDuesPage.through` is opened by its own frame (`frame`, 10) or by the birth record (`inherited`, 11). A fork that had committed nothing was refused its pending dues before, and on a database restored from another region the seal named a position that is not the cut. Nothing was compiled, generated, tested or run.
  Owes the protobuf code, the builds and tests of `rtdb-cell` (changed: the pool move and the suspension tests check the version that the frame states) and `rtdb-adapter-server`, the shell `pending-dues-scope` with its new mutant, and the regeneration of `tools/crate-graph/persisted-names.json`.
  Not covered: a page of an import, and one at the birth cut of a fork.
- fix(adapter-server): a database subscription whose head cannot be read twice in a row ends with the refusal. The failure was taken for no news, so a subscriber whose range owner hid an advance was never told while its head stayed unreadable. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-pool-feed` (new: `a_head_unread_twice_in_a_row_is_told`) and `rtdb-adapter-server`, Verus `feed_freshness` (one function, two laws, one control) and the shell `error-as-answer`, which no longer excepts `pool_watch/subscription.rs`.
  Not covered: no test drives a subscription over a head register that refuses.
- feat(native-api, session, cell-records, cell, tx)!: native Transact and TxStatus refuse a key without a horizon, a client's key leaves its call only as a digest, and a key birth holds no clear actor or key, lies at most an hour ahead and tells when its sweep is late. Owes the protobuf code of `rtdb.v1` (`RetryKey.perpetual` is reserved), the build and tests of `rtdb-tx`, `rtdb-session`, `rtdb-native-api`, `rtdb-cell-records`, `rtdb-cell` and `rtdb-host` (new: `a_binding_is_judged_by_the_longest_window_and_the_clock_skew`, `a_binding_holds_neither_its_actor_nor_a_key_that_is_no_digest`, `a_horizon_that_no_writer_admits_is_not_bound_and_a_made_binding_still_answers`; the native tests of `rtdb-host` now send keys half an hour ahead of the system clock), a run of `bench/scripts/v1_transact_commits.py`, and the shell gates `authz-receipt-birth`, `view-cache` and `window-pending` with their mutants. No test drives a node to `rtdb_key_births_late_total`. Laws and mutants were matched as text only.
- refactor(adapter-server): the last position that a subscription reported is `opening::Reported`, which moves only in its contracted `report`. The opening round and every feed entry go through it. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-adapter-server` (new: `a_subscription_reports_each_advance_once_and_in_order`), Verus `watch_opening` (three functions, one law, one control) and link `--area watch_opening` (`follow_is_reported`).
  Open: `WatchOpening.Sampled` has no instance.
- fix(cell, keys): the keys of a recovery bucket are destroyed only on a keeper round that lies wholly at or past the expiry of the bucket. One fast host clock destroyed live buckets for good before. Nothing was compiled or tested.
  Owes the builds and tests of `rtdb-keys` (new: `a_bucket_is_expired_only_on_a_round_that_ended_at_or_past_its_expiry`), `rtdb-cell` (new: `a_host_clock_that_runs_fast_destroys_no_live_bucket_and_registers_no_later_one`) and `rtdb-host`, and the gate `recovery-certificate` with its new mutant.
  Open: a fast clock still raises the witness time of the Cell record for every later reader, so certificates are refused as expired until true time catches up. `RecoveryActivation` names it.
- feat(cell-records, cell, adapter-server)!: the end of a disposed database is recorded for good (`EndedDatabase`, control family `ended-database`) before its birth record goes, and is told to a grant that names the id and its birth key. Every read of an ended database answers what its End says; a lost one was told as `Ended` by the suspension read, the terminal replay and the pending row dues, and a dropped one as unspecified by the serving scope. Nothing was compiled or run.
  Owes the builds and tests of `rtdb-cell-records` (new: `the_first_recorded_end_stands_and_answers_only_its_own_birth_key`), `rtdb-cell` (changed: `only_the_end_of_a_drop_is_told_as_a_drop` and two disposal tests), `rtdb-adapter-server` (new: `the_end_of_a_disposed_database_is_told_only_to_a_grant_that_names_its_id_and_birth_key`) and `rtdb-host`, the generated code of `refusal.proto` (comments only), `persisted-names`, and the shell gates `drop-deadline` (four new mutants), `scoped-delivery`, `terminal-disposal`, `terminal-split` and `lifecycle-receipts`.
  Not covered: a database whose registers were disposed of before this commit has no such record and stays unknown.
- refactor(cell-due, writer, cell)!: the due kind `sweep` is gone. No code outside a test armed it, so the weekly check of an open erase that it promised never ran. Its fire also answered `Done` when another node held the writer, so a pass that did not run was settled. The erase keeps its own due, which comes again until its job is done. Nothing was compiled or run.
  Owes the builds and tests of `rtdb-writer`, `rtdb-cell-due` (new: `an_open_erase_owes_its_job_now_and_nothing_else`), `rtdb-cell` and `rtdb-cell-records`, the shells `terminal-disposal` (one rule and mutant on `Collect` in place of the sweep), `pool-due-move` and `hold-stream-takeover` with their mutants, and the regeneration of `tools/crate-graph/persisted-names.json`.
- fix(membership, host): a process waits at most five minutes to enter its pool and then ends with an incident, is advertised as draining until then, checks that its advertisement still holds after the confirmation, and runs its exporters and watches meanwhile. Nothing was compiled or run.
  Owes the build and tests of `rtdb-cell-membership`, `rtdb-cell` and `rtdb-host` (new: `a_process_enters_on_a_confirmation_while_its_advertisement_holds_and_waits_only_so_long`), the Verus area `membership_step` (two new controls) and the shells `logkeeper-head-domains`, `membership` and `plaintext-egress`. No test holds a register outage of five minutes, and none reads a published metric of a process that waits.
- verify(query,value): the anti join's two read facts become verified decisions: `join_sides::reader_family` (a column's family holds every key its reader yields, `reader_rank`) and `scalar_order::integral` (a double that is an integer hashes as that integer in `KeyHash::scalar`, `Some(n)` whenever `int_float` ties them); `ScalarColumn::reader` states the Arrow reading. Hash values are unchanged. Nothing was compiled or run.
  Owes Verus `scalar_order` (+3 functions, +3 controls) and `join_sides` (+1, +1 control), `cargo test -p rtdb-value` (`integral_is_the_integer_a_double_equals`), `cargo test -p rtdb-query-operators` (join, group and key hash tests), `lake build RTDB.Query.OuterJoin`.
- feat(cell-due,cell,writer)!: first part of the request between pools. A pool move no longer reads or writes another pool's queue by way of the adoption. `adopt` arms in its own pool what the adopted head and its catalog owe (`OwedAtMove`: the set of the newest root, row deadlines, reaction conversions, fired entries and the leases of staged indexes), writes no cover, and records its exact set without arming it through the route (`DueReporter::record_adopted`). `mark_moved` lists only its own queue, has the destination arm what it holds, checks the move and removes by the generation read (`retire_move`). Each arm of a due that follows its database now names the database that it acts for (`asker`), and `DueStore` has a port for the queues of other pools (`PoolDues`), which no process sets yet, so the arm still writes the destination's queue itself. Nothing was compiled, tested or proved.
  Owes the build of `rtdb-cell-due`, `rtdb-cell`, `rtdb-writer`, `rtdb-erasure`, `rtdb-database` and `rtdb-adapter-server` with their tests (changed: `the_source_of_a_move_hands_over_what_it_holds_and_only_while_the_head_selects_the_move`, the pool move of `row_deadline_tests`), Lean `RTDB.Erase.MovedCopies` (text only) and the shell gates `pool-due-move`, `row-deadline-move`, `deadline-copies`, `due-report`, `hold-close-due`, `erase-follow-up-dues`, `erase-retirement`, `placed-erase-receipt` and `drop-deadline`.
- feat(keys, cell)!: the recovery witness has no record that holds all databases of a cell. The live buckets lie in 256 pages by a digest of the database, a closed bucket leaves nothing behind, and a barrier or manifest above 350 KiB is stored in parts under its digest. A cell with more than about a hundred databases lost its coverage before. Nothing was compiled or tested.
  Owes the builds and tests of `rtdb-keys` (new: `a_cell_with_more_databases_than_one_item_holds_keeps_its_coverage`, `closed_buckets_leave_nothing_behind_on_their_page`), `rtdb-cell`, `rtdb-adapter-api` and `rtdb-adapter-server`, and the gate `recovery-certificate` with its two new mutants.
  Open: a page holds about 500 live buckets, and a full one refuses to register more, which its log line names. Each node reads the manifest and its pages every ten seconds. A reply with the certificate of a very large cell was not checked against the message limits of gRPC and the peer protocol. Barriers and manifests are never deleted from the table.
- feat(erase-ledger, writer, host)!: `domainStorage.eraseLedgerBytes` states the node memory that one database's erases may fill (256 MiB, or a quarter of the execution memory where that is less; at most half of it). Only a new erase is refused above it, and the refusal names the bytes to set. Reads, new writers and family resolutions pass above it, so an ancestor's later erases stop no fork. The ledgers are charged to the node (`ErasureReader::charged_to`), held past its budget where it has no room, and reported. The masks hold flat maps and shared slices (`RowBoundaries`) in place of one map and one set for each row, and a subject counts 192 bytes in place of 64. An erase that fits no log record says that no setting changes that. The size parameter is gone from every reader of the ledgers, from `ErasureOptions`, `Catalogs`, `ParkedFloor` and `DomainJobs::new`. Nothing was compiled, tested, proved or generated.
  Owes the builds of every crate that names those types, `cargo test --locked -p rtdb-fold-core erasure`, `-p rtdb-erase-ledger` (new: `the_ledgers_a_reader_keeps_are_charged_to_the_node_and_never_refused`), `-p rtdb-writer` (new: `a_fork_reads_and_writes_on_however_much_its_ancestors_erase`; changed: `an_erase_that_its_ledger_has_no_room_for_is_refused_before_it_is_recorded`), `-p rtdb-host the_erase_ledger_takes_what_the_node_can_hold`, the Terraform validation of `rtdb-cell`, and the shell rules of 13 areas whose anchors changed with their mutants.
  Open: the 192 bytes come from the sizes of the types and were not measured, and neither was the number of rows that one log record carries. The masks that a maintenance job reads (`chain_erasures`) are not charged.
- feat(fold,writer)!: a fork's birth root and the fork edge in its head state the version that the inherited root covers beside its log position (`ForkRoot::frontier`, `ForkEdge::frontier`), and `FOLD_ENCODER` is 4. Each birth is refused where the parent's root says another version. Only source reading and text scans were run.
  Owes the build and tests of `rtdb-catalog`, `rtdb-fold-persisted` (new: `a_fork_root_states_a_version_at_or_above_its_log_position_and_the_cut_it_reads`), `rtdb-tx`, `rtdb-writer`, `rtdb-maintenance`, `rtdb-cell`, `rtdb-host` and `rtdb-adapter-server`, the name snapshot `tools/crate-graph/persisted-names.json` (`rtdb.fold.ForkEdgeEntry.frontier=4`), and the shells `registered-retained-roots`, `shard-lifecycle-guard` and `terminal-disposal`.
- feat(typed, writer)!: a firing states the history that it gives up, and why. `lost` on both Advances holds the last version given up and the reason (below the floor, inherited or unsigned). The writer admits only the value it derives from its own head. Nothing was compiled, generated, tested or run.
  Owes the protobuf code and descriptor digests of `data/types.proto`, `data/refusal.proto`, `data/reactions_and_deadlines.proto` and `tx/proto/outcome.proto`, the regeneration of `tools/crate-graph/persisted-names.json`, the shell `authz-firing-gate` with its new mutants, and the builds and tests of `rtdb-typed` (new: `a_loss_never_reaches_past_the_cursor_that_states_it`), `rtdb-writer` (new: `a_range_loses_exactly_what_nobody_can_name_and_for_one_reason`, `only_the_exact_statement_passes_a_loss_and_the_refusal_names_it`, `a_loss_is_stated_only_beside_an_effect`), `rtdb-tx` (changed: `canonical_lane_edits_keep_the_guard_firing_and_receipt`), `rtdb-fold-persisted` (changed: the fork cases of `inherited_through`), `rtdb-adapter-server` (changed: the unsettled write reason), `rtdb-adapter-api`, `rtdb-typed-memory`, `rtdb-row-deadlines` and `rtdb-conformance`.
  Not covered: no test sends a whole Submit over a raised floor, in a fork or on a line that signed late, and none has a keyed Advance whose whole range is below the floor. No law states the rule. The embedded database records the statement and does not judge it.
- feat(reclaim, erasure): a walk that looks for the readers of a file settles only once everyone whom its starts and births name was read (`reading_order::onward`), so a fork under way always has its parent visited. The paged walk of a large family has the same loop as a test can drive it (`reader_of`). Nothing was compiled, elaborated, proved or run.
  Owes the builds and tests of `rtdb-reclaim` and `rtdb-erasure` (new: `a_paged_walk_reads_a_fork_again_after_the_parent_that_bore_it_meanwhile`), Verus `reclaim_kernel_step` with its new control `a_database_that_a_birth_names_is_not_visited`, Lean `RTDB.System.Compose.BornFork`, and the gates `reverse-birth` and `reclaim-kernel-step` with their mutants.
  Read, not proved: each walk names every birth whose catalog may share the file, and `Readings` gives each named database a place.
- fix(erasure): a takeover drops a pending root from the register, and the next writer can register the same root again. A pass recorded the pending roots that its plan had read as judged although its audit had not opened them, a receipt asked only its second reading of the register, and an issuer that owed a root and was disposed of kept its receipt waiting for good. Found by a review of `6760ed49a1`. Lean `RTDB.Erase.DroppedRoot` (2 controls). Nothing was compiled or run.
  Owes `lake build RTDB.Erase.DroppedRoot`, Verus `erase_joins` (new `audit_judged` with the control `judge_a_root_above_the_newest`), the shell gates `erase-shards`, `erase-retirement`, `purge-receipt`, `answer-guard`, `predicate-erasure`, `registered-retained-roots`, `lost-roots`, `owner-mask-fence` with their mutants, and `cargo test -p rtdb-erasure -p rtdb-writer` (new: `an_audit_judges_what_it_opened_and_what_a_published_root_replaced`, `a_root_that_left_the_register_and_came_back_was_not_read`).
  Not covered: no test runs a takeover inside a pass or inside a receipt, and none runs `Collector::discharge_issuer`.
- fix(erasure): a receipt asks what was judged before its first reading of the register, because a pass can count a root as replaced after a takeover dropped it, while the receipt still passes the claims of its files by that root. `RTDB.Erase.DroppedRoot` no longer assumes that a published root names the files of a dropped one (3 controls). Nothing was compiled or run.
  Owes `lake build RTDB.Erase.DroppedRoot`, the shell gate `purge-receipt` with its mutants, `cargo test -p rtdb-erasure`.
  Open: only the writer keeps that no root is registered at or below a published one (`chain_scan`, `overtaken_by`). `RootRegister::hold` (reclaim-ledger/src/collection/boundary.rs) takes such a root. Either the register refuses it, or `images_through` holds on a pending root at or below the newest published one that no audit opened.
- verify(format): `VersionedRetractions::decode` checks the order of its deltas through `retraction_cut::follows` (Verus `retraction_cut`): a delta is accepted only after an older one, so every decoded sequence is `ascending` (lemma `pushed_ascends`), the invariant `seen_at` and `slot_at` require. 1 new control.
  Owes Verus `retraction_cut` with its controls, the `rtdb-format` unit tests. Not compiled.
- verify(format): a time series block header's bounds check and read pruning are one verified rule, `timeseries/header_rule.rs` (new Verus area `ts_header`): `bounds_hold` (first <= last, both zero for an empty block) is what `TimeSeriesHeader::peek` refuses by, and `may_overlap` is `TimeSeriesHeader::overlaps`, with the law that a skipped block holds no timestamp in the range. 2 controls; no Lean rule.
  Owes Verus `ts_header` with its controls, the `rtdb-format` unit tests. Not compiled.
- feat(cell-due,cell,host)!: second part of the request between pools. A node asks a node of the pool that holds a database to arm a due (`Request::ArmDues`, `PeerPoolDues`), and no longer writes that pool's queue. The receiver takes the pool, node and key from the certificate, checks them against the membership that the asking pool published, counts the works against that pool's share (`asked_step::take`), and decides from its own records who may ask, what is owed and when (`Seats::arm_asked_dues`). A refusal that lasts an hour logs an incident, again each hour. The peer protocol gained one request; its name stays. Nothing was compiled, tested or proved.
  Owes the build of `rtdb-cell-due`, `rtdb-cell` and `rtdb-host` with their tests (new: `only_a_member_of_another_data_pool_asks_for_dues`, `a_refusal_that_lasts_is_told_after_an_hour_and_every_hour_until_it_ends`, `one_pool_cannot_spend_the_share_of_another`, and two of `asked_step`), the regeneration of `tools/crate-graph/persisted-names.json` for the new request, and the law, its controls and the tests of the four callers, which come with the third part.
- feat(cell, adapter-server)!: the replay of a fork that was born and ended answers `Gone` with what its End says (`LifecycleReadAnswer::ForkEnded`), where the birth record, the signed birth, the recorded end or the caller's receipt ties the child to the parent. Before, a dropped child answered `ForkIdSpent` or its old birth. Nothing was compiled, elaborated or run.
  Owes the builds and tests of `rtdb-cell` (changed: `a_refused_fork_is_final_only_when_nothing_can_bear_its_child_any_more`), `rtdb-adapter-server` (new: `the_end_of_a_fork_is_told_to_whoever_forked_it_and_to_nobody_else`) and `rtdb-host`, the elaboration of `RTDB.Erase.ForkRefusal` (statement changed: `a_closed_parent_is_answered`; new: `an_answer_lasts`, `a_child_that_was_born_is_never_told_as_never`, `the_owner_stays_known` and one control), and the gate `fork-discard-fence` with three new mutants.
  Open: no test reads the end of a child through a real head. That `answer` has the arms of the production functions is by reading.
- fix(cell,cell-records)!: an import of a lost region is retried after its Control's key was replaced. The settled receipt was checked under the key of the Control that retried, so a stop between the settlement and the admission, followed by a new key, left the replacement closed for good. The import record now names the Control that signed, by the revision of the trust history that certified it (`InstalledBirth`, family `region-import` version 2), and a retry checks the receipt under that key. `control_spki` of the surviving certificate is the key that signed the named installation. Nothing was compiled or run.
  Owes the build and tests of `rtdb-cell-records` and `rtdb-cell` (new: `a_settled_birth_is_admitted_after_the_key_of_its_control_was_replaced`), and the shell `recovery-certificate` (1 new rule with 1 mutant, 2 changed).
- feat(maintenance, catalog, fold-persisted)!: compaction leaves out the rows of a dropped table, and of a generation before a new definition, once the compaction horizon has passed the drop, and collection deletes the replaced files. The stored publication gains `RowAccount.dropped` and `Publication.dropped_below`. A replay now knows a folded rewrite without outputs by its retired inputs, which also held for horizon and receipt rewrites. Nothing was compiled, tested, proved or generated.
  Owes the builds and tests of `rtdb-catalog` (new: `a_rewrite_leaves_out_the_rows_of_a_dropped_table_only_below_the_version_it_names_and_its_output_starts_there`), `rtdb-fold-persisted` (new: `a_drop_hides_older_rows_once_no_read_resolves_to_a_definition_before_it`), `rtdb-maintenance` (new: `a_merge_leaves_out_every_row_below_the_last_drop_and_an_erase_with_the_rows_it_covers`), `rtdb-tx` and `rtdb-writer` (new: `the_rows_of_a_dropped_table_go_once_no_retained_read_shows_them`), `lake build RTDB.Erase.DroppedRows RTDB.Repr.Account`, Verus `compaction_step` (new controls `leave_out_a_dropped_generation_ungranted`, `leave_out_a_row_after_the_drop`), link `--area compaction_step`, the shell `fold-subfolds` with seven new mutants, and the generated census and name snapshot.
  Open: the binding of the Lean definitions to `definitions.rs` is by reading. No test replays a folded rewrite without outputs, and none holds a fork or an image over the dropped rows. A database without a later write keeps the rows, because the history window is measured from the newest commit. A run archived before the drop stays when `domainStorage.coldTier` is on.
- feat(cell)!: a declared loss states what the operator found about legal holds (`holds`: `none_known` or `loss_accepted`), and the End and the retry record keep the answer, who gave it and when. Nothing was compiled or run.
  Owes the builds and tests of `rtdb-cell-records`, `rtdb-cell` and `rtdb-cli`, and the gate `lifecycle-receipts` with its mutants.
- Open from the commit and recovery pass of 22 Dec, not started or not finished:
  Q1: a list of every async body with its model step, and the closing law over them. The Lean file `Bodies.lean` and the confirmed-read change (`HeldOnce`) exist only as an unlanded draft. By reading, these bodies still take a value that anybody could make: the root record append, the group commit and its reply binding, recovery's first append, the follower read, the feed page, the debts that a starting writer pays, the restorable floor and retention, the erase ledger entry and the purge answer, the segment recovery and log tail records, the lineage manifest writes, the restore's append and landing, the disputed and parked ends, the pool move, the import claim, and the bare register writes.
  Q3 and Q22: the receipt bound of `maintenance/src/job.rs` and the advance of `FOLD_ENCODER` are still read or missing, as the closing account says. Its row Q10 still calls the order of a read's round read, although `fresh/joining.rs::join` has the contract, and its rows Q18 and Q20 do not name the settled fork birth and the ordered walks yet.
  The gates `due-report` ("a waiting attempt keeps", "a renewal keeps") and `s3e-typed-refusals` ("Retired erase jobs refuse") no longer match the source. Nobody has decided whether the rule or the code is wrong.
  The public reply of a refused pool retirement (`PoolNotEmpty`) does not carry what the log names: the kind, the database, the next time, and that the pool stays draining.
  Commits after the surviving point of a declared loss cannot be exported, whatever hold covers them. It would need a command that reads the lost segments before their keys go.
  The message of `ca7e009fe2` is wrong: the commit has the `ReadThrough` of a confirmed read, not a fix of receipts.
- fix(erasure,erase-ledger,database)!: a purge receipt is published only if the newest audit of its erase passed. Before, a pass whose audit failed after an earlier pass had settled the erase changed nothing: the receipt was published over it and no later pass looked again. Nothing was compiled or run.
  Owes the builds of `rtdb-reclaim`, `rtdb-erase-ledger`, `rtdb-erasure`, `rtdb-database`, and the tests of `rtdb-erase-ledger` (new: `a_withdrawn_proposal_is_never_published_and_a_published_receipt_is_never_withdrawn`), `rtdb-erasure` (new: `only_an_audit_that_began_after_a_failure_or_a_rewrite_answers_it`, `no_receipt_is_published_over_a_failed_audit_until_a_later_audit_passes`) and `rtdb-writer` (changed: `an_erase_whose_audit_finds_a_leftover_readable_page_does_not_complete`), and the shell gates `erase-retirement` and `purge-receipt` with their mutants.
  Stored form: `AuditFailed` names its pass, `Settled` names what it answers, and the receipt register has a withdrawn state. Records of an older version are not read. No Lean or Verus law states the order of failure, proposal and publication; that is by reading. No test rewrites a row after publication.
  Open: if the issuer is disposed while an audit is owed, no pass audits any more, and a relative that asks for the receipt stays pending.
- verify(format): a time series block's value-type byte is one verified code, `timeseries/value_tag.rs` (new Verus area `ts_value_tag`): `tag_of` replaces the `as u8` casts of the encoder and `read_tag` is `TimeSeriesValueType::from_byte`; each is the other's inverse and every other byte is refused. `TimeSeriesValueType` moves there (re-exported, no `repr(u8)`). 2 controls.
  Owes Verus `ts_value_tag` with its controls, the `rtdb-format` unit tests. Not compiled.
- verify(cell-due): every due marker id splits into its subject and token at one verified place, `marker_token::token_dot` (Verus `due_marker`: the first `.`, or none). `DueMarker::subject`, the new `token`, `index_key` (and so `key`), `is_after_erase` and `reaction_conversion_subject` read it; four `split_once('.')` copies are gone. Shell rule `s3e-typed-refusals` follows `is_after_erase`. 1 new control.
  Owes Verus `due_marker` with its controls, the `rtdb-cell-due` unit tests, the shell gate `s3e-typed-refusals`. Not compiled.
- fix(adapter-server, cell): a database subscription compares and reports versions. It took its starting cut as a version and compared it with log positions, so on a database restored from another region every commit was passed over in silence. `HeadAccess::version_line` answers the distance once, from the signed birth in the head, the first frame (`DatabaseLog::first_frame_line`), or the root the database was born on. `PoolWatchChange` gains `committed_version = 15` beside `committed`, which stays the log position that seals name. The cuts of heads and lifecycle receipts stay log positions, and the wire files now say so.
  Owes protobuf generation, the builds and tests of `rtdb-log`, `rtdb-cell` and `rtdb-adapter-server` (changed: `a_subscription_allows_an_idle_database_to_park`, which now also feeds a database restored at version 40; the route fixtures give databases a real root), the shells `seal-evidence` and `fork-filter-opening` and their mutants.
  Open: no test opens a subscription on a restored database through a real head.
- refactor(history, adapter-api): what a seal shows of a history is typed. `CertifiedSegment::signed_versions` answers versions, and `signed_version_floor`, which replaces `signed_tip`, answers the versions that a seal without an opened frame reaches at least. The shell `frame-facts` now refuses a `Version` built from a log position and the reverse outside `FrameCoordinates`, and an adapter that reads a wire cut as a log position outside the four files that handle register cuts.
  Owes the builds and tests of `rtdb-history` and `rtdb-adapter-api`, and the shell `frame-facts` with its mutants.
  Open: the shell knows positions by the names of fields, so a renamed local number passes it.
- fix(fold, database, typed, typed-memory)!: the feed of an instant series ends at an erase of a sample that the reader may hold, on an ordinary page and over a restore. The manifest marks each place that lost a sample with the version of the newest erase (`InstantSeriesManifest.erased`, 11). The erases of a restored interval are one value, `IntervalErases`, which names its ends, and `PastRestore::new` takes only that. The embedded snapshot formats are 5. Nothing was compiled, generated, proved or run.
  Owes the builds and tests of `rtdb-fold-persisted` (changed: `erased_replacement_keeps_its_point_retraction_across_checkpoint_and_fork`), `rtdb-typed`, `rtdb-typed-memory` (changed: `series_purge_scrubs_retained_cuts_and_a_child_born_before_closure`), `rtdb-database`, `rtdb-tx`, `rtdb-writer` and `rtdb-host` (new: `a_series_feed_ends_at_an_erased_sample`), Verus `erase_notice` (new: `IntervalErases::whole`, `PastRestore::inside`, two laws, the controls `listed_erases_dropped` and `cap_taken_for_inside`; its other laws take the new value), and the shell `sealed-changes` (one new rule, one changed) with its mutants.
  By reading: that a listing which calls `IntervalErases::whole` left no erase out, and that `close_at` marks every place that lost a sample. This closes the open sentence on instant series in the entry on `PastRestore`.
  Wider than needed: a scoped reader of a table with a label column ends at an erase of any label in a place it follows, and a sample that a later edit had displaced counts as held.
- Open rows of the reads and feeds strand, not worked on:
  Missing object: `after_erase_owed` (`cell/src/node_dues.rs`) reads a missing router ledger entry as nothing owed, `rewrite_condemned_owed` (`erasure/src/passes/erasure.rs`) reads a member without an image as done, and `drive_disposal` (`erasure/src/passes/collector.rs`) goes on without a birth record of a born database. Each must wait or err unless a retirement or disposal is recorded. By reading, `Reachability` does not err without a lineage record: it takes the member for unborn.
  E1: `past_restore` takes row erases from the boundaries of the masks, and a retired issuer has none left, so a reader at the cap could get `Restored` over a retired erase. It cannot happen while `eraseRetirement` is unset. The feed has to end where a table's `last_erase` is above the cap and the issuer's ledger is retired above the cap.
  Scoped basis: two restores in a row can give one number to two states, the basis does not name its label set, and the marker, the refusal and the receipt of an undone write carry the raw position. The basis has to name the database, the newest restore, a digest of the labels and the count since the cap. First check whether rows of `rtdb$batches` can leave the head by retention. The labelled test with new batches after a restore is missing too.
  For Bijection's B33: no contract on `InstantSeriesManifest::select_samples` says that the cut is at or below the head, and none on the `Transaction` arm of `apply_delta` says that each edit is applied once and in order.
  Not begun: the design of a signed commitment for the pool feed page and for the contents of a table at a signed cut, the contracts of the page steps in `typed/src/read.rs`, and the contract of `value::place` row keys against `PointLayout`.
- verify(writer): B1 link gap 1's writer arm. `recovery/cursor.rs` `holds` (the guard `cursor::claimed` takes) is linked to the new Lean `Writer.Session.claimHolds`; `writer_recovery` `claimed_installs` proves `Session.step`'s `claimed` arm installs exactly when `holds` and `admits` pass (no handoff expectation, no newer epoch seen). Controls `holds_ignores_fence`, `holds_any_tenure`. Nothing was compiled or run.
  Owes link `--area writer_recovery` (+2 controls), lake build RTDB.Writer.Session + importers, Verus retained_watch_ack (cursor.rs), cargo check -p rtdb-writer.
- verify(compose): closure row 3, first half. Lean `Compose.HeadImage` models `HeadState::with_checkpoint_image` (with `with_statistics_of`, `with_catalog`): under the catalog match the installed head keeps its material and rows (`material_kept`), its planner statistics follow the installed catalog (`consistent_kept`, control `stale_statistics_inconsistent`), its metadata is compacted at most once (`meta_compacted`, `compaction_judged_on_the_image`). Trusts `BoundedCatalog::with_published`'s two contracts (`Parts.Lawful`). Nothing was elaborated.
  Owes lake build RTDB.System.Compose.HeadImage RTDB.System.Compose.
- verify(shell): the `multi-replay` law on publication now rejects a mutant of each `publish_order::promotes` and `publication_kind` argument the writer reads (occupant epoch, acknowledged end, witnessed anchors; 4 mutants, each checked against the rule by direct re.search). TRACE row 1 records why `FrameCoordinates::version` and `catalog_dirty_since_root` stay open and that `names_root_of` is glue.
  Owes the shell gate `multi-replay` and `shell_tests/writer.py` `test_publication_requires_checked_application_before_receipt_release`.
- refactor(fold-persisted, tx, writer): closure row 6, the seat takes the opened base as evidence. `durable_roots::Opened<T>` (private field) is formed only by `ColdRoot::open` / `ColdImage::opened` (through `ColdRoot::decode`, which reaches a base only through this build's fold encoder) and `ColdRoot::opened_birth` (this build's birth encoding read back); `Committed::from_cold`, `Follower::from_cold` and the seat's `OpeningRoot` take it at every call site. Nothing was compiled or run.
  Owes cargo check -p rtdb-fold-persisted -p rtdb-tx -p rtdb-writer (with tests), cargo test -p rtdb-writer seat/fork/restore tests.
- feat(erasure, cell)!: a sleeping member does its share of an erase within a day. It starts at an instant of its own, at most 13 hours after the erase, instead of after about 22 days. All erases it owes then share one wake, because a review wakes it only while `Collector::awaits_writer` finds the erase missing in its newest root. Nothing was compiled, tested, proved or generated.
  Owes the builds and tests of `rtdb-erasure` (new: `times_before_one_instant_wait_for_it_and_no_wait_is_a_period_long`, `a_members_share_of_every_erase_starts_within_thirteen_hours_at_an_instant_its_erases_share`), `rtdb-writer` (new: `one_wake_serves_every_erase_that_a_parked_member_owes`; changed: `frames_still_held_at_the_deadline_margin_raise_an_incident_and_stay_owed`), `rtdb-cell` and `rtdb-host`, Verus `erase_deadline` with its new control, Lean `RTDB.Erase.Deadline`, and the gate `deadline-copies` with its new mutant. Regenerate `verification/rtdb/census.tsv`.
  Open: `until_instant` has no link to the Lean definition yet. No test drives `destroy_frames` through a real wake with two erases. A suspended member whose issuer lives in another pool gets only a maintenance due there, which waits until it is resumed, and no answer names that wait before the deadline margin. That one wake is enough for hour 32 rests on the scheduler, the key lease and the collection, read and not proved.
- feat(cell-due, deploy, verify): third part of the request between pools: who may ask, how many and what a request can do (Verus area `due_asked` with 6 controls, `RTDB.Erase.AskedDues` with 7), the source rules of `pool-due-move` with their mutants, the table of what a pool move touches beside the node policy, and its test. Production code changed only in two attributes that a proof build reads. Rules and mutants were compared as text only.
  Owes Verus `due_asked` with its controls, the Lean module, the `pool-due-move` shell and `test_a_pool_move_never_completes_with_a_source_only_due`, and the tests `a_pool_arms_dues_for_the_four_who_may_ask_and_for_nobody_else` (`rtdb-host`, `cell`) and `a_node_may_do_all_that_a_pool_move_asks_of_it` (`rtdb-deploy`). The birth of a fork is covered there only as a request of its parent. No pool move ran on AWS with the node role, so that it now passes there is by reading.
- fix(cell, adapter-server): an ended fork whose signed birth could not be read is not told as a spent id, which is final (`LifecycleReadAnswer::ForkEnded.unread`; since `c9f9c436c1`). Six source rules that newer commits left behind match again. Nothing was compiled or run.
  Owes the build and tests of `rtdb-cell` and `rtdb-adapter-server` (one new assertion on an unread birth, one changed literal in `lifecycle_cutover`) and the shells `fork-discard-fence`, `error-as-answer`, `page-exclusion`, `durable-writes` and `reverse-birth` with their mutants (one new).
- fix(fold,tx,writer)!: a child of a root stands at the root's version and goes on from it, also where the versions of an imported database run ahead of its log, so such a database can be forked, filtered or not, and succeeded. The refusal `rtdb/fork-offset-source` is gone. A fork's filter is staged at the first frame of its root's line. Nothing was compiled, tested, proved or run.
  Owes `lake build RTDB.Log.FrameAddress` (`filtered_fork_names_staged_unit` restated, new control `staging_at_the_log_position_misses_the_record`), the build and tests of `rtdb-history`, `rtdb-catalog`, `rtdb-fold-persisted` (new: `a_child_of_an_offset_root_stands_at_its_version_and_goes_on_from_there`), `rtdb-tx` (changed: `only_a_fork_at_a_point_is_sealed_above_its_log_position`), `rtdb-keys` and `rtdb-writer` (new: `a_fork_of_an_imported_database_reads_every_inherited_row_before_and_after_its_first_commit`; changed: `a_filtered_fork_of_an_imported_parent_is_born_at_the_version_of_its_root`, `an_erase_of_a_lost_replacement_reaches_every_unflushed_successor_and_its_fork`; run again: `a_boundary_recovery_hands_an_unresolved_imported_erase_to_the_loss_successor`), the name snapshot `tools/crate-graph/persisted-names.json` (one code less), and the shells `birth-root-coordinates`, `frame-address`, `r60-birth`, `fork-filter-opening`, `inherited-restore`, `generation-floor`, `staging-disposal`, `row-addresses`, `registered-retained-roots`, `cut-coordinate-ports` and `frame-facts` (its two exclusions are gone) with their mutants. `rtdb-cell` owes its build too.
  Open: `aligned_fork_stream` and `HeadAccess::version_line` read an imported database whose first writer has committed nothing as one without a birth. A fork at a position of it is then judged at a wrong log position and refused until its first commit. No test covers a fork at a position of a woken imported database.
- feat(keys,row-deadlines,cell-due,cell,erasure)!: the pages of the deadline index are sealed by a key of the database, and timers and fired entries name a row by a digest under another one (`TimerId`). This closes the row deadline and the fired entry that a stopped process leaves in the pool that a database left. The index and the secret of an ended database stay while a birth from it has no head. Nothing was compiled, tested, proved or run.
  Every stored form of a deadline changed: index pages and roots, timers and fired entries. A deployment starts from empty registers.
  Owes the build and tests of `rtdb-keys` (new: `two_first_writers_take_the_one_secret_that_stands`, `a_page_opens_at_its_own_place_in_its_own_database_only`, `a_destroyed_series_opens_no_secret_and_takes_no_new_one`), `rtdb-row-deadlines`, `rtdb-fold-persisted`, `rtdb-writer`, `rtdb-cell-due`, `rtdb-cell`, `rtdb-adapter-server`, `rtdb-erasure` and `rtdb-host`. Many of their tests were rewritten to the new names by reading alone.
  Owes `lake build RTDB.Erase.SealedCopies`, a regeneration of `tools/crate-graph/persisted-names.json` and `Cargo.lock` (one line written by hand), and the shell gates `deadline-copies`, `fired-row-dues`, `row-deadline-move`, `shard-due-route`, `due-coordinates`, `due-report`, `pending-dues-scope`, `keyed-changes`, `authz-deny-by-default`, `authz-read-release`, `disposal-tombstone`, `terminal-disposal`, `owner-mask-fence`, `s3e-typed-refusals` with their mutants.
  Not covered: no test runs a disposal beside a birth whose head is missing (`Collector::birth_without_head`), and none destroys the series of a database and then opens a page that was stored later. A birth that a declared loss or a fork registered and that nobody finishes or refuses keeps the erase of its parent pending, with a warning in the log and no incident. The disposal destroys generation 1 only where key retirement is configured (`Reclamation::forget_ended`). In a living database, a process that read the index before an erase, stopped, and then stores a page leaves the row in a sealed page until the next review.
- open: rows left at the end of the reclamation strand (2026-12-22).
  Tests that run a takeover inside a pass and inside a receipt, and one that runs `Collector::discharge_issuer`.
  Four shell rules matched no source before `6760ed49a1`: `retirement-gate` "the domain collector setter stores only checked retirement authority", `root-publication-exclusive` "HG6 every mask publication adds its own Publishing instance and settles the issuer's subtree before the mark", `erase-follow-up-dues` "a recovered ledger entry arms its follow-ups again before the masking mark passes the erase", `reverse-birth` "current reads use exact catalog roots before testing membership". Nobody has judged yet whether the source still does what each meant.
  No erase run inside the open of a successor, because the database does not serve until it ends. A bound for one run in the writer's turn that keeps its progress. A growing pause between tries, held in memory. An incident for a root that stays withheld.
  `SetHistoryWindow` narrows the window without an expected value and without a statement about legal holds. The fence census skips a head whose route names another pool, and a Hot head without a route, instead of answering that it is unsettled (suspected, by reading).
  A disposal whose lost erase entry makes its publication fail for good has no way out (`owed_erase.rs`, `admit_close`). Read `4f66a72a5b` first.
  The floor raise for a quiet database whose erase waits for its old root, with its conditions and law. Until it lands that database has no bound for an erase. `dev/architecture/history.md` and `spec/history.allium` still say 35 days.
  A type for every delete by key that says why the name is never used again or which version was judged. `end_unbound` reads the name before the head version that its Drop depends on. `forget_ended` does not look for other births of the founder, which matters once regional recovery is on.
  The recovery activation gate does not check that the window of the recovery images fits the purge bound.
  The table of the longest time each producer keeps erased bytes, and the deletion table rows for paths that take neither a walk, a listing nor `KeptRecords`.
  Incidents for a pack that never arrives, a live database without a route that left its pool, and a loss successor that is refused. One unreadable birth fails the whole poll of a feed interval.
- feat(typed, tx, typed-memory)!: a held copy carries the held unit of every unit of its source, and an erase that names a unit and its held unit takes the copies from every hold. Nothing was compiled, elaborated, proved or run.
  Owes the builds and tests of `rtdb-value` (new: `a_held_unit_keeps_the_anchor_of_its_unit_and_is_no_unit_of_an_image`), `rtdb-typed`, `rtdb-tx` (new: `an_erase_that_names_a_held_unit_leaves_no_copy_of_its_versions_in_either_order`, `a_copy_of_a_row_at_the_unit_limit_is_admitted_and_an_ordinary_row_carries_no_held_unit`), `rtdb-typed-memory` (new: `a_copy_outlasts_a_plain_erase_until_its_lift_and_no_copy_outlasts_an_erase_of_its_held_unit`), `rtdb-database` and `rtdb-writer` (new: `a_commit_that_erases_a_held_and_an_unheld_person_leaves_no_copy_of_their_row`), Lean `RTDB.Erase.HeldCopy`, whose state and steps changed, and the shells `held-copy-subject-erase`, `held-image-erasure`, `hold-after-older-erase` and `hold-capture-large` with their mutants.
  The stored attachments of `sys.held` changed without a new form: a copy written before is refused at its next check, so reset the databases that hold one. The index `by_source` of `sys.held` is new and has no test.
- feat(typed, tx, erase-ledger, adapter-server)!: EraseStatus tells what an erase took from the holds. Nothing was compiled, elaborated, proved or run.
  Owes the builds and tests of `rtdb-typed` (new: `a_cut_list_tells_how_many_lines_it_left_out`, `a_record_out_of_its_one_form_is_refused_and_no_debug_output_prints_a_hold`), `rtdb-tx` (new: `an_erase_counts_what_each_hold_loses_and_a_lift_counts_nothing`), `rtdb-catalog`, `rtdb-erase-ledger`, `rtdb-erasure`, `rtdb-database`, `rtdb-writer`, `rtdb-typed-memory` and `rtdb-adapter-server`, and the shell gates `held-copy-subject-erase`, `held-image-erasure`, `hold-capture-large`, `adapter-erase`, `adapter-controls`, `adapter-judge-step`, `placed-erase-receipt`, `predicate-erasure` and `erased-units` with their mutants. Regenerate `verification/rtdb/census.tsv` and the persisted names.
  The transaction record, the erase ledger entry and the stored purge receipt changed without a new version: a record of an erase written before is refused at replay, so reset the databases that hold one. The two controls whose text a program builds from a name were matched by eye.
- fix(log, cell)!: a keeper that comes back while its loss is sealed refuses the loss, asked by the head register between its judgement of the End and the conditional write. The text rules `checkpoint-made` and `terminal-successor` were compared with their mutants as text only.
  Owes the builds of `rtdb-log`, `rtdb-cell-records`, `rtdb-cell` and `rtdb-host`, the tests `a_member_that_comes_back_before_the_end_is_written_refuses_the_loss` (`rtdb-log`) and `a_declared_loss_of_two_segments_is_refused_by_a_keeper_that_comes_back_during_the_seal` (`rtdb-host`, `cell`), and the shell `checkpoint-made`. Regenerate `verification/rtdb/census.tsv`.
  Open: a member that comes back after its silence to this last question and before the write lands is not seen. No question can close that interval, and the operator's statement covers it.
- fix(typed,index,tx): the judge of an `unchanged` guard asks each version itself (`judge/unchanged.rs`, `Question`), and one function gives the images of a row from its whole history and what each erase left of it (`derive/row_changes.rs`). A guard over a row with a mask that the known erases do not explain is refused. Lean `RTDB.Transaction.RowHistory` builds `GuardAnswers.Evidence`. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-index`, `rtdb-typed`, `rtdb-typed-memory` and `rtdb-tx`, Verus `change_images` (4 new controls) and `adapter_submit_judge` (5 controls moved, 4 new; its laws imported `follows`, which `402c49b199` had removed), Lean `RTDB.Transaction.{UnchangedAnswer, GuardAnswers, RowHistory}`, link `--area unchanged_guard` (13 new theorems, 4 new controls), the shells `row-expiry`, `expiry-sweep`, `decisions-refuse`, `adapter-judge-step` and `version-time` with their mutants, and the regeneration of `verification/rtdb/census.tsv` and `SHELL-LAWS.md`.
  Open: no instance of `RowHistory.Sources` exists. No hosted test drives a guard over a mask that its row's ledger does not explain.
- fix(writer, typed, tx)!: a non-keyed reaction on an instant series wakes at each edit and its firing is judged from the edits that the head retains, and a keyed one is refused at its enrollment. The text rules `authz-firing-gate` and `keyed-changes` were compared with their mutants as text only.
  Owes the builds of `rtdb-typed`, `rtdb-typed-memory` and `rtdb-writer`, the tests `a_series_is_judged_from_the_edits_that_the_head_retains` and `a_reaction_on_an_instant_series_wakes_and_its_firing_passes_until_an_erase_takes_a_sample` (`rtdb-writer`), `a_series_edit_wakes_the_reaction_on_its_table_and_no_keyed_reaction_follows_one` (`rtdb-typed-memory`), and the shell `authz-firing-gate`. Regenerate `verification/rtdb/census.tsv`.
  Open: an erase of a sample wakes no reaction. The cost of a range is every edit that the head retains in it, of every series. No Bijection reaction ran on a series.
- feat(tx, writer, verify)!: every row change that a reaction is matched with signs an address, or the author refuses the record. The law `a_judged_range_leaves_no_matched_commit_out` says what the firing gate has from it. The text rules `authz-firing-gate` were compared with their mutants as text only.
  Owes the Verus area `feed_delivery` with its new law, the builds of `rtdb-tx` and `rtdb-writer`, the test `every_row_change_that_a_reaction_is_matched_with_signs_an_address_or_is_refused` (`rtdb-tx`) and the reaction tests of `rtdb-writer`, and the shells `authz-firing-gate` and `keyed-changes`. Regenerate `verification/rtdb/census.tsv`.
  Open: that the commit path keeps the law's premise `named` is by the refusal, the test and the text rules, and is not proved. The law reads a commit as one fact, not the place digest or the key hash of each address.
- feat(log): pin Logkeeper ba0d0482 and let `OneRun` take what Logkeeper owes. From 42b38c20 no log format, wire, store version or public call that RTDB uses changes. `OneRun.InOrder.of_owed` derives `held.answers` and `held.code` from `Logkeeper.OwedCalls.Owed`, for each instant from the run before it. `OneRun.rule_of_act` is gone: Logkeeper's is used. The fields of `InOrder` and `Held` did not change. Four source rules follow code that Logkeeper moved, and five new rules bind the functions that now hold their checks (the source of a key copy, the end below a base, the opening of a plan). One of the four, the captured commitments, was stale at the earlier pin already. Nothing was compiled, elaborated, tested or proved.
  Owes the builds of every crate that names Logkeeper, the Lean estate over the new pin, the gates over the pinned source, and `SHELL-LAWS.md`.
  Open: nothing builds an `Owed` for a real process. That a keeper looks at its slot after the request (`served`) and that a walk reads the recorded chain (`walks`) have no instance.
- verify: a baseline run, without controls, of all 155 areas under `verification/verus` at 4b56f4036f (Verus 0.2026.11.20.9da409b, Z3 4.16.0): 91 passed and 64 failed. `census.py` counts the functions of a failing area as verified, so its figure says which contracts are written and not which hold.
  Eleven of the 64 were repaired on dc9c1dd9cd: `byte_difference`, `due_backoff`, `due_bucket`, `due_marker`, `exact_sum`, `feed_delivery`, `filter_meaning`, `iid_bounds`, `percentile`, `ranked_window`, `ts_header`. All but `exact_sum` passed there with every control (61). `exact_sum` had a baseline without errors, and owes its corrected manifest and 8 controls.
  Still failing, with no repair on `main` when this was written: `compaction_step`, `cow_split`, `decimal_order`, `erase_notice`, `key_state`, `receipt_evidence`, `region_answer`, `restore_step`, `segment_boundary`.
  Failing too, but passing in an unpushed commit of the worktree `rtdb-verify-all-1222` (af601dc0b2): `adapter_submit_judge`, `batch_order`, `cap_settlement`, `change_images`, `change_reach`, `codec`, `contributor_page`, `decided_once`, `decision_encoding`, `ended_slices`, `erase_joins`, `erase_mark`, `erase_turn`, `event_page`, `fold`, `gathered_parts`, `header_commitment`, `live_install`, `ordered_selection`, `page_reach`, `placed_address`, `primary_walk`, `puncture_cover`, `purge_window`, `receipt_visibility`, `recovery_tail`, `replica_publication`, `reply_inputs`, `reservation_grants`, `retained_images`, `retained_watch_ack`, `retry_identity`, `root_cover`, `scalar_order`, `section_blocks`, `slice_bound`, `source_region`, `system_time`, `temporal`, `three_valued`, `trie_insert`, `trie_leaf_merge`, `value_columns`, `visible_slices`.
  Owes a new baseline of every area at the current base, the controls, and the builds and tests of `rtdb-value`, `rtdb-format`, `rtdb-cell-due`, `rtdb-typed` and `rtdb-fold-persisted`. No cargo command completed.
- refactor(log, writer, reclaim, keys, erasure): `ReleasedRecord` and `CondemnedSeries` are sealed, not `Clone`, and taken by value where a record's key or a key series is destroyed. Ten text rules of `restorable-floor` and `disposal-tombstone` went, and others were reworded. Their mutants were adapted by eye. Nothing was compiled, proved or run.
  Owes the builds and tests of `rtdb-log`, `rtdb-writer`, `rtdb-reclaim`, `rtdb-keys` and `rtdb-erasure`, and the `compile_fail` doctests of `trim_cut.rs` and `condemned.rs` on a toolchain that checks their error codes.
  Owes the Verus areas `segment_collection` (2 new functions, controls `releases_uncovered_record` and `releases_another_position`) and `reclaim_kernel_step` (new source `condemned.rs`, control `a_series_condemned_before_its_database_is_gone`), and the comment edit in Lean `RTDB.Reclaim.Kernel`.
  Owes the shells `restorable-floor`, `frame-commitment`, `frame-extension`, `record-extension`, `disposal-tombstone`, `reclaim-kernel-step` and `reclaim-wiring` with their mutants. Regenerate `verification/rtdb/census.tsv`.
  On dc9c1dd9cd, before these changes, the whole shell gate already reported 14 failures and its selftests about 50.
- verify(typed): `EraseNotice` and `ErasedRow` derive `Debug` and equality outside the proof build only, and the impls of `past_restore.rs` are marked for Verus, which the baseline of `erase_notice` failed without. Owes Verus `erase_notice` with its controls, and a build of `rtdb-typed`.
- verify(rtdb): `check_inventory.py` knows the lanes `math-core-rtdb-coverage` and `rtdb-recovery`, whose 94 rows it refused. Owes a run of `check_inventory.py`.
- verify(log): new Verus area `witness_floor` (`signed_time/witness_step.rs`): `joined` keeps the lower end of the raw keeper readings from falling and the span from inverting, and `raised` keeps the upper end of a widened witness at or above every reading of its round. `WitnessedTime::witnessed` and `FoldedWitness::from_stamps_with_bounds` call them. Owes Verus `witness_floor` with its 3 controls, the `rtdb-log` tests of `signed_time`, shell gates `append-witness` and `n1-idle-floor`, and regenerated census tables.
- fix(erasure, fold-persisted, writer, cell): no erase is settled while the selection of a filtered fork opens. A fork that never woke answered that it holds no frame, and an ended one lost its segment keys while its birth root kept the selection. The first now holds the erase as `Unpublished` and is woken, and the review destroys the key of the second (`StagedSelection`). `puncture_staged_filter` (`ff2fd1ad12`) named the address by the log position and now names the one that the selection was staged at. Nothing was compiled, tested or run.
  Owes the builds and tests of `rtdb-fold-persisted`, `rtdb-erasure`, `rtdb-writer` (new: `an_erase_waits_for_the_selection_of_a_sleeping_filtered_fork_and_destroys_that_of_an_ended_one`) and `rtdb-cell`, and the shells `erase-retirement` and `frame-address` with their mutants (six new, one moved).
  Open: no law models the selection. No test destroys the selection of a fork whose versions run ahead of its log, and none discards an ended fork after the destruction.
- feat(effects), refactor(cell): the shared actor loop (`rtdb_effects::actor`) and its first user, the scans for stopped fork attaches (`balancer/attach_turns.rs`). Nothing was compiled, and no test or TLC run was made.
  Verus ran on earlier drafts of `attach_turns`, the last time with 8 functions verified and 2 errors, both in `review`: the clone of a pool's name was not tied to the name, and the exit of the loop did not give the postcondition. Both were then edited by reading only. `laws.rs`, `one_scan_each` and the controls were written after that run and never ran.
  Owes Verus `attach_turns` with its 3 controls, whose expected diagnostics were written by reading.
  Owes the builds of `rtdb-effects` and `rtdb-cell`, `cargo test -p rtdb-effects actor` and `cargo test -p rtdb-cell --lib attach_turns`, and a `--locked` resolution of `Cargo.lock` (one line written by hand).
  Owes `verification/tla/check.py AttachTurns` with its 2 controls, and the crate-graph and inventory checks.
- refactor(value,format,index,fold-core,fold-persisted,log,tx,typed): thirteen ordered lookups call one bisection, `rtdb_value::algebra::cut`, instead of repeating its loop and invariant.
  Verus checked `algebra/cut.rs` alone (11 verified, 0 errors, `0.2026.11.20.9da409b`) before local checks were stopped. Nothing else was compiled, proved, elaborated or run, and no call site has been checked.
  Owes the four controls of Verus `algebra`; the areas that mount it, with their controls: `retraction_cut`, `live_row_address`, `live_iid_contents`, `iid_block`, `iid_bounds`, `section_blocks`, `visible_slices`, `ended_slices`, `temporal`, `live_install`, `trie_leaf_merge`, `fold`, `change_images`, `adapter_submit_judge` and the dependency area `packet_cover`; `lake build RTDB.Algebra.Cut`; and the builds and tests of `rtdb-value`, `rtdb-format`, `rtdb-index`, `rtdb-fold-core`, `rtdb-fold-persisted`, `rtdb-log`, `rtdb-tx` and `rtdb-typed`.
  Before this change, at `955bb3a2ad`, the baselines of `section_blocks`, `trie_leaf_merge`, `live_install`, `visible_slices`, `adapter_submit_judge`, `temporal` and `ordered_selection` already failed. The parse error of `gather.rs` and the callee path of `leaf_find_step.rs` are corrected here; the other causes stand.
  `root_history::past` keeps its own loop, because its contract also counts the probes.
- feat(verification): a Verus case that runs out of rlimit or time is replayed by `verification/blame.py`, which names the quantifiers, spec functions and matching loops behind it. `run_area.py <area> --profile [FUNCTION]` does the same for a passing area.
  Nothing was run. Owes `python3 verification/run.py --selftest-verus-coverage`, `run_area.py <area> --profile` on one area, and one case made to run out.
  Open: `verification/run.py` and `run_area.py` are cache inputs, so each area's cached result is stale once.
- verify(tx): new Verus and link area `claim_step` (`tx/src/claim_step.rs`): `crosses_boundary` and `written_after` are the time rules of `claim_unchanged`, equal to Lean `Writer.SessionClaim.{crosses, boundary, later}`. Owes Verus `claim_step` with its 3 controls, link `claim_step` with its 3 controls, `lake build RTDB.Writer.SessionClaim`, the `rtdb-tx` claim tests, shell gates `funded-clock-range` and `version-time` with the two rewritten mutants in `shell_tests/writer.py`, and regenerated census tables.
- verify(keys): new Verus area `witness_record` (`family_head/recovery/witness/record_step.rs`): `grant_step` decides `admit_loss` and `publication_advances` decides `record_publication`. Owes Verus `witness_record` with its 3 controls, the `rtdb-keys` recovery witness tests, shell gate `recovery-certificate`, and regenerated census tables.
- feat(value), fix(session)!: one outcome calculus (`value/src/outcome.rs`, Lean `RTDB.Core.Outcome`), and the session's write retry reads each reply by it. Nothing was compiled, elaborated, proved or run.
  Owes the builds and tests of `rtdb-value` (new: `outcome::tests`) and `rtdb-session` (`txn::tests`, `connection::write_retry::tests`; new: `a_reply_that_may_have_applied_is_never_told_as_a_refusal`, `a_client_never_reads_that_a_legal_hold_refused_its_write`, `a_withheld_error_keeps_its_fate`), Verus `outcome` (new, 7 controls) and `segment_boundary` (4 controls rewritten), Lean `RTDB.Core.Outcome`, link `--area outcome` (4 theorems, 4 controls), and the shells `multi-replay` and `funded-clock-range` with their mutants. Regenerate `verification/rtdb/census.tsv`, which still names `session/src/txn/standing.rs`.
  `segment_boundary` already failed its baseline at 4b56f4036f, before this change, and no repair was on `main`.
  Open: that Lean's combinators are the Rust ones is by reading. The withheld causes are the two kinds that `tells_a_hold` names, on the SQL commit path only. The time that a commit waits behind a fence is not hidden.
- fix(cell): a data call can name its database by id (`PoolReads::admit`, `named_id`), and a family read admits an unnamed root by its route (`admit_routed_family`). Before, no data call reached a fork without a name.
  Nothing was compiled or run. Owes `only_a_capability_addresses_a_database_by_its_id_and_an_id_is_never_a_binding` in `rtdb-cell`. No test reads an unnamed root of a routed family.
- refactor(value,typed,maintenance): the compaction merge and the ordered page merge call one heap, `rtdb_value::algebra::heap`. Each kept its own copy of the sift, the occurrence count and the root law. Each now shows only that its order is lawful. Nothing was compiled, proved or run.
  Owes Verus `algebra` (10 new functions, 3 new controls), `compaction_heap` and `ordered_selection` with their controls (`choose_later_child` moved from both to `algebra`, `repeat_the_emitted_head` changed), link `--area compaction_heap`, the native cases `rust-merge`, and the builds and tests of `rtdb-value` (new: `a_merge_of_ordered_runs_is_their_sorted_union_in_any_arrival_order`), `rtdb-typed` and `rtdb-maintenance`. Regenerate `verification/rtdb/census.tsv`.
  `ordered_selection` failed at `955bb3a2ad` already, for a cause in `float_bits.rs` that this does not touch.
- verify(writer): new Verus and link area `log_relief` (`pipeline/log_pressure/relief_step.rs`): the writer's next relief step is Lean `Writer.LogRelief.relief`. Owes Verus `log_relief` with its 3 controls, link `log_relief` with its 2 controls, `lake build RTDB.Writer.LogRelief`, the `rtdb-writer` tests of `log_pressure` and `seated`, and regenerated census tables.
- fix(typed, tx)!: a row of an indexed table changes only together with its change entry. `seek::posting::RowBatch` makes both in one step, and the judged writes and a fork's resolution of a family erase go through it. Before, a resolution wrote no change entry, so an `unchanged` guard of the fork passed over a row that the resolution had ended. An erase by unit that reaches a row of a dropped table is no longer refused by the write of its change entry, and an erase or a resolution that gives a bound its quantity back is allowed in a suspended database. Nothing was compiled, proved or run.
  Owes the builds and tests of `rtdb-value`, `rtdb-typed` (changed: `puts_deletes_and_erasures_post_the_same_identity_at_the_batch_position`), `rtdb-tx` (changed: `an_erase_only_submit_s_own_change_entries_and_held_copies_leave_a_suspension_unbroken`) and `rtdb-writer` (new: `a_guard_sees_the_row_that_a_family_resolution_ended`; `an_erase_names_and_purges_the_rows_of_a_dropped_table_and_of_an_earlier_generation` could not pass before), Verus `change_posting` (rewritten, 6 new controls) and `change_reach` (one more mounted file), and the shells `adapter-judge-step`, `bound-judge`, `erased-units`, `expiry-folded-total`, `suspension` and `typed-place` with their mutants.
  By reading: `lowering::lowered` makes one operation of each step, and `Candidate::execute_adapter` stages each operation as the effects of its row.
- fix(log): pin Logkeeper 2c0a34c2. The earlier pin ba0d0482 does not compile: `contract/src/proven_key.rs` used `SegmentHeader` without its import. No log format, wire, store version or public call that RTDB uses changes. A put of a parked head is now refused unless it rests on the end that it closed. Nothing was compiled, elaborated, tested or proved.
  Owes the builds of every crate that names Logkeeper, the Lean estate over the new pin and the gates over the pinned source.
  Logkeeper now derives `served` and `walks` of `OwedCalls.Owed` from smaller facts (`ServedReplies`, `WalkCalls`), so the bullet of ba0d0482 no longer holds for those two.
  Open: nothing builds an `Owed` for a real process. The bodies of `serve_stream` and of the cursor in `named_checkpoint.rs` are read.
- feat(tx, typed, writer, erase-ledger, erasure, maintenance): an erase by unit of more rows than one record names is recorded in parts. The first record closes the units (`Effect::RowsOwed`, `Entry.rows_owed`), later ones name the rows (`FamilyErase.more`, `Entry.part_of`), and the last resolves the erase. A fork's resolution goes the same way. Every new field is additive and left out where it says nothing. The ledgers that jobs and the census review read are charged to the node's memory. Nothing was compiled, generated, proved or run.
  Owes the builds and tests of `rtdb-fold-core` (new: `an_erase_that_owes_its_rows_is_owed_by_its_issuer_until_the_last_part`), `rtdb-erase-ledger` (new: `an_erase_in_parts_hides_its_units_at_once_and_is_resolved_by_its_last_entry`), `rtdb-typed` (new: `an_erase_leaves_its_versions_to_later_records_only_past_the_budget`), `rtdb-tx` (new: `a_long_history_is_split_and_each_posting_goes_with_its_last_version`, `a_full_part_takes_no_other_row_and_an_empty_one_always_takes_a_version`; changed: `replay_binds_the_resolution_ticket_and_unit_digest`), `rtdb-writer` (new: `an_erase_of_more_rows_than_one_record_names_hides_them_at_once_and_goes_on_after_a_crash`), `rtdb-erasure` (new: `the_entries_that_name_the_rows_of_an_erase_in_parts_are_known_only_with_the_last`), `rtdb-maintenance`, `rtdb-catalog`, `rtdb-database` and `rtdb-host`. Regenerate `tools/crate-graph/persisted-names.json`. Run the shell gates `deadline-copies`, `erase-retirement`, `erased-units`, `erasure-removal`, `expiry-folded-total`, `hold-gate-per-unit`, `placed-erase-receipt`, `placed-row-keys`, `predicate-erasure`, `purge-receipt`, `scoped-erase` and `suspension` with their mutants, which were compared with the source as text only, and check `spec/erasure.allium`.
  No test covers: the purge of such an erase to its receipt, a fork whose resolution takes several records, an issuer that ends between two parts, a part refused as too large and halved, and a legal hold between two parts. `ERASE_PART_BYTES` and the bytes of a row are estimates that nobody measured.
  Not proved: that the parts of one resolution name every version. By reading, the postings of what is left stay visible because each part erases a posting only with the last version that carries its unit.
- refactor(verify): Lean `RTDB.Core.Values` loses its copy of the scalar, field and struct type join. `RTDB.Query.TypeJoin` holds the only one, and its case `lean-TypeJoin` checks it. Nothing used the copy. Nothing was elaborated.
  Owes `lake build RTDB` and the case `lean-TrieSiblingOrder`, which compiles `RTDB.Core.Values`.
  Read, and left as they are: no generic prefix-free law was added. Verus proves one (`writer_seal::codec::prefix_iff`), so a shared one would replace nothing.
- feat(verify): `link/run.py` keeps the passing cases of each area in the proof cache and starts its temporary package from the checkout's build, `verification/run.py` restores and stores the Lean build, and `verify_changed.py` runs only the Lean, Verus and Link proofs that a branch can affect. Each area now gets its own translation, where one module held them all. Nothing was run.
  Owes `python3 verification/rtdb/link/run.py --selftest`, a full `link/run.py --no-cache` followed by a cached one, `verification/run.py --selftest-verus-coverage`, and `verify_changed.py --list` against a known change.
- fix(keys, unit-store, reclaim-ledger, writer, database, erasure, cell)!: no digest that outlives an erased row confirms a guess of it, in a recovery image or in the name of a held answer. Every object of a recovery image holds a random salt of its own (`ImageSalt`, domains `rtdb/recovery/image-base/v10` and `rtdb/recovery/image-suffix/v2`), because a replacement keeps the digests of the certificate and of the base for life. The object of a held answer is named under the lineage's object-name key (`AnswerHome::key`) and no longer by the digest of its body. No proto or generated file changed. Nothing was compiled, tested, proved or generated.
  Owes the builds and tests of `rtdb-keys` (new: `once_the_objects_are_gone_no_kept_digest_confirms_a_guessed_batch`), `rtdb-unit-store` (new: `a_held_answer_is_not_named_by_the_digest_of_its_body`), `rtdb-reclaim-ledger`, `rtdb-erasure`, `rtdb-writer`, `rtdb-database`, `rtdb-cell`, `rtdb-adapter-server` and `rtdb-host`, and the shells `answer-guard` and `recovery-certificate` with one new rule each and four new mutants in `read.py` and `storage.py`.
  Read and left as they are: the staging release ledger (its manifest digest covers part digests that are salted in the leaf, which goes with the release), the cold manifest digest (it covers digests of sealed bytes, keyed iid prefixes, names and times, and no row value), and `history_fingerprint` (compared in memory, never stored).
  Not covered: no test runs a whole erase and then searches a bucket listing for the digest. A provider's own access logs can keep the name of a deleted object.
- refactor(log, reclaim-ledger): the new crate `rtdb-log-release` holds `TrimCut`, `AccountedHistory`, `HistoryGivenUp` and the functions that make them, and only the log and the ledger may depend on it. Five text rules of `restorable-floor` went with their mutants. Nothing was compiled, proved or run, and both lock files were edited by hand.
  Owes the builds and tests of `rtdb-log-release`, `rtdb-log`, `rtdb-reclaim-ledger`, `rtdb-writer`, `rtdb-erasure`, `rtdb-cell` and `rtdb-host`, the `compile_fail` doctests of `log/src/lib.rs`, `released_record.rs` and `kept.rs`, and `cargo metadata --locked` for the workspace and `bench`.
  Owes `tools/crate-graph` (new: `test_only_the_ledger_and_the_log_reach_what_releases_log_records`), the Verus area `segment_collection` (`trim_cut.rs` moved, `released_record.rs` new), the link area `trim_release`, the shell `restorable-floor` and `verification/rtdb/census.tsv`.
- fix(writer, row-deadlines, cell)!: a trim of the reaction checkpoints stops at the newest root that the register publishes, and a birth whose cut the floor has passed is refused. Before, the trim followed the floor alone, so the successor of a declared loss, a continuing fork that was finished late and an exported image could begin without any reaction, and nothing told it. All deletions and trims are listed in `dev/architecture/reclamation.md`, "Every place that deletes". Nothing was compiled, elaborated, tested or run.
  Owes `lake build RTDB.Reclaim.CheckpointTrim` (new, two controls), the builds and tests of `rtdb-row-deadlines` (a changed signature and one new assertion), `rtdb-fold-persisted`, `rtdb-writer` (new: `a_floor_above_the_newest_registered_root_keeps_the_checkpoint_that_a_loss_would_read`) and `rtdb-cell`, and the shells `deletion-sites` (new, 6 required texts and 5 closed lists with 11 mutants), `birth-deadlines` and `fork-reaction-version`.
  Open: no test finishes a continuing fork, or exports an image, after the floor of its parent passed the cut. The control records in the list were each read at the delete and not at every caller. A raise reads the root register once more, and so does each flush.
- fix(database)!: the receipts of a series change and of a range erase name what they changed by a keyed digest. Before, each was a plain hash of readable bytes (the place and the series, or the bounds of the range), so whoever kept a receipt could check a guess of them, also after an erase. The phase and the ordinal did not change, so the order of a feed is the same. No stored RTDB form changes; a cursor that a reader kept over such an event is no longer found. Nothing was compiled or run.
  Owes the builds and tests of `rtdb-crypto`, `rtdb-keys` (new: `a_change_range_is_named_by_the_lineage_key_and_both_bounds`) and `rtdb-database` (new: `a_series_receipt_names_its_series_by_the_lineage_key_alone`; changed: `event_keys_order_writer_operations_and_erase_repairs`), and the shell gate `change-feed`.
  No test reads a series feed of a real fork beside its parent: that the receipts agree follows from the key of the lineage, by reading.
- build(clock): no crate below the roots reads an OS clock, except the five that `CLOCK_READERS` in `tools/crate-graph/purity.py` names. The six copies of `clippy.toml` are one at the root, which now lists `elapsed`, Tokio's `Instant` and `clock_gettime`, and twelve more deciding crates deny it. Nothing was run: the crates without a reader were found by search.
  Owes `python3 -I -B tools/crate-graph/purity.py --selftest`, `python3 -I -B tools/crate-graph/check.py` and `cargo clippy --workspace`, which must accept the root `clippy.toml` (`allow-invalid` on the paths of absent libraries).
  Still direct, on the runtime's timeline: the register read deadlines of `rtdb-cell-records`, the entry wait of `rtdb-cell-membership` and the unread-answer watch of `rtdb-grpc`. Each needs the `Monotonic` port in its constructor before its entry can go.
- fix(auth): a verified password is remembered for its five minutes by the injected clock, and the time the host was suspended counts. It read `std::time::Instant` before, which stops during a suspend on some hosts and which a simulation cannot move.
  Owes `cargo test --locked -p rtdb-auth password::tests`. No test suspends the clock under the cache.
- refactor(writer): an `Append` takes a `HeadDecision`, which only a candidate of the speculative head makes and only `stage_decided` gives out. Five text rules went with their mutants, one was added for the moved constructor, and two follow the new type. The rules were compared with their mutants as text only. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-writer`, the Verus area `retained_watch_ack` (its opaque type of the decision was renamed), the shells `decision-lookup`, `group-commit`, `timed-global` and `window-pending` with their mutants, and `verification/rtdb/census.tsv`.
- refactor(tx): a `PreparedAppend` holds the spent lookup of its key (`LookedUp`), which only a vacant slot or an earlier preparation supplies. Three text rules went with their mutants, and two follow the new call. Nothing was compiled, proved or run.
  Owes the builds and tests of `rtdb-tx` and `rtdb-writer`, the shell `decision-lookup` with its mutants, and `verification/rtdb/census.tsv`.
- fix(writer, typed, fold-persisted)!: an erase that takes a sample of an instant series wakes the non-keyed reactions of its place, in both engines. The text rules `authz-firing-gate` and `row-deadline-head` were compared with their mutants as text only.
  Owes the builds of `rtdb-fold-persisted`, `rtdb-typed`, `rtdb-typed-memory` and `rtdb-writer`, the tests `an_erase_of_a_consumed_sample_wakes_the_reaction_and_the_next_firing_passes` (`rtdb-writer`), `an_erase_of_a_sample_wakes_the_reactions_of_its_place` (`rtdb-typed-memory`) and `erased_replacement_keeps_its_point_retraction_across_checkpoint_and_fork` (`rtdb-fold-persisted`), and the shells `authz-firing-gate` and `row-deadline-head`.
  Open: an erase that a fork takes over from its parent wakes no reaction, for rows and for samples. No Bijection handler ran over the expired cursor that follows.
- refactor(reclaim): the admissions to record an unread range and to close a masking mark have a module of their own and are no longer `Copy`. One text rule went, and it had no mutant. Nothing was compiled, proved or run.
  Owes the build, tests and doctests of `rtdb-reclaim`, the build and tests of `rtdb-erasure`, the shell `disposal-tombstone`, and `verification/rtdb/census.tsv`.
- refactor(effects,cell-due,cell): `DueRunner::run_local` and the agent's writer tick run as one shared actor core, one pass at a time (`rtdb_effects::actor::{passes, run_passes}`). Nothing was compiled, proved or tested.
  Owes Verus `actor_passes` with its 2 controls, whose expected diagnostics were written by reading, and `verification/tla/check.py Passes` with its 2 controls.
  Owes `cargo test -p rtdb-effects actor`, `cargo test -p rtdb-cell-due --lib due_runner`, the build of `rtdb-cell` with its writer tick tests, and the inventory check.
  No production code calls `schedule_idle_park`, `cancel_idle_park` or `schedule_reseat`, so `run_local` has nothing to do in a running node. The cell's own residency parks idle writers, and nothing raises a pool format minimum.
  Owes the build, tests and doctests of `rtdb-reclaim`, the build and tests of `rtdb-erasure`, the shells `disposal-tombstone` and `reclaim-kernel-step` with their mutants, and `verification/rtdb/census.tsv`.
- refactor(writer): the root that a park seals is cut in `pipeline/flush/cut_root.rs`, and its field is private there. Two text rules went with their mutants, one was split at the file boundary, and four follow the moved text. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-writer`, the Verus areas `erase_mark` and `root_cover` (one more caller source each), the shells `checkpoint-made`, `durable-writes`, `registered-retained-roots` and `shard-flush-erasure` with their mutants, and `verification/rtdb/census.tsv`.
- fix(writer): the history window ends a held answer. `advance_history_floor` and `raise_floor` end the answers below both the floor in force and the read floor of the head (`WriterCore::end_passed_answers`). The judge already refused a guard at such a cut, so no decision changes, and a repeat of a recorded request is still answered from its receipt.
  Before this, `raise_floor` ended answers at the floor in force, which can lead the read floor of the head. A repeat could then be refused while an earlier send of the same request, put back in order, still applied.
  Owes the builds and tests of `rtdb-writer` (new: `the_history_window_ends_a_held_answer_once_the_head_refuses_its_cut`), `rtdb-host` (new: `a_repeat_is_answered_from_its_receipt_after_the_answer_of_its_guard_ended`) and `rtdb-adapter-server`, and the shell `answer-guard` with two new rules and three new mutants in `read.py`. No law states the order between the answer floor and the read floor.
  Cost: each collection now lists the held answers of its database, and writes the fence register when the floor moved.
  Open: a parked or quiet database keeps the answers of its last window until a later root moves its read floor.
- verify(tx): new Verus and link area `window_opening` (`tx/src/time_window/opening.rs`): `check_not_before` and the empty-window test of `decide_request` and `decide_ops` are Lean `Writer.Window.{checkNotBefore, Window.empty}`. Owes Verus `window_opening` with its 2 controls, link `window_opening` with its 2 controls, `lake build RTDB.Writer.Window`, the `rtdb-tx` tests of `time_window` and `decide`, shell gate `window-pending` with the two rewritten mutants in `shell_tests/writer.py`, and regenerated census tables.
- refactor(log): `RestoreClaim::give_up` takes a `GivenUp`, which a verified loss certificate or a settled restore's decision supplies. Three text rules went with their mutants, one was added for the constructor, and two follow the new call. Nothing was compiled, proved or run.
  Owes the build and tests of `rtdb-log` and the builds of `rtdb-writer` and `rtdb-cell`, the shells `log-calls` and `hold-private-rewind` with their mutants, and `verification/rtdb/census.tsv`.
- refactor(fold-persisted, cell): `PublishedCheckpoint` and `Continued` each have a module that holds their private fields and their constructors. Two text rules went with their mutants, and three follow the moved text. Nothing was compiled, proved or run.
  Owes the builds and tests of `rtdb-fold-persisted` and `rtdb-cell`, the Verus areas `root_cover` and `segment_collection` (one more caller source each), the shells `checkpoint-made` and `retained-trust-predecessor` with their mutants, and `verification/rtdb/census.tsv`.
- test(reclaim, erase-ledger, trust, log): six `compile_fail` doctests replace four text rules on private fields and copies. The error codes were chosen by reading. Nothing was compiled or run.
  Owes the doctests of `rtdb-reclaim`, `rtdb-erase-ledger`, `rtdb-trust` and `rtdb-log`, the Verus area `reclaim_kernel_step` (it mounts `unneeded.rs`), the shells `complete-listing`, `retirement-gate`, `authz-read-release` and `seal-evidence` with their mutants, and `verification/rtdb/census.tsv`.
- verify(repr): Lean `RTDB.Algebra.Heap` states the laws of `rtdb_value::algebra::heap` for every lawful order, and `RTDB.Repr.Heap` proves its merge once for such an order. The theorems about a numeric key follow from it. Nothing was compiled or proved.
  Owes `lake build RTDB.Algebra.Heap RTDB.Repr.Heap RTDB.Read.Sections RTDB.Query.RankCutoff RTDB.Repr.Controls`, link `--area compaction_heap` and the axiom audit.
- fix(reclaim-ledger, writer): the withdrawal of a late birth also removes the copies of a birth root. A writer or a collection that stopped before it stored such a copy could finish after the disposal swept, and the listed copy then held the disposal receipt, and every erase of the family with it, for ever. A database whose roots another fold encoder wrote is refused with `rtdb/fold-encoder` again, where recovery had reported `rtdb/root-damaged`. Nothing was compiled or run.
  Owes the builds and tests of `rtdb-unit-store`, `rtdb-reclaim-ledger` (changed: `a_birth_written_after_the_sweep_does_not_hold_the_receipt`) and `rtdb-writer` (new: `a_root_of_another_encoder_is_not_reported_as_damaged`), and the shell `deletion-sites` with one new rule and mutant.
- verify(writer, log): new link areas `sequencer` (`first_time` and `launches` of `writer/src/pipeline/sequencer.rs` are Lean `stepPast` and the new `Writer.Sequencer.launches`) and `record_charge` (`retained` of `log/src/segment_log/charge.rs` is Lean `RecordCharge.retained`). Only specs and contracts moved; no executable line did. Owes `lake build RTDB.Writer.Sequencer` for the new `launches_iff`, both link areas with their 4 controls, Verus `system_time`, `codec` and `retained_watch_ack`, and regenerated census tables.
- fix(cell)!, fix(adapter-server), refactor(lineage, tx): four more boundaries read a reply by `rtdb_value::outcome`. Nothing was compiled, elaborated, proved or run.
  Owes the build and tests of `rtdb-cell` (new: `control::act_sends::tests`), `rtdb-adapter-server` (new: `an_edit_that_ran_out_of_time_may_have_applied_and_a_conflicting_one_did_not`, `a_mutation_whose_error_leaves_its_fate_unknown_is_never_answered_as_not_applied`), `rtdb-lineage` (`renewal_preserves_definite_refusals`) and `rtdb-tx`, the build of `rtdb-host` with its `cell` tests, and the shells `membership`, `founder-authority`, `operator-authority`, `hold-gate-store-down` and `typed-busy`. Regenerate `verification/rtdb/census.tsv`.
  Open: no law covers `ActSends`, which composes the verified `classify`, `turn`, `after` and `settle`. That a node decides a repeated act once is the act's own rule and was not reviewed here.
- refactor(value,typed,index,unit-store,query-scan): the search of a frame's samples, of an index's restarts, of a unit's pages and of a scan's active rows is `rtdb_value::algebra::cut::{partition_places, try_partition_places}`. Each kept its own loop, and none was proved. Nothing was compiled, proved or run.
  Owes Verus `algebra` (2 new functions, 2 new controls, 1 changed control), the builds and tests of `rtdb-value` (new: `a_search_by_place_reads_only_the_places_it_is_given`), `rtdb-typed`, `rtdb-index`, `rtdb-unit-store` and `rtdb-query-scan`, and `verification/rtdb/census.tsv`.
  The restart search may read other slots than before, so a section with a damaged restart may refuse at another slot. The answer over ordered restarts is the same.
  No area mounts the four callers, so that their rows are ordered is by reading.
  Still with a loop of their own: `history/src/basis.rs` and `persisted/read_demand.rs`, which await each probe, and `reclaim-ledger/src/root_history/search.rs`, which proves how many it takes.
- verify(writer): new Verus and link area `log_headroom` (`writer/src/pipeline/log_headroom.rs`): the class ceilings and the stock of `LogBudget::admit` are Lean `LogHeadroom.ceiling` and `RecordCharge.admitWord`. Owes Verus `log_headroom` with its 3 controls, link `log_headroom` with its 3 controls, `lake build RTDB.Writer.RecordCharge`, the `rtdb-writer` tests `log_headroom_charges_exactly_the_sealed_members_under_the_class_ceiling`, `crowded_keepers_refuse_only_what_can_wait` and `full_evidence_refuses_new_client_work_and_nothing_owed`, and regenerated census tables.
- fix(cell, cell-records, adapter-server)!: a discard keeps only whether its fork has a filter (`ForkDiscardTarget.filtered`). The selection stood in clear in the fork disposition and, through `DropEvidence::ForkDiscard`, in the terminal envelope of the child, and no erase reaches either. No digest replaces it, because the child, its parent, cut and feed key name the fork. The disposition goes to format 11. Nothing was compiled, tested or run.
  Owes the builds and tests of `rtdb-cell-records`, `rtdb-cell`, `rtdb-host` and `rtdb-adapter-server` (new: `a_discard_says_that_its_fork_has_a_filter_and_never_which`), and the shell `fork-discard-fence` with its mutants (three new).
  Open: the receipt of a Fork keeps a digest of the request without a key, and the filter is part of it. It confirms a guess of a filter until the receipt goes, at least 24 hours after the request (`RETRY_FOR`), or longer while the receipt has no outcome.
- feat(typed, writer)!: a withdrawal states whether it gives up the work its enrollment still owes, and one that does not is refused while a slot exists (`ReactionMutation::Withdraw { id, owed }`). Nothing was compiled, generated, tested or run.
  Owes the protobuf code and descriptor digests of `data/reactions_and_deadlines.proto` and `tx/proto/outcome.proto`, the regeneration of `tools/crate-graph/persisted-names.json`, the shells `authz-firing-gate` (two new rules with three mutants) and `placed-only-descriptors-frozen`, the conformance vectors, and the builds and tests of `rtdb-typed`, `rtdb-adapter-api` (new: `a_withdrawal_states_what_happens_to_work_still_owed`), `rtdb-tx` (changed: `frozen_reaction_withdrawal_bytes_require_an_interest_id_and_a_word_on_owed_work`), `rtdb-writer` (new: `a_withdrawal_ends_owed_work_only_where_its_caller_gives_it_up`; changed: `staged_reaction_edits_settle_only_at_publish`), `rtdb-typed-memory` (changed: `memory_reaction_edits_share_the_decision_and_deadline_slots`), `rtdb-cell`, `rtdb-adapter-server` and `rtdb-conformance`.
  Not covered: no test has a change and a refusing withdrawal in one append group. There the refusal of the append takes the whole group with it, as a stale cursor does. No law states the rule.
- fix(terraform): an instance refresh of a keeper zone stops by itself when a replacement does not serve. A launch hook that `keeper.sh` completes on `logkeeper_up 1`, a `not-serving` alarm for each zone, one composite alarm that every refresh names, and the output `keepers.refreshes`. Nothing was applied, planned, tested or run.
  Owes `terraform validate` and `terraform test` of `rtdb-cell` and `keeper-fleet`, `keeper-fleet/tests/{leave,identity}.sh` on Linux, shellcheck, and one real refresh with the registers bucket denied to the keeper role. AWS documents the hook, the alarm preference and the retry for an hour. It does not say whether an instance whose launch hook ends in `ABANDON` also runs the termination hook. If it does not, a keeper that serves but cannot reach Auto Scaling for two hours after its launch loses its instance without its permission.
  A keeper publishes that its start waits, and knows `--await-register`, from Logkeeper 67256d27. The pin is still 2c0a34c2. With an older image the hook and the alarms work, and a host that cannot read its pools starts again every 240 seconds, as before. Moving the pin needs `drop_segment_past` in RTDB's `Maintenance` wrappers and `WitnessedTime` at its calls of `Lease::usable` and `Lease::expire`.
- refactor(cell-due): `DueRunner::direct` runs as the actor core `Director` over the shared loop, its effects are carried out by `DirectorDesk`, and `Parked` keeps the children that outlive a worker. Nothing was compiled, proved, model-checked or tested.
  Owes Verus `due_director` with its 2 controls (no run of any draft; its expected diagnostics were written by reading) and `actor_passes` again, whose `turn` is public now.
  `review`, which orders the pending shards, is external to that proof and has no contract: only its unit test and the model speak about the order.
  Owes `verification/tla/check.py Director` with its 2 controls, and `cargo test -p rtdb-cell-due --lib due_runner`, all of whose director tests now run over the new loop.
  Owes the shell gate `due-report` with its mutants and the inventory check. The changed rules were only matched against the files as regular expressions.
- verify(writer): new Verus and link area `scope_verdict` (`writer/src/pipeline/grant/scope_step.rs`): `WriterAdmission::require_scope_for`, `SeatGrant::require_scope` and `Admission::check` share one step, which is Lean `Suspension.scopeDecision` and `SuspensionKind.admits`. Owes Verus `scope_verdict` with its 3 controls, link `scope_verdict` with its 2 controls, the `rtdb-writer` tests of `grant` and `pipeline::tests::suspension`, shell gate `suspension` with its three rewritten rules and the rewritten mutants in `shell_tests/writer.py`, and regenerated census tables.
- verify(tx, fold-persisted): new Verus and link area `retained_rows` (`tx/src/replay/rows_below.rs`): `Committed::trim_to` and `retained_below` count rows by Lean `RetainedRelease.Prefix.removed`; new link area `readable_window` binds the existing contract to Lean `FoldMetaLaws.readableWindow`. Owes Verus `retained_rows` with its 2 controls, Verus `readable_window` with its 2 controls (one had its text moved), both link areas with their 2 controls, the `rtdb-tx` replay test that trims charges, and regenerated census tables.
- feat(typed, tx, writer, erase-ledger, erasure, adapter-api): an erase by unit can say when it was asked for (`EraseUnits.requested_at`, on the wire `requested_micros`), and its legal deadline runs from the earlier of that time and the commit. A deadline that has passed is accepted and stated as it is, and a time after the commit is refused. The pending answer and the receipt give both times and their seals bind them. Nothing was compiled, generated, proved or run.
  Owes the builds and tests of `rtdb-typed`, `rtdb-tx`, `rtdb-catalog`, `rtdb-reclaim`, `rtdb-fold-persisted` (new: `an_erase_late_at_its_commit_stays_named_while_work_opened_before_it_may_be_answered`), `rtdb-erase-ledger` (new: `an_entry_says_when_its_erase_was_asked_for_and_holds_no_write_back_for_a_time_before_its_commit`), `rtdb-erasure`, `rtdb-writer` (new: `an_erase_is_due_from_when_it_was_asked_for_even_where_that_has_passed`), `rtdb-typed-memory` (new: `an_erasure_asked_for_before_its_commit_is_due_from_then_and_one_asked_for_later_is_refused`), `rtdb-adapter-api`, `rtdb-adapter-server`, `rtdb-conformance`, `rtdb-cell` and `rtdb-host`. Regenerate `tools/crate-graph/persisted-names.json`. Run the shell gates `erasure-removal` and `predicate-erasure` with their mutants, and check `spec/erasure.allium`.
- verify(history): new link area `frame_address`: `position` and `earlier_cut` of `history/src/frame_header/version_line.rs` also state Lean `Log.FrameAddress.{position, earlierCut}`. Only specs and contracts moved. Owes link `frame_address` with its 2 controls and Verus `codec`, `fold`, `system_time` and `retained_watch_ack`, which mount the file.
- refactor(cell-membership,cell): `membership::run_cell` runs as the actor core `Rounds`, and the agent's membership refresh as the shared pass core. Nothing was compiled, proved, model-checked or tested.
  A follow round that waits now goes before a second discovery, where a slow bootstrap discovery could keep it waiting before.
  Whether a bootstrap is needed is judged when the timers are armed, so one more discovery or refresh can run after the views became complete.
  Owes Verus `cell_rounds` with its 2 controls, whose expected diagnostics were written by reading, and `verification/tla/check.py Rounds` with its 2 controls.
  Owes `cargo test -p rtdb-cell-membership --lib membership`, the builds of `rtdb-cell` and `rtdb-host`, and the shell gate `membership`.
- fix(log): pin Logkeeper ac6a6bcb, which has the crate `logkeeper-durable`. No log format, wire or store version changes. `Lease::usable` and `Lease::expire` take a whole `WitnessedTime`, so `value/src/lapse/deadline.rs` and `held_answers.rs` pass the one bound that they have. The test doubles of `Maintenance` implement `drop_segment_past`. RTDB does not call it: a segment whose successors lost every keeper is dropped as before. Nothing was compiled, elaborated, tested or proved, by Logkeeper either, and the locks were edited by hand.
  Owes `cargo metadata --locked` for both locks, the builds of every crate that names Logkeeper, the tests of `rtdb-value`, `rtdb-reclaim-ledger`, `rtdb-writer`, `rtdb-cell` and `rtdb-host`, the Verus area that mounts `lapse/deadline.rs`, the Lean estate over the new pin (`Writer.AppendWitness` rests on the changed `FreshRounds`) and the gates over the pinned source.
- refactor(value,tx,erase-ledger,log,typed,fold-persisted): two more laws are proved once for every type, `rtdb_value::algebra::{join, fold}`, with Lean `RTDB.Algebra.{Join, Fold}`. The masking mark and the covered cut of a replay call one `raised` and one `reaches`. The clock envelope shows that its join is lawful, and gains that the order of observations does not matter. The byte charges of a replay, the sums of a bound's exposure, and the rows of a live table and of its writes take their append and prefix laws from the fold, and eight Verus inductions and two Lean ones went. Nothing was compiled, proved or run.
  Owes Verus `algebra` (22 new functions, 5 new controls), `erase_fences` (2 controls moved to `algebra`), `fold` (1 changed control), `restore_spans`, `segment_boundary`, `system_time`, `receipt_evidence`, `adapter_submit_judge`, `live_install`, and the dependency areas `packet_cover` (3 new functions for `joined_least`) and `segment_collection`, all with their controls. `adapter_submit_judge` and `live_install` failed at `955bb3a2ad` already.
  Owes `lake build RTDB.Algebra.Join RTDB.Algebra.Fold RTDB.Read.VisibleWindow RTDB.Read.Sections RTDB.Cell.ReceiptRace RTDB.System.OpenedHead` with the axiom audit, the builds and tests of `rtdb-value` (new: `a_mark_rises_to_the_higher_side_and_no_mark_is_the_lowest`), `rtdb-tx`, `rtdb-erase-ledger`, `rtdb-log`, `rtdb-typed` and `rtdb-fold-persisted`, and `verification/rtdb/census.tsv`.
  Still with a maximum of their own, a line each: `floor_step.rs`, `signed_line.rs`, `meta/clock.rs`, `frame_bound.rs`, `retry_identity/ledger.rs`, `trie/summary_step.rs` and `settlement/decision.rs`.
- refactor(keys, store-fs): a durable key file or object gets its name through the states of `logkeeper_durable`: written, synced, named, and its entry synced. `clippy.toml` denies `rename`, `hard_link` and tempfile's `persist` in every crate that opts in, and `rtdb-keys` and `rtdb-store-fs` now do. The two exemptions are the ephemeral writes of `blob_store.rs`, which take no barrier. Nothing was compiled, linted, tested or proved, and both locks were edited by hand.
  Changed: `complete` syncs the staged file again before it links it, one more flush for each staged upload. A failed sync of a parent directory names the object and not that directory. On Windows a replaced object keeps the temporary-file attribute, which tempfile's `persist` cleared.
  Owes `cargo metadata --locked` for both locks, Clippy, the builds and tests of `rtdb-keys` and `rtdb-store-fs`, the provider conformance suite over the filesystem store, `tools/crate-graph/{check,purity}.py`, and `verification/rtdb/census.tsv`.
  Open: `cell/src/zone_peers.rs` and `scratch/src/local.rs` still rename directly. Neither keeps durable state, and neither crate opts in to the lint.
- feat(typed, tx): an erase in parts can share its batch with other operations and conditions. The first record decides and answers all of them as if the rows were gone. It names the erased rows that another operation of the batch changes, and only the names of the other rows wait. The judge decides over the finished writes (`rtdb_typed::erase::parts::leave`), and replay refuses a record that leaves rows and names one that nothing else changes. Nothing was compiled, generated, proved or run.
  Owes the builds and tests of `rtdb-typed` (new: `a_batch_leaves_rows_to_later_records_only_past_the_budget`, `a_row_that_the_batch_changes_is_named_at_once_and_every_operation_keeps_its_writes`), `rtdb-tx`, `rtdb-typed-memory` and `rtdb-writer` (new: `an_erase_in_parts_lands_with_the_other_operations_of_its_batch_in_the_first_record`), and the shell gates over `typed/src/judge.rs` with their mutants.
  Open: no test has a bound, a hold, an alternative or a deadline in such a batch. A put that needs the room of an erased row that waits is refused for capacity.
- fix(tx, typed, index, value): the reader's half of an `unchanged` guard. Each stored version reaches the judgment as one value (`judge::row_history::Stored`), and one function turns a row's versions into its changed slices. Lean `StoredHistory.sources` builds `RowHistory.Sources` by induction over the log. Nothing was compiled, tested, proved, linked or generated.
  Owes the builds and tests of `rtdb-typed`, `rtdb-index`, `rtdb-value`, `rtdb-tx` (new: `a_mask_that_the_ledger_does_not_explain_retires_the_basis`) and `rtdb-writer` (new: `a_guard_over_rows_that_expire_holds_until_a_row_of_its_basis_ends`, `a_guard_behind_an_erase_that_the_ledger_does_not_name_yet_does_not_pass`), the Verus areas `change_images`, `change_posting`, `change_reach`, `adapter_submit_judge` and `contributor_page` with their controls, the link areas `unchanged_guard` and `change_posting`, the Lean modules `Core.ChangePosting`, `System.CommittedRead`, `Transaction.RowHistory` and `Transaction.StoredHistory`, and the shells `adapter-judge-step`, `expiry-sweep`, `row-expiry` and `version-time`.
  Open, by reading: `StoredHistory.Reads` and `Seeks`, the decoding of an event into `Stored`, and the one operation that `lowering::lowered` makes of each step.
- fix(erasure, lineage, cell): the release of a declared loss ends for a family imported from a lost region. By reading only. Owes a compile of `rtdb-erasure`, `rtdb-lineage`, `rtdb-reclaim` and `rtdb-cell`, the new tests `the_imports_of_one_family_are_relatives_although_their_founder_was_born_elsewhere` and `the_adopted_lineage_key_goes_with_the_last_import_of_the_family`, the changed `a_loss_end_carries_its_evidence_and_continuation`, and the shell gates `custody-destroy` and `disposal-tombstone` with the rewritten mutants in `shell_tests/history.py` and `shell_tests/log.py`.
  No test damages a ledger entry before a release and counts the two incidents, and none shows that a loss without a lost erase raises none. No test ends two imports at the same time, or ends one while another is still being imported: an import that adopts the key during the destruction can lose it.
- refactor(log): the bit-proof kit lives in Logkeeper (`Bits`), at the pin 51bd1908, and `RTDB/Bits` is gone. From ac6a6bcb that pin changes only Lean and verification files. `Log/FrameCommitment.lean` `RestoreWord` uses `Bits.Words` in place of a map through `Fin 256`. The checks over the pinned source state the new shape of the fresh rounds and the new call `drop_segment_past`, which the pin ac6a6bcb had left stale. Nothing was elaborated, proved or built.
  Owes the Lean estate and `audit_axioms.py` over the new pin, `Log.FrameCommitment` first, `check_inventory.py`, the gates over the pinned source (`logkeeper-seat-roll`, `logkeeper-log-calls`), and `cargo metadata --locked` for both locks.
  Owes Verus `bit_laws` with its controls, never run. No area includes `laws.rs` yet.
  Owes in Logkeeper `lake build Bits BitsTactic`: `Bits.Tactic` (`bv_kernel`) and `Bits.Codec` were never elaborated, so no default build imports them.
- fix(writer): a fork at a position of a database whose first writer has committed nothing is judged on the version line of the birth root, which is read from its object. Before, an imported database there was read as one that starts at zero, and the fork was refused until the first commit. Nothing was compiled, tested or run.
  Owes the build and tests of `rtdb-writer` (new: `a_fork_point_of_a_woken_database_is_on_the_line_of_its_birth_root`) and the shell `cut-coordinate-ports` with its mutants (one new).
  This closes the open note on `aligned_fork_stream` above. `HeadAccess::version_line` already answers that the line is not known yet in that state, and its caller asks again.
- fix(cell): only a capability addresses a pool database by its id (`PoolReads::addressed`). Since 18731e80b6 a configured account could give the id of a database, and `AccessPolicy::grant_on` then judged it by its `*` grant instead of the grant on the database's name. It now gets the refusal of an unknown name. Three source rules follow the closed registry of signing domains of 460e45bdbd: `authz-member-actor`, `recovery-certificate`, `threshold-root`.
  Nothing was compiled or run. Owes the build and tests of `rtdb-cell` (`only_a_capability_addresses_a_database_by_its_id_and_an_id_is_never_a_binding`) and the shells `authz-deny-by-default`, `authz-member-actor`, `recovery-certificate` and `threshold-root` with their mutants.
  Open, and older: a pool node attaches a database under its id (`catalog_name`). So the writer's data calls (`Call::reader_scope`, `authorize_submit`, `submit_admission`) and SQL and Native sessions look a configured grant up under the id, where a grant on the published name does not apply and `*` does. The attachment has to carry the published name for this lookup. Capabilities are not affected.
- `deletion-sites` matches names in text: a renamed import, a function value or a new wrapper in a listed module escapes it. A stronger form lists the lowest delete functions under `disallowed-methods` in the root `clippy.toml`, with an `allow` at each listed site. Clippy matches the path, so it sees the first two. It touches every site and needs a clippy run. Not done.
- fix(fold-persisted, maintenance), verify(catalog, format): a capped file of unit index entries is rewritten before ordinary compaction once a restore in place undid versions (`DbHead::uncaps_first`). Such a file was always offered for its rewrite, but last, so on a busy database every erase by unit could read it whole again without an end. What a cap leaves of a row is one decision under contract (`ForkCap::leaves`), and a Bloom filter marks and seeks through `format/src/bloom/probe_step.rs`. Nothing was compiled, tested or proved.
  Owes Verus `decided_once` (new: `ForkCap::leaves`, `an_undone_row_is_left_out`, changed: `clip`, one new control; the control `the_cut_excludes_its_own_receipt` had not matched the source since `last_version` came and is repaired) and `dated_file` (new module `probe_step`, law `an_added_value_is_found`, two new controls), the Lean build of `RTDB.Erase.UndoneRows` (comment only), the builds and tests of `rtdb-format`, `rtdb-catalog`, `rtdb-fold-persisted` (new: `only_a_restore_puts_the_caps_of_unit_index_entries_before_compaction`), `rtdb-maintenance` and `rtdb-writer`, the shells `segment-unit-filter` and `version-time` with their mutants, and the census.
  Open: an erase that is behind its deadlines still holds every other rewrite back, these included. No test plans such a file behind a waiting compaction. The bitmap (`roaring`) is a premise.
- fix(erasure, erase-ledger, fold-core, tx): an erase by unit is purged only once the entry of each resolution settled, and not only those in parts. A resolution takes the legal deadline of the erase it resolves (`LineageErasures::family_due`), and a late one leaves its removal a day before writes are held back (`Entry::removal_due`). Nothing was compiled, proved or run.
  Owes the builds and tests of `rtdb-fold-core` (changed: the tests of `issue_family`), `rtdb-erase-ledger`, `rtdb-tx`, `rtdb-erasure` (new: `an_erase_is_purged_only_once_the_resolution_of_each_fork_settled`) and `rtdb-writer` (changed: `a_row_inherited_from_the_fork_between_is_named_by_whichever_of_the_two_resolves_first`), the shells `erased-units`, `erasure-removal` and `purge-receipt` with their mutants, and a check of `spec/erasure.allium`.
- verify(keys): `compare_and_put` settles a witness put whose reply was lost through `next_version` and `put_landed` (`recovery/witness/record_step.rs`), in Verus area `witness_record` with 2 laws and 2 new controls; no Lean rule. Owes Verus `witness_record` with all its controls, the shell `recovery-certificate` with its rewritten put rule and 2 new mutants, the build of `rtdb-keys` and its witness tests.
- fix(writer, row-deadlines, fold-persisted, typed-memory): an erase that a fork inherits wakes the fork's reactions, by the lineage mask that records it (`MaskedPlaces`), and a firing can consume a record that wrote no batch (`last_record`). Nothing was compiled, tested or run.
  Owes the builds and tests of `rtdb-fold-persisted`, `rtdb-row-deadlines`, `rtdb-writer` (new: `an_erase_that_a_fork_inherits_wakes_its_reaction_and_the_next_firing_passes`, `a_mask_wakes_the_reactions_of_the_places_that_it_takes_rows_from`; changed: `signed_hashes_materialize_first_progress_using_the_boundary_layout`; `ErasedReactions` and its test are gone) and `rtdb-typed-memory` (new: `an_erase_of_the_parent_wakes_the_reactions_of_its_fork_for_a_row_and_for_a_sample`), and the shells `authz-firing-gate` (eight new rules with nine mutants), `adopted-census` and `text-statistics-epoch`.
  Not covered: no test has a keyed reaction on a fork, a sample under a mask in the writer, or an erase in parts. The memory engine wakes the lane that the erased row's change names, and the writer wakes every lane of the place. No law states that each inherited erase wakes the places it takes from.
- verify(catalog): new Verus and link area `sketch_drop` (`catalog/src/registry/sketch_drop.rs`): `TableMeta::sketches_predate`, which `sketch_drops`, `undropped_oids` and `column_sketches` ask, and `with_sketches_dropped` decide through `must_drop` and `covered_through`; `SketchDrop::covers` is gone. Lean `Multi.RootSketches` now takes signed times and `none` for a table that never dropped, as the Rust does; before it used naturals with 0 for never. Owes the Lean build of `RTDB.Multi.RootSketches`, Verus `sketch_drop` with its 2 controls, the link area with its 2 controls, the builds of `rtdb-catalog` and `rtdb-fold-persisted` with the registry and sketch tests, and regenerated census tables.
- verify(value, tx): new link area `batch_length` binds Lean `Writer.BatchLength.{reach, width, field, receipt}` to the Rust encoders, through three ghost lemmas (`varint::measured`, `submessage::sized`, `recorded::origin_sized`) required by the Verus areas `varint`, `entry` and `receipt_visibility`. No executable code changed. `record`, `batch`, `part` and `body` stay transcriptions: linking them needs a contract on `encode_record`'s length and on `TxBatch::encode`. Owes those three Verus areas and the link area with its 4 controls.
- fix(proof): the last uses of `if_pos` and `if_neg` take the names that Lean 4.35 keeps (31 lines), and PROOF-TASKS names Bijection's lemma index. Nothing was run, `dev/check-static.sh` included.
  Owes `lake build` in `verification/rtdb` for `RTDB.Erase.{AskedDues,DroppedRows,HeldLedger,JudgedDelete,PendingRoot}` and `RTDB.Transaction.StoredHistory`.
  Then `if_true` and `if_false` became `ite_true` and `ite_false` (11 lines, all in `simp only` lists), which owes the same for `RTDB.Cell.HostedSuspension`, `RTDB.Erase.Deadline` and `RTDB.Erase.DeclarationHistory`. So does `RTDB.Query.MemoryAdmission`, which landed later with `if_pos` and `if_neg` (2 lines). Each `cond_true` and `cond_false` already had its current `Bool.` name.
- test(verification): `RTDB.Query.All` imports `Semantics`, `IndexBounds` and `Windows`, so the default build of `RTDB` covers them. No version of the three has been elaborated by Lean; a proof that fails there now fails the whole library build.
  Owes `cd verification/rtdb && lake build RTDB.Query.Semantics RTDB.Query.IndexBounds RTDB.Query.Windows`, then `lake build RTDB.Query.All` and the axiom audit. They landed in e95ba7b488, 2af51ae5d8, 054e60f78b, 68d64f8e6f, 0c34e0f8de and 3976d38c96 without an entry here.
- refactor(plan): the ON pushdown of `optimize.rs` `join` asks `join_push::condition_pushes_into` (2af51ae5d8). Nothing was compiled, proved or run.
  Owes `cargo test --locked -p rtdb-plan` (new: `a_condition_conjunct_filters_only_a_side_the_join_does_not_keep_whole`), `cargo test --locked -p rtdb-sql --test join_pushdowns`, Verus `join_push` and link `join_push`, each with the new control `condition_filters_the_kept_side`.
- refactor(plan): `JoinKind` lives in `join_push.rs`, and `selection_moves` and `condition_moves` decide both pushdowns by join kind, as Lean `JoinKind.selectionMoves` and `conditionMoves`. The moves of each kind are unchanged. Nothing was compiled, proved or run.
  Owes the builds of every user of `rtdb_plan::JoinKind`, `cargo test --locked -p rtdb-plan` (new: `each_join_kind_admits_its_own_moves`), `cargo test --locked -p rtdb-sql --test join_pushdowns`, Verus `join_push` (4 new functions, 3 new controls), link `join_push` (4 new theorems, 3 new controls), `lake build RTDB.Query.Semantics`, and regenerated census tables.
- refactor(query-operators): `BatchSet` keeps a left row of `INTERSECT` and `EXCEPT` by `join_sides::keeps_member`, which link area `join_sides` binds to Lean. The answer is unchanged. Nothing was compiled, proved or run.
  Owes `cargo test --locked -p rtdb-query intersection_and_difference_preserve_left_pages_and_multiplicities` and the other set-operation tests of `rtdb-query`, `lake build RTDB.Query.Semantics` for `intersectAll_step` and `exceptAll_step`, Verus `join_sides` (one more caller source), and regenerated census tables.
  By reading only: that `BatchKeyIndex` under `all` finds an equal right row exactly when one is left, and takes it.
- refactor(typed, value): a typed seek takes both ends of its window from `index_key::{lower_cut, upper_cut}`, linked to Lean `Comparison.lowerCut` and `upperCut`, and the Verus spec `comparison::admits` answers by `answers`, linked to `RangeComparison.answers`. The ranges are unchanged. Nothing was compiled, proved or run.
  Owes `cargo test --locked -p rtdb-value index_key` (new: `a_comparison_cuts_before_or_after_the_entries_of_its_bound`), `cargo test --locked -p rtdb-typed seek`, new Verus area `range_cut` with its 2 controls, new link area `range_cut` with its 4 controls, Verus `ordered_selection` again, link `ordered_selection` with 2 new controls, `lake build RTDB.Query.Relational RTDB.Query.IndexBounds`, the inventory check, and regenerated census tables.
  By reading only: that `next_range` keeps the last lower and the first upper cut, that `successor` cuts after every entry of a value, and that no lower cut means a start past the nulls.
- fix(session): a handle inserted while a registry closes keeps its count. `Registry::close` emptied the entries and set the count of live ones to zero in two steps. Nothing was compiled or run.
  Owes `cargo test -p rtdb-session --lib node_runtime::registry` (new: `a_handle_inserted_while_the_registry_closes_keeps_its_count`, which races two threads and so can miss the fault it looks for).
- fix(flight-sql): no call begins after the Flight SQL service reported that it stopped. Logkeeper's `DrainGate` admits and counts a call in one step, and the driver closes the handles again once the calls have drained. Nothing was compiled or run.
  Owes `cargo test -p rtdb-flight-sql --lib` (new: `a_closed_service_lets_no_call_in_and_waits_for_those_inside`, `an_open_service_without_calls_has_not_drained`), `cargo clippy -p rtdb-flight-sql --all-targets`, and the Flight tests of `rtdb-host`, which read `ServerStatus`.
  Not covered: no test holds a login open across a shutdown of the whole service, and none opens a session between the two closes.
- verify(tx): new Verus and link area `claim_cut` (`tx/src/transact/cut_step.rs`): `transact/state.rs` `exact` picks the source of a basis's time through `cut_source`, and `exact` and `claim_cut` refuse a missing one through `recorded_time`. Lean `Multi.ClaimCut` is rewritten for one log to match, `Writer.SessionClaim.placed_validation_iff` follows it, and `Multi.GroupCommit`, which modelled the deleted `take_group` and `StreamIndexes`, is retired. Owes the Lean build of `RTDB.Multi.ClaimCut`, `RTDB.Writer.SessionClaim` and `RTDB`, Verus `claim_cut` with its 3 controls, the link area with its 2 controls, the shell `funded-clock-range` with its rewritten rules and mutants, the build of `rtdb-tx` with `a_claim_basis_past_the_applied_version_or_undone_is_refused`, and regenerated census tables.
- verify(writer, typed): new link areas `evidence_room` (Lean `Writer.LogHeadroom.{room, takes, past}` over `cut_evidence/packs.rs`) and `adapter_window` (Lean `Writer.AdapterWindow.{Window.lower, Window.upper, judge, outside}` over `judge/judge_step.rs`). The `packs.rs` contracts are restated through the linked specs: `past` takes the reserve and returns an unclipped sum. No executable code changed. Owes Verus `retained_watch_ack` and `adapter_submit_judge` with their controls and both link areas with their 7 controls.
- refactor(effects): `actor::drive_exclusive` is the second shared actor loop, for an actor that does one act at a time. The state (`exclusive::ExclusiveCore`) names its act, the sources it listens to and their order. A source from outside can end an act early, and the act is dropped before its news is told. Nothing was compiled, proved, model-checked or tested.
  Owes `cargo test -p rtdb-effects --lib actor` (new: four tests in `actor/exclusive_tests.rs` and two of `tla::exclusive_transitions`), and Verus over `actor/exclusive.rs`, first with the area `due_tenure`.
- refactor(cell-due): a tenure of a due shard (`run_bucket`) runs as the actor core `Tenure` on the exclusive driver. The order of the sources, the acts and what interrupts each are unchanged. Nothing was compiled, proved, model-checked or tested.
  Changed by a little: a page that is owed at once is ready at its first poll and no more a timer that is due now, and a tenure under pressure joins an ended child before it sees that nothing is due any more.
  Owes `cargo test -p rtdb-cell-due --lib due_runner` (new: seven tests in `tenure/tests.rs`), Verus `due_tenure` with its 3 controls, whose expected diagnostics were written by reading, `verification/tla/check.py Tenure` with its 2 controls, the shell gate `due-report` with the rebound mutants of `shell_tests/control_plane.py` (rules and mutants matched as text only), `check_inventory.py` and `verification/rtdb/census.tsv`.
- refactor(value, fold-persisted, typed, text-epochs, catalog, history, log, cell): a count that one task holds is a Logkeeper `Budget`, `Fuel` or `BoundedVec` in place of a number beside its limit. Nothing was compiled, proved or tested.
  No limit moved. One refusal is new: `PartitionBudget::spend` refuses a charge above what remains, which it clamped to zero before. `select` admits at most what remains, so no known read reaches it.
  Owes the build and Clippy of `rtdb-value`, `rtdb-fold-persisted`, `rtdb-typed`, `rtdb-text-epochs`, `rtdb-query`, `rtdb-catalog`, `rtdb-maintenance`, `rtdb-history`, `rtdb-log` and `rtdb-cell`.
  Owes the tests `a_row_window_refuses_work_above_the_limit_plus_one_block` (`rtdb-fold-persisted`), `row_window_max_history_edits_matches_admit_history_boundary` (`rtdb-typed`, with the spatial tests), `a_run_over_the_record_budget_leaves_it_for_the_next_run` (`rtdb-catalog`), `a_retry_pauses_with_capped_doubling_and_then_is_spent` (`rtdb-log`), `each_decision_is_observed_with_its_database` (`rtdb-cell`), the frame header tests of `rtdb-history` and the epoch tests of `rtdb-text-epochs`.
  Owes the shells `primary-row-page`, `shard-text-epochs`, `text-statistics-epoch` and `sql-pinned-capture` with their mutants, `rust/release/test_upstream_evidence.py` for the two new reliances, and `verification/rtdb/census.tsv`. Logkeeper's own area `budget` has not run over `law/src/spending.rs` and `law/src/bounded.rs`.
- verify(query): the two levels of `MemoryBudget` are two `Logkeeper.Budget.slots`, and a prepaid region cannot overspend its payer. No Lean ran.
  Owes `RTDB.Query.MemoryAdmission` and its importers, the case `lean-memory-admission-baseline` (now 16 axiom reports) and its two mutants. The law covers the decision and not the compare-and-swap loop of `MemoryBudget::acquire`.
- verify(multi): `Multi/{Completeness,FreshRead,IdleCover,MarkerBasis,ReaderEpoch,TrimAdmission,WriteKinds}.lean` are deleted: they modelled the shard runtime, which no Rust has. Owes `lake build RTDB` and `check_inventory.py`.
- refactor(pool-feed): `FeedSubscription::run` runs as the actor core `Following` on the exclusive driver. What it reads, delivers, waits for and ends with is unchanged. `run` now asks its callback and the future of it to be `Send`, as both callers already are. Nothing was compiled, proved, model-checked or tested.
  Owes `cargo test -p rtdb-pool-feed` (new: three tests in `following/tests.rs`), the build of `rtdb-adapter-server` and the test `owner_feed` of `rtdb-host`, Verus `feed_following` with its 2 controls, `verification/tla/check.py Following` with its 2 controls, and the shell gate `pool-feed` with two rebound mutants (matched as text only).
- refactor(host): `HostDriver::run` runs as the actor core `Supervising` on the exclusive driver. The order of its sources, the bounded drain and the exit it reports are unchanged. It now wakes by itself when the process entered its pool, and no more only because the entry component ended. Nothing was compiled, proved, model-checked or tested.
  Owes `cargo test -p rtdb-host --lib driver` (new: three tests in `supervision/tests.rs`), the build of `rtdb-ffi`, Verus `host_supervision` with its 2 controls, `verification/tla/check.py Supervision` with its 2 controls, and the shell gate `logkeeper-head-domains` (matched as text only).
- verify(tx, format): new Verus and link area `anchored_request` (Lean `Writer.AnchoredReceipts.{canonical, splitAnchor}` over `tx/src/family/request/placed.rs`), and new link area `data_format` (Lean `Recovery.CanonicalPages.formatOf` over `format/src/magic.rs`, whose spec now spells its bytes in decimal). `bind_place` and `split_anchor` call the carved step. Owes a build and the tests of `rtdb-tx`, Verus `anchored_request` and `data_format` with controls, both link areas with 5 controls, and shell `anchored-receipts` with its mutants.
- refactor(history, value): the fork catalog, filter opening, pin, release and materialization are read and written by contracted codecs (`history/src/lineage/fork_wire.rs`) over the new fields of `rtdb_value::proto_field`, and no longer by prost. The stored bytes stay the same, by reading. The decoder is stricter: it refuses unknown, repeated and reordered fields and padded numbers, which prost accepted. `contracts/records/fork_lineage.json` states which fields are required and how wide they are, and the `.proto` files their types and numbers. Bijection's `verification/wire/records.py --root <this checkout>` lays out the Rust and the Lean from the two. It was never run, and both files were written by hand to its layout. Nothing was compiled, tested or proved.
  Owes that comparison, the builds and tests of `rtdb-value` (new: `proto_field::tests`) and `rtdb-history` (new: `the_fork_records_are_the_protobuf_messages`, which compares the bytes with prost, and `a_fork_record_has_one_encoding`), Verus `fork_wire` (new) with its four controls, the Lean build of `RTDB.Recovery.{ProtoRecord,ForkLineage}` (new) with `audit_axioms.py`, `check_inventory.py`, the census and `check_verus_bindings.py`.
  Open: `Birth`, `Restored` and `SchemaAdmitted` still go through prost. They hold oneofs, nested messages and strings, for which the compiler has no layout. No link area states that a Rust `image` is the Lean one.
- verify(tx): new Verus and link area `keyed_row` (Lean `Writer.PlacedDelete.noteKeyed` over `tx/src/transact/keyed_row.rs`); `Reads::note_keyed` calls the carved step. Owes a build and the tests of `rtdb-tx`, both areas with their 5 controls, and shell `placed-row-keys` with its mutants.
- verify(writer): new Verus and link area `due_report` (Lean `Due.Report.step`, from which `applyReport_step` gives `applyReport`, over `writer/src/due/report_step.rs`); `DueSet::apply_report` calls the carved step. Three mutants of shell `due-report` named a rule it no longer had. Owes a build and the due tests of `rtdb-writer`, `rtdb-cell-records` and `rtdb-cell-due`, `lake build RTDB.Due.Report`, both areas with their 6 controls, and shell `due-report` with its mutants.
- refactor(host): `LogkeeperLogs::run_served` runs as the actor core `Settling`, and `MetricsExporter::run_steps` as `Stepping`, on the exclusive driver. Times, order and the 30 s limit of a close are unchanged. Where a close ends at the very moment of its limit, the limit now goes first and logs its warning. The test of a close during sampling now runs the driver from `Stepping::Finishing`. Nothing was compiled, proved, model-checked or tested.
  Owes `cargo test -p rtdb-host --lib` for `logkeeper_logs` and `metric_export` (new: six tests), Verus `served_settling` and `metric_stepping` with 2 controls each, `verification/tla/check.py Settling Stepping` with 1 control each, and the shell gates that read `logkeeper_logs.rs` and `metric_export/mod.rs`.
- verify(fold-persisted,fold-core): new link areas `witnessed_floor` (Lean `System.OpenedHead.raise` and `Core.DecidedOnce.Covers` over `history/witness.rs`; `combine` lost its guarded match arm, which the translator does not read) and `ledger_reach` (`System.ReceiptFinish.covers` over the new `reaches` of `erasure/mask_step.rs`, which `LedgerMark::covers` asks). Owes a build and the `ledger_mark` tests of `rtdb-fold-core`, Verus `decided_once`, `retry_identity`, `receipt_lifetime` and `compaction_step` (whose baseline already failed) with its new control, and both link areas with their 4 controls.
- fix(verification): the Verus area `codec` names the file of each required function again. a79c3ec982 turned the map into a list, which `verification/run.py` cannot join, so the area could not run.
  Nothing was run. Owes `run_area.py codec`.
- feat(verification): `verification/mutants.py` derives negative controls from the shipped functions that an area mounts, and `run_area.py AREA --mutants` reports which ones Verus refuses. `verification/MUTANTS.md` is the guide.
  Nothing was run here, not even the generator on this repository's sources. No area registers its mutants and no hand-written control was removed.
  Owes, in this order: `python3 verification/run.py --selftest-verus-coverage`, which now also runs `mutants_selftest.py`; `run_area.py division` without a flag, because starting the verifier moved into `launch_verus`; `run_area.py division --mutants`, whose probe must reach functions, since a probe that does not compile reads as unreached; then a survey of every area. Register an area from its report, and only then remove the controls that the report names.
  Owes `python3 rust/release/test_upstream_evidence.py`: a Logkeeper area that registers its mutants has a last case `mutants` (new: `test_the_generated_mutants_of_an_area_that_registers_them_are_its_last_case`).
  Open: `mutants.py` is a cache input of every area, so each cached result is stale once. A survey runs one verifier at a time in the build slot, and its cost was not measured.
- verify(value): new Verus and link area `row_placing` (Lean `Writer.PlacedKeys.rowIid` and `keyPlaced` over `value/src/id/placing.rs`); `RowIids::of`, `locality_value` and `Candidate::key_placed` ask it, so the class is read in one place. Owes a build and the placement tests of `rtdb-value`, `rtdb-fold-persisted` and `rtdb-tx`, both areas with their 4 controls, and shell `placed-row-keys` with its mutants.
- refactor(writer): `Writer::run` runs as the actor core `Turns` on the exclusive driver, and its locals are the fields of `WriterDesk`. The order of the sources, their gates and what each turn does are unchanged. An ended writer now drops its queues too before it answers. Each turn allocates one future for each armed source, and the cost of that on the commit path was not measured. Nothing was compiled, proved, model-checked or tested.
  Owes `cargo test -p rtdb-writer --lib pipeline::writer` (new: four tests in `turns/tests.rs`) with the future size budgets, the group commit benchmark against the commit before, the writer's simulation sweeps, Verus `writer_turns` with its 2 controls, `verification/tla/check.py Turns` with its control, and the shell gates `custody-destroy`, `group-commit` and `plaintext-egress` with their rebound rules and mutants (matched as text only).
- refactor(fold-persisted, log): the structural epoch history keeps its changes in `BoundedVec<_, STRUCTURAL_HISTORY>`, at the Logkeeper pin 31200199, which gives that type `back_mut` and equality. A stored history of more than 128 changes is refused by the capacity and no longer by a count of its own, so a history that is both too long and wrong in an earlier change now names the earlier fault. Nothing was compiled, tested, proved or generated, and both lock files were edited by hand.
  From 51bd1908 the pin takes about 40 commits. By reading: no log format, wire or store version and no crate dependency changes. `admit_covered_keys` takes `unheld` and `choose` of the log takes a `BTreeSet`; RTDB calls neither. No Lean declaration that RTDB names changed its statement.
  Five rules over the pinned source follow code that Logkeeper moved, with their meaning kept: `a named checkpoint had its root fetched before the head was asked` (`named_past`), `live extension refuses incomplete ordered seal coverage` (its refusals are the new rule `rows that no seal of the request covers are refused as forged`), `a position is answered from the live slot under its own writer key`, and the two of the segment key (`segment_form.rs`), with three new mutants.
  Owes a build and tests of the workspace over the new pin, `rtdb-fold-persisted` first (new: `a_stored_history_holds_at_most_its_capacity`), `cargo metadata --locked` for both locks, `dev/check-logkeeper-pin.py`, the shell gate and its self test with `--logkeeper-root` at the pin, the Lean estate with `Read.EpochView` first (new: `evicted_reads`, `evicted_below_base_differs`), the dependency areas `segment_collection` and `packet_cover`, the reliance check of `logkeeper-bounded-vec`, and `census.tsv`.
- verify(log): new Verus and link area `carried_marks` (Lean `Writer.FoldedCount.covers` over `log/src/signed_time/carried_marks.rs`); `Unfolded::carried_at` is now a list of distinct positions, since the contract cannot speak of a `BTreeSet` range. Owes a build and the `signed_time` tests of `rtdb-log`, and both areas with their 4 controls.
- verify(tx): `Multi/RootChain.lean` lost its model of the deleted `append_rooted`; new link area `root_chain` (`linkN` over `counted` of Verus `fold`, with the lemma `linked_is_counted`). Owes `lake build RTDB.Multi.RootChain RTDB.Recovery.FrameIndex`, Verus `fold`, and the link area with its 2 controls.
- verify(writer): `SuspensionKind.grantedKind` let a grant without erase rights submit an erase beside a write; Rust refuses it, and Lean now does (`grantedKind : Option Kind`, `usesErasure`). `covered` of `grant/scope_step.rs` is linked to it in area `scope_verdict`. Owes a build and `transact_kind_tests` of `rtdb-writer`, `lake build RTDB.Writer.SuspensionKind`, Verus and link `scope_verdict` with one new control each, and shell `suspension` with its mutants.
- verify(tx,writer): new shell `appended-nothing` binds `Transaction.AppendedNothing` to `AppendMark`, `decide_append`, `unpublished` and `submit_bound`. Each rule matches the source and refuses its mutant in a text check. Owes a run of the shell gate and of its new test. `link/inventory.md` now lists the Lean models that no link area can bind.
- verify(value,tx): `addressed` of `value/src/id/placing.rs` chooses where a delete or an erase of a placed row goes (Lean `PlacedDelete.keyPlacedDelete`, link `row_placing.link_addressing`); `Candidate::{key_placed_delete, key_placed_erase}` share it. An erase at an iid that the decision had already keyed now notes the same row again, which changes nothing. Owes what the `row_placing` entry owes, with one more control in each area.
- verify(cell-records): `standing/parked_step.rs` (`erase_step`, `resume_step`) decides an erase and a resume over a suspended head for `Standing::step`; Verus and link area `parked_step`. Lean `Cell.Standing.liveStep` did not match Rust and now does: a recorded non-erase stops the verified prefix, an erase must move the head forward and retires its epoch, and a resume accepts a later head version and needs a verified cut. Owes a build and the standing tests of `rtdb-cell-records`, `lake build` of `Cell.Standing`, `Cell.StandingActs` and `Writer.Suspension`, both areas with their controls, and shells `standing` and `suspension` with their mutants.
- verify(writer,cell): a suspended writer reads its records again. Nothing else covered it: `DueRunner` defers maintenance while suspended, `drop_limit` held every segment that the writer rolled past, and `drop_rolled_for_park` then refused the park with `rtdb/park-tail-retained`, so such a seat never parked. Now `drop_prepared_segments` calls `release_read_segments` first, and `park_cold` seals the first record that is not erasure as `non_erase_at`; `ReadTo`, `SegmentReading`, `UnreadSegment` and the two writer ports are deleted. A rolled segment that holds such a record is kept, so that park still refuses and only an operator can release it. Owes a build, the three new tests in `writer/src/pipeline/tests/seated.rs`, the suspension tests of `rtdb-writer`, `logical_census` of `rtdb-cell`, `lake build` of `Writer.Suspension`, and shells `suspension`, `terminal-successor`, `seal-evidence` and `checkpoint-made` with their mutants.
- verify(tx): `ended` of `time_window/fit.rs` states when a window is over, for `TimeWindow::fit` (Verus `system_time`, its control `window_endpoint_contract` now mutates `ended`) and Lean `Writer.Window.Window.expired` (`window_opening.link_ended`). Owes both areas with their controls.
- verify(tx): `candidate/counted_row.rs` `recount` counts a written row of a range for `Rows::count` (Lean `Writer.PlacedMove.tally`; Verus and link area `counted_row`). At `u64::MAX` an entering row now leaves the count where the old sum overflowed. Owes a build and the count tests of `rtdb-tx`, both areas with their controls, and shell `placed-row-keys` with its mutant.
- verify(value): link area `canonical_number` binds Lean `Recovery.CanonicalPages.varintBytes` to `varint::bytes`. Only a marker was added to Rust. Owes the link run with its control; the proof was written without seeing the generated term.
- verify(cell): `residency/entry_step.rs` `judge_entry` answers a use of a held seat for `Tenancies::enter` (Lean `Writer.SuspensionKind.enter`; Verus and link area `entry_step`). The answers do not change; the seat's occupancy is now read before the suspended answer too. Owes a build and the residency tests of `rtdb-cell`, both areas with their controls, and shell `suspension` with its mutants.
- coverage(link): on `4bcda3232f`, 442 of the 636 Lean modules under `RTDB/` that hold a definition have no link area. Of these 442, 71 are named by Verus or Rust text, 5 only by a shell, 68 name a Rust file in their own text, 145 appear only in `TRACE.md`, 11 are listed in `link/inventory.md` as models that no link area can bind, and 142 are named nowhere else. The counts come from a text search, so a named module can still be unbound. The 68 are the next ones to link or retire.
- verify(reclaim-ledger): `collection/retirement.rs` `edit_phase` and `next` are rewritten without a guarded arm so that link area `segment_drop_journal` can bind them to Lean `Reclaim.SegmentDropJournal.step` and `transition`. No executable code changed. Owes Verus `reclaim_kernel` and `segment_collection` with their controls (two find the new text), and the link area with its controls.
- verify(format,history): link area `dated_file` now also binds `dated_file.rs` `holds` and `last_end` to Lean `Read.DatedFile.MayHold` and `Cell.lastEnd`, which are new names for terms the theorems already used. New link area `commit_evidence` binds the new spec `attested` to `Log.CommitEvidence.attests`, and `attests` now ensures it. No executable code changed. Owes both link areas with their controls, dependency area `packet_cover` with its controls, and a Lean build of `Read.DatedFile`, `Read.FileReach` and `Read.PageBuilder`.
- verify(cell): `lifecycle/seats/grant_step.rs` `judge_grant` decides the grant of a seat for `seat_grant` (Lean `System.Multi.ServingAuthority.grant`; Verus and link area `grant_step`). The answers and refusals do not change. Owes a build and the `seats` tests of `rtdb-cell`, both areas with their controls, and shell `suspension`.
- refactor(reclaim,lineage,cow-tree,row-deadlines): twelve deciding crates (`auth`, `cow-tree`, `delivery`, `domain`, `erase-ledger`, `fold-core`, `layout`, `lineage`, `log-release`, `reclaim`, `reclaim-ledger`, `row-deadlines`) deny Clippy's unwrap, expect, index and panic lints outside tests. Modules that Verus verifies are allowed to index; those allowances rest on the Verus areas passing, and their `requires` still bind callers that Verus does not see. An impossible disposal answer now awaits coverage, and an impossible round of the outside walk proves no scope. Owes `cargo clippy` and the tests of these crates and of `rtdb-outbound`, shells `anchored-receipts`, `page-successors`, `reclaim-kernel-step`, `restorable-floor`, `keyed-changes` and `ordered-packs`, and their mutants in `shell_tests/{history,reclamation}.py`. The rules were compared with the source as text only.
- refactor(blob,read-tiers,unit-store): the node's decoded cache is keyed by `ScopedKey<PoolId, ObjectKey>`, and only `BufferPool` reads and fills it, under its own id. Every reader already refused another pool's entry by `DecodedLease::admits`, so no answer changes; two pools that decode one unit now keep an entry each where the later one replaced the other's. Nothing was compiled or tested. Owes a build of `rtdb-read-tiers`, `rtdb-unit-store` and `rtdb-fold-persisted`, `cargo test --locked -p rtdb-blob --doc scoped`, `cargo test --locked -p rtdb-read-tiers` with its doc tests (new: `a_unit_cached_by_one_pool_is_absent_from_every_other_and_an_erase_purges_it_from_all`), `cargo test --locked -p rtdb-unit-store --lib cache` (new: `a_decoded_page_serves_the_pool_that_cached_it_and_its_views_and_no_other_pool_of_the_budget`), the page reader tests of `rtdb-fold-persisted`, and the census for the new `blob/src/scoped.rs`.
- verify(read): `RTDB.Read.WholeAnswer` proves `pages_join`, the law of Logkeeper's `PageCursor` for a cursor that is a stop, and derives the prefix and the limited answer from it without the premise that the last stop divides the answer. New `a_window_needs_no_later_page` and `a_finished_cursor_answers_every_window` over the new `RTDB.Query.LimitOpen.window`. No production code changed. Nothing was elaborated or run.
  Owes the Lean build of `RTDB.Query.LimitOpen`, `RTDB.Read.WholeAnswer`, `RTDB.Read.FeedPage` and `RTDB.Read.WholeAggregate`, the cases of `lean-LimitOpen`, and the census.
  Owes, with the next Logkeeper pin at or past `93625f2fee689592551cbdb5e13f681efeeb0bb9`, the import of `Logkeeper.PageCursor` in `RTDB.Read.WholeAnswer` in place of the induction in `pages_join`. The link runner wants one Logkeeper revision in Cargo and Lake, so Lean cannot move alone.
- build: the release profile, and with it `perf`, traps on integer overflow, as `dst` and `dst-farm` already did; so does the release profile of `bench`. By reading, every hash and mixer of the workspace wraps with `wrapping_*`, and the seal pack, the sealed frame and the replay base bound a decoded position before they subtract from it. Nothing was compiled or measured. Owes `cargo build --release --locked -p rtdb-cli`, the acceptance suite on that binary, and a comparison of the scan and aggregate benchmarks with the build before it. If a kernel pays too much, exempt its crate alone with `[profile.release.package.<crate>]` and say why there.
- refactor(value,unit-store): the writer epoch has one type, `rtdb_value::coord::WriterEpoch`, and an upload claim names its epoch and the version of its content by their types, so neither can stand for the other or for the lease end beside them. The names of the claims keep their bytes. Nothing was compiled. Owes a build of every crate that uploads (`cargo build --locked -p rtdb-writer -p rtdb-cell -p rtdb-erasure -p rtdb-maintenance`), `cargo test --locked -p rtdb-unit-store`, `cargo test --locked -p rtdb-reclaim-ledger`, `cargo test --locked -p rtdb-erasure collection`, the erasure suite of `rtdb-writer`, and the shells `lost-roots` and `staging-disposal`. Regenerate `tools/crate-graph/persisted-names.json`, which still lists `TagOrigin`; it was never persisted.
- refactor(unit-store,reclaim-ledger,erase-ledger,erasure): a disposal lists only `ScopedObjectPath` directories, which `unit-store/src/scoped_path.rs` makes only where the last component names the database, and it refuses a listed key outside its directory. `db/<database>/roots` is now spelled by `Passthrough::roots` alone outside tests. Verus area `page_reach` gains `owned::one_owner` with the control `foreign_directory`. Nothing was compiled, proved or run. Owes a build of `rtdb-unit-store`, `rtdb-reclaim-ledger`, `rtdb-erase-ledger`, `rtdb-erasure`, `rtdb-fold-persisted` and the tests of `rtdb-writer`, `rtdb-cell`, `rtdb-database` and `rtdb-adapter-server`; `cargo test --locked -p rtdb-unit-store scoped_path` with its doc test; `cargo test --locked -p rtdb-erasure disposal`; `cargo test --locked -p rtdb-reclaim-ledger --test adapter_evidence`; Verus `page_reach` with all controls; the edited shell rules `floor-evidence` and `seal-evidence` with `shell_tests/control_plane.py`; and the census.
- refactor(value): `Version` and `Lsn` step by `next` and `previous`, verified in `coord/line.rs`, which answer none past either end. Five crates that stepped the bare number use them; a typed batch bound to version 0 is now refused where it stopped the process. Nothing was compiled or proved. Owes Verus `system_time` with its four new controls and every other area that mounts `coord/line.rs`, the census, `cargo test --locked -p rtdb-value coord`, and the tests of `rtdb-typed`, `rtdb-tx`, `rtdb-row-deadlines`, `rtdb-text-epochs` and `rtdb-fold-persisted`. The steps over Logkeeper's own `Lsn` wait for a pin that has its `next` and `previous`.
- cleanup(fold-persisted,tx): by the owner's decision, reads across the shards of one database are deleted: `ReadSet::{read_across, across, adopt, cut_time}`, `ReadKey::CutTime`, `SectionCoverage::and`, the second arm of `claim_cut`, shell `claim-across` and their tests. The owner also confirmed that the seven shard Lean models retired in `17fbe50042` stay deleted. Owes the builds of `rtdb-fold-persisted`, `rtdb-tx` and `rtdb-writer` with their read-set, claim and speculation tests, shell `funded-clock-range` with its mutant, and regenerated census tables.
- refactor(seal,session,tx,erasure): `rtdb-seal` denies Clippy's unwrap, expect, index and panic lints outside tests, and a frame header is read field by field with the refusals it had. The locks of the session registry, of a decision's answer reads and of the collection's catalog cache go on after a panic, because each change under them is whole. A session release without its acquisition is ignored where it stopped the process under the registry lock. Nothing was compiled or run. Owes `cargo clippy` and `cargo test --locked -p rtdb-seal`, `cargo test --locked -p rtdb-session registry`, the answer replay tests of `rtdb-tx`, `cargo test --locked -p rtdb-erasure collection`, Verus `key_state`, and the shells `keyring-lease` and `plaintext-egress`. Not covered: `resolve`, `catalog`, `cell-due`, `keys`, `maintenance`, `plan`, `tx`, `value`, `writer`, `session`, `erasure` and `budget` still hold live panic sites, and the poisoned locks of `adapter-server`, `cell`, `database`, `flight-sql`, `grpc`, `host`, `native-api`, `trust`, `typed`, `typed-memory` and `writer` still stop their callers.
- feat(verification): `verification/ghost_cfg.py` refuses executable code that differs between rustc and Verus, and `verification/GHOST-CFG.md` is the guide. A scratch scanner with the same rules found no divergence in shipped control flow; the 12 differences it found are rows of `ghost_cfg.tsv`. The checker and its self-test have never run. Owes `python3 -B verification/ghost_cfg_selftest.py`, then `python3 -B verification/ghost_cfg.py`, which must report the 12 rows as not pinned and nothing else. Judge any other line, run it with `--pin`, commit the digests and add both commands to `dev/lint-vocabulary.sh`. Open: `advance`, `erase_masks` and `retains_cell` of `compact/decision_step.rs` are verified and used by laws and tests, but the merge does not call them.
- - docs(reclaim): the Lean modules `Reclaim.{CertifiedRanges, PlacedCertification, PlacedCollection, PlacedRegister}` say in their headers that they model deleted code, and name what decides now. The authenticated reclaim ledger went with `111ca4971e` and `d2aee7a227`, the placed reclaim register with `300d2f8016`. No theorem outside these files uses them, so they prove nothing about RTDB today and can be retired; the owner has not decided that. Read and left without a link: `Reclaim.SharedReach` (its base is linked in `reclaim_kernel_step`; the walks are Verus `reach_step`), `Reclaim.PhysicalRemoval` and `System.OperationEvents` (whole executions; the second reads Logkeeper files only), `Core.EmbeddedSnapshot` (a codec of a whole snapshot), `Read.Maintenance` (sums over signed maps), `Log.PacketCover` and `System.DroppedRecord` (`cover.rs` and `accounted` in `seal_archive/kept.rs` are verified in the dependency areas `packet_cover` and `segment_collection`, over Logkeeper types that the link translator cannot read). Owes a Lean build of the four edited modules.
- feat(monitoring): `RtdbWriterEquivocated`, `RtdbIncidentUnregistered` and `RtdbKeepersLostInSeveralZones` are new in `monitoring/rtdb-alerts.yml`, and `monitoring/logkeeper-alerts.yml` is Logkeeper's file at `62e76ea78`. The first two series had no rule, and a quorum lost with its hosts sent nothing that a rule could count. By reading only. Owes `promtool check rules monitoring/rtdb-alerts.yml monitoring/logkeeper-alerts.yml`, and one load of both files in Prometheus with a keeper host taken away in two zones.
- verify(cell): `residency/admission_step.rs` holds the node admission rule `decide`, the rule of room that eviction shares with it, and `refused_wake` for `Residency::admit_wake` (Verus area `admission_step`, 4 controls). `Budgets::max_activations` counts zero as one inside the rule. The answers do not change. Nothing was compiled or proved. Owes a build and `cargo test --locked -p rtdb-cell admission`, the `residency` tests of `rtdb-cell`, the area with its controls, the census and the rendered index tables.
- fix(writer): `due/first_step.rs` `fires_no_later` decides which of two entries of one duty `DueSet::join` keeps (Lean `Due.Report.minOpt`; Verus and link area `due_report`, a lawful `algebra::join`). An entry with no instant is due now, as `due_commit` reads it; before, it took the instant of the other entry. The Lean definition had the same mistake and is changed with it. The other entries join as before. Owes a build, `cargo test --locked -p rtdb-writer due`, the area with its controls, the link area with its controls, a Lean build of `RTDB.Due.Report`, the edited rule of shell `due-report` with `shell_tests/control_plane.py`, the census and the index tables.
- refactor(typed): a typed seek takes the window of a column's comparisons from `seek/window.rs`, whose `of` holds exactly the present keys that satisfy them and whose `under` never leaves the equality prefix. No range changes by reading. Nothing was compiled, proved or run. Owes Verus `seek_window` with its four controls, and `ordered_selection`, `change_reach` and `primary_walk`, which mount files whose `placed` or `narrow` became public; `cargo test --locked -p rtdb-typed seek`; the link inventory check; the census; and the rendered index tables.
- verify(cell): `peer/ask_step.rs` `may_ask` judges which process of a cell may send which request, over the kinds of both pools and what the request asks for (Verus area `ask_step`, 5 laws, 4 controls). `peer.rs` only names the kind of each request, and four shell rules now read that naming. The answers do not change. Nothing was compiled or proved. Owes a build and `cargo test --locked -p rtdb-cell peer`, the area with its controls, the shells `remote-port`, `route-journal`, `membership` and `tenure-fences` with their mutants, the census and the rendered index tables.
- `byte_fields`: one reader for fixed-width and length-prefixed fields (`rust/crates/format/src/field.rs`) replaces the separate cursor code in the series, bloom, run index, page directory, segment bitmap, trie filter, zone map lattice and delete unit decoders. A cut retraction delta that lacks only its version now leaves the cursor after its block id; every caller drops the cursor on a refusal. Not run: the Verus area `byte_fields` and its three controls, `cargo test -p rtdb-format`, clippy, the shell gate, `check_inventory.py` and the census. The index tables are owed.
- refactor(keys): the recovery witness takes the retirement of a lost writer, the order of family revisions and publication barriers, and the move of a restore exposure from verified steps in `recovery/witness/record_step.rs`, and its floors and family tip from `algebra::join::reaches`. Link area `witness_record` is new and binds `Erase.FamilyHead` `advance` and `registerExposure`. Owes Verus and Link `witness_record`, a Lean build of `RTDB.Erase.FamilyHead`, the shell `recovery-certificate`, `cargo test --locked -p rtdb-keys recovery::witness`, and the rendered index tables of `link/inventory.md` and `TRACE.md`.
- refactor(fold-persisted): a value along one version line has one verified type, `history/value_line.rs` `ValueLine`, which the custody dependency register and the generations of a named global now hold. New Verus area `value_line` (5 controls), and in area `fold` a line is a `FoldableLog` (`line_log.rs`): trimmed to the floor and replayed, it answers as the whole line. Five text rules of `edep-upper-bound` and `owner-edep` and their mutants are gone; `SHELL-LAWS.md` says what replaces them. Stored bytes are unchanged. Nothing was compiled, proved or tested. Owes `cargo test --locked -p rtdb-fold-persisted --lib` for `value_line` (new: four tests), `custody_edep`, `global_generations`, `fork_child` and `restore`, Verus `value_line` with its controls and `fold`, the shells `edep-upper-bound`, `owner-edep` and `named-global-stream` with `shell_tests/{system,history}.py`, the census and the index tables.
- refactor(reclaim-ledger,erasure): `CollectionRecords::release_claims` names the database whose claims it removes, and refuses the whole call, before any deletion, where one claim lies outside `ScopedObjectPath` `collection/claims/<database>`. `Claim::key` is private: outside tests only `claims_listing` makes a claim, so its key states its other fields. Every caller already passed claims that it had read of its own database, by reading, so no deletion changes. Nothing was compiled. Owes `cargo test --locked -p rtdb-reclaim-ledger claims_support_multiple_claimants` (now with a claim of a sibling on the same object), the `collection` and `images` tests of `rtdb-erasure`, `erasure_suite` of `rtdb-writer`, and the shells `shared-reach`, `keyring-lease` and `reclaim-wiring`, whose patterns name the new argument and were matched as text only.
- verify(writer): `pipeline/flush/commit_step.rs` `table_step` decides what `commit_tables` does with a prepared table group (Verus and link area `table_commit`, Lean `System.Multi.FrozenGroup.commit`). The answers do not change. `System.Compose.{GroupCut, ReplacedWriter}` and `System.Multi.{DurableOutcome, SettlementFiles, SuccessorFlush}` state whole executions or codecs, so they get rows under the models without a link area, and their stale paths and line numbers are replaced by function names. Nothing was compiled or proved. Owes a build, `cargo test --locked -p rtdb-writer flush`, the area with its controls, the link area with its control, a Lean build of the five edited modules, shell `shard-flush-erasure` with its mutants, the census and the rendered index tables.
- verify(cell): `lifecycle/wake_step.rs` judges what a wake does with the head it read, what it does after a refused seal, whether it keeps a held writer and what the writer tick does (Verus area `wake_step`, 4 laws, 4 controls). `decide.rs` reads the facts and carries the writer, the pool and the wait. The answers do not change. Nothing was compiled or proved. Owes a build and `cargo test --locked -p rtdb-cell decide`, the area with its controls, the census and the rendered index tables.
- `trie_leaf_merge`: `compare_row_keys` is bound to Lean `OrderedRead.leafOrder` by `link_leaf_le`, through the new spec `leaf_le` and `laws::iid_number`. `Read/AlignedFrame.lean` names its Rust file where it is. `link/inventory.md` lists `AlignedFrame`, `ValueColumns` and `MemoryTrie` as models without a link area, with what holds production to each; `ValueColumns.offset` equals the recursive Verus `union_places::rank`, so a later link can bind it. Not run: Verus `trie_leaf_merge` and `trie_insert`, link `--area trie_leaf_merge` with its two controls, and the Lean build of `OrderedRead` and `AlignedFrame`. The index tables are owed.
- refactor(fold-persisted), verify(head_compaction): the rules of the history floor are in `history/retention/floor.rs`: `RaisedFloor::above`, `pin_stays`, `hold_stays` and `floor_passes`. New Verus area `history_floor` (5 controls) and link area `head_compaction` (1 control), which binds `HeadImage.passes`, the decision of `withCatalog`; its floors are now integers. One text rule of `fold-meta` and its mutants are gone (`SHELL-LAWS.md`). `Read.FrozenHistory` names the right path. Four modules name this crate and stay without a link. `System.Compose.CrashRecovery` and `System.Multi.ReplayedRows` are theorems about whole executions, and the one decision the first uses, `RootRegister::supplies`, belongs to `rtdb-reclaim-ledger` and has a Verus contract over a register, not over the module's `Supplied`. `Repr.Catalog.Pages` models the bincode bytes of a leaf page, which a library writes and reads. The floors of `Read.FrozenHistory` model `retained_floor` in `typed-memory`, a fold over an iterator that the translator cannot read. Nothing was compiled, proved or tested. Owes `cargo test --locked -p rtdb-fold-persisted --lib retention` (new: two tests) and `restore`, Verus `history_floor` with its controls, the Lean build with link area `head_compaction` and its control, the shells `deadline-copies`, `fold-meta` and `floor-reads` with `shell_tests/{history,control_plane}.py`, the census and the index tables.
- verify(writer): `pipeline/writer/cut_attempt.rs` decides how often a checkpoint is prepared again and when it closes intake (Verus area `cut_attempt`): the last retention search runs alone, and a segment scan is never refused. The answers do not change. Shell `group-commit` pins the calls instead of the arithmetic. Nothing was compiled or proved. Owes a build, `cargo test --locked -p rtdb-writer cut`, the area with its controls, shell `group-commit` with its mutants, the census and the rendered index tables.
