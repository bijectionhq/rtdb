# Proof tasks

Design sources for holistic-RTDB proof tasks live outside this repository at `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/` (each pass's `RECONCILED.md` and cross-pass amendments) and `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/implementation/DEVIATIONS.md`.
Target proof format (Pass P): Lean models under `RTDB.<Subsystem>`, hand-written `Laws` and guard-ablated negative-control theorems, Verus contracts inline on compiled product functions with ghost-only laws modules in the owning crate, and no TLA+/mCRL2/HyperLTL/Apalache/SMT.
Generating `Spec` from `spec/<subsystem>.allium` (Pass P1–P5) is optional future tooling that gates no task here; until it exists, `spec/README.md` maps each spec to its Lean modules, Verus areas and shell rules, and `verification/rtdb/TRACE.md` maps obligations and the twenty system guarantees to their proofs.
Codex agents implement the proofs; Claude lanes write source, specs and tests only (owner, 2026-12-04, PROOFS-v1).
A source lane that changes code a proof mounts appends a task here instead of editing Verus, Lean or TLA, and keeps only the mechanical `area.json` path re-points the pre-push binding check needs.
No prover runs until the final pass: a written task names its checker command in the commit's `Verify:` trailer and in `VERIFY-DEBT.md`.

**Read the shared lemmas first.** `python3 verification/rtdb/proof_index.py --lemmas [WORD ...]` lists the one proved copy of each fact about sequences, bytes, order and arithmetic that several proofs use.
When a second proof needs a local lemma, move it into a file of `LEMMAS` there and call it from both.
Shared proofs flow from Logkeeper to RTDB to Bijection (owner, 2026-12-23): when Logkeeper already proves a fact, import it from the pinned `Logkeeper` package and keep no copy here.

**Then search.** Bijection keeps one index of the Lean theorems and Verus contracts of all three repositories.
From a current Bijection worktree, run `python3 verification/inventory/lemmas.py find '|- _ <= max _ _' --repo rtdb` for a conclusion, or `lemmas.py same '(a b : Nat) : a + b = b + a'` for a whole statement.
Leave out `--repo` to search all three. The index covers `origin/main` as it was last built, and a hit does not show that the theorem checks.
After a Lean or Verus upgrade, `migrate.py log LOG --root PATH` repairs the sites that a log names, where `PATH` is this checkout.
`lemmas.py` built its index over the three repositories on 2026-12-23; `migrate.py` has not been run. [Usage and limits](https://github.com/bijectionhq/bijection/blob/main/verification/inventory/README.md)

**Formal results on 2026-12-21.** The following runs cover the named
models and mounted code. Earlier notes about pending execution describe
the state when the task was written.

- At `70aa78e239` with Logkeeper `a0a3195e`, Lean 4.35.0 completed all
  391 jobs. The `RTDB` import audit checked 52,343 declarations and
  `audit_axioms.py --check-steps` found soundness coverage for all 132
  executable definitions. The full Lean case registry passed 56 positive
  cases and rejected 170 mutations at the expected theorems. This includes
  the new generation-floor case and all eight of its controls.
- At `5d83b9e6a9`, the Link checker accepted all 33 production areas and
  their axiom audits. All 112 registered mutations failed at the declared
  correspondences. The generation-floor addition is a separate Lean result.
- Across `5d83b9e6a9` and `70aa78e239`, the same Verus inputs passed all
  39 baselines and all 274 distinct negative controls matched the expected
  diagnostics. The `pin_charge` and `trie_leaf_merge` runs each needed a
  retry after a launcher timeout. The 120-second limit was unchanged.
  Runs used Verus `0.2026.11.20.9da409b`, Rust 1.100.0 and Z3 4.16.0.
- The model inventory covered 1,052 rows. Verus bindings and all eight
  binding checker controls passed. Native tests, shell mutation suites,
  platform assumptions and qualification remain separate obligations.

**Ordered erasure and repeated fork attempts.**
[Erase.Ledger](verification/rtdb/RTDB/Erase/Ledger.lean) uses
[Provider.Fork](verification/rtdb/RTDB/Reclaim/Provider.lean) for the staging scan after the custody fences.
`retry_requires_payments` needs the stored floor's monotonicity, Writing before the cut read and continuous-key coverage.
`retry_service` counts joint service windows for the closed family only.
Bind these premises to hosted staging, conditional register operations and the deployed listing provider before claiming physical correspondence.
The unstaged lower-level projection has no such staging witness.

**Kernel 32 generation floors.**
[Erase.Ledger](verification/rtdb/RTDB/Erase/Ledger.lean) connects the
[unit encoding](rust/crates/value/src/unit_digest.rs) to the rule in
[GenerationFloors](rust/crates/typed/src/generation_floor.rs).
`generation_wire` and `generation_unique` characterize the domain, exact
widths and big-endian fields. `iterated_closes` proves that taking the maximum
for one protection over the selected operations commutes with joining its
prior floor. `selected_notice_exact` and `notice_unit` require a real unit
of this arm at the reported maximum. An older close in the predecessor
cannot supply that witness. `checked_family_admission` and `generation_refusal`
separate a missing publication, a missing protection in a supplied publication,
and an ordered floor refusal. The [cases](verification/cases/lean-GenerationFloor.json)
exercise the model and its controls.

Production correspondence still requires the selected branch and exact erase
inputs, the Rust codec and digest binding, section decoding, publication
freshness and the checked route into all three calls of
[`taints`](rust/crates/tx/src/transact/state.rs). The pointwise model assumes
the supplied arm metadata matched the recomputation. Physical destruction,
reader safety and settlement of notices remain separate obligations.

**Evidence boundary at Kernel 23 entry.**
Task status tracks work, including incomplete correspondence.
The [trace](verification/rtdb/TRACE.md), inventory, shell bindings and mutation cases locate source.
Only a result naming the revision, inputs and exercised scope can discharge a [verification debt](VERIFY-DEBT.md).

- Bijection `343be976f9e:verification/primitive-carving-ledger.md` records the focused Rust case `registry_frontier_requires_both_bounds_on_the_same_database_line` for `b23d2743bb` with the lock resolution in `804e5ecd12` and Logkeeper `f2323862`.
  Matching an already failing static baseline and subsequently removing two lock reports gives no green static gate.
- That ledger also records six isolated Lean targets at Bijection `c3b3619780d`, RTDB `b23d2743bb` and Logkeeper `f2323862`, including `RTDB.Writer.Schedule`.
  This gives no full manifest build, native writer correspondence or control sweep.
  `RTDB.Log.Logkeeper.Timeline.interval` composes adjacent rooted observations.
  Realizing those observations from authenticated records after a crash still needs the actual durable history and its physical premises.
- Revisit `70e6fc5725` separately through format, maintenance layout and query-scan partition pruning.
  `label_lattice_never_reinterprets_other_directory_slots` and `label_lattice_retains_control_and_mismatched_domains` distinguish incompatible masks from safe exclusion.
  For `3702026c61`, follow the retained cut through fold, transaction and writer callers, the fold-subfolds shell and `retained_definitions_are_visible_only_on_their_own_database_line`.
  A foreign basis and a future local basis have distinct refusal codes.
  Neither change was exercised by the earlier registry frontier result.

Ledger rules:

- Every `##` heading is one task whose first field is `- status:`.
- `status:` is `todo`, `claimed`, `written <sha>` (the proof landed and awaits its final-pass checker run), `blocked: <reason>` (an external dependency or owner decision that holds the task; name it) or `deferred: <reason>` (optional future work that gates no other task and no traceability; name the prerequisite that makes it `todo`).
- A task that is discharged, superseded or whose mechanism is deleted is removed from this file in the commit that retires it, and that commit message names the reason.
- Retired, GONE-WITH-MECHANISM, moved and split entries were pruned at `64eb11e4c3`; the full ledger with every retired statement is preserved at [RTDB revision 64eb11e4c3](https://github.com/bijectionhq/rtdb/blob/64eb11e4c3aa2df77bb0e6a6ed0f3e284bdbe9dd/PROOF-TASKS.md).

## Trust original receipt scope

- status: todo
- note: the model and negative controls were written in 731b28fe57; the product link remains.
- Model and negative controls are in `verification/rtdb/RTDB/Trust/ReceiptScope.lean` and `verification/cases/lean-AuthzReceiptScope.json`.
- The model assumes an authenticated complete Control observation keyed by the stable principal and full issued retry key.
- Link the model to the live Control CAS, deciding receipt owner, and current recovery admission after those ports are connected.
- Verify: `lake env lean RTDB/Trust/ReceiptScope.lean` from `verification/rtdb` and the registered `lean-authz-receipt-scope-*` controls.

## P1 Catalog per-file custody taint

- status: written 38fb692767
- files: `rust/crates/index/src/catalog/publish_step.rs` (`revocation_taints_input`, `revocation_witness_covers_input`; add their `spec fn`s and `verus_spec` ensures there), `verification/verus/catalog_publish/laws.rs`, `verification/verus/catalog_publish/area.json`; callers for context: `rust/crates/index/src/catalog/taint.rs` (`Revocation::taints`), `rust/crates/index/src/catalog/publish.rs` (`TableCat::decide_files`, `decide_derived`), `rust/crates/index/src/catalog/pages.rs` (`TableTries::of`, the `CatalogEvent::Revoke` step arm).
- obligation: `revocation_taints_input(admitted, revoked, may_hold) == may_hold && admitted < revoked`, so a revocation taints exactly the files admitted before it whose `CustodyIndex` may hold the group (`Any` included) and spares a file whose index excludes it; `revocation_witness_covers_input(base, revoked, lists) == revoked <= base && !lists`, so neither a plan before the revocation nor an output whose index lists the group clears the taint. Laws to add: a revocation spares a file whose index excludes its group; a file that may hold the group is tainted when admitted before the revocation; a plan before a revocation cannot clear its taint; an output listing the group never clears it.
- maps-to: `dev/doc/trie-cat.allium` `RevokeCustodyGroup`, `DecideRevokedInput`, `RevocationTaintsNoFileItCannotReach`, `CustodyIndexNeverASubset`; `dev/doc/db.allium` revocation paragraph
- mutation-controls: keep the old per-table-by-admission-position taint as the proved baseline (body `admitted < revoked`, must fail); drop an `Any` or listed file (`!may_hold && admitted < revoked`, must fail); clear on a listing output (`revoked <= base`, must fail).

## P2 CustodyIndexNeverASubset

- status: written f52f0e043c
- files: `rust/crates/format/src/custody_index.rs`, `MetadataBuilder` (format), the catalog join in `rust/crates/index/src/catalog/pages.rs` (`e7e5096913`)
- obligation: a file's `CustodyIndex` lists every custody group its rows name, or is `Any`; past 64 groups it is `Any`; a missing index reads as `Any`; a table's index is the join of its live files' indexes.
- maps-to: `dev/doc/trie-cat.allium` `CustodyIndexNeverASubset`, rule `RecordCustodyIndex`
- mutation-controls: cap without widening to `Any`; join that drops a file; missing index read as empty.

## P4 Erase routing and receipt publication

- The former custody-group revocation API, its due writer and disposal guard are retired.
  Principal revocation ingestion is a separate control path.
  No current erase-bearing request qualifies for a burst.
  The workload kind of a mixed write does not determine its route.
- Source only, unexecuted. See TRACE P4 and Erase.CustodyDestroy.erase_excludes_burst.
  Retain the abstract origin filter used by LostRoots separately from production disposal evidence.
  The Rust projection, durable replay through the original position, and keeper and storage guarantees remain premises.

## P5 TypedRange ordering

- status: written 6c550c63bb
- files: `rust/crates/types/src/id.rs` (`EntityId::handle_bytes`, `TypedRange`) (`95e4f65e05`)
- obligation: for all ids a, b: `handle_bytes(a) < handle_bytes(b)` iff `a < b` under `EntityId`'s derived `Ord`; `TypedRange::contains` equals membership in the half-open interval; `between` refuses endpoints of different variants.
- maps-to: the `TypedRange` doc comment
- mutation-controls: integer encoding without the sign flip; little-endian integers; a length prefix on strings.

## P6 Erase applies at most once per key, and re-issue is safe

The recovery sources `RecoveredImage.restored_slot` and `Restart.masked_replacement` cover restored occupancy after replay and another directory replacement.
`Restart.surviving_order` and `queue_order` separate authenticated order from unit membership.
The source correspondence to `MemoryReceipt`, `ErasureReader::owe_from_birth` and `WriterCore::unresolved_birth_erases` remains unverified.

- status: written 8baea3172f
- files: the adapter erase path in db (`erase-ledger/attempts`, frame records) (`15c90516d1`, `65a2b858f1`)
- obligation: under one retry key at most one erase commits; a retry with no receipt erases only when no attempt under the key committed, else refuses `key_expired`; re-issuing under a new key always ends with the rows erased.
- maps-to: `dev/doc/tx.allium` erase receipts
- mutation-controls: retry without the attempt record check; attempt record written after transact.

## P7 Area rebinds owed by the crate-graph waves

- status: written 2107f6f540
- claimed: codex-rtdb 2026-12-04T17:00:00+01:00
- proof: the FoldMeta models now cover the surviving sub-folds, and the parked terminal path still binds its position and time check and the pure successor decision before ordering with its recovered seal.
- Current lifecycle bindings: the registrations in `verification/rtdb/shells/` bind the terminal, seat-roll, custody, erasure and replay decisions to their current cell, writer, erasure and log owners.
  The live shell registrations and active Verus inputs are listed in `verification/rtdb/inventory.tsv`.
  Verus mounts its inputs through `verification/verus/*/area.json`.
- Current fold bindings: `Head::fold_frame`, `Head::fold_control` and `Head::witnessed` own step application and witnessed pin expiry.
  `Head::snapshots` carries the sub-folds in protobuf register sections.
  Show that each applied effect changes exactly the sub-folds it owns, a refusal leaves the whole value unchanged, and fork and restore preserve or reset each surviving sub-fold under their own cuts.
- Historical: the [crate-split plan and foreign-source fold and cursor obligations](https://github.com/bijectionhq/rtdb/blob/723fad63497994a47db0aa2a93de13ee2389a6d5/PROOF-TASKS.md#p7-area-rebinds-owed-by-the-crate-graph-waves) belong to the RTDB revision before foreign-source deletion.
- maps-to: `spec/history.allium`, `spec/control-plane.allium` and `spec/erasure.allium`.
- mutation-controls: preserve the registered controls that bind surviving source.
- Fix 11 system-time port (codex-resolve-prep): confirm the public `assign` contract remains visible through the `system_time` Verus mount.
  If Verus requires wider spec visibility for the public postcondition, widen the ghost helpers `spec_assign` and `addressable_time` while preserving the system-time laws and their existing mutations.
  The two ghost helpers now match the visibility of the public `assign` contract; deferred checks use the restored `system_time` registration from P31.
- Current system-time binding: `placed_untimed_row_writes_assign_time_from_keepers_and_the_predecessor` in `rust/crates/writer/src/pipeline/tests.rs` exercises consecutive ordinary appends under a conservative keeper observation.
  The first append must advance from its predecessor if needed, and the next append with the same observation must advance again.
  The funded-clock shell still binds both live exact range validators and their shared refusal check.
- Historical: the [Classic aborted-ingest replay control](https://github.com/bijectionhq/rtdb/blob/ed2f63475be91f50cba5a43950b2205914d5c1ab/PROOF-TASKS.md#p7-area-rebinds-owed-by-the-crate-graph-waves) belongs to the revision before its resolver was deleted.
- proof: The seat-roll shell binds definite equivocation to the fence mark, checks the suspension release cap on covered drops and passes the sampled admission through a teardown reseal.
- Node preparation cut (codex-nodeslim): refresh the source-completeness evidence for prepared reads and writes after the deferred checks.
  The manifest paths follow the statement move to session, while the review hashes still identify the historical source versions.
- Testkit cutover (partly addressed by `c25c57306d`): the readiness matcher recognizes Flight unit tests and the scheduler. Update its live simulation evidence for the feature-free `rtdb-simulation` target from `d930042725`. Keep recognition of archived `dst` evidence.
- proof: Current readiness evidence covers the Flight library tests with Multi and the simulation crate with its cell fixtures.
  The earlier Flight and Logkeeper `dst` evidence remains valid for the historical wave.
- proof: Live replay checks and retained Store and watch proof areas bind the writer crate.
  Active erasure and lifecycle bindings use their current source owners, and the historical Lean drivers read the replay and pipeline files from their original revisions.
  Current readiness covers the writer's `dst` target and preserves prior database-crate evidence.

## P8 Later, when their source lands

- status: written 100d0d2808
- claimed: codex-rtdb 2026-12-04T17:00:00+01:00
- question: a surviving row can contain the same value as an erased row, and a bloom rebuilt only from surviving rows can still report a false positive for an erased value.
  Does the page obligation mean that no erased version contributes payload or statistics, with summaries equal to recomputation over surviving versions?
- answered: The page payload and summaries must equal a rebuild over the surviving versions. An erased version contributes no payload or summary inputs. A bloom hit on a value also held by a survivor is correct, and ordinary bloom false positives remain valid.
- proof: The slot retains its ordering coordinates, the document inputs to the rebuilt summaries are exactly the surviving put payloads, and changing a slotted put's payload or valid span leaves the modeled page unchanged.
  The shell binds the Arrow child rebuild, entity-key clearing, statistics on the replacement batch and installation of the replacement statistics.
- question: Does the page-value law fix the source schema and original block lengths?
  The patch deliberately preserves both, so a field or type inferred solely from erased rows can still be described by the schema.
- answered: The page-value law covers values and statistics derived from values (c7, 2026-12-04).
  The source schema and original block lengths are structure and are deliberately preserved for row addressing.
  The schema may still describe a field used only by erased rows because the field's existence is structural.
  Field names that can themselves contain personal data are a schema-erasure question tracked under [Open product items](#open-product-items).
- Predicate erase with forks and ERASE-INFLIGHT (w5-perase): now its own task, P15.
- Per-page erase patch (`59a5cb1a52`, `7c53d66c1f`): admitted reads preserve their results under the scoped overlay (P11 and P21).
  The page payload and value-derived statistics equal a rebuild from surviving versions.
- proof: At fixed schema and original block lengths, changing a slotted put's payload or valid span leaves the modeled re-encoding unchanged.
  Correspondence binds the fresh bytes and zero padding at both footer lengths and the deletion of old run index sketches.
- Areas retired by the non-Multi deletion: delete or re-point every area mounting replication intake, the classic logs or native v1.
- The deleted config crate's ownership entry and gates are retired.
  The remaining configuration correspondence is the server test that refuses retired keys, the Multi create and fold history-window limits, and the resolver's supplied-time lead bound.
- Areas retired by the non-Multi deletion: done in `dev(verification): retire the proof areas mounted on the classic replication crate` (eg-s6/b2) for the areas mounted on `rust/crates/replication`; their re-check is P25.
- Areas retired by the placed cutover: the standalone classic exact durable-range token validator proofs (c7, 2026-12-04).
  Retain the placed claim's read and range checks.

## P10 Read admission shell after the native transfer deletion

- status: written 4f16eacb51
- files: `verification/rtdb/shells/view-cache.json` ("read admission selects the cut and checks erasure on the same head"), `MultiServing::admit_read` in `rust/crates/node/src/multi_serving.rs` (w5-custody D5)
- obligation: read admission resolves the cut and checks erasure masking on the same head it returns; the shell regex was re-pointed only to drop the deleted `require_local_custody` gate, and it still names `require_erasures_rewritten` where the code calls `require_erasures_masked`, so re-bind it to the code.
- maps-to: `dev/doc/db.allium` read admission
- mutation-controls: resolve the cut on one head and check erasure on another; skip the erasure check.

## P11 A later erase masks; it no longer refuses

- status: written fe3063f73d
- claimed: codex-rtdb 2026-12-04T17:02:26+01:00
- proof: a captured erase masks exactly the matching versions through its `(time, ordinal)` once the erase position is at or below the observed head.
  The shell binds that pair from capture through every snapshot partition and the maximum mark for each table and IID.
- proof: `capturedAnswer` takes the ordinary reference rows at the cut after applying the admission head's erases.
  The trace now makes each formerly refused case an empty answer and compares all three resolver projections against those rows.
- proof: the ordered fold uses the two-way admission decision and preserves the exact reference masking predicate.
  The table-qualified scan projection admits erases through its captured head and drops the versions those erases cover.
- proof: clipping an admitted marker's covered versions preserves the captured row answer, and a view held at its original head still has the ordinary cut's rows before the delivery deadline.
- proof: normalized range rows observe the surviving winner at the read cut and observed head.
  The former refusal-based catalog range theorems are retired.
  The replacement laws preserve point observations and canonical segments under masked-winner agreement, and clipping erases known at the floor preserves that agreement.
- question: `Repr.PointTrace.SamePoint` gives no winner correspondence when a later erasure is visible.
  The range counterexample has the same crossed `eraseBefore 10` on both sides, but only one side retains a version at time 20.
  Should the full catalog trace be re-proved with masked winners at every admitted point, or should the old refusal-based catalog correspondence be retired while that representation proof is replaced?
- answered: Retire the refusal-based catalog correspondence. Compare masked winners at every admitted catalog point using the read cut and observed head, and derive the catalog range correspondence from those winners.
- proof: `Repr.PointTrace.SamePoint` now compares winners with writes at the cut and masks through the observed head.
  The catalog trace preserves this relation through publication, clipping, marker elision and recovery, so it again supplies range point and canonical-segment correspondence.
  The former relation's crossed-erase counterexample remains as a negative example.
  Held work uses the erasure-since-basis failure only after its deadline, with equality still admitted.
- answered: retained change feeds mask earlier groups covered by an erase admitted at the observed head, including when a page ends before the erase.
- source: `594ff31602` masks those groups in `group_visible` and reserves `Refusal.erased_under_view = 2` in the adapter. The `changes_ignores_erasure` control targets the masking decision.
- proof: `erasure_mask_projects` and `group_inside_the_latest_erasure_is_masked` replace the refusal laws. They prove masking for visible, unwithheld groups strictly before an erase at or below the observed head, including past the page's end. The Lean correspondence checks the same boundaries.
- answered: `Ref` omits the versions covered by an admitted erase (versions through that erase's admission time) and preserves later puts; the put at 30 is retained. The law text is fixed; the code is right.
- answered: erase order is `(system time, ordinal)`, compared lexicographically: a put at `(32, 1)` comes after an erase at `(32, 0)`, is a re-insert and stays visible, so the captured mask's `system_from <= t_e` over-masked it (data loss). Fixed in the source: `LineageErasures` keeps an `EraseMark { time, ordinal }` per iid and covers a version iff `(system_from, ordinal) <= (t_e, ord_e)`; `ErasureWitness` carries the erase's ordinal and the admitted lineage mask applies that bound; a ledger erase covered its whole time until the ledger ordinal fix below; the raw temporal fold already orders same-time events by `EventHeader::ordinal` descending, and the trace differential sorts the same way, so neither changes. Owed on the proof lane: `Ref`'s coverage and the `captured-erasure.json` shell rules re-stated over the pair.
- files: `fold-core/src/temporal/{basis,event_step}.rs`, `database/src/read.rs`, `fold-core/src/erasure/mask.rs`, `query-scan/src/partition.rs` and `verification/verus/temporal`.
- correspondence source, unexecuted: `Basis::admit` dispatches through the mounted `admit_at`.
  The `temporal` area owns all six admission and recency laws and all five controls formerly duplicated in `temporal_admission`.
  The projection uses the same dispatch for `link_admits_event`, `link_admission` and `link_genesis_admits` against `RTDB.Core.Temporal.EventAdmission`.
  The retired area's text inclusions provided no evidence for scan, writer or transaction callers.
- obligation: Preserve masking through the admission head, including the same-time ordinal and the held deadline.
  Check the source links, full fold, trace oracle and scan consumers independently before treating an answer as refined.
  Law: `admit` applies an event iff `time <= seen && !already_erased && (erase || (time <= cut && time < cap))`, so an erase in `(cut, seen]` applies and masks its entity's prior versions rather than refusing; `admit_genesis` applies only an erase at or before the head; a read admitted at `(cut, seen)` answers `Ref` over the history at `cut` with the versions covered by an admitted erase omitted, each erase covering its entity's versions through that erase's admission time, and later puts of the entity preserved, never `rtdb/erased-under-view`; the trace's refused rows become empty answers.
- answered: a ledger erase entry recorded no ordinal, so it covered all of `t_e` and over-masked a put its own transaction ordered after it, in a descendant's read, the erase pass, a merge's scoped erases and the adapter resolver (data loss).
  Fixed in 58105831e5 (FORMAT 91): each ledger page records its subjects as `(iid, ordinal)`, taken from the staged write's erase events, and every reader masks through `(t_e, ordinal)`; `EraseMark::through` is gone.
  A subject another database resolved for an erase by predicate keeps `u64::MAX`, since no order relates that database's versions at `t_e` to the erase.
  The search rectangle, which has no ordinal, keeps a rectangle at `t_e` as an inexact candidate that the scan's exact masks decide.
  The `captured-erasure.json` shell binds the ledger page, `LineageErasures::add`, the owed entry's staged ordinals and the pass's patch.
- maps-to: `spec/history.allium`, `spec/read.allium` and `RTDB.Core.Temporal.EventAdmission`.
- mutation-controls: `ignore_later_erase`, `admit_erase_past_the_head`, `erase_obeys_cap`, `ignore_already_erased` and `skip_erase_past_the_cut` target the body.
  `dispatch_erase_at_read_cut` and `dispatch_genesis_without_head` change the caller while preserving both decision bodies.
  A ledger erase compared by time only must fail: `test_a_ledger_erase_cannot_be_compared_by_time_only` in `shell_tests/history.py` widens `LineageErasures::add` to `ordinal: u64::MAX`, drops the page's ordinals, takes the earlier of two ordinals, drops the staged ordinals from the owed entry, and reduces the patch's comparison to `system_from <= t_e`; each is rejected.

## P12 Serving shells over the ServingDriver role split

- status: written c58e6f54e3
- files: `verification/rtdb/shells/view-cache.json` and `verification/rtdb/shells/change-feed.json` against `rust/crates/node/src/multi_serving.rs`, `rust/crates/node/src/serving.rs`, `rust/crates/node/src/serving/default.rs` and `rust/crates/flight-sql/src/v1/query.rs` (w5-iface: `6763f7aa1a`, `d5d7eb24f3`, `bcd6c68c4b` and the custody, store surface and lifecycle slices before them); `verification/rtdb/shells/default-writer.json` against `rust/crates/log/src/segment_log.rs`, the current log binding.
- obligation: no file moved, so no path was re-pointed; the methods those shells' regexes bind (`admit_read`, `open_query_head`, `open_query_view`, `confirmed_head`, `open_first_batch`) kept their bodies, but `transact`, `tx_status`, `changes`, `watch_applied`, the custody verbs and the store verbs now sit on role impls (`Writer`, `Feed`, `Workload`, `Custody`, `StoreSurface`, `Lifecycle`) that a driver hands out as `Option<&dyn _>`. Re-check that each shell still binds the code path a request takes through the role it now goes through, and that an absent role refuses with the code the shell's obligation assumes.
- maps-to: `dev/doc/crate-graph-target.md` "`node::ServingDriver` (65 methods) splits by role"; `dev/doc/db.allium` read admission
- mutation-controls: a `Feed` that serves `changes` from a head other than the admitted one; a `Writer` accessor returning `None` on a writable attachment; a driver whose absent `Custody` reads as admitted rather than refused — each must fail the bound shell or its law.
- Flight now selects `Lifecycle` directly for adapter erase. Update the view-cache shell rule for that call site and mutate capability admission to confirm the rule catches a bypass.
- Bind the change-feed shell to `Changes::poll_workload` and its Flight caller. The poll must mark applied progress before re-admitting the exact read root on every attempt and call the workload capability at that admitted cut.
- Bind the unscoped Flight change-feed rule to `Feed::changes_with_delivery`, where the read must run inside the same plaintext context returned for delivery.
- Node write retry cut (codex-nodeslim): the funded-clock-range shell's tracked write rule spans two source files.
  The attachment still opens the linearizable base and seals the claim in `node/src/sql_write.rs`.
  The retry request pairs that claim with the operations in `session/src/connection/write_retry.rs`.
  Bind each observation at its current owner and carry the connection between them through the mutation controls.
- Node row feed cut (codex-nodeslim): the workload applied watch now belongs to the `WorkloadFeed` implementation, and Flight derives its table demand from the session change request.
  Update the `view-cache` watcher shell and the `change-feed` delivery-view shell to follow those two bindings.

## P13 A seal re-checks its keyring per object

- status: written 813f91f32c
- answered: at encryption. A check at authorisation is only an early exit; the guarantee is the check adjacent to each chunk's AEAD in `unit::{seal, seal_stream}`, through `SealingKeyring::current`, which `AssignedKeyring` answers from its lease clock after the header writes and that chunk's plaintext read. A lapsed lease stops the seal with `LeaseEnded`; the sealer discards what it wrote and re-leases with a fresh key-home read (`PublicationKeys::renewed`), at most `SEAL_ATTEMPTS` times, then refuses. Only test code can seal under a bare `Keyring`.
- files: `rust/crates/keys/src/keyrings.rs` (`PublicationKeys::{assign, renewed}`, `AssignedKeyring::{leased, current}`, `UnitKeyrings::lease`) (w5-custody S3), `rust/crates/keys/src/unit.rs` (`SealingKeyring`, `seal`, `seal_stream`), `rust/crates/unit-store/src/unit_store.rs` (`Sealer::{seal, seal_file}`)
- obligation: every object a publication seals after its first is sealed only under a keyring leased within `L_KEY`, so no object is sealed under a keyring retired, or a lineage destroyed, more than `L_KEY` before the seal.
- maps-to: `allium/rtdb-multi.allium` the publication keyring lease sentence; `verification/kernel/6-erasure.md` keyring row
- mutation-controls: reuse the keyring cached at creation; lease only new ordinals, not a retried object; skip the lease once the publication is past its second object; seal-without-re-check: `seal_stream` or `seal` asking `SealingKeyring::current` once before the loop rather than before each chunk's AEAD, `seal_file` keeping its first attempt's output after `LeaseEnded`, or `renewed` returning an ended assignment unchanged rather than reading the keyring afresh — each must fail.

## P14 Shell-gate rules already failing on main

- status: written d48ae83b5e
- files: `verification/rtdb/shells/multi-replay.json`, `verification/rtdb/shells/view-cache.json`; the code each rule binds is listed below at the line it sits on at `527864e579`.
- obligation: re-point each rule to the code that now carries its claim, or record why the claim no longer holds; `python3 verification/rtdb/shell_gate.py` then passes. The code moved under them by rename or added guard, not by dropping the claimed step:
  - multi-replay "open bounds each retained frame by the selected end before decoding it": the rule expects `async fn open(stream:`; `rust/crates/db/src/replay.rs:419` is `async fn open(db_log: &SegmentLog, catalogs: &Catalogs, end: Lsn)` since `084e1097f0` renamed the stream to the log. The bound, the expected-position check and `decode_charged` are still there at `replay.rs:444-449`.
  - view-cache "a mirrored head takes the confirmed path if the journal cannot agree through it": the rule expects `if !live.agrees_through(mirrored.committed_head)? {`; `rust/crates/node/src/multi_serving.rs:548` is `if !live.agrees_through(mirrored.committed_head)? || !mirrored.ledgers_unchanged().await? {` since `01d391d657` added the ledger check, so the claim now has a second disjunct the rule should name.
  - view-cache "read admission selects the cut and checks erasure on the same head": the rule expects `cut::require_erasures_rewritten(…)` and `CustodyScan::at(&head.meta,`; `multi_serving.rs:555-559` calls `cut::require_erasures_masked(head, selected, &source.reads)` and `CustodyScan::at(&head, …)`. P10 owns the obligation; this is only the binding.
  - view-cache "the domain opens a residence under its discovered fork family": the rule expects `MultiDatabase::open(options, stream,`; `rust/crates/db/src/domain.rs:281` is `MultiDatabase::open(options, db_log, Arc::clone(&self.options.clock))` (`084e1097f0`). The lineage lookup and `confined_to` at `domain.rs:256-269` are unchanged.
  - view-cache "the residence makes its buffer pool from its confined unit store": the rule expects `Ok(Self { stream, options, store, buffers,`; `rust/crates/db/src/multi.rs:457-461` is `Ok(Self { db_log, options, store, buffers,` (`084e1097f0`). The store and pool at `multi.rs:438-439` are unchanged.
- maps-to: `dev/doc/db.allium` read admission and replay; `allium/rtdb-multi.allium` residence
- selftests: the eight `shell_gate.py --selftest` failures on main at `d16ef3b846`, each with its rule, cause, fix and owner.
  None was a code gap; every one was a stale pattern or test fixture.
  - `test_roll_cannot_install_without_calling_reseal`, `test_roll_cannot_swap_the_capability_under_a_read_lock`, `test_roll_cannot_restore_a_tail_from_before_reseal`, `test_roll_initial_admission_checks_the_fence_signal` (seat-roll "roll takes the exclusive capability and reseals before using the fresh segment", "roll uses the latest published tail and installs only the capability reseal returns", "database roll passes the current segment and its checkpoint to the seat"): `SeatWriter::roll` gained the drained fence re-check (8965ab833b) and the seat lifecycle moved out of `multi.rs`; fixed by the P24 proof lane in b4454fea08; owner P24.
  - `test_a_rolled_head_fork_cannot_use_the_later_head` (seat-roll "a head fork that rolls uses the rolled end in application coordinates"): `Forks::fork_root` moved to `multi/fork.rs`; fixed in b4454fea08; owner P24.
  - `test_adapter_retry_cannot_clear_a_scan_past_its_budget` (adapter-erase "the writer cannot clear a retry below its floor or past its scan budget"): `committed_since` moved onto `ErasureView` in `multi/erase_port.rs` and reads `self.database.state()`; re-pointed by `dev(verification): re-point the shell rules and selftests the code moved under`; owner eg-s6/revoke3.
  - `test_adapter_retry_cannot_ignore_a_recorded_frame` (adapter-erase "a recorded retry denies a frame and needs a clear scan from its stored attempt"): the retry check calls `self.db.erasure().committed_since`; re-pointed by `dev(verification): re-point the shell rules and selftests the code moved under`; owner eg-s6/revoke3.
  - `test_disposal_cannot_delete_before_its_due_check` (custody-destroy "the due check precedes any disposal pass deletion"): `release_lost` added a second `discharge_before_disposal(db_id)` call (d024f5fa75), so the fixture's guard matched twice; the fixture now anchors on `dispose_pass`'s `let store`; re-pointed by `dev(verification): re-point the shell rules and selftests the code moved under`; owner eg-s6/revoke3.
- rules: the same commit re-points the shell rules that were red on main for the same reasons, so `python3 verification/rtdb/shell_gate.py` passes.
  - adapter-erase "the adapter takes its erase site from the writer it uses", "the receipt-missing path checks the retry and records the attempt before transacting", "the scan reads the writer log above the attempt through its captured head": calls now go through `erasure()`, `writes()` and `self.database.db_log`.
  - fold-subfolds: the `attachments.rs` rule and restore's `attachments` field went with ATTACH (0de29fb8b4); default-catalog's two attachment-fold rules are deleted with their shell for the same reason.
  - terminal-disposal: `writes().transact` and `registers.terminals()`.
  - view-cache: `confirmed_head` delegates to `planned_head`, which now carries the settled-writer confirmation; `tx_status` goes through `writes()`; Flight's unscoped transact and tx-status reach the writer role through `transaction_writer`; `serving_driver()` is no longer optional for the store and lifecycle surfaces.
- mutation-controls: each re-pointed rule must still fail on the mutation its claim forbids: replay decoding a frame past `end`; a mirrored head returned when the journal disagrees or a ledger moved; erasure checked on another head than the cut's; a residence opened outside its founder's family; a buffer pool over a store other than the confined unit store.

## P15 A predicate erase reaches fork descendants, and work in flight from before an erase is bounded

- status: written f86812fd9d
- answered: `index/src/lineage_erasures.rs` `add` keeps only the latest `t_e` per IID, but `inflight_until` keeps every erase's recorded deadline by its `t_e`, so no earlier deadline is lost.
  `earliest_unheld_deadline` now takes, for each missed IID, the minimum recorded deadline over every `t_e` above what the basis masks it through, up to the retained one, refusing a missing deadline at the retained `t_e`.
  That covers the earlier missed erase's deadline; another erase admitted in that range may make it earlier still, which only re-bases the read sooner.
- answered: use the conservative aggregate. Including a held erase's earlier deadline only re-bases sooner (fail-safe); (7)'s guarantee is "served until at least min(deadline over the range)". No code change.
- files: the pure decisions in `rust/crates/db/src/domain/erase_predicate.rs` (`Resolver::complete`, `Resolutions::{complete, all}`, `PredicateErase::{read_resolve, job_resolves, key_spent}`, `key_id`); `rtdb_types::ErasePredicate::{matches, matches_handle, over_keys}` and `TypedRange::{between, contains_handle}`; the resolution and key-spend steps `resolve_predicate_roots` and `spend_predicate_key` and `resolve_before_disposal` of `ErasePlan` in `rust/crates/erasure/src/passes/erasure/plan.rs`, and `Entry::{scope, predicate, inflight}` with `subjects` in `rust/crates/db/src/domain/erase_ledger.rs`; the scope-only erase (`Op::EraseScope`, `Effect::EraseScope`, `OwedNotice::with_scoped`) and its use in `MultiDatabase::erase_rows`; and the in-flight bound in `fold-core/src/erasure/policy.rs` (`EraseInflight::{new, recorded, deadline}`, `require_within`), `InflightBasis::ledger_deadline` and `WriterControl::EraseInflight`, `LineageErasures::{record_inflight_until, earliest_unheld_deadline}`, `Erasure::erases_above`, `ErasureView::recorded_deadline` and `read_progress::check_erased_since`. Extend the ER-n laws of `verification/kernel/6-erasure.md` §4.7 with them.
- obligation: (1) the union an entry masks names only entities the predicate holds, and every version at or below t_e of such an entity that any database of the scope, or a fork of it taken later, will ever hold; (2) what the union masks of a database's versions at or below t_e is independent of the order in which resolvers ran; (3) a resolution counts as complete only when a writer made it or the job made it from a root cut at or after t_e; (4) every scope member, rooted, rootless or disposed, has a complete resolution before the predicate key is destroyed, every rooted one is covered, and no record outside the sealed predicate holds a value it names; (4c) disposal never outruns resolution: a database of the scope is tombstoned only after its complete resolution of every predicate erase naming it is recorded, and a deferred disposal within `DEADLINE_MARGIN` of the erase's deadline raises an incident; (4d) a read that must resolve a predicate whose key is destroyed is refused and raises an incident, never answered unmasked; (4a) no root or checkpoint a fork can still be cut from, of the issuer or any descendant, within W_max, needs the predicate after the key is destroyed: every version it holds at or below t_e that the predicate matches is named by the entry or a recorded resolution; (4b) a predicate that names no row of an issuer with a fork child records an entry naming the predicate, the scope and t_e with no issuer iids, which is resolved, masked and spent by exactly the rules of a non-empty one; (5) a retry seals under the same key; (6) a typed range between ids of two variants, and a predicate of no ranges, are refused; (7) work whose masks miss an erase is never served unless a fresh keeper upper bound precedes the earliest missed cutoff less the delivery margin; (7a) for each erase the bound enforced equals the bound its receipt stated, whatever the cell's bound is later; (7b) where a read misses several erases of one IID, the deadline it is held to is no later than the minimum of their recorded deadlines, though the masks keep only the IID's latest `t_e`; (8) the completed delivery minimum is no later than the recorded deadline of every erase the current head holds that the basis does not, own folded erases and ledger erases alike, with a closed or compacted span beyond the held position refusing delivery; (9) every `T_INFLIGHT` a cell accepts lies in one minute to one day, and with `ERASE_REWRITE_BOUND` stays within `LEGAL_ERASURE_BOUND`.
- maps-to: `allium/rtdb-multi.allium` `PredicateEraseReachesDescendants`, `ErasedWorkInFlightIsBounded`, `EraseCoversTheIssuerAndItsDescendants`; `dev/doc/db.allium` read law; `dev/doc/tx.allium` erase reply; `dev/doc/fts.allium` paged search
- mutation-controls: `Resolver::Root` complete for a cut below t_e; `read_resolve` answering `Recorded` for a scope member with only an incomplete resolution; `key_spent` that skips the issuer's coverage; `key_spent` that exempts an unrooted, undisposed member from complete resolution; `key_spent` that counts a disposed member without a recorded resolution; `dispose` that tombstones before `resolve_before_disposal` succeeds; `resolve_predicate` that answers no iids when the key is gone; `erase_rows` that answers a predicate naming no row of an issuer with a fork child without transacting; `all` that drops a database's root resolution; `between` without the variant check; `require_within` with `<` in place of `<=`, or judged on the witness's upper bound; `earliest_unheld_deadline` that skips iids the held masks erase through an earlier t_e; `erases_above` that ignores `erasures_closed_through`; `check_erased_since` or `erased` that reads the cell's bound now in place of the entry's recorded one; `record_inflight_until` that keeps the later deadline; `earliest_unheld_deadline` that reads only the retained `t_e`'s deadline; `EraseInflight::new` without the legal-bound check — each must fail.
- Fresh scope witnesses drive `within_margin` from the keeper upper bound and the uncertainty branch pages.
- gone by design (bx-history-8, Pass B step 5 erase-legacy follow-up): obligation (4b) and the scope-only erase it names (`Op::EraseScope`, `Effect::EraseScope`, `OwedNotice::with_scoped`) and `Op::EraseIids` are deleted; erase-legacy `1cab1b5235` removed their only producer.
  The `predicate-erasure` laws on the scope-only notice and ledger table went with them; the doc comments naming `EraseScope` in `RTDB/Multi/AdoptedReplay.lean:55` and `RTDB/Writer/SuspensionKind.lean:557` should drop it (find `EraseScope`, replace with nothing in both lists).
- gone by design (px-erase, owner ruling 2026-12-10 "Go for it": the predicate-erase family is deleted, not given a typed-submit producer): obligations (1)–(5), (4a), (4c) and (4d) and every predicate mutation control above (`Resolver::Root`, `read_resolve`, `key_spent`, `resolve_before_disposal`, `resolve_predicate`, `erase_rows`, `all`) lose their code: `rust/crates/fold-core/src/erasure/predicate.rs` (`ErasePredicate`, `Resolver`, `Resolutions`, `PredicateErase`, `ReadResolve`, `key_id`, `request_digest`), `entities_ever`'s predicate filter, `located_entities_ever`'s `matches` filter, `predicate_iids_of` and the `PredicateSpent` incident are deleted.
  Retire the predicate-only Lean module `RTDB/Erase/Predicate.lean` (and its import in `RTDB/Erase.lean`) and its TRACE.md row (line 27, P15 predicate resolution and key spend; lines 310 and 314 name spent predicates).
  Kept, with their code and shells: obligation (6)'s typed-range half (`TypedRange::between` refuses two variants; the `typed endpoints must have the same variant` control) and the in-flight bound, (7)–(9).

## P16 Catalog custody exclusion and carried revocation taint

- status: written 310cc3afa9
- files: `rust/crates/index/src/catalog/publish_step.rs` (`output_excludes_revoked_group`, `revocation_carried`, `exclusion_backed_by_plan`; add their `spec fn`s and `verus_spec` ensures there; `revocation_taints_input` and `revocation_witness_covers_input` keep P1's specs, the latter now called with `output_lists_group` true for any output that may hold the group), `verification/verus/catalog_publish/laws.rs`, `verification/verus/catalog_publish/area.json`; callers for context: `rust/crates/index/src/catalog/taint.rs` (`Revocation::taints`), `rust/crates/index/src/catalog/publish.rs` (`TableCat::revocation_carry`, `Life::revocation_admitted_in`, `decide_derived`), `rust/crates/index/src/catalog/pages.rs` (`TableTries::of`, the `CatalogEvent::Revoke` step arm), `rust/crates/format/src/custody_index.rs` (`CustodyIndex::may_hold`, `join`, `filtered`).
- obligation:
  - `revocation_taints_input(admitted, revoked, may_hold) == may_hold && admitted < revoked`: a revocation taints exactly the files judged before it whose `CustodyIndex` may hold the group (an unlisted index not excluding it included), and spares a file whose index excludes it.
  - `output_excludes_revoked_group(listed, may_hold, plan_filtered) == !may_hold && (listed || plan_filtered)`: an output counts as excluding the group only through a measured list without it or a plan-backed exclusion.
  - `revocation_witness_covers_input(base, revoked, output_lists_group)` as P1 proved it, where the catalog passes `output_lists_group` true unless every output satisfies `output_excludes_revoked_group`: neither a plan before the revocation nor any output that may hold the group clears the taint.
  - `revocation_carried(base, revoked, filter_full, plan_filtered) == revoked <= base && filter_full && !plan_filtered`: a carried taint never clears; the outputs are judged by the input's position, so each that may hold the group is tainted.
  - `exclusion_backed_by_plan(excluded, plan_filtered) == !excluded || plan_filtered`: an output's exclusion set is accepted only as a subset of the plan's filter set.
  - Laws to add: an `Any` output with the group not excluded never covers; an exclusion is accepted only when it is a subset of the plan's filter set; a carried taint is never a cleared one.
- maps-to: `dev/doc/trie-cat.allium` `CustodyIndex`, `RecordCustodyIndex`, `RevokeCustodyGroup`, `DecideRevokedInput`, `RevocationTaintsNoFileItCannotReach`, `CustodyIndexNeverASubset`; `dev/doc/db.allium` revocation paragraph
- mutation-controls, each must fail:
  - treat `Any` as not listing the group (`output_excludes_revoked_group` body `listed && !may_hold || !listed`);
  - trust an exclusion without the plan (`output_excludes_revoked_group` body `!may_hold`, and `exclusion_backed_by_plan` body `true`);
  - carry where the plan filtered the group (`revocation_carried` body `revoked <= base && filter_full`).

## P17 CustodyIndexNeverASubset with exclusions

- status: written 525538c533
- files: `rust/crates/format/src/custody_index.rs` (`CustodyIndex` is now `Listed | Any { excluding }`: `with`, `join`, `filtered`, `any_excluding`, `may_hold`, `Summary::{custody, with_custody}`), `rust/crates/index/src/catalog/pages.rs` (`custody_of_wire`, the table join), `rust/crates/maintenance/src/key_tables.rs` (an output's index filtered by the job's `filtered_custody`); `verification/rtdb/RTDB/Repr/Catalog/CustodyIndex.lean`.
- obligation: a file's index never fails `may_hold` for a group its rows name, with an exclusion holding only groups the writer masked; `join` excludes only groups both sides exclude and neither lists, and lists or excludes within the bound; `any_excluding` past the bound drops exclusions and never adds one; a table's index `may_hold`s every group a live file's may.
- maps-to: `dev/doc/trie-cat.allium` `CustodyIndex`, `RecordCustodyIndex`, `CustodyIndexNeverASubset`
- mutation-controls: `join` of two exclusions as their union; `join` of a list and an exclusion keeping a listed group excluded; `with` that leaves the group excluded; `filtered` that also narrows a listed index — each must fail.

## P19 The fold area splits along the FoldMeta sub-folds

- status: written f30cf390b0
- answered: two positions, two roles. `forked_at` (3) is the root basis the child's fold starts from; `ForkCap` (1) is the visibility bound for reads. The lineage-cursor obligation names `ForkCap` for what the child may see and `forked_at` for where its state comes from.
- files: `rust/crates/fold-persisted/src/history.rs` and `history/{definitions,erasure,fence_floors,fork_child,lineage,pins,restore,retention,schema}.rs`, with `verification/rtdb/shells/fold-subfolds.json` and `RTDB.Core.FoldMetaLaws`.
- obligation: preserve erasure deadline monotonicity, fence floors, witnessed pin expiry, schema admission, fork caps and the restore cut in the surviving sub-folds.
  Verify that fork and restore carry or reinitialize each field according to the selected root and its authenticated lineage.
- maps-to: `spec/history.allium` and `spec/erasure.allium`.
- mutation-controls: keep an expired pin, take a later definition than the cut, or discard a fork cap that is still in force.
- Historical: [the foreign-source sub-fold and its owner control](https://github.com/bijectionhq/rtdb/blob/723fad63497994a47db0aa2a93de13ee2389a6d5/PROOF-TASKS.md#p19-the-fold-area-splits-along-the-foldmeta-sub-folds) belong to the pre-deletion RTDB revision.
- retirement floor (9b0a6098c2): root retirement counts only pins and holds (scoped and Store) live at the witnessed lower bound (`live_pins`, `Retention::live_scoped_hold_floor`, `StoreFence::live_hold_floor`); with no witness, all holds count (retire late, never early). The floor governs root retirement only, never erasure: a held root's pages are patched and punctured by the erase pass expired or not, and nothing in the erase footprint reads a hold floor (checked by reading). Mutation control: `retire_root_objects` using the unfiltered `oldest_hold_floor()` or `oldest_scoped_hold_floor()` must fail.

## P20 FoldMeta effect routing, and a refused effect changes nothing

- status: written e9678a7997
- files: `rust/crates/fold-persisted/src/history.rs` for `Head::{fold_control, witnessed}`, `rust/crates/tx/src/transact/entry.rs` for `Metadata::fold`, and `verification/rtdb/shells/fold-meta.json`.
- obligation: every typed step applies only to its authorized sub-folds and leaves the rest equal.
  The witnessed step applies pin expiry over the new lower bound in the same returned head.
  A refused step preserves the prior head, including any sub-fold partially evaluated in a candidate head.
- maps-to: `spec/history.allium` and the current fold bindings in P7.
- mutation-controls: expire pins against the old lower bound, keep the witnessed head after a refusal, or route a control record to an extra sub-fold.

## Held row admission correspondence

- status: written 83f6bd0395
- files: `verification/verus/system_time/proof.rs`, `rust/crates/node/src/node/owned_rows.rs`
- obligation: Check the mounted node correspondence against the relocated point admission, expiry nomination and valid-history routines.
- maps-to: `dev/doc/tx.allium` read basis and `dev/doc/fts.allium` `CapturedReadAdmission`

## P21 Per-page erase successors, punctures and the audit's coverage

- status: written 235f19a931
- claimed: codex-rtdb 2026-12-04T17:04:00+01:00
- proof: `0322bfd981` covers page successors and stale derived files.
- Source only. `Inventory.retirement_covers_entry` projects the ledger scope through discharges and log reviews, with recovery attachment required across publication.
  `Residual.equal_member_ends_need_distinct_sources` separates the signed issuer position from the member end.
  Exact correspondence to physical listing, attachment identity and the deployed signer remains unverified.
- Source only. `MaskingMarks::purge_positions` samples the mark and a frontier-stable storage listing.
  `PassState` tracks one slot per retained committed position, including unread work, until the pass finishes that position without a blocker.
  `DerivedCoverage.outstanding_exact` relates the slot projection to storage keys, the retirement frontier and the sampled mark.
  `commit_survives_repeated_stops` and `listing_cannot_recover_the_fold` separate writer recovery from listing.
  `full_pass_offers_every_unread` counts returned visits and `unread_recovery_exact` requires archive review to finish a tail slot.
  `claim_discharge_exact`, `prepared_child_release` and `walk_confirms_registered` distinguish partial work, child publication and complete regional walks.
  `published_covers_each_scope` links the observed lease entries to child publication after the Ready join and conditional seal.
  `forgetting_admits_delayed_create` and `sealed_name_alone_cannot_decide_expiry` distinguish the occupied key from the permanent deadline needed on reopen.
  Fresh reads, durable conditional writes and registration before destruction remain premises.
  Mutation sources cover skipped tail visits, loss-blind work, early regional exit and release without child completion.
  Listing completeness remains external and a failure before enumeration cannot identify the missing positions.
  The original error survives paging and incident errors raise no duplicate page.
- answered: no fence at append is possible, since the ancestor's erase is in another database's log, so (10) is two parts: (a) a publish overtaken at the final ledger check, now the last await before `append_group` (after event residency and the unrooted write), is never appended; (b) an artefact whose `planned` mark predates an erase recorded after that check is appended but covered (IDEAL: outputs built before the latest erasure are refused or covered): reads mask it by the read law, and the erase job's footprint and audit must include every artefact `masked_under(planned)` below the erase, whatever its publish time.
- answered (b): bug, found by reading at the (a) fix, fixed in fbeeff71b2: each derived file now records `planned`, the ledger mark the writer stamps as it appends the `Publish` (FORMAT 88), and the pass holds every derived file the footprint reaches whose mark predates the erase, of any kind and whatever its file's content reads, patching the file again, dropping the file and puncturing it, while the audit's `held_artefacts` fails as long as a database of the subtree still reads one; a patch now drops the union of the derived files of every subtree view of the file, so a fork child's derived file on an inherited file goes too.
- answered: yes. The raw-original audit applies only to objects with no outside reach. A shared original legitimately stays readable to readers outside the erase scope (siblings and ancestors are separate databases, CONVERGENCE-3 §5.1); the overlaid-view audit covers shared files for in-scope readers. (7) states that split.
- files: `writer/src/pipeline{.rs,/writer.rs,/flush.rs}`, `maintenance/src/page_values.rs`, `catalog/src/publish_record.rs`, `keys/src/keyrings.rs`, `erasure/src/passes/erasure{.rs,/patch.rs,/swap.rs,/plan.rs,/audit.rs,/frames.rs}`, `erasure/src/{receipt,settlement,progress}.rs` and `erase-ledger/src/erase_ledger.rs` under `rust/crates`.
- obligation: (1) a reader's view of page `p` of object `O` is the end of the successor chain from `(O, p)` through the nearest scope of its lineage at each link, and every other page reads `O` as stored; (2) the pass records at most one successor per leaf it reads, and the leaf it records on is the one the reader's view of that page ends at, so each scope's chain stays a path; (3) a leaf is punctured only in the swap that records its successor, and only where no root outside the issuer's subtree reaches its object, so no reader outside the scope loses a page and no reader inside meets a punctured page without a successor; (4) a page patch keeps its page's plaintext length, so every offset into the view is an offset into the object; (5) the metadata a view reads is rebuilt over exactly the patched blocks the view reads, with their digests in its page directory and no column sketches, and the original metadata and derived files are punctured whole where only the subtree reads them; (6) a page the erase reached and the view does not overlay that is punctured with no successor is lost, and the file is refused rather than patched; (7) the raw-original audit covers only objects that no root outside the issuer's subtree reaches, and fails while such an original's patched page, or the metadata or a derived file of such an original whose metadata the issuer's erase replaced, still opens to the subtree; a shared original stays readable to readers outside the erase scope, since siblings and ancestors are separate databases (CONVERGENCE-3 §5.1), and the overlaid-view audit covers shared files for in-scope readers, failing while the subtree's overlaid view of one still reads an erased version; both count an erase slot as no erased version; (8) collection keeps every patch, patch page's successor and rebuilt metadata while the original is reachable, and lets them go with it; (9) `UnitKeyrings::erase` adds a `PageSuccessor` only where the leaf's successors, less that successor, equal its `over`, and otherwise leaves the keyring unchanged and refuses `SuccessorMoved`, and the job's `over` is read fresh after the view and holds no successor scoped to the reader's lineage, so under any interleaving of two passes on one leaf every reader's chain ends at a page built from the page its predecessor link ends at; (10) (a) every `Publish` of a derived file a Multi writer appends went through `FlushWriter::publish_derived` with a `LedgerMark` taken no later than the root its builder read, and `ledger_overtaken` over the whole lineage chain, read after every other await of the publish and immediately before `append_group`, found no newer entry, so no publish overtaken at that final check is appended; (b) an artefact whose mark predates an erase recorded after that check is covered: reads mask it, the writer stamps that mark on every derived file the `Publish` adds (`PublishRecord::planned_under`) and no log record or job reply adds one without it (`check_planned`), and the erase job's footprint and audit include every artefact `masked_under` a mark below the erase, whatever its publish time and its kind: the pass treats a reached derived file whose mark is below the erase as held whatever its file's content reads, patching the file again, dropping it and puncturing it, and the audit fails while a database of the subtree still reads such a file, so an output built before the latest erasure is refused or covered; (11) a metadata patch's `dropped` is the union of the artefact lists of every view of the subtree that reads the patched file's data and metadata keys (`EraseSwap::carried`), every one of them with an object is punctured in the same swap unless outside reaches it, `follow` removes exactly the dropped artefacts at each link, and `replaced_by` returns, over the metadata successor tree read fresh, the metadata and dropped objects of each link condemned by the issuer, so the objects the audit requires closed are those its patches punctured and no artefact published after a patch leaves a reader's view; (12) a pass that exhausts its `MOVED_REBUILDS` rebuilds on `successor-moved` raises `PassContended` exactly where a fresh keeper witness's upper bound is within `DEADLINE_MARGIN` of the erase's `erase_by`, or no witness can judge it, and still fails; (13) a pass that fails with any other code but `rtdb.multi/erasure-incident` raises `PassFailedNearDeadline` for each erase it still owes exactly where that erase's `erase_by` is within `DEADLINE_MARGIN` by the same judgement, raises nothing for an erase it completed or for a failure that carries an incident, and returns the error unchanged.
- maps-to: `spec/erasure.allium` family status, incident paging and ordered retirement.
- mutation-controls: `overlay` that stops at the first link; `page_successors` that ignores scope order; `erase` that records on `(O, p)` where the view reads `(P, q)`; `add_edit` that lets `Keep` override `Pages`; a `Puncture::Pages` of an object `outside` reaches; `patch_metadata` that keeps the sketches or the original digest; `lost_pages` filtered to unreached pages; `replaced_by` that answers for any issuer; `with_successors` that skips a page patch's own successors; `erase` that ignores `over`, or compares it including the successor being added; `successors_over` that accepts a successor scoped to the reader's lineage; `PrimarySuccessors::resolved` reading through the lease or a fallback copy of the key home; `UnitKeyrings::named_objects` reading a fallback copy; `ledger_overtaken` reading only the publisher's own ledger; a final ledger read moved back before event residency or the unrooted write; an artefact request whose mark is taken after its build; a pass that ignores the planned mark, skipping a clean file carrying an artefact whose mark is below the erase; an audit that ignores the planned mark; `planned_under` that keeps a worker's mark rather than the writer's; `planned_before` that reads a file with no mark as planned after; a `dropped` taken from the patching member's view alone; `follow` that clears every artefact on a metadata successor; `patch_file` recording `dropped` from the unfollowed descriptor; `replaced_by` reading the original's artefacts rather than a patch's `dropped`, or stopping at the first link ; a contended pass that raises `PassContended` clear of the margin, or never raises it; a failed pass that raises `PassFailedNearDeadline` clear of the margin, never raises it, raises it for an erase it completed, raises it beside an `erasure-incident` failure, or changes the error it returns — each must fail.
- Fresh scope witnesses drive the puncture lateness and paging decisions from the upper bound and the pin-expiry decision from the lower bound.
- Wave 5: bind the content audit to the injected `SearchAudit` port and its `SearchRunAudit` implementation, preserving full run traversal and value-bearing record detection.

## H6 FenceBacked evidence for an empty continuation's terminal cut

- status: written 3dd4ae4897
- claimed: codex-rtdb 2026-12-04T23:38:49+01:00
- proof: Both order paths require retained evidence at a positive cut.
  The fence arm comes from the parked register and matches the settled decision.
  The empty-continuation law specializes the pinned Logkeeper fence contract to a quorum signing the same end and chain.
- find: HEADS-v1 H6's exact-batch rule names terminal cuts alongside erase, revocation and fork cuts.
- replace: Erase, revocation and fork receipts anchor on the exact writer batch.
  At a positive cut backed only by an empty continuation's fence, a terminal receipt instead carries the separately tagged FenceBacked arm with the parked Sealed checkpoint and its signing members' cell-CA certificate chains.
  The settled head supplies terminality, the parked epoch and the expected cut and chain.
- obligation: In both `Begin::Resume` and `settle_other`, show that `settle_sealed` keeps the checkpoint read from the parked-seal register, with the same database, epoch, positive cut and chain as the settled decision, before it publishes `Sealed`.
  Show that `Checkpoint::verify_evidence` under trusted keeper identities requires distinct signing members and a quorum for that exact fenced end.
  The fence proves the end and confers no writer signature or batch coverage.
  A positive cut without either arm stays pending with retryable terminal-unsealed.
- mutation-controls: Accept a foreign or tampered checkpoint, accept a different database, epoch, cut or chain, use a checkpoint taken directly from the ended head in place of the parked register, or publish a positive-cut decision without either arm.

## SEALREC-v1 Terminal receipt replay and fence verification

- status: written cf8f855a63
- claimed: codex-rtdb 2026-12-05T00:48:36+01:00
- proof: The dropped terminal register keeps its original pool and name.
  Replay authorizes that pool, reads the decision and evidence by database id, and answers the original bytes for either verified evidence arm.
  A rebind does not change the replay target, and new orders still use live name resolution.
  P29 retains the offline checkpoint binding and Exact-only batch checks.
- answered: Replay resolves the database id recorded by the dropped name and authorizes against the original decision's recorded pool.
  A matching replay returns the retained decision and its original Exact or FenceBacked evidence until the terminal register is collected.
  A new order on the dropped name returns Gone.
- find: The SEALREC-v1 custody rule in P29 clause (5) admits only an inlined exact writer seal for every custody receipt.
- replace: Preserve that requirement for every writer-signed anchor.
  Among custody receipts, only the terminal receipt can carry FenceBacked evidence, and only for the certified end of an empty continuation.
  Erase, revocation and fork receipts can never carry FenceBacked evidence.
  The terminal receipt carries the Sealed checkpoint and its members' certificate chains so a verifier can check the certified cut offline with the trusted cell CA.
  The create-only evidence register supplies the same bytes on replay, including after a drop.
- obligation: Model `TerminalSealed.evidence` as Exact or FenceBacked and keep the writer-batch validator restricted to Exact.
  Prove that the offline check binds the checkpoint and segment header to the receipt's database and matches the epoch, through and chain against the settled decision.
  The receipt's cut equals the certified through, and the proof confers no batch coverage.
- mutation-controls: FenceBacked accepted on a non-terminal receipt, fence evidence admitted by a batch-coverage check, or terminal replay sourcing evidence anew.
- heads obligation: `ParkedHead.evidence` uses the same FenceBacked checkpoint arm, verified against the observed scope, cut, chain and basis.
  `verify_parked_exact` must refuse that arm before returning any batch evidence.
- shell self-test follow-up: In `verification/rtdb/shell_gate.py::test_terminal_recovery_checks_exact_kept_evidence`, replace the retired definite-refusal controls with mutations of `parked.verify(log.db.db, writer_epoch, at, chain, log.verifier.as_ref()).as_ref() == Some(checkpoint)` to `true` and `head.version.0.checked_sub(1) == Some(writer_epoch)` to `true`.
  Rename the settlement and competing-decider law strings to match `shells/seal-evidence.json`.
  In the stored-winner mutation replace `Put::Conflict => Ok(terminals.terminal_seal(cell, db).await?.is_some_and(kept_exact)),` with `Put::Conflict => Ok(terminals.terminal_seal(cell, db).await?.as_ref().is_some_and(check)),`.
  In the inline custody control replace `crate::seal_evidence::verify` with `rtdb_adapter_protocol::seal_evidence::verify`.

## P22 The terminal register and the disposal witness of a sealed database

- status: written 4ae8daa1a4
- files: `rust/crates/directory/src/registers/terminal.rs` (`TerminalRecord::{begin, replay, sealed, refused, dropping, dropped}`), `rust/crates/db/src/log_ended.rs` (`LogEnded::checked`, `EndWitness`), `rust/crates/log/src/terminal.rs` (`TerminalMemo::{encode, decode}`, `recorded`); callers for context: `rust/crates/db/src/terminal.rs` (`seal_terminal`), `rust/crates/directory/src/registers/terminal.rs` (`TerminalRegisters::drop_terminal`).
- obligation: the register's transitions form `Deciding → {Refused, Sealed}`, `Refused → Deciding`, `Sealed → Dropped`, `Dropped → Dropped` and nothing else; `replay` is `Some` exactly on `Sealed` and `Dropped` and names the same decision on both; `TerminalMemo::encode` is never empty and `decode ∘ encode = id`; `LogEnded::checked` succeeds exactly on a `Terminal` end with an empty memo, or on a `Terminal` end whose memo decodes to the decision a `TerminalDropped` names at its expected position.
- maps-to: `allium/rtdb-multi.allium` disposal witness and terminal register sentences; `rust/proto/rtdb.adapter.v1.proto` `SealTerminalRequest` comment.
- mutation-controls: let `Sealed → Refused` (must fail); let `replay` answer `Deciding` (must fail); let the memo encoder omit its version byte for a nil successor and zero digest (must fail); let `checked` accept a `Terminal` with a memo and no `TerminalDropped` (must fail).
- status (RH hold clause): thin shell bound; proof rebindings and proof mutations pending.
- obligation: Extend P22's disposal premise with the settled terminal register's hold deadline for the same database.
  Bind the sealing witness at `settle_sealed` to the keeper upper bound plus the registered `retain_for` and the eligibility witness at `Collector::retained_disposal_until` to the monotone keeper lower bound.
  Prove the original accepted duration survives `Sealed → Dropped` and replay, with the catalog tier cap checked before ordering.
  Bind the alternative eligibility witnesses to a committed disposal tombstone or `KeyHomeLineageSecrets::database_destroyed`.
  Bind `retired_unborn` and `unsealed_fork` to their existing staging evidence with immediate retention eligibility.
  Bind the pinned floor to the sealed head annex and `complete_clip` to that floor, then place ordinary reclaim authorization and retirement after expiry.
  Bind timer erasure, predicate resolution, custody destroy and `EraseSwap` to the original ledger deadlines, including for a still-retained root.
  Bind the fork to the retained cut and its recorded lineage edge, and bind `settle_records` and `sweep_disposed` to the fresh reader reachability check before they remove a page.
  Prove a new fork preserves the parent's terminal deadline and each page a live child can still reach after that deadline.
- mutation-controls (RH hold clause): Replace `now.lower >= until` with a successful local-clock comparison, replace `let decision = ordered;` with the request's decision, substitute the hold expiry for `entry.erase_by`, and write an extended terminal deadline just before admitting a held fork.
  Require the shell also to reject bypassing the hold, folding beyond the committed floor, skipping the erase timer and removing a page still reached by the child.
- status (already-ended recovery and checked admission): written 5f9bbd6817
- status (expected time for park and cold restore): written 48854c0988
- status (expected time after pool adoption): written 64e35de6e9
- question: Should pool adoption preserve the recorded cut time from the source head or resolve the adopted cut through `restore_cap_time`?
  `CellLifecycle::adopt_moved` adopts the source end's root and position without a `RecordedCut`.
  For a new target head at a positive position, `ScopedHeadRegisters::cut` falls back to `cold_root_time`; an ordinary root returns `root_publish.t_through`.
  `FoldMeta::restored` preserves the old fold head, and `cut_root` publishes that fold's system time, which can be newer than the restore cap.
  Moving a cold restore marker can therefore change the Heads time while terminal admission in the target pool still resolves the marker's cap.
- answered: (design partner, 2026-12-05) The expected time at the committed Restored marker is the restore cap.
  `Timestamp::MIN` is absent, as at position zero.
  Park and cold restore publish the time from `ForkHistory::restore_cap_time` with the head, and terminal admission resolves the cut through the same function.
- answered: (design partner, 2026-12-05) Pool adoption publishes the time from the shared cut-time lookup, including the restore cap and its absence.
  The moved End carries the frame digest for the adopted cut.
- files (expected time at a restore marker): `rust/crates/writer/src/multi/restore.rs` (`restore_private`, `restore_cap_time`), `rust/crates/writer/src/multi/park.rs` (`park_cold`), `rust/crates/cell/src/head_evidence.rs` (`read`), `rust/crates/cell/src/agent.rs` (`cold_cut_time`), `rust/crates/cell/src/lifecycle/pool_move.rs` (`adopt_moved`), and `rust/crates/log/src/scoped_head.rs` (`cut`).
- obligation (expected time at a restore marker): For every cut, including restore markers and newly adopted cuts, `expected_time_holds(heads_time(cut), cold_cut_time(cut))`.
- mutation control (expected time at a restore marker): Remove the marker branch of `restore_cap_time` so it falls through to `recorded_time`.
  `a_terminal_seal_at_a_restore_marker_accepts_the_cap_reported_by_heads` must fail.
- mutation control (expected time after pool adoption): In `rust/crates/log/src/scoped_head.rs` (`cut`), remove the `ADOPT_CUT` branch so a newly adopted Cold head uses the root publication time.
  `a_terminal_seal_after_pool_adoption_accepts_the_restore_cap_reported_by_heads` must fail.
- question: Will the already-ended route refuse a new order before taking `Begin::Decide`?
  In `07bfc55904`, `Place::Ended { moved: None }` still reaches `order::seal_terminal` without the parked cut and child checks.
  With an absent register, `Begin::Decide` writes `Deciding` before `seal` observes the plain-drop end and refuses it.
  The existing parked-route proof still applies.
- answered: (design partner, 2026-12-05) Yes.
  An order on `Place::Ended { moved: None }` with no terminal register returns the definite `Gone` refusal before `Begin::Decide`, leaving the register absent.
  An existing decision remains recoverable or replayable through the terminal register.
- mutation control (already-ended order): In `rust/crates/cell/src/lifecycle/terminal.rs`, replace `Place::Ended { moved: None } => TerminalMode::Recover` with `Place::Ended { moved: None } => TerminalMode::Order` to route the ended head through `Begin::Decide`.
  `a_plain_drop_refuses_a_terminal_seal_without_creating_a_register` must fail its absent-register assertion.
- files (successor and expected-time checks): `rust/crates/cell/src/decide.rs` (`successor_fork`, `expected_time_holds`), `rust/crates/unit-store/src/crypt/lineage.rs` (`child_birth`, `record_child`), `rust/crates/fold-persisted/src/persisted/batch_times.rs` (`recorded_time`); callers for context: `rust/crates/cell/src/lifecycle/terminal.rs` (`CellLifecycle::{seal_terminal, not_forked_at}`), `rust/crates/cell/src/lifecycle/terminal/order.rs` (`seal_terminal`), `rust/crates/fold-persisted/src/durable_roots.rs` (`put_birth_root`).
- obligation (already-ended order): An order from `Place::Ended { moved: None }` cannot take `Begin::Decide`.
  An absent register yields `Gone` without a write, and an existing decision can be recovered or replayed.
- obligation (successor): (1) `child_birth(parent, child)` is `Forked { at, as_of }` exactly when `parent`'s manifest lists `child` and `child`'s manifest records `born_of = Parent { parent, Fork { at, as_of } }`, `NotForked` when `parent` does not list it or `child` records another parent or a `DeclaredLoss` birth, and `Unrecorded` exactly when `parent` lists it and `child` records no parent; (2) since `put_birth_root` records the child's side before the parent's, and the fork's `at` and `as_of` are those of the `ForkRoot` it writes, `Forked` names the cut the child was born at; (3) `successor_fork` is `At` exactly on `Forked { at, as_of }` with `at = expected.position` and `as_of` absent, or not before the expected time where that is present; `NotAt` carries the fork's own cut for any other `Forked`, none for `NotForked`; `Unrecorded` maps to the retryable refusal and never to `At`; (4) a successor order can take `Begin::Decide` only after `successor_fork` answered `At`, and reads no head of the successor, so the answer is independent of the successor's pool and of whether it is awake.
- obligation (expected time): (5) `expected_time_holds(e, r) ⇔ e = r` over `Option<i64>`, including cuts whose time is absent.
  (6) `seal_terminal` can take `Begin::Decide` only from a `Cold` head whose `through` is the expected position and whose cut time matches, parking a `Hot{me}` head first.
  The Logkeeper seal at `expected_end = through` lands only on a head still ending there.
- maps-to (successor and expected-time checks): `allium/rtdb-multi.allium` terminal-seal sentences after the terminal register's; `rust/proto/rtdb.adapter.v1.proto` `SealTerminalRequest.successor_database_id` and `expected_head`.
- mutation-controls (successor and expected-time checks): a `not_forked_at` that reads the successor's head in this pool and passes when it is not `Cold` there (the old same-pool check; must fail `a_terminal_seal_checks_a_successor_moved_to_another_pool` and `a_terminal_seal_checks_an_awake_successor`); `successor_fork` mapping `Unrecorded` to `At` (must fail); `successor_fork` ignoring `as_of` (must fail); `expected_time_holds` returning true when `recorded` is `None` (the old skip of a head with no assigned time; must fail `a_terminal_seal_checks_the_expected_time_whether_or_not_a_batch_assigned_one`); a check guarded by `recorded() == position` on a `Hot` head, which reads the segment's predecessor end (must fail `a_terminal_seal_of_an_awake_database_parks_it_and_checks_the_exact_head`); `recorded_time` refusing where no batch assigned a time (must fail `a_root_with_no_batch_at_or_below_its_cut_reads_no_recorded_time`).

## Held access path correspondence

- status: written 3ba5d83d91
- files: `verification/verus/system_time/proof.rs`, `rust/crates/node/src/node/owned_paths.rs`
- obligation: Check the correspondence for ordered range evidence and lifetime release against the relocated path reader.
- maps-to: `dev/doc/ordered-index.allium` held range release and `dev/doc/fts.allium` `CapturedReadAdmission`

## P23 Ordered-index pack chains and their structural coverage

- status: written 15aec02fcc
- files: `rust/crates/ordered-index/src/maintenance.rs` (`tail_after`, `source_frontier`, `OrderedIndexMaintenance::{refresh_index, advance, rebuild}`, `read_flushed_root`), `rust/crates/ordered-index/src/pack.rs` (`chain`, `PackSpan::decode`, `PackPages::read`); `verification/verus/ordered_replay/area.json`, which still mounts `verification/verus/ordered_replay/model.rs`, whose row-count law no longer gates publication or reads.
- obligation: (1) a checkpoint through `t` is advanced or read only while every live trie of its table at a position past `t` is a level-0 trie, and the tries replayed after it are exactly those, in source order, so no event is replayed twice or skipped; (2) `chain` returns a chain only when its packs share one scope and their spans tile `(-1, head.through]` without gap or overlap, so a page's generation names exactly one pack; (3) a page is read from the pack whose span holds its generation, at the length its reference records, and checked against its digest; (4) a rebuild replays every live trie once and retires, in the same publication, every pack its definition version records; (5) an advance whose inputs hold an erase declines.
- maps-to: `dev/doc/db.allium` `OrderedIndexReplay` (`PackChain`, `StructuralCoverage`, `ErasureBeforePublication`)
- mutation-controls: `tail_after` admitting a level-1 trie past the checkpoint; `chain` accepting a pack of another scope or a span that overlaps its predecessor; `PackPages::read` taking the first pack rather than the covering one; `rebuild` omitting the retirements; `advance` ignoring `cuts.scope` — each must fail.

## P24 The in-writer roll

- status: written a48df79d9f
- answered: each seal authenticates its own recovered end for the same predecessor; the two certificates and their ends may differ (11 and 10, from different quorums). Correctness is (i) exactly one install, by the same-version CAS, and (ii) the winner's recovered end includes every acknowledged append, by quorum intersection. An unacknowledged position (11) may survive or not, and both are correct since it was never acknowledged. In this roll an append that left 11 unacknowledged returned `Unknown`, so the re-check under the write lock (8965ab833b) already turns it into a teardown. Clause (8) is restated that way, replacing "the same fence certificate (`E == through`)".
- answered: fixed in 8965ab833b: `SeatWriter::roll` re-reads the segment's fence flag once it holds the write lock (calls drained) and refuses Fenced, which tears down, if any call was Fenced or Unknown.
- files: `rust/crates/log/src/seat_writer.rs` (`SeatWriter::{append, roll, forget, settled, needs_reseal, unfenced, observed}`, `Stand`), `rust/crates/log/src/segment_log.rs` (`SegmentLog::{fresh_head, page, drop_covered}`), `rust/crates/db/src/multi/seat.rs` (`SeatLifecycle::roll`, `Roll`, `seat_version`), `rust/crates/cell/src/lifecycle/wake.rs` (`CellLifecycle::{reseal, reseal_reopening, resealing}`: the writer tick's and the append error's roll), `rust/crates/host/src/agent.rs` (`Agent::reseal`, `NodeWriter::roll`), `rust/crates/db/src/multi/fork.rs` (`Forks::fork_root`'s rolled cut), `rust/crates/db/src/multi/fresh.rs` (`SeatLifecycle::confirm_cut`), `rust/crates/db/src/multi/park.rs` (`SeatLifecycle::seal_parked`), `rust/crates/db/src/multi/adapter_submit.rs` (`SeatLifecycle::adapter_handoff`); the CAS and key order it relies on: Logkeeper `src/log/heads/seal.rs` (`seal_steps`, `prepare` before the register CAS) and `src/log/writer_host.rs` (`reseal_handle`).
- obligation: (1) the in-writer switch goes through the same head CAS and the same `K_S`-before-CAS rule as every other roll: `SeatWriter::roll` installs a fresh capability only from `Writer::reseal`'s `Ok`, which is Logkeeper's `seal(Next::Hot)` from the head version naming the old segment, with the fresh `K_S` written create-only before that CAS; the roll writes nothing else to the head, and differs from the self-seal (`SeatLifecycle::withdraw`, `Withdrawn::reseal`) only in not tearing the database down; (2) the append path retries locally only on `Definite(Expired)`, which API-v1 §5.2 guarantees appended nothing, and then exactly once, at the same position, after the roll; every `Unknown`, and every other outcome, is returned unchanged to the caller's keyed retry and settled by the recovered end, never sent again by the seat; (3) an append in flight across a roll is never lost and never applied twice: the roll takes the capability only once every call holding it has returned, appends that wait behind it go to the fresh segment, the old segment joins the stand's tail so reads reach every record the roll's fence recovered, and a cut of the fresh segment found while the roll is in flight is read after the roll publishes, never as the writer fenced; (4) the capability is in one place: `held` holds at most one, and a roll puts back exactly the old one on a refusal decided before any fence, the fresh one on success, and none otherwise; (5) the stand names the capability's segment whenever `held` holds one, is replaced only under `held`'s write lock by a roll, and a roll's tail is the tail before it plus `from`, so `forget` never resurrects a dropped segment; (6) a seal over the seat (park, adapter handoff) expects the head version that names the seat's segment, read fresh; (7) a fork from the head of a parent that rolled cuts it exactly at the rolled segment's end; (8) a fenced reseal never rolls in place: `SeatLifecycle::roll` rolls only a seat `SeatWriter::unfenced` admits, which is false once any call on its segment was answered `Fenced` or left `Unknown`, or the keepers answer it fenced, and the lifecycle seals every other due writer onward by teardown; the writer tick's lifetime roll and a keeper-loss roll, which fence nothing, roll in place. The prover covers the window after the check: the check passes, a fence of the segment lands, both the roll and the fencer's seal CAS the head from the same version, each with its own fence certificate of the segment authenticating its own recovered end for the same predecessor, and the two ends may differ by positions no append acknowledged; (i) exactly one installs, by the same-version CAS, and when it is the fencer's the roll answers `Roll::Fenced` or `Roll::Lost`, the writer tears down with no retry of the roll in place, and the losing genesis's `K_S` is an ordinary orphan (KS-ORPHAN-v1, Logkeeper's `after_cas(Lost)`); (ii) whichever installs, its recovered end includes every append acknowledged before the fence, by quorum intersection, and none is sent again; an unacknowledged position may survive in it or not, and an append that left one returned `Unknown`, which the roll's re-check under the write lock refuses `Fenced`, so the writer tears down.
- binding follow-up: Rebind the database excerpts in `verification/rtdb/shells/seat-roll.json` to `SeatLifecycle` and the call from `Forks::fork_root`, including the seat state fields used by the adapter handoff.
- maps-to: `dev/doc/db.allium` `WriterOpensOnWonHead`, `WriterCoversRolledSegments`, `ForkReincarnatesCatalog`; `allium/rtdb-multi.allium` placement sentence (a roll of the same writer on the same node continues its placement); e2e `an_append_in_flight_while_a_fork_rolls_the_parent_is_never_lost`, `concurrent_appends_while_a_fork_rolls_the_parent_each_land_exactly_once`, `a_fork_rolls_its_parent_in_place_and_the_parent_keeps_its_writer`.
- mutation-controls: the switch skips the CAS (`roll` publishes a fresh stand and keeps the old capability without calling `Writer::reseal`); `K_S` is written after the CAS (`prepare` moved after the register CAS in `seal_steps`); an `Unknown` is retried locally (`SeatWriter::append` retrying on `WriteError::Unknown(_)` as on `Expired`); `roll` taking `held` for reading rather than writing; a roll's tail built from the stand read before the reseal rather than the one published at the swap; `fork_root` cutting a rolled parent at its head rather than at the rolled end; a fenced reseal rolls in place (`MultiDatabase::roll` skipping the `unfenced` check, or `observed` not marking a `Fenced` or `Unknown` answer); a lost CAS retries the in-place roll (`SeatWriter::roll` not marking `HeadMoved`, or `MultiDatabase::roll` rolling again on it); `SeatWriter::roll` not re-reading `fence_seen` once it holds the write lock — each must fail.

## P25 Multi recovery bindings

- status: written e70a76bbc5
- The active areas are `verification/verus/fold/` and `verification/verus/reclaim_kernel/`, together with `RTDB.Recovery.MultiBindings` and `verification/rtdb/shells/multi-replay.json`.
- Check admission against the exact won head and its recovered prefix, including authenticated pages and fold digests, exact overlap, application before receipt, and settlement before a root cut.
- Run the registered controls for the active areas and the Multi replay shell.
- The Classic term, fence and barrier obligations are archived with their [Verus area](https://github.com/bijectionhq/rtdb/tree/96296767365ab708ee9aabcc1997f8b472591853/verification/verus/replica_admission) and [Lean link](https://github.com/bijectionhq/rtdb/tree/96296767365ab708ee9aabcc1997f8b472591853/verification/rtdb/link/areas/replica_admission).

## P26 Rebind ordinary Store effect projections after the bounded cutover

- status: written 45374d65c9
- files: `verification/lean/ordinary_store_selection.py`, `ordinary_store_bound_supply.py`, `ordinary_store_stamp.py`, `ordered_effect_composition.py`, and `ordinary_stamped_held_composition.py` still select the old branch-scoped resolver, candidate operations, and replay checks.
  The current owners include `rust/crates/tx/src/transact/store_resolve.rs` (`resolve_store`), `rust/crates/tx/src/transact/candidate.rs` (`Candidate::execute`), `rust/crates/index/src/store.rs` (`StoreView`), and `rust/crates/index/src/visibility.rs` (`visible_version`).
- obligation: rebind the source projections to the bounded resolver, effect publication and held read paths.
  Check that stamp substitution and same-key bound staging preserve the selected write order, and that replay and held reads observe the exact effects at their admitted cut.
  Keep the historical BranchIndex and mixed original receipt projections pinned to the source revisions their evidence cites.
- mutation-controls: rebind the existing controls for put and delete order, staged counter reads, stamp offsets, and exact replay cuts to the current owners.

## P27 The release of a declared loss's roots

- status: written b61605fd27
- claimed: codex-rtdb 2026-12-04T17:05:24+01:00
- proof: the loss release uses the nonfinal disposal origin rule, and a marked retry runs deregistration before collection, keeping the pins a child still needs.
- proof: The released loss enters the disposal sweep only after both its child list and its open edges are empty.
  A release retried after collection finished has no edits.
- question: `CellLifecycle` can declare a loss from the birth basis before the lost database cuts a root.
  In that case `current_roots` attributes an inherited fork root to its parent, and `settle_records` tests only roots whose owner is the lost database before settling `DISPOSED_AT`.
  Can an ordinary `collect_db` pass for the lost database settle the record between its creation and `loss-released`, or is there a separate fence for that interleaving?
- answered: (3) the origin filter is right. Releasing a lost D's roots is not the lineage's last disposal: its successor D′ lives, and the destroys D′ owes keep their evidence in D′, so the release waits, as a disposal that leaves a member live does, only on the destroys D originated; the lineage's final disposal still waits family-wide. The law text in `dev/doc/gc.allium` `ReleaseLostRoots` and clause (3) below now state disposal's origin rule; the code is right.
- answered: (4) yes: a retry after `loss-released` reruns `finish_disposal`, which is idempotent, before `collect_db`, so the release resumes at every step: before the marker it repeats whole and finds its record written, after it it deregisters the missed live entries. Fixed in the source (`Reclamation::release_lost`).
- answered: A fresh `End { cause: Lost { .. } }` fences ordinary collection until `loss-released` is present. A pass that read an earlier head defers if its retirement snapshot already contains `DISPOSED_AT` and the marker is absent.
- proof: Both fences precede settlement, which uses the same retirement snapshot checked for the final record.
  A checked drop can also authorize release when the loss names the dropped successor.
  The last child's disposal retries a released or disposed predecessor that still has work before removing the child's manifest.
- files: `rust/crates/db/src/log_ended.rs` (`LostEnd::checked`, `Ended`), `rust/crates/erasure/src/passes/collection.rs` (`Reclamation::{release_lost, release, lost_predecessor, discharge_before_disposal, settle_records, collect_orphans}`, `SuccessorRooted::read`, `current_roots`, `released`), `rust/crates/erasure/src/passes/erasure/plan.rs` (`ErasePlan::resolve_before_disposal`); callers for context: `rust/crates/host/src/agent.rs` (`NodeStorage::collect`, `Agent::lost_end`).
- obligation: (1) no object reachable from a live root is deleted: after `release_lost`, every key the final `RetirementRecord` retires is deleted only once no root the lost database owns is current (its pins, open edges and its fork children's birth roots included) and no current root of another lineage member reaches it, so everything the successor or another fork reads at any cut it can still read stays; (2) the release needs both witnesses: it writes the record, the `loss-released` marker or a deregistration only after `LostEnd::checked` accepted an `End { cause: Lost { successor: Some(s) } }` and `SuccessorRooted::read` found a registered root of `s`'s own or a checked drop named that same successor, and refuses `rtdb.multi/loss-successor-unrooted` with nothing written otherwise; (3) the release defers while owed: while the lost database owes a custody destroy it originated (disposal's origin rule: its successor lives, so the release is never the lineage's final disposal, which still waits on every destroy of the family), or a predicate erase scoped to it has no complete resolution, it writes nothing and refuses `rtdb.multi/disposal-awaits-destroy` or `rtdb.multi/disposal-awaits-resolution`, raising the disposal's incident within `DEADLINE_MARGIN`; (4) the final record cannot settle before the marker, so a release that stops part-way repeats whole.
- maps-to: `dev/doc/gc.allium` `ReleaseLostRoots`, `CollectionPass` (current roots of a released member); `allium/rtdb-multi.allium` declared-loss sentence after the disposal witness.
- mutation-controls: a prefix sweep (`release` deleting everything under `~objects/<lost>`, `catalog/<lost>` or `db/<lost>`; must fail `a_released_lost_database_loses_the_files_only_it_reached_and_its_successor_reads_its_birth_cut`); a release without the successor's root (`release_lost` skipping `SuccessorRooted::read`; must fail the same test's `LOSS_SUCCESSOR_UNROOTED` assertion); a release while owed (`release_lost` skipping `discharge_before_disposal` or `resolve_before_disposal`; must fail `a_release_whose_family_owes_a_destroy_releases_nothing_and_defers` and `a_release_that_cannot_resolve_a_predicate_erase_scoped_to_the_lost_database_keeps_its_roots`) — each must fail.

## P29 Head evidence: the seal chain's continuity and its equivocation evidence

- status: written 7b0d56bd68
- claimed: codex-rtdb 2026-12-04T17:10:11+01:00
- clause (5) status: written c57f01e53d
- clause (5) claimed: codex-rtdb 2026-12-04T23:41:08+01:00
- proof: Typed custody evidence preserves the inline Exact writer anchor.
  A verified FenceBacked cut binds the database, header, epoch, through and chain, and the typed batch projection refuses it.
  The create-only evidence register keeps the same evidence when the terminal state becomes Dropped.
  See SEALREC-v1 for the public post-drop replay blocker.
- proof: the exact reply binds the batch's half-open span, a verified honest chain extends a leaf history, and divergent span paths expose a conflicting pair.
  The shell binds the first predecessor, authenticated segment identity, genuine reseals and the keeper path's link checks.
- Registration recovery source only.
  `Due.Report.Repair.{registered_restored,restored_in_window,empty_queue_misses_registration,restored_claim_survives}` separates directory coverage, fresh selection and generation settlement.
  Provider coverage, route service, polling and the exact Rust scheduling correspondence remain assumptions.
- Interrupted drop source only. `Reclaim.Residual.interrupted_reopen` connects a primary-only observation through the original generation's follow to a post-crash lease wait.
  `lease_selection` and `three_bypasses_suffice` bound selection after durable prefix rotation.
  `CollectionWindow.scan` combines restoration or a standing arm with the current ready suffix and inherited standby.
  `LeaseScan.attempt` uses `firstPolls_eq` to derive dispatch from the probe prefix and fixed budget independently of follow returns.
  `IdleWake.selected_db` uses finite post-landing directory reads and FIFO admission.
  `IdleWindow.attempt` consumes `Sweep.primary_coverage` across effective shared pages, including ambiguous landings after child polls, or one worker’s local frontier.
  Neither lane carries unused service credit across replacement.
  `joint_retirement_progress` uses KeyHome `Run.{lag_limit,lag_intervals,quiet_secondary}` to bound stale copies from the primary history or consume tighter observed interference.
  `readyBatch_mem` and `drain_work` project post-scan ready chunks, with at most 17 witnessed batches even when the final join hangs.
  A blocked later probe can still withhold the first chunk.
  `delivered_recovery` separates the first matching lease comparison from its return after the earlier conflicts.
  `lease_window_match` and `delivered_recovery` project the bounded tagged update and separate a durable deadline from the later keeper lower bound.
  `retired_key_leases_merge_prune_and_bound_entries` distinguishes a shorter retry, stale publication after extension and a new pending hold at equality.
  `sixteen_failed_secondary_follows_cannot_starve_the_seventeenth_after_restart` covers the blocked prefix and subsequent witnessed settlement.
  `residual_lease_reopens_by_identity_after_the_key_leaves_both_listings` covers an outage and a lost follow reply.
  Exact correspondence of storage tags, scheduling, recovery history and clock evidence remains owed.
- status (restorable floor and annex-bound reclamation): written 33b11da15d
- status (inherited floor in Heads and restore admissibility): written 6e920c5905
- status (inherited floor evidence after pool adoption and archive collection): written f668980b09
- claimed (inherited floor evidence after pool adoption and archive collection): codex-rtdb 2026-12-05T09:46:08+01:00
- answered: A pool move carries its floor evidence in the destination head's create.
  An inherited fork carries the parent cut, filter digest and the child's Exact singleton birth seal, and an inherited loss carries the surviving cut and basis checked against the predecessor's lost End before the successor could serve.
  Adoption validates the carried evidence against the moved cut and refuses an inherited floor with empty evidence.
  A completed raise takes precedence and its annex is installed atomically with the destination head.
  Scoped Heads and Rewind use the destination observation for inherited evidence.
- answered: An archived segment is collectable exactly when its last batch ends strictly below the restorable floor committed by the head annex CAS, or on disposal.
  The rule applies to the birth pack while the independently retained fork birth in the scoped head continues to authenticate the inherited cut.
- proof follow-up: Bind `AdoptedHead::verify` and the create-only put in `ScopedHeadRegisters::put` to the carried annex and the destination, version and position.
  Mutation control replaces `let birth = encode_with_birth(next.version.0, adoption.cut, &next.bytes(), birth, next.version);` with `let birth = encode_with_birth(next.version.0, adoption.cut, &next.bytes(), BirthEvidence::default(), next.version);`.
  The mutated destination must fail the requirement to answer Heads and Rewind at the inherited fork cut after the source head is unavailable.
  Bind `HeadObservation::checked_loss_basis` to the destination observation, with `DatabaseLog::record_declared_loss` checking the old End before the successor name binds.
  Replace the birth-pack exemptions in the reverse-birth proof with independence of the scoped birth proof from pack collection at the floor or on disposal.
  The shell mutation fixtures for terminal adoption and birth-pack collection must target the new create and strict archive predicates in `verification/rtdb/shells/{terminal-successor,restorable-floor,reverse-birth}.json`.
- proof: The FORMAT 143 create binds the destination and atomically installs the source annex and verified birth evidence.
  The scoped Heads and Rewind proofs use the same inherited evidence after the source head is unavailable.
  A declared-loss publication binds the surviving basis to the predecessor's checked End before binding the successor name.
  Archive collection uses the committed annex's strict cutoff, and collecting the birth pack leaves the scoped birth proof intact.
- proof follow-up: Replace the SEALREC receipt-hour sweep obligation in the P29 kept-retry proof with `an archived segment is collectable exactly when its last batch ends strictly below the restorable floor committed by the head annex CAS, or on disposal`.
  Require both awake and parked floor-based deletions to consume the `Versioned<Head>` returned by the completed annex CAS, or a linearizable read confirming that the floor already committed.
  Bind the deletion's database and cutoff to that observation's annex and keep the restore basis and evidence at the inclusive floor.
  Mutation control must issue the deletion before the raise CAS returns and demonstrate that the ordering obligation rejects it.
  Add `for every successful Heads answer, every restore at or above its reported floor is admissible by the floor and every restore below it is refused at that observation`.
  The floor starts at the authenticated fork cut or the declared-loss basis until a completed raise replaces it.
  Replace `every nonzero surviving cut in a rewind is covered by an Exact seal of its own batch` with `an ordinary nonzero cut is covered by its original Exact batch; an inherited fork cut is authenticated by the child's Exact singleton birth opening; an inherited declared-loss cut is authenticated by the surviving prefix and the predecessor's checked lost End`.
  Require a rewind to the inherited boundary to preserve the birth selection and monotone erasure state, including after child writes and the park needed to stage the rewind.
  In `rust/crates/writer/src/multi/fork.rs`, replace `return Ok(RestorableFloor::default());` in the inherited-boundary branch of `project_floor` with `position = head.meta.lineage().birth_edge().unwrap().predecessor.through.0.saturating_add(1);` and demonstrate that parking can retire an otherwise admissible inherited cut.
  Require the retry receipt to bind the same cut proof as the first, Exact-sealed Restored record before the successor becomes visible.
  Mutation control must report an absent floor for an inherited basis and demonstrate that the Heads obligation rejects it.
  In `rust/crates/adapter-server/src/heads.rs`, replace `restorable_floor: Some(floor),` with `restorable_floor: if matches!(&floor.evidence, Some(proto::restorable_floor::Evidence::ForkBirth(_) | proto::restorable_floor::Evidence::DeclaredLoss(_))) { None } else { Some(floor) },`.
  Replace the per-retry object winner premise with `the authenticated folded receipt supplies the original batch position, and the keeper or immutable pack yields that position's original signed span`.
  Replace `the head version changes only on a seal` in the head-publication model with `a seal carries the annex forward, and an annex-only CAS advances the version while preserving the writer epoch, cut and feed tail`.
  Replace `the parked epoch is the terminal head version minus one` in the terminal evidence obligation with `the kept parked receipt names an earlier epoch and verifies the exact checkpoint carried by the terminal head`.
- question: `validate::custody_seal` checks an inline seal's kind, decoding, span and cut, but does not call `seal_evidence::verify`; changing only the signature bytes can leave validation successful.
  Is clause (5) conditioned on a receipt produced by the writer, with cryptographic verification at the consumer, or must the adapter validator reject a bad signature itself?
- answered: `validate::custody_seal` calls `seal_evidence::verify` on the inlined genesis and batch seal and checks that the verified batch holds the cut before an erase, terminal seal or fork receipt can carry it.
- proof: An attached custody seal verifies under its own genesis and binds the cut to the signed half-open batch span.
  The shell control rejects bypassing signature verification even when the raw batch still holds the cut.
- question: Can terminal recovery use the parked seal when completing another request's `Deciding` record?
  If the original terminal attempt reached `End` and stopped before `keep_seal`, `settle_other` calls `keep_seal` with no parked evidence and can publish `Sealed` without it after the parked segment has been dropped.
- answered: Terminal recovery looks up the parked or committed checkpoint seal at the ended head's cut, keeps the exact seal for the existing decision, and only then publishes `Sealed`. A missing exact seal returns retryable `rtdb/terminal-unsealed` and leaves the register in `Deciding`.
- source: matches `17084dbed5` in `rust/crates/cell/src/lifecycle/terminal/order.rs:93` after the writer split.
- proof: Recovery by a competing request leaves the decision pending unless the replayed end equals the original cut and a verified exact seal of that cut is kept.
  The controls bypass the checked write, remove the signature check, or treat a storage conflict as evidence without reading back the winner.
- question: Should the original request's ordered retry enforce the same rule as a competing request?
  `Begin::Resume` enters the ordinary sealed arm, which discards the boolean from `keep_seal`. At a positive cut with a missing exact seal it can still publish `Sealed` after recovering a prior `End`.
  An empty or fence-only first seal can also have no batch evidence by design.
- answered: (c7, 2026-12-04) Both ordered paths use `settle_sealed`; cut zero needs genesis only, a missing Exact seal at a positive cut leaves `Deciding` and uses bounded lifecycle retries, and a fence-only empty continuation refuses definitely until Logkeeper supports a successor-signed continuation seal.
- proof: Both paths share the verified evidence check and settle only the requested cut.
  Genesis alone suffices at zero.
  An empty fence-only continuation at a positive cut produces the definite refusal, while other missing positive-cut evidence leaves the decision pending.
- proof follow-up: In `verification/rtdb/shell_gate.py::test_terminal_recovery_checks_exact_kept_evidence`, replace the `guard` assignment and its first mutation tuple with `guard = "if at != Lsn(0) && !keep_seal(registers, cell, log, decision, parked).await? {"` and `("terminal settlement requires exact evidence except for an empty log", guard, guard.replace("!keep_seal(registers, cell, log, decision, parked).await?", "false"))`.
  Add a mutation to the same test for `("the original decider checks the cut and uses the shared settlement", "settle_sealed(registers, cell, log, &deciding, &decision, parked).await?;", "settle(registers, cell, db, &deciding, deciding.value.sealed()).await?;")`.
- answered: a reseal at the same end must carry the original batch's `previous` (Logkeeper `law::reseal_admission`, `BatchSeal::reseals`, 4e8d9684..f446d21a). Keepers refuse `Equivocated{held}`, but can't once the original is trimmed, so every RTDB client-side chain verifier (`rtdb_adapter::seal_evidence`, the NodeHeads `seals_after` walk) applies `BatchSeal::reseals`; a reseal with a different `previous` is equivocation. The clause quantifies over histories whose reseals keep their `previous`. The fix lands with the HEADS-v1 re-pin.
- files: `rust/crates/log/src/segment_continuity.rs` (`SegmentContinuation::continuation_of`), `rust/crates/types/src/writer_seal.rs` (`VerifiedSeal` and `BatchEnd::reaches`), `rust/crates/adapter-protocol/src/fields.rs` (`sealed` and `seal_kind`), and the call sites in `cell/src/{pool_watch,seal_history,lifecycle/quarantine}.rs` and `fold/src/durable_roots/recovery.rs`.
- obligation: model a segment's history as a leaf sequence, its chain as the `chain_link` fold from `chain_base(segment)`, and a writer as honest when each seal it signs has `chain = fold(previous, its batch's leaves)` and `previous` the chain at the batch end before it. (1) A path is sound: if `from.reaches(path, target)` holds over verified seals of an honest writer, then `target.last >= from.last` and target's history extends from's, so there is a leaf sequence `L` with `fold(from.chain, L) = target.chain`. (2) A fork is evident: for two seal sequences of one segment, each linked from `BatchEnd::genesis` by `reaches`, whose final batch ends lie on no common path, some pair of their seals satisfies `equivocates_with` — equal `last` with different `chain`, or equal `previous` with different `chain` — and no two seals on one path do. (3) A roll links: `s.continuation_of(p, held, verifier) = Ok(end)` for a segment predecessor implies `s.base = end.last + 1`, and `end` is either the end of a seal that verifies under `p` or `BatchEnd::genesis(p)`. (4) The two kinds: a covering seal admitted for a cut at `c` (`validate::sealed`, `SealKind::Covering`) has `last >= c`, so its history holds the cut only through a path as in (1); an exact one has `previous_last < c <= last` (`BatchSeal::holds`), so it binds the batch holding the cut with no path, and `validate::seal_kind` never admits a covering or absent seal where exact was asked.
- proof follow-up (W2a): In `verification/rtdb/RTDB/Serve/SealEvidence.lean`, find `def continues` and `theorem a_roll_continues_the_verified_final_seal_or_the_genesis`.
  Preserve the existing endpoint lemma as the segment-roll projection.
  Require that every continuity decision calls `continuation_of`.
  Add an admission theorem whose segment-roll case additionally requires the exact predecessor identifier, base and roster, a verified quorum for the same end and chain, and `reseals` for a held final batch.
  Give the parked-checkpoint case its own sealed-checkpoint premise and prove equality with the held end without inferring batch coverage from the fence.
- status (unified segment continuity): written 31a0c16ebd
- claimed (unified segment continuity): codex-rtdb 2026-12-05T09:30:47+01:00
- proof: The shared `SegmentGenesis::continuation_of` check binds the segment roll to its authenticated predecessor and to the final batch's signed span and root when a held batch is supplied.
  The checkpoint arm binds the sealed checkpoint to the held header, end and masking mark.
  The shells bind both fold recovery paths, seal history, both quarantine acceptance paths and the pool watch cursor to the shared decision.
- obligation (5), SEALREC-v1: Every writer-signed custody anchor is an Exact seal that inlines its segment genesis, so `decode(evidence, None)` and `verify` suffice to check that the batch holds the cut.
  Erase, revocation and fork receipts use Exact writer anchors.
  A terminal receipt at a positive cut uses Exact evidence or, for the certified end of an empty continuation, FenceBacked evidence.
  The FenceBacked arm carries the parked Sealed checkpoint and its signing members' cell-CA certificate chains.
  An offline check under trusted keeper identities binds the checkpoint and its segment header to the receipt's database, the parked epoch to the decision's epoch, and the checkpoint's through and chain to the settled cut and chain.
  FenceBacked evidence authenticates the fenced end and has no batch coverage.
  At cut zero the terminal receipt needs no batch evidence.
  The terminal decision keeps the verified evidence create-only at `terminal-seal/<cell>/<db>` before its register records `Sealed` (`cell::lifecycle::terminal::order::keep_seal`).
  An ordered retry or replay returns the same kept bytes, including after a drop.
  A fork keeps its evidence in the retry record.
  A park retains the available Exact seal with its genesis or the checked FenceBacked checkpoint at `parked-seal/<cell>/<db>` before the segment drops.
  A terminal seal can use the parked evidence, and a fork at the parked cut can use its Exact seal.
  An older cut inside a dropped segment or a fence-only checkpoint can lack the Exact seal a fork requires.
  An Exact submit or committing erase ends its own batch and keeps the seal beside the receipt before the first answer, so SealUnavailable is reserved for a retry.
  A retry reads the kept seal first, and if the first attempt stopped before keeping it, retrieves its batch's seal from the writer or keepers while they still hold it.
  The kept submit seal is swept once every receipt of its hour has expired or its database is disposed.
- maps-to: `allium/rtdb-multi.allium` `HeadEvidenceIsTheWritersOwnSeal`; `rust/proto/rtdb.adapter.v1.proto` `SealEvidence` comment.
- mutation-controls (W2a): In `rust/crates/log/src/segment_continuity.rs`, change the fence check's `.ok() != Some((end.last, end.chain, true))` to `.ok().map(|(last, chain, _)| (last, chain)) != Some((end.last, end.chain))`.
  `fold_recovery_refuses_a_continuation_without_a_quorum_fence` must fail when that mutation lets recovery accept the signed end and chain with one keeper reply.
  Change `if members != &prior.members {` to `if false && members != &prior.members {`.
  `pool_watch_refuses_a_roll_with_a_different_predecessor_roster` must fail when that mutation lets the watch accept a successor that names a different zone in the predecessor's roster.
- mutation-controls: `adapter_seal` re-signing on a resend instead of answering the kept seal (must fail `a_resend_after_its_batch_left_the_writers_segment_answers_the_same_exact_seal`); `sweep_kept_seals` deleting an hour whose receipts are still retained (`last_expired_hour` off by one) (must fail `a_kept_seal_is_swept_once_its_receipt_has_expired`); `validate::erase_recorded` admitting a covering seal, or an exact one without its genesis (must fail `a_custody_receipt_carries_only_an_exact_seal_with_its_genesis_inlined`; a fence-end seal is not representable); `verbs::SubmitSession::submit` stripping an exact seal's genesis (must fail `an_exact_seal_in_a_submit_exchange_always_inlines_its_genesis`); `validate::sealed` admitting an exact seal with `last > c` (must fail `a_read_asking_for_an_exact_seal_gets_the_seal_of_its_cuts_batch_and_the_default_stays_covering`); `seal_kind` admitting a covering seal for an exact ask (must fail `a_submit_asking_for_an_exact_seal_gets_the_seal_of_its_own_batch`); `reaches` accepting a seal whose `previous` is not the chain before it, or a same-end seal `BatchSeal::reseals` refuses (must fail `a_reseal_of_the_same_batch_end_under_another_previous_is_equivocation`), or (must fail `an_equivocating_seal_is_detectable`'s forked-path assertion); `equivocates_with` dropping its equal-`previous` arm (must fail the rewritten-history assertion of the same test); `continues` skipping the final seal's verification or its `(end, chain)` match (must fail `a_roll_that_names_another_end_than_its_predecessors_final_seal_is_refused`) — each must fail.

## P30 A dropped database's unfinished disposal pages before its deadline

- status: written bae4855962
- claimed: codex-rtdb 2026-12-04T17:11:44+01:00
- proof: `44082f811e` covers the recorded deadline and disposal judgement when it can be read.
  The remaining laws and shell controls bind unreadable-register paging on every unfinished outcome and preserve the original disposal result.
- answered: page conservatively: a `dropped/` register that cannot be read during an unfinished disposal pages as the no-witness branch does, never warn-and-continue. Fixed in the source: `Collector::page_unfinished_drop` takes `unreadable_by: Option<Timestamp>` and pages on `None`, `Agent::page_unfinished_drop` passes `None` on a read error, and `DropUnreadableLate` carries the optional deadline; clause (3) now reads "or no witness can judge it, or its register cannot be read". Owed on the proof lane: the `drop-deadline.json` shell rules over the old `page_unfinished_drop` text.
- files: `rust/crates/cell/src/lifecycle/drop.rs` (`CellLifecycle::{end, record_drop}`), `rust/crates/cell/src/lifecycle/create.rs` (`CellLifecycle::end_unbound`), `rust/crates/directory/src/registers/dropped.rs` (`DropRegisters::record_drop`), `rust/crates/host/src/agent.rs` (`Agent::{dispose_until, page_unfinished_drop}`), `rust/crates/cell/src/lifecycle_directory/serve.rs` (`CellLifecycle::drop_database`), `rust/crates/erasure/src/passes/collector.rs` (`Collector::page_unfinished_drop`), `rust/crates/erasure/src/passes/erasure.rs` (`within_margin`, `ErasureIncident::DropUnreadableLate`); callers for context: `rust/crates/cell/src/timers.rs` (`DueKind::Dispose`).
- obligation: (1) every act that seals a drop's `End`, and every `unbound` timer that ends a head, records `dropped/<pool>/<db>` before its seal, create-only, at a witnessed lower bound plus `LEGAL_ERASURE_BOUND`, so the first drop's deadline stands; (2) the `Dropped` and `ErasureProof` the lifecycle API answers carry exactly that record's deadline; (3) every disposal pass a `dispose` timer runs that does not answer the disposal gone judges that deadline with `within_margin`, raising `DropUnreadableLate` exactly where a fresh keeper witness's upper bound is within `DEADLINE_MARGIN` of it, or no witness can judge it, or its register cannot be read, and never where the pass answered gone; (4) the judgement wakes no database and changes nothing the pass returns.
- maps-to: `allium/rtdb-multi.allium` `DroppedDatabaseIsPagedBeforeItsDeadline`
- mutation-controls: the record written after the seal; a later drop's record replacing the first; an operator's or a timer's drop that records nothing; a `Dropped` computed from the retry record; `dispose_until` paging only on `Remaining` and not on a deferral or a failure; paging on a pass that answered gone; `page_unfinished_drop` paging clear of the margin, or never paging — each must fail.
- bounded-time callers: the record takes the witness's lower bound, so widening only makes the deadline earlier; `within_margin` pages by the widened upper bound, so widening only pages earlier.

## P31 Retire bindings for owned transactions and world replay

- status: written 55a5d21041
- files: The Verus registrations for `direct_archive_plan`, `owned_change_group`, `owned_flight_decision`, `prepared_landing_basis`, `retained_control_position`, `system_time` and `temporal_admission` mounted or included deleted hosted replay, feed, Flight decision and prepared landing code.
  The harnesses and laws remain at their original paths.
  The parent of the deletion commit holds the last registration for each area.
- obligation: Retire the laws and mutation controls for the removed interfaces.
  Rebind the surviving clock and temporal laws to the funded writer and the durable range validator before restoring the two mixed registrations.
  Record the retired held-path and held-row shell excerpts with the removed interfaces.
- maps-to: `dev/doc/tx.allium`, `dev/doc/db.allium` and `allium/live-index.allium`.
- Placed write materialization (codex-nodeslim): rebind the funded-clock shell to the resolver's `WriterBatch::materialize` claim footprint and the node's authority seal.
  The original cut still determines the read evidence passed into the append.
  The first-attempt read flag now follows `OpenWrite::resolve_first` in session.

## P32 A disposal's tombstone goes last, and only once nothing reads it

- status: written 4484a38340
- claimed: codex-rtdb 2026-12-04T17:14:18+01:00
- proof: the tombstone witnesses an earlier retirement record, a present child link or pin prevents forgetting, and the absence and ended-head decisions preserve a finished disposal.
- question: a child disposal can stop after `lineage::remove` but before `forget_child`.
  On retry `lineage()` decodes the missing manifest as `Lineage::default()` and `forget_ended` takes the founder arm, with no parent from which to remove the child.
  Where is the parent recovered after that crash?
- answered: Disposal calls idempotent `forget_child` before idempotent `lineage::remove`. The tombstone names the parent across a retry after either the manifest or birth record has gone.
- question: `finish_disposal` can stop after `deregister_roots` and before `forget_left_child`.
  Its retry reads the new registry, so it no longer has the removed pins to identify the children whose tombstones remain.
  Can the child timer already have settled after `dispose_pass` returned `Gone` with its tombstone pinned, and what durable work retries the tombstone deletion in that case?
- answered: The parent publishes a release record for each child before deregistering its pin. `finish_disposal` replays the records even with an empty registry, so a child whose timer settled while pinned still gets its tombstone collected.
- question: `Family::refresh` obtains a materialized `lineage::tree` before reading each member's tombstone.
  Can it resume with a member from that tree after another pass has unlinked it and collected its tombstone, and where does the deleting reader revalidate membership or pin state in that interleaving?
- answered: Tombstone deletion is conditional on the version the deleting reader observed and the membership and pin checks it revalidates before deleting (c7, 2026-12-04).
  `BranchProbes::outgoing` uses each reverse reference only while the child still has its birth record.
  The deleting reader uses the observed immutable key as the version precondition, so a missing version is skipped and a replacement under a new key survives.
- proof: Tombstone versions retain the parent and outlast lineage unlink and birth removal.
  A deleting pass revalidates the parent link, manifest, birth and registry and removes only versions it observed.
  Pin release intents precede deregistration and replay by child from storage.
  Disposal forgets the child’s birth and releases its reverse reference only with no remaining child or open edge.
  The drop timer also checks for a remaining tombstone after a completed file sweep.
- files: `rust/crates/db/src/domain.rs` (`DisposalTombstone`, `forget_left_child`), `rust/crates/erasure/src/passes/collector.rs` (`Collector::dispose`), `rust/crates/erasure/src/passes/collection.rs` (`Disposal`, `disposal`, `Reclamation::{record_disposal, collect_db, collect_disposed, dispose_pass, forget_ended, finish_disposal}`), `rust/crates/erasure/src/passes/erasure/plan.rs` (`ErasePlan::unresolved_issuer`); callers for context: `rust/crates/cell/src/lifecycle/create.rs` (`CellLifecycle::unclaimed`), `rust/crates/cell/src/timers.rs` (`Runner::backstop_disposal`, `DueKind::Dispose`).
- obligation: (1) record before tombstone: in every reachable store state, `disposed/<d>` present implies the disposal's `RetirementRecord` at `DISPOSED_AT` was written, so no pass recomputes it after a page it names is deleted; (2) the tombstone goes last: `disposed/<d>` is deleted only when `d`'s lineage manifest and birth record are gone, `d` is not among its parent's children, no registry of its parent pins `d`, and for a founder after `families.destroy(d)` returned; (3) no live reader loses it: every pass that reads `disposed(d)` to decide a deletion (`Reachability::refresh`, `BranchProbes::outgoing`, `ends_its_family`, `sweep_disposed`, `forget_ended`'s parent step, `finish_disposal`, `outside_reach`) reads it only for a database that is a lineage member or pinned, so it never reads a deleted tombstone as undisposed; (4) a pin is never stranded: a registered pin whose child's tombstone is kept is released by `finish_disposal`, which then deletes the tombstone, and no pin of a child whose tombstone has gone stays registered; (5) a finished disposal stays finished: for an id with a `LogEnded`, `Disposal::Absent` makes `Collector::dispose` write nothing and `collect_disposed` answer `Gone`, and `collect_db` and `unresolved_issuer` act on nothing, so a stray timer never re-creates a tombstone or retries forever; (6) no id is re-born: a claimed create of an id whose tombstone has gone is refused `PLANNED_ENDED` from its `End` head, which the log never deletes.
- maps-to: `dev/doc/gc.allium` `TombstoneCollection`, `DisposalPass`; `allium/rtdb-multi.allium` `DeregisteredRootsAreGone`, `DeploymentAdministrationIsTheLifecycleApi`.
- mutation-controls: `Collector::dispose` writing the tombstone before `record_disposal` (must fail clause (1) in the model; no unit test can order a crash between them); `forget_ended` deleting the tombstone before `families.destroy` (must fail `the_family_lineage_secret_is_destroyed_with_its_last_member_and_never_created_again` under an injected destroy failure); `forget_left_child` skipping the pin check (must fail `a_disposed_childs_tombstone_stays_while_its_parents_registry_pins_it_and_goes_with_the_pin`); `forget_left_child` skipping the children check (must fail `a_database_reads_as_disposed_once_disposed_while_a_live_fork_child_keeps_it_in_its_lineage` once the parent's own pass runs); `disposal` answering `Absent` without listing the root objects (must fail `a_finished_disposal_leaves_no_tombstone_and_a_repeat_writes_none`'s first dispose), or without reading the release marker (must fail `a_released_lost_database_loses_the_files_only_it_reached_and_its_successor_reads_its_birth_cut`; if it stays green, the proof lane adds a released database whose root objects have all gone); `Collector::dispose` treating `Absent` as `Undisposed` (must fail `a_finished_disposal_leaves_no_tombstone_and_a_repeat_writes_none`); `unclaimed` skipping the head and judging a claim by the tombstone alone (must fail `an_admin_create_under_an_id_whose_database_ended_is_gone`) — each must fail.

## Trie lint cleanup in the verified sort and split

- status: written 3fc92a534f
- claimed: codex-rtdb 2026-12-04T17:25:00+01:00
- proof: grouping still returns the first failed lookup, and the zero-IID mutation now targets its early-return operator.
  The child split takes the grouped page limit and recursion mode, with the original split postcondition and nonempty-child control.
- files: `rust/crates/trie/src/leaf_sort_step.rs` (`sort_rows_by_iid`), `rust/crates/trie/src/partition_step.rs` (`group_base4_rows`) and `rust/crates/trie/src/leaf_split_step.rs` (`split_child`).
- obligation: Recheck `trie_leaf_merge` after the sort switches to early error propagation with `?`.
  When simplifying the match in `group_base4_rows`, update the `iid_partition` mutation `route_unreadable_iid_as_zero` so it still detects routing an unreadable row.
  A failed IID lookup must return the same error at the first unreadable row.
  Group the page limit and recursion mode at `split_child` to clear its arity lint, and update the contract that refers to both parameters.
  Retain the split proof's ordering, path, multiplicity, depth and page-bound guarantees, and keep the nonempty-child mutation effective.
- maps-to: `allium/memory-hash-trie.allium` `BuildSubtree`, `SplitIntoBranch`, `MergeSort` and `Compare`.

## P33 Rebind Store apply laws to the decision input

- status: written d876ed3de2
- claimed: codex-rtdb 2026-12-04T17:26:35+01:00
- proof: the primary, denial, provider, read-conflict and bound-refusal calls now construct the production decision input with their original values.
- files: `rust/crates/tx/src/transact/store_apply.rs` (`StoreApplyInput`, `decide_store_apply`), `verification/verus/store_append_application/laws.rs`, `verification/verus/store_append_application/area.json`.
- obligation: Construct `StoreApplyInput` at each law and provider witness call with the original field values, and re-establish the existing Store apply postcondition and mutation controls.
- maps-to: `dev/doc/rtdb-v1.allium` `StoreAppendRetainedBasis` and `StoreAddressClose`.

## Held-row proof candidate configuration

- status: written 29de6d5bb7
- claimed: codex-rtdb 2026-12-04T17:27:30+01:00
- proof: the named baseline requires the ghost-configured constructor and the selector, and the law uses the constructor's field postcondition at each push.
  A mutation flips the candidate's captured-basis check.
- files: `rust/crates/index/src/visibility/winner.rs` (`event_candidate`) and `verification/verus/hosted_held_visible_rows/laws.rs`.
- obligation: Recheck the `hosted_held_visible_rows` Verus area with the constructor compiled only under `verus_keep_ghost`.
  The proof must still see the constructor's postcondition when it builds row candidates before applying `first_at`.
- maps-to: `allium/live-index.allium` snapshot visibility.

## Guarded append proof after classic log removal

- status: written d958d55b6a
- claimed: codex-rtdb 2026-12-04T17:28:24+01:00
- proof: the placed writer checks the acknowledged append end and takes its keeper-witnessed upper bound.
  Replay uses the first folded witness covering the original position, and equality at the cutoff refuses.
  The classic local sample registration and stale link ownership are retired.
- files: `verification/rtdb/RTDB/Writer/AppendWitness.lean` and `verification/rtdb/shells/append-witness.json`.
- obligation: Review the guarded append timestamp laws against the placed writer's keeper-witnessed time and checked append.
  Bind each surviving law to the placed writer or retire the classic-only proof and its inventory and link entries.
  The standalone Rust source was removed after the Verus mount was retired.

## P34 Rebind folded delta admission to its input

- status: written 9fb28f14b0
- claimed: codex-rtdb 2026-12-04T17:32:25+01:00
- proof: The mounted production input still rejects a delta beyond the base, a substituted base and an unrelated original.
- files: `rust/crates/tx/src/transact/address_close/presence_fold/admission.rs` (`FoldedDeltaAdmission`, `admits_folded_delta`), `verification/verus/erase_kernel/proof.rs`, `verification/verus/erase_kernel/area.json`.
- obligation: Construct `FoldedDeltaAdmission` with the original field values in `a_folded_delta_must_still_belong_to_the_original_base_chain` and retain the `presence_removal_trusts_a_replaced_fold_base` mutation control.
- maps-to: `dev/doc/rtdb-v1.allium` `StoreAddressClose`.

## P35 No commit after a suspension receipt until its resume

- status: written 669ebff4e8
- wave3-epoch: In the P35 serving obligation, replace “and otherwise refuse `Suspended` under a `Suspended` admission, before route reads or writes. Read-only Heads may proceed with that header.” with “refuse `WriterEpochStale` for any other epoch mismatch, and refuse `Suspended` for a matching epoch under a `Suspended` admission. Revalidate each scoped read batch and changes page after taking its snapshot and each head confirmation before answering. Read the suspension register at every scope check. Compare the epoch against the writer seat only while local monotonic elapsed time from send plus the clock-rate drift margin and timer precision is strictly below the quiet window on the same segment, with no observed fence or head movement. Otherwise read Logkeeper’s current head.”
- mutation controls for that replacement: in `rust/crates/store/src/directory/registers/suspension.rs`, replace `writer_epoch != current_epoch || current_epoch == 0` with `current_epoch == 0`; `writer_epoch_mismatch_refuses_reads_retained_reads_range_batches_and_changes` must fail. In `rust/crates/adapter-server/src/adapter.rs`, replace `if delivery.is_some() && let Err(reason) = admitted.bound_scope().await {` with `if let Some(reason) = None::<Reason> {`; `a_read_delayed_past_writer_retirement_returns_gone_without_a_page` must fail.
- claimed: codex-rtdb 2026-12-05T00:57:53+01:00
- proof: A gap ahead of the verified cut and before any breach holds the release cut and selects the verified cut for the retry.
  A nonempty range can release only after the register accepts it, and every scan begins at or above the fence.
  An already recorded breach allows later read segments to drop while the verified prefix stays frozen.
- proof: The register transition preserves the retired epoch floor, clears only at the verified cut and installs a strictly newer epoch.
  The writer admits only erase requests and rejects non-erasure records at append.
  Bound route checks, old-version seal exclusion and exact scan-prefix extension have separate laws and source bindings.
- proof: The cold restore now uses the version observed before the flag read through its re-root CAS.
  The updated writer admits custody revocations and erasure tallies.
  The two scans join at the exact pre-park cut, and a resume applies its own successful reading at the verified cut when the park did not persist it.
- proof: The rolled-segment path leaves unread segments held, and the log bounds drops by both root coverage and the release cut.
  The earliest recorded non-erasure blocks verification and resume while allowing a covered roll to drop its segment.
  The parked-tail drop checks the register update, and rereading an overlapping retained segment extends the verified prefix without a gap.
- question: Can a cold restore bind its admission read to the exact Cold version it re-roots?
  `restore_as` currently checks `require_unsuspended` before taking its turn or reading the head.
  A restore can pause there, then suspend can park and return its receipt, then restore can read that new Cold head and commit a `Restored` re-root.
  The CAS in `db/src/multi/restore.rs` currently uses a fresh head read with no suspension check.
- answered: `8a62612469` pins the cold re-root to the head that `restore_as` reads before `require_unsuspended` under the database turn. `a_cold_restore_rechecks_suspension_after_reading_the_head_under_its_turn` takes the suspension on another node after the head read and checks that restore refuses.
- question: Is clause (4) restricted to database routes?
  Flight parses the epoch header, but dispatches `Heads` and lifecycle verbs before `bound_scope`, and the Allium rule says any call naming an epoch is refused.
- answered: (4) Scope the refusal to writer-authority calls, including reads and changes bound to that authority, and to commits under suspension. Read-only `Heads` may proceed with the epoch header. Handoff, its successor seal and an ordered terminal seal refuse `Suspended`.
- question: Is clause (5) based on contiguous readable records from the register's verified cut regardless of where the writer opened?
  `park_settled` passes the verified cut to `erasures_only_since` without comparing it to the opening head.
  The second source revision still uses the verified cut and explicitly rechecks the suffix after the first read.
  Can an ordinary park durably record its verified prefix before dropping the final segment?
  The current order drops it before the verification CAS. If the task fails or crashes between the two, the next park starts at the old register cut and may see a missing part of the range.
  A crash after `park_cold` drops a rolled segment but before the second read can similarly lose the in-memory proof of the first range.
- answered: In `d919eaa7ed`, the scan starts from the writer's `drop_limit`, and the first park scan is recorded before releasing rolled segments.
- answered: In `286a24a01b`, a suspended park retains its segment if the tail reading did not reach the register.
  The next writer takes it as its tail under either checkpoint evidence.
  It can reread from below the verified head, and the register accepts an overlapping reading through or past that head.
- source: matches `d919eaa7ed` and `286a24a01b` in `rust/crates/cell/src/lifecycle.rs:330` and `rust/crates/cell/src/lifecycle.rs:411` after the writer split.
- question: Clause (6)'s retirement covers the resume park's version, but another node can wake into a suspended epoch above that version between the park and the `Resuming` CAS.
  Does that epoch have to be `Gone` as well, or is fencing it on the next serving seal sufficient?
- answered: (6) `Resuming` retires through the head version observed after the park. A competing suspended epoch visible in that head is `Gone` as soon as the CAS applies; the resumed writer must open above it.
- question: Can `record_reading` distinguish an already covered or blocked reading from one that starts beyond the verified head?
  It returns true when `verified` declines from a gap as well as when no update is needed.
- answered: (design partner, 2026-12-05) In `3d20bf190f`, `record_reading` distinguishes `Reading::Extended`, `Reading::AlreadyCovered` and `Reading::Gap`.
  Only `Extended` and `AlreadyCovered` permit release.
  A gap holds the segments above the verified cut and retries the scan from that cut.
- mutation control: Treat `Gap` as success by replacing `return Ok(Reading::Gap { verified_through: *verified_through });` with `return Ok(Reading::AlreadyCovered);` in `rust/crates/cell/src/lifecycle.rs`.
  `a_reading_above_the_verified_cut_keeps_the_segment_and_retries_from_the_cut` must fail.
- question: Should `WriteView::read_suspended` clamp its `from` to the suspension fence?
  `drop_limit` can start below the fence, as the new DB regression explicitly asserts.
  The scan can then stop at a legitimate pre-fence put and release the segment even though `SuspensionRecord::non_erase` declines to record that position.
- answered: (design partner, 2026-12-05) In `3d20bf190f`, `WriteView::read_suspended` begins at `max(from, fence.position)`.
  Pre-fence puts neither block a scan nor authorize release, and segments below the fence follow the ordinary drop limit.
- mutation control: Remove `.max(fence.position)` from the start calculation in `rust/crates/writer/src/multi/suspension.rs`.
  `a_suspended_writers_reading_names_a_record_that_is_not_erasure_and_its_release_bounds_the_covered_drop` must fail.
- question: What is the retry horizon in clause (7)?
  `suspend_step` returns the receipt in `Suspended`, but after `Resuming` retires the epoch, the same retry key and scope return `Retired`.
  The directory test expects that for `Resumed`, whose resume receipt is itself replaced by the next `Suspending` record.
  `lifecycle_directory::CellLifecycle::decide` answers an already recorded outcome before re-driving the operation, so the question is limited to expiration and to an outcome returned after its retry-record CAS failed.
- answered: (7) A suspend retry with the same scope and key reads the suspension decision even when a lifecycle retry record exists. It replays the receipt in `Suspended` and gets definite `Retired` from `Resuming` onward (`Gone` on the wire).
- source: matches `rust/crates/store/src/directory/registers/suspension.rs:156` and the retry horizon documented in `rust/proto/rtdb.adapter.v1.proto:1119`.
- proof: A matching resume uses the retained lifecycle receipt before driving the request again, or uses the matching suspension register decision while it is retained.
  The scope and resume retry key select the register decision.
- answered: P35 shell mutation driver follow-up in `verification/rtdb/shell_gate.py`, `test_suspension_checks_the_wake_read_and_both_write_guards`: in the `wake` literal, find the consecutive lines `let admission = self.admission(db).await?;` and `match self.seal_me(db, &current).await? {` and insert `            require(admission)?;` between them.
- proof: The head observed before the clearing CAS sets the retirement floor.
  The original suspend request replays its receipt in `Suspended` and is retired when the clearing CAS lands.
  The shell binds the suspend retry to the register decision after key reservation, the ordered terminal seal to the admission under its observed head, and read-only Heads to its evidence route.
- files: `rust/crates/directory/src/registers/suspension.rs` (`SuspensionRecord::{admission, suspend_step, resume_step, suspended, verified, non_erase, resuming, resumed}`), `rust/crates/cell/src/lifecycle/wake.rs` (`wake_locked`, `resealing`, `read_rolled_or_warn`), `rust/crates/cell/src/lifecycle/handoff.rs` (`seal_handoff`), `rust/crates/cell/src/lifecycle.rs` (`admission`, `park_settled`, `read_tail`, `read_rolled`, `record_reading`), `rust/crates/cell/src/lifecycle/suspend.rs` (`CellLifecycle::{suspend, resume, require_unsuspended}`), `rust/crates/cell/src/lifecycle/restore.rs` (`restore_as`), `rust/crates/db/src/multi/suspension.rs` (`require_admitted`, `require_scope`, `require_append_admitted`, `drop_limit`, `release_segments`, `read_suspended`, `unread_segment`, `judge_unread_segment`, `erasures_only_between`, `commits`), `rust/crates/db/src/multi/flush.rs` (`drop_covered_segments`), `rust/crates/log/src/segment_log.rs` (`SegmentLog::drop_covered`), `rust/crates/db/src/multi/pipeline.rs` (`WriteView::admit`, `commit_one`, `commit_group`), `rust/crates/tx/src/log_entry.rs` (`effect_commits_beyond_erasure`, `effects_commit_beyond_erasure`; `Transact::erasure_only` and `ResolvedTransact::writes_beyond_erasure` are deleted, pass E §141), `rust/crates/flight-sql/src/adapter.rs` (`AdapterCall::bound_scope`, `writer_epoch_header`); callers for context: `rust/crates/host/src/agent.rs` (`open_won`), `rust/crates/host/src/lifecycle_api.rs` (`suspend`, `resume`, `read_suspension`).
- obligation: (1) the register's transitions form `none | Resumed → Suspending → Suspended → Suspended (verified or a non-erase record recorded) → Resuming → Resumed` and nothing else, `retired_through` never decreases, `non_erase_at` only moves down and once set blocks `verified` and `resuming`, and `admission` is `Suspended` exactly on `Suspending` and `Suspended`; (2) every seal to `Hot{me}` (wake, failover, handoff seal, teardown reseal) reads the register after the head it seals over and before the seal, and opens its writer under that read's admission, so once the suspend's `Suspended` write lands no writer whose admission is `Serving` holds the database; (3) a writer under a `Suspended` admission appends no `Tx` record whose effects are anything but erases, their size and group tallies, and custody group revocations, and no `HistoryWindow` or `Restored`, by every write route, and every record the database's obligations append passes both checks; (4) writer-authority calls carrying an epoch refuse `Gone` at or below `retired_through`, refuse `WriterEpochStale` for any other epoch mismatch, and refuse `Suspended` for a matching epoch under a `Suspended` admission. Revalidate each scoped read batch and changes page after taking its snapshot and each head confirmation before answering. Read the suspension register at every scope check. Compare the epoch against the writer seat only while local monotonic elapsed time from send plus the clock-rate drift margin and timer precision is strictly below the quiet window on the same segment, with no observed fence or head movement. Otherwise read Logkeeper’s current head. Handoff, its successor seal and an ordered terminal seal require unsuspended admission; (5) a suspended writer drops no segment ending above `drop_limit`, the head through which it read its segments, which only `release_segments` raises and only after `read_suspended` read every record up to it (a record that is not erasure included, its incident raised and its position recorded); every segment it read drops on the schedule a serving writer's does, so no key outlives the drop law; a suspended park drops its parked segment only after the register holds its tail reading, and otherwise the next writer holds that segment as its tail (`parked_undropped`, under either checkpoint evidence), whose log floor puts its `drop_limit` below the segment, so it is read before it drops; `verified` takes any reading from at or below the verified head through or past it; `verified_through` moves only over a contiguous reading from it, so every record in `(fence, verified_through]` commits nothing but erasure; a failed reading holds only the unread segments, retried each tick, and raises `rtdb_erasure_suspended_segment_unread_total` exactly where a witness puts now within `DEADLINE_MARGIN` of the earliest open erase deadline or no witness can judge; (6) `resuming` lands only when `verified_through` is the resume's parked head, or the resume's own park read every record from it, and `non_erase_at` is unset, and retires every epoch through the head version observed before the clearing CAS, and `resumed` names an epoch above it; a recorded `non_erase_at` refuses `rtdb.multi/suspension-non-erase-record` with that position; (7) a suspend under the same retry key and scope replays its receipt in `Suspended` and answers definite `Gone` from `Resuming` onward. A resume under the same retry key and scope answers the same receipt while its decision is retained.
- maps-to: `allium/rtdb-multi.allium` `NoCommitAfterASuspensionReceipt`; `rust/proto/rtdb.adapter.v1.proto` `SuspendRequest`, `ResumeRequest`, `Refusal.Suspended`; `rust/crates/adapter/README.md` suspension paragraphs.
- mutation-controls: a wake that seals `Hot` despite the flag (must fail `a_suspend_parks_the_database_and_a_wake_on_another_node_installs_no_serving_writer`); a write path that does not check the flag (must fail `a_suspended_writer_refuses_every_commit_with_its_scope`); a resume that reuses the old epoch (must fail `a_resume_admits_a_new_epoch_at_the_head_and_retires_the_old_one`); a bound read served while suspended (must fail `while_suspended_a_call_naming_the_writer_epoch_is_suspended_and_an_erase_under_the_erase_authority_is_recorded`); a suspended writer that keeps a read segment, or `drop_covered` ignoring its bound, or a roll that does not read the segment it ended (must fail `a_suspension_across_three_rolls_reads_and_releases_each_segment_and_the_resume_reads_nothing_again`); a segment whose reading found a record that is not erasure held back from its drop, the position not recorded, or `verified` moving past it (must fail `a_record_found_not_to_be_erasure_at_a_roll_pages_its_segment_still_drops_and_the_resume_refuses_with_its_position` and `a_record_past_the_fence_found_not_to_be_erasure_holds_the_verified_head_and_refuses_every_resume`); a failed reading that releases its segment, never retries, or never pages within the margin (must fail `a_reading_that_fails_at_a_roll_holds_only_that_drop_and_pages_within_the_margin`); a park that seals after its reading failed (must fail `a_park_whose_reading_fails_drops_nothing_and_the_resume_parks_once_it_reads`); a park that drops its segment though its tail record failed, `parked_undropped` ignoring a `Committed` checkpoint, or `verified` refusing a reading from below the verified head (must fail `a_park_whose_tail_reading_was_not_recorded_keeps_its_segment_for_the_next_writer_to_read_record_and_drop`); `read_suspended` reading while the suspension is undecided or releasing before the register records it (must fail `a_suspended_writers_reading_names_a_record_that_is_not_erasure_and_its_release_bounds_the_covered_drop`); `commits` classifying a `Put` as erasure, or the non-erase reading raised without its incident (must fail `a_record_past_the_fence_that_is_not_erasure_is_named_and_raises_its_incident`); `effect_commits_beyond_erasure` counting a tally (must fail `an_erase_owed_while_suspended_completes_with_its_pass_audit_and_seal_before_its_deadline` and `only_erasure_effects_leave_a_suspension_unbroken`; the `erasure_only` control retired with `Transact::erasure_only`, pass E §141, and the admission controls are `RTDB.Writer.SuspensionKind.Controls`); a cold restore that reads the flag before the head, or seals on a head version it did not read (must fail `a_cold_restore_of_a_suspended_database_is_suspended` and the `rtdb/restore-head-moved` assertion).

## Scoped delivery under the segment head lease

- status: written ef3d66852f
- claimed: codex-rtdb 2026-12-05T00:53:15+01:00
- proof: Intersecting keeper quorums, the send timestamp, ceiling drift, and the keeper timer precision bound the final post-snapshot check strictly before a successor's quiet fence.
  Voluntary fencing and a same-epoch roll invalidate local lease selection.
  Both declared-loss phases use one deadline from termination evidence, and scope validation reads suspension even under the lease.
- answered: Scoped reads and changes linearize at the final scope check, after taking the data snapshot.
  Encoding and frame handoff may follow a successor fence.
  The delivery grant still checks its custody and erasure bound at handoff.
- fence obligation: At the final scope check, which follows the snapshot, no fence by a successor of that writer's segment could have succeeded, bounded by the acknowledgement/fence quorum intersection, keeper receipt time, local send time, clock-rate drift margin and timer precision.
  The check uses monotonic elapsed time from local send time and requires that elapsed time plus the clock-rate drift margin and timer precision is strictly below the quiet window.
  Prove the final scope check reads the current head remotely once the lease cannot exclude a fence.
  Cover a delayed acknowledgement, a voluntary fence, a roll that preserves its epoch, and a declared loss that seals without a fence quorum.
  For a declared loss, prove that a deadline one quiet window after receipt of confirmed termination evidence outlasts the old segment's lease, that the request waits for the deadline before taking the database's turn, and that both parts of a one-call declaration use that deadline.
- suspension obligation: A scoped read admitted before the `Suspending` CAS is refused when its delivery revalidation observes that CAS, even if its segment lease is still valid.
  Prove a seat's suspension admission cannot substitute for the register while the CAS can land independently of the seat.
- question: Does the head-confirmation rule also require an epoch check before selecting the head?
- answered: (design partner, 2026-12-05) No.
  The scoped confirmation takes effect at the final epoch and suspension check in `rtdb_cell::head_evidence::read`, after selecting the remote observation and before replying.
  An epoch check before selection is an optional fast path.
- mutation control (head confirmation): Replace `require_scope(registers, cell, &log, db, &observed, epoch).await?;` with `let _ = epoch;` in `rust/crates/cell/src/head_evidence.rs` to remove the post-selection check.
  `scoped_head_confirmation_checks_the_writer_epoch` and `serving_scope_survives_an_in_place_roll_and_changes_at_the_next_installation` in `rtdb-adapter-server` must fail.
- source correspondence: In P35's serving obligation, find “Revalidate each scoped read batch, changes page and head confirmation before sending data or evidence.” and replace it with “Revalidate each scoped read batch and changes page after taking its snapshot and each head confirmation before answering. Read the suspension register at every scope check. Compare the epoch against the writer seat only while local monotonic elapsed time from send plus the clock-rate drift margin and timer precision is strictly below the quiet window on the same segment, with no observed fence or head movement. Otherwise read Logkeeper's current head.”
- mutation-controls: Place the final scope check before the snapshot and expect `a_successor_fencing_before_the_final_scope_check_refuses_the_captured_read` to fail.
  Ignore the clock-rate drift margin and timer precision and expect `a_head_lease_requires_an_acknowledged_record_on_the_current_segment` and `a_scoped_read_checks_suspension_but_skips_the_head_until_its_lease_expires` to fail at the conservative deadline.
- shell mutation driver correspondence in `verification/rtdb/shell_gate.py`:
  In `test_roll_cannot_install_without_calling_reseal`, replace `match writer.reseal(checkpoint).await {` with `match crate::scoped_head::ROLLING_FROM.scope(from, writer.reseal(checkpoint)).await {`.
  In `test_roll_marks_unknown_fenced_and_equivocated_results_for_admission`, replace `Refusal::Fenced | Refusal::Equivocated { .. }` in `observed` with `Refusal::Fenced | Refusal::HeadMoved { .. } | Refusal::Equivocated { .. }`.
  In `test_roll_checks_the_fence_signal_after_draining`, replace `if stand.fence_seen.load(Ordering::Acquire) {` with `if stand.fence_seen() {`.
  In `test_a_lost_roll_cannot_keep_rolling_in_place`, replace `stand.fence_seen.store(true, Ordering::Release);` with `self.observed(Err(failed.error))` and use `Err(failed.error)` as the replacement mutation for that signal.
- maps-to: `allium/rtdb-multi.allium` `NoCommitAfterASuspensionReceipt`, `rust/crates/log/src/seat_writer.rs` (`append_on`, `has_head_lease`, `observe_head`, `roll`, `withdraw`), `rust/crates/writer/src/multi/suspension.rs` (`require_scope`), `rust/crates/cell/src/lifecycle.rs` (`loss_deadline`, `prepare_loss_at`, `seal_loss_at`, `seal_lost_head`), `rust/crates/adapter-server/src/adapter.rs` (`adapter_read_exchange`, `AdmittedChanges::changes`).

## Catalog retirement fixtures after the table-drop cutover

- status: written 3ce724d22e
- claimed: codex-rtdb 2026-12-04T17:38:58+01:00
- proof: The catalog replay types have no retirement event, and losing a live name in the replay suffix now requires an applied publication.
  The fixture installs retirement metadata at its original positions, and its receipt assertion restores a checkpoint carrying that metadata after the physical publication.
  Lifetime bounds, earlier held files and refusal of late publications remain covered.
- files: `verification/rtdb/RTDB/Repr/Exec.lean`, `verification/rtdb/RTDB/Repr/Catalog.lean`, `verification/rtdb/RTDB/Repr/Catalog/Bounded.lean` and `verification/rtdb/RTDB/System/Execution/CatalogReceipts.lean`.
- obligation: Reconcile the abstract table retirement event and its receipt projection with the removed Rust wire tag and catalog event.
  Retain the catalog-image and file-lifetime invariants for installed retirement metadata.
  The Rust representation fixture supplies retirement directly to its catalog test setup while the proof fixture still contains those events.

## Classic source resolution after the placed cutover

- status: written decdf5bd83
- claimed: codex-rtdb 2026-12-04T18:02:15+01:00
- proof: The Verus correspondence sources and funded shell bind placed transaction ordering, original booking and certificate checks, and tracked session claims.
  The writer replay regression regresses the clock after a takeover and checks that the new receipt advances the applied predecessor before replaying the committed head.
- question: Can FORMAT retire the classic `rtdb/attempt-fenced` outcome and its failed-attempt writer while preserving old record decoding?
  `resolve_placed_fence` has no runtime caller, but the code remains registered in persisted names.
- answered: The retained-format review was retired with B2.
- source: matches `51d06f2e54`, the B2 cutover to placed-only attachments.
- question: Is continuing to verify the standalone exact range validators and the placed claim's read and range checks the intended contract after the cutover?
  The placed session writer checks a tracked `Guard::Unchanged` claim, and the classic exact durable-range token validators currently have no placed caller.
- answered: No. After the cutover the contract consists only of the read and range checks of the placed claim, `Guard::Unchanged` (c7, 2026-12-04).
- proof: The placed claim laws cover half-open ranges, a prior key in the range and a valid-time expiry at the decision clock.
  The shell binds row erasure and generation, valid-time crossings, and the table-wide fallback for compound indexes.
  The standalone classic range validator mounts and controls are retired.
- files: `verification/verus/system_time/proof.rs` and `verification/rtdb/shells/funded-clock-range.json`.
- proof: The placed guard recovers the recorded time at its original cut.
  An unavailable nonzero cut is refused, while the initial position uses the minimum timestamp.
  The placed system-time driver uses the applied writer predecessor after a takeover.
- obligation: Narrow the correspondence sources to the surviving funded writer clock and the placed claim's read and range checks before removing the classic resolver branches and their exclusive dependencies.
  Preserve the Multi SQL retry and refusal paths, system-time smoothing, and the admission of retained records.
- maps-to: `allium/rtdb-multi.allium` `SessionWritesUseTheWriter`
- mutation-controls: Rebind the P31 shell checks to the surviving funded clock and the placed claim's range checks.
  The P7 `rust-system-time-no-predecessor` recipe builds a separate artifact with the predecessor removed from the placed writer's clock assignment.
  The scoped evidence runner executes that artifact and checks that the takeover assertion fails.

## Erasure crate source cutover (codex-erasure-crate)

- status: written be4d7bace3
- claimed: codex-rtdb 2026-12-04T18:33:13+0100
- proof: The shell and mutation controls mount the extracted passes and use the domain accessors.
  Adapter erasure retains the same locked writer through the configured port, erase site, retry scan and ordered write.
- paths: Replace `rust/crates/db/src/domain/{collection,collector,erase_progress,erasure}` with `rust/crates/erasure/src/passes/{collection,collector,erase_progress,erasure}`, including the children of `collection` and `erasure`. Replace `rust/crates/db/src/multi/adapter_erase.rs` with `rust/crates/erasure/src/passes/adapter_erase.rs`. Active shell mounts use these paths.
- find/replace: Within the moved sources, change `crate::domain::erase_progress::` to `super::erase_progress::` in the adapter. Change writer-side references to `crate::erasure_writer::domain::` or to the writer's root exports. Storage field matches now use `store()`, `units()`, `options()`, `families()`, `domain_name()`, `collection_clock()` and `collection_masking_marks()` on `DomainStorage`. Apply these replacements to any pending proof controls mounted on the moved source before running the affected areas.

## Store writer fence source after the index split

- status: written 3c1f71581e
- claimed: codex-rtdb 2026-12-04T18:34:04+0100
- proof: The writer-fence source and existing mutation controls now bind the owning index-writer crate.
- Move `rust/crates/index/src/store/writer_fence.rs` to `rust/crates/index-writer/src/writer_fence.rs` with its contents intact.
- In `verification/verus/hosted_same_incarnation_writer_replacement/proof.rs` and `verification/verus/store_append_application/{proof.rs,area.json}`, replace every `rust/crates/index/src/store/writer_fence.rs` with `rust/crates/index-writer/src/writer_fence.rs`.
- In `verification/verus/store_append_application/proof.rs`, replace `index/src/store/writer_fence.rs` in the header with `index-writer/src/writer_fence.rs`.
- In `verification/verus/store_append_application/laws.rs`, replace the historical path `index/src/branches/store/writer_fence.rs` with `index-writer/src/writer_fence.rs`.
- Remove `#[path = "../../index/src/store/writer_fence.rs"]` from `rust/crates/index-writer/src/lib.rs` and keep `mod writer_fence;`.
- Run `python3 verification/rtdb/check_verus_bindings.py` and `python3 verification/rtdb/shell_gate.py`.

## Store writer fence mount after fold consolidation

- status: written 18478022e1
- Move `rust/crates/index-writer/src/writer_fence.rs` to `rust/crates/fold-core/src/writer_fence.rs` with its contents intact.
- In `verification/verus/hosted_same_incarnation_writer_replacement/proof.rs` and `verification/verus/store_append_application/{proof.rs,area.json}`, replace `rust/crates/index-writer/src/writer_fence.rs` with `rust/crates/fold-core/src/writer_fence.rs`.
- In `verification/verus/store_append_application/{proof.rs,laws.rs}`, replace `index-writer/src/writer_fence.rs` with `fold/src/writer_fence.rs`.
- Make the same path update in `verification/rtdb/{OWNERS,inventory}.tsv`.
- Remove `#[path = "../../index-writer/src/writer_fence.rs"]` from `rust/crates/fold-persisted/src/lib.rs` and `"crates/index-writer"` from the workspace exclusions in `Cargo.toml`.
- Run `python3 verification/rtdb/check_verus_bindings.py` and `python3 verification/rtdb/shell_gate.py`.

## Open product items

- status: blocked: owner decision (c7, 2026-12-04)
- Decide how schema erasure should handle field names that themselves contain personal data (c7, 2026-12-04).
  P8 can proceed under the page-value ruling.

## Transaction replay source after the writer split

- status: written f973ff4ba7
- files: `verification/lean/ordered_effect_composition.py`, `verification/lean/mixed_journal_roundtrip.py`.
- source: matches `rust/crates/tx/src/replay.rs:685` and `rust/crates/tx/src/transact/state.rs:287`.
- Both drivers bind the `Record::Tx` decode and apply arm to the transaction fold.
  The mixed-journal codec and decision checks use the v14 source at `9b8edee28c`, with the existing mutation controls.
- Both baseline source checks and all eleven mutation projections passed under `python3 -I`.
  Run the Lean drivers with their existing arguments during the final proof pass.

## Rebind the custody and envelope primitives under storage

- status: written 53c94d6852
- claimed: codex-rtdb 2026-12-04T20:13:38+0100
- proof: The mounted sources, Verus mutation controls and the key-state link now follow the keys crate.
- Move `rust/crates/crypt/src/aad.rs` and `rust/crates/crypt/src/key_state.rs` into `rust/crates/unit-store/src/crypt/` with their harness bindings.
- In `verification/verus/envelope/proof.rs` and `verification/verus/envelope/area.json`, replace `rust/crates/crypt/src/aad.rs` with `rust/crates/unit-store/src/crypt/aad.rs`.
- In `verification/verus/key_state/proof.rs` and `verification/verus/key_state/area.json`, replace `rust/crates/crypt/src/key_state.rs` with `rust/crates/unit-store/src/crypt/key_state.rs`.
- Remove the explicit path attributes in `rust/crates/unit-store/src/crypt/mod.rs` when the mounted files move.

## Rebind the provider version step to keys

- status: written 5f668492d6
- claimed: codex-rtdb 2026-12-04T20:13:59+0100
- proof: The provider version source and all active reclaim bindings follow keys.
- In `verification/verus/reclaim_kernel/proof.rs`, find `../../../rust/crates/storage/src/remote_version_step.rs` and replace it with `../../../rust/crates/unit-store/src/remote_version_step.rs`.
- In `verification/verus/reclaim_kernel/area.json`, replace every `rust/crates/storage/src/remote_version_step.rs` with `rust/crates/unit-store/src/remote_version_step.rs`.
- Move the mounted source with those replacements and remove the explicit module path and workspace exclusion.

## Rebind the Store scope prefix under session

- status: written 2bec8e12c0
- claimed: codex-rtdb 2026-12-04T20:14:17+0100
- proof: The unchanged scope prefix helper and its active Store admission controls follow session.
- Move `rust/crates/auth/src/store_scope/prefix.rs` into `rust/crates/session/src/auth/store_scope/prefix.rs` alongside its bindings.
- In `verification/verus/store_append_application/proof.rs` and `verification/verus/store_append_application/area.json`, replace `rust/crates/auth/src/store_scope/prefix.rs` with `rust/crates/session/src/auth/store_scope/prefix.rs`.
- Remove the explicit path attribute in `rust/crates/session/src/auth/store_scope.rs` and delete the empty worktree directory exclusion.

## Query partition scan source correspondence

- status: written, unexecuted
- `shells/scan.json` binds both resolvers to the same admitted basis and binds the entity skip to the verdict in `query-scan/src/partition.rs`.
  `test_temporal_scan_consumes_the_captured_admission` mutates the dispatch, skip, mask and point paths.
  The caller still owes faithful capture and row decoding.

## Terminal split correspondence

- status: written ada203cf13
- claimed: codex-rtdb 2026-12-05T00:35:13+01:00
- proof: Split admission checks the reservation and child head, both lineage manifests, and the immutable filtered birth at the exact position and time.
  The disposal witness uses the ordered successor IDs and filter bytes from the dropped split decision.
  Positive split receipts use retained parent Exact evidence or the verified FenceBacked checkpoint, with the original decision and evidence supplied by replay.
- In `verification/rtdb/RTDB/Serve/TerminalSuccessor.lean`, find `def expectedTime (expected recorded : Option Int) : Bool := decide (expected = recorded)`. Retain that definition and insert a split check immediately before it. The new check accepts exactly when a completed reservation, the parent and child lineage membership, the child's immutable filtered birth, equal closing position and time, and equal filter all hold. Preserve the existing single-successor time-floor theorem.
- In `verification/rtdb/RTDB/Serve/Terminal.lean`, find `| terminal (endPosition : Nat) (bytes : List UInt8)` in `Head`. Retain that arm and add a split arm carrying the position and ordered child IDs and filters. In `checked`, insert a split arm before `| _ => none`. It returns the position exactly when the dropped decision names the same position and ordered child/filter pairs.
- In `verification/rtdb/RTDB/Serve/SealEvidence.lean`, find `recoverTerminal verifiedUnderGenesis trusted quorum cut replayedEnd kept settledCheckpoint = .sealed`. Specialize its positive-cut evidence obligation to split receipt replay, with the same checked checkpoint and exact writer evidence requirements.

## Reverse birth-root reachability and retained birth evidence

- status: written 1bf3b03a7a
- claimed: codex-rtdb 2026-12-05T01:45:12+01:00
- proof: A current reader's path from the object's origin crosses only birth catalogs holding the candidate or an erasure predecessor.
  Outside-erasure discovery uses the same path in either direction.
  A declared-loss successor of an unflushed filtered fork registers the inherited projection under its catalog owner.
  History retirement and disposal both preserve the archived singleton birth batch while it is still needed.
- files: `rust/crates/erasure/src/passes/collection.rs` (`Reachability::reader`, `BranchProbes`, `forget_ended`), `rust/crates/erasure/src/passes/erasure/plan.rs` (`outside_reach`), `rust/crates/writer/src/multi/cut_evidence.rs` (`keep_segment_evidence`), and `rust/crates/unit-store/src/seal_archive.rs` (`retired`, `birth`).
- Find P32’s family-refresh correspondence, `Family::refresh` revalidates the parent link after reading the tombstone.
  Replace that correspondence with the reverse-reference rule: `BranchProbes::outgoing` uses the child’s birth record to check liveness, and `forget_ended` drops that record and releases the reverse reference only after child edges are absent.
- Show that a current root in another database can share a candidate only through an edge whose birth catalog reaches the candidate or its erasure predecessor.
  Include declared-loss successors of unflushed filtered forks, which inherit the projection from its catalog owner.
  Prove the same edge criterion for an outside reader protecting an original against puncture.
- Extend the seal-evidence correspondence at the call to `seal_pack::encode`, which derives the birth flag from the first opening: the child’s first singleton batch survives the segment key drop, history retirement preserves its pack, and disposal preserves it until the final child edge leaves.
- Mutations: delete a reverse reference at the first child publish, ignore an open edge during disposal, skip a sharing sibling, retire the first pack below the history floor, or release a disposed child’s pack while a descendant lives.

## H3/H5 RTDB plaintext frame commitment and erasure

- status: written abdc6cef79, 9085556d0c
- status (sealed once and checked opening): written abdc6cef79
- status (hiding and public-header privacy): written 9085556d0c
- question: Is a filtered fork's disclosed selection allowed to contain subject or user identifiers, or must the evidence hide those bytes?
  A caller may use the complete bytes of a binary `_id` as a prefix, and `filtered_fork_rows` applies that prefix to the row's `_id`.
  `SeatLifecycle` copies the filter into `ForkBirth`, and `FrameHeader::encode` serializes its canonical bytes into the retained opening.
  Puncturing the payload key leaves this public metadata intact, so the universal header-privacy claim cannot be derived from the salted digest or key puncture.
- answered: (design partner, 2026-12-05) The public header carries the child, parent cut and only a hiding digest of the selection.
  `RecordPayload::opening` computes `fork_filter_digest` from the birth record's own salt and the canonical filter in `Record::Forked`.
  `fork_filter_opening` requires a feed grant covering the immutable child feed key or current child read access and opens the original checked payload under its per-record key.
- question: Which production successor opens a surviving frame under its original signed commitment and re-seals that same payload under a successor key?
- answered: (design partner, 2026-12-05) Frames are sealed once on the write path.
  Erasure rewrites Arrow pages and punctures per-record keys, with covered segments handled by `puncture_segment_records`.
- files: `rust/crates/types/src/frame_header.rs` (`FrameHeader::commitment`, `record_leaf`, `hiding_digest`), `rust/crates/keys/src/record_payload.rs` (`RecordPayload::seal`, `RecordPayload::open`, `RecordKeys::open`, `RecordKeys::puncture`), `rust/crates/log/src/segment_log.rs` (`SegmentLog::frame`, `SegmentLog::open_frame`, `SegmentLog::commitment_fault`, `SegmentLog::puncture_frame`), `rust/crates/tx/src/log_entry.rs` (`agrees_with_header`).
  Bind the write and read paths through `rust/crates/writer/src/record_protection.rs` (`LogRecordProtection`).
  Bind segment puncture at `rust/crates/writer/src/multi/cut_evidence.rs` (`WriteView::puncture_segment_records`) and page redaction at `rust/crates/erasure/src/passes/erasure/page_values.rs` (`redact_event_page`, `patch_block`).
  Bind Logkeeper retention at `keeper/src/core/live.rs` (`trim`, `plain_commit`) and `keeper/src/core/trim.rs` (`drop_segment`) in the pinned Logkeeper source.
- obligation (sealed once):
  1. `RecordPayload::seal` runs only on the write path, and no production path opens a frame and re-seals its payload.
  2. Puncturing a record's K_rec through erasure or segment puncture makes its payload and salt unreadable under the punctured key view.
  3. `redact_event_page` and `patch_block` rebuild Arrow pages without storing any frame salt or commitment.
  4. Logkeeper keeps the original frame commitments until segment drop.
- obligation: Every honest writer's commitment recomputes from the authenticated header and decrypted payload at its original position, and every decrypting reader checks it against the stored commitment under the signed batch root before returning content.
  Bind the read-before-apply check at `SegmentLog::open_frame`.
  An erased record's commitment hides its content because the salt lives inside the payload encrypted under K_rec.
  The disclosed header contains no subject or user identifier, and its salted digest is hiding, so recorded time can remain public write metadata.
- obligation (filtered birth): Bind `RecordPayload::opening` and `agrees_with_header` to `fork_filter_digest = H("rtdb/fork-filter/v1\0" || salt || canonical filter)` using the record leaf's salt.
  Bind the signed record lookup at `DatabaseLog::fork_birth_ciphertext`, the checked opening at `DomainStorage::open_fork_filter`, the authorization at `BoundHeads::fork_filter_opening` and the custody verification at `verify_fork_filter_opening`.
  `FrameHeader::encode`, `Forked`, the `FORKED` event and seal packs expose neither the filter nor the salt.
  In the H3/H5 model, find the fork birth opening's publicly visible fields and replace the plain filter field with the 32-byte salted digest.
  Bind the split admission's filter equality to `CellLifecycle::check_terminal_children` comparing the child's signed `filter_digest` with the ordered decision digest.
  In the split receipt and end model, replace each ordered child/filter pair with a child/digest pair and carry it through terminal settlement, replay and the pool feed.
  Bind `RecordKeys::stage_fork_filter` and `RecordKeys::seal_fork_birth` to the same birth record leaf key so that puncturing the committed record also closes the cold root's staged opening.
  Puncturing the birth record's key makes the retained birth evidence hide the filter under the punctured key view.
- mutation-controls: Skip the reader check in `SegmentLog::open_frame`.
  In `RecordKeys::open`, replace `RecordPayload::open(&keys, &name, bytes, header, commit)` with `let Some(payload) = RecordPayload::open(&keys, &name, bytes, header, commit)? else { return Ok(None); }; let _ = self.seal(position, &payload).await?; Ok(Some(payload))` to re-seal a payload on a production read.
  In `FrameHeader::encode`, append the canonical filter bytes in the clear after the filter digest, carrying the original selection from `ForkBirthRecord` into `ForkBirth` for the mutation.
  `a_filtered_fork_hides_id_bounds_until_its_birth_record_is_opened` must fail when the encoded header carries the canonical selection.

## W2b Bind the shared database record scan

- status: written 377d77140b
- claimed: codex-rtdb 2026-12-05T09:35:18+01:00
- files: `rust/crates/log/src/segment_log/scan.rs`, `verification/verus/fold/journal_pages.rs`, and `verification/rtdb/shells/{multi-replay,adapter-erase,suspension}.json`.
- obligation: `records_from` supplies only the next requested LSN within the observed page bounds and ends at the inclusive target, and an error never certifies the missing suffix.
  Continued replay checks its overlap before applying another record, and an erase retry clears only after `find_tx` completely scans its range without a match.
- binding: In `verification/verus/fold/journal_pages.rs::admitted_page_extends_the_applied_prefix`, replace the page-level progression call `after_page(requested_from, applied, target)` with the corresponding per-record step `after_page(expected, at, target)` inside the admitted record step, and carry the returned cursor to the next step across page boundaries.
  Keep `after_trim` bound to continued replay and the existing lower and upper bound mutations.
- mutation-controls: In `records_from`, replace `replay_order::admits_page_position(current.floor.0, current.head.0, end.0, expected.0, at.0)` with `true` and require `record_scan_refuses_to_skip_a_missing_position_or_an_empty_page` and the scan shell to reject it.
  In `committed_attempt`, replace the `ScanError::Trimmed { .. } | ScanError::Gap | ScanError::Regressed` arm's `Ok(None)` with `Ok(Some(false))` and require the adapter erase shell and `record_scan_erase_retry_requires_a_complete_absence` to reject it.
- maps-to: `dev/doc/db.allium` `ReaderInstallsPublishedRoot` and `dev/doc/tx.allium` erase receipts.

## Placed reclaim decisions and their effects

- status: written a60528235b
- claimed: codex-rtdb 2026-12-05T09:37:46+01:00
- status (masking mark before a recovered `EraseRecorded`): written e418068d0e
- status (authenticated generation ledger projection): written 2e0972bf9a (bound to `PlacedHistory::collection`, which replaced `PlacedProjection`)
- files: `rust/crates/reclaim/src/collection.rs`, `rust/crates/reclaim/src/collection/disposal.rs`, `rust/crates/reclaim/src/erase/{arm,receipt,rotation,inherit}.rs`, `rust/crates/erasure/src/passes/{collection,collector,erasure/plan}.rs`, `rust/crates/unit-store/src/crypt/lineage.rs`, `rust/crates/writer/src/multi/{erase_ledger,erasure,reclaim}.rs`, `rust/crates/tx/src/transact/erase_apply.rs`.
- obligation: In the ReverseBirth binding, replace the traversal in `Reachability::reader` and `ErasePlan::outside_reach` with `reclaim::collection::reach` and `rtdb_reclaim::OutsideWalk`.
  Bind incoming and outgoing edges to `lineage::{incoming_birth_catalog,live_birth_catalogs}` and bind catalog membership to the current catalog reads, the historical successor reads at the birth cut, and the birth index page walk.
  Prove that the refreshed retirement, orphan and disposal paths execute deletion or puncture only after the required reclaim reach check and their existing root, generation and keyring checks.
  Bind the read failure case to propagation of the error before the effect.
- obligation: In the DisposalTombstone binding, replace the decision and step order in `Collector::dispose` with `reclaim::collection::disposal::{authorize_disposal,dispose}`.
  Bind the `DisposalEffects` implementation to the checked drop, predicate resolution, retirement write, tombstone write and collection pass.
  Prove that absent work issues no effects, retries resume collection from the tombstone, and every new tombstone is preceded by resolution and the final retirement record for the same database.
- obligation: In the placed erase receipt binding, replace inline deadline selection and pending receipt guards with `arm::{ledger_entry,admit_erase_recorded}`, `receipt::settle_pending` and `rotation::retirement_deadline`.
  Bind `EraseRecorded` to the published ledger entry and masking mark before acknowledgement.
  Check the timed receipt's preceding record, missing ledger notice, wrong receipt position, and fresh-ledger masking for an unrooted publication.
- answered: In the placed erase receipt binding, replace the `LedgerEntry::Recorded => Ok(())` recovery arm with the recorded entry position flowing through `publish_and_mark_ledger_entry` before acknowledgement.
  Bind `publish_entry_keys` to the stored units' original keyrings and the idempotent name puts, and bind the mark advance to the monotone register CAS followed by the fresh mark read.
  Bind `EraseRecorded` to that observed mark and the exact ledger position.
  Prove the recovery obligation at a stop after key publication and before mark advance, including masking for a reader of the earlier cut.
  Mutation control: return success from the recorded-entry arm before re-driving key publication and mark advance.
- proof: The placed collection and disposal effects are gated by reach and checked drop evidence, with separate controls for reach errors and retirement order.
  The receipt proof covers the ledger decision, same-position admission, deadline selection and fresh-ledger masking for an unrooted publication.
- obligation: Bind collection to each catalog anchor's original database, position and digest, and preserve the original identity through reachability projection.
  Uncertified generation ranges are `Coverage::Unknown` and remain retained.
  Check reachability and authenticated range coverage before removing a root, orphan or disposal object.
  Mutation control: authorize removal on unknown coverage.
- mutation-controls: Bypass the birth catalog sharing test, skip the last fresh reach check, swap the tombstone and retirement effects, or acknowledge `EraseRecorded` at a different receipt position.

## Authenticated reclaim range certification

- status: written 8dadcf8127
- obligation: Use the authenticated root and sealed packs for the exact generation range projected by `StoredGenerations` and `CertifiedGenerations::project`.
  Preserve the checked range and its identities through removal and disposal.
  A gap, mismatched cut or missing generation leaves the coverage unknown.
  Ordinary appends contribute coverage only through committed records with verified positions and the authenticated keeper evidence for their batch.
- mutation-controls: Accept a gap as complete, accept a different cut's evidence, or count an unfinished append as certified.
- Historical: [the foreign-source reclaim certification obligations](https://github.com/bijectionhq/rtdb/blob/723fad63497994a47db0aa2a93de13ee2389a6d5/PROOF-TASKS.md#authenticated-reclaim-range-certification) belong to the pre-deletion RTDB revision.
- answered: In the authenticated arm binding, pass the checked `RecordedErase` from `admit_erase_recorded` to `arm_in_ledger` and compare its database and ledger position with the installed ledger and committed erase.
  Bind the generation allocation and arm proposal to the same CAS in `arm_recorded_erase`.
  Bind the confirmation to that attempt and each rotation to the matching certified checkpoint before clipping via `commit_erasure_clip`.
  Mutation controls: Admit a mark below the entry, use an acknowledgement from a different database, or arm the wrong ledger entry of a timed receipt.
- answered: Bind the placed `EraseRecorded` to `TransactState::admit_recorded_erase`, the fresh masking mark, and the same-revision frame and erase ledger entry in `PlacedHistory::arm`.
  The placed format uses publication keyring leaves, so bind the physical key identity to `UnitSeal` and the verified digest rather than a numbered generation.
  Record the parked rotation checkpoint only from the verified root bytes and keeper checkpoint in `certify_parked_checkpoint`.
  Bind page rewrites to `authorizes_ledger_entry` over an authenticated ledger entry and bind each regular, parked and restore clip to `authorize_clip` and `Clip::permits_puncture` before the writer punctures a record.
  Bind terminal disposal to `authorize_disposal` before predicate resolution, final retirement and the tombstone.
  Mutation controls: Omit the arm CAS, permit a checkpoint before the acknowledgement, replace the leaf at the same position, or authorize terminal disposal with coverage from an earlier cut.
- status (proof rebindings and mutation runs, drop arm): written 0cabf49b36
- status (loss-path disposal order): written 35b6087588 (source d2aee7a227, the pass D pure kernel; 9ed8d738e9 wired it into `erasure/src/passes/collection/loss.rs`, which constructs `CheckedEnding::lost` with the successor the lost `End` names and releases only on `disposal_verdict`, bound in `shells/lost-roots.json` and `shells/reclaim-wiring.json`; c3278f99d7's durable-point loss certification is covered by c3ac690202)
- ruling: (coordinator 2026-12-07) re-scoped to the pass D pure kernel (d2aee7a227): CheckedEnding (a loss without a successor constructs none) and disposal_verdict. It binds once dx-erasure binds the kernel; status blocked: source.
- status (pass-D-kernel-loss): written 35b6087588 (`RTDB.Reclaim.Kernel`: `a_loss_without_a_successor_constructs_no_ending`, `a_loss_retires_after_its_successor_roots`, `a_loss_is_gone_only_after_its_successor_roots_and_it_retires`; control `a_loss_without_a_successor_retires_its_roots`; shell rule "a declared loss without a successor constructs no CheckedEnding")
- context (moot after 300d2f8016): Pass D N9 deleted `placed_reclaim`, `authorize_disposal` and `certify_loss_disposal`; `release_lost` now resolves and releases with no placed disposal record, and the lost-roots rule is GONE BY DESIGN
- ruling: (coordinator 2026-12-07, on RT-A's question) the obligation is universal, not only for drops.
  A source fix is routed so the loss path records an uncertified, Unknown-coverage placed disposal before predicate resolution, final retirement and the tombstone.
  The drop arm written in 0cabf49b36 stands; the loss arm waits for that source fix.

## Fork discard retirement fence

- status: written 3d39903011
- files: `rust/crates/cell/src/lifecycle/fork_discard.rs`, `rust/crates/store/src/directory/log_ended.rs`, and the Logkeeper head slot CAS.
- obligation: Logkeeper's unborn retirement and birth for the same reservation cannot both succeed.
  Bind the unsigned retirement receipt in the fork disposition to the matching `RetireUnbornOutcome::RetiredUnborn` reply of `retire_unborn`.
  Bind `LogEnded::retired_unborn` to equality with the expected `RetireUnborn::receipt()`, derived from the child, reserved feed key and discard order.
  Bind unborn disposal to publishing an empty resolution for every scoped predicate before the same retirement and tombstone steps as other ends.
  Mutation controls: Construct an unborn end from only a decoded receipt, or skip its predicate resolution.

## Bound the placed reclaim certification register

- status: written 0f68c19d6b
- status (fork-inherited positions): written e1eb800cbf
- ruling: (coordinator 2026-12-07, on RT-A's question) a fork's inherited positions are those at or below the child's birth edge (its fork cut).
  They are covered by the parent's register, because forks protect by reachability; the child register's bound covers only its own positions above the birth edge.
  Prove the child bound over positions above the birth edge, and a lemma that inherited positions are outside the child register's domain and inside the parent's.
  If `authorize_clip` starting at `genesis.base` contradicts that for a fork child, report it as a source finding.
- files: `rust/crates/reclaim/src/collection/placed.rs`, `rust/crates/writer/src/multi/{cut_evidence,flush,reclaim}.rs`, and `rust/crates/erasure/src/passes/{collection,erasure}.rs`.
- binding: Extend the authenticated reclaim range model with `PlacedHistory::fold` and bind publication to `PlacedReclaim::change`.
  Bind the floor input to the committed head annex and puncture progress to `complete_clip` after the final `puncture_frame` succeeds.
  Bind settlement to `certify_applied_cut` after apply and arm certification, with pending timed writes and erase receipts excluded from new checkpoint cuts.
  Prove the existing order of regular, parked and restore clipping and the gap check in `authorize_clip` certify a punctured prefix of the child's own positions above its birth edge; a fork's inherited positions (at or below the birth edge) lie outside the child register's domain and inside the parent's.
  Prove that every authenticated erase ledger entry at or below the folded erase position must already have been armed and that a crossing arm remains exact.
- obligation: Show that the watermark W is monotone and strictly below a nonzero committed restorable floor.
  After a successful fold, W reaches the minimum of that floor minus one, the completed clip, the settled applied cut and the newest certified catalog.
  At certified head H bound frames, intake cuts and arms separately by H - W and catalog anchors by H - W + 1.
  For each surviving anchor, prove that coverage and object dependencies above W are unchanged and that exact intake never comes from a different cut.
- mutation-control: In `PlacedHistory::fold`, replace `retained_from.saturating_sub(1).min(self.punctured_through)` with `self.punctured_through`.
  The floor test must reject the resulting fold of entries at and above the committed floor.

## Saturating adapter counters

- status: written 616fcb9676
- status (saturatingDelta binding, 64-bit fit and materialize shell): written 6aabf2752b
- status (runProgram threading and replay outcomes): written 79877ac3a3
- status (BoundedAdd restatement after 2507734570, RT-B): written 616fcb9676
- retired: (RT-B 2026-12-07) retired with 2507734570; BoundedAdd has no floor or crossing: `the_eligibility_read_is_the_original_state`, `a_crossing_moves_the_counter_forward`, `eligibleAt`, `saturatingEffect`, `crosses`, `crossingWrites`, `crossesEitherWay`, and the controls `eligibility_from_the_evolving_state_changes_the_result` and `the_downward_crossing_mutant_emits_a_put`. The surviving laws are restated over `CounterAdd`/`addStep` (`Overflow::{Refuse, Clamp}`): headroom and refusal on the evolving state (`a_bounded_add_records_its_result_from_the_evolving_state`, `a_bounded_add_judges_only_the_evolving_counter`, `the_applied_delta_follows_the_overflow_rule`, `a_refusing_add_out_of_bounds_refuses`, `a_refused_part_refuses_the_program`), inverted bounds (`inverted_bounds_are_refused`), zero-delta results, ordered results and replay; `runProgramWithResults` no longer threads a predecessor beside the evolving state, and `run_program_with_results_refines` still holds. Rebound to `shells/saturating-adds.json` as re-pointed in 714d5a20af (rule-to-law map in TRACE's row). The model's port answers `none` for an absent row, which is what `materialize`'s `current.is_none()` write condition reads.
- ruling: (coordinator 2026-12-07, on RT-A's question) do not change `runProgram`.
  Add `runProgramWithResults`, which threads the original state and the saturating results, with a refinement theorem that its state projection equals `runProgram`; prove the remaining obligations over it.
  The delta, the 64-bit fit, the predecessor eligibility read, the forward-only crossing, zero-delta results and the replayed frame evidence are bound in `shells/saturating-adds.json` with their controls.
- files: `rust/crates/tx/src/adapter.rs` (`effective_delta`, `materialize`), `rust/crates/tx/src/adapter/frame.rs` (`SubmitFrame`), and `verification/rtdb/RTDB/Core/Resolve.lean`.
- binding: in `Resolve.lean`, replace `structure CounterCell where` with the following definition followed by the original `structure CounterCell where`.
  ```lean
  def saturatingDelta (current requested minimum maximum : Int) : Int :=
    if 0 < requested then min requested (max 0 (maximum - current))
    else max requested (min 0 (minimum - current))
  ```
- obligation: bind `effective_delta` to `saturatingDelta` and show both the delta and the resulting counter fit signed 64 bits for all signed 64-bit inputs.
  At `inductive ProposedOp (V : Type) where`, add a saturating add operation with a counter cell, signed delta, inclusive bounds, optional predecessor floor and optional crossing threshold with a put.
  Beside `def runProgram`, add `runProgramWithResults`, which threads the original state alongside the evolving state and records each selected saturating result alongside its writes, including zero deltas; prove its writes projection equals `runProgram`.
  Prove the eligibility read uses the original state, headroom and the forward crossing use the evolving state, and replay recovers the ordered outcomes of the original committed frame.
- maps-to: `dev/doc/tx.allium` adapter submission and retry sentences.
- mutation-controls: compute headroom in signed 64-bit arithmetic, check eligibility from the evolving state, omit zero results, make a downward crossing emit a put, or recompute results at the retry head.

## Reserved shard records are refused before replay folds them

- status: written 8d4584467a
- ruling: (coordinator 2026-12-07, on RT-A's question) the N = 1 replay refusal is out of date; the obligation is rewritten to SHARD-v1 semantics below.
- files: `rust/crates/tx/src/replay.rs` (`Committed::apply`), `rust/crates/tx/src/log_entry.rs` (`masking`, `commits_beyond_erasure`), `rust/crates/writer/src/multi/writer.rs` (`append_group`, `reserve_control`), and the `multi-replay` and `suspension` shells.
- obligation: `reserve_control` and `append_group` return `ShardRecord::unsupported()` for every `Record::Shard` other than `Place` and `Adopted`, before reserving a position or changing any writer state.
  Replay's `fold_global` folds exactly the allowed global shard set, `Place`, `Prepare`, `Stream` and `VersionLease`, and folds no other shard kind into global state.
- maps-to: SHARD-v1 §11 F9 ("replay and fold refuse each reserved kind at N = 1").
- mutation-controls: reserve the position before refusing in `append_group`, admit a third shard kind (for example `Prepare`) in `reserve_control`, or fold a shard kind outside the allowed set in `fold_global`.

## SHARD-v1 F1: `image_complete` against a root's frontier

- status: written e12ffc98b1
- files: `rust/crates/fold-persisted/src/pages/pages/tables.rs` (`TableTries::image_complete`, now `frontier`), `rust/crates/fold-core/src/install.rs` (`image_complete`), `rust/crates/catalog/src/publish.rs` (`RootPublish { frontier: Version, through: Lsn }`), callers `rust/crates/writer/src/multi/flush.rs` (`park_as`, `publish_catalog`), `verification/rtdb/RTDB/Repr/Flush.lean` (`imageComplete`).
- obligation: `image_complete` compares versions only: `last_write ≤ flushed ≤ frontier`, where `frontier` is the root's version and never its log position `through`. Type the Lean `imageComplete` bound as a version, and prove `announce_image_covers_prefix` with the history filtered by version. In aligned mode `frontier = through + d`, and with `d = 0` the existing theorem is the instance.
- maps-to: SHARD-v1 §8 and §11 F1 (engine audit A7); `dev/doc/db.allium` root publication.
- mutation-controls: pass the root's `through` with a nonzero offset (`frontier = through + d`, `d > 0`, a table flushed at `frontier`), which must be judged complete; compare `flushed ≤ through` under that offset, which must fail.

## SHARD-v1 F1: `accepts_erase_position` compares versions

- status: written b72438e2ec
- files: `rust/crates/fold-core/src/publish_step.rs` (`accepts_erase_position`, spec `erase_position_matches`), caller `rust/crates/fold-persisted/src/pages/pages.rs` (`BoundedCatalog::step`, the `Erase` and `Revoke` arms), `rust/crates/tx/src/replay.rs` (`step_catalog`, which steps at `stream.version(lsn)`), `verification/verus/fold/laws.rs`, `verification/rtdb/link/areas/catalog_publish/Equivalences.lean`.
- obligation: the catalog folds each event at the version of its record under the stream map, so `catalog`, `applying` and `erase` are all versions and `applying == erase` holds exactly when the erase's catalog event folds at its own transaction record. State the spec over versions, and add the split-stream form the engine audit A40 names for when the catalog folds at log positions: `accepts_erase_position(catalog_folded: Lsn, applying: Lsn, erase: Version, erase_lsn: Lsn) = catalog_folded <= applying && applying == erase_lsn`, with `erase_lsn = stream.lsn(erase)`. Prove that with an aligned map (`version = lsn + d`) the two forms agree, and that with `d = 0` the existing proof is the instance.
- maps-to: SHARD-v1 §11 F1 (engine audit A39, A40); `dev/doc/db.allium` erasure.
- mutation-controls: an aligned map with `d > 0` where the erase's own record folds the event (must accept); the same event folded one record later (must refuse); compare `applying` (an Lsn) with `erase` (a Version) under `d > 0`, which must fail the split-stream form.

## SHARD-v1 F1: `expected_readiness` reads the head as a version

- status: written afa37dbb20
- files: `verification/verus/fold/ready.rs` (`readiness`, spec `expected_readiness`), `verification/verus/fold/projections.rs`, `verification/rtdb/link/areas/fold/Equivalences.lean`.
- obligation: `cut` is a reader's version and `head` is the log head, a log position (engine audit A49). Restate the spec with `head` replaced by the head's frontier, `stream.version(head)`, so `Regressed`, `Fresh` and `Replaying` compare versions only. The function has no production caller yet: whoever wires it passes `stream.version(head)`. Prove that with `d = 0` the existing statement is the instance.
- maps-to: SHARD-v1 §4 and §11 F1 (engine audit A49).
- mutation-controls: an aligned map with `d > 0` and `cut = version(head)` (must be `Fresh` when linearizable); pass the raw `head` under `d > 0`, which must give `Regressed` and so fail.

## SHARD-v1 F1: `may_acknowledge` names one coordinate

- status: written cdec057960, 83187ceb2c
- files: `verification/verus/fold/ack.rs` (`may_acknowledge`), `verification/verus/fold/laws.rs`, `verification/rtdb/link/areas/fold/Equivalences.lean`.
- obligation: `at`, `durable_through` and `applied_through` must be the same kind of coordinate. Acknowledgement is of a record, so state them as log positions (`durable_through` is the log's durable Lsn), and add the version form a receipt reads, `may_acknowledge(stream.lsn(v)?, ..)`, which refuses a version with no record (`None`). The function has no production caller yet. Prove that with `d = 0` both forms equal the existing spec.
- maps-to: SHARD-v1 §11 F1.
- mutation-controls: a version below the map's offset (no record), which must refuse; mix a version `at` with an Lsn `durable_through` under `d > 0`, which must fail.

## SHARD-v1 F1: `grant_aligned_is_reserve` (base case for the sequencer lane)

- status: written 5c0bd8435d
- files: `rust/crates/writer/src/multi/sequencer.rs` (`Sequencer::grant`, `Sequencer::took`, `Sequencer::resume`, `Grant::frame`, `Grant::last`, `observed_at`, `Slots::count`), `rust/crates/writer/src/multi.rs` (`Writer::grant`, `Writer::took`), `rust/crates/writer/src/multi/writer.rs` (`resolve_at_next`; the `Sequencer::resume` calls in `decide_terminal`, the reload and the replay resume of `recover_writer`, and `install_writer`), `rust/crates/tx/src/transact/pipeline.rs` (`TransactPipeline::predecessor`, `Frame`, `decide_with` passing `Frame::time` as `Input::time`), `rust/crates/tx/src/transact/decide.rs` (`decide_request`'s `match time`), `rust/crates/tx/src/transact/store_writer.rs` (`resolve_change`'s `match time`), `rust/crates/tx/src/system_time.rs` (`assign`, unchanged), `rust/crates/log/src/frame_header.rs` (`FrameCoordinates::version`, `own_lsn`, `check_aligned`).
- obligation: in aligned mode (`FrameCoordinates` offset `d`), for `Sequencer { last }` and `Predecessor { next_lsn, time }` with `last + 1 <= next_lsn + d`, `Sequencer::grant(stream, after, GlobalGate::Owner, &[request])` returns one grant whose `version == next_lsn + d` (`stream.version(next_lsn)`), whose `terminal` is `version + 1` exactly when `request.slots == Slots::Framed`, and whose `time == assign(None, time, Observed(request.floor))` (`smooth(max(clock, floor))`): today's reservation, the frame `Writer::frame` took from `self.next` before the sequencer. `Writer::took` then sets `last` to `Grant::last` and `self.next` to `own_lsn(Grant::last) + 1`, so the precondition holds again, and every grant meets `check_aligned(next_lsn, version)` (`version - lsn == d`). `Writer::grant` passes `TransactPipeline::predecessor`, which equals the cut `decide_request` reads as `view.cut` (`head_cut(speculative())`), so `decide_request` with `Some(granted)` stages the same `Cut` it did with `None`. For a batch, versions are contiguous by `Slots::count`, times strictly increase, and the first time is at least the batch's maximum floor. `GlobalGate::Owner::ceiling` is `None` (V6: no gate at home).
- maps-to: SHARD-v1 §3 step 2, §5, §10 (`grant_aligned_is_reserve`) and §11 F1, F13 (engine audit A2, A3, A27); tests `multi::sequencer::tests::a_grant_at_n1_is_todays_reservation`, `a_batch_takes_contiguous_versions_and_increasing_times_from_its_maximum_floor`, `a_grant_starts_above_both_the_last_version_and_the_next_log_position`, `a_grant_carries_the_time_refusal_and_does_not_move_the_cursor`, and `transact::pipeline::reclaim_tests::a_decision_takes_the_time_its_grant_assigned`; shell `verification/rtdb/shells/funded-clock-range.json` (the sequencer and home-writer laws).
- mutation-controls: start the grant at `last + 1` alone (fails after a control record took a log position); grant `version + 1` for a `Slots::One` request; drop the batch floor and assign at the first request's floor; let `TransactPipeline::predecessor` return the durable cut while decisions are staged (must not equal `view.cut`); skip `Sequencer::resume` after a `Refuse` (must fail `check_aligned`).
- note (RT-A): `TransactPipeline` is now `SpeculativeHead` (`writer/src/speculation.rs`), whose `predecessor` the grant follows and whose `speculative()` head gives `view.cut`; `tx/src/transact/store_writer.rs` (`resolve_change`) and `transact/pipeline.rs` were deleted with the ordered-Store engine, so the obligation binds `decide_request`'s `match time` only. `rust/crates/writer/src/multi.rs` `grant_witnessed` builds a `Grant` with a `fallback` field the sequencer's `Grant` does not declare; that is a source error, outside this proof.
- note: compile error routed (multi.rs grant_witnessed `fallback` field).
- pass-A-reconcile (RT-A): checked against RTDB 3006f24173. Retired with 3006f24173: the funded grant floor `now.max(receiver_time)` (`writer/src/multi/funded.rs`), the workload and funded resolvers' `Frame::time`, and the speculative-head reads of `resolve_workload` and `resolve_funded`; no law of `RTDB.Writer.Sequencer` stated them except through `decidedCut`'s `receiver` floor, which is removed. Re-pointed at the same strength: `decidedCut` and `a_granted_decision_stages_the_cut_it_staged_alone` now observe `now` alone, as `decide_request` does and as every production ask (`GrantRequest::of(request, now, ..)`) floors its grant, and `Input::time` is bound at `tx/src/decide.rs`. Every other sequencer and home-writer law of `shells/funded-clock-range.json` survives unchanged; the `Framed` slot survives in the sequencer though no production request takes it (`Transact::takes_terminal` is false). `RTDB.Writer.PlacedKeys` bound no appointment rule; nothing to retire there.

## Placed rows are keyed alike by the decision and by staging

- status: written e96db84e1f
- files: `rust/crates/tx/src/transact/candidate.rs` (`key_placed`, `place`), `rust/crates/tx/src/transact/db_writer.rs` (`Effect::Place`, `Reads::entity_iid`, the `stage_over` arm), `rust/crates/fold-persisted/src/live/transaction.rs` (`row_iid`, `declare_placement`), and the `ordered_effect_composition` and `ordinary_store_selection` Lean bindings.
- obligation: for every placed table, the iid the decision reads a row under (`Reads::entity_iid` after `key_placed`) equals the iid `stage_over` writes it under (`TransactionBuffer::row_iid`), given the same placement class and cells; an `Effect::Place` precedes every row effect of its table in a record; and at N = 1 with no `Effect::Place`, both reduce to `TableIids::of`, so every existing effect stages exactly as before.
- maps-to: SHARD-v1 §7 (iid row) and §11 F5.
- mutation-controls: key the decision's read at the home iid of a placed row, stage a put before the record's `Effect::Place`, or let a delete by `_id` alone of a table placed by another column stage.
- note (RT-A): the `ordered_effect_composition` and `ordinary_store_selection` Lean bindings were deleted with the ordered-Store engine (cfe4648e61); the obligation is proved in `RTDB.Writer.PlacedKeys` and bound in `shells/placed-row-keys.json`.
- ruling: defect. Candidate::write must emit DeletePlaced at the keyed iid, as delete_at does; routed to source.
- status (placed-ttl-delete): written 13241349d2 (source landed in 602ba54be7)

## Anchored receipts are read where they are written

- status: written 017ce9d628
- files: `rust/crates/tx/src/transact.rs` (`ANCHOR_CANONICAL`, `split_anchor`, `canonical_request`, `decode_canonical_request`, `ResolvedTransact::anchor`), `rust/crates/tx/src/transact/db_writer.rs` (`ReceiptRow::{id, columns, from_cells, append}`, `Reads::receipt_at`), `rust/crates/tx/src/transact/receipts.rs` (`StoredReceipt::{of, row}`), `rust/crates/fold-core/src/temporal/time_map.rs` (`anchored_receipt_id`, `receipt_anchor`), `rust/crates/fold-persisted/src/persisted/read_set.rs` (`ReadKey::Receipt`), and `RTDB.Writer.AnchoredReceipts`.
- obligation: the iid a decision reads a request's receipt under (`ReadKey::Receipt` at the request's anchor) is the iid staging writes its row under (`ReceiptRow::append` at the anchor `from_cells` recovers from `_id`), for every anchor; a record's anchor is recovered from its canonical request alone, so replay keys the row as the leader did; at `Home` both reduce to today's `receipt_id` and `TableIids::of`, and a home request's canonical bytes are unchanged.
- maps-to: SHARD-v1 §11 F8.
- mutation-controls: key an anchored row at its home iid, recover the anchor from the stored body instead of `_id`, or drop the anchor prefix from the canonical bytes the digest covers.

The source binding in `shells/anchored-receipts.json` follows the borrowed body and selected event through `Reads::receipt_at`.
`RTDB.Writer.AnchoredReceipts.an_id_names_its_anchor` uses the unchanged home ID followed by zero or four bytes.
This argument needs no separation premise for the two encodings of one scoped key.
Canonical request framing and the correspondence to Rust remain source obligations.

## SHARD-v1 F6: `image_complete` per shard root of the root of roots

- status: written b38563a47e
- files: `rust/crates/fold-persisted/src/pages/pages/shards.rs` (`ShardRoot`, `exact_read_root`, `ShardRoot::serves_exact_read`), `rust/crates/fold-persisted/src/pages/pages.rs` (`BoundedCatalog::{with_shard_roots, shard_roots_at, with_frontier}`, `FoldImage::frontier`), `rust/crates/fold-persisted/src/pages/pages/tables.rs` (`image_complete`), `rust/crates/format/src/envelope/chained.rs` (`CheckpointPublish.frontier`), `verification/rtdb/RTDB/Repr/Flush.lean` (`imageComplete`).
- obligation: a database's image at version `v` is the union over shards of each shard's image at `v`. For every shard `s` listed in home's root of roots, `image_complete` holds of `s`'s root against that entry's `frontier` (the shard root's own `FoldImage::frontier(through)`, equal to the entry's), never its `through`; and an exact read at `v` built from, for each shard, `exact_read_root(roots_s, v)` plus `s`'s stream in `(frontier_s, v]` sees exactly the versions `≤ v` of every place, each from the one shard owning it at that version (V3). With one shard (no entries, `frontier = through`), the statement is the F1 `imageComplete` theorem.
- maps-to: SHARD-v1 §4 (exact read at a past `v`), §8 (root of roots) and §11 F6.
- mutation-controls: select a shard root whose `frontier > v` (must read a version above `v`); judge a shard's completeness against its `through` under a nonzero offset (must fail); drop one listed shard from the union (must miss its places' versions).
- note (RT-A): `BoundedCatalog::shard_roots_at` is not the read path; `plan_exact` (`shard/src/owner/reads/exact.rs`) selects each shard's root with `exact_read_root` and adds `StreamIndex::frames_in(frontier, v)`, so the proof binds those. Each shard's per-root completeness is a premise of the union theorem: no source path checks `image_complete` on a non-home shard's root (`flush_shard` flushes through the writer's last frame without judging it), so it rests on F1's flush laws per shard.
- ruling: flush_shard must judge image_complete on its root as home's flush does; routed to the SHARD session.
- F6-shard-flush-judge: unblocked by aefdb657d6; covered by the task 'flush_shard judges image_complete'

## SHARD-v1 F3: a frame's payload opens only at its version-line address

- status: written 777a061168
- files: `rust/crates/unit-store/src/record_payload.rs` (`record_object`, `RecordKeys::{seal, open, puncture, seal_fork_birth, stage_fork_filter, open_staged_fork_filter}`), `rust/crates/writer/src/record_protection.rs` (`LogRecordProtection::{seal, open_payload, puncture}`), `rust/crates/log/src/frame_header.rs` (`FrameCoordinates::address`, `FrameAddress::birth`), `verification/rtdb/shells/frame-commitment.json`, `verification/rtdb/shells/fork-filter-opening.json`, `verification/rtdb/shell_gate.py`.
- obligation: the keyring unit name, which is the unit's AEAD associated data, is injective over `(database, stream, version, ordinal)` and does not depend on the frame's Lsn. Seal, open and puncture of one frame name the same unit, computed from the signed header's coordinates and the frame's position (`version = lsn + offset`). A fork birth's staged filter and its birth record share the unit at `FrameAddress::birth(at)`. The shell laws were re-pointed mechanically and their labels still say "position": restate them by address.
- maps-to: SHARD-v1 §3 step 4 and §11 F3; engine audit A54; CONVERGENCE M-R6.
- mutation-controls: name the unit by `at.0` again (must fail the address law); drop the stream or the ordinal from the name (two frames at one version share a unit, must fail injectivity); open at an address that ignores the offset under `offset > 0` (must refuse).
- note (RT-A): restated by address: `frame-commitment` "the same address names the unit the read and the puncture use", "sealing assigns the frame's address its own unit", "puncture names the unit at the frame's address"; `fork-filter-opening` "staging seals the canonical filter at the birth record's address". The laws that still say "position" ("the public opening must verify under the signed root at its original position", "filter opening selects the ciphertext of the original signed position", "custody verifies the singleton birth at the genesis position") are about the Logkeeper signature, which signs log positions, and stay.
- ruling (revised): every genesis (Created, Forked, EmptyLoss) is pinned to offset 0 in encode_genesis, so the birth address is the genesis address. Routed to SHARD.
- F3-forked-offset: written (see "SHARD-v1 F3: every genesis is sealed at offset 0"), unblocked by 0b5c605e38

## A placed row is erased at its place

- status: written 68cc5e1be5
- files: `rust/crates/tx/src/transact/candidate.rs` (`key_placed_erase`, `erase`, `erase_iids`, the `Op::Erase` and `Op::ErasePlaced` arms), `rust/crates/tx/src/transact/db_writer.rs` (`Reads::note_placed`, `Reads::entity_iid`, the `Effect::EraseIid` arm of `stage_over`), `rust/crates/tx/src/transact/session_ops.rs` (`session_ops`), `rust/crates/keys/src/lineage.rs` (`RowIids::of`), and the `ordered_effect_composition` Lean binding.
- obligation: for every row of a table placed by a column other than `_id`, the iid an erase stages (`Effect::EraseIid`) is the iid its put staged (`TransactionBuffer::row_iid` over the put's cells), whether the erase names the row's locality value (`Op::ErasePlaced`) or follows a put of the same request (`Op::Erase` after `key_placed`); an erase by `_id` alone of such a row that no earlier write of the decision keyed is refused `rtdb.place/locality`; and a home table's or a table placed by id's erase still stages `Effect::Erase`, so at N = 1 every erase stages exactly as before.
- maps-to: SHARD-v1 §7 (iid row) and §11 F5.
- mutation-controls: stage a placed erase as `Effect::Erase` by `_id`, key `Op::ErasePlaced` at the home iid of its `_id`, or let an `Op::Erase` by `_id` alone of an unkeyed placed row stage.
- note (RT-A): `session_ops` moved to `rust/crates/resolve/src/lower.rs`, and the `ordered_effect_composition` Lean binding was deleted with the ordered-Store engine; the obligation is proved in `RTDB.Writer.PlacedKeys` and bound in `shells/placed-row-keys.json`.

## SHARD-v1 §8: merge re-admission keeps producer-relative erase checks sound

- status: written 6a78421308
- files: `rust/crates/catalog/src/publish.rs` (`TableCat::readmit`, `Life::{admitted_in, revocation_admitted_in}`, `decide_files`, `decide_derived`), `rust/crates/fold-persisted/src/pages/pages.rs` (`BoundedCatalog::readmit`), `rust/crates/fold-core/src/publish_step.rs` (`erase_witness_covers_input`, `covers_cut`, `revocation_taints_input`), `verification/verus/fold/laws.rs`.
- obligation: merging shard B into H at version `v` (SHARD-v1 §8 step 3, E-FD6), `TableCat::readmit(v, H, cat_B, B)` adds every live file of `cat_B` with `producer = H` and `first` unchanged, and changes no other file. For every later publication `p` decided by H: (a) a re-admitted file that no erase of B taints (`erase_witness_covers_input(admitted_in_B, last_erase_B, None)`) is tainted in H exactly by H's erases after `v`, so an erase H recorded before `v` (which owns none of B's places, V3) never taints it; (b) a file an erase of B still taints stays tainted in H against `max(last_erase_H, last_erase_B)` until `p` witnesses that erase; (c) a file a custody revocation taints in B stays tainted in H by every revocation of its group; (d) a replayed re-admission is `AlreadyApplied` and leaves the catalog unchanged; (e) at N = 1 no re-admission is folded, so every decision is today's.
- maps-to: SHARD-v1 §8 (merging B into H, step 3) and §11; engine audit A43, E-FD6.
- mutation-controls: re-admit with `producer` left as B (an H erase before `v` must then taint the file, the defect re-admission removes); re-admit a B-tainted file at `v` instead of 0 (its unwitnessed rewrite must then wrongly apply); drop B's revocations from H's list (a revoked group's file must then wrongly clear).
- note (RT-A): proved in Lean (`RTDB.Repr.Catalog.Readmit`) over a model of `TableCat::readmit` and the producer-relative checks, bound in `shells/merge-readmission.json`, not in `verification/verus/fold/laws.rs`: `readmit` is not a Verus-checkable pure step, and the `publish_step` helpers it calls keep their `catalog_publish` contracts. (a) and (b) assume both catalogs' erases lie at or below `v`; (e) is bound in the shell (replay re-admits only for a multiplexed `Adopted`). The revocation list's order is not modelled: every taint check asks only whether some revocation taints.

## SHARD-v1 placement: a `Place` folds into the placement map, every other reserved kind stays refused

- status: written 64a48b3978
- files: `rust/crates/tx/src/replay.rs` (`Committed::apply`, the `Record::Shard` arms), `rust/crates/tx/src/log_entry.rs` (`masking`, `commits_beyond_erasure`), `rust/crates/writer/src/multi/writer.rs` (`append_group`, `reserve_control`, `control_effect`), `rust/crates/fold-persisted/src/history/shard_placement.rs` (`ShardPlacement::place`, `carve`, `owner`), and the `multi-replay` and `suspension` shells.
- obligation: restates "Reserved shard records are refused before replay folds them" with `Place` lifted. (a) `apply` refuses, before it folds the entry's witnesses, every `Record::Shard` kind it does not admit: the admitted set is `Place`, `Adopted` and, in home's multiplexed log, the cross-shard (`Slot`, `Settle`, `Apply`, `Void`) and stage-2 (`Prepare`, `Stream`, `VersionLease`) kinds (`RTDB.Writer.ShardRecords.replay_refuses_what_one_stream_never_appends`); (b) a `Place{places, shard, epoch}` at version `v` folds `ShardPlacement::place`, after which every prefix in `places` is owned by `shard`, every prefix outside them keeps its owner, the ranges stay pairwise disjoint, `epoch(shard) = epoch`, and the map's version is `v`; (c) a `Place` naming an epoch below the shard's current one, `Home` for a shard other than home, an empty range, or a version at or below the map's is refused and leaves the map unchanged (epochs never fall, V9); (d) a database that folds no `Place` encodes no placement byte, so at N = 1 every root is byte-identical.
- maps-to: SHARD-v1 §1 (Placement, Epoch), V3, V9 and §9 (a shard writer dies, stage 1).
- mutation-controls: drop `carve` (two ranges overlap, `owner` becomes order-dependent); accept a lower epoch (a fenced epoch is current again, must fail V9); fold the witness before refusing a `Void` (must fail (a)).
- note (RT-A): (a) as worded predates `Adopted` and the multiplexed cross-shard and stage-2 kinds, which `apply` now admits; the current refusal (every other kind, and those kinds outside home's multiplexed log, before the witness folds) is `RTDB.Writer.ShardRecords` with `shells/shard-records.json`, to which this task adds the witness-before-refusal control. (b)-(c) are proved in `RTDB.Multi.ShardPlacement` over a list model of the `BTreeMap`; (d) is bound in `shells/shard-placement.json` (`is_absent`, the serde skip).
- ruling: restated. The refusal is of every Record::Shard kind that apply does not admit (the admitted set now includes Adopted and the multiplexed kinds), as proved in RTDB.Writer.ShardRecords. Cite that theorem here: `RTDB.Writer.ShardRecords.replay_refuses_what_one_stream_never_appends` (with `reserve_control_refuses_before_reserving` and `append_group_refuses_before_reserving` at append).

## SHARD-v1 stage 1: home's multiplexed log replays per stream

- status: written bc883074c2 (proved in `RTDB.Multi.MultiplexedReplay`, bound in `shells/multiplexed-replay.json`; (d) retired; the Lean binding drivers the task names were retired at cfe4648e61 per `verification/rtdb/inventory.tsv`, so nothing re-points them)
- question: (e) "after an error the next group starts past whatever the log holds" holds only when `self.db_log.head()` answers after the failed append; if that read also fails, `next` stays at the group's first position, which a committed prefix may occupy. The next append then fails at the log and re-reads the head, so nothing is overwritten, but the obligation as written is stronger than the code. Proved as `after_an_error_the_next_group_starts_past_the_head_read_back` with the head read as a premise.
- ruling (coordinator 2026-12-08): the safety obligation is "never overwrites". After a failed append and a failed head read, the next append fails at the log, so nothing is overwritten. (e) is restated to that; the head-read premise stays only for the progress part.
- restated (coordinator ruling 2026-12-08): (e)'s last sentence now reads "after an error no later group overwrites a frame the log holds: a group appended at a position the log already holds fails at the log, and the next group starts past the head read back whenever that read answers (progress)". The progress part is `after_an_error_the_next_group_starts_past_the_head_read_back`; the safety part rests on the log refusing an append at an occupied position.
- restated (RT-A, 67f2e3c84e and 9d2d9492d5): clause (d) "a terminal's original is looked up on its own stream's index" is retired: no terminal record exists to look an original up for.
- files: `rust/crates/tx/src/replay.rs` (`Committed::{read_multiplexed, read_stream, folds, fold_global, version_of, version_at, own_lsn, advance, apply}`, `folds`, `check_epochs`, `FoldScope`, `StreamIndexes::{version, heads}`), `rust/crates/tx/src/log_entry.rs` (`RecordLog::encode_placed`), `rust/crates/shard/src/owner/home/log.rs` (`SegmentHomeLog`), and the Lean bindings `verification/lean/ordered_effect_composition.py` and `verification/lean/mixed_journal_roundtrip.py` (re-pointed mechanically: the Tx arm now reads `if !self.rooted(frame_version)` and `self.transactions.apply(frame_version.0, record)`, where `frame_version` is the version `read_stream` returned for the frame being applied; at N = 1 it equals `self.stream.version(lsn)`).
- obligation: (a) at N = 1 (`read_multiplexed` never called) `read_stream` returns `self.stream.version(lsn)` after the same aligned checks as before, `folds` is `All` for every frame, and `apply` folds exactly what it folded before; (b) multiplexed, each frame's version is its own header's and lies above its stream's last (V1), and a frame of a shard other than home is admitted only under that shard's epoch in the placement map as the frames before it leave it and under home's writer epoch (V9, `rtdb/shard-frame-stale` otherwise); (c) a replay of scope `Shard(k)` folds stream k's frames fully, home's frames only through `fold_global` (a `Place`, and table-less metadata effects), and nothing of another stream, while every frame still advances the applied position; scope `Home` folds home's stream only; (d) a terminal's original is looked up on its own stream's index; (e) `SegmentHomeLog::append` seals each frame under home's writer epoch at the coordinates home placed it at, appends the group at consecutive positions from one past the acknowledged head, and answers the keepers' committed seal over its last frame; after an error no later group overwrites a frame the log holds (safety), and the next group starts past the head read back whenever that read answers (progress).
- maps-to: SHARD-v1 V1, V3, V6, V9, §0 (stage 1), §4 (stage-1 tailing) and §8 (a root per shard).
- mutation-controls: fold another shard's frame into home's state (its versions then go backwards in home's `TransactState`, which `check_record` refuses); skip the epoch check (a fenced epoch's frame then folds after its fence); fold home's rows into a shard's state (the shard then holds rows of places it does not own); read a multiplexed frame's version through `self.stream` (a negative-offset frame then maps to another version).

## Audit-4 B4: a pool watch persists the issuing owner and its stream

- status: written 5ecd97d8d4
- note: folded into Pass C5.
ruling: (coordinator 2026-12-07) folded into Pass C5 (blocked on source).
Obligation: Poll and position sampling address only owners of the intersecting head-feed leaves.
A continuation keeps its issuing stream, owner, generation and exclusive sequence until an owner page is consumed.
A parent cursor can address a child without interpreting the parent's numeric position in the child stream.
Duplicate seal advances for the same segment, end and commit leave the database cut unchanged.
The adapter rejects the retired per-keeper cursor shape.
Code: `rust/crates/{adapter-cell/src/heads/route/pool_watch.rs,cell/src/pool_watch/page.rs,multi/src/logkeeper_logs/watch.rs}`.
Mutation controls: Broadcast to live keepers, drop the issuing owner during failover, persist the next owner cursor before consuming an entry, duplicate a consumed seal, or accept retired cursor fields.

## AUDIT4-B4: a busy shard preserves the pool watch position

- status: written 5ecd97d8d4
- note: folded into Pass C5.
- ruling: (coordinator 2026-12-07) folded into Pass C5 (blocked on source).
- files: `rust/crates/adapter-cell/src/heads/route/pool_watch.rs`, `pool_watch/row_feed.rs`.
- obligation: If any selected keeper shard replies Busy, the selection yields a retryable refusal and publishes no cursor or snapshot reset, even if a sibling's cursor expired. Recovery from a keeper expiry can start only after all selected shards have answered without a retryable refusal.
- maps-to: `collect_owner_pages`, `PoolWatch::sources`, `PoolWatch::poll_row_feed`.
- mutation-controls: return the first expiry before collecting later shard replies, turn Busy into an empty page, or rebaseline the selection on an unavailable shard.

## SHARD-v1 §4: a read across shards serves each shard's owned rows once, under every captured erase

- status: written 5a751eb643 (proved in `RTDB.Multi.ShardShares`, bound in `shells/shard-shares.json`; the files moved: `PartitionShare` is `fold-persisted/src/read/partition_share.rs`, the sharded capture `fold-persisted/src/read/capture.rs`, the cap `context.rs` `cap_system_time`, and `with_wire_cut`/`set_reads`/`mask` no longer exist (each partition is its shard's read masked by `read`/`open`); the placement map's disjoint ranges of shards other than home are a premise)
- files: `rust/crates/query/src/context.rs` (`DatabaseSnapshot::{sharded, share, is_shared, narrowed_to, set_reads, mask}`), `rust/crates/query/src/scan/open.rs` (`ScanCursor::open`, the per-partition share), `rust/crates/query-scan/src/route.rs` (`PartitionShare::{of_table, shares_of}`), `rust/crates/query/src/settings.rs` (`QueryContext::with_wire_cut`).
- obligation: let a database snapshot hold one partition per share `PartitionShare::shares_of(s, placement)` for each shard `s` read. Then (a) the shares of every running shard partition the iid space of each placed table (disjoint, covering `[0, 2^128)`) and exactly one partition serves the tables placed at `Home`; (b) a scan of a table yields each row of a partition only where the partition's share serves it, so a row of a place a shard no longer owns (a split receiver's copy of its giver's files, a giver's stale copy of the moved places) is never yielded; (c) the captured erase masks (`mask`) apply to every partition, so the existing captured-erasure shell's obligation holds per share; (d) with every share `Whole` (N = 1) `ScanCursor::open` and `with_wire_cut` behave as before.
- maps-to: SHARD-v1 §4 ("Fresh read, several shards"), §7 (iid prefix = place), V3.
- mutation-controls: give home's placed share the whole prefix space (the moved places' rows are then read twice); serve `Home` tables from every partition; keep index acceleration on a shared database (an index answer then ignores the share); cap a shard's partition at its own head's time rather than the read's (a shard's later batch is then read).

## SHARD-v1 §9: a handoff moves each receipt with its anchor place

- status: written 792b08c6c8 (proved in `RTDB.Multi.ReceiptHandoff`, bound in `shells/receipt-handoff.json`; no Rust unit test pins the receipt flag, the shell binds it)
- files: `rust/crates/tx/src/transact.rs` (`ResolvedTransact::{retaining_places, receipt_elsewhere}`), `rust/crates/tx/src/transact/state.rs` (`TransactState::publish`).
- obligation: for a resolved transaction `tx` and an ownership predicate `owns`, applying `tx.retaining_places(head, owns)` writes `tx`'s receipt row iff `owns(tx.anchor())`; so across the shards of a handoff, whose predicates partition the places, exactly one shard writes each receipt row (a home-anchored receipt at home's owner, a receipt anchored at a moved place at the receiver), and its pending-erasure receipt is held only there. A record decoded from a log always writes its receipt (the flag is not serialized), so N = 1 and every non-handoff replay are unchanged.
- maps-to: SHARD-v1 §9 step 2 (V8 restriction), §7 (receipts anchored at a place).
- mutation-controls: keep writing the receipt row at every receiver (a home-anchored receipt is then written by a shard not owning Home); drop the receipt at the receiver owning the anchor (a retried request is then admitted twice after the handoff); serialize the flag (a replay of the log then loses receipts).

## SHARD-v1 §9: the park hand-back resumes today's writer as stream 0 at the last frame's offset

- status: written c11bfb576d (proved in `RTDB.Multi.ParkHandBack`, bound in `shells/multi-replay.json`; the first grant is `max(max_v, head) + 1`, which is `max_v + 1` whenever some stream holds the head; the stream index's max over heads equalling the max over every pushed version is a premise from `StreamIndex::push` and `trim_below`)
- files: `rust/crates/tx/src/replay.rs` (`Committed::read_stream`, the multiplexed home-scope branch setting `stream`).
- obligation: after a home-scope replay of a multiplexed log applies its frame at `lsn`, `stream = aligned(d)` with `d = max_v − lsn`, `max_v` the highest version any stream holds (0 floor by saturation). Hence (a) the single-stream writer installed on that state (`Sequencer::home(epoch, stream.version(head))`) grants `max_v + 1` at `head + 1`, above every version of every stream (V1), and encodes it as stream 0, ordinal 0, offset `d` (`FrameCoordinates::aligned`); (b) each later frame it appends keeps `d`, so `stream` is the aligned map a non-multiplexed replay over a root of that writer (`FrameCoordinates::aligned_at`) fixes; (c) a non-multiplexed replay (N = 1) never reaches this branch, so its `stream` is unchanged. The multi-replay shell's mount on `read_stream` must re-read this branch.
- maps-to: SHARD-v1 §9 (park: the log goes back to today's writer), §11 F2 (aligned mode), V1.
- mutation-controls: keep `stream` at the default zero-offset coordinates in a multiplexed replay (the first frame after a park then holds a version at its log position, below the shards' versions); take `d` from home's stream alone (a shard's later version then collides); move `stream` in a shard-scope replay.

## SHARD-v1 §4: the serving layer opens a read across shards only at one complete version, and its feed emits each owned version once

- status: written 1258c501a5 (proved in `RTDB.Multi.ShardedServing`, bound in `shells/sharded-serving.json`; (a) shell-only; (b) takes `fresh_across`'s answer as complete on every touched shard, see the first question)
- question: (RT-A 2026-12-08) `fresh_across`'s marker branch (`shard/src/owner/reads/fresh.rs`) awaits every touched shard complete only through `marker.unwrap_or(v_r).max(v_r)`, then answers `readers.iter().map(ShardReader::real).fold(v_r, Version::max)`, each `real` read after the wait. A shard whose writer applied a real frame above the marker since answers that frame's version, which another touched shard was never awaited complete through, so `select` may read it at a version a later frame of that shard still lands at or below (V5). `select` maps a marker basis down first (`real_selector`), so the branch is reached only when the basis turns into a marker's between `real_below` and `fresh_across`. Should the final fold await completeness through its answer, or answer `max(v_r, real below the marker)` only? (b) is proved with `fresh_across`'s answer taken as complete on every touched shard; not weakened.
- answered: (RT-C 2026-12-08) fixed in source by 4f0917ba74 (only a real at or below `checked = max(marker, v_r)` joins the answer); the premise of (b) is now `RTDB.Multi.MarkerBasis.every_touched_shard_is_complete_through_the_answer` (see "SHARD-v1 follow-ups after 69d4bd95b5").
- question: (RT-A 2026-12-08) `ShardReads::every_shard` is the shards that run a writer or a lane here (`Sharded::reads`), not the shards the placement map gives a range. A query routes every owner of its places and is refused `rtdb.shard/incomplete` for one not running, but a read held for any statement, a statement that is not a query (`statement_shards` returns `every`), and the merged feed (`merged_changes`, whose progress is the least `complete` of the running streams) route only to running shards: a placed shard without a writer would be read short, and the feed would pass versions it may still write. Is every shard holding a range guaranteed a writer or lane whenever `shard_reads` answers, or should `every_shard` be home plus every shard holding a range? (d)'s non-query case and the feed take every shard holding a range as running (`Wellplaced.rangedRun`); not weakened.
- answered: (RT-C 2026-12-08) fixed in source by 9218f27e40 and b65f75c04e: `every_shard` is home plus every shard holding a range, a read or the merged feed over it refuses `SHARD_INCOMPLETE` for a placed owner without a reader, and `provable_through` is 0 over an unserved shard. `Wellplaced.rangedRun` is replaced by the theorem `a_ranged_shard_is_in_every_shard`, with the refusal, the feed and the provable laws in `RTDB.Multi.ShardedServing` (f) (see "SHARD-v1 follow-ups after 69d4bd95b5").
- note (RT-A 2026-12-08): bound against the current serving code: `open_query_view`, `open_sharded`, `view_claim`, `engine_snapshot`, `QueryFiles::replace_snapshot` and `require_erasures_masked` no longer exist (Pass J staged admission): (a) binds `Attachment::{admit_query, admit_sharded}`, (c) `AdmittedCut::open` via `AdmittedCut::open_read` (`check_erasure_pending`). (e)'s "each `(table, iid)` of a version at most once" is proved as the task's own control states it: each `(table, iid)` comes from one part only, the first holding it, with every write of that part to it (a batch writing an iid twice keeps both rows). The ascending feed is modelled; descending reverses the same groups.
- files: `rust/crates/session/src/serving/multi.rs` (`Attachment::{open_query_view, open_sharded, view_claim}`, `FeedPort::{changes, merged_changes}`), `rust/crates/cell/src/database_handle/sharded_read.rs` (`select`, `ShardCuts::{read, require_erasures_masked}`), `rust/crates/cell/src/database_handle/read_capture.rs` (`DatabaseRead::{sharded, cut, with_system_time_cap, into_engine_parts}`), `rust/crates/session/src/query_view.rs` (`engine_snapshot`, `QueryFiles::replace_snapshot`), `rust/crates/session/src/feeds/merged.rs` (`merged_change_page`, the per-version row dedupe).
- obligation: (a) at one shard (`shard_reads` is `None`) `open_query_view` is exactly today's `admitted_reply` then `open_admitted`, so the view-cache shell's obligation holds there unchanged, and `open_sharded` is the only other way a view is built; (b) every part of a sharded view reads at its own last batch at or below one version `v_r` that `fresh_across` answered, every shard read being complete through it, and the view's cut is `v_r` at the latest part time; (c) every part passes `require_erasures_masked` at its own cut before its rows are served; (d) `route` returns a superset of the shards owning any row the statement can read (a scan no predicate bounds routes to every shard); (e) the merged feed emits each version at most once and each `(table, iid)` of a version at most once, a stream contributing only above its `born`, and a cursor taken before a split or a merge resumes with no version skipped or repeated.
- maps-to: SHARD-v1 §4 ("Fresh read, several shards", change feed), V5; the view-cache and change-feed shells.
- mutation-controls: route a table-named read to home alone when one table is placed by a column; read a part at its own head above `v_r`; skip `require_erasures_masked` on parts other than home's; drop the `born` window (a receiver re-emits its adopted tail); dedupe rows within one part (a batch writing an iid twice loses a row).

## AUDIT4-B4 keeper range continuation

- status: written 5ecd97d8d4
- note: folded into Pass C5.
ruling: (coordinator 2026-12-07) folded into Pass C5 (blocked on source).
obligation: Each selected Logkeeper range birth has one exclusive cursor even when several selected intervals intersect it.
A predecessor remains present until its terminal page is fully consumed.
A merge successor replaces its terminal predecessors only when all predecessors held in the selection have terminated.
Busy preserves every input cursor, even when a sibling reports an expired floor.
maps-to: `keeper_ranges::{queries,advance_terminals}`, `PageSource::position`, `collect_owner_pages`.
mutation-controls: duplicate a range for disjoint intervals, promote a merge after one terminal while its other predecessor is still held, publish a terminal before the last entry is consumed, or return expiry from a page containing a Busy source.

## SHARD-v1 §7: the native TxStatus anchor in the view-cache shell

- status: written 85742084a5 (shell-only: five rules in `shells/view-cache.json` with six mutants; the handler is `native-api/src/grpc/session_service.rs` `v1_tx_status`, not `flight-sql/src/v1.rs`, which no longer exists)
- files: `rust/crates/flight-sql/src/v1.rs` (`v1_tx_status`), `verification/rtdb/shells/view-cache.json` (binding re-pointed mechanically to `tx_status(request.key, anchor, …)`).
- obligation: a receipt read still passes session admission after the anchor is decoded; the anchor only chooses the shard the receipt is read at, never the admission.
- maps-to: the view-cache shell's "Flight passes transactions and receipt reads through session admission".
- mutation-controls: read an anchored receipt through the handle without `admit_attached`; resolve the anchor's place before the attachment is admitted.

## SHARD-v1 §6.2: a session write's joined read across shards in the funded-clock-range shell

- status: written 1c14cce2e2 (part (b)'s agreement of the parts holding a row is a premise of `materialization_finds_a_row_on_any_part_holding_its_table`, as the spec states it)
- pass-A-reconcile (RT-B): unaffected by 3006f24173 (all nine rules survived it). d3b8d044b9 then deleted the across-shards path: the rules "an across batch's base is home's part re-cut at the read's version", "materialization looks an entity up in the base and every other part holding its table" and "the anchor chooses only the request's place" and the shell_gate test are gone, so `RTDB.Multi.JoinedRead`'s across-shards laws (`an_across_write_seals_its_claim_at_the_read_s_version`, `materialization_finds_a_row_on_any_part_holding_its_table`, `the_anchor_never_chooses_the_claim` and their controls) now bind no live code and should be retired; the one-shard laws, `part_at` and `anchor_write` keep their rules. Not yet retired: left for a fresh batch.
- re-bound under §6.2 (RT-B): 67f2e3c84e restored the across-shards path, so nothing is retired. `shells/funded-clock-range.json` again holds "the anchor chooses only the request's place and the claim is sealed from the evidence alone" (`placed_write.rs`, `Across::anchor`), "an across batch's base is home's part re-cut at the read's version" (`SqlResolve::open_across`, `part_at(home, shards.cut)`) and "materialization looks an entity up in the base and every other part holding its table, keeping the first found" (`peers`, `entities_ever` on each peer, `or_insert`), and `shell_gate.ShellTests.test_a_session_write_s_joined_read_across_shards_seals_its_claim_at_the_read` mutates all three; `an_across_write_seals_its_claim_at_the_read_s_version`, `materialization_finds_a_row_on_any_part_holding_its_table`, `the_anchor_never_chooses_the_claim` and their controls bind live code again (JoinedRead's header re-cited in aa4e078542).
- restore-reconcile (RT-A): moot. 67f2e3c84e restored the across-shards path and the three rules and the shell_gate test (`test_a_session_write_s_joined_read_across_shards_seals_its_claim_at_the_read`), so every law of `RTDB.Multi.JoinedRead` binds live code again and none is retired. The header now cites `ClaimEvidence::basis` for the retired `claim_scope` (f8c685522d).
- files: `verification/rtdb/shells/funded-clock-range.json` (unchanged: its rules still match, but pin only the one-shard path of `rust/crates/session/src/connection/placed_write.rs` (`batch_at`), `rust/crates/session/src/node_runtime/database.rs` (`open_batch`, not the new `open_across`) and `rust/crates/resolve/src/resolver/writer_batch.rs` (`entities_ever` on the base, not on `peers`)); `rust/crates/fold-persisted/src/read.rs` (`part_at`); the former text inclusions did not mount those callers.
- obligation: (a) a session write still resolves at the one linearizable read it opened and seals its claim at that read's cut: at one shard as before, across shards through `open_across` on every part of that read, its base home's part re-cut by `part_at` at the read's version `v_r`, so `claim_scope(base.cut().basis)` is `v_r` (home wrote nothing between its part's cut and `v_r`); (b) `materialize` looks an entity up in every part holding its table and takes the first found, and the parts holding a row agree on its `_id` and locality value; (c) the request's anchor (`Across::anchor`) only chooses the shard that decides it, never the claim.
- maps-to: the shell's "the attachment seals its recorded reads at the original linearizable cut", "the placed resolver uses the supplied read and the attachment resources", "materialization uses the resolver's attachment files and budget" and "materialization binds the read footprint to the original batch cut"; widen them to pin the across-shards path too.
- mutation-controls: open an across-shards batch at a fresh read instead of the opened one; drop `part_at`, sealing the claim at home's part's own cut instead of the read's (a peer's write between the two then reads stale forever); let `part_at` accept a cut below the part's; look an entity up only in home's part; anchor at `Home` a write whose places all lie on another shard.

## A placed row moves as a delete at its old place and a put at its new one

- status: written 1d9e33e1ce
- note (RT-B): the staging order is bound at `stage_put` (moves' deletes, then puts) and `assemble_since` keeps the buffer's append order (`owned_event_batch` builds rows "in the same row order as the events"), so `session_ops` lowers the move as a `DeletePlaced` then a `Put`, the order `note_keyed` admits; that order through `table_events` is relied on, not bound. The delete's valid interval is bound to the `_valid_from`/`_valid_to` columns `stage_put_with_iids` reads on its row path; its `mutation_put_batch` fast path is not bound here.
- files: `rust/crates/tx/src/transact/db_writer.rs` (`Reads::note_keyed`, `PlacedWrite`, `PlacedRow`, `vacated_iid`), `rust/crates/tx/src/transact/candidate.rs` (`key_placed`, `key_placed_delete`, `count`), `rust/crates/resolve/src/resolver/mutation_encoding.rs` (`stage_put`, `stage_moves`), `rust/crates/resolve/src/resolver/transaction_sql/sql_argument_table.rs` (`try_argument_table`), `rust/crates/resolve/src/resolver/transaction_sql.rs` (`execute_lowered`), `rust/crates/resolve/src/lower/dml.rs` (`RowKind::Put { read_at }`, `update_put`, `put_columns`) (ex-lower: the `PREVIOUS_IID` column-name contract became the typed `read_at` field).
- obligation: within one decision a row of a column-placed table is keyed at one iid, except that a put at a new iid is admitted once, only after a delete at its keyed iid, and the row then lies at the new iid with the old one vacated; any other second iid is refused `rtdb.place/locality`; an UPDATE whose new locality value keys a row at an iid other than the one it was read at stages a delete at the old iid over the update's valid interval before its put; the decision's tallies count the vacated place's row as present before and absent after; an insert, an update keeping its locality value, and any write to a home table or a table placed by `_id` stage exactly as before (N = 1).
- maps-to: SHARD-v1 §7 (iid row; the spec is silent on a row's identity across a move, so a move is a delete plus an insert of a new iid), §6.1 (participants from the rows written), V6.
- mutation-controls: admit a put at a new iid without a prior delete (two live rows); admit a second move in one decision; stage the move's put before its delete; drop `stage_moves` (the old row stays live); count the vacated row as absent before the move.

## A move of a placed row across shards is one cross-shard transaction

- status: written 5f2c633c5a (un-mooted at 67f2e3c84e, which restored `placed_route.rs` and `shard/src/**`; formerly retired with d3b8d044b9). Proved in `RTDB.Writer.PlacedCrossMove`, bound in `shells/placed-row-keys.json`. The all-or-nothing clause and the concurrent-serialisation clause are stated premises, not discharged: §6.3 ("the coordinator, its reads at v − 1 and its shares", "a lost or refused cross-shard ending") and §13 A4 (`claim_cut` across shards) are still todo, and §6.2 (`RTDB.Multi.JoinedRead`) gives only that a claim sealed at its read's version fails on a later write touching it, which `a_write_read_before_the_move_is_refused` reuses
- follow-up (RT-A, coordinator ruling 2026-12-08), premise half (b) discharged in 249f5d2f33: a write deciding on the moved row's NEW place's shard reads the old place only through the cross-shard read at `v - 1` (`split_keys` sends the row's point to the old place's owner and the claim's `CutTime` to every shard, `ReadSet::adopt` merges by `max`), so a claim validated there fails on any write at the old place in `(basis, v - 1]`: `RTDB.Multi.ClaimCut.a_write_at_the_old_place_fails_the_claim_on_the_new_place_s_shard`, bound in `shells/claim-across.json`. Half (a), the participant slot hold, is owed by the §6.3 coordinator task.
- follow-up (RT-A, coordinator ruling 2026-12-08), premise half (a) discharged in 4de6c28f39: a one-shard write at the OLD place is serialised against the move by the participant hold: the old place's owner is a participant (`cross_participants` over `row_places`), it is granted nothing while the slot holds it (`SlotLedger::holds` in `grant_for`), and once its ending lands the next grant pushes the ending, folded before the next decision: `RTDB.Multi.SlotHold.a_one_shard_write_at_the_old_place_is_serialised_against_the_move`, bound in `shells/slot-hold.json`. With half (b) the premise "a concurrent write … never resurrecting the row at its old place" is discharged.
- question: (RT-B) is a concurrent write of the moved row checked against the move's delete when it decides on the new place's shard rather than the old one? Its claim then sees the old place only through a cross-shard read at `v − 1` (A4), so "never resurrecting the row at its old place" rests on A4's `claim_cut` covering the old place's share. Discharge the premise when §6.3 and A4 are written, or say whether a one-shard write at the old place racing a cross-shard move is meant to be serialised by the slot hold (§6 participant hold) instead.
- status (slot-hold follow-up, coordinator ruling 2026-12-08): written 9051831f95 (`the_slot_hold_orders_an_old_place_write_around_the_move`, `an_old_place_write_is_read_by_the_move_or_reads_its_delete`, control `a_grant_past_the_hold_decides_between_the_slot_and_its_ending`; the hold in `Home::{grant_for, grant_slot_for}` bound in `shells/placed-row-keys.json` with two mutants. Discharges the old-place half of the concurrency premise; a write deciding on the new place's shard still rests on §13 A4, claimed by RT-A)
- files: `rust/crates/session/src/connection/placed_route.rs` (`operation_places`, `name_statement`; `refuse_cross_move` and `cross_move` removed), `rust/crates/shard/src/owner/writer.rs` (`row_places` over `Effect::DeletePlaced`), `rust/crates/tx/src/transact.rs` (`ResolvedTransact::retaining_places`), `rust/crates/tx/src/transact/db_writer.rs` (`Reads::note_keyed`) (lane move).
- obligation: an update moving a row of a column-placed table from a place shard A owns to one shard B owns resolves to a placed delete at the old iid and a put at the new iid in one decision; its participants include A and B; `retaining_places` gives A's share the delete and B's the put; the transaction commits on both or neither (§6 atomicity), so no cut shows the row at both places or at none; a concurrent write to the same row either serialises before or after the move or is refused, never resurrecting the row at its old place.
- maps-to: SHARD-v1 §6.1-§6.3 (participants, shares, all-or-nothing), §7 (iid row; a move is a delete plus an insert, the spec being silent on identity), V3.
- mutation-controls: drop the delete's shard from the participants; send the delete to the new place's shard; settle the put's share without the delete's; anchor a move at the old place's shard only without coordinating it.

## RESTORE-OPEN: authenticated Restored-record opening through FrameHeader.restore_digest

- status: written 362bed391b
- files: `rust/crates/history/src/lineage/restore.rs`, `rust/crates/history/src/frame_header.rs`, `rust/crates/history/src/frame_header/restored.rs`, `rust/crates/history/src/basis/marker_bytes.rs`, `rust/crates/tx/src/log_entry.rs`, `rust/crates/writer/src/record_protection.rs`, `rust/crates/log/src/segment_log.rs` and `rust/crates/adapter-server/src/protocol/seal_evidence.rs`.
- obligation: a verified opening determines the physical slot, marker version, cap version, optional cap instant, previous marker and commit instant through `FrameHeader.restore_digest`, the header and the exact batch seal. The canonical plaintext is closed. A reader or replay recomputes the digest from the decrypted entry and faults the writer on disagreement. The shared `restore_cap_time_micros` determines the data instant at a positive cap. A marker commits strictly later. `Restored` control records are excluded from segment puncture.
- maps-to: `spec/log.allium`, `verification/rtdb/RTDB/Log/FrameCommitment.lean`, `verification/rtdb/dependencies/receipt_lifetime/opening.rs` and `verification/rtdb/shells/frame-commitment.json`.
- mutation-controls: an extra-byte plaintext accepted at encode (`restore_digest_from_plaintext`) or verify (`decode_canonical` / `verify_restored_opening`); skipping `restore_digest` recomputation in `agrees_with_header` / `open_payload`; puncturing a `Restored` control record in `puncture_segment_records` / `puncture_frame`; keying the puncture exemption on `header.restore_digest.is_some()` alone instead of the decoded `Record::Restored` kind in `LogRecordProtection::puncture`, `SegmentLog::puncture_frame`, or `puncture_segment_records`.

## RESTORE-CHAIN: authenticated restore chain walk to birth or RestorableFloor

- status: written d3244e7ae5 (against 374e2d8db9; the first control, an entry accepted after a birth-terminated link, is now refused by the unmodified verifier: `an_entry_after_a_birth_terminated_link_is_refused`)
- files: `rust/crates/cell-records/src/seal_history.rs` (`SealHistory::restore_chain`, `ChainEnd`, `RestoreChainPage`), `rust/crates/cell/src/head_access.rs` (`HeadAccess::restore_chain`), `rust/crates/adapter-cell/src/heads/route/seal_history.rs` (`BoundHeads::restore_chain_page`), `rust/crates/adapter-protocol/src/seal_evidence.rs` (`verify_restore_chain_page`, `verify_restorable_floor`), `rust/crates/adapter-server/src/verbs/directory.rs` (`restore_chain_request`, `restore_chain_reply`) (lane moved-restore-opening, RESTORE-OPEN-v2).
- obligation: each link's `previous_marker` equals its predecessor's `marker_position`; the walk ends either at `Birth` (oldest link has `previous_marker == None`) or at `Floor` carrying valid authenticated `RestorableFloor` evidence whose floor lies strictly above the retired predecessor marker, never silent truncation; `restore_chain` and `last_restore` enforce exactly `HeadEvidence` read authorization.
- maps-to: `allium/rtdb-multi.allium` restore chain and restorable floor; `rust/proto/rtdb.adapter.v1.proto` `RestoreChainPage`.
- mutation-controls: a chain skipping a link (`newer.previous_marker != Some(older.marker_position)` accepted); a `Floor` end without valid `RestorableFloor` evidence (or with `floor.cut.position <= stopped_at`); a `Birth` end accepted when `previous_marker` is `Some(_)`.
- note: (kernel3 lane 11) the `Succession` end is deleted from `ChainEnd`, `VerifiedChainEnd` and `RestoreChainPage` (field 5 reserved), and `SealHistory::predecessor` resolves only an indexed `Restored` opening or refuses `Unsealable`. Production now has exactly the three ends `RTDB.Serve.RestoreChain.PageEnd` models; see "Restore chain ends and placed genesis after composed-successor retirement".
- question: (RT-B 2026-12-07) the obligation is false of the client verifier as written. `verify_restore_chain_page` (`adapter-protocol/src/seal_evidence.rs`) checks a link only `if let Some(expected) = expected_marker`, and sets `expected_marker = fields.previous_marker` after each entry. Once an entry with `previous_marker == None` (the oldest restore) has been accepted, `expected_marker` is `None` again, so any further authenticated `SealedRestore` of the same database is accepted unchecked. Counterexample: `from_marker = None`, entries `[A{marker 5, previous None}, B{marker 9, previous None}]`, end `Birth`: A passes (first entry), B passes unchecked (expected is `None` after A), and `Birth` passes (expected is `None` after B), although `A.previous_marker != Some(B.marker_position)`. This is the first mutation control ("a chain skipping a link accepted") holding of unmutated code. Suggested fix before the proof: refuse any entry after one whose `previous_marker` is `None` (e.g. track `expected: Option<Option<u64>>`, with the outer `None` only before the first entry when `from_marker` is `None`), so the page is a chain ending in `Birth` only at its last entry. The server walk (`SealHistory::restore_chain`) already stops at `previous_marker == None`. Released the claim.

## X1f': query_clock drops its explicit argument (observed statement instant floor only)

- status: written 7c887166f5
- files: `rust/crates/fold-core/src/temporal/basis_step.rs` (`query_clock`), `rust/crates/fold-core/src/temporal/basis.rs` (`query_clock`), `verification/verus/temporal/laws.rs`, `verification/verus/temporal/link_projection.rs`, `verification/rtdb/RTDB/Core/Temporal/Basis.lean`, `verification/rtdb/RTDB/Core/Temporal/Laws.lean`, `verification/rtdb/link/areas/temporal/Equivalences.lean` (lane gx-effects, X1f').
- obligation: `query_clock(observed, cut) = max(observed, cut) >= cut`; pinned `SET CLOCK_TIME` instants bypass `query_clock` through `StatementInstant::pinned` and are never floored. Update the Verus `temporal` area (`a_slow_clock_still_reaches_the_cut`, `query_clock_projects_to_the_link`), Lean `RTDB.Core.Temporal.query_clock` and `link_query_clock` to the two-argument signature `(observed, cut)`.
- maps-to: Pass G `RECONCILED.md` §2 (`StatementInstant`), §3.1, §5 invariant 25, cross-pass X1f'.
- mutation-controls: keep `ignore_the_read_cut_in_the_query_clock` (returning `observed` without flooring to `cut`, must fail).

## SUBSALT-HIDING: domain-separated derived sub-salts for restore and fork-filter openings

- status: written 036130c51b
- files: `rust/crates/log/src/frame_header.rs` and `rust/crates/history/src/lineage.rs` (`ForkGenesis::decode`, `ForkFilterOpening::verifies`, `restore_open_salt`, `fork_filter_salt`, `restore_digest`, `fork_filter_digest`), `rust/crates/tx/src/log_entry.rs` (`agrees_with_header`), `rust/crates/unit-store/src/record_payload.rs` (`RecordPayload::{restore_open_salt, fork_filter_salt, restored_opening, fork_filter_opening}`, `RecordKeys::{open_staged_raw, open_staged}`) (lane moved-restore-opening, RESTORE-OPEN-v2).
- obligation: every keyless opening carries a domain-separated derived sub-salt (`salt_r = H("rtdb/restore-open-salt/v1\0" || salt)` for restore openings; `salt_f = H("rtdb/fork-filter-salt/v1\0" || salt)` for fork-filter openings, with `filter_digest = H("rtdb/fork-filter/v2\0" || salt_f || filter)`), never the record salt itself; given an opening, the record salt is not derivable beyond SHA-256 preimage resistance, so `record_leaf` and public `FrameHeader.digest` (`hiding_digest`) keep hiding the full record; restore and fork-filter domains are strictly separated (`salt_r != salt_f != salt`); v1 `rtdb/fork-filter/v1\0` is refused; record salts remain fresh `SystemRandom` per payload and no non-Restored record is built with a salt taken from an opening.
- maps-to: `dev/doc/bounded-writer-cutover.md` FORMAT 226; `verification/rtdb/shells/fork-filter-opening.json`; `verification/rtdb/shells/frame-commitment.json`.
- mutation-controls: an opening built directly from the record salt (`salt` instead of `salt_r` or `salt_f`); restore and fork-filter domain tags swapped (`rtdb/restore-open-salt/v1\0` vs `rtdb/fork-filter-salt/v1\0`, or `rtdb/restore-open/v1\0` vs `rtdb/fork-filter/v2\0`).

## Pass B — redirect the retired log-machine proof sources

- status: todo
- note: the `admission_bounds` and `cursor_decision` mounts and the `supported_codec` binding are still present. The `intake` mount is deleted with its source, which only tests called.
- In `verification/verus/fold/proof.rs`, replace the mounts for `admission_bounds`, `cursor_decision` and `intake` with a mount of the pure section-routing and snapshot-restore decisions once Pass P extracts their proof kernel.
- In `verification/verus/fold/area.json`, replace the `proof::admission_bounds::*`, `proof::cursor_decision::*` and `proof::intake::*` required-function bindings and their mutation controls with section-fold controls for whole-entry refusal, unique family ownership and complete snapshots.
- In `verification/verus/codec/proof.rs` and `verification/verus/codec/area.json`, replace the `supported_codec` mount and required-function binding with the owner schema readability decision.
- The former `fold` oracle fixture belongs to the historical registration at `b4033d9565fb016431455682a23aba12fb63d3f5`.
- The catalog digest still binds `FoldImage::folded`, whose two fields production never sets. They go with the next change of the top page format.

## Pass C1 — `Standing::step`

- status: written f0ea10658f (Lean laws, ablation controls and `shells/standing.json`; RTDBTakeover not retired, see question)
- C1-lifecycle-acts: written adb43abee0 (source 2b351218a1 resume, a49d53c14d suspend; `RTDB.Cell.StandingActs`: the landed park's seat released before the exact report and hygiene, a resume retiring through the suspension's writer epoch and serving only after its successor's seat lands; three controls; the shell rules and mutants are the source commits' in `shells/standing.json`)
- split from: Pass C (coordinator ruling 2026-12-07); format and design sources under Pass C.
- files: `rust/crates/standing/src/lib.rs` (`Standing::step`), `rust/crates/cell/src/lifecycle/acts.rs` (`suspend`, `resume`) (lane cx-control).
- obligation: `Standing::step` totality over `Live`, total refusal on `Ended`, quarantine blocking terminal seals, and Amendment 8 suspension invariants (no idle seat while `Suspended`, floor raises and pool moves preserving `SuspensionId`, `expected_head` CAS returning `(current_head, current_version, suspension_identity)` on mismatch).
- maps-to: `allium/rtdb-multi.allium` (`ControlPlaneStandingAndDue`), `passes/C-control-plane/RECONCILED.md` §5, `DEVIATIONS.md` Amendments 6, 7, 8, 11.
- mutation-controls: allow an event after `Standing::Ended`.
- retire: Retire `RTDBTakeover` (and its composition into `RTDB.tla`) and `RTDBTakeoverReceipts` in the commit that lands these laws, unless another C item replaces them.
- ruling: retirement moves to a new task, Pass C6 (Lean laws for writer takeover replacing `RTDBTakeover` and `RTDBTakeoverReceipts`; that commit deletes the TLA modules).
- ruling: defects routed (resume: retire_through = suspension writer_epoch, successor = writer_epoch+1, complete after the successor is seated; suspend: release the tenancy once the park seal has landed, retry report and hygiene separately).

## Pass C2 — `SealPlan`, `ReportPosition` and the due set

- status: written d297717f68 (Lean laws, ablation controls and `shells/due-report.json`; "fire once" assumes a `Done` item leaves the stored set, which `records` owns and the shell does not bind)
- split from: Pass C (coordinator ruling 2026-12-07); format and design sources under Pass C.
- files: `rust/crates/writer/src/due.rs` (`ReportPosition`, `DueSet::apply_report`, `Release::join`, `derive`), `rust/crates/cell/src/lifecycle/acts.rs` (`SealPlan`, `LifecycleActs::execute_seal_plan`), `rust/crates/cell-due/src/due_runner.rs` (`report_due`, `DueRunner::{fire_purpose, fire_work, record_failure}`) (lane cx-control).
- obligation: `SealPlan{cover, seal, exact}` + `ReportPosition` (`Cover < Sealed(lsn)`) superset invariant: stored report is always a superset of what the committed head owes; equal covers join toward firing (`App` earlier instant, `Release::Superseded` over `AtEnd` by lease generation); `Release::AtEnd` fires only on `End{Dropped}` without waking; Amendment 7 row deadlines defer while suspended and fire once after resume.
- The deleted source-cursor due branch is archived with the [pre-removal Pass C2 task](https://github.com/bijectionhq/rtdb/blob/723fad63497994a47db0aa2a93de13ee2389a6d5/PROOF-TASKS.md#pass-c2--sealplan-reportposition-and-the-due-set).
- maps-to: `allium/rtdb-multi.allium` (`ControlPlaneStandingAndDue`), `passes/C-control-plane/RECONCILED.md` §5, `DEVIATIONS.md` Amendments 6, 7, 8, 11.
- mutation-controls: let a cover outrank `Sealed` at the same version; let `Release::AtEnd` beat `Superseded` in join or fire on a live head; drop a row deadline while `Suspended`.

## Pass C3 — `LifecycleDesk` receipt idempotence

- status: written c95a03b8a0 (sequential admission; see ruling for concurrent retries)
- split from: Pass C (coordinator ruling 2026-12-07); format and design sources under Pass C.
- files: `rust/crates/cell/src/lifecycle/desk.rs` (`LifecycleDesk::admit`) (lane cx-control).
- obligation: `LifecycleDesk` typed receipt idempotence under `ReceiptKey` + single per-pool `expired_through` watermark.
- maps-to: `allium/rtdb-multi.allium` (`ControlPlaneStandingAndDue`), `passes/C-control-plane/RECONCILED.md` §5, `DEVIATIONS.md` Amendments 6, 7, 8, 11.
- mutation-controls: none listed in the original task; add one ablation theorem per guard of `LifecycleDesk::admit` (a repeated `ReceiptKey` re-applying, the watermark taken per database instead of per pool).
- ruling: defects routed to source (C3: losing finish_receipt answers from the recorded receipt; creation conditional on the read watermark. C4: Conflict on an absent record rejoins, never Displaced). Pure-step extraction for Verus routed. Existing shell proofs stand; Verus contracts follow the extraction.
- status (C3-concurrent): written 04f6261bd5, f5c2a53751 (`RTDB.Cell.ReceiptRace`: concurrent-retry and expiry laws, ablation controls, shell rules for cleanup, readback and re-check; Verus contracts not written, see question)
- status (C3-Verus): written 37f8376c13 (`verification/verus/receipt_step`: ghost-only contracts `admits`/`finishes` in place on `receipt_step.rs` over a4f401bd49's i128 skew check, laws, controls, and `link_admission_code`/`link_finish_code` to `RTDB.Cell.ReceiptRace.{admitStep, finishStep}`)
- note (C3-Verus, RT-B 2026-12-07): both questions below are answered: ghost-only annotations in product files are allowed (takeover brief, "Verus in place"), and a4f401bd49 replaced `saturating_add` with the suggested i128 comparison.
- question (C3-Verus, RT-B 2026-12-07): in-place Verus contracts on the extracted steps are product-source edits (`#[cfg_attr(verus_keep_ghost, verus_spec(...))]`, a cfg-gated `verus!` block of spec fns, `use vstd::prelude::*`), as every RTDB Verus area carries them in the file it mounts; RT-B was told never to change product source and the edit was refused, so no area is landed. A ready patch (contracts only, no behaviour change) is at `~/code/rtdb-claude-proof-b/target/rtb-c3c4/proposed-contracts.patch` (`git apply -p0`). Who may add ghost-only annotations to `rust/crates/cell/src/{lifecycle/receipt_step,membership/renew_step,membership/snapshot_step}.rs`?
- question (C3-Verus, RT-B 2026-12-07): even annotated, `admit_receipt_step` cannot verify as written: it calls `i64::saturating_add`, and vstd 0.2026.11.20 (`std_specs/num.rs`) specifies `saturating_add` only for unsigned types, so Verus rejects the call. Suggest the exact comparison `issued_at_millis as i128 > now_millis as i128 + max_future_skew_millis as i128` (equal to the saturating form on every input: they differ only at `issued_at_millis == i64::MIN`, which is already `Expired`). `finish_receipt_step` needs no source change. The patch states both contracts as `admits`/`finishes`, which are `admitStep`/`finishStep` of `RTDB.Cell.ReceiptRace` with `cloned` for the generic outcome; the four laws (a finished receipt is never replaced, the loser answers the recorded outcome, dispatch only above the watermark, at or past the key refuses as expired) follow from them.
- context (C3-concurrent, RT-B 2026-12-07): Verus contracts on `admit_receipt_step` and `finish_receipt_step` are not written. An RTDB Verus area includes its source file whole through `#[path]`; `lifecycle/desk.rs` imports `async_trait`, `sha2`, `rtdb_store` and `crate::records`, and the steps take `ReceiptRecord` and `LifecycleOutcome` (`Vec<u8>`, `Pool`, `Db`, serde) and compare `[u8; 32]`. Contracts need the two steps in a self-contained module (for example `lifecycle/receipt_step.rs`, generic over the outcome and taking the fingerprint match as a `bool`), a product-source move this lane may not make. `admitStep` and `finishStep` in `RTDB.Cell.ReceiptRace` state the contracts the Verus area should carry once they move.
- finding (C3-concurrent, RT-B 2026-12-07): `ControlRecords::delete_unfinished_receipt` reads the receipt and then deletes it unconditionally (`reg.delete`). Between the read and the delete another caller that confirmed before the watermark advance can finish the receipt, and the delete then removes a finished receipt that caller answered from; a third in-flight caller can then finish a receipt recreated by a later begin and answer a different outcome. `Controls.an_unguarded_cleanup_removes_an_answered_receipt` reaches this. The model takes the cleanup as one conditional step; the code would match with `delete_tagged(&reg_key, &existing.tag)` (it exists in `rtdb_store::register`). Routed to source; the laws stand for the conditional delete.
- note: fixed in 012bcbc700; the ReceiptRace laws now hold of the source.

## Pass C4 — `MembershipAgent` and `PoolMembership`

- status: written fc6877bd6d (Lean laws, ablation controls and `shells/membership.json`; Verus contracts pending, see ruling)
- split from: Pass C (coordinator ruling 2026-12-07); format and design sources under Pass C.
- files: `rust/crates/cell/src/membership/{agent,pool}.rs` (`MembershipAgent::renew_once`, `PoolMembership`) (lane cx-control).
- obligation: `MembershipAgent` conditional own-tag writes entering terminal `Displaced` with bounded park-all drain on foreign tag conflict, and `PoolMembership` three-valued `Live | Absent | Unknown` liveness.
- maps-to: `allium/rtdb-multi.allium` (`ControlPlaneStandingAndDue`), `passes/C-control-plane/RECONCILED.md` §5, `DEVIATIONS.md` Amendments 6, 7, 8, 11.
- mutation-controls: collapse stale `PoolMembership` into `Absent` instead of `Unknown`.
- ruling: defects routed to source (C3: losing finish_receipt answers from the recorded receipt; creation conditional on the read watermark. C4: Conflict on an absent record rejoins, never Displaced). Pure-step extraction for Verus routed. Existing shell proofs stand; Verus contracts follow the extraction.
- status (C4-rejoin): written d3c337f8d8 (Lean laws and controls; Verus contracts wait on the question below) (source landed bd77185162: an absent expired record rejoins by Absent-CAS; Displaced only for a present foreign record; pure steps extracted). Update the Lean laws and controls to the narrowed displacement rule, and add Verus contracts on the extracted pure steps.
- note (RT-A, C4-rejoin): `RTDB.Cell.Membership` now models `renew_once`'s classification (`classify`: the write, the readback after a conflict, the Absent-CAS rejoin and its reread) and `renew_step` with `ConflictForeignPresent`/`ConflictAbsent`/`TransportError`. Laws: `only_a_present_foreign_record_displaces`, `a_foreign_outcome_is_a_present_record_read_after_a_conflict`, `a_transport_error_never_displaces`, `an_absent_record_is_rejoined_by_absent_cas`, `an_absent_record_lapses_to_an_absent_cas_rejoin` (no last tag, so the next write expects absence), `an_absent_record_drains_nothing`. New controls: displace on an absent record (the pre-bd77185162 rule), keep the last tag on an absent lapse, classify a readback error as foreign, classify a conflict without its readback. `shells/membership.json` and its mutants were rebound by bd77185162 and pass.
- status (C4-Verus): written 5fb295f9cb (`verification/verus/membership_step`: ghost-only contracts `plans`/`renews` on `renew_step.rs` and `snapshot_fresh`/`looks_up_writer_key`/`looks_up_node` with loop invariants on `snapshot_step.rs`, laws, controls including the listed stale-to-`Absent` collapse, and `link_renew_code` to `RTDB.Cell.Membership.renew`; `shells/membership.json` admits the cfg-gated loop invariant)
- note (C4-Verus, RT-B 2026-12-07): both questions below are answered by the takeover brief and a4f401bd49 (`matches!`, `checked_sub`, `match`, indexed loop, `as_slice`). The finding on saturation stands: `snapshot_fresh` states the code's saturated age, so `fresh`/`lookup` are not linked to Lean (they differ when `max_staleness_millis == i64::MAX`); only `renew` is. The lookup contracts also state that `Live` is the first unexpired match, as `List.find?` in `lookup`.
- question (C4-Verus, RT-B 2026-12-07): in-place Verus contracts on the extracted steps are product-source edits (`#[cfg_attr(verus_keep_ghost, verus_spec(...))]`, a cfg-gated `verus!` block of spec fns, `use vstd::prelude::*`), as every RTDB Verus area carries them in the file it mounts; RT-B was told never to change product source and the edit was refused, so no area is landed. A ready patch (contracts only, no behaviour change) is at `~/code/rtdb-claude-proof-b/target/rtb-c3c4/proposed-contracts.patch` (`git apply -p0`). Who may add ghost-only annotations to `rust/crates/cell/src/{lifecycle/receipt_step,membership/renew_step,membership/snapshot_step}.rs`?
- question (C4-Verus, RT-B 2026-12-07): even annotated, only `plan_renew` and `should_install_snapshot` verify as written. `renew_step` calls `Option::is_some_and` (no vstd spec; suggest `matches!(prior_expiry, Some(expiry) if now_millis >= expiry)`); `is_snapshot_fresh` calls `i64::saturating_sub` (vstd specifies it only for unsigned types; suggest `now_millis.checked_sub(updated_at_millis)` with `None` read as fresh when `now_millis < updated_at_millis` and as `max_staleness_millis == i64::MAX` otherwise, which keeps the saturating result); `lookup_by_writer_key`/`lookup_by_node` call `Option::filter` (no vstd spec) and `slice::iter().find` with an unannotated closure, and compare `Option<[u8; 32]>` (no vstd `PartialEq` spec for arrays). Suggest a `match` on the snapshot and an indexed `while` loop over `members` comparing `key.as_slice() == writer_key.as_slice()` (`<[T]>::eq` is specified); the loop invariant is a proof-lane annotation. The patch's contracts (`renews`, `plans`, `looks_up`, `snapshot_fresh`) already state be1c9003b7's rule: `ConflictOwnPresent` adopts its tag (live before its expiry, lapsed with `Some(tag)` at or past it), only `ConflictForeignPresent` displaces, and a missing or stale snapshot is `Unknown`, never `Absent`.
- finding (C4-Verus, RT-B 2026-12-07): `is_snapshot_fresh` saturates the age, `RTDB.Cell.Membership.fresh` does not: with `max_staleness_millis == i64::MAX` (reachable, `PoolMembership::new` only floors it at 1) and an age past `i64::MAX`, the code answers fresh and the model stale. Harmless in practice; the patch's `snapshot_fresh` states the code's saturating rule.
- context: (RT-A 2026-12-07, Verus half of C4-rejoin) the extracted pure steps cannot take in-place Verus contracts where they are: `plan_renew`/`renew_step` sit in `membership/agent.rs` beside `async_trait`, `parking_lot`, `tokio_util` and `rtdb_store` imports, and `should_install_snapshot`/`is_snapshot_fresh`/`lookup_by_*` in `membership/pool.rs` beside `parking_lot` and `crate::records`; every Verus area mounts a dependency-free file by `#[path]` (`limit_bounds.rs`, `*_step.rs`). Recommendation: move the pure steps to `membership/renew_step.rs` and `membership/snapshot_step.rs` (the lookups over a generic member slice, `MemberRecord` stays outside), then the contracts go there under a `membership` area. Not written until that source move lands.
- finding: (RT-A 2026-12-07) `renew_once` takes any present record after a conflict as foreign (`Ok(Some(_foreign))`) without comparing it with its own node and role. If a renewal's CAS applies but its reply is lost (`TransportError`, state keeps the old tag), the next renewal conflicts against the agent's own newer record, reads it present, and displaces itself: the node parks every database and exits fatally. The model states the rule as the source has it (`classify` reads `present` as foreign); the defect is in the source rule. Suggest: a readback whose record names this node (and its incarnation) is adopted as the observed tag instead of displacing.
- note: fixed in be1c9003b7.
- status (C4-own-adoption): written 2d5552fe7f (`RTDB.Cell.Membership`: `Readback.own`/`Outcome.conflictOwn` model the readback of this process's own record (same node and instance) and its adoption; laws `a_lost_cas_reply_never_displaces`, `an_own_record_read_after_a_conflict_displaces_only_after_a_foreign_reread`, `an_adopted_own_record_is_observed_and_never_displaces`, `an_unexpired_own_record_is_adopted_live`; control `a_lost_reply_read_as_foreign_displaces_its_own_agent` (the pre-fix rule); `a_foreign_outcome_is_a_present_record_read_after_a_conflict` now requires a foreign readback or reread).

## Pass C5 — `PoolFeed` LKVIEW-v1 cursors

- status: written 5ecd97d8d4 (source eaaf0cfb00, cut over in aa14ee7eba, 4d8573d77b; `RTDB.Cell.PoolFeed`: per-range `More` advancement, retention drain through the range's own terminal page, successor expansion with the merge gate, the one-cursor-per-range initial position, repair from the expired cursor's own position with a refused replay returned at the same position; six controls, the four listed among them; `shells/pool-feed.json` gains five rules with eleven mutants)
- split from: Pass C (coordinator ruling 2026-12-07); format and design sources under Pass C.
- files: `rust/crates/pool-feed/src/lib.rs` (`FeedPosition`, `classify_head`, `PoolFeed`, `FeedSubscription`) (lane cx-control).
- obligation: `PoolFeed` LKVIEW-v1 opaque `FeedPosition` per-range cursor advancement, closed-range retention drain, successor expansion, and lossless `keeper_floor` repair.
- maps-to: `allium/rtdb-multi.allium` (`ControlPlaneStandingAndDue`), `passes/C-control-plane/RECONCILED.md` §5, `DEVIATIONS.md` Amendments 6, 7, 8, 11.
- mutation-controls: none listed in the original task; add one ablation theorem per guard (a cursor advanced past an unconsumed range, a closed range dropped before its retention drain, a successor not expanded, a `keeper_floor` repair that loses a position).
- source: landed (eaaf0cfb00 defines the closed-range drain, the merge-gated successor expansion and the inline lossless replay repair against LKVIEW-v1 `Successors`; aa14ee7eba wires `head_feed` and `pool_watch` to it).

## Pass C6 — writer takeover laws replacing `RTDBTakeover` and `RTDBTakeoverReceipts`

- status: written 314d11cdc2
- split from: Pass C1 retirement ruling (coordinator 2026-12-07); format under Pass C.
- obligation: Lean laws for writer takeover (guards, stamps, leases, Kafka progress, receipt slots) replacing RTDBTakeover and RTDBTakeoverReceipts. The commit landing them deletes those TLA modules and removes them from the RTDB.tla composition.
- sources: the TLA modules `RTDBTakeover` and `RTDBTakeoverReceipts` themselves, plus /Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/C-control-plane/RECONCILED.md (the path in the Pass C format note).
- ruling: (coordinator 2026-12-07) replace RTDBTakeover as the kernel's writer with a minimal append-only history model, so the reclaim, compaction, erase and history-check kernel cases keep running over it;
  - cite C2 and C3 for seal ordering and receipt idempotence (I13-78/79);
  - mark each other mechanism either GONE BY DESIGN with its pass reference, or bound to its named surviving source;
  - delete RTDBTakeover and RTDBTakeoverReceipts in the commit that lands the replacement.
- disposition (RT-A, written with the replacement): `RTDB.tla`'s writer is now `WriterNext` (`Seat`, `Apply`, `AppendBatch`, `Acknowledge`) over the shared `history`, keeping `OneEffectiveTenure`, `ResolveBasis`, `AppendedUnderASeat`, `AcknowledgedIsApplied` and `Serving`; `ReclaimStep` drops the custody conjuncts (always false in the composed `progress` scenario). The kernel cases (`cases/tla-Kernel.json` 434-447) and `RTDB.cfg` run over it unchanged. `cases/tla-PlacedServingAuthority.json` and `cases/tla-LeaseAdmission.json` are deleted with the modules. Per mechanism:
  - seal ordering and receipt idempotence (I13-78/79): cite Pass C2 (`RTDB.Due.Report`, d297717f68) and Pass C3 (`RTDB.Cell.Receipts` c95a03b8a0, `RTDB.Cell.ReceiptRace` 04f6261bd5).
  - `OneEffectiveTenure`: bound to `log/src/seat.rs` (`append`/`roll`: no held capability is `Fenced`) and `writer/src/multi/seat.rs`: `RTDB.Writer.SeatRoll` (`a_seal_cannot_install_against_another_predecessor`, `the_first_certified_cas_wins_and_covers_the_acknowledged_prefix`, `a_lost_cas_never_keeps_the_seat`), `shells/seat-roll.json`, `dependencies/logkeeper-seat-roll.json`; the kernel keeps the invariant.
  - `AcksCovered` and the hidden-commit witness: bound to `RTDB.Writer.SeatRoll` (`the_fencers_end_covers_every_acknowledged_append`, `keepers_quorums_intersect`, `different_quorums_can_recover_different_unacknowledged_tails`) and, for ack after apply, `RTDB.Recovery.MultiBindings` `an_unapplied_or_different_acknowledgement_is_refused` with `shells/multi-replay.json` (`writer/src/multi/writer.rs`).
  - `ResolveBasis`: bound to the witnessed grant at the writer's next log position (`writer/src/multi.rs`, `shells/witnessed-assignment.json`); the kernel keeps the invariant.
  - `StampsIncreasing`, `StartIndependentOfRecordedStamp` (stamp carry, fence on last stamp): bound to `tx/src/system_time.rs` `assign` observing the round's witnessed upper bound (the writer's witnessed grant; `tx/src/time.rs` deleted in Phase 20), which steps past the predecessor instead of waiting: Verus `system_time` `a_witnessed_time_is_the_least_time_at_the_witness_and_after_the_predecessor`, `a_witness_behind_the_speculative_predecessor_steps_one_past_it`, `shells/witnessed-assignment.json` (Pass E-assign).
  - `AppendAfterInstall`, `ServeAfterCatchUp`: bound to `writer/src/multi/seat.rs` (exact won head before opening, activation after replay and an epoch check): `RTDB.Recovery.MultiBindings` `serving_requires_the_won_head_and_applied_prefix`, `shells/multi-replay.json` (P25).
  - `GuardedSealWaited` (the quiet guard): bound to the keepers' writer silence `q`, checked in `log/src/keeper/tier.rs` `LogTier::new` (`shells/scoped-delivery.json` "a log tier takes only the keepers' non-zero q as its writer silence", mutants dropping the equality and the non-zero check), and to the declared-loss quiet deadline in `cell/src/lifecycle.rs`: `RTDB.Serve.ScopedDelivery` (`a_final_local_check_precedes_a_successors_quiet_fence`, `the_loss_deadline_outlasts_a_lease_started_before_termination`), `shells/scoped-delivery.json`; `QuietWindow` is non-zero by construction (Pass C I05-06).
  - custody epoch and `CustodyNoRecords`: GONE BY DESIGN (Pass C §2 `Tenancy`, I05-05: no custody tenure; a park seals a `Cold` head). Its consequence, no append without a held seat, is bound by `shells/seat-roll.json` and `RTDB.Serve.ScopedDelivery` `a_voluntary_fence_invalidates_the_local_check`. `Retire` is Pass C1's `End` seal.
  - `FreshReadCovers` (stale head; the placed-read loglet cases 404-406): bound to the fresh read in `log/src/segment_log.rs` (`shells/seat-roll.json`) and `RTDB.Serve.ScopedDelivery` `scope_checks_read_the_head_when_the_lease_cannot_exclude_a_fence`, with `RTDB.Read.Fresh`; loglets are GONE BY DESIGN (I13-79).
  - serving-binding lease (`BeginLease` to `Restart`, `LeaseClearedOnRestart`, `NoLateService`): GONE BY DESIGN with the model (Pass C §4 verification row, I13-78); no serving binding renewal remains in source. The surviving lease is the segment head lease `log/src/seat.rs` `has_head_lease`: `shells/seat-roll.json`, `RTDB.Serve.ScopedDelivery` (`delayed_acknowledgement_cannot_renew_the_send_time_window`, `a_roll_keeps_the_epoch_and_needs_a_new_acknowledgement`); the rate-margin arithmetic stays in `RTDB.Serve.Lease` (`drain_no_rate_margin`, `restart_never_extends`).
  - `LiveReaderHasObject` (age-only collection, stale follower): bound to the root publish's `reader_lease_floor` (`writer/src/multi/flush.rs`, `shells/fold-subfolds.json`) and `RTDB.Reclaim.GenerationRetention` (`cases/lean-ReaderRetention.json`), with the kernel's `RTDBReclaim` reader configurations.
  - Kafka mode and its progress profile: GONE BY DESIGN (Pass P M.3 and §4 row `classic-kafka-s3.sh`: the Kafka log left with Classic mode; Pass H X-B4).
  - receipt slots (`ReceiptNamesTheAttempt`, attempt `(epoch, slot)`): GONE BY DESIGN (Pass E §3.3: one ledger `rtdb$receipts` keyed by `(Principal, RetryKey)`, written only by `apply` in its effects' record; Pass A §4 "`session` placed receipts"). Receipt identity is bound by `shells/anchored-receipts.json` (`RTDB.Writer.AnchoredReceipts`).
  - `BasisNamesCommittedAttempt`, `BasisAppearsAfterApply`: bound to the receipt's decided key in its effects' record (Pass E §3.3) and ack after application (`shells/multi-replay.json`, `RTDB.Recovery.MultiBindings`).
  - `ClosedReceiptIsAbsent`: GONE BY DESIGN as a close answer (Pass E §3.3: status by key answers `NotDecided` as of a capture); `RTDB.Read.FrozenReceipt` remains.
  - `NeverServesDuringOutage`: GONE BY DESIGN (no activation directory; a seat is an expected-version head seal, Pass C §8 pass L and I05-05).
- finding: (RT-A) no shell rule pins `LogTier::new`'s check that the writer silence equals the keepers' `q` and is non-zero (`log/src/keeper/tier.rs`), so the quiet-guard binding names its source but has no thin-shell rule.
- note: (RT-A 2026-12-07) the shell rule now exists: `shells/scoped-delivery.json` pins `LogTier::new`'s refusal unless `config.quiet` equals the keepers' `q` and `q` is non-zero; `shell_gate.py` `test_a_log_tier_refuses_a_writer_silence_other_than_the_keepers_non_zero_q` drops each half.

## Pass E-assign — keeper-witnessed row write admission: the assignment half

- status: written 63d86ef51a
- split: coordinator ruling 2026-12-07; the original Pass E task is divided into E-assign and E-window.
- files: `rust/crates/log/src/time.rs` (`KeeperTime::bounded`, `Witnessed`), `rust/crates/tx/src/system_time.rs` (`assign`), `rust/crates/tx/src/transact/pipeline.rs` (`assign_witnessed_time`), `rust/crates/writer/src/multi.rs` (`Speculation::grant_witnessed`, `Speculation::took`), and `rust/crates/writer/src/multi/writer.rs` (`WriteView::retry_receipt`, `WriteView::write_witness`, `Writes::decide_one`, `Writes::decide_group`).
- obligation: For ordinary row and catalog writes without a deadline, the proposed position is the next log position in the active stream, and assigned system time is at least the witnessed upper bound and strictly later than the speculative predecessor when one exists.
- maps-to: Pass E §3.2 and §3.3, X1, X1f, `dev/doc/tx.allium`.
- mutation-controls: Use the durable predecessor while decisions are staged.

## Pass E-window — keeper-witnessed row write admission: the window half

- status: written 0ad6e62bd0 (keeper-witnessed write and group paths at N = 1; see source findings for the workload and shard-writer paths)
- E-window-paths: workload half closed by deletion (ax-exit at resume); ShardWriter N > 1: source landed in bcac89c74f (`ShardGrant::witnessed_lo` from `HomeLog::commit_window`, judged in `decide_granted` and `decide_cross`); written 5c7360714e (binds the judgement `lo ≥ not_before` at commit, not the witness-round mechanics)
- E-deadline-at-ordering: written e7930ca3eb (RTDB e91b742fc2 rebound: `RTDB.Writer.Window` no longer names `grant_witnessed_timed`; its decided receipt was already one record, and the deadline laws and controls are added; E-assign's shell and the `system_time` laws model no terminal slot)
- pass-A-reconcile (RT-B): written 11b2387f41; checked against RTDB 3006f24173. No law of `RTDB.Writer.Window`, the E-assign `system_time` law, the E-deadline laws or `RTDB.Multi.JoinedRead` (§6.2, 1c14cce2e2) modelled the funded, decision-clock, appointment or workload paths, so none is retired. The E-deadline shell rules were already re-pointed in 3006f24173 to "no request takes a terminal slot" and "no ordinary timed write reserves a terminal position" at the same strength; `Window.lean`'s note and TRACE now say so, and TRACE drops the deleted `stage_resolved`. All nine §6.2 rules in `shells/funded-clock-range.json` survive on the live path (`batch_at`, `open_across`, `part_at`, `peers`, `Across::anchor`, `Placement::anchor_write`) and their mutants still fail; the joined read keeps its binding. The placed-delete appointment rule (`check_ops`) was retired with 3006f24173; its TRACE mention is dropped (3b192d8626).
- E-window-submit: written c3d0e06a89 (`RTDB.Writer.AdapterWindow` laws and controls, `shells/adapter-window.json` with mutants; the retained-receipt half is `RTDB.Writer.Window`'s) (a Lean law or shell binding that an adapter Submit commits only with assigned t ≥ not_before, `Outside(Early|Late)` terminal and receipted)
- split: coordinator ruling 2026-12-07; the original Pass E task is divided into E-assign and E-window.
- files: `rust/crates/log/src/time.rs` (`KeeperTime::bounded`, `Witnessed`), `rust/crates/tx/src/system_time.rs` (`assign`), `rust/crates/tx/src/time_window.rs` (`erase_stamp`, `check_not_before`, `window_pending`), `rust/crates/tx/src/decide.rs` (`Dispatched::NotYet`, `dispatch_request`), `rust/crates/tx/src/transact/decide.rs` (`decide_request`), `rust/crates/writer/src/speculation.rs` (`SpeculativeHead::decide_kernel`, `SpeculativeHead::stage_decided`, `SpeculativeHead::assign_witnessed_time`), `rust/crates/writer/src/multi.rs` (`Speculation::grant_witnessed`, `Speculation::grant_witnessed_timed`, `Speculation::took`), and `rust/crates/writer/src/multi/writer.rs` (`WriteView::retry_receipt`, `WriteView::write_witness`, `Writes::decide_one`, `Writes::decide_group`, `plan`).
- binding scope: `shells/adapter-window.json` and the writer window laws own this obligation. Temporal event admission alone provides no writer scheduling evidence.
- obligation: If `lo < not_before`, an unseen retry key returns `NotYet { retry_after }` (`rtdb/window-pending`, category `Busy`, `retry_after = not_before - lo`) and changes neither the append position nor the durable receipt ledger (`stage_decided` accepts only `Decided`). Once `lo >= not_before`, commit assigns `t >= hi >= lo >= not_before`. A matching durable receipt bypasses the window check and a different body conflicts only after the original is durable.
- maps-to: Pass E §3.2 and §3.3, X1, X1f, `dev/doc/tx.allium`.
- mutation-controls: Use the writer wall clock for `not_before`; use `hi` to open a lower window end; take a log position for `window-pending`; check the window before a durable receipt.
- ruling: defect; routed to source (judge not_before on the keeper-witnessed lo, as decide_request does). Follow-up proof binds the fixed paths. (Stage-1 shard writer at N > 1; the workload path is closed by deletion.)
- note: (RT-B 2026-12-07) out of scope by design and not bound: funded and appointment writes skip the window check in `decide_request` and book a decision-clock reading `≥ not_before` (`transact/funding.rs`); adapter submissions resolve before the window check and judge their `HistoryWindow` on the assigned time (`adapter_request.rs`). An empty window (`not_before ≥ before`) skips `NotYet` and is refused terminally as `rtdb/invalid-window` by `decide_ops`; it never commits.
- ruling (rtdb-ae): E:243 universal, no exemptions. Adapter Submit satisfies it on assigned time t: within: HistoryWindow against t, Outside(Early|Late) terminal and receipted, commit requires t ≥ not_before. Funded, appointment and decision-clock writes and the managed-workload path are deleted under pass A items 7/85/86, not exempted. (Source: `passes/E-write-admission/RECONCILED.md`, "Cross-pass amendment: scope of the window law, E:243".)

## RTDB.Erase.ReverseBirth — two-phase leaf birth-reference release

- status: written 8920e30e6b
- files: `rust/crates/reclaim/src/reach.rs` (`BirthReleaseCheck`, `BirthReleaseCheck::ready`, `kept_answered_by_owner`), `rust/crates/erasure/src/passes/collection.rs` (`Reclamation::collect_disposal`, `Reclamation::certified_leaf_birth_release`), `verification/rtdb/shells/reverse-birth.json`, `verification/rtdb/shell_gate.py`.
- obligation: A birth reference keeps no object, so the pages of a birth catalog go once no root names them (`Reclaim.SharedReach`). Model phase two of a disposed fork leaf: `BirthReleaseCheck::may_check_kept` holds iff `certified_disposal && !has_lineage_holds && !has_pending_registry && has_incoming_birth`; before sweeping a disposed leaf whose own retirement records still have pending entries, settle its records again under certified disposal and prove that the owner of its birth catalog answers for every object still stored (and its erasure successors): a current root of the owner names it, or an open retirement record of the owner owes its removal. Every object that only the child read is deleted and punctured in phase one.
- maps-to: `verification/rtdb/RTDB/Erase/ReverseBirth.lean`; `verification/rtdb/shells/reverse-birth.json`.
- mutation-controls: Drop `certified_disposal`, `!has_lineage_holds`, `!has_pending_registry`, or `has_incoming_birth` in `BirthReleaseCheck::ready`; answer `true` or `any` for `all` in `kept_answered_by_owner`; bypass `certified_leaf_birth_release` in `collect_disposal` or hardcode `Ok(true)` instead of `kept_answered_by_owner` (all enforced by `test_two_phase_leaf_birth_release_guards_pending_disposal` in `verification/rtdb/shell_gate.py`).

## SHARD-v1 stage 2: an aligned replay turns multiplexed at the first multiplexed frame

- status: written 27967bad40 (the Lean model covers the stream index; the fold-digest equality of a published root rests on the shell-bound fold paths, as for V6 global stamping)
- files: `rust/crates/tx/src/replay.rs` (`Committed::read_multiplexed_if_sharded`, `Committed::begin_multiplexed`, `multiplexes`, `Committed::apply`, `Committed::from_cold`, `Committed::open`), `rust/crates/shard/src/multi/home.rs` (`ships_to_shards`, `TimedGlobals::step`), `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::apply_global`), `rust/crates/shard/src/multi/topology.rs` (`global_records`).
- obligation: a home-scope replay that opened aligned (a root of one stream, or a follower's or writer's prefix from before the database ran shards) and meets another stream's frame, a cross-shard record or a `Prepare`, `Stream` or `VersionLease` records every applied frame on home's stream at the version the aligned offset gave it, then folds exactly as a replay opened multiplexed on the same log would; a root of roots, or a placement naming an own stream, opens multiplexed. Every shard writer, home's included, folds `Prepare`, `Stream` and `VersionLease` at their versions, so the fold digest of a root it publishes equals the one a replay of the log rebuilds. At N = 1 no frame triggers the switch.
- maps-to: SHARD-v1 §8 (root of roots), §9 (stage 2 records), §13 A5, V1, V7; `verification/rtdb/shells/inherited-restore.json` mounts `replay.rs`.
- mutation-controls: skip `begin_multiplexed` and refuse the record as at N = 1; seed home's stream index with nothing; drop `VersionLease` or `Prepare` from `ships_to_shards`; fold only `Stream` in `apply_global`.

## SHARD-v1 V6: an idle shard records home's restore

- status: written 0e0fd6facf (in place, the mark is home's under the premise that a shard head after the cap is at or above the restored batch, from the one (v, t) order; stated as a hypothesis of `every_shard_records_home_s_restore`)
- files: `rust/crates/fold-persisted/src/history/restore.rs` (`FoldMeta::restored_global_replica`, `Lineage::undone_restore`), `rust/crates/fold-persisted/src/head.rs` (`HeadState::restored_shard`).
- obligation: Every shard folding home's `Restored{position, cap}` at `at` holds the restore mark `(position, cap, at)` in its lineage, whether it restores in place or only its global replica, with the same eviction past `MAX_RESTORES` and kept-fork names as `FoldMeta::restored`; so `check_not_undone(p)` refuses exactly `position < p < at` on every shard as on home, and the shard's next restore chains to `at`. The replica keeps its rows, files, fork caps and pins. N = 1 is untouched: only a shard other than home restores a replica.
- maps-to: SHARD-v1 V6, §8 "Restore"; claim-basis v2 review counterexample 2.
- mutation-controls: drop the `restores.push` in `restored_global_replica`; push the shard-clamped position instead of home's; skip the eviction. Test: `meta::fold_meta::tests::an_idle_shard_records_home_s_restore_in_its_lineage`.

## SHARD-v1: a follower's aligned replay turns multiplexed at a split and folds no witness a writer of shards does not

- status: written 4143da33f9 (also extends the aligned-switch model with the split's `Place`/`Adopted`, the coordinator's follow-up to 13d15a9edb)
- witness-law follow-up (0acedd5dd7): written a51f437888 (AlignedSwitch's witness model moves to the whole-log law: home's scope folds every frame's witness, a shard scope none, writer and replay alike; with the task "home folds the keeper witnesses of its whole log" below)
- files: `rust/crates/tx/src/replay.rs` (`multiplexes`, `Committed::begin_multiplexed`, `Committed::read_multiplexed`, `Committed::open`, `Committed::apply`, the field `multiplexed_from`).
- obligation: a home-scope replay that opened aligned turns multiplexed at a split's `Place` or `Adopted` too, as at another stream's frame, a cross-shard record or a stage-2 record; and a replay folds a frame's keeper witnesses into its fold metadata only below the first log position it reads multiplexed (`multiplexed_from`), since no writer of shards folds them. So the fold digest of every root a writer of shards publishes equals the one a follower's replay of the log from a pre-split root rebuilds. At N = 1 no frame turns the replay multiplexed, `multiplexed_from` stays `None`, and every witness folds as today.
- maps-to: SHARD-v1 §0, §8 (split, root of roots), V1; `verification/rtdb/shells/inherited-restore.json` mounts `replay.rs`.
- mutation-controls: drop `Place` and `Adopted` from `multiplexes`; fold every witness whatever `multiplexed_from` says; set `multiplexed_from` to the replay's start in `begin_multiplexed`; leave it `None` in `read_multiplexed`.

## A TTL put to a column-placed table deletes its row at the placed iid

- status: written 13241349d2 (as placed-ttl-delete)
- note (RT-A): proved with the placed-row keying task, in `RTDB.Writer.PlacedKeys` (`a_ttl_delete_is_staged_where_its_put_was`) and bound in `shells/placed-row-keys.json`.
- files: `rust/crates/tx/src/transact/candidate.rs` (`Candidate::write`).
- obligation: the delete `write` splits off a put at its TTL's expiry is `Effect::DeletePlaced` at the iid the decision keyed the row at when the table is placed by a column other than `_id` (as `delete_at` stages it), so a put the decision accepts never fails staging with `rtdb.place/locality`; for an unplaced table and a table placed by `_id` it stays `Effect::Delete` by `_id`, so such a request encodes and stages as before (N = 1).
- maps-to: SHARD-v1 §7 (iid row), "A placed row is deleted at its place".
- mutation-controls: stage the TTL delete as `Effect::Delete` for a column-placed table (staging must refuse it); name `DeletePlaced` for an `_id`-placed table.

## SHARD-v1: home folds the keeper witnesses of its whole log

- status: written a51f437888 (with the aligned-switch witness-law follow-up)
- files: `rust/crates/tx/src/replay.rs` (the `Witnessed` fold under `FoldScope::Home`), `rust/crates/shard/src/owner/writer.rs`, `rust/crates/shard/src/catalog_flush.rs`, `rust/crates/shard/src/owner/home/log.rs`, `rust/crates/shard/src/multi/home.rs`
- obligation: home's writer and a `FoldScope::Home` replay fold the same `witnessed_lo` over every frame of home's log, from every stream, before and after `multiplexed_from`; a root of roots names the fold metadata after the witnesses its group's first frame carries; a `FoldScope::Shard` replay and a non-home writer fold none.
- maps-to: SHARD-v1 §0, §8 (root of roots), V1; supersedes the `multiplexed_from` witness clause of the aligned-replay task above.
- mutation-controls: fold the witnesses only below `multiplexed_from`; fold them under `FoldScope::Shard`; omit `pending_witness` from the root group's meta.

## SHARD-v1: a shard's write judges not_before on the keepers' witnessed lower bound (Pass E-window at N > 1)

- status: written e7102cf320 (home's grant bound from a fresh keeper round, in `RTDB.Writer.Window` and `shells/window-pending.json`; the shard-writer judgement is 5c7360714e's and the non-home no-witness-fold clause a51f437888's)
- files: `rust/crates/shard/src/owner/writer.rs`, `rust/crates/shard/src/owner/writer/cross.rs`, `rust/crates/shard/src/multi/home.rs`, `rust/crates/shard/src/owner/home/log.rs`, `rust/crates/shard/src/owner/port.rs`
- obligation: a write with a `not_before` decided by a shard writer commits only when the keeper-witnessed lower bound of its grant's round is at or above `not_before`, never on the shard's own clock; below it the decision is `NotYet` with no frame and no receipt, as `decide_request` does on a single writer; a shard writer other than home folds no witness into its fold metadata.
- maps-to: Pass E-window (RECONCILED.md E:243), SHARD-v1 §5
- mutation-controls: decide `not_before` at the shard's clock; carry the grant's `commit_ts` as the bound; take the bound from a non-fresh round.

## SHARD-v1 F3: every genesis is sealed at offset 0

- status: written 96b70a5de0
- files: `rust/crates/tx/src/log_entry.rs` (`SegmentLog::encode_genesis`), `verification/rtdb/shells/frame-address.json`
- obligation: `encode_genesis` refuses with `rtdb.log/plain-commitment` any genesis, `Created`, `Forked` or `EmptyLoss`, whose coordinates give `version(lsn) != lsn`, so every genesis frame has offset 0: a fork has no root and takes the default stream, and the genesis frame fixes the offset (`through = fork.at` gives lsn = version). So the birth address the fork filter is staged at (`FrameAddress::birth(lsn)`) is the address its genesis frame is sealed under at every reachable fork. This supersedes the F3-forked-offset coordinate-carrying ruling above.
- maps-to: SHARD-v1 §3 step 4 and §11 F3; `tx/src/replay.rs:328-347,396-402,1145-1150`, `writer/src/multi/seat.rs:422,441-466`, `writer.rs:702-713`.
- mutation-controls: exempt `Forked` from the offset check; exempt `EmptyLoss` from it (both enforced in `verification/rtdb/shell_gate.py::ShellTests::test_every_genesis_is_sealed_at_offset_zero`); weaken `==` to `<=`.

## Fork birth evidence survives disposal and pool moves (coordinator, 681517affd)

- status: written 52e49f3ea7 (`RTDB.Serve.ForkBirthRetention` laws and controls; the adoption birth-carry shell rule and its three mutants added to `shells/inherited-restore.json`; the disposal and `Ok(None)` shell controls came with 681517affd)
- source: RTDB 681517affd (ruling on f0f3047c39): `ensure_durable_fork_birth` in `keep_segment_evidence`, `require_durable_fork_birth` in `puncture_segment_records`, `ScopedHeadRegisters::for_adoption` / `AdoptedHead::verify`, and `ForkHistory::fork_birth_proof -> Result<SealedBirth>`.
- obligation:
  - A forked or SucceedsLoss database's genesis segment is never disposed while neither a scoped birth slot nor a seal Archive copy of its signed birth exists.
  - A pool move preserves the birth slot.
  - For any database whose head says forked/SucceedsLoss, the restore floor either reads the inherited basis from a durable birth copy or refuses with `rtdb/birth-evidence-missing`; it never reports "no birth".
- maps-to: shells for "disposal never drops a forked genesis without a durable birth copy" and "a forked head with no birth evidence refuses rather than reporting no birth"; regressions in `seated.rs`.
- mutation-controls:
  - dispose without a durable copy;
  - drop the slot on adoption;
  - Ok(None) from the log fallback.

## Pass K: generalize `rank_cutoff` in `rtdb-query-operators::sort` to `OrderBound`

- status: written eef038b82c (source 017cb39174: the extraction to `sort/bound_cutoff.rs` with its Verus area `verification/verus/bound_cutoff`, the dead `rank_cutoff` retired; eef038b82c links it to `RTDB.Query.RankCutoff`, see "Pass K: link `bound_cutoff`" below)
- files: `rust/crates/query-operators/src/sort/rank_cutoff.rs`, `rust/crates/query-operators/src/sort/batches.rs`, `verification/verus/rank_cutoff/{proof,laws}.rs`, `verification/verus/rank_cutoff/area.json`, `verification/rtdb/link/specs.json`, `verification/rtdb/link/areas/rank_cutoff/controls.json`
- obligation: `rank_cutoff.rs` moved from `rtdb-query-scan` to `rtdb-query-operators::sort::rank_cutoff` with all Verus/Link bindings mechanically re-pointed when the legacy `QueryRanking` and `OrderedTopK` scan routes were deleted (Pass K §3.6–§3.7). Generalize the cutoff proof from `u64` score bits + optional UUID tie-break to `BatchSort`'s `OrderBound` stopping rule (`candidates.prefix_precedes(..., limit, &bound)`) so `SortLimit` early stopping is discharged by Verus and linked to Lean.
- maps-to: Pass K §3.6 (`SortLimit` bound stopping), `verification/verus/rank_cutoff/`.
- mutation-controls: allow equal bound to stop early; drop unread bound check (`remaining()`).
- ruling: (coordinator 2026-12-07, on RT-A's question) a source extraction is routed: the `SortLimit` stop decision of `MemoryRun::prefix_precedes` (`sort/batches.rs`) moves into a pure, self-contained `rust/crates/query-operators/src/sort/bound_cutoff.rs` (generic over an ordered key and an `Ordering`-valued `compare_key`; inputs: the sort key's direction, the bound's direction, whether the `limit`-th ordered row exists, the tie-column shape, the cutoff row's key and iid, the bound's key and optional iid), called from `prefix_precedes`. `sort/rank_cutoff.rs` (dead code: nothing outside its own tests calls `can_stop`, `can_stop_with_uuid` or `RankKey`) is deleted with its area, or its area is re-pointed to `bound_cutoff.rs`. Once the extraction lands, the Verus contracts go on `bound_cutoff.rs`: stop only if the cutoff row strictly precedes the bound under the bound's direction (an equal key with no bound iid never stops; with a bound iid, an equal key stops only when the row's iid strictly precedes it), never with fewer than `limit` ordered rows, never on a direction or tie-column mismatch; the listed controls (equal bound stops early; dropped `remaining()` check) bind there, and `verification/verus/rank_cutoff/`, `verification/rtdb/link/specs.json` and `verification/rtdb/link/areas/rank_cutoff/controls.json` are re-pointed or retired with the area.

## Pass A: prove `adapter_submit_judge` in Verus (`rtdb_tx::adapter::SubmitJudge`)

- status: written 01b43a436c (ghost-only contracts on `tx/src/adapter/judge_step.rs`, area `adapter_submit_judge`; the head-as-floor refusal is modelled as a reset anchor: `a_retired_basis_is_older_than_the_reported_floor`, `a_guard_reanchored_at_the_reported_floor_is_retained`; the caller-time control is the shell rule binding `SubmitJudge::judge` to `time::assign`, deleted in Phase 20 lane 01; the judge now takes `system_time::assign` in `tx/src/adapter/frame.rs`)
- note: (RT-A) `next_position` compares `head_time == Some(i64::MAX)` on an `Option<i64>`; if the pinned vstd has no exec `PartialEq` specification for `Option`, the area fails on that line and the fix is an executable rewrite (`matches!(head_time, Some(i64::MAX))`), a source change.
- files: `rust/crates/tx/src/adapter/judge.rs`, `rust/crates/tx/src/adapter/mod.rs`, `rust/crates/tx/src/adapter/window.rs`, `verification/verus/adapter_submit_judge/` (new)
- obligation: Replace the retired Store judge areas (`store_append_judge`, `store_append_application`, `retained_store_watch`, `replayed_store_row`, `hosted_store_read_clock`, `hosted_transaction_evidence`, deleted in `f8392ecb2a`, `cfe4648e61`, and `3006f24173`) with a Verus proof over the passive `SubmitJudge` covering: witnessed-clock time assignment (the writer's witnessed grant, and for an erase the Logkeeper stamp at its witness ceiling, `rtdb_tx::time_window::erase_stamp`; `rtdb_tx::time::assign` was deleted in Phase 20 lane 01); `within: Option<HistoryWindow>` refusal (`Outside(Early | Late)`) before guard evaluation with no alternative selection; `Guard::{Unchanged, Absent}` evaluation against one predecessor and retired-evidence refusal when `Unchanged.since` is below the retention floor; and one receipt rule (`Applied | Refused(kind)`) under `(principal, retry_key)`.
- maps-to: Pass A `RECONCILED.md` §5, §7 (`I13-54`), §8 (P); `dev/architecture/transaction.md`.
- mutation-controls: let `Outside` fall through to an alternative arm; skip the `since < floor` retired-evidence check; allow an inverted `HistoryWindow::Between`; admit an erase whose time is not its witness ceiling (`rtdb_tx::time_window::erase_stamp`).
- question: (RT-A 2026-12-07) not taken; the obligation needs a source move and a restatement first. (1) The named files do not exist: `tx/src/adapter/{judge,mod,window}.rs` are not on main; `SubmitJudge::{judge, judge_at}` is in `rust/crates/tx/src/adapter.rs` (485 lines; imports `sha2`, `bytes`, `rtdb_value`, `rtdb_budget`, `crate::transact::encoding`), the guard evaluation is `guard_conflict`/`selected` in the same file, and `HistoryWindow::judge` is in `tx/src/adapter_request.rs` (serde, `sha2`). No RTDB Verus area can mount either file by `#[path]`, as for Pass K and C3/C4. (2) The retired-evidence refusal is not a `since < floor` check in the judge: the judge maps the port's `ChangeError::Retired { floor }` to `Refusal::BasisRetired`, and the live port (`transact/adapter_resolve.rs` `table_changes`) refuses when `since > 0` and the system time at `since` is older than the head's time minus `readable_window`, reporting the head position as `floor`. The control "skip the `since < floor` check" has no `since < floor` comparison to mutate. (3) "Assign time from a caller field instead of `rtdb_tx::time::assign`": `judge_at` takes the assigned time from a caller closure by design (`judge` passes `time::assign`; `transact/adapter_resolve.rs` passes its own closure), so the contract can only bind `judge`'s closure, or the callers. Recommendation: extract a pure, self-contained `tx/src/adapter/judge_step.rs` (generic over the outcome and the predecessor answers): the receipt rule over `(principal, retry_key)` as an enum of the retained receipt plus a fingerprint-match `bool`; the next position and the `Timestamp::MAX` refusal; `HistoryWindow::judge` over `i64`; the `Outside` short-circuit before guard selection; and the first-conflict/`BasisAfterPredecessor` guard fold over per-guard answers; plus a pure `retired_basis(since, time_at_since, head_time, window)` step called by `table_changes`. Then the area contracts and the four controls bind there; the `Between` control binds `HistoryWindow::between` (`not_before < before`).

## SHARD-v1 restore: update `RTDB/Writer/Sequencer.lean` header comment (`ec352c5cfc` restored)

- status: written aa4e078542 (RT-A; the header cites the restored `multi/sequencer.rs` and `Sequencer::resume`; checked by RT-B 2026-12-08)
- files: `verification/rtdb/RTDB/Writer/Sequencer.lean`
- obligation: Revert the doc-comment edit from `ec352c5cfc` now that `rust/crates/writer/src/multi/sequencer.rs`, `Speculation::grant`, and `Speculation.sequencer` are restored (owner ruling 2026-12-07 21:12, "(a) Keep SHARD-v1"). Exact find/replace in `verification/rtdb/RTDB/Writer/Sequencer.lean`:
  - Find:
    ```text
    - `writer/src/multi.rs`: `Speculation::{reserve, grant_witnessed, took, resume}` and `WriteGrant::frame` (the SHARD-v1
      multi-shard sequencer was retired in Pass E item 6/8); `resolve_at_next` (`writer/src/multi/writer.rs`)
      decides at `WriteGrant::frame` and then takes the grant.
    - `writer/src/multi/writer.rs`: the `Speculation::resume` of `decide_terminal`'s `Refuse`, of `recover_writer`'s reload
      and replay resume, of `begin_write_recovery`, and `install_writer`'s `last_version` initialisation.
    ```
  - Replace:
    ```text
    - `writer/src/multi/sequencer.rs`: `Sequencer::{grant, grant_on, took, resume}`, `Grant::{frame, last}`,
      `GrantRequest::observed`, `Slots::{of, count}`, `observed_at` and `GlobalGate::ceiling`.
    - `writer/src/multi.rs`: `Speculation::{reserve, grant, grant_witnessed, took}`; `resolve_at_next` (`writer/src/multi/writer.rs`)
      decides at `Grant::frame` and then takes the grant.
    - `writer/src/multi/writer.rs`: the `Sequencer::resume` of `recover_writer`'s reload and replay resume,
      of `begin_write_recovery`, and `install_writer`'s `Sequencer::home`.
    ```
- maps-to: `verification/rtdb/shells/funded-clock-range.json`, `verification/rtdb/SHELL-LAWS.md`.

## System constitution C1–C7 over RTDB.Env

- status: todo
- note: hand-written now; it does not wait on the `spec-lean` elaborator (Pass P1, P3 deferred). Lane 01 of RTDB Kernel Phase 2 wrote the spec; no proof was written or run.
- files: new `verification/rtdb/RTDB/Env.lean` and `verification/rtdb/RTDB/System/Constitution.lean` (inventory rows in the same commit); `verification/rtdb/RTDB/System/Scope.lean` loses its `g1`–`g20` numbering once each `Guarantee_<Name>` is stated.
- obligation:
  - State the `spec/rtdb.allium` premise invariants as one `RTDB.Env` structure per premise group, importing no other RTDB module.
  - State C1–C7 (the invariant groups of `spec/rtdb.allium` "C1" to "C7") over one shared state: a tree of fenced lines with successions, the family closure, observations at `(line, v, s, m, σ)`, decisions at the ordered predecessor, outcome reports against party evidence, claims with three end sources, and observer pairs.
  - State the twenty `RTDB.System.Guarantee_<Name>` theorems with exactly the parameters each `premises:` line names, and prove each from the existing subsystem laws `verification/rtdb/TRACE.md` § System guarantees cites, or leave it stated with the missing lemma named.
  - Instances to compose, one per law: C1 from `Writer/Safety.one_effective_tenure` over the `FencedLog` instance (task "FencedLog and TerminalLog from Logkeeper `Ideal.Sys`"), whose Logkeeper instance takes exactly the export class `spec/rtdb.allium` § Provider contract names (hypothesis LK-1), and C1's head-lease reading from task "Head lease outside `Ideal.Sys`" (lease class LK-12 to LK-14); C2 from `Erase/Forks.inherited_erase_exact`, `Erase/Keys.key_never_recreated` and the restore keep class; C3 from `Core/Temporal/Ref.answer`, `two_coordinates_needed` and the family re-admission (`database/src/read_progress.rs` `require_family_unchanged`); C4 from `Core/Resolve.resolve_serializable` restated under Mediation with the kind-indexed touch arms; C5 on a session-machine model with an in-place restore transition (`session/src/txn.rs` standing); C6 from `Reclaim/Minimality` and `Reclaim/Kernel` with the three end sources and the restore carry guard; C7 as one schema instantiated by `Read/Visibility.label_noninterference`, `Erase/Physical.erasure_complete_unrecoverable` over every regional key copy, and `System/Execution/Isolation.foreign_step_preserves_projection`.
- maps-to: `spec/rtdb.allium` (every `guarantee` and the C1–C7 invariants); `spec/README.md` § System constitution.
- negative controls: each guarantee fails when any one parameter its `premises:` line names is dropped; C1 fails for `retryingLog`; C3 fails for a page path that answers without the family re-admission (a descendant page across a root erase); C4 fails with the `basisRetired` arm removed and with a sum touch judged on the unprojected change (`+5` hidden, `-5` visible); C5 fails for a standing that returns from `InDoubt` to clean on a non-deciding reply, and for receipts kept across an in-place restore; C6 fails for an upper-bound lease lapse, a deletion after an incomplete walk, a restore that ends a fork claim and an unattested declared loss; C7 fails for a guard over a hidden row outside the write set that refuses content-dependently, and for a key destroyed in the serving region only.
- Verify: `lake build RTDB.Env RTDB.System.Constitution` from `verification/rtdb`.

## Retire the N > 1 Multi models (M28)

- status: done (unverified: no `lake build` was run)
- note: a database is one totally ordered log under one writer; the intra-database shard runtime was deleted at `5dc3964398`, and `ShardReader`, `ShardWriter`, `take_group`, `TrimLedger`, `mark_idle`, `complete_cuts`, `split_keys` and `append_rooted` have no hit under `rust/crates`.
- files: `Multi/{Completeness,FreshRead,GroupCommit,IdleCover,MarkerBasis,ReaderEpoch,TrimAdmission,WriteKinds}.lean` are deleted. Every Rust symbol they named is gone, and what they said of one log is stated by `Writer/Window` and `Read/Fresh`. `Multi/ClaimCut` and `Multi/RootSketches` are restated for one log and linked. `Multi/RootChain` (`chain_at` is live) and `Multi/Activation` stay.
- obligation: no surviving theorem quantifies over more than one writer per database; every kept statement names a live product symbol.
- maps-to: `spec/rtdb.allium` C1 (one fenced line per database id).
- negative controls: none new; the retired clauses leave with their statements.
- Verify: `lake build` of the kept `RTDB.Multi` modules from `verification/rtdb`.

## Pass P1 — `spec-lean` elaborator pin and single `proof/` Lake package

- status: deferred: optional future tooling; becomes `todo` once the `spec-lean` elaborator and the Verus-to-Lean bridge have a named source and revision. Spec traceability does not wait on it: `spec/README.md` and `verification/rtdb/TRACE.md` carry it by hand.
- design: `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/P-specs-and-verification/RECONCILED.md` (§1 items 1–4, §2, §3.2, §4, X11) and `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/implementation/DEVIATIONS.md` (SHARD-v1 stands; item 12).
- format: Lean models under `RTDB.<Subsystem>` (`Spec` generated from `spec/<subsystem>.allium`, hand-written `Laws` and guard-ablated negative-control theorems), Verus on product functions, no TLA+.
- files: `proof/lakefile.lean` (new), `proof/lake-manifest.json` (new), `proof/lean-toolchain` (new), `proof/RTDB/<Subsystem>/Laws.lean` (new, one per `spec/<subsystem>.allium`), `proof/RTDB/System.lean` (new); merges the Lean proofs in `verification/rtdb/RTDB/**` (the standalone `verification/lean/`, `verification/multi/` and `verification/ordered-index/` models were audited and retired at `2eecc37fac`, every surviving law already being in `RTDB`); migrates differential fixtures `verification/rtdb/RTDB/Repr/fixtures/{catalog,merge-key,merge-stream,temporal}.tsv`.
- obligation:
  - Pin the external `spec-lean` elaborator as a Lake dependency in `proof/lakefile.lean` and `proof/lake-manifest.json` (never vendored).
  - Generate `RTDB.<Subsystem>.Spec` inside the `lake build` for each checked-in `spec/<subsystem>.allium`.
    Translate `use` to `import`, entities to `State`, each rule to a `Step` constructor with guards as premises and `ensures:` as the post-state, and each invariant to `Inv_<Name>`.
    Translate each named guard to a guard-ablated `Step` and each uninterpreted function to a shared `Model` field.
    Fail elaboration on any prose-only rule, invariant or guarantee body.
  - Generate `RTDB.Env` and the twenty `RTDB.System.Guarantee_<Name>` statements from `spec/rtdb.allium`.
  - Migrate and consolidate every surviving Lean theorem into `proof/RTDB/<Subsystem>/Laws.lean` and `proof/RTDB/System*.lean`:
    - redistribute `RTDB.Recovery` to `RTDB.History` (`Image`, `Install`, `Cursor`, `Framing`, `Cover`, `CoverLedger`, `Select`, `Successor`; `Controls` as ablation theorems in `RTDB.History.Laws`; `Trace` as the `history` trace schema), `RTDB.Read` (`Readiness`), `RTDB.OrderedIndex` (`OrderedIndex`, `OrderedTemporal`), and `rtdb-model` (`Oracle`);
    - split `RTDB.Multi`: bitemporal laws into `RTDB.Read`, recovery/activation into `RTDB.History` and `RTDB.ControlPlane`;
    - restate surviving safety/liveness properties of the retired TLA+ (`verification/tla/` and `dev/tla/`, deleted at `6594eb2496`: recovery, deletion, cell-transfer into `RTDB.History`/`RTDB.ControlPlane`), mCRL2 (`CheckpointDiscovery`) and HyperLTL (`CheckpointRecovery`) models as inductive invariants / relational theorems in their owning `RTDB.<Subsystem>.Laws`, reading the models from git history.
  - Add reachable-witness theorems and guard-ablated violation theorems in each `RTDB.<Subsystem>.Laws`.
- maps-to: `spec/*.allium`, Pass P §1–§4.
- mutation-controls: for every named guard in `spec/<subsystem>.allium`, a hand-written ablation theorem in `RTDB.<Subsystem>.Laws` reaches a violation of a named `Inv_*` under the generated guard-ablated `Step`; reachable-witness theorems rule out vacuous invariants.

## Pass P2 — `RTDB.Read` snapshot model and Pass I `RTDB.Query` reference semantics (X2 / X2' / X2'(b') / X2'(d'))

- status: deferred: optional future tooling; becomes `todo` once the `spec-lean` elaborator and the Verus-to-Lean bridge have a named source and revision. Spec traceability does not wait on it: `spec/README.md` and `verification/rtdb/TRACE.md` carry it by hand.
- design: `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/P-specs-and-verification/RECONCILED.md` (§2, §3.1, §8 I & J, X2', X2'(b'), X2'(d')) and `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/I-query-language-definition/RECONCILED.md`.
- format: Lean models under `RTDB.Read` and `RTDB.Query` (hand-written `RTDB.Query` with no Allium source; `RTDB.Read.Laws` instantiates generated `RTDB.Read.Spec.Model`), Verus contracts on `rtdb-lang`/`rtdb-eval`/`rtdb-plan` kernels, no TLA+.
- files: `proof/RTDB/Read/Snapshot.lean` (new), `proof/RTDB/Read/Laws.lean` (new), `proof/RTDB/Query/Eval.lean` (new), `proof/RTDB/Query/Laws.lean` (new), `proof/RTDB/System/ReferenceAnswer.lean` (new).
- obligation:
  - Define hand-written `RTDB.Read.Snapshot`, `RTDB.Read.visible` (at a statement instant), and `RTDB.Read.names` (catalog name answers from the snapshot's catalog facts), mirroring `rtdb-fold-core`'s resolver, per-partition scan resolver, and name port. `RTDB.Read` MUST NOT import `RTDB.Query` (X2'(d')). Instantiate `RTDB.Read.Spec`'s `Model` fields in `RTDB.Read.Laws`.
  - The typed candidate-page fragment in `verification/rtdb/RTDB/Query/RankCutoff.lean` supplies ordered and ranked selection laws over resolved positions.
    Count and cumulative image exclusions follow from insertion into a charged prefix plus one position.
    Snapshot resolution, expression semantics, physical size estimates and heap implementation correspondence remain open.
  - Implement Pass I's `RTDB.Query.eval (ext) : Plan -> Snapshot -> BoundParameters -> StatementInputs -> Answer` (total, deterministic at fixed snapshot and inputs, `Answer = rows Rows | refused Refusal | unmodelled Construct`):
    - import `Snapshot`, `visible`, and `names` from `RTDB.Read` and read a snapshot through nothing else (`Scan` denotes `RTDB.Read.visible`, `regclass`/`regproc` cast denotes `RTDB.Read.names`, `StatementInputs` carries statement instant and zone and no name answers);
    - generate `Plan` and `Expr` in full from `rtdb-plan` over Pass I's catalog ids via the Verus-to-Lean bridge;
    - match every plan-node and structural `Expr` constructor exhaustively with NO wildcard arm so any new plan node fails `lake build` until handled (possibly returning `unmodelled`, X2'(b'));
    - obtain built-in scalar meanings strictly from bridge translations of functional Verus contracts on `rtdb-lang` kernels (looked up per overload, never hand-matched); return `unmodelled` for uncontracted built-ins, `Volatile` calls, and `Effect` nodes; denote `Extension(id)` of volatility at most `Stable` via `ext`;
    - cover materialised CTEs, aggregates over CTEs before `LIMIT`/`OFFSET`, `ORDER BY` via bridged `OrderKey`, `LEFT JOIN`, `RANK_ADMITTED_COUNT` (including `rtdb/rank-bound` refusal), and `ENTITY_SORT_KEY`.
  - Prove `RTDB.System.Guarantee_ReferenceAnswer` and page stability (identical rank totals across pages of a `QueryContinuation`) in `RTDB.System` by composing `RTDB.Read`'s `QueryContinuation` and `visible` laws with `RTDB.Query.eval` determinism.
- maps-to: `spec/read.allium`, `spec/rtdb.allium` (`ReferenceAnswer`, `ExactCut`), Pass P X2'/X2'(b')/X2'(d').
- mutation-controls: ablation of `QueryContinuation` same-basis/same-interpretation guards breaks page stability; removing a `Plan` or `Expr` arm fails `lake build` (exhaustive match).

## Pass P3 — `RTDB.Env` premises and `proof/providers/` Logkeeper package (X11)

- status: deferred: optional future tooling; becomes `todo` once the `spec-lean` elaborator and the Verus-to-Lean bridge have a named source and revision. Spec traceability does not wait on it: `spec/README.md` and `verification/rtdb/TRACE.md` carry it by hand.
- design: `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/P-specs-and-verification/RECONCILED.md` (§1 item 7, §2, §3.4, §4, X11).
- format: `RTDB.Env` generated from `spec/rtdb.allium` inside `proof/`; separate `proof/providers/` Lake package discharging provider contracts; no axioms, no TLA+.
- files: `proof/RTDB/Env.lean` (generated from `spec/rtdb.allium`), `proof/providers/lakefile.lean` (new), `proof/providers/lake-manifest.json` (new), `proof/providers/RTDB/Providers/Logkeeper.lean` (new); retires `verification/rtdb/RTDB/Log/Logkeeper*.lean`, `verification/rtdb/RTDB/System/Multi/Logkeeper.lean`, `verification/rtdb/RTDB/System/Scope.lean`, and `require logkeeper` from the core package.
- obligation:
  - Generate `RTDB.Env` from the premise entities and invariants of `spec/rtdb.allium` (log segment, loss declaration, object store and register, key generations in every regional copy, clock intervals, witnessed instants, capacity availability, cryptography, stable principal, fairness, encoder identity); `RTDB.Env` imports NO other RTDB module.
  - Quantify every `RTDB.System.Guarantee_*` theorem over exactly the `RTDB.Env` invariants its `premises:` line names, as parameters (never `axiom`s). host `Clock` enters safety only at the sites the clock table in `spec/rtdb.allium` lists (key-destruction leases, the declared-loss quiet window, head-lease reads, the plaintext delivery window), keeper lower bounds enter as their own premise, and otherwise `Clock` enters only deadline and liveness guarantees.
  - Delete `Scope.lean`'s `Mode`, `inScope`, G1–G22 numbering, `clientPrincipal`, and `funded` hypotheses; deployment scope follows from which `RTDB.Env` premises a provider discharges.
  - Create `proof/providers/` requiring `proof/` and Logkeeper's published contract package at the same pinned revision as `Cargo.lock`, proving `Logkeeper.Contract -> RTDB.Env.LogContract` and Logkeeper-profile guarantee instantiations. Do NOT add `KafkaSatisfiesLogContract` (Kafka log left with Classic mode per X11).
- maps-to: `spec/rtdb.allium`, `spec/log.allium`, `spec/storage.allium`, `spec/trust.allium`, Pass P §3.4 & X11.
- mutation-controls: verify core `proof/` builds with zero `require logkeeper` edge and zero axioms (`#print axioms` on every `RTDB.System.Guarantee_*`); verify no safety guarantee outside the clock table accepts a `Clock` premise.

## Pass P4 — In-place Verus contracts on product functions and external Verus-to-Lean bridge

- status: deferred: optional future tooling; becomes `todo` once the `spec-lean` elaborator and the Verus-to-Lean bridge have a named source and revision. Spec traceability does not wait on it: `spec/README.md` and `verification/rtdb/TRACE.md` carry it by hand.
- design: `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/P-specs-and-verification/RECONCILED.md` (§1 item 5, §2, §3.3, §4, X3, X4').
- format: Verus contracts inline (`#[cfg_attr(verus_keep_ghost, verus_spec(...))]`) on compiled product functions with ghost-only laws modules inside the owning product crates, translated by the external pinned Verus-to-Lean bridge keyed by Rust path; no `#[path]` mounts, no `area.json`, no TLA+/SMT.
- files: product crates owning each pure decision kernel (specifically `rust/crates/format`, `rust/crates/fold-core`, `rust/crates/reclaim`, `rust/crates/tx`, `rust/crates/writer`, `rust/crates/query-operators`, `rust/crates/value`, `rust/crates/search`, `rust/crates/ordered-index`, `rust/crates/vector`, `rust/crates/spatial`, `rust/crates/cell`, `rust/crates/lang`), `proof/lakefile.lean` (bridge output import); retires `verification/verus/*/proof.rs`, `verification/verus/*/area.json`, `rust/crates/resolve/src/resolver/resolution_candidate.rs`, `rust/crates/fold-core/src/{ack,cover,kafka,ready,select}.rs` test-only models, and remaining `verification/rtdb/link/areas/erase_kernel/fixtures.tsv`.
- obligation:
  - Move every surviving Verus contract from `verification/verus/<area>/` inline onto its compiled product function in the owning crate with a ghost-only laws module compiled under `cargo verus`, eliminating every `#[path]` mount and `area.json`.
  - Add in-place Verus contracts and ghost laws for:
    - Rust in-memory IID hash trie types and steps in `rtdb-format` (replacing deleted `allium/memory-hash-trie.allium`);
    - rank-cutoff stopping rule in `rtdb-query-operators::sort` over `OrderBound` and the `(order key, iid)` total order in `rtdb-value::order` (X4', replacing deleted `verification/smt/rank-cutoff-order.smt2` and `rank-witness.smt2`);
    - `term_bound` in `rtdb-text` (`text/src/score/weights.rs`) over `Statistics::{Unit, Corpus}` (X3, replacing deleted `verification/smt/rank-bound.smt2`);
    - side-index plug-in trait obligations (Pass K);
    - `rtdb-tx::adapter::bounded_add::checked` (migrated out of `verification/verus/sql_resolution_candidate`), after which `rust/crates/resolve/src/resolver/resolution_candidate.rs` and `verification/verus/sql_resolution_candidate/` are deleted (pass E's `Resolution = Accepted { writes } | Refused(Refusal)` makes refused-resolution write-freedom structural);
    - resolve `rtdb-fold-core`'s `#[cfg(test)]` proof-model modules: promote `select.rs`/`ready.rs` to compiled product functions with Verus contracts refining `RTDB.History`/`RTDB.Read` or delete them, and delete `ack.rs`, `cover.rs`, and `kafka.rs` once their surviving laws live on compiled product functions.
  - Pin the external, shared (with Logkeeper) Verus-to-Lean bridge (never vendored) translating Verus's resolved representation into Lean definitions keyed by Rust path, and bind `RTDB.<Subsystem>.Refines` theorems directly to those generated names so any Rust rename breaks `lake build`.
- maps-to: Pass P §3.3, X3, X4'; `spec/writer.allium`, `spec/read.allium`, `spec/search.allium`, `spec/reclamation.allium`.
- mutation-controls: exact Verus postconditions on each compiled function; renaming a bound Rust item fails `lake build` through the bridge.

## Pass P5 — `rtdb-model` executable, `abs` trace refinement, and `proof-status` query

- status: deferred: optional future tooling; becomes `todo` once the `spec-lean` elaborator and the Verus-to-Lean bridge have a named source and revision. Spec traceability does not wait on it: `spec/README.md` and `verification/rtdb/TRACE.md` carry it by hand.
- design: `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/P-specs-and-verification/RECONCILED.md` (§1 items 3 & 6, §2, §3.2, §3.3, §4, X2', X11).
- format: Lean `lean_exe` targets in `proof/` (`rtdb-model` and `proof-status`) and hand-written `abs` in `RTDB.<Subsystem>.Refines` (or `.Trace`); no `SpecEvent` generated into Rust, no TLA+.
- files: `proof/RTDB/Model/Main.lean` (new `rtdb-model` `lean_exe`), `proof/RTDB/Status/Main.lean` (new `proof-status` `lean_exe`), `proof/RTDB/<Subsystem>/Refines.lean` (hand-written `abs` over bridge-translated port observation types); retires `rtdb-tracecheck`, `rtdb-oracle`, `verification/rtdb/oracle/`, `verification/rtdb/RTDB/Recovery/TraceLegacy.lean`, and `verification/rtdb/recovery_fixtures/`.
- obligation:
  - Merge `rtdb-tracecheck` and `rtdb-oracle` into one `rtdb-model` Lean executable in `proof/`:
    - replay deterministic-simulation port observations (from the owning crates' existing observation/effect value types translated by the bridge) through hand-written `abs : Observation -> Option Step` (or `List Step`) against generated `RTDB.<Subsystem>.Spec.Step`;
    - compute reference answers for history and temporal reads and bound queries via `RTDB.Query.eval` (run with no extension meanings; report any unmodelled construct as `Unmodelled`, never as agreement);
    - Generate new in-package fixtures from `rtdb-model` for active representation obligations and update the differential consumers to read them.
      Keep `oracle/selftest.jsonl` as evidence for the archived Classic oracle.
  - Implement on-demand `lake exe proof-status` Lean metaprogram listing every generated `Inv_<Name>` and `Guarantee_<Name>` with no proved theorem of that type (possibly instantiated at the subsystem's `Model`), joining strictly by type; never store its output and never add it as a CI gate.
- maps-to: Pass P §3.2, §3.3, §4, X2', X11.
- mutation-controls: mutating an observation in a recorded simulation trace is rejected by `rtdb-model` against `abs`/`Step`; an unmodelled query plan arm produces `Unmodelled`, never `Agree`.

## Pass P6 — Post-migration proof tree and ledger retirement

- status: deferred: optional future tooling; becomes `todo` once Pass P1–P5 and Pass O's CI proof jobs have landed.
- design: `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/P-specs-and-verification/RECONCILED.md` (§1 item 8, §3.2, §4, §6, X11) and `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/implementation/DEVIATIONS.md` (item 12; SHARD-v1 stands).
- format: plain `lake build` (in `proof/` and `proof/providers/`) and `cargo verus` wired in Pass O's CI workflow; no legacy proof trees or trackers.
- files: retires `verification/rtdb/{RTDB/,RTDB.lean,lakefile.lean,lake-manifest.json,lean-toolchain,oracle/,recovery_fixtures/,system/,link/,check_verus_bindings.py}`, `verification/verus/`, `PROOF-TASKS.md`, `VERIFY-DEBT.md`; keeps `verification/rtdb/shell_gate.py`, `verification/rtdb/shells/`, `verification/rtdb/SHELL-LAWS.md` (DEVIATIONS item 12 until owner names a replacement).
- obligation: once P1–P5 have landed and verified green in CI (`lake build` in `proof/` and `proof/providers/`, `cargo verus`), delete the superseded verification trees and move any remaining open proof work to tracker issues, updating `dev/lint-vocabulary.sh` to drop `check_verus_bindings.py` only when `verification/verus/` is removed.
- maps-to: Pass P §4, §6, DEVIATIONS item 12.
- mutation-controls: CI proof jobs (`lake build` in `proof/` and `proof/providers/`, `cargo verus`) and `dev/lint-vocabulary.sh` (`shell_gate.py` + `--selftest`, schema and proto lints, crate-graph checks) stay green.

## Pass D reclaim decision kernel (coordinator; d32114ef7d, 16e14987a5)

- status: written 35b6087588 (Lean sequence laws and controls for obligations 3, 4, 5, 6 and 8 in `RTDB.Reclaim.Kernel`; the shell rule for `CheckedEnding::lost`); the Verus contracts for all eight obligations are not written, see the question
- files: `rust/crates/reclaim/src/{evidence,reach,removal,disposal,due,physical,history}.rs` (pure kernel, d2aee7a227).
- obligation (Verus on the pure functions; Lean only where a sequence matters):
  1. `decide_object_removal` returns Delete only when no kept root reaches the object, with complete evidence; missing evidence aborts.
  2. Own-root keep reasons are withheld only when FinalRetirement AND CheckedEnding both hold.
  3. `disposal_verdict` returns Gone only with complete evidence, after holds lapse on keeper-witnessed lower bounds; `CondemnedSeries` is constructible only from Gone.
  4. Unknown is Keep: `CertifiedGenerations::project` maps any gap, `after < certified_prefix` or `after > through` to Unknown, and Unknown coverage yields Keep(UnknownCoverage). (This was a data-deletion defect fixed in 16e14987a5.)
  5. Only Unborn and UnsealedFork (end == inherited cut) skip coverage.
  6. The RH hold is Dropped-only, judged on keeper-witnessed time, never defers erasure, releases early on whole-database destroy, and is pinned by cert-compact.
  7. Forks protect only by reachability.
  8. A loss without a successor constructs no CheckedEnding. This absorbs the old loss-path disposal order.
- maps-to: shells disposal-tombstone and reverse-birth (rules from d32114ef7d and 16e14987a5).
- mutation-controls: one per obligation. Use the mutants landed with those commits, plus Verus area controls for the following:
  - Unknown projected to Known;
  - the conjunction in 2 weakened to a disjunction;
  - Premature retirement with a hold judged on local time.
- status (Verus contracts): written 3a76b6cb53 (RT-C; source unblocked by b3217c23bf). Ghost-only contracts on all nine steps of `rust/crates/reclaim/src/kernel_step.rs`, area `verification/verus/reclaim_kernel_step` (laws for obligations 1 to 8 over the kernel step, 22 controls including Unknown projected to Known, the own-root conjunction weakened to a disjunction, a hold lapsed on local time or on the upper bound, and a drop skipping coverage), link area `reclaim_kernel_step` (`link_projects_known`, `link_compacts_through`, `link_hold_until`, `link_removal_code`, `link_skips_code`, `link_lost_code`; `disposal_step` restates `verdictWith` in Verus, unlinked because `Evidence` is wider than the step's facts). The area verifies only once the source finding below is fixed.
- status (pass-D-verus-reach): written c3ac690202, pop-loop invariant 2d6d1fd929 after the `};` fix 6d366492ce (RT-C; unblocked by 0054a28fc6 `reach_step`/`is_visited` and c3278f99d7 `loss_live_through`). Contracts `reach_stepped` (pushes only unvisited ids, pops only visited ids down to the returned one, returns an unvisited id and marks it, so each id at most once; `visited` only grows), `is_visited` membership and `live_through_of`; laws for each, `walk_to_an_empty_frontier` (iterated to an empty frontier `reach_step` visits exactly the reachable ids; partial correctness) and `a_deletion_has_no_kept_reachable_reader` (obligations 1 and 7 end to end with `removal_step`), and the loss laws; 7 more controls (a visited id pushed, an id returned twice, a successor dropped, the loss clamp removed, the volatile end used as durable, and two contract variants). `lost_step` and `project_step` kept their shape, so `projects_known`, `lost_code` and their controls need no rebind. The shell's closure rule now exempts Verus `forall|..|`/`exists|..|`/`choose|..|` quantifiers, and its `reach_step` rule admits the ghost loop attribute.
- finding (RT-C 2026-12-08, source, resolved by 6d366492ce and 2d6d1fd929): `reach_step`'s pop loop (`loop { match frontier.pop() { .. } }`) is the function's tail expression, so no ghost `#[cfg_attr(verus_keep_ghost, verus_spec(invariant .., decreases ..))]` can attach to it (rustc gates attributes on expressions, cfg_attr included), and Verus rejects a loop without `decreases` ("loop must have a `decreases` clause"); until fixed, `reclaim_kernel_step` fails as a whole. Fix: end the loop with `;` (it diverges, so the function still type-checks) and re-point the shell rule "reach_step pushes only unvisited ids ..." at it; RT-C then attaches `invariant visited@ == old(visited)@, frontier@.len() <= queued(old(frontier)@, successors@, old(visited)@).len(), forall|k: int| 0 <= k < frontier@.len() ==> frontier@[k] == queued(..)[k], forall|k: int| frontier@.len() <= k < queued(..).len() ==> old(visited)@.contains(queued(..)[k]), decreases frontier@.len()`. Also, `erasure/src/passes/collection/coverage.rs` `StoredGenerations::through_loss` (the `loss_live_through` caller) has no shell rule binding it.
- finding (RT-C 2026-12-08, source): Verus rejects `disposal_step`'s let chain `if let EndingStep::Lost(successor) = facts.ending && !facts.successor_rooted_or_ended {` (rust_verify: "Verus does not currently support `let` expressions in conditions", verus-0.2026.11.20 `rust_to_vir_expr.rs`), a VIR error that fails the whole `reclaim_kernel_step` area. Rewrite as `if let EndingStep::Lost(successor) = facts.ending { if !facts.successor_rooted_or_ended { return Disposal::AwaitSuccessor(successor); } }` and update the `shells/reclaim-kernel-step.json` rule "one retire step serves every ending ..." that matches the let-chain text; no contract or control in the area names that line. A later shape change of `lost_step`/`project_step` (the routed loss-coverage rule) needs a rebind of `projects_known`, `lost_code` and their controls.
- Source history, dx-wire: commit 1 (`fix(reclaim,erasure,verification): wire the Pass D kernel into every production removal and disposal over projected generation coverage`) puts coverage, removal and the hold on every production path (finding (3)); commit 2 (`refactor(reclaim,verification): extract the pass D kernel decisions into a self-contained kernel_step`) adds `rust/crates/reclaim/src/kernel_step.rs` as recommended in (2) (`project_step`, `compact_through`, `retention_hold_step`, `lost_step`, `own_roots_withheld`, `claim_collectable_step`, `removal_step`, `skips_coverage_step`, `disposal_step`), bound by `shells/reclaim-kernel-step.json`. `reach` stays over its maps (obligations 1 and 7 still need the worklist form). dx-wire2 A: `reach` loops `kernel_step::reach_step(frontier, visited, successors) -> Option<u64>` with `kernel_step::is_visited(visited, id) -> bool` over integer ids (no let expression in a condition). dx-wire2 B adds `kernel_step::loss_live_through(durable, end) -> u64` (a checked declared loss is certified only through its durable point; existing signatures unchanged)
- question: (RT-A 2026-12-07) The Verus half cannot be written with ghost-only annotations. (1) None of the seven files can be mounted in an area: `evidence.rs`, `reach.rs`, `removal.rs`, `disposal.rs`, `due.rs` and `physical.rs` import `uuid::Uuid`, `rtdb_blob::key::ObjectKey`, `rtdb_value::timestamp::Timestamp` and `rtdb_budget::kernel::{DatabaseId, RetirementGrant}`, which the area crate cannot resolve, and they compute over `BTreeMap`/`BTreeSet` ranges, `sort_by`, `rposition`/`find_map` and `is_some_and`/`is_none_or` closures, which vstd does not specify; `history.rs` mounts only because everything but `below_history_floor` is gated `cfg(not(verus_keep_ghost))`, an executable-code change a proof lane may not make. (2) Recommendation, as for C3/C4 (6745f4187b) and Pass A (bd7a4e3b96): extract a self-contained `reclaim/src/kernel_step.rs` over plain integers and `bool`s, called by the current functions: `project_step(after, through, certified_prefix, covered: u64) -> bool`; `compact_through(retained_from, punctured_through, settled_through, pin: Option<u64>) -> u64`; `retention_hold_step(dropped_until: Option<i64>, tombstone, destroyed, witness_lower: Option<i64>) -> Option<i64>`; `skips_coverage_step` and the `disposal_verdict` decision over an enum of the ending kind and the evidence booleans; `own_roots_withheld(has_final_retirement, ending_names_database: bool)`; `removal_step(known, unsettled, reached: Result<Option<u64>, ()>, unrooted_tail, live_claim)`; `claim_collectable_step`; and `lost_step<T>(successor: Option<T>) -> Option<T>`. Obligation 1's evidence completeness and obligation 7's reachability-only protection need `reach`'s loop over a `Vec`/`Seq` worklist with membership answers supplied by the caller. Then the contracts and the three named Verus controls bind there. (3) Finding: the kernel's coverage and hold gates are not on any production path. `decide_object_removal`, `rank_root_objects`, `CertifiedGenerations::{project, compact}` and `retention_hold_pin` have no caller outside `rtdb-reclaim`; every production `DisposalEvidence` (`erasure/src/passes/collector.rs` `drive_disposal`, `collection.rs` near line 1269, `collection/loss.rs` `SuccessorRooted::read`) hard-codes `coverage: Coverage::Known`, and the collector builds `CheckedEnding::dropped(.., None)` with `witness: None`, judging the hold beforehand in `Collector::retained_disposal_until` (on `KeeperTime::bounded().lower()`, which matches the kernel). So obligation 4 ("Unknown is Keep") and the kernel's Await(UncertifiedCoverage) hold for the kernel but bind no production deletion today: production collection deletes through `erasure/src/passes/collection.rs`, which the reverse-birth shell binds separately. Either wire the projection into the collection and disposal callers, or record that coverage is enforced elsewhere and bind that.

## Pass K: link `bound_cutoff` (`sort/bound_cutoff.rs`) to `RTDB.Query.RankCutoff`

- status: written eef038b82c
- files: `verification/rtdb/RTDB/Query/RankCutoff.lean`, `verification/rtdb/link/areas/bound_cutoff/Equivalences.lean`, `verification/rtdb/link/areas/bound_cutoff/controls.json`, `verification/rtdb/link/specs.json`, `rust/crates/query-operators/src/sort/bound_cutoff.rs`.
- obligation: `017cb39174` replaced dead `sort/rank_cutoff.rs` and `verification/verus/rank_cutoff` with `sort/bound_cutoff.rs` and `verification/verus/bound_cutoff`, and the `20a8975672` restore re-pointed `verification/rtdb/link/areas/rank_cutoff` to `verification/rtdb/link/areas/bound_cutoff` (`may_consult`, `breaks_ties_by_iid`, `iid_before`, `row_before`). Add the matching Lean definitions (`mayConsult`, `breaksTiesByIid`, `iidBefore`, `rowBefore`, over `Comparison`) and laws in `verification/rtdb/RTDB/Query/RankCutoff.lean` so `python3 verification/rtdb/link/run.py --area bound_cutoff` proves all four equivalence theorems and kills all five controls in `verification/rtdb/link/areas/bound_cutoff/controls.json`.
- maps-to: `017cb39174` law table, `verification/verus/bound_cutoff/`, `verification/rtdb/shells/sort-cutoff.json`, Pass K §3.6.
- mutation-controls: `unknown_bound_iid_is_earlier`, `allows_key_ties`, `equal_iid_is_earlier`, `ignores_short_runs`, `ignores_tie_direction` (all in `verification/rtdb/link/areas/bound_cutoff/controls.json`).

## Pass E: suspension admission keyed on the request kind (ox-assembly)

- status: written 327e133633 (RT-C: `RTDB.Writer.SuspensionKind` (a)-(e) with thirteen controls; the shell rules and mutants are the source commits' in `shells/suspension.json`; the lowering's kind preservation and an `Adds` condition's non-emptiness are premises; files 1 and 2 re-pointed, and `RTDB.Writer.Suspension` drops the retired `erasure_only` model)
- finding (RT-C): the wake rule is stricter than `transact_kind`: a submit with no primary mutation whose alternative (a guard condition) erases only is the erasure kind at the writer, yet `submit_frame_erases_only` requires a primary mutation, so such a first submit does not wake a parked suspended database (`Controls.an_erasure_with_no_primary_mutation_does_not_wake`; closed by 12734b7401 and 73bb2d6c0d). Safe (nothing writes), but it is an erasure a suspension refuses; aligning `submit_frame_erases_only` with `all_ops` non-empty would close it.
- wake-classification: written 73bb2d6c0d (RT-C: one `erasesOnly` for `Submit.ErasesOnly`/`transactKind` and the wake; law `the_wake_and_the_writer_classify_erasure_by_one_function`; the control `an_erasure_with_no_primary_mutation_does_not_wake` is now the law `an_erase_only_alternative_with_no_primary_mutation_wakes_and_records`, with the old wake check kept as `Controls.a_wake_that_requires_a_primary_mutation_diverges_from_the_writer`; TRACE P35 binds the data-api and flight-sql regressions); source landed (lane wake-classify, `fix(tx,cell-api,writer,data-api): the wake and the writer classify erasure by one function`): `tx/src/adapter_request.rs` `erases_only(ops, alternative)` (an operation in either branch, every operation of either branch an erase, no adding condition) is the one classification; `writer.rs` `transact_kind` and `log_entry.rs` `erasure_derived_tables` call it (with `otherwise` empty), and the wake (`data-api` `suspended_submit_purpose`) decodes the frame, lowers its branches through `cell-api` `lower_submit_branches` (which `lower_data_submit` also uses) and calls it. `cell-api` `submit_frame_erases_only` is deleted. Owed in `verification/rtdb/RTDB/Writer/SuspensionKind.lean`:
  1. Header (around line 49): find `` `cell-api/src/protocol/flight.rs` `submit_frame_erases_only` (`submitFrameErasesOnly`): `a submit frame erases only when every mutation of either branch erases` ``; replace with `` `tx/src/adapter_request.rs` `erases_only` (`erasesOnly`): `a submit erases only when it has an operation and every operation of either branch erases`; `adapter-server/src/data/adapter.rs` `suspended_submit_purpose` over `adapter-protocol/src/native.rs` `lower_submit_branches`: `the wake and the writer classify erasure by one function`; `cell-api` `lower_data_submit`: `the writer lowers a submit's branches as the wake lowers them` ``.
  2. `WireSubmit.ErasesOnly`: find `r.adds = false ∧ r.mutations ≠ [] ∧ ∀ m ∈ r.allMutations, m.isErase = true` (both occurrences, the def and its `Decidable` instance); replace with `r.adds = false ∧ r.allMutations ≠ [] ∧ ∀ m ∈ r.allMutations, m.isErase = true`, and restate `submitFrameErasesOnly` as `fun r => r.map (fun r => transactKind r.lower = .erasure)` or prove `submitFrameErasesOnly (some r) = true ↔ transactKind r.lower = .erasure` as a law (the wake and the writer classify erasure by one function).
  3. `Controls.an_erasure_with_no_primary_mutation_does_not_wake` (around line 847) no longer holds; replace it with the law `an_erasure_with_no_primary_mutation_wakes : submitFrameErasesOnly (some alternativeOnlyFrame) = true ∧ transactKind alternativeOnlyFrame.lower = .erasure`, and keep a control for the old conjunct `r.mutations ≠ []` as the divergent mutant.
- cause: `Transact::erasure_only` and `ResolvedTransact::writes_beyond_erasure` are deleted (pass E §141): `WriteView::admit` admits a `Transact` as `RequestKind::Write` only, and suspension admits exactly `RequestKind::Erasure`.
  The per-effect classification moved to `rtdb_tx::log_entry::effect_commits_beyond_erasure`, which `commits_beyond_erasure` applies to each record.
- files:
  1. `verification/rtdb/RTDB/Writer/PlacedDelete.lean`: find `` `tx/src/transact.rs` `ResolvedTransact::{writes_beyond_erasure, `` and the doc comments naming `` `writes_beyond_erasure` ``; replace with `` `tx/src/log_entry.rs` `effect_commits_beyond_erasure` `` (the law is unchanged: a placed delete commits beyond erasure).
  2. `PROOF-TASKS.md` suspension entry: the mutation controls on `erasure_only` are retired with it; the control on `writes_beyond_erasure` now targets `effect_commits_beyond_erasure`, and the test `only_erasure_passes_a_suspension_and_only_its_effects_leave_it_unbroken` is now `only_erasure_effects_leave_a_suspension_unbroken`.
- maps-to: `verification/rtdb/shells/{suspension,placed-row-keys}.json`.
- amendment (design-partner ruling 2026-12-08, eg-s8 erase-suspended): erasure stays recordable on a suspended database. `WriteView::admit` admits a `Transact` as `writer.rs` `transact_kind(request)`: one typed submit whose operations, both branches, are all erases and whose condition adds nothing is `RequestKind::Erasure`; every other transaction, a mixed submit included, is `RequestKind::Write`. The adapter binding (`adapter_writer`) admits `RequestKind::Erasure`. Any Lean text modelling transaction admission as `Write` only re-points to this classification; the shell laws are `transaction admission requires erase only operations`, `a suspended transaction checks both operation branches`, `transaction admission is the write kind` and `an adapter binding admits the erasure kind and reads no submit`.
- amendment (eg-s8 erase-gaps, granted path): a granted (capability-bearing) submit's scope is checked as `writer.rs` `granted_kind(request, erases)`: `RequestKind::Erasure` only when `transact_kind` is erasure and the grant carries erase rights (`SubmitGrant::erases`: a capability's `Right::Write`, never a workload grant), else `RequestKind::Write`; `WriterAdmission::require_scope_for` checks the erasure kind on its epoch alone and every other kind also against the suspension. Shell laws: `a granted erasure passes a suspended scope only under erase rights`, `a granted shard erasure passes a suspended scope only under erase rights`, `a suspended scope admits the erasure kind on its epoch alone`, `an ungranted scope check is the write kind`, `a capability erases under the write right and a workload grant never erases`.
- amendment (eg-s8 erase-gaps, hold copy): the suspension backstop and scan (`log_entry.rs` `commits_beyond_erasure`) classify a put by its origin: `erasure_derived_tables` is `None` unless the record's own canonical request is an erase-only typed submit (the `transact_kind` conjuncts), and then names exactly the `Index::Changes` of each table its `EraseVersions` erase and, under a hold, `sys.held` with its index tables; `effects_commit_beyond_erasure` admits only a `Put` into those tables. Any Lean model of `effect_commits_beyond_erasure` as the suspension's record predicate re-points to `effects_commit_beyond_erasure`. Shell law: `an erasure's own puts are classified by their origin and a client put never is`.
- amendment (eg-s8 erase-gaps, pool ingress): a submit exchange under the database's own authority (no writer epoch) refused `rtdb/suspended` at its Serving wake reads its first submit and retries the writer with `WriterPurpose::Erasure` iff `tx` `erases_only` holds of its branches as `cell-api` `lower_submit_branches` lowers them (an operation in either branch, every operation of either branch an erase, no adding condition), the one classification `transact_kind` admits by; otherwise the refusal stands, so a write never wakes a suspended database. The erasure-woken writer admits each submit by `transact_kind`. Shell laws: `a suspended submit exchange wakes for erasure only on an erase-only first submit`, `a submit erases only when it has an operation and every operation of either branch erases`, `the wake and the writer classify erasure by one function`, `the writer lowers a submit's branches as the wake lowers them`.

## Explicit system time retired: `TimeReq::Explicit`, `GrantRequest::lead`, `Ask::lead` are deleted (RT-C, design-partner ruling 2026-12-08)

- status: written 37994a8054 (Verus `system_time`: the explicit law and controls `accept_an_explicit_time_beyond_lead`, `admit_an_explicit_tie` retired as gone by design, `lose_the_predecessor_time` re-pointed at `automatic_time`'s step past the predecessor; link controls re-pointed; `Sequencer.lean` without `lead`; the trace and `temporal.tsv` without the seven explicit cases; the Rust trace test's explicit filter is now a no-op, left for a test edit) (proof-text re-point; behaviour-neutral: no production caller built an explicit request or a lead, every ask took `TimeReq::Observed` and `lead: None`)
- cause: nothing constructs `TimeReq::Explicit` outside `rust/crates/tx/src/system_time.rs`'s own tests and `verification/`; `Ask::of` and `GrantRequest::observed` are the only builders of an ask and set `Observed`/`None`; the sequencer's `observed_at` re-wrapped it. `TimeReq::Hint` stays (the `lead` argument of `assign` stays for it); `TimeRefusal::{NotAfterPredecessor, LeadsTooFar}` stay, now never produced by `assign`.
- files:
  1. `verification/verus/system_time/laws.rs`: drop the `TimeReq::Explicit` uses (`no_assignment_uses_the_open_endpoint`'s `explicit` case; remove `explicit_time_has_an_inclusive_lead_bound` and its entry in `area.json` `required_functions`, or restate it for hints); `link_projection.rs`: kinds above 1 no longer exist (`assign`, `time_assignment_projects_to_the_link`); `area.json` controls `accept_an_explicit_time_beyond_lead` and `admit_an_explicit_tie` retire with the arm.
  2. `verification/rtdb/RTDB/Writer/Sequencer.lean` (`request.lead` at lines 194 and 308; `GrantRequest` loses `lead`, `assign` is applied to `none`), `verification/rtdb/link/areas/system_time/{Equivalences.lean,controls.json}` (`.explicit`, `lean_interprets_a_hint_as_an_explicit_time`), and the Lean reference trace `verification/traces/temporal.tsv`: its seven `explicit` time cases are no longer run (`system_time/trace_tests.rs` skips the kind and asserts 9 cases); regenerate it without them and restore the case count there.
- maps-to: SHARD-v1 §5 (system time is the grant's, from the keepers' witness; no client names a time).
- mutation-controls: `shells/funded-clock-range.json` forbid `the writer's grant asks carry no explicit time and no lead` with mutants that put `TimeReq::Explicit` and a `lead` field back.

## `Home::restore_globals` deleted (RT-C)

- status: written e67e04c0f4 (RT-C: the home-resume and timed-global entries name `HomeResume::of_frames` alone; no Lean module, TRACE row or shell rule cited `restore_globals` beyond the forbid in `shells/home-resume.json`, which holds; `RTDB.Multi.HomeResume`'s premise never used it) (proof-text re-point only; behaviour-neutral)
- cause: it had no caller anywhere in the repository; a resumed home's shipped list is `HomeResume::of_frames`'s `globals` (and a shard's `topology::global_records`).
- files: the `SHARD-v1 V6: home's own timed write ...` entry above names `Home::restore_globals` in its files and in obligation (d): read "`HomeResume::of_frames`" alone; `verification/rtdb/TRACE.md` and the `RTDB.Multi.TimedGlobal` text that cite it, if any, likewise.
- maps-to: SHARD-v1 V6.
- mutation-controls: `shells/home-resume.json` forbid `a resumed home rebuilds its shipped globals only from its log's frames, never by a later restore`, with a mutant that puts the function back.

## Audit 7 S8: shard-owned due firing under a claim (sc-due)

- status: todo
- files: `rust/crates/cell-due/src/due_queue.rs` (`DueRegisters::{retime, announce, arm_sole, rebuild, current}`), `rust/crates/cell-due/src/due_runner.rs` (`report_due`, `DueRunner::{review_buckets, serve_bucket, run_bucket, fire_work, fire_marker}`).
- obligation: (a) one invitation generation is fired at most once: a fire acts only after its CAS retires that generation (`retime(.., Attempt::Claim)`), and no other step re-indexes a retired generation; (b) no due is lost across a shard hand-off or a runner crash: at every step of `retime` the item is named by an indexed generation whose invitation is either a queue row or an entry of its shard summary's `publishing` set, which `rebuild`, `due_batch` and `repair_page` publish; (c) the act is bounded below the claim, so the successor never comes due while the act runs; (d) a report arms every invitation of its set before the record CAS, so the record never names an item the time index lacks.
- Idle collection source extends the S8 projection with a one-slot standby, permit deferral, post-pass lease count and generation-checked settlement.
  The worker keeps one standby through permission changes and the foreground remains serial.
  The prefix bound counts offers under continued rank, timer and task service, charging inherited stalls.
  A blocked move lookup precedes both claim samples.
  The aligned-clock counterhistory does not discharge cross-node clock or renewal obligations.
  The segment bound counts matching rotations and actual port polls separately.
  Rust correspondence, provider service and proof execution remain owed.
- The foreign-source invitation obligation is archived with the [pre-removal S8 task](https://github.com/bijectionhq/rtdb/blob/723fad63497994a47db0aa2a93de13ee2389a6d5/PROOF-TASKS.md#audit-7-s8-shard-owned-due-firing-under-a-claim-sc-due).
- maps-to: `spec/control-plane.allium` `DueShardTenure`, `ClaimDueInvitation`, `ReportArmsInvitationsBeforeRecord`; `verification/rtdb/shells/due-report.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_due_report_never_falls_below_what_the_head_owes` (claim and current check dropped, the act's bound widened, ownership filter or per-batch rank check dropped, acquisition reconciliation dropped, generation filter or announcement dropped from `retime`, the retired row left behind, the sole-kind check weakened, a pool-wide relist injected).

## Pass D kernel step: the disposal gate no longer awaits predicates (px-erase)

- Implementation and proof sources updated, execution deferred.
- The deleted predicate-erase family supplies no admission input.
  `Reclaim.Kernel.retire_requires_observation` and Verus `retire_and_gone_cover_every_ending` retain the coverage requirement for initial and resumed plans.
  Only Unborn and an UnsealedFork at its inherited cut skip coverage.
- `grant_inventory` requires all three lists empty and `grant_origin` traces a tombstoned grant through recorded retries to the initial decision.
  The storage history must include the originating decision and truthful observations of its writes.
- Mutation inputs in disposal-tombstone, reclaim-kernel-step, reclaim-wiring and reclaim_kernel_step cover missing staging, admission, coverage, inventory and clock gates.
  No execution result is claimed.

## Wave 46 I9 signed SQL section proof bindings

- status: todo
- Round 27 converged 3 and 15 and wave 46 I9 removed owner-pack member offsets, ordinal document windows, ordered valid-time block coordinates and page slots, and replay-block receipts: their source helpers left the runtime crates at `f3fb298eb6`, and `cdea1fb055` moved them into their Verus areas as models.
  The `verification/ordered-index/` harnesses for the packed seek left at `2eecc37fac`.
- Retire the model-only Verus areas `search_member`, `search_windows` and `ordered_replay`, whose `verification/rtdb/inventory.tsv` verdict is already `retire`, together with every companion: `verification/verus/{search_member,search_windows,ordered_replay}/`, `verification/rtdb/link/areas/{search_member,search_windows,ordered_replay}/`, their entries in `verification/rtdb/link/specs.json` and rows in `verification/rtdb/link/inventory.md`, `verification/rtdb/RTDB/Query/{SearchMemberBounds,SearchWindows}.lean` with their imports in `verification/rtdb/RTDB/Query/All.lean`, `verification/rtdb/RTDB/Link/OrderedReplayModel.lean`, `verification/cases/lean-{SearchMemberBounds,SearchWindows}.json`, their inventory rows, and their mentions in `spec/README.md` and `verification/rtdb/TRACE.md`.
- Bind the surviving conservative-impact obligation to `Weights::term_bound` in `rust/crates/text/src/score/weights.rs` and the signed posting inputs in `rust/crates/sql-indexes/src/search.rs`. Control the switch to unit statistics, a substituted frequency or length, and omitted rounding padding with the `sort-cutoff` shell mutants.
- Bind the surviving ordered seek obligation to `IndexRead::entries_bitemporal` in `rust/crates/index/src/section.rs` and the signed range construction in `rust/crates/sql-indexes/src/ordered.rs`. Cover both half-open endpoints and a range that nets an earlier version against a later retraction. Mutate the exclusive endpoint to inclusive and skip the retraction.
- Bind the surviving replay completeness obligation to `section_coverage` and `repaired_sections_at` in `rust/crates/fold-persisted/src/index.rs`. Preserve the existing `section-coverage` and `pin-floor` controls for a missing live or file section, treating missing sections as empty, and incomplete owner evidence.
- Map these obligations to `spec/search.allium`, `spec/ordered-index.allium` and `spec/index.allium`.

## SHARD-v2 R55: the sequencer judges a submission's window at grant; the requested-time machinery is unreachable

- status: todo
- cause: `Sequencer::grant_on` sets `Grant::fit` from `TimeWindow::fit` of the assigned instant, and home returns it on every grant (`ShardGrant::fit`). `TimeReq::Hint`, the `lead` argument of `system_time::assign` and `TimeRefusal::{NotAfterPredecessor, LeadsTooFar}` have no builder (RECONCILED-52 item 2 deletes them), yet they stay: `system_time.rs` is mounted by Verus, `verification/traces/temporal.tsv` holds their Lean cases, and `rtdb.shard.v1` (`Ask.Hint`, `TimeRefusal.Kind`) and `rtdb.data.v1` (`Refusal.NotAfterPredecessor`, `LeadsTooFar`) are pinned.
- files: `rust/crates/tx/src/time_window.rs`, `rust/crates/writer/src/multi/sequencer.rs` (`grant_on`), `rust/crates/tx/src/system_time.rs`, `verification/rtdb/RTDB/Core/History/Time.lean`, `verification/traces/temporal.tsv`.
- obligation: add the window verdict to the V11 statement (the assigned time is the line's, never the submission's; `fit` is Late iff at >= before, Early iff at < not_before and not Late, and the verdict never changes the assigned time or the slot taken). Then drop `Hint`, `lead` and the two dead refusals from the Verus spec and the Lean model, regenerate the temporal trace without them, and delete them from `system_time.rs`, `codec.rs`, `tx::adapter` and `outcome.rs` (the wire values stay reserved).
- maps-to: SHARD-v2 §6 V11, RECONCILED-52 item 2; `verification/rtdb/shells/time-window.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_time_window_is_filled_at_grant_and_an_impossible_one_is_refused_by_kind`.

## SHARD-v2 R52/R53: an erase's follow-ups are owner-targeted dues

- status: todo
- cause: `DuePurpose` gains `AfterErase(AfterErase)` and `DueKey::AfterErase`; it joins by the default arm (`(a, _) => a`) as `ResolveFamily` does, so the `Purpose` model of `RTDB/Due/Report.lean` needs no new case, but its binding inventory should name the variant as joined by the default arm.
- files: `rust/crates/writer/src/due.rs`, `rust/crates/cell-due/src/due_queue.rs`, `rust/crates/cell-due/src/due_runner.rs`, `rust/crates/cell/src/node_dues.rs`, `rust/crates/writer/src/multi/erasure.rs`
- obligation: a follow-up is armed once per (erase position, owed kind, owner, placement version) before the masking mark passes the erase; a fire whose owner's witness is recorded changes nothing and wakes nothing; the pool-level erase job wakes no database.
- maps-to: SHARD-v2 R52, R53; `verification/rtdb/shells/erase-follow-up-dues.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_an_erases_follow_ups_are_owner_targeted_dues_and_the_erase_job_wakes_nothing`.

## SHARD-v2 R59 with R45: a bound refuses only a cleared writer; an uncleared debit is owed as debt

- status: todo
- cause: a writer the bound is above must never learn whether a spend fits (R45 `ConstraintAboveWriter` law), so an uncleared debit commits and owes what free cannot cover, and a capacity refusal names its bound and carries the fit/full bit only for a cleared writer.
- files: `rust/crates/typed/src/bound/ledger.rs`, `rust/crates/typed/src/judge/bounds.rs`, `rust/crates/typed/src/submit.rs`.
- obligation: (1) the judge's outcome for a writer the bound is above is independent of the bound's rows beyond what the batch itself supplies: it never refuses on fit, and the refusal type carries no fit bit for it; (2) conservation `Σ(spent + headroom) + free = max + debt` holds across `overdraw`; (3) while `debt > 0` no block spends headroom locally (every lease at the owing cut is lapsed), so a cleared spend is refused exactly when `Σ spent + delta > max`; (4) only the selected arm's writes reach the bounds judge.
- maps-to: SHARD-v2 R59, R45, R39; `verification/rtdb/shells/{bound-judge,escrow-bounds}.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_the_writers_clearance_decides_whether_a_bound_refuses_or_owes_and_no_fit_bit_reaches_a_writer_it_is_above`.

## SHARD-v2 R53 the purge receipt settles over the family window from durable records alone

- status: todo
- cause: the hosted purge receipt of an erase by unit waited for each fork member's own resolution entry and its purge, evidence a wake due and a peer request produced; a cold or parked member left the receipt pending, and a rewrite was attributed per member job rather than once per covered erase.
- files: `rust/crates/erasure/src/receipt.rs` (`settle`, `completed_claim`), `rust/crates/erasure/src/progress.rs` (`EraseProgress::{RewriteClaimed, Disposed}`, `EraseEvidence::{rewrite_clear, rewrite_retired, disposed}`), `rust/crates/erasure/src/passes/erasure.rs` (`claim_window`, `may_hold_units`, the claim and the retired set), `rust/crates/erasure/src/passes/erasure/audit.rs` (`record_coverage`), `rust/crates/maintenance/src/unit_purge.rs` (`may_hold_units`), `rust/crates/database/src/adapter.rs` (`settled`, `family_receipt`, `MemberPurge::attribute`).
- obligation: (1) an originating erase by unit is purged iff every holding or clear database its claims name is named by a completed claim attributed to it, or disposed, every retired one is disposed, and every keyring punctured at it and at each discharging later position is shredded in both regions; (2) a claim at a later position is attributed only when that erase closes every unit this one closes; (3) the receipt's counts are the work of each attributed pass exactly once; (4) the receipt reads only ledger entries and progress records, never a due, a peer reply or a member's resolution; (5) a window of the issuer alone writes no claim, so N = 1 is unchanged.
- maps-to: SHARD-v2 R53, K11; `verification/rtdb/shells/purge-receipt.json`, `verification/rtdb/shells/owner-mask-fence.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_purge_receipt_settles_from_durable_records_alone_and_attributes_a_rewrite_once_per_covered_erase`, `verification/rtdb/shell_gate.py::test_an_owner_fences_its_writes_and_flush_against_the_committed_mask_and_a_purge_claims_before_it_rewrites`.

## SHARD-v2 R53, R37 staged payloads hold the purge receipt

- status: todo
- files: `rust/crates/erasure/src/passes/erasure.rs` (`staged_holding`, `staged_pending`), `rust/crates/fold-persisted/src/history/staging/objects.rs` (`StagingRoot::carries_units`), `rust/crates/erasure/src/progress.rs` (`RewriteClaimed.staged`, `EraseEvidence::rewrite_staged`), `rust/crates/erasure/src/receipt.rs` (`completed_claim`).
- obligation: (1) a database is discharged only by a completed claim whose window found no staged part carrying the erase's units and no protected payload of its key group, held by no staging root, whose key custody is not retired in both regions; (2) a pass that found such staging leaves the erase owed and fails retryably; (3) read from staging roots and key custody records alone; (4) N = 1 unchanged (no claim, no window).
- maps-to: SHARD-v2 R53, R37; `verification/rtdb/shells/purge-receipt.json`, `verification/rtdb/shells/owner-mask-fence.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_purge_receipt_settles_from_durable_records_alone_and_attributes_a_rewrite_once_per_covered_erase`, `verification/rtdb/shell_gate.py::test_an_owner_fences_its_writes_and_flush_against_the_committed_mask_and_a_purge_claims_before_it_rewrites`.

## An admitted Home history hold clamps both readers and collection

- status: todo
- files: `rust/crates/writer/src/pipeline/backup.rs` (admission, release and history clamp), `rust/crates/fold-persisted/src/history/retention.rs` (durable retention fold).
- obligation: An admitted, unexpired named hold remains a lower bound for dropping the history it retains until release.
- obligation: Admission below the raised floor refuses; a release removes the durable bound without emitting any separate owner mail.
- maps-to: `spec/history.allium` `FeedHold.AnAdmittedHoldIsEveryOwnersFloor`; `verification/rtdb/shells/named-floor.json`.

## Held images use one unit selection (R42, R52, R53/K11, R66, R75)

- status: todo
Bind the index, erase judge and family read mask to the attached hold unit and still-open exact generations in `spec/erasure.allium` and `spec/read.allium`.
Check that a closure masks an image even before a member resolves exact versions, including when a fork, promotion or restore inherits the image.
Bind retained-file purge to the matching coordinates of that file view and require that a descriptor predating hold and generation evidence cannot exclude it.
Model reseal as replacement by an injective generation unit and prove that closing an older generation cannot select the successor on that attachment.

## Held copies register, are judged and are scanned by stored attachments (R75, K3, K9, X12)

- status: todo
- files: `rust/crates/typed/src/judge.rs` (`held_copy`), `rust/crates/tx/src/transact/candidate.rs` (`Candidate::execute_row`), `rust/crates/shard/src/multi/writer/fold_set.rs` (`written_units`).
- obligation: capture preserves the canonical image and stores the hold unit and the source generations that the capture decision leaves open.
  Every attachment is checked for closure and registered at the copy's owner.
  A write attached to a closed unit is refused `Erased`.
  A subsequent erase of the hold unit or a stored generation attachment reaches the copy.
  Marker prefetch, registration and the K9 append check use the stored attachments.
- maps-to: `spec/erasure.allium` `EraseByUnit`, `verification/rtdb/shells/held-copy-subject-erase.json`, `erased-units.json`, `scoped-erase.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_no_subject_erase_masks_purges_or_refuses_a_held_copy`.

## R79 tidy: re-point the Lean mounts of the moved frame header

- status: todo
- files: `verification/rtdb/RTDB/Multi/StreamOrder.lean`, `verification/rtdb/RTDB/Multi/ParkHandBack.lean`, `verification/rtdb/RTDB/Writer/Sequencer.lean`, `verification/rtdb/RTDB/Log/FrameAddress.lean` (their `log/src/frame_header.rs` citations).
- obligation: mechanical. `FrameHeader`, `FrameCoordinates`, `FrameAddress`, `RestoredControlFields` and their error codes now live in `rust/crates/history/src/frame_header.rs` (`rtdb_history::frame_header`, `rtdb_history::errors`), unchanged, so the shared certificate verifier in `rtdb-adapter-api` (Foundation only) can decode headers (R79 §3.3). Re-point the doc citations; no theorem changes.
- maps-to: R79 NOTE-final §3.3, §10 seams; `verification/rtdb/shells/{frame-address,frame-commitment,frame-overhead,stream-order,multi-replay,fork-filter-opening,restore-scales}.json` (re-pointed).
- mutation-controls: unchanged.

## R79 §3.1, §3.3: Verus for the fold, the Merkle trees and the range proof

- status: todo
- files: `rust/crates/history/src/merkle.rs` (`leaf_hash`, `node_hash`, `root`, `Peaks::{push, tree_root}`, `RangeProof::{prove, verifies}`), `rust/crates/history/src/mark_fold.rs` (`MarkFold::{encode, decode}`, every `FoldLeaf::{encode, decode}`), `rust/crates/history/src/frame_header.rs` (`PLACED`, `HEADER_CONTROL`, `mark_fold_digest`, `xact_control_digest`).
- obligation: (1) `Peaks::tree_root` of the peaks after `n` pushes equals `root` of the `n` leaves (RFC 6962); (2) `RangeProof::verifies(run, tree)` implies `run` is exactly the leaves at `[first, first + run.len())` of the list `tree` commits (binding under collision resistance), and `prove` is complete for every non-empty in-range run; (3) every fold and leaf decoding is the left inverse of its encoding and refuses every other byte string (one encoding); (4) a header carries at most one commitment, `PLACED` only on a continuing frame, and the control kind is bound under the seal.
- maps-to: R79 NOTE-final §3.1, §3.3, §10 (CR6 premises); unit tests `merkle::tests`, `mark_fold::tests`, `frame_header::tests::{placed_is_bit_0x80_of_the_variant_byte_and_never_rides_on_a_genesis, a_control_commitment_round_trips_at_the_length_of_a_restore_commitment_and_never_beside_one}`.
- mutation-controls: `RangeProof::verifies` without the unused-hash check; `Peaks::push` merging one peak too few; a decode that accepts a trailing byte.

## R84 Lean replaced writer exclusion

- status: todo
- files: a Lean model under `RTDB.Transaction` restating the retired `FencedHandoff` TLA+ model (deleted at `6594eb2496`), `spec/transaction.allium`, `spec/history.allium`, and the Bijection tenure-fence driver and consumer bindings once the R84 source lands.
- obligation: prove `replaced_writer_cannot_advance_or_decide` for TH2, TH6, and TH7, with the data decision's predecessor, the recorded per-database `raised_at`, the current-incarnation complete cut, and the source S0/S1 order as hypotheses.
  Before the boundary, any admitted old-tenure write lies below the consumer cut.
  Once the boundary is raised, a replaced writer can neither decide another claim nor advance source progress through S1.
  Account for the new incarnation gate, the retire boundary, and Unassign cleanup before a resumed source's first ordinary write.
- maps-to: R84 final §§3.3–3.8, TH2, TH6, TH7, and §§4 and 7.
- mutation-controls: judge a claim against the batch's post-state, admit an old value after a successful raise, accept a stale or incomplete consumer cut, omit S0, and let an aborted source resume before void S1 cleanup.

## R84 Verus fence encodings, join, and range domination

- status: todo
- files: the R84 typed fence codec and judge, persisted fold fence register and lifecycle head joins, plus the Verus areas to bind once those mounts land.
- obligation: prove that the fixed-width big-endian key is injective and preserves lexicographic `(ledger_id, marker, epoch, slot)` order, and that decoding distinguishes explicit positive `at`, explicit `sealed`, and invalid zero, absent, malformed, or ambiguous inputs.
  Prove the register join is associative, commutative, idempotent, and inflationary, with committed `raised_at` evidence retained across retries and RC7 head joins.
  Prove half-open range membership and `id_end` isolation, sealed-range domination over individual keys under joins, compaction preserving observable values and boundaries, and incarnation-scoped confirmation.
- maps-to: R84 final §§3.1–3.2 and §§5–7, F1–F3, F5, F7, and SHARD-v2 RC7.
- mutation-controls: use little-endian bounds, omit epoch or slot, accept an absent oneof as sealed, take a cut or one donor instead of the head join, include the exclusive upper endpoint, cross an `id_end` into the next id, and resurrect a compacted lower entry.

## R87 step 7 named global expectations

- status: todo
- files: `rust/crates/typed/src/judge.rs`, `rust/crates/tx/src/transact/{adapter_resolve,entry}.rs`, `rust/crates/fold-persisted/src/history/{global_generations,fork_child,restore}.rs`.
- obligation: An owner accepts an expectation only when the generation from its ordered prefix matches. Home publishes only the selected branch's named mutations, and V6′ prevents a grant from overtaking them. Preserve the prior transaction descriptor IDs when no named mutation is recorded. Restore and fork take the named generation at their selected versions.
- maps-to: R87 §7 and §2.12 R94, SHARD-v2 A13 and V6′, the retired `GlobalExpectR94` TLA+ model (deleted at `6594eb2496`; restate it in Lean with this binding), transaction and shard Allium specifications.
- mutation-controls: Bypass the expectation, grant ahead of a shipped global, stamp a local version, omit a named write, or write an empty snapshot.
- shell classifications: MOVED — timed-global, global-stamp, fold-meta, fold-subfolds, inherited-restore, replica-restore, generation-floor, placed-row-keys, shard-tenure-fences, row-deadline-head, staged-publication and r97-shard-anchor. LOST — none.

## Ordered erasure unit bindings

- status: todo
- Obligation: a write-only principal can attach a unit without acquiring read authority at the binding point.
- Obligation: a selected binding creation and its carrier linearize at one owner cut, concurrent first uses converge on one live binding, and a retained retry cannot mint again.
- Obligation: an exact reference to an erased incarnation still refuses after retirement, and later use of the subject has a fresh unit with the same R97 routing cell and a different closure digest.
- Obligation: SHARD must authenticate the binding owner's tenure and ordered premise before including both the binding and the carrier in one Xact.
- Mutation controls: `verification/rtdb/shell_gate.py::test_owner_binding_refuses_closed_and_reuses_live_incarnation` and `test_selected_binding_is_atomic_at_its_owner`.

## R87 step 6b, base-row Place hint

- status: todo
- files: rust/proto/rtdb.data.v1.proto, rust/crates/tx/src/typed/placer.rs, rust/crates/adapter-server/src/data/{service,adapter}.rs, and a Lean model under `RTDB.Transaction` restating the retired `TypedPlaceHint` TLA+ model (deleted at `6594eb2496`)
- obligation: The authorized caller receives a cell and hint from one catalog. An absent key has the same route as a put of that key would at the observed placement. Moving ownership can stale the hint but never permits an operation to skip its own owner check.
- maps-to: R87 §5, typed-place-hint, R57 §1.
- mutation-controls: stale hints authorize decisions, derive a different cell from the writer, skip the database rebinding check or authority recheck, encode Home as cell zero.

## R87 step 1a placed-only descriptor boundary

- status: todo
- files: `verification/rtdb/shells/placed-only-descriptors-frozen.json`, `rust/crates/fold-persisted/src/catalog/roots.rs`, `rust/crates/writer/src/pipeline/tests/differential.rs`.
- obligation: Preserve the admitted family set and generated SchemaIds of a never-placed open, including the full import closure of TxBatch.
  Every frame of a never-placed database is free of placed-only sections and their admissions.
- maps-to: Placed-only encoding PO-1, NOTE-final §9, `spec/shard.allium`, the existing N=1 frame golden.
- mutation-controls: Add a field to the existing Anchor effect descriptor, add a fixed owner section to transaction metadata, or move a placed-only family to the open inventory.
- PO-1 remains bound by `placed-only-descriptors-frozen`, including the ordinary open admissions and TxBatch import closure.

## R97 Home unit prefix

- status: todo
- files: `rust/crates/value/src/{unit_digest,cell}.rs`, `rust/crates/fold-persisted/src/{history/shard_placement.rs,history/fork_child.rs,catalog/pages/root.rs}`, a Lean model under `RTDB.Shard` restating the retired `HomeUnitAnchor` TLA+ model with a `verification/cases/lean-HomeUnitAnchor.json` manifest (the TLA+ model and its `tla-HomeUnitAnchor.json` cases were deleted at `6594eb2496`), Bijection `UnitErase.lean`.
- obligation: Prove `anchor_owner_home_prefix` for `UnitAnchor` from `owner_at_home` and the refusal of `Place(Home, non-home)` for every retained cut.
  Refine residence and erasure routing through carry, restore, fork and D′, then discharge the separate Home case in Bijection's `UnitErase.lean`.
- maps-to: Home unit prefix design §§1–7, HP-1 through HP-5, SHARD-v2 §5.1 R97 K2–K6 and K13, `spec/{shard,erasure}.allium`, `home-unit-prefix`, `r97-shard-anchor`, PO-1.
- mutation-controls: NumericHome, CarryByNumber, ZeroIsHome, InstallAnywhere, HomeReplyEmpty, DbScopedPrefix.
- shell classifications: MOVED — anchor-table-compaction and fold-subfolds bind numeric reset and Home inheritance together at birth, and require an unwritten mixed page to be named on the next head image. Erased-units binds raw prefix parsing and shard-fork-child binds the byte-preserving birth path. LOST — none.

## Binding Part B create-only copy

- status: todo
- files: `rust/crates/tx/src/transact/{adapter_resolve,state}.rs`, `spec/erasure.allium`.
- obligation: A binding owner's Xact copy only folds a create over ordered vacancy, including on X6 resend and when the anchor is at Home.
- maps-to: NOTE-rev3 B.1 and UB5, `binding-copy-vacancy`.
- mutation-controls: skip the copy recheck, overwrite a live row, or ignore a committed mask.

## R87 C.1 passive owner archive serving

- status: todo
- files: `rust/crates/{cell/src/head_access.rs,shard/src/multi/reads/certificate.rs,database/src/feeds/adapter_changes.rs,history/src/certificate.rs,adapter-cell/src/heads/route/sealed_changes.rs}`, and a Lean model restating the retired `OwnerArchiveSources` TLA+ model (deleted at `6594eb2496`).
- obligation: Relative to the admitted cell window, archived delivery uses only available sealed owner history, authenticates the same roster under one retained Mark, and never discloses a row or signed erase marker outside the window. An owner boundary opens exactly the next scope-affecting leaf.
- maps-to: R87 C.1 P1–P5, OP1–OP6 and C.11 D1, `owner-archive-passive`, `owner-page-routing`, `owner-page-ct`.
- mutation-controls: read the writer's unsealed head, admit a writer epoch, take the idle cut for an owed copy, admit a foreign cell, or omit the leaf check on a boundary.
- shell classifications: MOVED — none. LOST — none.
- regression: `rust/crates/host/tests/sealed_changes.rs` parks both writers, then uses a passive node to request the retired giver's last page, the merge boundary, and a stale-hint refusal. The sealed Home head is unchanged by the requests.

## S3E P5 aligned owner archive opening

- status: todo
- files: `rust/crates/cell/src/head_access/owner_archive.rs`, `rust/crates/writer/src/pipeline/cut_evidence/home_archive.rs`, and the Lean `OwnerArchiveSources` restatement from R87 C.1.
- obligation: Extend the passive archive binding to the aligned Home stream and show that the same retained Exact frame, checkpointed idle-time witness and scope are admitted within the collected and restored bounds of the retained history.
- maps-to: SHARD-v2 §9, S3-R9 R2, `owner-archive-passive`, `owner-single-log`, `n1-idle-floor`.
- mutation-controls: select the placed archive at one log, use a physical collection floor, accept an unchecked Beacon, or omit the Home keeper verifier.

## Binding Part B park deadline

- status: todo
- files: `rust/crates/writer/src/multi/writer{.rs,/ports.rs}`, `rust/crates/tx/src/transact/candidate.rs`.
- obligation: Submit and Publish rejudge the same proposal, stop parking at the earlier of the caller's deadline and X8 plus one failover, and expose only ordinary incomplete on timeout.
  A clock adjustment can only shorten an established monotonic deadline.
- maps-to: NOTE-rev3 B.2, B.3, UB7″, UB11, RM2 and `spec/erasure.allium`.
- mutation-controls: ignore the typed window or grant expiry, extend a running park after the wall clock changes, or let a frozen bound attach proceed.

## D5 scalar custody dependency

- status: todo
- files: `rust/crates/fold-persisted/src/history/custody_edep.rs`, `rust/crates/fold-core/src/erasure/mask.rs`, `rust/crates/adapter-api/src/evidence/edep.rs`, `spec/history.allium`, `spec/read.allium`.
- obligation: Max over optional unsigned versions is associative, commutative, idempotent and monotone.
  Verify first enrollment including zero, strictly increasing retained values, authenticated admission on reopen, and selection and trim at their respective boundaries.
  Reject retired evidence before decoding and require the observation and cut opening to agree before consuming the reply.
- maps-to: `edep-upper-bound`, `owner-edep`, `edep-wire-cutover`, `read-reply-edep`, `edep-mask-hit`, PO-1.
- mutation-controls: map zero to absence, retain a dominated value, drop the trim predecessor, or admit a mismatched opening.

## R105 scan continuity and reused page evidence

- status: todo
- files: rust/crates/history/src/certificate.rs, rust/crates/adapter-api/src/evidence/certificate.rs, spec/shard.allium
- obligation: Show that the verified scan windows tile the request without gaps and that reused evidence has the same verification verdict as an independent proof at the page's cut.
  A different database, stale cursor, unverified digest or intervening trail leaf must refuse reuse.
- maps-to: NOTE §8.2 R105, R79 §3.3, scan-page-window-proof and certificate-reuse-across-leaf.
- mutation-controls: skip the page start comparison, allow different trail leaves, or return the decoded certificate without verifying its new scope.

## R74 fixed fan-out and Program publication

- status: written 353ce34370
- note: implementation mounts written; owner verification owed.
- files: `spec/{read,transaction,writer,history,control-plane,shard}.allium`, `verification/rtdb/shells/{keyed-changes,placed-reaction-lane,fired-row-dues}.json`, `verification/rtdb/SHELL-LAWS.md`
- obligation: A selected Publish opens and compares its layout witness against the authenticated ordered predecessor, then commits the Program and any layout edit at one version.
  The layout tiles the entire hash domain, and every count change preserves the exclusive frontier pointwise.
  Immutable declared keys preserve receipt routing through every predecessor slice.
  A guarded settlement checks the current generation, revision and pending UUID in the reservation that makes its effects visible.
  Each superseded wake conserves unconsumed per-window debt under the winning head CAS, including when a timer, reporter or append reply is lost.
  Restore reopens the selected progress at the marker generation, and a fork begins at its own boundary and inherits the selected count.
- maps-to: `RTDB.Read.Changes`, R74 `keyed-changes`, `placed-reaction-lane`, `fired-row-dues`, and the Bijection repin's `ConcurrentServing` and exact delivery laws.
- mutation-controls: trust an unauthenticated or stale layout, move one frontier during a count change, accept placement with inherited count above one, compare an incomplete valid-time image, consume on CheckFiring, settle a superseded UUID, seek only the globally newest receipt, lose the fired-index continuation, forget to pre-arm a successor, or reuse the parent's generation at child birth.

## R106 bulk purge selector separation

- status: todo
- files: `rust/crates/erase-ledger/src/erase_ledger.rs`, `rust/crates/erasure/src/passes/erasure{.rs,/audit.rs}`, `rust/crates/database/src/adapter.rs`
- obligation: Ordinary purge progress, archival and retirement cannot derive empty-selector evidence from a bulk entry, and the pass still handles later per-unit erases.
- maps-to: R106 BK2, SHARD-v2 §5.1 K11, `bulk-retire-after-resolution`.
- mutation-controls: treat the bulk entry as an ordinary empty unit selector or issue a receipt without page evidence.

## Home masking mark and closure admission

- status: todo
- note: verification owed after K11 E3 removed the per-publisher mark.
- Files: `rust/crates/erase-ledger/src/{erase_ledger,masking_mark}.rs`.
- Obligation: Acknowledgement follows exact key publication and readback of the monotone Home mark. A fresh closure query visits only the committed prefix and checks exact ordinary unit digests or authenticated candidate bulk pages. A retired or malformed format cannot supply a mark or a negative answer.
- Source laws: `placed-erase-receipt`, `ledger-partition-follows-place` and `lazy-mask-per-unit`.
- Mutation controls: Skip key publication, replace the observed mark with the supplied mark, or ignore a matching bulk page.

## R112 owner relay target capability

- status: todo
- files: `rust/crates/adapter-server/src/data/service.rs`, `rust/crates/adapter-cell/src/heads/route/owner_feed.rs`
- obligation: Extend RX1 with agreement between advertisement and feature admission at a Data target, and prove that both routed feed verbs perform the owner checks before delivery.
- maps-to: SHARD-v2 §3, R112 RX1, `owner-feed-routed`.
- mutation-controls: advertise on an unassembled target, ignore the missing archive reader, or bypass the target's feature check.

## R103 delivered window and invalidation evidence

- status: todo
- files: `rust/crates/database/src/{serving.rs,read_capture.rs,feeds/adapter_changes.rs}`, `rust/crates/adapter-protocol/src/pages.rs`
- obligation: The delivered page includes the maximum of the qualifying owner registers at that cut, including an admitted carrier of retired history from the covered tenure. An invalidation joins the registers and admitted masks from its judging pin.
- maps-to: SHARD-v2 §3 and §4 X10, R103 CO-EDEP and CO-CARRY, `owner-edep` and `placed-feed-edep`.
- mutation-controls: include a future tenure, keep only the first owner, drop the carried tenure, or omit a selected owner's admitted mask.

## SHARD-v2 §9 single-log owner cut

- status: todo
- files: `rust/crates/history/src/certificate.rs`, `rust/crates/shard/src/multi/reads/certificate.rs`, `rust/crates/adapter-api/src/evidence/certificate.rs`.
- obligation: Specialize the owner-page and pass cut judgments to one Home stream, with its Exact frame furnishing completeness at the cut and authenticating the implicit whole-keyspace tile. The resulting time witness is the signed time of that frame or an earlier timed frame of that Home. This specialization requires an unplaced frame and the Home owner.
- maps-to: SHARD-v2 §3 and §9, R79 CR5, R87 C.1 OP1–OP6, `owner-single-log`.
- mutation-controls: Refuse never-placed, advance beyond the captured Home head, accept a foreign tile, use an unsigned time or omit the pass's Exact opening.

## R105 strict Data scan produces a verified window

- status: todo
- files: rust/crates/database/src/feeds/adapter_read/strict_scan.rs, rust/crates/database/src/serving.rs, rust/crates/fold-persisted/src/persisted/read_set.rs, rust/crates/adapter-api/src/evidence/certificate.rs, spec/read.allium and spec/shard.allium
- obligation: Show that the IID frontier fence completes every cell in its page, including empty cells, and that crossing an owner boundary preserves the committed row order.
  Prove the pool-signed query bindings cover the exact window returned with those rows, including Home alone before placement, and that a sealed continuation remembers the digest of the signed certificate under the same retained cut.
- maps-to: NOTE §8.2 R105, SHARD-v2 §9, strict-scan-producer.
- mutation-controls: Omit the window, use the requested window without completing it, split an IID cell, or remember the unsigned digest.

## CU1 lineage attachment and embedded member adoption

- status: todo
- Bind the LW verdict to the exact selected carrier, descendant route, projected ledger marks and parent closure at the ordered predecessor.
- Show create-only attachment, K3 registration and atomic cleanup by Adopt across both single-owner and placed shares.
- Show the fixed-ceiling family scan finds the surviving parent's subject record after descendant restore, loss or disposal, and that erasing the unit masks both the journal and its attachment.
- Bind the embedded linked member cut and its exact post-birth point proof to the shared Adopt and LW judgments.

## CU1 descendant probe refusals

- status: todo
- files: rust/crates/writer/src/multi/erasure/adoption.rs, rust/crates/writer/src/multi/writer.rs, rust/crates/writer/src/multi/writer/ports.rs, rust/crates/adapter-server/src/data/service/family_subjects/descendant.rs, spec/erasure.allium.
- obligation: Show that the remote probe makes one attempt and that Submit and Publish re-enter the decision only after a complete batch of Live or NotLive proofs.
  An incomplete, unavailable or freezing batch leaves adoption evidence untouched and returns a typed refusal.
- maps-to: CU1 AD2 and unit-binding-retirement.
- mutation-controls: Synthesize NotLive after a transport error, retry the member call or ordered decision, bypass the missing receiver or count check, or skip the Freezing refusal.

## N = 1 idle owner time floor

- status: todo
- files: `rust/crates/writer/src/multi/writer.rs`, `rust/crates/writer/src/speculation.rs`, `rust/crates/tx/src/replay.rs`, `rust/crates/history/src/certificate.rs`, `rust/crates/shard/src/multi/reads/certificate.rs`, `rust/crates/fold-persisted/src/history/fork_child.rs`.
- obligation: If an owner witness W came from a checkpoint-covered Beacon in the captured committed prefix, each subsequent grant is strictly above W, including when a successor's keeper interval lies below W.
  The fork child opens the registered predecessor root in `fold-persisted/src/catalog/roots.rs:202` and copies HeadWitness through `fold-persisted/src/history/fork_child.rs:89`, independently of its data cap.
  D′ composes its birth through the same fold at `shard/src/multi/fork.rs:222` and publishes that image in `writer/src/multi/fork.rs:863`.
  Declared loss selects the checkpoint or birth basis in `cell/src/lifecycle/seats.rs:1336`; a checkpointed loss forks from that checkpoint in `writer/src/multi/fork.rs:807`, and an unflushed fork successor inherits its registered birth in `fold-persisted/src/placed_roots.rs:929`.
  The restore marker folds against the existing head through `fold-persisted/src/history.rs:642`, preserving HeadWitness while rewinding the data cap.
- maps-to: SHARD-v2 §§3, 6, 9 (idle-n1b owner ruling), `spec/writer.allium`, `spec/history.allium`, `spec/shard.allium`, `n1-idle-floor`.
- mutation-controls: report an uncommitted keeper sample, omit HeadWitness from the grant, drop the source witness at birth, or write a Beacon from a timer with no read.

## §2.10-H H-c per-unit descendant mask check

- status: todo
- files: `rust/crates/writer/src/multi/writer/append.rs`, `rust/crates/unit-store/src/crypt/lineage/hold_fence.rs`
- obligation: Apply the root's refreshed closures to each pending decision whose mark is older.
  A different unit's closure leaves the pending write admissible.
- maps-to: §2.10-H HG2, SHARD-v2 §5.1 K9, `hold-gate-per-unit`.
- mutation-controls: Refuse every changed mark, check the newest decision's mark for the whole group, include already-resolved family masks as row writes, or admit a write of the newly closed unit.

## R104 G1 provisional fork pin

- status: todo
- files: `rust/crates/fold-persisted/src/durable_roots/retained.rs`, `rust/crates/fold-persisted/src/durable_roots/retained/selection.rs`, `rust/crates/lineage/src/lineage.rs`, `rust/crates/writer/src/pipeline/fork.rs`, `spec/writer.allium`.
- obligation: If selection races deregistration, K11 either walks the pinned root before it can be installed or the cold fork refuses it. An unvalidated provisional edge cannot serve as coverage for itself or a concurrent fork.
- Verified in `segment_collection`, `Selection::registered` takes the exact position, catalog and seal of one covered entry. `Selection::meet` uses Logkeeper's location-sensitive checkpoint equality. The admitted references after any finite sequence of rechecks are exactly those admitted by every observation. A seal excludes a later certification with a different image even if the catalog and position agree.
- Open work includes the actual sequence of register and lineage reads, provisional edge cancellation and admission, enumeration and correspondence of the returned image to its durable bytes.
- maps-to: scale limits rev 3 §7.1 RC-K11 G1 and `retained-root-after-purge`.
- mutation-controls: check before pin, accept a provisional edge as source evidence, install without the checked pin.

## R127 exact append window and X.19 marker time

- status: todo
- files: `rust/crates/{writer/src/multi/sequencer.rs,writer/src/multi.rs,shard/src/multi/home/grants.rs,shard/src/multi/home/control.rs,shard/src/multi/writer/cross_attempt.rs,tx/src/transact/decide.rs}`, `spec/{writer,shard}.allium`.
- obligation: Aligned and placed grants share the same strict assignment and half-open fit, and each placed grant covers its ask, both witnessed bounds and the census timestamp even when a joined erase batch is deferred.
  Prove the expiry verdict is equivalent to the assigned instant reaching before, while retaining SHARD-v2 §6 Keeper admission on the physical Xact append.
  A checked cutover marker takes a version and a time at least the preceding line time under one Home lock, and recovery resumes at least at the marker time.
- maps-to: SHARD-v2 §6 V11, R55, R127 item 5, R87 X.19 and `exact-before-fence`.
- mutation-controls: refuse on a higher witnessed lower bound without flooring the grant, omit an ask or census floor, check the census timestamp as an independent deadline, append a cutover below the predecessor, or omit its recovered floor.

## §2.10-H H-h `HoldGateXact`: HG3′ settle

- status: todo
- files: `verification/rtdb/RTDB/Erase/HoldGateXact.lean` (new), `rust/crates/unit-store/src/crypt/lineage/hold_fence.rs`, `rust/crates/unit-store/src/crypt/lineage/hold_fence/gate.rs`, `rust/crates/writer/src/multi/erasure/hold.rs`
- obligation: A stream of member D is settled for instance I iff, under the H.8 order (Opening before the slot read; the eraser's instance before its lease read, the lease read before its fresh keeper cut) and the G5 order (the slot before every ancestor mark), (a) there is no lease, (b) the lease is Ended with through >= last, (c) fence_seen >= I.added_at with through >= sent_through, or (d) a newer tenure, a Cold or End head, or a fenced private segment fixes its appends.
  Once every stream of D is settled, no version of held(I) lands above the settled cut (HG3′), under slot churn (instances added and removed; gating_gen monotonic, removal permanent), unknown tails recovered by SL′ (U1, U3, U8) and the G6 takeover; nothing settles by age.
- maps-to: §2.10-H.19.3 HG3′; H.8; H.15.1; H.19 G1, G5, G6, G11, U1, U2, U3, U8; `hold-lease-settle`, `hold-lease-before-fence`, `hold-lease-unknown-tail`, `hold-stream-takeover`, `hold-private-rewind`.
- mutation-controls: case (c) requires the current generation (liveness: starves under churn), fence_seen compared with another instance's added_at, phase move bumps gating_gen, marks read before the slot, update sent_through after the guard drop, recovery re-sends outside the gate, settle a stale Open lease by age, settle at the base's head cut.

## Signed position and key-home cutover

- status: todo
- Prove that a fresh grant round's maximum signed time bounds its own `not_durable_before(p)` and that the grant's predecessor and admitted floors can only increase the assigned instant.
- Prove that a later append acknowledgement cannot participate in any before-fence decision.
- Prove that each conservative stamp minimum is joined by maximum at the fold, including an idle Beacon, and becomes a committed floor inherited by successors.
- Bind the segment identifier to the frame commitment and check it again against the actual segment when opening the frame.
- Preserve the key-home settlement law when a delayed create follows a lineage retirement or a regional write returns ambiguously.

## Base reservation record and register

- status: todo
- files: `rust/crates/{format/src/log_record/wire/reservation.rs,fold-persisted/src/history/reservation.rs,shard/src/lifecycle.rs}`, `spec/{history,shard,writer}.allium`.
- obligation: Preserve durable turn, stock and replay laws after the journal leaves placement.
  Show that the same record and reservation checkpoint bytes reconstruct the original grant and that a restore dominates every pre-restore issued sequence.
  Establish that a reservation record or admission of either of its base families cannot select the placed path.
- maps-to: SHARD-v2 §9, R40, R60 §3, seam decisions 4, 16 Q2, 17 Q1–Q3, `reservation-order`, `shard-lifecycle-guard`, `ReservationBookR40`.
- mutation-controls: treat the shared operation family or reservation snapshot as placed, omit the placed issued floor, accept a legacy placed field as a base snapshot, or skip folding an acknowledged reservation.

## K11 family-head witness model

- status: written ca84e594cd
- note: execution is owed to the owner phase.
- `verification/rtdb/RTDB/Erase/FamilyHead.lean` (`RTDB.Erase.FamilyHead`) replaces the retired `FamilyHead` TLA+ model as the E2 and E4 activation gate.
  One witness advance admits the exact next revision after every regional preparation, one attempt wins each revision, and a decided revision stays final under later commits.
- The shared version carries attachments from two units, and a pin on either attachment blocks destruction after the other unit closes.
- Reads are quorum-confirmed, so an isolated former leader serves no basis after the majority commits a closure.
  A voter that lost its disk rejoins only under a fresh identity holding the committed log.
- A catalog root and its inventory become visible in one head.
  Prepared material is reclaimed only after its epoch is decided and when no winner committed it.
- The retired-through floor bounds binding admission strictly and never regresses, and a closed source refuses registration and is destroyed only without remaining reach.
- Use the baseline, negative controls and reachability witnesses in `verification/cases/lean-FamilyHead.json`.

## Restore chain ends and placed genesis after composed-successor retirement

- status: todo
- files: `rust/crates/adapter-server/src/protocol/seal_evidence.rs` (`read_restore_chain_page`), `rust/crates/adapter-server/src/protocol/seal_evidence/chain_page.rs` (`ChainPage`, `VerifiedChainEnd`), `rust/crates/cell-records/src/seal_history.rs` (`SealHistory::{restore_chain, predecessor}`, `ChainEnd`), `rust/crates/cell/src/head_access/floors.rs` (`ChainRestore::of`), `rust/crates/history/src/frame_header.rs` (`FrameHeader::{decode, decode_genesis, decode_continuing, is_genesis}`); model `verification/rtdb/RTDB/Serve/RestoreChain.lean` (unchanged by this lane).
- obligation: (1) End map. The production page ends `NextMarker`, `Birth` and `Floor` map one to one onto `PageEnd.continuing`, `PageEnd.birth` and `PageEnd.floor`, and `VerifiedChainEnd` onto `ChainEnd`; no production end lacks a model image. (2) Producer. `SealHistory::predecessor(v)` returns the indexed `Restored` opening whose marker version is `v` or `Unsealable`; `ChainRestore::of` accepts a predecessor only strictly below the marker that names it, so the floor walk's `previous_marker` sequence strictly decreases. (3) Frame variants. `FrameHeader::decode` admits the variant bytes `GENESIS`, `CONTINUING`, `CONTINUING | PLACED` and `CONTINUING | IDLE_BEACON` and no other; `decode_genesis` returns only `FrameHeader::Genesis`, so a genesis is never an extension frame and `is_genesis` is exactly the `Genesis` arm.
- refinement map: the server page of (2) is the input of the client walk `verify`; (1) is the identity on end constructors; (3) is the precondition under which `VerifiedOpening::verify` on a genesis yields a typed `Birth` for every `FrameFacts::birth` caller.
- maps-to: `spec/history.allium` restore chain predecessor rule; engine audit A9; R79 §3.1 variant byte; PROOF-TASKS "RESTORE-CHAIN".
- negative controls: reintroducing a fourth `PageEnd` arm whose `finish` accepts `expected = marker v` without a `Restored` at `v` breaks the walk's "ends at birth or at an authenticated floor"; `predecessor` falling back to a birth opening for an unindexed `v` breaks (2); `ChainRestore::of` accepting `previous == entry.marker_position()` breaks strict decrease; a decoder arm admitting `GENESIS | PLACED` breaks (3) (shell mutant in `shell_tests/history.py`).
- Verify: `lake env lean RTDB/Serve/RestoreChain.lean` from `verification/rtdb`, plus the `restore-chain`, `restore-scales` and `mark-fold` shells and their `shell_tests` controls.

## S3E P2 first-open schema admission

- status: todo
- files: `writer/src/pipeline/{replay,seat}.rs`, `shard/src/multi/xacts/cutover.rs`, `tx/src/replay.rs`.
- obligation: Replay checks the base inventory before interpreting a tail admission. A placed opening checks the selected committed prefix before replaying placed history, including when ordinary replay first established placement above the opening checkpoint.
- maps-to: S3-R9 R18, R87 X.24, `spec/catalog.allium` and `spec/shard.allium`.
- mutation-controls: Scan before authenticated placement, skip tail schema admission, scan a shorter prefix at handoff, or bypass the writable opening check.

## FencedLog and TerminalLog from Logkeeper `Ideal.Sys`

- status: written, unchecked for the rooted writer ports and page alternative.
- `Log.Logkeeper.Prefix.terminal` projects both ports from the same `HistoryRun` as `Timeline.ack_before_successor`.
  The latter uses `Writer.Safety.one_effective_tenure` at the writer fact end and excludes the successor epoch at the original interior slot.
  `Timeline.effective_survives_to_replay_page` uses `replacement_outcome` to retain the bytes or exhibit truncation and exclude terminal End.
  `Prefix.hot_cover` recovers Cert, Rep and the digest from the installing Step.
  `Prefix.observation_controls` excludes contradictory guards and judgments on an unrouted call.
  `Timeline.routed_packet` projects the exact inclusive interval from VerifiedAppendEvidence even after a later installation.
  The historical map records the predecessor cut via the opener base and bounds fresh reads by positions whose replies predate invocation.
  Physical opening version numbering, roll classification, guard observations, call routing, native persistence and lease timing remain correspondence obligations.
  The detailed target below includes those outstanding obligations.
- files: `verification/rtdb/RTDB/Writer/Port.lean` (`FencedLog`, `TerminalLog`; structure unchanged), `verification/rtdb/RTDB/Log/Logkeeper.lean` (`port`, `linearizableHead`, `VerifiedPage`), `verification/rtdb/RTDB/Log/LogkeeperControls.lean` (update legacy 3-field `Genesis` literal at line 16 to 7-field `Genesis` with `nodup : members.Nodup`), `verification/rtdb/RTDB/System/Multi/Logkeeper.lean` (`logkeeper_chain_injective`, `logkeeper_replay_page_matches_history`), `verification/rtdb/RTDB/Writer/Safety.lean`, `verification/rtdb/RTDB/Writer/Controls.lean` (`retryingLog`). (Placement replacement is tracked separately in `P8-10-authority-and-succession`; planned `RTDB.System.Constitution` is tracked in `System constitution C1–C7 over RTDB.Env`.)
- obligation: Build one `FencedLog` and one `TerminalLog` value from any reachable Logkeeper `Ideal.Sys` via `Logkeeper.Ideal.Export.export_ideal_faithful` (upgrading `export_ideal`), so `Writer/Safety` (`one_effective_tenure`, `acks_survive_takeover`, `fresh_read_confirms`, `custody_transparent`) and every theorem taking `FencedLog` or `TerminalLog` (`Writer/Handoff`, `Multi/Activation.lossless_superseded_silent`, `Erase/Controls.disposal_receipt_after_terminal_rejected`) hold of Logkeeper rather than of an assumed port.
  - Parameters, never axioms: `ChainInjective H` (LK-1). `RTDB.System.Multi.logkeeper_chain_injective` derives it from `aCrypto.hashInjective` for `logkeeperChainHash`, whose `hashed` holds exactly the chain inputs of one run, so a digest of fixed width can meet it. Bytes from outside a run carry their own premise (`Hashed`, `Folded`, `Compared` or `BatchHashed`) that the run hashed them. The other parameters are `Reachable H d0 s`, `Logkeeper.Ideal.Export.WriterFaithfulTenure s` (landed in Logkeeper `9c99db93`, replacing unconstrained `TenurePartition`), and the observed call expectations and opening guards (partial functions). LK-3 to LK-9 are guards of `Ideal.Sys` steps, so they need no hypothesis here; their Rust correspondence is Logkeeper's `RTDB-EXPORT` item 2. Quorum intersection is the lemma `quorum_intersect` (backed by `Genesis.nodup` in Logkeeper `9c99db93`). Signature unforgeability (external X-1) enters only that Rust correspondence. LK-10 and LK-11 are recovery premises: no conclusion of this task is about a lost or dropped segment. The roll partition over Hot installs (`rolled`, task `P4-11-tenure-binding`) is a parameter of the map; the genesis `writer_binding` names the node a restarted or duplicate process shares, so it authenticates the writer key and identifies no tenure.
  - Map an RTDB tenure (`Claim.owner`, `Claim.epoch`) to a maximal run of Hot installs whose heads record the same writer epoch (`WriterFaithfulTenure.ownerOf`, `epochOf`, `opener`); number it by the head version of its first install (`Sys.hotAt`). Every other head CAS starts a new tenure, by the same node or not (subject to the `P6-06-cancelled-restore` private-head exclusion for cancelled restores; see `P8-10-authority-and-succession`). `Claim.cover` is that first segment's `base - 1`: the predecessor's sealed `E`, or the `through` of the woken `Cold` image.
  - `effective owner epoch i`: `Committed s S i` for some segment `S` of the chain with `base ≤ i`. `acknowledged`: `effective` and `Acked s S i` (bound to `(S, i, g.members, fact.A)` with `g.members.Nodup` via `Logkeeper.AckBinding.SegmentAck`, closing `C15-04`/`F15-P8-5`). `appended attempt i`: `Committed` on the attempt's segment at `i ≥ attempt.first`. `fenced attempt`: a quorum of the segment's members is fenced before any member admitted `attempt.first`. `headLin invoked head`: a fresh read with `s.inv r = some invoked` and `s.ans r = some (head, _)`.
  - Discharge all eleven `TerminalLog` / `FencedLog` laws: `cover_bounds_earlier` from **Cert** + `quorum_intersect` only (`Inv.order`, `Inv.committed_le_E`, `quorum_fence_bounds_commits`, `t1c_committed_le_end`, `t1a_acked_le_end`; must not use `NextOk` or `hrep`); `after_cover` from `gen_base_pos` + `Step.genesis` / `Inv.inst_inj` / `Inv.order` / `Inv.sealed_shape`; `epochs_unique` from `Sys.ver` incrementing on every head CAS (LK-5) and `TenurePartition.segment_in_tenure`; `definite_fence` from `t1c_no_count_after_fence` + `quorum_intersect`; `head_covers_acks` from `t2i_fresh_read_covers_acks` (reuse `linearizableHead`; LK-9).
  - Discharge successor continuity from **NextOk** with `ChainInjective` on top of Cert: `t1a_acked_in_history` (segments with `s.lost S = none`) and `t1b_acked_positions_unique`. Prove `effective_survives_to_replay_page`: any effective position (`Committed s S position`) on an unlost installed segment `S` (`final.lost S = none`) appears as `(s.log S position, position) ∈ response.records.zipIdx (response.after + 1)` for every later `RTDB.Log.Logkeeper.VerifiedPage` covering `position`. For a lost segment use `loss_rpo` and state the loss cut, never the acknowledgement, as the bound.
  - For `TerminalLog`, define `quietHead claim z` as: the head the claim's first segment was installed over is `.cold z _`, or the predecessor's `sealed` record has `E = z`. Discharge `seal_exact` from `Step.sealTo.hnext` and `Step.wake.hb` (`g0.base = z + 1`) together with the recorded `E` (Cert). Discharge `end_terminal` from `EndedBy state .terminal`, `done_has_no_successor_step`, `Inv.head_ok`, `Inv.committed_le_E`, and `terminal_irrevocable_run`. `ended` explicitly excludes a declared loss (`s.lost S = some L`), whose acknowledged records above the lost end are lost by design (`DeclaredLoss`).
  - Keep the Logkeeper fault budget (`Assumptions.aLoss`, `aDomain`) and `CryptoModel` as explicit hypotheses; add no axiom.
- maps-to: `spec/rtdb.allium` § Provider contract (export class: LK-1, LK-3 to LK-9), `SerialHistory`, `DurableAcknowledgement`; `spec/log.allium` `HeadSealIsTheOnlyAuthorityChange`, `SegmentLog.SingleWriterEpochAtOrderPoint`, `SegmentFenceRejectsStaleEpoch`, `HeldSeatAnswersOnlyForItsTenure`; Logkeeper `verification/PROOF-TASKS.md` `RTDB-EXPORT`, `ACK-BINDING`; source `rust/crates/cell/src/decide.rs` (`place`, `wake`, `wake_refused`, `handed_off`), `rust/crates/log/src/database_scope.rs` (`seal_over_annex_changes`, `seal_roll`, `seal_hot_at`, `seal_park`, `seal_terminal_at`).
- negative controls (each ablates one premise and must falsify the named conclusion):
  - `retryingLog` (`RTDB.Writer.Controls`, re-sending under the same epoch after a definite fence) is not the image of any reachable `Sys`.
  - Drop `hcert` (keep `hnext`): a `sealTo` whose `E` is below a committed position breaks `cover_bounds_earlier`.
  - Drop `hrep` (keep `hcert`, `hnext`): `E` held by one keeper that then takes `Step.wipe` breaks readability at `E` (`P5-01-sealed-prefix-readable`), while agreement theorems still hold.
  - Drop `hnext` (keep `hcert`): a `sealTo (.hot S')` with `g'.base = E + 2` or `g'.base = E` breaks `effective_survives_to_replay_page` (`t1a_acked_in_history`) or `t1b_acked_positions_unique`.
  - Half-quorum (`2` of `4`) or duplicate members (`[1, 1, 2]` without `g.members.Nodup`, `F15-P8-5`): breaks `quorum_intersect`, falsifying `definite_fence` and `cover_bounds_earlier`.
  - Drop LK-3 (allow `accept` at a fenced keeper): breaks `definite_fence`.
  - Drop LK-4 (allow `restart` to reset `acc` without `gone`): breaks `head_covers_acks`.
  - Drop LK-5 (two `sealTo` steps over one `ver`) or roll onto another database's segment: breaks `epochs_unique`.
  - Admit a declared loss (`s.lost S = some L`) into `TerminalLog.ended`: breaks `end_terminal`.
  - Number tenures by head version (splits one tenure on annex write) or by writer node (joins two tenures across restart): breaks `P4-11-tenure-binding`.
- note: the earlier control "a fence admitted before one quiet window of silence breaks `seal_exact`" is not a control of this task: `Ideal.Sys` has no time and `Step.fence` no quiet guard, and `seal_exact` follows from Cert and NextOk alone. The quiet window belongs to the head lease (task "Head lease outside `Ideal.Sys`").
- note: `NextOk` holds no certificate (`law::transition(head, next, recovered)` takes `Recovered::Fenced(E)` and `NextShape` separately).
- Verify: `lake build RTDB.Writer.Port RTDB.Log.Logkeeper RTDB.System.Multi.Logkeeper RTDB.Writer.Safety RTDB.Writer.Controls` from `verification/rtdb`.

## Head lease outside `Ideal.Sys`

- status: todo
- note: Phase 3 lane 01 (contract) with 02 (lease owner) and 10 (clock inputs); Phase 4 lane 01 restated the premises as the lease class with 03 (lease owner). Nothing was proved or run.
- files: new `verification/rtdb/RTDB/Writer/HeadLease.lean` (inventory row in the same commit); Logkeeper Verus contract on `law::fence_wait` (Logkeeper `verification/PROOF-TASKS.md` `RTDB-EXPORT` item 3).
- obligation: State and prove that a round-free read served under `log/src/seat.rs` `has_head_lease` observes every position any writer acknowledged before the read was served.
  - Premises, as parameters: LK-12 L-quiet with its holder clause (a fence lands before `quiet_ms` of writer silence on the fencing keeper's clock only if it carries `HolderFence`, the segment key's `SignKind::Fence` signature, `law::fence_wait`, Logkeeper `5ce56943`; the node identity alone is never the holder; external X-6 that the segment key stays in its process); LK-13 `ClockInterval.RateBounded` on the host's lease clock at the pool's policy-floor `max_rate_ppm` and on each acknowledging keeper's quiet-window clock at the `max_rate_ppm` it signed on the acknowledgement the lease runs from (`VerifiedAppend::acknowledged_clock_bounds`, Phase 17 lane 03), where the lease clock counts host suspension and reads both `sent` and `elapsed`, with external X-5 for the physical clocks; quorum intersection (`quorum_intersect`, the refinement map's Quorum line); LK-14 the seat's `sent` precedes the keeper's receipt of the append (source: `sent` is taken before `append_with_ceiling`).
  - Argument shape: any successor fence quorum intersects the quorum that acknowledged the append sent at `sent`; the shared keeper's silence starts no earlier than `sent`; the fence therefore lands no earlier than `sent + quiet_ms` on that keeper's clock, which is later in real time than the host's `sent + elapsed` while `head_lease_holds(elapsed, quiet, ρ_h, ρ_k)` (Logkeeper `law::head_lease_holds`: the shared keeper's silence is at most `elapsed / (1 − ρ_h − ρ_k)`, rounded up, plus timer precision; the rate arithmetic is Logkeeper Lean `Logkeeper.ProtocolBasis.headLeaseHoldsUs_excludes_silent_fence`, written and never elaborated, which this task cites rather than restates).
  - The holder's own fence is exempt (`fence_wait` with a verified `HolderFence`) and breaks the writer before it signs, ending the lease through `fence_seen`, `unknown_seen` and `needs_reseal`.
- maps-to: `spec/rtdb.allium` § Provider contract lease class LK-12 to LK-14 and external X-5, X-6, `SerialHistory` and `ExactCut` head-lease readings, clock table row `SerialHistory, ExactCut`; `spec/log.allium` `HeadLeaseExcludesASuccessorFence`.
- negative controls: a keeper that exempts a fence presented under the node identity without `HolderFence` breaks the theorem (LK-12's holder clause); a lease judged on the pool envelope while an acknowledging keeper signed a wider rate breaks it (scenario 7; `log/src/seat.rs` `a_wider_signed_keeper_rate_shortens_the_head_lease`, Logkeeper `control_envelope_lease_outlives_a_signed_quiet_window`); a lease clock that stops across a host suspension while keeper clocks run breaks it; a fence by a non-writer with `fence_wait` returning 0 before `quiet_ms` breaks the theorem; `margin = 0` with a slow host clock breaks it; `sent` taken after the append resolves breaks it; a fence quorum of exactly half the members breaks it.
- Verify: `lake build RTDB.Writer.HeadLease` from `verification/rtdb`.

## One seal law over the head register (M29)

- status: todo
- files: new `verification/rtdb/RTDB/Log/Seal.lean` (inventory row in the same commit); re-expressed instances in `verification/rtdb/RTDB/Writer/Handoff.lean` (`handoff_fences`, `moved_head_refuses`), `verification/rtdb/RTDB/Writer/SeatRoll.lean` (`head_cas_requires_current_version_and_prepared_key`), `verification/rtdb/RTDB/Multi/Activation.lean` (`one_active_incarnation`), `verification/rtdb/RTDB/Serve/Placement.lean`, `verification/rtdb/RTDB/Serve/Terminal.lean`, `verification/rtdb/RTDB/Serve/TerminalSuccessor.lean`, `verification/rtdb/RTDB/Recovery/Successor.lean`.
- obligation: State once, over the head register of one database, that every change of writer, segment, image, pool or ending is a single CAS at the exact predecessor version with: a certified predecessor end (quorum fence, or the same writer's in-place roll) for every transition out of `Hot` except a declared-loss `End`; the next genesis or `Cold` image binding that end and chain; `Cold → Hot` binding the image's end and chain; and `End` absorbing.
  Prove each listed theorem as an instance of that one law and delete its separate statement of the same premise.
  The unknown-outcome settlement is Logkeeper's, not a lemma here: cite Logkeeper `verification/PROOF-TASKS.md` `SEAL-UNKNOWN-SETTLED` (`law::settle_unknown_seal`: `Resend`, `Reprepare`, `Landed`, `Moved`, `Superseded`, `Stale` over the expected version, the version read, `sealed_at`, whether the envelope ends the head, and whether the head records the envelope's transition; `law::settle_send` over the sends of one envelope; Lean `Logkeeper.HeadSettlement`, written and never compiled) as a premise. Its hypothesis `identifies` ranges over transitions: `Landed` says that the transition is in the head, not that this sender wrote it, so two senders of one `End` both read it. Supply the sender here, and prove only RTDB's selections injective: a Terminal control selected in the annex (`seal_end`), the Resume epoch in this pool from the prepared Resume (`resume_seat_at`), the selected Move control in this pool, judged a refusal only at the exact successor version (`Seats::adopt`), and none for `Hot` (`Seats::seal_hot` answers `Landed`, `Moved` and `Superseded` alike, never with a capability).
  Consumer propositions (Phase 4 lane 02): (C1) `seal_end` answers a refusal only from `SealSends::decide` with no send in doubt and a refusal other than `HeadMoved`/`Ended`, or from `Reprepare`, `Moved` away from an End at `expected + 1`, or another selected Terminal control there. With terminal immutability each of the last three proves that no call of this act (no envelope selecting this Terminal control) landed over `expected` (13 F13-2, F13-11); the first proves it only of this call. (C2) `seal_end`, `Seats::adopt` and `resume_seat_at` answer `Stale`, `Superseded`, an exhausted `Resend` and an unreadable head or selection as `LOG_UNKNOWN` (or keep the send's `Unknown`), never as a refusal. (C3) `Seats::adopt` answers `HEAD_MOVED` only for a send that did not commit and a head whose exact successor is another seal. (C4) a `Hot` refusal after an unknown send yields no capability (the orphan holds no writer).
  Keep Cert and NextOk separate inputs (`law::transition`'s `Recovered` and `NextShape`), as `spec/log.allium` `HeadSealIsTheOnlyAuthorityChange` states; the settlement uses neither.
- maps-to: `spec/log.allium` `HeadSealIsTheOnlyAuthorityChange`, `UnknownSealSettledByTheHead`; source `rust/crates/cell/src/decide.rs` (`wake`, `wake_refused`, `handed_off`, `loss`, `park_refused`), `rust/crates/cell/src/lifecycle/pool_heads.rs` (`seal_end`), `rust/crates/cell/src/lifecycle/seats/wake.rs` (`seal_hot`), `rust/crates/cell/src/lifecycle/seats/movement.rs` (Move adoption), `rust/crates/log/src/database_scope.rs` (`resume_seat_at`); Logkeeper `law/src/head.rs` (`settle_unknown_seal`), `contract/src/verify.rs` (`Next::settle_unknown`, `Next::recorded_by`).
- negative controls: `seal_end` returning a definite refusal of a resend after an unknown send (13 N-M; `an_end_whose_delayed_original_beats_its_resend_landed`) must break (C1); `seal_end` returning a fresh `HeadMoved` unread, or `Moved` without reading the selection at `expected + 1` (`a_retried_act_finds_its_own_late_end`), must break (C1); `Settlement::Stale` answered as `HeadMoved` (13 N-N) must break (C1); `Seats::adopt` answering `HEAD_MOVED` for `Superseded` or for a selection mismatch above `expected + 1` must break (C3); `settle_unknown_seal` answering `Landed` for an ending recorded at the expected version plus two must break the settlement lemma (`an_unknown_seal_is_settled_by_its_exact_successor_version`, RTDB `decide/tests.rs` and Logkeeper `law::head::tests`); `seal_end` accepting a landed End without comparing the selected Terminal control with the sent envelope must break it (shell `seal-evidence`, to be re-pointed: see Phase 3 lane 04 handoff); answering `Resend` from an annex-moved head must break it; `Next::settle_unknown` taking the sender's `sealed_at` for an End head must break terminal immutability; dropping the fence certificate from a `Hot → Hot` seal must break `handoff_fences`.
- note: Phase 4 lane 02 moved the attempt-spanning settlement (`law::settle_send`, `SealSends`) and the `Stale`/`Superseded` arms into Logkeeper (`4fe282c4`) and re-pointed the `seal-evidence` shell's settlement regexes to `seal_end` and `seal_over_annex_changes`. Phase 3 lane 04 moved the settlement judgment to Logkeeper (`2942e928`, `2d598b3c`) and deleted `decide::after_unknown_seal`, `AfterUnknown`, the wake's version arithmetic and `rtdb_log::terminal::{Answer, refused, replayed, Recorded, recorded}` (no production caller; it settled by an identical memo at any version). Nothing was proved or run.
- Verify: `lake build RTDB.Log.Seal` and the re-expressed modules from `verification/rtdb`; the `seal-evidence` shell.

## Head-lease linearizable read refinement

- status: todo
- distinct from: `Scoped delivery under the segment head lease`, which proves the final scope check of scoped delivery; this task proves read freshness of `confirm_leased`.
- note: restated by RTDB × Logkeeper Phase 4 lane 11 (refinement chain). The earlier text cited `CLOCK_RATE_DRIFT_PPM` and the check `elapsed + ceil(2 q d) + 1 ms < q`, both deleted with Phase 3 lane 02 (`has_head_lease` now returns `bool` through `logkeeper_contract::head_lease_holds`), and an L-quiet that bound every fencing caller, where keepers now exempt the segment key's holder. This task is the one owner of the read refinement; `P3-02-head-lease-owner` obligation 4 (leased answer against the read-index fallback) is discharged here. Nothing was proved or run.
- files: `rust/crates/log/src/seat.rs` (`Seat::has_head_lease`, `Seat::with_lease_clock`, the `sent` read before `append_with_ceiling`), `rust/crates/log/src/segment_log.rs` (`SeatedLog::has_head_lease`), `rust/crates/writer/src/pipeline/fresh.rs` (`confirm_leased`, and the fallback `fresh_cut` then `confirm_cut`); Logkeeper `contract/src/tenure.rs` (`head_lease_holds`, `AcknowledgedClockBounds`), `contract/src/api.rs` (`VerifiedAppend::acknowledged_clock_bounds`), `law/src/segment.rs` (`head_lease_holds`); model `verification/rtdb/RTDB/Serve/Lease.lean` (`quietFloorCoversLease`, `defaultRateError`, `drain_no_rate_margin`).
- obligation:
  1. **Premise.** Take task "Head lease outside `Ideal.Sys`" as the one lease theorem: while `has_head_lease(q)` is true at judgment instant `j`, no fence of the seat's segment by any caller other than its holder has landed at a quorum. Do not restate its premises here.
  2. **Judgment linearization.** By task `P4-03-holder-fence-order` obligation 1, the last read of a true `has_head_lease` is `needs_reseal()` false, before any `WriterCore::relinquish` of the segment in its core mutex order. Take that read as the judgment instant `j`; the holder's own fence, which the premise of obligation 1 exempts, therefore also lands after `j`.
  3. **Read refinement.** For every read `r` confirmed by `confirm_leased` with invocation `i ≤ j` and every acknowledgement completed before `i`, the answered head covers the acknowledged position; two such reads in real-time order answer non-decreasing heads. The answer is the applied head at `j`, which some fallback execution (`fresh_cut` sent after `i`, then `confirm_cut`) could have returned: state `leasedAnswer r ∈ fallbackAnswers r`.
  4. **Response side.** The answered value is the state at `j` (`P4-03-holder-fence-order` obligation 2); state the two theorems below over `j`, not over the response instant.
  5. **Margin.** Cite Logkeeper `headLeaseHoldsUs_excludes_silent_fence` (the integer check `law::head_lease_holds` runs, with the holder's rate and the acknowledging keepers' signed rate, whole-microsecond `elapsed` rounded up) instead of restating `quietFloorCoversLease` with one symmetric rate.
  The other lease callers (`pipeline/seat.rs` `observe_head`, `pipeline/writer.rs` `check_snapshot_scope`, `pipeline/suspension.rs` `require_scope_admitting`, through `SeatedLog::head_epoch`) need no freshness proof: a stale epoch's appends are fenced by keepers.
- theorem signature (Lean, `RTDB.Serve.Lease`): `theorem leased_read_covers_acks (lease : HeadLeaseHolds q j) (judged : judgedBefore j relinquish) (invoked : i ≤ j) (acked : ackedBefore a i) : a.position ≤ answer r` and `theorem leased_read_is_a_fallback_answer : answer r ∈ fallbackAnswers r`, with `HeadLeaseHolds` the conclusion of task "Head lease outside `Ideal.Sys`".
- premise owners: the lease theorem 01 with 03; the judgment order and response side `P4-03-holder-fence-order` (03); the margin Logkeeper; clock rate and suspension physics external (01 class 4).
- maps-to: `spec/log.allium` `HeadLeaseExcludesASuccessorFence`; `spec/read.allium` lease paragraph; `spec/rtdb.allium` § Provider contract lease class and the clock table row `SerialHistory, ExactCut`.
- negative controls: `head_lease_holds` with a zero margin must fail at the conservative deadline (`a_head_lease_requires_an_acknowledged_record_on_the_current_segment`, 98 ms holds, 99 ms lapses); a lease that runs from acknowledgement receipt instead of send must fail (`a_delayed_ack_cannot_restart_the_head_lease_at_receipt`); a lease kept after `fence_seen` must fail; `P4-03-holder-fence-order` control (a) (dropping the final `needs_reseal` read) must fail obligation 2; a seat without a lease clock answering a lease must fail (`a_seat_without_a_lease_clock_holds_no_head_lease`).
- Verify: `lake build RTDB.Serve.Lease` from `verification/rtdb`, and the `seat-roll` and `certified-read-index` shells after `P3-02-head-lease-owner`'s re-points.

## Declared loss statement under attested silence

- status: todo
- files: `verification/rtdb/RTDB/Serve/Lease.lean` (`declared_successor_closes_acks`), `verification/rtdb/RTDB/System/Assumptions/DeclaredLoss.lean` (`no_quorum_after_declared_loss`, `a_partition_can_lose_then_recover_a_majority`), Logkeeper `loss_rpo`, `loss_freezes_appends`, `loss_no_commit_after`; a new composition module under `verification/rtdb/RTDB/Recovery/` with its inventory row in the same commit.
- obligation: Compose one statement: after a declared loss with successor cut `k`, the successor is a new database whose history is the lost history's prefix through `k`; no position of the lost segment above `k` commits after the declaration; and every lease-confirmed read of the lost database precedes the successor's publication.
  Make LossAttestationSound an explicit hypothesis (confirmed termination of at least two named members implies they admit nothing from the attestation on); it is an environment premise no RTDB proof discharges.
  It does not imply the second clause. Take that clause from `P5-01-loss-freezes-effective`, not from `no_quorum_after_declared_loss`.
  State that `declared_successor_closes_acks` protects lease-confirmed reads only: no acknowledgement path consults the head lease (callers of `has_head_lease` are read confirmation and scope shortcuts), so acknowledged writes above `k` are lost by design and `DurableAcknowledgement` holds until a declared loss ends the database.
- maps-to: `spec/log.allium` `DeclaredLossRestsOnItsCertificate`, `RecordDeclaredLoss`, `DeclaredLossCoversSuffix`; source `rust/crates/cell/src/decide.rs` (`LossEvidence::is_complete`, `QuietWindow`, `loss`, `sealed_by_quorum`, `certified_loss`), `rust/crates/cell/src/lifecycle/seats/loss.rs` (`declare_lost`); regression `cell/src/decide/tests.rs` `a_declared_loss_is_admitted_only_under_its_own_certificate` (unexecuted this phase).
- negative controls: skipping the quiet wait must break the read clause; accepting evidence that names one keeper must break the attestation premise's use; accepting a partition as loss must reproduce `a_partition_can_lose_then_recover_a_majority`, showing the attestation is necessary.
- Verify: `lake build` of the new composition module from `verification/rtdb`.

## One lapse law for leased claims

- The [cross-repository Verus area](verification/rtdb/dependencies/receipt_lifetime/proof.rs) composes RTDB's production deadline, restored time witness, retry compaction predicate and dropped-database hold with Logkeeper's actual lease, settlement and witnessed time.
  It proves the least safe integral deadline, exact refusal past the signed range, the clock-rate margin, and the same expiry at a folded floor after reopening. Even if an observer sees only the lapse bit, unequal armings separate at a finite deadline. All overflows are indistinguishable by those observations.
- A claim lapses at a floor exactly when the floor is present and reaches the deadline. Silence never lapses it.
  `deadline::expired_deadline` retains the original armed time on expiry. An unrepresentable deadline never lapses.
  `kernel_step::retention_hold_step` also permits early release on a tombstone or a destroyed lineage.
- The projections of `Duration`, durable time and storage evidence remain inputs. Caller refinement remains open for `HistoryPinState::holds`, `retained_terminal_cut`, adapter and staged publication readers. Connect the claim instances to `RTDB.Reclaim.Kernel.an_upper_bound_never_lapses_a_hold` and the pin model.
- maps-to: `spec/reclamation.allium` claim ends, `spec/history.allium` pin expiry, `spec/rtdb.allium` `ClaimEnd.witnessed_lease_lapse` (lane 01 vocabulary).
- mutation-controls: lapse with no witness (`w = none` lapses, must fail); lapse on the upper bound of a keeper sample; lapse strictly after the deadline only (`d < lo`), which keeps a receipt past its retention and diverges from the kernel step.

## Redacted receipt status discloses no outcome

- Partial production refinement with an explicit caller boundary.
- The [receipt visibility proof](verification/verus/receipt_visibility/proof.rs) checks the shared production selection loop for arbitrary histories, both cuts and the exact stopping criterion under arbitrary older suffixes.
  The selected stored operation projects to the exact body or to a redacted occupancy retaining the original position and time. Ordinary reads return no document on a redaction.
  The checked event key preserves precedence for positioned events and unpositioned commits. Omitting the latter ordinal can swap a put with a redaction at equal time.
  The [delivery proof](verification/verus/receipt_visibility/delivery.rs) composes selection with the production column and body maps, event origin check, restore mask and publication judge. Every publication replay supplies the exact receipt bytes of the fetched winning event. An intent requires adapter evidence, so the origin position and time coincide with that event. Physical redaction keeps the event coordinates. Undo and expiry of a body use its recording coordinates. These must coincide for attached adapter answers and frameless firing refusals. Recognizing the typed firing error and projecting the native response remain caller obligations.
  The [stored body proof](verification/verus/receipt_visibility/storage.rs) checks the [production framing](rust/crates/tx/src/transact/receipts/body.rs). It recovers exactly the nested payload, required fingerprint, namespace and publication intent. A proper prefix parses only by dropping a complete optional suffix. The enclosing row must authenticate its complete contents.
  The [origin](rust/crates/tx/src/transact/recorded.rs) and [answer](rust/crates/tx/src/transact/answer.rs) decoders recover every top-level receipt field and each outcome and adapter choice. Equal canonical receipts have identical origins, choices and nested payload bytes. A JSON-only refusal is invalid even with a later typed branch. The [answer writer](rust/crates/tx/src/transact/answer_writer.rs) calculates the exact field lengths and appends the answer at its canonical origin. `two_owners` opens both outputs and recovers identical decisions, recording coordinates, replay bits, erasure times and ordered cancellation payloads. Only the retained row carries the adapter choice. Generated leaf codecs, nested payload interpretation, native refusal projections and column extraction remain caller obligations.
  The [ordered outcome](rust/crates/tx/src/transaction_api/settlement.rs) carries native, borrowed and packed payloads on one branch structure. `try_map` preserves branches through conversion or returns the active codec's error. `paired` binds applied evidence to Then and refused evidence to the exact error. Successful publication replay now derives this pairing from the recovered answer. Native head and cause interpretation remain open.
  The [refusal label](rust/crates/tx/src/transact/refusal_label.rs) chooses one canonical tag for each definite refusal under exact code and tag equality. The storage proof recovers a named declaration and its details. Defaults rely on the kind in the details. The anomaly codec, native projections and generated enum representation still need correspondence proofs.
  The [failed guard proof](rust/crates/tx/src/transact/failed_guards.rs) characterizes Otherwise by one nonempty, strictly increasing list. The packed writer borrows the original ordinals and emits their exact canonical bytes. The packed reader rejects aliases, disorder, repetition, overflow and incomplete fields. Proving which guards actually failed still requires the transaction resolver.
  The [binary address](rust/crates/fold-core/src/temporal/time_map/address.rs) must encode the exact anchor at the supplied digest. Both the independently stored columns and the selected body must supply the entire requested key and namespace. Digest calculation and projection from the column container are inputs.
  The selected body must supply a local issuer or a position covered by every intervening fork to the issuer. The [common prefix](rust/crates/fold-core/src/ancestry.rs) is the same decision used for inherited erases. A missing issuer differs even from a path cut at zero.
  The [keeper composition](verification/rtdb/dependencies/receipt_lifetime/proof.rs) checks that same read after checkpoint reopening. A bounded key past its horizon answers identically over every possible stored row image. On an empty slot, any lower floor than the reclaimed horizon changes the comparison to `Proceed`.
  The [read round](verification/verus/receipt_visibility/round.rs) checks the production map operations and the read-only result gate. Under the ordered collection laws, a miss asks for the precise slot. Every outstanding key suppresses both provisional errors and successes. A successful prefetch of that slot discharges this comparison's only dependency.
  `need_for_information` distinguishes a redacted occupancy from an empty slot at every ordinary valid instant while the restored key is live. `read_request` needs no slot at a settled deadline. Read-only repair extends the owned set at its own cut. Map ordering, read-key wrapping, cut selection and physical completeness remain caller obligations.
  The [read account](rust/crates/fold-persisted/src/persisted/read_set/account.rs) stores the strongest effective valid-time bound and the saturated byte total. For these two observations every differing summary is distinguishable. Empty and full-history rounds at the same cost need no distinction. Each receipt slot charges its inline map entry plus owned key bytes before event storage. The calculation excludes allocator overhead and tree slack.
  A live bounded answer ignores adapter retention. The first lapsed perpetual answer stays occupied. Undo and physical redaction agree on both sides of the deadline.
  The [restore span proof](verification/verus/restore_spans/proof.rs) computes the newest covering record for every split between an evicted prefix and a kept suffix. A child adds the inherited spans to its receipt masks. An adjacent marker affects no receipt yet can change acceptance of the next restore.
  The [checkpoint validator](rust/crates/fold-persisted/src/history/restore/chain.rs) accepts exactly a canonical window of records passing the full-history check at every insertion. It holds the latest predecessor and a vector of nonempty disjoint intervals. The `install` proof compares that scan with a live insertion across any legal eviction boundary.
  [Exact restore admission](verification/verus/restore_spans/admission.rs) shows the computed interval vector is canonical for every nonterminal prefix. Any two prefixes that agree on all future attempts produce the same vector, predecessor name and time. The bound counts live intervals and excludes vector capacity, physical allocation and durable feed records.
  The [reopened retry](verification/rtdb/dependencies/receipt_lifetime/proof.rs) now computes undo at the selected body's validated position. A legal additional restore changes an answer exactly at a live, previously visible comparable body strictly inside its interval. The result includes a transition between whole and compact records. An illegal additional restore refuses the checkpoint.
  The coordinate projection, physical ordering, body codec, authenticated provenance of ancestry and restore records, folded-time authenticity and remaining answer sites are separate.
- files: `rust/crates/tx/src/transact/receipts.rs` (`StoredReceipt::{decide, compare}`, `anchored_tx_status`, `retry_publication`), `rust/crates/tx/src/transact/decide.rs`, `decide/{resolve,router}.rs`; `rust/crates/typed/src/judge/judge_step.rs` (`decide_receipt`, unchanged).
- obligation: every retained-receipt answer is `decide_receipt` over the stored row (M6), and a `TxStatus` by key of a row without comparable body answers `RetryUnverifiable { position }`, never the recorded outcome. This retires `RTDB.Core.Resolve.erased_receipt_status_retains_outcome` as a production statement: restate it so `lookup` after `erase_redacts_receipt` yields position and unverifiability only, and instantiate `Cell/Receipts.a_repeated_request_answers_the_first_outcome` for the tx publication, resolution and router retries through `decide_receipt`.
- maps-to: `spec/transaction.allium` one receipt rule and redacted TxStatus; 12-matrix M6 and M23 (answer half).
- mutation-controls: a status that replays a redacted body (today's Lean `erased_receipt_status_retains_outcome`); a publication retry that treats a missing intent as absent (re-executes); a router retry that compares before checking the body.

## Session commit standing stays in doubt

- status: partial source, unexecuted.
  `Writer/Outcome.lean` consumes Logkeeper worker interruption and covers dropped and non-deciding attempts.
  `System/Multi/Restart.lean` connects the installed inquiry, stamp and exclusion of a second grant to the selected checkpoint.
  Correspondence with Rust poll scheduling, the complete diagnostic mapping and pgwire carriage remain open.
- files: `rust/crates/session/src/txn.rs` (`SubmittingMachine::{begin_send, on_in_doubt, on_not_decided, on_wait_cancelled, settle, finish_cancelled, finish_budget_lapsed}`), `rust/crates/session/src/connection/write_retry.rs` (`submit`, `is_in_doubt`, `decide`, `complete_write`), `rust/crates/pgwire/src/error.rs` (`state`).
- obligation: the session instance of `DefiniteOutcome` and `RTDB.Writer.Outcome.uncertain_retry_reports_unknown` (12-matrix M17, lane 02). Model the call as a machine over replies `{decided, keyTaken, notDecided, unknown, refused}` with `standing ∈ {clean, inDoubt}`: `unknown` (a lost or interrupted send, a cancel while a send is outstanding, or a retryable reply whose effect is `MAY_HAVE_APPLIED`) sets `inDoubt`; no other reply clears it; `decided` and `keyTaken` end with the recorded answer; every other end reports `NOT_APPLIED` only from `clean`. Law: for the paired histories of 03-final §5 (an earlier send delivered after a later non-deciding reply), the reported effect is `MAY_HAVE_APPLIED` in both. Second law: `settle` preserves the reason and sets `prior_use_unknown` exactly when in doubt, and pgwire's state of such an anomaly is `40003`.
- maps-to: `spec/transaction.allium` session commit standing sentences; `spec/rtdb.allium` `OutcomeReport` (lane 01 vocabulary); `verification/rtdb/TRACE.md` `DefiniteOutcome`.
- mutation-controls: `on_not_decided` resetting `Clean` (the pre-M17 code, must fail the paired-history law); an unrecorded claim conflict resetting `Clean`; `is_in_doubt` without the effect clause (an `Unavailable(PeerIo)` reply then reads as not applied); `complete_write` returning `decide`'s error unsettled; pgwire deriving the state from `kind` alone (must fail the `40003` law).
- Verify: `lake build` of the new session-outcome module from `verification/rtdb`, and `cargo test --locked -p rtdb-session txn::` and `-p rtdb-session write_retry::` and `-p rtdb-pgwire error::` for the regression sources.

## In-place restore carry classes and a surviving cap (M22, L5)

- status: todo
- files: `rust/crates/fold-persisted/src/history/restore.rs` (`IndexHead::restore_in_place`, `DbHead::{restored, restored_undoing}`, `Lineage::restore`), `rust/crates/fold-persisted/src/history.rs` (`IndexHead::restore`, the index fold of a `Restored` section), `rust/crates/tx/src/transact/state.rs` (`RebindableAppend::catalog_matches`); mounts `verification/rtdb/shells/{fold-subfolds,inherited-restore,owner-edep,restore-chain,restore-fork-cut-t-regression}.json` (re-pointed by lane 07 to `restore_in_place`) and `RTDB.Core.FoldMetaLaws`.
- obligation: (1) total rewind classification (02 L2, 13 N15): every register of `Head<HostRegisters>` is named once in `restore_in_place` (index registers) or `restored_undoing` (host registers) with its class and the one operation that class applies, and both the replayed restore (`HeadState::restored_undoing`) and the index fold (`IndexHead::restore`) restore through it: rewound to the cap (definitions, global generations, owner counters, custody dependencies, text epochs, row addresses, and every row through the lineage cap, `rtdb$receipts` and its occupancy included), cleared (total clearance, the pending staging publication, fence confirmations), ended (the claims of P3-07-restore-ends-undone-claims) or kept (all other registers, `lineage.fork_pins` included); `FoldMetaLaws.State` gains the registers it lacks (row addresses, text epochs, owner counters, global generations, custody dependencies, total clearance, staging and fence confirmations). (2) L5: `Lineage::restore` admits a record only when no kept or evicted link has `position < cap < at`; with writer selection through `History::open_basis`, no accepted restore reinstates undone state. (3) `catalog_matches` separates any two heads whose newest restore markers differ, including past `MAX_RESTORES`. (4) Feed coverage (13 N1): `Lineage::{check_feed_resume, feed_restore, feed_bound}`, `FeedHistory::restore_cap`, `admit_empty_range_history` and the owner counter coverage judge every `restore_links()` entry, kept or evicted, so the change-feed restore law of `Recovery/Cursor` holds for any number of restores.
- maps-to: `spec/history.allium` `RecordInPlaceRestore`; `spec/rtdb.allium` `Succession.RestoreCarryPolicy`, `ForkAndRecoveryClaimsSurviveRestore` (the C5 and C6 negative controls stay in "System constitution C1–C7 over RTDB.Env").
- mutation-controls: drop the `undone_restore` check (a cap inside an earlier `(cap, marker)` is accepted, must fail); judge `check_feed_resume`, `feed_restore` or `feed_bound` over the kept restores only (a cursor inside an interval evicted after 64 later restores reads `Through`, must fail); compare `restores().len()` in `catalog_matches` (the 65th restore matches, must fail); keep fence confirmations across a restore (must fail); drop a fork pin at restore (must fail).
- Verify: `lake env lean RTDB/Core/FoldMetaLaws.lean` from `verification/rtdb`, and the shell rules named above.

## Read-time family admission completeness and continuation erasure basis

- status: todo
- files: `rust/crates/database/src/{read,read_progress,delivery,held_read}.rs` (`DatabaseHandle::{admit_replica_read, check_current_family, require_current_family, check_erased_since}`, `InflightBasis::require_family_unchanged`, `FamilyReadRelease`, `HeldRead::{erasure_fingerprint, require_erasure}`), `rust/crates/database/src/serving.rs` (`SpeculativeReadRelease::require_current`, `adapter_feed_family_advanced`), `rust/crates/native-api/src/grpc/query.rs` (`continued_erasure`), `rust/crates/unit-store/src/crypt/tokens.rs` (`seal_page_in`, `resume_page_in`), `rust/crates/fold-persisted/src/head.rs` (`HeadState::erasure_fingerprint`).
- obligation: (1) Every answer path admits the committed family closure and hands on its answer only after one of the five judgments `spec/erasure.allium` § Read-time family admission names; the inventory is source-listed, so state it as a shell law over the closed set of answer producers and fail on a producer outside it. (2) A native query continuation answers page n+1 only when `erasure_fingerprint` at resume equals the one sealed at page n; then the rows its offset skips are exactly the rows page 1..n delivered (C3 refusal form). (3) `erasure_fingerprint` changes whenever the masked outcome set of any statement at the basis can change: an own erase folded at any position, a closed unit, a family resolution, a bulk closure, a custody edge or a ledger read-through advance. (4) `PLAINTEXT_DELIVERY_WINDOW < EraseInflight::MIN`, with the acknowledgement-latency premise of `spec/erasure.allium` stated in `RTDB.Env` rather than proved.
- maps-to: `spec/read.allium` `RedeemContinuation`, `RefuseContinuationAcrossErase`, guarantee `QueryContinuation`; `spec/erasure.allium` `FamilyReadAdmitsCommittedErase` and § Read-time family admission; constitution C3 (refusal form) and C7 logical erasure.
- mutation-controls: `continued_erasure` that skips the check on resume; `require_erasure` that compares only `read_fingerprint` of the masks and drops own folded erases; a sealed page token without the erasure bytes that still opens; `FamilyReadRelease` replaced by no release check; `adapter_changes` returning before `require_current_family`; a delivery window of 61 s — each must fail.

## Logical erasure cover by the three physical indexes (M7)

- status: todo
- files: `rust/crates/fold-core/src/erasure/mask.rs` (`LineageErasures::hides`, `ErasedIids::hides`, `family_advanced_since`, `read_fingerprint`), `rust/crates/typed/src/erase.rs` (`Erased::is_erased`) with its persisted implementors and `rust/crates/typed-memory/src/memory/predecessor.rs`, `rust/crates/index/src/section.rs` (`EraseMask::hides`), `rust/crates/catalog/src/trie_catalog.rs` (`ForkCap::hides`, `TrieRead::hides`).
- shape: a cover is Mathlib's `Set.EqOn (I.hides m) (LogicalErasure m) (I.serves m)`, two-sided (hide every erased version, mask no survivor); no separate cover law is needed, and the inventory theorem over every answer path follows from (a)–(d) by `Set.EqOn.mono`.
  Only `LineageErasures::hides`, `Erased::is_erased` and `EraseMask::hides` owe a cover.
  `ForkCap::hides` owes no cover: it hides a put above the cap that no erase names, and owes only the one-sided law `hides(e) ⇒ e.op ≠ Erase`.
  `TrieRead::hides` hides a cell outside its file's mask, erases included; that limits `serves`, the domain, and decides no erasure.
- obligation: (a) define `LogicalErasure(m, v)` once in Lean over row versions (iid mark, exact version, closed unit); today it has no Lean definition.
  (b) Model `LineageErasures::hides`, `Erased::is_erased` and `EraseMask::hides` in Lean and prove each `Set.EqOn` it on the versions it serves at every admitted family closure `m`; only the iid-mark arm is modelled today (`RTDB.Core.Temporal.EventAdmission.hidesVersion`), characterised against itself rather than against `LogicalErasure`.
  (c) Close the inventory of answer paths: a closed type of answer producers, each mapped to the index it consults, with a shell rule that fails on a producer outside it (shared with "Read-time family admission completeness").
  (d) Prove routing: the versions each answer path answers at `m` lie in the versions its index serves at `m`.
  Index every statement by `m`, not by line, so fork children, restored incarnations and loss successors are covered through their lineage chain.
- maps-to: `spec/erasure.allium` § Logical erasure cover and `FamilyReadAdmitsCommittedErase`; `spec/rtdb.allium` LogicalErasure guarantee; 12-matrix M7 (one logical predicate, three covers, one one-sided fork cap law). Extends `Erase/Forks.inherited_erase_exact` and `Erase/Keys.key_never_recreated`.
- mutation-controls: `ErasedIids::hides` comparing the mark with `<` for `<=`; `EraseMask::hides` built from the head's own erases only (missing the family closure); `Erased::is_erased` over the predecessor's digests only; a fork cap that also hides `Erase` events; a projection that ignores the shared prefix on a divergent tie — each must fail.

## C4 witness support per question kind

- status: todo
- files: `rust/crates/index-witness/src/footprint.rs` (`Matcher::commit`), `rust/crates/index-witness/src/witness.rs` (`DerivedMatcher::commit`, `MembershipRange::changed`, `TotalWitness::commit`, `SummaryClock::{commit, advance}`, `DerivedFootprint::{admits_member, covers_place}`); hosts `rust/crates/tx/src/transact/adapter_resolve/witness.rs` (`witness_part_at`, `first_recheck`, `judge_witness_parts`), `rust/crates/typed/src/reservation.rs` (`Footprint::changed`), `rust/crates/typed-memory/src/memory.rs` (witness scan).
- obligation: (a) Signed support, one law per kind: for a complete signed commit whose entries are admitted under the reader scope σ before any fold, a `Stable` matcher verdict leaves the recorded answer unchanged for point and successor candidates, membership deltas (net per member and valid width), exact sums with the contributor digest (the σ-projected δ, so hidden and visible contributions never cancel) and text statistics inside the stability box. (b) Channels: every commit that changes the read's definition, generation, restore incarnation, erase mask, row-history selection or family membership fires a host channel before the matcher folds it, and the reported first change is that commit's version. (c) One member rule: the three hosts judge a new family member only through `DerivedFootprint::admits_member`.
- maps-to: `spec/read.allium` derived witness paragraph (family member and channel lines), `spec/rtdb.allium` `Decision`/`TouchKind` (lane 01 vocabulary: matcher kinds `point, successor, sum, box`; channel kinds `schema, mask, scope, clock`), Lean home `RTDB.Core.Resolve` beside `guard_exact` and `erased_range_touches`.
- mutation-controls: apply `admitted` after the sum (hidden `+5` and visible `−5` in one commit cancel: missed wake, must fail (a)); judge a sum per partition before every partition folds (must fail (a)); ignore the contributor digest on an equal-sum replacement (must fail (a)); drop the channel check in one host and fold the commit (first change reported at a later version or never, must fail (b)); replace `admits_member` with `!covers_place` without the families guard in one host (hosts disagree on a non-family read, must fail (c)).
- Verify: none yet; the Lean statement and its checker command are named when the proof is written.

## M2 exact linear measure and one narrowing

- status: todo (source landed: `rtdb_value::exact_sum::LinearSum` is the one state; no proof written)
- files: `rust/crates/value/src/exact_sum.rs` (`ExactSum`, `LinearSum::{add_integer, add_float, merge, integers, total, average, is_multiset}`, `Total`); typed users `rust/crates/typed/src/query.rs` (`MeasureFold::{push, finish}`, `AggregateFold::{push_repeated, push_section, finish_fragment}`, `integer_sum`), `rust/crates/typed/src/query/aggregate.rs` (`combine`), `rust/crates/typed/src/maintained.rs` (`Accumulator::{change, answer}`); SQL users `rust/crates/query-operators/src/reduction.rs` (`ScalarAccumulator::{add_numeric, average_double, variance_double, finish}`, `linear_value`), `rust/crates/query-operators/src/vectorized_agg.rs` (`accumulate_integer_sum`, `VectorizedAccumulator::{finish, into_scalar_groups}`).
- obligation: (a) Fold law: for every finite signed multiset `B` and every partition `B = B₁ ⊎ … ⊎ Bₙ` in any order, folding `B` with `add_*` equals merging the folds of the parts (`merge`, the section fragment merger's `IntegerSum` addition, vectorized demotion through `integers`), as states, under the premise that the absolute multiplicities folded into one state total below 2^63. (b) One narrowing: `total` is `Empty` exactly when the net contributor count is zero, `Integer(Σ)` when no net floating contributor remains (Σ exact), and otherwise the exact real sum rounded once to binary64 with ties to even (positive zero for an exact zero, NaN for a net NaN or net opposite infinities). Each surface applies its declared narrowing `N` once, at finish: typed reads `null` when outside Int64, maintained `Refusal::Overflow` for an out-of-range integer or a nonfinite total, SQL `OVERFLOW_ERROR` outside the INTEGER or BIGINT result range. (c) Within one surface, fresh rows, section batches, merged fragments and vectorized or scalar SQL states return the same answer or the same refusal on every multiset. (d) A maintained state refuses `InvalidMultiplicity` exactly when the net integer or floating contributor count becomes negative, never for a signed intermediate sum.
- maps-to: `spec/read.allium` (group sum sentences under covered aggregates; maintained sum sentences), `spec/sql.allium` § Aggregates; research 05-final L5.3 numeric instance and 06-final H1/H3; Lean home `RTDB.Query.Eval` fold primitive (task above) with Phase 1J `RelationalMaintenance.int64_sum_exact` and `fragment_refusal_differs` as instances.
- mutation-controls: narrow per addition (checked `i64` add) — `[i64::MAX, 1, −1]` refuses in one fragment and answers in two, must fail (a)/(c); round per floating addition — `[1e16, 1, −1e16]` answers 0 or 1 by order, must fail (a); drop the contributor count — a retracted `{5}` answers 0 instead of null, must fail (b); refuse a negative intermediate integer sum in `maintained` — `{−1} ⊎ {i64::MAX}` refuses, must fail (d); vectorized demotion that forgets the count — AVG after demotion divides by zero or by the wrong count, must fail (a).
- Verify: none yet; the Lean statement and its checker command are named when the proof is written.

## M20 one key identity for grouping, distinct and set operations

- status: todo (source complete since 2026-12-22; `RTDB.Query.KeyHash.hash_of_together` states the coherence of the hash with the equality, Verus `member_hash` states its two steps, `unordered_of_tied` and `Time.hash_of_same` cover sets and times, and only the choice of the leaf in `KeyHash::value` is by reading)
- files: `rust/crates/query-operators/src/scalar_key.rs` (`ScalarKey::{equal, hash_with, ordered_compare}`), `rust/crates/query-operators/src/keys/batch.rs` (`DirectKey::equal`, `Key::equal_at`, `TypedKeyColumns::equal_rows`), `rust/crates/query-operators/src/keys/equality.rs` (`KeyHash::{scalar, value}`), `rust/crates/value/src/order.rs` (`OrderKey::{equality, same_group}`).
- obligation: one canonical key `κ` per type such that every grouping, distinct, set-operation and partition comparison factors through `κ`, every hash used for them satisfies `κ(a) = κ(b) ⇒ h(a) = h(b)`, and the column sort order's ties are exactly the `κ` classes. For binary64 `κ` has one NaN class and one zero, as `spec/sql.allium` states; the typed read's `float_order::f64_key` keeps the zeros apart and is another order. SQL `=` in join and filter predicates is `OrderKey::sql_eq`: three-valued, one NaN class equal to itself (owner ruling, 2026-12-22) and `−0 = +0`, with `KeyHash::join`. `κ` also keeps a zoned timestamp apart from a date or a local one (owner ruling, 2026-12-22).
- found (before 2026-12-22): `ScalarKey::equal` uses IEEE equality (NaN never equal, `−0 = +0`), `hash_with` hashes raw bits (`−0` and `+0` and NaN payloads hash apart) and `ordered_compare` uses `f64_key`, so `GROUP BY` over `{NaN, NaN}` opens two groups and `{−0.0, 0.0}` groups by bucket placement. The fix cannot key off `NullEquality::Equal`: `batch_join.rs` `key_null_equality` also selects `Equal` for probe-preserving outer joins, which evaluate the SQL `=` predicate. The source owner must thread an explicit `Identity | Predicate` mode through `DirectKey::equal`, `ScalarKey::equal` and `equal_at` (and the list and float-vector arms), then update the tests that assert NaN irreflexivity (`keys/batch.rs` `typed_selected_key_hashes_match_value_hashes_in_projection_order`, `group_keys_keep_first_seen_ordinals_across_numeric_widths_and_nulls`) and add a `spec/sql.allium` identity sentence in the same commit.
- found (2026-12-22, by reading; nothing run): items 1 to 3 are settled in source. A NULL inside a list or struct is with NULL in a group and unknown under `=` (`Operators.together`), and keys, groups and orders keep NULL's one place. A text and a keyword of the same bytes are one group although the column sort order separates them. No operator finds groups by adjacency in that order: aggregates, DISTINCT, set operations and their spills key by hash and equality, a window sorts by the identifier of its partition, and `WindowInputOrder` reuses an input order only for one plain type per partition column and never for a float. A direct comparison no longer equates an object id with a number or with an id of another catalog, as the value comparison never did. For item 4 the NaN merge is in the key layer and stored hashes are unchanged.
  1. The sources hold two orders. `rtdb_value::order::TotalF64` ties `-0.0` with `+0.0`; `float_order::f64_key` separates them. "Ties of the column sort order" therefore names no single `κ` yet.
  2. `BatchKeyIndex` serves both meanings. Grouping, DISTINCT, set operations and windows need identity; `BatchMembership` (`mark.rs`, through `mark_column`) probes the same index for SQL `IN`, where NaN must not match. It hashes raw bits, so `-0.0 IN (0.0)` also misses.
  3. Identity is also decided in `aggregate.rs` (`Self::Rows`, by `sql_eq_in_timezone`) and in the nested arms (`PlainListKey::equal_children`, `FloatVector`, `compare_key_values`), where a NULL element keeps a list from equalling itself.
  4. `rtdb_columnar::hash_value` also feeds persisted blooms and HLL sketches. Merging NaN payloads there changes stored bytes, so the merge belongs in the key layer or must advance the encoder number (X-12).
- maps-to: research 05-final L5.1 and counterexamples (a) and (b); Lean home `RTDB.Query.Eval` setoid `≈`.
- mutation-controls: an irreflexive `≈` breaks `δ(B ⊎ B) = δ(B)` (`SELECT DISTINCT x FROM (A UNION ALL A)` with `A = {NaN}`), must fail; a hash of raw bits under a `κ` that merges `−0` and `+0`, must fail coherence.
- Verify: none yet.

## Decision clearance noninterference

- status: todo
- files: `rust/crates/value/src/labels.rs` (`DecisionSupport`, `DecisionVisibility::clear`, `ReadVisibility::clear_table`), `rust/crates/typed/src/judge.rs` (`AtCommit::clear`, `AtCommit::authorizes_write`, `WrittenKeys`, `guard_conflict`), `rust/crates/tx/src/transact/decide.rs` (`WrittenRows`, `Guard::evaluate`, `count_at_most`, `claim_unchanged`), `rust/crates/query/src/scan.rs` (`bind_partition`), `rust/crates/query/src/scan/open.rs`, `rust/crates/query/src/text_score_admission.rs`.
- obligation: For a writer scope σ, a request with decision support G and authorized written keys W, and two predecessor states equal under σ's projection that differ only outside (σ-readable support ∪ (G ∩ W)), the decision reply (outcome, refusal kind and selected arm) is equal. Clearance is a function of the request, σ and the catalog only, and precedes every row read. Inside cleared support no unreadable version is filtered: an invisible version never turns a refusal or conflict into a commit.
- maps-to: `spec/trust.allium` `DecisionClearance` and protected-row prose; `spec/rtdb.allium` C7 label-scope instance (`CapabilityIsolation`); extend `verification/rtdb/RTDB/Read/Visibility.lean` (`label_noninterference`) from query reads to decision replies.
- premises left open: the `_place` label equals the row's place bytes (`typed/src/model.rs` `Row::visibility_label`); typed put write-label authority is enforced at materialization for the label the put's literal fixes; native `Rows::entity_iid` is deterministic in `(table, id)`.
- mutation-controls: `DecisionSupport::Open => true` (X12: a range guard over a hidden row outside the write set must then distinguish H1 from H2); drop `view.clear(predicate, written)` from `guard_conflict`; accept a written key whose put label the caller may not write; drop the clearance in `bind_partition`; clear a native claim's `Table` region as `Written`. Source mutation controls are in `verification/rtdb/shell_tests/system.py` (`decisions-refuse`).
- Verify: `lake env lean RTDB/Read/Visibility.lean` from `verification/rtdb` after the model is extended.

## P3-10 Holder intervals end on a clock that counts host suspend

- status: todo
- note: Phase 3 lane 10 (time and expiration). Source landed in `e890f70313` (head lease) and `8d8286f8a8` (delivery window); Logkeeper `ca25634c` (keeper witness step bound). Nothing was proved, run or checked.
- files: `rust/crates/effects/src/monotonic.rs` (`Monotonic::through_suspend`), `rust/crates/effects/src/system.rs` (`CLOCK_BOOTTIME` on Linux, `CLOCK_MONOTONIC` on Apple), `rust/crates/effects/src/deterministic.rs` (`VirtualTime`), `rust/crates/log/src/seat.rs` (`Seat::with_lease_clock`, `Stand::acknowledged_send`, `has_head_lease`), `rust/crates/writer/src/pipeline/seat.rs` (the only production writer seat), `rust/crates/delivery/src/delivery.rs` (`DeliveryDeadline::through_suspend`, `is_live`, `earlier`, `covers`), `rust/crates/keys` (`keyhome::BootClock` for `L_KEY`).
- obligation (Rust, three propositions):
  1. **Lease clock.** For every seat, `has_head_lease(q)` is `Some` only if a lease clock is wired and `lease_now() - sent + margin < q`, where `sent` and `lease_now()` are readings of the same `through_suspend` clock (`Duration`; the scheduling `Instant` cannot be substituted by type). Under `ClockInterval.RateBounded` and `ClockInterval.CountsSuspension` for that clock, real time since `sent` is then `< q (1 + ρ) - margin`. Discharges the "lease clock counts host suspension" premise of task "Head lease outside `Ideal.Sys`" (LK-13).
  2. **Absent evidence.** A seat without a lease clock, or whose lease clock returns `None`, holds no lease; a delivery cutoff whose suspend-counting arm exists and cannot be read is not live.
  3. **Delivery window.** A `DeliveryDeadline` built on a port with `through_suspend` is live only while real time since its sample is `< remaining (1 + ρ)`, whether or not a wall clock is present; `earlier` and `covers` are pointwise min and pointwise `≥` over the three arms. With `GRANT_WINDOW (1 + ρ) < EraseInflight::MIN` on keeper time this closes the suspend gap of `spec/rtdb.allium` clock-table row LogicalErasure for wall-less views (`QueryHost::detached`, `resolve/src/resolver.rs`).
- shell re-pointing (Codex-owned `verification/rtdb/shells/seat-roll.json`; the landed source no longer matches two checks):
  - check "only a quorum-acknowledged nonempty append publishes its send time": replace `let\ sent\ =\ \(self\.runtime_now\)\(\);` with `let\ sent\ =\ self\.lease_now\.as_ref\(\)\.and_then\(\|now\|\ now\(\)\);` and `if\ appended\.is_ok\(\)\ \&\&\ nonempty\ \{` with `if\ appended\.is_ok\(\)\ \&\&\ nonempty\ \&\&\ let\ Some\(sent\)\ =\ sent\ \{`. The line `*last = (*last).max(Some(sent));` is unchanged, so the `writer.py` mutation `*last = (*last).max(Some((self.runtime_now)()));` still applies; it no longer type-checks (an `Instant` into a `Duration` register), which kills it at compile time.
  - check "the segment lease checks monotonic elapsed time and both fence signals": rename to "the segment lease checks elapsed time through suspend and both fence signals" and replace `let\s+elapsed\s+=\s+\(self\.runtime_now\)\(\)\.checked_duration_since\(sent\)\?;` with `let\s+lease_now\s+=\s+self\.lease_now\.as_ref\(\)\?;[\s\S]*?let\s+elapsed\s+=\s+lease_now\(\)\?\.checked_sub\(sent\)\?;`.
  - new require on `rust/crates/effects/src/system.rs`: `let clock = libc::CLOCK_BOOTTIME;` inside `fn through_suspend`; new require on `rust/crates/writer/src/pipeline/seat.rs`: `.with_lease_clock(move || lease_clock.through_suspend())` on the `Seat::new` that installs a won writer.
- maps-to: `spec/rtdb.allium` clock table rows SerialHistory/ExactCut, LogicalErasure, PhysicalErasure; § Provider contract LK-13; `spec/log.allium` `HeadLeaseExcludesASuccessorFence`; Logkeeper `verification/PROOF-TASKS.md` `T-SUSPEND`.
- negative controls (to write, not run): `logkeeper_contract::effects::Host::through_suspend` reading `CLOCK_MONOTONIC` on Linux (a suspend longer than `q` keeps the lease: regression `log::seat::tests::a_suspend_longer_than_the_quiet_window_ends_the_head_lease` with a stopped lease clock); `Monotonic::through_suspend` blanket impls for `&M`/`Arc<M>` not forwarding (every production `Arc<dyn Monotonic>` answers `None`, the lease disappears: liveness, not safety); `is_live` treating an unreadable suspend arm as live; `earlier` dropping the suspend arm when only one side has it.
- regression sources (authored, not run): `log::seat::tests::{a_suspend_longer_than_the_quiet_window_ends_the_head_lease, a_seat_without_a_lease_clock_holds_no_head_lease}`, `delivery::tests::a_window_without_a_wall_clock_closes_across_a_host_suspend`.
- Verify: `cargo test -p rtdb-log seat::tests`, `cargo test -p rtdb-delivery`, and the shell gate after re-pointing, on the shared build core.

## P3-03-durable-prefix-cuts Durable prefix cuts, early follower visibility and non-monotone commit evidence

- status: todo
- note: Phase 3 lane 03 (durable prefix), from source inspection. Nothing was proved or run.
- files: `rust/crates/log/src/segment_log/scan.rs` (`records_from`), `rust/crates/log/src/segment_log.rs` (`Page`, `SegmentLog::{page, fresh_head, unchanged_tail}`), `rust/crates/tx/src/replay.rs` (`Committed::{read_prefix, verify_unchanged_head}`), `rust/crates/tx/src/follower.rs` (`Follower::{catch_up_head, catch_up_to}`), `rust/crates/database/src/replica.rs` (`catch_up_and_publish`), `rust/crates/writer/src/pipeline/writer/submission.rs` (`drive`), `rust/crates/writer/src/pipeline/writer.rs` (`Writer::run`, `WriterHandle::leased`), `rust/crates/writer/src/pipeline/fresh.rs` (`confirm_leased`, `confirm_cut`); Logkeeper `src/writer/pipeline.rs` (`advance`), `src/writer/append.rs` (`classify`), `src/log/reads.rs` (`SegmentReader::{query_states, read}`), `keeper/src/store/commit.rs` (`Committer::decide`).
- obligation: State `spec/log.allium` `DurablePrefixCuts` over one database and prove its four inequalities and two read laws.
  - Cuts: `writer_applied ≤ committed` (the writer installs only `Appended` outcomes, which Logkeeper `advance` gives only on a quorum of signed `Accepted` stamps); `follower_applied ≤ evidence` (a follower applies only records Logkeeper `read` served, which stops at `Page.committed`); `evidence ≤ committed` (a keeper's `commit_seen` is the writer's signed claim); `committed ≤ recovered_end` (Logkeeper `t1c_committed_le_end`, outside a declared loss).
  - Definite absence: a Logkeeper `WriteError::Definite` for a sent batch implies no member holds it (`classify`: `maybe_held` is false only when every answer is a non-retried refusal), so recovery never adopts a definitely failed append.
  - P10.3, early visibility: a follower may answer at `p` with `writer_applied < p`. Prove that any read the writer confirms under its head lease (`confirm_leased`) and invokes after a follower answered at `p` confirms a head `≥ p`. Premises beyond the lease task's: (i) every append to the serving segment is sent from the writer actor, and the actor executes a `Submission::Control` only after `drive` returns, which it does only with `flight` empty; (ii) `unknown_seen` ends the lease (`has_head_lease`), so a committed group whose outcome the writer saw as unknown cannot be skipped; (iii) Logkeeper T2(i) and quorum intersection put `p` in a group sent before the read's invocation.
  - Commit evidence is not monotone: two Logkeeper reads may return `Page.committed` values `c₂ < c₁` (another quorum; `Step.restart` drops `cseen`, K7). Prove `records_from` and `Page::unchanged_tail` never turn `c₂ < c₁` into `ScanError::Regressed` or `rtdb/log-regressed`, while a repeated position, a different record at an applied position (`replayed` false) and a fresh head below the applied position still do.
  - Keeper sector premise (Provider contract LK-4, production side): Logkeeper task `WAL-DURABLE-RESTART`.
- maps-to: `spec/log.allium` `DurablePrefixCuts`, `UnknownAppendResealsInPlace`; `spec/rtdb.allium` `DurableAcknowledgement`, `SerialHistory`, Provider contract LK-4, LK-9; `spec/read.allium` `FollowedRead`, `PoolRead.LinearizableSeesEveryAcknowledgedCommit`; Logkeeper `t1c_committed_le_end`, `t2i_fresh_read_covers_acks`, `t2iii_fresh_reads_monotone`.
- negative controls:
  - Restore the deleted `next.head < page.head` arm in `records_from`: `record_scan_reads_lower_commit_evidence_as_a_gap_not_a_regression` must fail, and the non-monotone law must break.
  - Serve `SegmentReader::read` up to the greatest `accepted` instead of `query.commit`: `follower_applied ≤ evidence` breaks; history: a lone keeper holds `p`, the fence quorum excludes it, the seal ends below `p` after a follower served `p`.
  - Execute `WriterControl::Leased` from inside `drive` while `flight` is nonempty: P10.3 breaks; history: group `w` quorum-committed, its beacon reaches a keeper, a follower serves `w`, a later lease read answers below `w`.
  - Let `has_head_lease` ignore `unknown_seen`: P10.3 breaks when the cell write fence turns an acknowledged group into `Unknown(Append)` after the keepers committed it.
  - Report `Definite` in `classify` when some member answered `Accepted` without a quorum: definite absence breaks once a fence quorum containing that member recovers it.
- Verify: none yet; a model needs the writer actor's queue and `drive` flight as state. RTDB proof implementation is Codex-only.

## P3-08-receipt-dependency-redaction

- status: todo
- files: `rust/crates/tx/src/transact/receipts.rs` (`ResolvedTransact::bind_receipt_units`, `Retained`, `Retained::at_floor`, `find_receipt_at` and every answer over it), `rust/crates/tx/src/transact/state.rs` (`prepare`, `publish`), `rust/crates/tx/src/transact/db_writer.rs` (`ReceiptRow`, `Reads::receipt_at`), `rust/crates/tx/src/transact/outcome.rs` (`TransactionRecord.receipt_units`), `rust/crates/fold-persisted/src/persisted/read_set.rs` (`ReadSet::read_units`), `rust/crates/fold-persisted/src/persisted/read_set/keys.rs` (`ReceiptRead::visible`, `ReceiptVersion`), `rust/crates/fold-persisted/src/erasure.rs` (`event_mask`, unchanged), `rust/crates/typed-memory/src/memory.rs` (`MemoryReceipt::read`), `rust/crates/typed-memory/src/memory/predecessor.rs` (`PredecessorView::read_units`).
- obligation: for every committed decision `d` with receipt `R(d)` and every admitted family closure `m` above it, if `m` closes a unit carried by a row version `d` wrote or read, then every answer over `R(d)` at `m` (retry, TxStatus, ledger status, publication retry, adapter retry) is `RetryUnverifiable(position(d))` or `KeyExpired`, and no retry under the key executes. State `deps(d) ⊇ units(writes d) ∪ units(reads d)` over the read set as an over-approximation of the decision's read footprint (refinement map: `ReadSet::{points, ranges, seeks}` to the judge's row reads; `PredecessorView::{row, versions, visible, scoped_holder, read_guards}` in the embedded host), and `redacted(R, m) ⇔ deps(R) ∩ closed(m) ≠ ∅`. Restate `RTDB.Core.Resolve.erased_receipt_status_retains_outcome` over whole-row redaction: the redacted row keeps occupancy (T-Once) and loses its body. Embedded/persisted parity: both hosts answer identically for the same `deps` and `closed(m)`.
- maps-to: `spec/erasure.allium` `ReceiptsRedactWhatErasureCovers`, `RedactedReceipt`; `spec/rtdb.allium` `LogicalErasure` receipt line and `KeyedRetryOnce`; 12-matrix M23 (write half).
- mutation-controls: a redacted receipt read as absent (`ReceiptRead::visible` returning `None` for `Redacted`; a retry re-executes, T-Once broken); `deps` from written rows only (a guard-read dependency leaks the refusal); receipt attachments counted by `written_units` (the receipt registers or refuses as an application row); a follower deriving `deps` locally instead of from the record (fold digests diverge).

## P3-08-receipt-physical-purge

- status: todo
- files: `rust/crates/erasure/src/passes/erasure/plan.rs` (`Erased::tables`, `may_hold_attachment_versions`, `held_subjects`), `rust/crates/fold-persisted/src/persisted/page_reader.rs` (`held_versions_of`, unchanged), `rust/crates/erasure/src/passes/erasure/patch.rs` (tombstone slots, unchanged).
- obligation: an erase pass closing units `U` searches every `rtdb$receipts` file whose unit evidence may hold a unit of `U` (a file without evidence always), and every receipt version whose `_units` meet `U` is patched to a payload-free tombstone in its original slot before the erase reports `purged`. Physical tombstones and the logical mask agree: the persisted read of a patched receipt is `ReceiptVersion::Redacted` at the same position.
- maps-to: `spec/erasure.allium` `ReceiptsRedactWhatErasureCovers`, `PurgeLeavesTombstones`, `ClosedUnitsAreRemovedFromDataAndDerivedFilesByTheirLegalDeadline`; `spec/rtdb.allium` `PhysicalErasure`.
- mutation-controls: a receipt file excluded from the erase's tables (body bytes survive settlement); a receipt version erased instead of tombstoned (the key reads absent after purge); a Bloom miss treated as no evidence for a file with no filter.

## P3-08-erased-address-malformed-key

- status: todo
- files: `rust/crates/typed/src/filter.rs` (`ErasedAddresses::admits`), `rust/crates/typed-memory/src/memory/predecessor.rs` (`read_guards`, `inherited_erase_touches`).
- obligation (N13): for every predicate `p` and erased address `(k, v)`, `¬admits(p, k, v) ⇒ (k parses to a place p excludes ∨ (p pins keys ∧ k ∉ pinned(p)) ∨ ¬p.valid.admits(v))`: an unparsable key never proves an `Unchanged` guard unchanged. Both hosts use the one rule.
- maps-to: `spec/transaction.allium` Unchanged erase evidence; `spec/erasure.allium` Logical erasure cover.
- mutation-controls: `split_key(k).is_some_and(..)` (the pre-fix rule: an unparsable key is ignored and a guard passes over an erase); admitting a malformed key against a pinned set (no false positive is required there, so it costs only precision).

## P3-06-stable-retry-identity

- status: todo
- files: `rust/crates/trust/src/receipt_namespace.rs` (`Owner`, `of`), `rust/crates/auth/src/lib.rs` (`Authority::receipt_namespace`, `account_member`, `Principal::{receipt_namespace, tenant_member}`), `rust/crates/session/src/admission.rs` (`ServiceAdmission::admit_database`), `rust/crates/session/src/connection/attached_connection.rs` (`submit`), `rust/crates/host/src/key_births.rs` (`ControlKeyBirths::{current, bind}`), `rust/crates/adapter-server/src/protocol/principal.rs` (`submit_principal`, `principal_pin_name`), `rust/crates/adapter-server/src/data/adapter.rs` (`mark_principal`).
- obligation (13 N12, principal isolation): `KeyedRetryOnce`'s identity is `(actor, exact original birth, key)`. Model a principal as `(actor, grant, labels, credential)` and the namespace as a function `ns`. Law 1 (stability): `ns` depends on `actor` alone, so for two calls of one actor with any grant, label set or credential, a key recorded by the first is found by the second; with the ledger's at-most-once law this gives: no history of grant narrowing or widening, label change, chain reissue, leaf rotation or credential change applies one key twice. Law 2 (isolation): `ns` is injective on actors (domain-separated, length-prefixed encoding; collision resistance premise), so a key of one actor never answers another's. Law 3 (disclosure is not identity): the answer for a found receipt is a function of the receipt and the current scope only (scoped `project_receipt`, `ControlKeyBirths::disclosure`), and an undisclosable receipt is never re-decided. Law 4 (Data adapter): `submit_principal = ns`, so two accounts with one subject at different issuers or realms have distinct receipt keys `H(ns, retry_key)`.
- maps-to: `spec/trust.allium` receipt-namespace lines; `spec/transaction.allium` Native and session namespace lines; `spec/rtdb.allium` `KeyedRetryOnce`, `StablePrincipal`; `RTDB.Trust.ReceiptScope` (its `grantNamespace` field becomes the actor's namespace).
- mutation-controls: hashing the label coverage back into `of` (law 1 fails under narrowing); dropping the OIDC issuer from `of` (law 2 fails across issuers); `submit_principal` returning a digest of `user_id()` (law 4 fails: the pre-06 code); deriving a capability's owner from `subject_key()` instead of `tenant_member_key()` (law 1 fails under leaf rotation).
- shell re-points owed (proof owner): `verification/rtdb/shells/anchored-receipts.json` F2 "native receipt namespace binds raw authority before forming the reader projection" and "labelled admission treats an unavailable birth key as retryable" bind deleted source (the coverage-bound derivation and its `KeyMissing` refusal) and state the reversed law; `verification/rtdb/shell_tests/transaction.py` `test_live_keyed_receipts_preserve_effect_and_namespace` entries 1 and 3 likewise; SHELL-LAWS REBOUND row for F2. Replace with the law-1 and law-4 controls above.
- open: none here; N3.2 (SQL birth binding) moved to `P4-07-sql-birth-binding`.
- Verify: `cargo test --locked -p rtdb-trust --lib receipt_namespace::tests`, `cargo test --locked -p rtdb-auth --lib tests::a_grant_or_label_change_keeps_the_actors_receipt_namespace`, `cargo test --locked -p rtdb-auth --lib tests::capability_admission_refuses_anonymous_and_keeps_one_receipt_namespace_per_actor_across_credentials`, `cargo test --locked -p rtdb-host --test flight a_labelled_principals_tx_status_finds_its_own_write`.

## P4-07-sql-birth-binding

- status: todo
- files: `rust/crates/session/src/key_births.rs` (`KeyBirths`, `KeyOrigin`, `OriginalReceipt`, `settle_origin`), `rust/crates/session/src/connection/attached_connection.rs` (`Node::submit`, `Node::original_outcome`), `rust/crates/session/src/connection/write_retry.rs` (`decide`, `recorded`, `Writer::tx_status_at`), `rust/crates/session/src/txn.rs` (`SubmissionKey::ledger_key`), `rust/crates/session/src/serving/multi.rs` (`WritePort::tx_status_at`), `rust/crates/native-api/src/grpc/session_service.rs` (`v1_transact`, `v1_tx_status`), `rust/crates/host/src/key_births.rs` (`ControlKeyBirths`), `rust/crates/host/src/runtime.rs` (one port on the session `Node`).
- obligation (N3.2, 13 C07-1): `KeyedRetryOnce` over SQL. Model a keyed SQL commit as `(actor, name, key)` resolved to birth `b = birth(name)` at commit time, and its decision slot as `slot(k) = (ledger_key(k), ns(actor), Home)`. Law 1 (one slot shape): the slot a SQL commit decides in equals the slot `ReceiptBirth::new(.., ns(actor), Home)` names, so `ReceiptDirectory::lookup(ledger_key, birth.namespace(), birth.anchor())` reads exactly the original decision. Law 2 (bind-then-admit): no commit under a client key reaches `submit_placed_write` before `KeyBirths::bind` returned `Current` or `Unbound` for it; `Rebound` never reaches the writer. Law 3 (settlement): for `Rebound { original }` the answer is the original slot's receipt when recorded, `RetryBirthRebound` only on a complete retained miss (`OriginalReceipt::Absent`, which the host returns only under `absence_retained` and a stable binding and disclosure), and `Unavailable` with prior use unknown otherwise. Consequently, for a client key `k` decided at birth `b1`, no history of drop/recreate, fork or restore of the name decides `k` at a birth `b2 != b1`.
- premises: production session effects anchor at `Home` (`ResolvedEffects::from`; `anchored_at` is a test seam); Control `PrincipalReceiptBirth` register linearizable per `(actor, key)`; `StablePrincipal`.
- maps-to: `spec/transaction.allium` session commit lines; `spec/rtdb.allium` `KeyedRetryOnce`.
- mutation-controls: deciding SQL with no slot namespace (`InternalTransact`, the pre-cut shape) makes Law 1 fail and turns a recorded commit into `Absent` (`RetryBirthRebound` for an applied write, must fail); skipping `original_outcome` for `SubmissionKey::Client` re-executes at the new birth (H1, must fail); mapping an `original_receipt` error to `Absent` (must fail).
- regression source (unrun): `session` `txn::tests::a_ledger_key_is_stable_per_nonce_and_kind`, `connection::write_retry::tests::a_taken_key_s_original_is_read_at_the_place_its_attempt_was_anchored` (namespace assertion), `key_births::tests::only_a_proved_rebound_miss_releases_the_key`.
- open: an end-to-end SQL drop-and-recreate retry on a cell is not written as a host test.
- Verify: `cargo test --locked -p rtdb-session --lib txn::tests`, `cargo test --locked -p rtdb-session --lib connection::write_retry::tests`, `cargo test --locked -p rtdb-session --lib key_births::tests`, then `cargo check --locked -p rtdb-session -p rtdb-native-api -p rtdb-host --all-targets`.

## P4-07-local-account-incarnation

- status: todo
- files: `rust/crates/auth/src/lib.rs` (`AccountIncarnation`, `LocalAccount`, `AccountIdentity::Local`, `Authority::receipt_namespace`, `Authenticator::{prove_password, configured_named, local_incarnation}`, `AuthConfig::policy_digest`, `local_incarnation_id`), `rust/crates/trust/src/receipt_namespace.rs` (`Owner`, `of`), `rust/crates/host/src/config/authentication.rs` (`local_account`), `rust/crates/host/src/key_births.rs` (`require_incarnation`, `ControlKeyBirths::{active, bind, original_receipt}`).
- obligation (13 N-L, C07-2): extend `P3-06-stable-retry-identity`'s model with a local actor `(name, incarnation)`. Law 1 (separation): `ns(name, i1) != ns(name, i2)` for `i1 != i2` (tag 3, length-prefixed name, presence byte, 16 bytes; collision resistance), so a key decided by incarnation `i1` is never found, answered or replayed for `i2`. Law 2 (rotation): `ns` does not read the password hash, so a password change keeps every retained key. Law 3 (cell agreement): `policy_digest` is injective on the set of `(realm, name, incarnation)` entries, so two nodes whose configurations give one name different incarnations hold different digests, and at most one of them equals the recorded revision; with the recorded-revision gate, no configured write is decided under a namespace the recorded configuration does not define. Law 4 (no false absence): in a cell, a binding of `(name selector, key)` made by `i1` meets `i2` at `require_incarnation` (in `active`, `bind` and `original_receipt`, before any database comparison or lookup, so also when the name was rebound to another birth) and answers `Unavailable` with prior use unknown; it never returns `KeyOrigin::Unbound`, `OriginalReceipt::Absent` or `i1`'s receipt.
- premises: an operator never gives an existing incarnation to another person (`StablePrincipal`); nil is reserved for the root account (`AccountIncarnation::new` refuses it).
- maps-to: `spec/trust.allium` StablePrincipal and N-L2 lines; `spec/rtdb.allium` `StablePrincipal`, `KeyedRetryOnce`.
- mutation-controls: dropping the incarnation from `Owner::LocalAccount`'s encoding (law 1 fails: the pre-cut N-L history); hashing the password into it (law 2 fails); omitting `local_incarnation_id` from `policy_digest` (law 3 fails); answering `Unbound` on a namespace mismatch, or comparing namespaces only when the databases agree (law 4 fails: a reassigned name whose database was also recreated is `Rebound` to its predecessor's receipt).
- regression source (unrun): `auth` `tests::a_reassigned_local_name_is_another_key_space_and_a_password_change_is_not`, `tests::the_configured_policy_digest_names_every_grant_and_nothing_else` (incarnation lines), `trust` `receipt_namespace::tests::owners_of_distinct_actors_never_share_a_namespace`, `host` `key_births::tests::another_incarnations_binding_is_unknown_and_never_absent`.
- superseded in part by `P5-07-local-selector-incarnation` (N-L2): the birth-binding owner now carries the incarnation, so law 4's history (`i2` meeting `i1`'s binding) is unreachable; `require_incarnation` remains as a corruption check.
- Verify: `cargo test --locked -p rtdb-trust --lib receipt_namespace::tests`, `cargo test --locked -p rtdb-auth --lib tests`, `cargo test --locked -p rtdb-auth --test authentication`, `cargo test --locked -p rtdb-host --test config`, `cargo test --locked -p rtdb-host --lib config`, then `cargo check --locked -p rtdb-auth -p rtdb-trust -p rtdb-host -p rtdb-adapter-server -p rtdb-ffi --all-targets`.

## P3-05 A write the log may hold is never answered as not applied

- status: todo
- note: Phase 3 lane 05 (outcome knowledge). Source only; nothing was proved, run or checked.
- files: `rust/crates/writer/src/pipeline/writer.rs` (`AttemptError::MayHold`), `rust/crates/writer/src/pipeline/writer/append.rs` (`Authority::send`, the unknown arm), `rust/crates/writer/src/pipeline/writer/row_deadlines.rs` (`DeadlineAppendFailure::{from_write, after_prefix}`, `DeadlineWriter::append_group`), `rust/crates/writer/src/pipeline/writer/recovery.rs` (`AttemptFailureKind::{of, is_definite}`, `FailureDisposition::classify`, `Writes::{append_failed, begin_write_recovery}`), `rust/crates/writer/src/pipeline/writer/submission.rs` (`drive` first-failure arm, `failed_behind`), `rust/crates/value/src/error.rs` (`Kind::effect` for `Interrupted(Equivocated)`), `rust/crates/tx/src/transact/receipts.rs` (`unknown_receipt`).
- obligation (Rust):
  1. **Definite only without a held batch.** Model an append attempt as `(sent, held, refusal)` where `held` means some group of the batch committed or some member may hold it (`rtdb_log::segment_log::AppendFailure::Unknown`, which `Landed::group` returns for any refusal after a committed group). Every producer of `AppendFailed::Unknown` and `DeadlineAppendFailure::Unknown` carries `AttemptError::MayHold` or `AttemptError::Local`, never `AttemptError::SegmentLog` (`append.rs` unknown arm, `from_write`, `after_prefix`, the two `append_group` acknowledgement checks). Then `AttemptFailureKind::of(e) == MayHold` for every held attempt, whatever `SegmentLogError` it names.
  2. **Reply law.** For every attempt with `held`, the anomaly `Writes::append_failed` returns has `effect() == MAY_HAVE_APPLIED`: `FailureDisposition::classify(MayHold, k, ctx).wrap_interrupted` for all `k`, `ctx` (so the reply is `WRITE_OUTCOME_UNKNOWN`, retry `ResolveFirst`, with the refusal as `cause`), and the equivocation incident answers `Interrupted(Equivocated)`, whose kind effect is `MAY_HAVE_APPLIED` with retry `Never`. `MayHold` never selects `LocalReset`. Only `AttemptError::SegmentLog` (nothing held) may answer a `NOT_APPLIED` refusal or `withdrawn()`.
  3. **Coverage.** Every client-reaching append path goes through `append_failed` or `failed_behind`: the burst's first failed batch (`submission.rs` `fail(..., failed.into_error())`), batches behind it (`failed_behind`), `abandon`, and the out-of-burst `commit_one`, `commit_group` and `append_restore` through `Authority::append` (`AppendFailed::into_error` keeps `MayHold`).
  4. **Observation law (spec only).** `rtdb/unknown-transaction` is an observation of the selected history at the answering node's applied cut; no RTDB caller converts it to a fresh decision under another key. Callers that read it today: session `write_retry::recorded` (same-key resubmit), writer `runtime::{receipt, anchored_receipt}` (the deciding writer, after recovery settled every held batch).
- maps-to: `spec/writer.allium` (definite refusal and equivocation lines after "A definite fence or authorization refusal ..."), `spec/transaction.allium` session-standing lines and the TxStatus-miss lines, `spec/log.allium` "Failure after any committed prefix leaves the batch outcome unknown"; `spec/rtdb.allium` `OutcomeReport`; `verification/rtdb/TRACE.md` `DefiniteOutcome`. It is the writer-side producer premise of task "Session commit standing stays in doubt": that task assumes a retryable `MAY_HAVE_APPLIED` reply whenever a send may be held.
- negative controls (to write, not run): (a) restore `AppendFailed::Unknown(AttemptError::SegmentLog(error))` in `append.rs` (a split batch refused `Fenced` after its first group committed answers `rtdb/writer-fenced`, `NOT_APPLIED`: must fail law 2); (b) `AttemptFailureKind::of` mapping `MayHold(Fenced)` to `DefiniteSegmentLog`; (c) `wrap_interrupted` without the `MayHold` disjunct and an anomaly of kind `Busy(FlushPressure)`; (d) `Kind::effect` returning `NOT_APPLIED` for `Interrupted(Equivocated)`; (e) `append_failed` matching only `SegmentLog(Equivocated)` (an equivocation then skips quarantine: must fail the incident law of `spec/log.allium` `EquivocationQuarantinesDatabase`).
- regression sources (authored, not run): `writer::pipeline::writer::recovery::tests::{a_refusal_after_part_of_the_batch_may_have_landed_is_never_definite, a_fenced_group_behind_a_committed_one_answers_the_outcome_unknown, failure_disposition_exhaustive_matrix_matches_contract}` (matrix extended with `MayHold`), `value::error::tests::hierarchical_kind_derives_category_retry_and_outcome_effect` (Equivocated asserted separately), `host` flight `v1_contract` TxStatus miss message.
- shell re-pointing (Codex-owned; the landed source no longer matches these checks, replace the escaped text exactly):
  - `verification/rtdb/shells/group-commit.json`, check "a write behind an unknown failure is answered unknown, never withdrawn": `AppendFailed::Unknown\\(AttemptError::SegmentLog\\(error\\)\\) => interrupted` → `AppendFailed::Unknown\\(AttemptError::SegmentLog\\(error\\) \\| AttemptError::MayHold\\(error\\)\\) => interrupted`.
  - `group-commit.json`, the `append.rs` check holding `Err\\(AppendFailure::Unknown\\(error\\)\\) => return Err\\(AppendFailed::Unknown\\(AttemptError::SegmentLog\\(error\\)\\)\\),` → `...AppendFailed::Unknown\\(AttemptError::MayHold\\(error\\)\\)\\),`.
  - `verification/rtdb/shells/append-witness.json` and `fired-row-dues.json`: `DeadlineAppendFailure::Unknown\\(AttemptError::SegmentLog\\(SegmentLogError::Corrupted\\)\\)` and `DeadlineAppendFailure::Unknown\\(AttemptError::SegmentLog\\(SegmentLogError::Unavailable\\)\\)` → `AttemptError::MayHold` in both.
  - New require for `group-commit.json` on `rust/crates/writer/src/pipeline/writer/recovery.rs`: `wrap_interrupted: failure == AttemptFailureKind::MayHold \\|\\| !\\(flush_pressure \\|\\| definite\\),` and `AttemptError::MayHold\\(_\\) => Self::MayHold,`.
- Verify: `cargo test --locked -p rtdb-writer recovery::tests`, `cargo test --locked -p rtdb-value error::tests`, `cargo test --locked -p rtdb-host --features hosted --test flight v1_contract`, and the shell gate after re-pointing, on the shared build core.

## P3-09-loss-cover A declared loss continues a durable point at its hot frontier

- status: todo
- files: Logkeeper `law/src/acceptance.rs` (`loss_covers`), `contract/src/basis.rs` (`DurablePoint::{through, covers}`), `src/seal_plan.rs` (`check_seal_inputs`, `BirthLoss::finish`), `src/log/heads.rs` (`birth_durable_point`); RTDB `rust/crates/cell/src/decide.rs` (`loss_cover`, `loss_uncovered`), `rust/crates/cell/src/lifecycle/seats/loss.rs` (`loss_durable`, `declare_lost`, `loss_successor_root`).
- obligation: Every `End{Lost}` the production seal commits over `Hot S` has a durable point whose position is at least `S.base - 1`, so it is the image of a Lean `Ideal.Step.declareLoss` with `hcov : s.frontier ≤ c.through`, and `loss_rpo`'s clause (every acknowledged record of every other segment is at or below `through`) holds in production.
  The RTDB successor root is written only from a point that satisfies the same judgment, so `RecordDeclaredLoss` (`certified_lost_end >= sealed_through`) and `DeclaredLossCoversSuffix` are enforced, not assumed.
  Logkeeper owns the rule and its Lean and Verus obligation (Logkeeper PROOF-TASKS `LOSS-COVER`); this task composes it into "Declared loss statement under attested silence" as a premise discharged by source.
- maps-to: `spec/log.allium` `RecordDeclaredLoss`, `DeclaredLossCoversSuffix`; `spec/rtdb.allium` `DeclaredLoss` (`s.cut <= s.loss.segment.lost_end` and the lost prefix).
- negative controls: `loss_cover` answering `Ok` for any point must fail `a_loss_continues_only_a_durable_point_at_its_hot_frontier` (RTDB `decide/tests.rs`); Logkeeper controls (a) to (c) of `LOSS-COVER`.
  Paired history: S1 holds 1..10 acknowledged, a failover fences S1 at 10 and installs S2 at base 11 with no checkpoint, S2's members are terminated and named; before the change the successor was born `Empty` and 1..10 were discarded while S1's keepers still held them; after it the loss is refused until a checkpoint through 10 exists.
- residual closed in source by `P4-06-writerless-boundary`: a declared loss whose point lies below a sealed predecessor's end now recovers the boundary checkpoint without a writer before it judges the cover.
- note: Phase 3 lane 09. Nothing was proved, built or run.
- refinement (Phase 4 lane 11): the image of this law on `Ideal.Step.declareLoss` and its open gaps (fork dependence, the root clause) are task `P4-11-loss-image`; Logkeeper `LOSS-COVER` now states the corrected `SealPlan` signatures.

## P4-05-loss-reaches-fork-births A declared loss never continues below a checkpoint a fork child was born from

- status: todo
- files: `rust/crates/fold-persisted/src/durable_roots.rs` (`durable_point`, `newest_owned_checkpoint`, `owned_roots`, `rank_owned`, `register_woken_root`), `rust/crates/fold-persisted/src/durable_roots/retained.rs` (`RegisteredRetainedRoot::{require, require_published, pin_fork, newest_published}`), `rust/crates/lineage/src/lineage.rs` (`ForkEdge::pinned`, `begin_fork_root_pin`, `ForkRootPin::admit`), `rust/crates/reclaim-ledger/src/collection.rs` (`RootRegister::root_published`, `register_writer_roots` epoch fence); `rust/crates/writer/src/pipeline/seat.rs` (`WriterCore::{resume_root_observations, withheld_root}`), `rust/crates/writer/src/pipeline/flush.rs` (`register_roots`); callers `rust/crates/cell/src/lifecycle/seats.rs` (`Seats::durable`), `rust/crates/cell/src/lifecycle/seats/loss.rs` (`loss_durable`, `declare_lost`, `loss_successor_root`).
- obligation (13 N-R, C05-1..3): let `O(db)` be the roots `db`'s root register publishes together with every root a live fork edge of its manifest admitted (`ForkEdge::roots`, not the provisional `newest`). (1) A fork child of `db` is born on `RootBasis::Fork { parent: T, .. }` only for a root `(T.through, d)` in `O(db)` at its pin. (2) The durable point `durable_point(db)` returns is a checkpoint `D` with `D.through >= r` for every `(r, d) ∈ O(db)` whose object carries a checkpoint, or the call refuses `rtdb/basis-unretained`; a root that leaves `O(db)` between the two reads imposes nothing. (3) Under `LossAttestationSound` and the quiet window, `O(db)` gains no root after the loss reads it (only `db`'s writer writes its register, fenced by epoch), so every fork born after the read pins a root at or below `D`. (4) (13 F13-13) `D` is the checkpoint of a root in `O(db)`, or the birth when no root in `O(db)` carries one: a certified root object outside `O(db)`, pending or registered nowhere, is never `D` whatever its position or digest, and `fork_lost` refuses it. The register publishes a root only when its `RootPublish` applied under the registering writer and the chain's erase jobs ran or are armed as due items for it (12 N12-3), the register published it before, or a genesis names it as the root its database woke from: a failover's opened root is otherwise pending (Kernel5 F5-4). (5) Hence for every live fork child of a declared-lost `db`, the child's inherited cut `p <= T.through <= D.through = lost_end`: the successor's history agrees with the child's below `p` (`ExactLineage` across loss).
- maps-to: `spec/log.allium` `RecordDeclaredLoss`, `DeclaredLossCoversSuffix`, `DeclaredLossRestsOnItsCertificate`; Logkeeper `Ideal.Sys` has no fork (F1), so Lean `Ideal.Step.declareLoss` (`hcov` only) cannot carry this premise: it enters the RTDB.Env refinement of the declared-loss step as an RTDB-discharged premise `c.through >= T.through` for every live fork birth `T`, composed with Logkeeper `LOSS-COVER` (refinement chain owner: lane 11).
- premises: `LossAttestationSound` (external); the register's epoch fence; no listing freshness is assumed for safety: the owned set is read from two CAS registers, and a listing that misses an owned root's object refuses rather than lowers the point (liveness only). A root whose `RootPublish` committed and whose register write did not is outside `O(db)`: the loss then rests on an older owned root, and a segment drop never outran it, since a drop needs a registered root at the new floor.
- negative controls: `durable_point` on the listing (`newest_checkpoint`) must fail `a_durable_point_never_falls_below_the_root_a_fork_child_was_born_from` (writer `pipeline/tests/seated.rs`), where the point falls to the older checkpoint while the child keeps `(c, T]`, and `a_durable_point_is_an_owned_root_whichever_certified_copy_sorts_last` (fold-persisted), where one of the two digest orders selects the overtaken copy; passing over a missing owned root instead of refusing must fail the same test's refusal arm; counting pending register roots as owned (`walked`) makes a crashed writer's never-written pending root refuse every loss (liveness control).
- regression source (unrun): writer `pipeline/tests/seated.rs` `a_durable_point_never_falls_below_the_root_a_fork_child_was_born_from`; and `a_root_whose_publication_never_landed_is_no_durable_point_and_no_loss_inherits_it`, `a_failover_never_publishes_the_unpublished_root_it_opened_from` with its control `a_failover_keeps_publishing_the_published_root_it_opened_from`, `a_root_whose_erase_jobs_neither_ran_nor_were_armed_is_not_registered_as_published`, `an_idle_database_replaces_a_withheld_root`; fold-persisted `durable_roots.rs` `owned_roots_are_tried_by_position_then_a_registered_root_before_one_only_an_edge_keeps`, `a_durable_point_is_an_owned_root_whichever_certified_copy_sorts_last`, `a_woken_root_left_pending_is_registered_from_the_checkpoint_its_genesis_names`.
- note: Phase 4 lane 05. Nothing was proved, built or run.

## P4-06-writerless-boundary A declared loss recovers the sealed predecessor's boundary without a writer

- status: todo
- files: Logkeeper `contract/src/verify.rs` (`Checkpoint::boundary`), `contract/src/segment.rs` (`masking_fold`), `docs/endgame/SPEC.md` §4 WB1–WB4, PROOF-TASKS `LOSS-BOUNDARY`; RTDB `rust/crates/writer/src/pipeline/fork/boundary.rs` (`WriterCore::writerless_boundary`, `sealed_last_masking`), `rust/crates/writer/src/opener.rs` (`DatabaseOpener::writerless_boundary`), `rust/crates/reclaim-ledger/src/collection.rs` (`CollectionRecords::cover_boundary`), `rust/crates/writer/src/pipeline/flush.rs` (`boundary_checkpoint`, now the same builder), `rust/crates/cell/src/lifecycle/seats/loss.rs` (`loss_durable`, `recover_boundary`), `rust/crates/cell/src/decide.rs` (`sealed_by_quorum` over Logkeeper `covers_with_replication`).
- obligation:
  1. **Cover.** Over `Head::Hot` with genesis `g`, `g.predecessor = Segment { id = P, end = E, .. }` and durable point below `E`, `loss_durable` returns only a point with `through >= E`, or an error with no root object and no successor written.
  2. **Content.** The root at `E` folds to the same state as replaying the log through `E` (`rtdb_fold` of the records `1..=E`): base = the newest root object at or below `E` (`newest_object_through`), records `(base.through, E]` from `P` (and any sealed segments between, `recovery::walk_recorded`), `Projection::files(Selection::Whole)` preserves every row and version at the cut, `chain = chain_at(E)`. This is the premise `chainTo … c.root = …` of Logkeeper `LOSS-BOUNDARY` obligation (1), which gives Lean `c.Verified` with evidence `.sealed P` and `hcov`.
  3. **Masking.** `sealed_last_masking` equals the greatest masking position `<= E` (K4): its floor is the base root's `last_masking` when that root lies at or above `P.base - 1`, else `P.masking_base`.
  4. **Authority.** The root, its uploads and its registration carry `S`'s own writer epoch (`HeadObservation::writer_epoch`, not `head.version`, which annex writes advance). `CollectionRecords::cover_boundary` is one tag compare-and-swap that drops no registered root, and refuses `rtdb/writer-fenced` once a newer epoch wrote the register. A live writer of `S` is never fenced out by a recovery whose loss is then refused `NotLost`; its own boundary root at `E` is equally valid.
  5. **Idempotence.** The root is registered pending, then its object is written, then it is published. A crash before the object leaves no checkpoint through `E` and no published entry without an object (`newest_owned_checkpoint` would refuse `BASIS_UNRETAINED`); a crash after it leaves the root pending, which is no durable point, and a retry derives the root again. A retry after publication derives nothing. Two attempts can write two objects at `E`; `add_root` publishes the first and leaves the other pending, so the durable point at `E` does not move between the successor's birth and the End; `declare_lost` seals only when the successor's birth basis is the point it declares (`matches_loss_basis`), so an End never names a point its successor does not continue; the first seat checks the same rule again.
- maps-to: `spec/log.allium` `RecoverWriterlessBoundary`, `RecordDeclaredLoss`, `DeclaredLossCoversSuffix`.
- negative controls: (a) removing the recovery call makes the paired history below end `LOSS_UNCOVERED` (the Phase 3 state); (b) building the root with `seal.commit` instead of the fence end makes obligation 1 fail when `commit < E`; (c) using `P.masking_base` as the floor with a base root inside `P` makes obligation 3 fail when a masking record lies between `P.base` and the base root.
- paired history: S1 holds 1..10 with a checkpoint through 6; a failover fences S1 at 10 and installs S2 at base 11 whose writer dies before its boundary root; S2's three keepers are terminated and named. Before this change the loss was refused forever. After it: root at 10 from root 6 plus S1's 7..10, checkpoint `Sealed{S1, fence}` at 10, `End{Lost}` with a point through 10, successor holding 1..10. Control histories, each with no root object written: S1's keepers answer a genesis with other members, or S2's carried fence does not admit 10 and its chain → the reader's open refuses `PREDECESSOR_UNSIGNED` (`continuation_of`), and `Checkpoint::boundary` judges the same evidence again before publication (`LOSS_BOUNDARY_AMBIGUOUS`); S1's keepers do not answer → the open's own log refusal.
- unverified: not compiled, built, tested or proved. Assumptions to check first: `Projection::files(Whole)` on a catalog of the same database (its only prior production use re-incarnates the catalog for a replacement); `chain_at` over a reading seat's log; `epoch` claims of `S` outlive the head's `End` until the successor's edge pins the root.
- note: Phase 4 lane 06. Implementation only.

## P3-12-logkeeper-pin-dependencies Logkeeper dependency checks follow the pinned revision

- status: todo
- note: Phase 3 lane 12 (three-repository integration). Pins landed in `5ad646bf0e` (Logkeeper `6a12e0f9`) and `cac0ae2c33` (Logkeeper `869916a4`). Nothing was built, locked, proved or checked.
- note: Phase 4 lane 12 re-pinned Logkeeper `869916a4` → `d0bbae49` (with lane 02's seal-settlement adoption in the same push). Source review of `869916a4..d0bbae49` against every dependency regex: of the 26 checked Logkeeper paths, six changed (`contract/src/verify.rs`, `law/src/head.rs`, `law/src/segment.rs`, `src/log/heads.rs`, `src/log/heads/seal.rs`, `src/log/maintenance/fence.rs`); the removed text (old `settle_unknown_seal` body and tests, the inline `put_head` judge closure, two `use` lines, doc lines) is not matched by any check, and every literal anchor checked there (`settle(self.read_ambiguous_head(&record.db, envelope), judge).await`, `Ok(None) | Err(Refusal::Unreachable) =>`, `roll_admits`, the `AfterCas` arms, `law::fence_end`, `law::certificate_admits`) is unchanged. No new re-point beyond the one below. No Logkeeper Lean source, wire literal, `LOG_FORMAT`, `STORE_VERSION`, domain or key prefix changed, so `logkeeper-persisted.json` moves its `revision` only. Regexes not run.
- note: Phase 4 lane 12 then re-pinned `d0bbae49` → `dcd3e596` (with lane 06's writerless boundary in the same push). Only `contract/src/segment.rs` and `contract/src/verify.rs` of the checked paths changed; the removed lines are two `use` lines no check matches. No Lean, literal or format change. Regexes not run.
- note: Phase 5 lane 12 re-pinned `dcd3e596` → `ad4de5d0` (with lane 01's and lane 02's consumers in the same push). The range deletes the cold re-root, settles every head write by one law, sends conditional S3 writes once, and declares a loss only when one fence round settles every member. Record, wire and persisted literals are unchanged. The checks over changed paths were compared with the new source by reading, not by running a regex: one no longer matches (next line). `Ideal.Theorems`, the one Logkeeper module RTDB imports, changes by the deleted re-root basis in `Ideal/{Roots,System}.lean`.
- note: Phase 5 lane 12 then re-pinned `ad4de5d0` → `cc7e4160`, so that the Logkeeper loss models `P4-11-loss-image` cites (one judged fence round) are those of the pin. The range is Lean and proof-task text only, outside the closure of `Ideal.Theorems`.
- note: Phase 6 lane 12 re-pinned `c3a8656d` → `0e88a5c3`. The range deletes the genesis time floor (`LOG_FORMAT` 26, segment wire `0xD5`, `STORE_VERSION` 8, domain `logkeeper/segment/v26`), deletes `Stamps::durable_by`, answers a `503` on a conditional write as unknown, and adds `KeyHome::unretired`. In the closure of `Ideal.Theorems` it restates `Cert` and `Step.sealTo.hrep` (now `Replicated`) and edits `Ideal.Invariant`. A text search found no RTDB Lean file that names either. The earlier move `cc7e4160` → `c3a8656d` only renamed `law::MemberAnswer`. The dependency checks over changed paths were compared with the removed text by reading, not by running a regex: one more no longer matches (last re-point below).
- note: Phase 7 lane 12 re-pinned `0e88a5c3` → `9dedcbd5` atomically with Lane 01 (`7e3c406d02`) and Lane 03 (`17529719e0`) consumers. Zero persisted wire/format constants changed (`LOG_FORMAT=26`, `STORE_VERSION=8`, segment wire `0xD5`, all `key.prefix` and `wire.literal` unchanged). The range adds `logkeeper-law::{mutation, clock, lease}`, `logkeeper-proto::{MutationSends, put_if_exact, create_idempotent}`, `logkeeper-contract::{ClockBounds, RealTimeBounds, key_lease_wait, holder_lease_holds, annex_conflict, settle_annex_outcome}`, tightens `net/src/s3_objects.rs` (`28a01ce5`), `src/log/heads.rs` (`set_annex` checks `now.nonce == expected_nonce` and uses `settle_annex_outcome`/`annex_conflict`, further updating the already-queued `logkeeper-restorable-floor.json` re-point below), `src/log/reads.rs` + `contract/src/roles.rs` (`88df3231`), keeper X-7 clock gates + configurable tombstone margin (`7d8cfe95`, `cf391156`, `eeae2a6b`, `9dedcbd5`), and Lean `Ideal/{System,Readable,Export}`, `DurableTime`, `HeadSettlement`, `Composition` (`88df3231`, `cad291d8`; existing `Ideal.Step` constructor arities preserved). `Cargo.lock`, `bench/Cargo.lock`, and `verification/rtdb/lake-manifest.json` remain generated and stale at `c3a8656d` until a build-authorized session resolves them.
- note: Phase 8 lane 14 Cut 1 (`0993b4c474`, recorded by Lane 12) re-pinned `9dedcbd5` → `842c2b9a` atomically with Lane 03 (`0e82273223`, deleting `valid_append` in favor of `segment_log::acknowledged` / `Appended::verify`). Zero persisted wire/format constants changed (`LOG_FORMAT=26`, `STORE_VERSION=8`, segment wire `0xD5`, all `key.prefix` and `wire.literal` unchanged). The range adopts Logkeeper `38147f97` (Lane 01), `6f177ee4` + `dc625a85` (Lane 03), `2b673395` (Lane 13), `452dcb3e` (Lane 05), and `842c2b9a` (Lane 06).
- note: Phase 8 lane 14 Cut 2 (`1091224031`, recorded by Lane 12) re-pinned `842c2b9a` → `fc7c0b02` atomically with Lane 04's coupled consumer (`7f90d2fffe` / `1e3529a39a`: keeper-signed `ClockBounds` in `SignedWitness`/`SignedPosition`, `observe_clock_bounds` wired on verified witness/append/idle paths, `use_append_witness` gated on `authenticated_clock_bounds()`, `Seat::has_head_lease_with_rate`, `seat_refused_with_rate`, `frame_header/idle.rs` 20-byte signed bounds, `checked_idle_witness` verifying under `ClockBounds::EXACT` floor). Adopts Logkeeper `9c99db93` (Lane 11: `Genesis.nodup`, `WriterFaithfulTenure`, `MutationSettlement`, trace-bound `Composition.effective_append_durable_round`) and `fc7c0b02` (Lane 04: `LOG_FORMAT 26→27`, `STORE_VERSION 8→9`, segment wire `0xD5→0xD6`, `logkeeper/segment/v27`, mirrored in `tools/crate-graph/logkeeper-persisted.json`). `RTDB/Log/LogkeeperControls.lean:16` now requires the 7-field `Genesis` update (tracked in `P8-11-logkeeper-formal-exports` and `P8-12-stale-shells-and-dependencies`). `Cargo.lock`, `bench/Cargo.lock`, and `verification/rtdb/lake-manifest.json` remain generated and stale at `c3a8656d` (missing the `rtdb-value -> logkeeper-law` and `rtdb-store -> logkeeper-law` edges) until a build-authorized session regenerates them.
- obligation: every regex in `verification/rtdb/dependencies/logkeeper-*.json` matches the Logkeeper source at the revision `Cargo.toml` pins, and every pin site `dev/check-logkeeper-pin.py` reads names that revision.
- note: Math19 lane 15 re-pointed two checks of `verification/rtdb/dependencies/logkeeper-seat-roll.json` at the integrator's request, superseding the Logkeeper `5ce56943` entry: `AfterCas` has no `record_orphan`, and "the losing CAS keeps the prepared key and returns head moved" follows `settlement::after_put`. Lands with the pin that contains Logkeeper "Delete orphan keys on the public sample alone". The regexes were not run by a gate.
- re-point (Codex-owned `verification/rtdb/dependencies/logkeeper-restorable-floor.json`, check "the annex CAS returns the written version or a matching readback" on `src/log/heads.rs`; Logkeeper `fce0a5df`): the read-back is judged by `law::settled_write(settle_unknown_annex(expected, &now, &current.annex))` with `Won`, `Lost` and `Ambiguous` arms, no longer by `now.version >= current.version && now.annex == current.annex`; `annex_conflict` takes `current.into()`; and the settled `Lost(now)` answers `annex_conflict(now)`. The replacement must keep requiring that only `Unknown` answers `WriteError::unknown(UnknownCause::Register)`.
- re-point (Codex-owned `verification/rtdb/dependencies/logkeeper-seat-roll.json`, check "each fence response signs the keeper's accepted prefix for this segment" on `keeper/src/core/fence.rs`; Logkeeper `fc93ff69`): `stamper.sign` no longer takes the genesis time floor. Replace the regex fragment `stamper\.sign\(live\.id, live\.genesis\.time_floor, &state, chain, ZERO_NONCE\)` with `stamper\.sign\(live\.id, &state, chain, ZERO_NONCE\)`.
- re-point (Codex-owned `verification/rtdb/shells/inherited-restore.json`, check "restore replay checks cut proof and lineage before applying the fold" on `rust/crates/tx/src/replay.rs`; Phase 6 lane 07): `matches_folded_basis` takes the start of the line as a fourth argument. Replace `matches_folded_basis\(meta,\s+proof,\s+position\)` with `matches_folded_basis\(meta,\s+proof,\s+position,\s+self\.stream\.version\(Lsn\(0\)\)\?\)`. Read only, not run.
- negative control: a pin commit that moves `Cargo.toml` but not `lakefile.lean` (or `logkeeper-persisted.json` `revision`) must fail `check-logkeeper-pin.py`; a Logkeeper wire `VERSION` change without the `wire.literal` entry must fail `persisted.py`.
- maps-to: `spec/rtdb.allium` § Provider contract (the Logkeeper revision whose laws the LK and X ids cite).
## P3-02-head-lease-owner The head lease is Logkeeper's rule, and only the segment key's holder fences before the quiet window

- status: todo
- note: Phase 3 lane 02 (writer authority). Source only; nothing was proved, run or checked. Coupled with Logkeeper `5ce56943` (wire `0xD7`, `HolderFence`, `law::head_lease_holds`) and `869916a4` (`logkeeper_contract::head_lease_holds`); RTDB needs the Logkeeper pin at or above `869916a4`.
- files: `rust/crates/log/src/seat.rs` (`Seat::has_head_lease`, now `bool`, `CLOCK_RATE_DRIFT_PPM` deleted), `rust/crates/log/src/segment_log.rs` (`SeatedLog::{has_head_lease, head_epoch}`), `rust/crates/writer/src/pipeline/{suspension.rs (require_scope_admitting), writer.rs (check_snapshot_scope, holds_head_lease), fresh.rs (confirm_leased), seat.rs (observe_head)}`; Logkeeper `law/src/segment.rs` (`fence_wait`, `lease_margin_us`, `head_lease_holds`), `contract/src/tenure.rs` (`HolderFence`, `head_lease_holds`), `keeper/src/core/mod.rs` (Fence dispatch), `src/writer.rs` (`WriterCore::relinquish`).
- obligation:
  1. **Holder fence (LK-12's holder clause; was LK-15).** A keeper admits a live segment's fence before `q` of writer silence only with a `HolderFence` that verifies under `genesis.segment_key` from a writer-key caller in scope. The node identity key alone, which a restarted or duplicate RTDB process presents (`cell/src/agent.rs`, `deploy` fixed identity), is a non-holder. `relinquish` breaks the writer `Fenced` before signing, so `needs_reseal` ends this seat's lease before any holder proof leaves the process. Logkeeper task HOLDER-FENCE carries the keeper and client halves.
  2. **One lease rule.** `Seat::has_head_lease(q)` is true iff a lease clock is wired, a nonempty append was quorum-acknowledged on the current stand, no `fence_seen`, `unknown_seen` or `needs_reseal`, and `logkeeper_contract::head_lease_holds(lease_now - sent, q)`, which is `law::head_lease_holds` on whole microseconds with `elapsed` rounded up. The margin is `ceil(q / 500) µs + 1 ms` (was `ceil(2 q · 1000 ppm) ms + 1 ms`: never larger, and at least the `2qd` the rate premise needs). With task "Head lease outside `Ideal.Sys`" premises LK-12 (now: every non-holder), LK-13 (10's clock), LK-14 and quorum intersection, no successor fence lands while the lease holds.
  3. **One lease-or-observe owner.** `SeatedLog::head_epoch` is the only place a scope check chooses "lease ⇒ own epoch, no round" over `observe_head`; `require_scope_admitting` and `check_snapshot_scope` both refuse `!owns_head || fence_seen` after it. Neither bears SerialHistory safety (keepers refuse a stale epoch's appends). `require_scope_admitting` under the lease now checks the scope before the authority, as its observe path did.
  4. **Read-index fallback comparison.** A leased read (`confirm_leased`) answers the applied head with no round; the fallback (`fresh_cut` then `confirm_cut`) answers a cut a fresh quorum round sent after invocation proves, then waits for the database to cover it. Both answer a cut covering every commit acknowledged before invocation: the lease by intersection with the latest acknowledging quorum and the quiet window, the fallback by intersection with the round's quorum (Logkeeper T2). The fallback needs no clock premise; the lease is never required for safety, only to skip the round. Prove the leased answer is a cut the fallback could have returned.
- maps-to: `spec/log.allium` `HeadLeaseExcludesASuccessorFence`; `spec/rtdb.allium` Provider contract LK-12 and its holder clause, external X-6 (01 owns the text; obligation 1 is the holder clause); Logkeeper CONTRACT §5 "Writer authority and the head lease", PROOF-TASKS HOLDER-FENCE.
- negative controls (to register, not run): (a) `Seat::has_head_lease` without `logkeeper_contract::head_lease_holds` (lease while `elapsed < q`): fails `a_head_lease_requires_an_acknowledged_record_on_the_current_segment` at 99 ms; (b) `head_epoch` returning `(self.epoch.0, true)` unconditionally: fails the suspension scope tests that observe a successor's head; (c) Logkeeper keeper dispatch admitting `writer` without the proof: fails host `the_writer_identity_alone_cannot_fence_its_live_segment`.
- regression sources (authored, not run): `log::seat::tests::{a_head_lease_requires_an_acknowledged_record_on_the_current_segment (98 ms holds, 99 ms lapses), a_suspend_longer_than_the_quiet_window_ends_the_head_lease, a_seat_without_a_lease_clock_holds_no_head_lease}`, `writer::pipeline::tests::suspension` (lapse at the first millisecond the contract rule refuses), `host` `cell::the_writer_identity_alone_cannot_fence_its_live_segment`, which replaces `a_write_fenced_after_send_is_unknown_and_its_keyed_retry_applies_it_exactly_once`: that test fenced a live segment under the node identity, the event obligation 1 removes; fenced-after-send outcomes stay covered by `writer::pipeline::writer::recovery::tests` (P3-05).
- shell re-pointing (proof owner; the source no longer matches):
  - `verification/rtdb/shells/seat-roll.json`, "the segment lease checks monotonic elapsed time and both fence signals": superseded by P4-03-holder-fence-order, which reorders the judgment; the Phase 3 replacement was `if stand\\.fence_seen\\(\\) \\|\\| stand\\.unknown_seen\\(\\) \\|\\| writer\\.needs_reseal\\(\\) \\{ return false \\}[\\s\\S]*?let Some\\(elapsed\\) = lease_now\\(\\)\\.and_then\\(\\|now\\| now\\.checked_sub\\(sent\\)\\) else \\{ return false \\};\\s*logkeeper_contract::head_lease_holds\\(elapsed, quiet\\) && !stand\\.fence_seen\\(\\) && !stand\\.unknown_seen\\(\\)` (supersedes P3-10's re-point of checks 3 and 20 for these lines).
  - `verification/rtdb/shells/suspension.json`, "writer scope is checked against the held admission and the live writer seat": replace the text from `if seat\\.has_head_lease` through `admission\\.require_scope_for\\(&log\\.db, current_epoch, writer_epoch, kind\\)\\?;` with `let \\(current_epoch, owns_head\\) = seat\\.head_epoch\\(\\)\\.await\\.map_err\\(rtdb_log::log_error\\)\\?;\\s*admission\\.require_scope_for\\(&log\\.db, current_epoch, writer_epoch, kind\\)\\?;`, and add a require on `rust/crates/log/src/segment_log.rs`: `if self\\.has_head_lease\\(\\) \\{ return Ok\\(\\(self\\.epoch\\.0, true\\)\\) \\}\\s*let \\(recorded, owns_head\\) = self\\.writer\\.observe_head\\(&self\\.log\\)\\.await\\?;\\s*Ok\\(\\(if owns_head \\{ self\\.epoch\\.0 \\} else \\{ recorded \\}, owns_head\\)\\)`.
  - `verification/rtdb/shells/certified-read-index.json`: `snapshot\\.seat\\.has_head_lease\\(\\)\\.is_some\\(\\)\\)` → `snapshot\\.seat\\.has_head_lease\\(\\)\\)`; `seat\\.has_head_lease\\(\\)\\.is_none\\(\\)\\)` → `!seat\\.has_head_lease\\(\\)\\)`.
  - `verification/rtdb/RTDB/Serve/Lease.lean` (`quietFloorCoversLease`, `drain_no_rate_margin`): the margin is now `ceil(q/500)` µs plus 1000 µs, not `ceil(2qd)` ms plus 1 ms; restate over Logkeeper `lease_margin_us`.
- Verify (shared build core, after 12 re-pins Logkeeper ≥ `869916a4`): `cargo test --locked -p rtdb-log seat::tests`, `cargo test --locked -p rtdb-writer pipeline::tests::suspension`, `cargo test --locked -p rtdb-host --test cell the_writer_identity_alone_cannot_fence_its_live_segment`, then the shell gate after re-pointing.

## P3-07-restore-ends-undone-claims

- status: todo
- files: `rust/crates/fold-persisted/src/history/retention.rs` (`Retention::end_undone_claims`), `rust/crates/fold-persisted/src/history/restore.rs` (`IndexHead::restore_in_place`), `rust/crates/history/src/history_pin.rs` (`fold_cursor_pin`, `fold_pin`, `admit_new_pin`), `rust/crates/writer/src/pipeline/backup.rs` (`Forks::update_cursor_pin`, `check_feed_resume` before enrollment).
- obligation (M30, 13 X-D3, C07-4): for a restore to batch `p` at time `c` with marker `m` on database `d`, after `restored_undoing` (a) a history pin is present iff it was present before and its target is not undone: `after ≤ p` when it has a cursor or feed position, else `time ≤ c`; (b) a scoped hold is present iff it was present before and its basis is not a version of `d` above `p`; (c) every fork pin and the kept fork's pin are present (`ForkAndRecoveryClaimsSurviveRestore`); (d) after the restore, an enrollment under an ended name whose cursor `a ≤ p` is admitted as a new claim by `fold_cursor_pin` with no live holder, and an enrollment whose cursor lies strictly inside any kept or evicted `(cap, marker)` is refused `feed-restored` by the writer before any append. Together with `ClaimsEndOnlyOnEvidence`: the restore record is the durable end, so the retained floor after the marker is computed from the surviving claims alone.
- maps-to: `spec/history.allium` `RecordInPlaceRestore` (claim-end lines); `spec/rtdb.allium` `Succession.RestoreCarryPolicy`, `ClaimsEndOnlyOnEvidence`, `ForkAndRecoveryClaimsSurviveRestore`.
- mutation-controls: keep every pin across the restore (re-enrollment of `feed-above` below its cursor conflicts, must fail); end a pin whose cursor equals the cap (a consumer at the cap loses its floor, must fail); end a time pin at the cap's time (must fail); end a scoped hold on another database's projected basis (must fail); drop a fork pin (must fail); drop the writer's `check_feed_resume` before enrollment (a cursor inside an evicted interval is enrolled, must fail).
- regression source (unrun): `restore.rs` `a_restore_ends_the_pins_whose_target_it_undid_and_frees_their_names`, `a_restore_ends_no_fork_claim`.
- Verify: `lake env lean RTDB/Core/FoldMetaLaws.lean` from `verification/rtdb` once `State` carries `retention` and the end operation.

## P3-07-undone-receipt-evidence

- status: superseded by `P5-08-receipt-row-is-evidence`. The lineage no longer keeps a map of undone receipts.

## P4-08-undone-set-authenticated

- status: superseded by `P5-08-receipt-row-is-evidence`. A restore no longer writes a set of undone receipts.

## P4-08-undone-set-complete

- status: superseded by `P5-08-receipt-row-is-evidence`. There is no set whose completeness a writer must establish.

## P5-09-receipt-dependencies

- status: superseded by `P6-09-receipt-dependencies`. The one aggregate entry became one per table, and both open cases have a rule.

## P5-10-log-frame-destruction Destroyed frames are evidenced by settled drops alone

- status: todo (implementation only, Phase 5 lane 10; nothing proved, model-checked or run). Replaces `P4-09-log-frame-destruction`.
- files: `rust/crates/erasure/src/passes/erasure/frames.rs` (`frames_destroyed`, `frames_through`, `review_frames`, `lost_databases`), `rust/crates/erasure/src/settlement.rs` (`MemberLog`), `rust/crates/typed/src/purge.rs` (`PurgeFacts::evidence`, the `Log` line), `rust/crates/reclaim-ledger/src/collection.rs` (`segment_collection_frontier`, `SegmentRetirementState`), `rust/crates/cell/src/node_dues.rs` (`destroy_frames`, `drive_frame_drops`).
- propositions:
  1. Bound. For a member log whose commit times strictly increase, every frame with time `<= t_e` has position `<= through`, where `through` is that of a published root with `t_through >= t_e`, or the recorded position of a Cold or End head read after a witness whose lower bound exceeds `t_e`.
  2. Frontier. `frames_destroyed(through, now, rows) = Ok` implies each position in `[first local, through]` lies in a `Settled` extent whose lease deadline is `Past` at `now`, and no `Pending` or `Withdrawn` extent overlaps it.
  3. Separation. `logged(e)` implies neither `framesDestroyed(e)` nor the converse. The Log line is `Punctured` iff both hold for every counted log.
  4. Stability. Once `FramesDestroyed { db, through }` is recorded it stays true: tombstones are never deleted, and no frame with time `<= t_e` is appended later.
  5. Deadline, conditional. Under fair due firing, keeper witnesses that advance, a hot writer that rolls within `D_SEG` and no outstanding claim, `framesDestroyed(e)` holds by `erase_by`. Without those premises the only conclusion is an incident inside the margin.
- refinement map: journal row to the Logkeeper `Step.dropKey` of its segment; `Settled(until)` to the tombstone held in both regions with every holder's lease ended by `until`.
- negative controls: count a `Pending` row as destroyed; judge a lease by the witness's upper bound; take the newest root's `through` from before `t_e`; read the Cold head before the witness, with a wake and a commit between the two reads; derive the Log line from `logged` alone; drop a lost database from the counted logs.
- premise: propositions 1 and 4 rest on RTDB's own C1 `InstantsStrictlyIncrease`, kept by the writer's clamp, across a member's wake, failover and fork birth. The closed-head case of 1 also needs a writer that wakes after a witness to stamp no frame at or before that witness's lower bound. By reading, `decide_group` gives it for submits: the assigned time is at or above the greatest clock of a signed quorum, from a fresh round or from the ceiling the append is acknowledged under. It also needs that quorum to share a keeper with the witness's, or both to bound true time. `P6-10-unstamped-records` covers the records that carry no time.
- maps-to: `spec/reclamation.allium` `EraseFrameDestruction`, `SegmentRetirement`; `spec/erasure.allium` "Logical and physical completion"; `spec/rtdb.allium` `PhysicalErasure`.
- regression sources (unrun): `only_settled_drops_past_their_leases_destroy_the_frames_an_erase_covers`, `the_log_line_settles_only_once_every_covered_frame_is_destroyed`, `an_erase_reports_its_log_frames_destroyed_only_after_their_segment_is_dropped`, `frames_still_held_at_the_deadline_margin_raise_an_incident_and_stay_owed`, `frame_destruction_is_one_due_per_member_at_the_issuer`.
- Verify: none yet.

## P6-10-ended-log-keys A complete key listing closes an ended log that the chain cannot name

- status: todo (implementation only, Phase 6 lane 10; nothing proved, model-checked or run).
- files: `rust/crates/log/src/database_scope.rs` (`SegmentKeyReconciliation::unretired`, `retire_remaining_keys`), `rust/crates/log/src/database_scope/terminal_segments.rs` (`EndedLog`, `undescribed`), `rust/crates/host/src/logkeeper_logs.rs` (`SegmentKeyHome::unretired`), `rust/crates/reclaim-ledger/src/collection.rs` (`LogKeysRetired`, `ended_log_deadline`, `retire_local_segments`).
- depends on: Logkeeper `KEY-PREFIX-RETIRED` (`KeyHome::unretired`, Logkeeper `034ab6d9`).
- propositions:
  1. Sound record. If `LogKeysRetired { end, lease_deadline }` is stored for `d`, then the head of `d` is a final `End` at `end`, and for every segment `S` ever installed for `d`, `K_S` is tombstoned in both regions and every lease on it is past by `lease_deadline`.
  2. Authority. No key is deleted through the listing before the disposal or the loss release of `d` is admitted, so no live reader claim rests on `d`'s log.
  3. Crash. A pass cut at any point between the first delete and the record leaves a state from which the next pass reaches the same record or stays pending. A record is never written from the listing that preceded the deletes.
  4. Order. The lease deadline is read after the empty listing.
- refinement map: each listed delete to `Step.dropKey` of an installed segment or `Step.dropOrphan` of one never installed; the record to `forall S, installed S -> keys S = .deleted`.
- separating histories: H1 fork `S1 (base 8) <- S2 (base 11)`, the keepers of `S2`'s predecessor gone, `S1` live: the tile never closes and the listing finds `S1`. H2 the tombstone of `S1` reached the serving region only: the listing names `S1`. H3 the recovery region does not answer: nothing is recorded. H4 a genesis attempt that lost to the `End` creates a key after the listing: it holds no committed record.
- negative controls: record from the first listing; read the deadline before the listing; accept a record whose `end` is not the recorded end; run it on a Hot or Cold head; skip an unreadable key.
- maps-to: `spec/reclamation.allium` `EraseFrameDestruction`.
- regression sources (unrun): `an_ended_log_closes_only_once_no_key_is_left_behind_an_unread_predecessor`, `an_unread_predecessor_closes_the_log_only_through_the_complete_key_listing`; Logkeeper `an_unretired_listing_names_every_object_not_tombstoned_in_both_buckets`.
- limit: object versions, bucket backups and the ciphertext of a segment with no known extent are outside this evidence.
- Verify: none yet.

## P6-10-unstamped-records No record without a commit time repeats erased bytes above the frame bound

- status: todo (implementation only, Phase 6 lane 10; nothing proved, model-checked or run).
- files: `rust/crates/erasure/src/passes/erasure/frames.rs` (`frames_through`), `rust/crates/erasure/src/progress.rs` (`covered_from`), `rust/crates/writer/src/pipeline/writer.rs` (`append_control`, `reserve_control`), `rust/crates/catalog/proto/publication.proto` (`Summary`, `File.unit_filter`).
- state: a frame is stamped (`t`) or a control record. Let `b` be the root or closed-head bound of `P5-10-log-frame-destruction`, and `c` the first covered root of the member.
- propositions:
  1. Every control record above `b` was appended after a commit of time `>= t_e`, or after a witness whose lower bound exceeds `t_e`.
  2. Of the control records above `b`, only a `CatalogPublish` planned before the rewrite can contain bytes derived from a row the erase reached: an iid prefix of `Summary`, or the unit filter. `Beacon`, `FlushCut`, `RootPublish`, `Punctured`, `Removed` and `SketchesDropped` carry positions, digests, times and table ids. A reservation's footprint is the caller's own request, made after `t_e`.
  3. No `CatalogPublish` above `c` names a file that holds a closed unit. Hence `max b c` bounds every frame that repeats erased bytes.
- open premise: (3) needs that a publication planned over a pre-rewrite file is refused once the erase's entry is durable, for every job kind. It was read for derived files (`PlannedMark`) and not for every data-file publication. The proof must discharge it or name the kind that escapes.
- negative controls: use `b` alone with a publication in flight over the rewrite; use the newest coverage (safe, but a hot log then never settles); settle a member with no coverage record.
- regression sources (unrun): `the_newest_hold_stands_until_the_frames_are_destroyed_and_the_first_coverage_bounds_them`. No source drives a publication across a rewrite.
- Verify: none yet.

## P6-10-log-hold-reason A reason never reports a destruction

- status: todo (implementation only, Phase 6 lane 10; nothing proved or run).
- files: `rust/crates/typed/src/purge.rs` (`FramesHeld`, `LogHold`), `rust/crates/erasure/src/settlement.rs` (`MemberLog::hold`), `rust/crates/adapter-api/src/typed/purge.rs` (`log_holds_from_wire`), `rust/crates/adapter-api/src/evidence/purge.rs` (`receipt_digest`), `rust/crates/cell/src/node_dues.rs` (`drive_frame_drops`).
- propositions:
  1. `log_holds` is empty iff the Log line is `Punctured`, and otherwise names exactly the databases not both logged and destroyed.
  2. No `FramesHeld` fact is read by `frames_destroyed`, `frames_through` or the archive check. It can be deleted without changing any settlement.
  3. `HistoryUnread` is reported for every refusal that leaves a predecessor undescribed, `Unreachable` included, and never implies a drop.
  4. The signed digest binds every hold, and an empty list adds no bytes to it.
- liveness, conditional: with fair dues in the member's pool, a writer that rolls within `D_SEG` and no outstanding claim, a hot or cross-pool member settles before `erase_by`. A live reader claim outranks the deadline and is reported.
- negative controls: key the cross-pool due by the issuer (the member's pool holds it back for ever); map `Unreachable` to a drop; roll a hot writer to meet the deadline.
- regression sources (unrun): `a_log_hold_round_trips_only_beside_a_pending_log_line`, `a_log_names_why_it_is_pending_until_it_is_logged_and_destroyed`, `a_live_log_tells_an_open_segment_from_a_sealed_one_and_from_unread_history`, `a_member_of_another_pool_is_driven_by_its_own_pools_dues`, `an_erase_reports_its_log_frames_destroyed_only_after_their_segment_is_dropped`.
- Verify: none yet.

## P5-10-lost-log-destruction A released loss destroys the lost log before its lineage goes

- status: todo (implementation only, Phase 5 lane 10; nothing proved, model-checked or run).
- files: `rust/crates/log/src/lost_end.rs` (`LostSegment`), `rust/crates/log/src/database_scope.rs` (`lost_segment`), `rust/crates/log/src/database_scope/terminal_segments.rs`, `rust/crates/reclaim-ledger/src/collection.rs` (`lost_log`, `retire_lost_segments`), `rust/crates/erasure/src/passes/collection.rs` (`retire_lost_log`, `forget_ended`), `rust/crates/cell/src/lifecycle/seats/loss.rs` (the control record).
- propositions:
  1. Naming. A committed `End{Lost}` selects a control record whose `segment` is the hot genesis the loss was judged over, in the same CAS.
  2. Order. No key of the lost log is deleted through this path before the release is admitted, so the successor rests on a published root that covers the durable point, or has ended.
  3. Completeness. `lost_log = Settled(d)` implies the lost segment's key and the key of every local segment up to `end` are tombstoned in both regions, with every lease past by `d`.
  5. Unread predecessor. A segment named by its checked successor and never opened is never journalled as beginning the log, so the tile stays open. `P6-10-ended-log-keys` closes such a log.
  4. Retention. `lineage::remove` of a released loss implies (3), unless the log has no scoped register or no head.
- negative controls: journal an unread predecessor as beginning the log; judge the tile without requiring the lost segment's row (its extent can be empty); retire before the successor is rooted; remove the lineage record on a pending row.
- maps-to: `spec/reclamation.allium` `EraseFrameDestruction`; `spec/log.allium` `RecordDeclaredLoss`.
- regression sources (unrun): `a_loss_record_yields_only_the_segment_it_carries`, `a_lost_segment_with_no_durable_position_holds_the_tile_until_it_settles`, `an_unread_predecessor_closes_the_log_only_through_the_complete_key_listing`. No source drives a loss with scoped registers through release to settlement.
- Verify: none yet.

## P4-04-durable-prefix-visibility The cuts of `DurablePrefixCuts` refine Logkeeper's synced positions, and an idle writer's commit becomes provable by every quorum

- status: todo (implementation only, Phase 4 lane 04; nothing proved, model-checked or run)
- files: Logkeeper `src/writer/lanes.rs` (`WriterCore::deliver_commits`), `keeper/src/store/commit_core.rs` (`CommitterCore::decide`, `Stamp` drain), `src/log/reads.rs` (`combine_states`), `law/src/segment.rs` (`answer`); RTDB `rust/crates/log/src/segment_log/scan.rs` (`records_from`), `rust/crates/tx/src/follower.rs` (fresh head), `spec/log.allium` `DurablePrefixCuts`.
- obligation: (1) refinement map, per database log: `writer_applied ↦` RTDB installed group end; `committed ↦` Logkeeper writer `commit` (a quorum of `Accepted` replies, each released after its WAL sync); `evidence ↦ law::answer(summary).commit`; `follower_applied ↦` the follower's replayed end; `recovered_end ↦ FenceCertificate::end` or the same writer's roll end. The four inequalities of `DurablePrefixCuts` follow from: `Accepted` released after sync (Logkeeper WAL-DURABLE-RESTART (1); the position and its time are signed before the sync, so no inequality here may read the signed time), quorum intersection with the fence quorum (Logkeeper T1c), and the reader rule (T2). (2) Visibility before acknowledgement (13 C04-2): if a reader served `n` from a quorum answer, every later `recovered_end ≥ n` until a declared loss; the guard is `Query::answerable` (`commit ≥ target`, with `commit = max(held, seen)`) on the read side and `FenceCertificate::check` on the recovery side. (3) Commit notes are excluded from Cert, `committed` and every trim gate (13 C04-1). (4) Liveness, by Logkeeper COMMIT-DURABLE (2)–(3) under its premises P-reach, P-sync, P-life: once the writer's publication exits, every reachable all-unfenced quorum lets a fresh RTDB read serve at or above the writer's commit, across any keeper restarts (13 C04-3).
- maps-to: `spec/log.allium` `DurablePrefixCuts`; `spec/rtdb.allium` Provider contract LK-4 (WAL sector premise) and the export premises; Logkeeper PROOF-TASKS `COMMIT-DURABLE`, `WAL-DURABLE-RESTART`.
- negative controls (to write, not run): (a) count a `Beacon` reply toward `commit_durable`: Logkeeper `an_idle_writers_commit_survives_two_keeper_crashes` then answers `Unreachable` from `fresh`; (b) let `combine_states` use the max `accepted` of the responders as `commit`: Logkeeper `t2_a_reader_never_answers_an_uncommitted_target` serves an uncommitted target; (c) let the recovery bound take the min `accepted` of the fence quorum: Logkeeper `a_position_served_before_a_delayed_ack_survives_recovery` records end 0 under a served position 1.
- regression source (unrun): Logkeeper `tests/log/reads_and_feeds.rs` `an_idle_writers_commit_survives_two_keeper_crashes` (H-2R), `a_position_served_before_a_delayed_ack_survives_recovery` (H-DA); Logkeeper `keeper/src/store/tests/group_commit.rs` `a_stamp_syncs_deferred_commit_notes_before_it_answers`; RTDB `segment_log/scan.rs` `record_scan_reads_lower_commit_evidence_as_a_gap_not_a_regression`.
- Verify: none yet. The Logkeeper half needs the strengthened `Step.restart` premise (`cdur ≤ c ≤ cseen`) stated in Logkeeper `COMMIT-DURABLE` (1).

## P4-11-tenure-binding The export's tenures are production placements, not writer identities

- status: todo
- note: RTDB × Logkeeper Phase 4 lane 11 (refinement chain). Source reading at RTDB `cdd7b69535`, Logkeeper `41bd6a50`; nothing was proved or run.
- finding: until Phase 4, task "FencedLog and TerminalLog from Logkeeper `Ideal.Sys`" and `spec/rtdb.allium` § Provider contract mapped an RTDB tenure to a maximal chain of consecutive installed segments of one owner, with the owner read from the genesis `writer_binding` (Logkeeper `SegmentGenesis::verify_writer_binding`). That binding names the writer's node: the genesis `writer` is the node's CA identity key, which a restarted or duplicate process presents too (Logkeeper `HolderFence` doc, `contract/src/tenure.rs`). Production does not continue a tenure across a head CAS by node: `AttachmentGeneration::rolled` (`rust/crates/database/src/attached.rs`) continues a placement only through a same-writer roll to a later head of the same database, and every other head CAS (wake, failover, handoff, move, restore, End, declared loss) places afresh, by the same node or not. So a restart on node N that fails over `S1 → S2` is two RTDB tenures, but was one tenure under that map. Lane 01 has replaced both texts with the roll partition; the proof of that partition is this task.
- files: `rust/crates/database/src/attached.rs` (`AttachmentGeneration::continues`), `rust/crates/log/src/database_scope.rs` (`seal_roll`, `seal_hot_at`), `rust/crates/log/src/scoped_head.rs` (`roll_epoch`), `rust/crates/cell/src/decide.rs` (`place`, `wake`, `handed_off`); model `verification/rtdb/RTDB/Writer/Port.lean` (`Claim`), `verification/rtdb/RTDB/Serve/Placement.lean` (to be restated by `P6-04-placement-is-the-tenure`); Logkeeper `verification/lean/Logkeeper/Ideal/System.lean` (`Sys.hotAt`).
- obligation:
  1. **Partition parameter.** The export takes `rolled : Nat → Bool` over the head versions at which a Hot segment was installed (`Sys.hotAt v = some S'`), in place of an owner function. A tenure is a maximal run `v₀ < v₁ < … ` of Hot installs with `rolled vₖ` for `k > 0`, numbered by `v₀`; `Claim.cover` is the first segment's `base - 1`.
  2. **Every partition exports.** Prove the export for every partition, or name the `FencedLog` field whose proof needs obligation 3. Target: `theorem export_any_partition (rolled : Nat → Bool) (injective : ChainInjective H) (reachable : Reachable H d0 s) : FencedLog (mapWith rolled s) ∧ TerminalLog (mapWith rolled s)`: `epochs_unique` needs only that `v₀` is the version of one CAS (LK-5), and `cover_bounds_earlier` holds at every Hot install because each is a `sealTo` with Cert or a `wake`.
  3. **Production instance.** `rolled v` is true exactly when the register records at `v` the writer epoch it recorded at the previous Hot install of the same database (`P5-03-tenure-binding` (1)), so `Claim.epoch` is the `v₀` of its run and equals the recorded epoch.
  3b. **Placements agree with it.** For two attachments `a`, `b` of one database on one node, `b.continues a ↔ epoch b = epoch a`. Since Phase 6 a placement is the pair (database, writer epoch), so this holds by definition of `AttachmentGeneration`; what is left is that the epoch an attachment carries is the recorded one (`P6-04-placement-is-the-tenure` (1)).
  3c. **Closed in source (Phase 6 lane 04).** The reopen claim is held from before the withdrawal until the fresh writer serves, and continuity is judged by epoch, not by the claim. So a self-seal keeps every session bound before it, and the adverse history below is refused although the claim spans it.
  4. **Owner.** The RTDB owner of a tenure is its placement, the pair (database, `v₀`), not the `writer_binding` node. `writer_binding` stays the authentication of the segment's writer key (LK class 4, X-1) and enters no tenure judgment.
- negative controls: (a) owner := node identity from `writer_binding`: a process on N writes `S1` at epoch `v₀`, restarts, fails over `S1 → S2` at `v₁` without a roll; the map merges both into tenure `v₀`, so a session admitted under the first placement is judged to continue (the P3 `PlacementToken::continues` control "accept an equal segment at another version") and `epochs_unique` relates two RTDB epochs to one image; (b) `rolled` true for a Hot install by another database's writer must break obligation 3; (c) `rolled` true at a version not above the previous install must break it; (d) `continues` by claim, without an epoch comparison, must break 3b.
- separating histories for 3b, one database on node N, writer at epoch 7, version 7, with the claim held until the replacement attaches:
  - adverse: the reseal wins version 8 under epoch 7 and the roll's turn ends; another node seals at version 9; N releases the stale seat, wins again at version 10, epoch 10, and attaches while the claim is still held. Epochs 7 and 10 differ, so the session of epoch 7 is refused. A judgment by claim and version order would join them.
  - control: the reseal wins version 8 under epoch 7 and attaches. The placement continues.
- maps-to: `spec/rtdb.allium` § Provider contract refinement map; `spec/log.allium` `HeadSealIsTheOnlyAuthorityChange`; PROOF-TASKS "FencedLog and TerminalLog from Logkeeper `Ideal.Sys`", "P3 PlacementToken::continues".
- Verify: `lake build RTDB.Writer.Port RTDB.Log.Logkeeper RTDB.Serve.Placement` from `verification/rtdb` once the export lands.

## P4-11-holder-authority A holder fence is an `Ideal.Sys` fence and enters only the lease reading

- status: todo
- note: RTDB × Logkeeper Phase 4 lane 11 (refinement chain). The lease-side order and the caller census are task `P4-03-holder-fence-order` (03); this task places the holder exemption in the refinement chain and states its custody premise. Nothing was proved or run.
- files: Logkeeper `src/log/maintenance/fence.rs` (`SegmentReader::{fence_round, fence_recover}`), `src/log/genesis.rs` (`fence_unused`), `src/writer.rs` (`Lifecycle::holder_fence`, `WriterCore::relinquish`), `keeper/src/core/mod.rs` (Fence dispatch), `contract/src/tenure.rs` (`HolderFence::{sign, verifies}`); Logkeeper `verification/lean/Logkeeper/Ideal/System.lean` (`Step.fence`, `Step.sealTo`).
- obligation:
  1. **Export side (class 1).** Every keeper fence admitted under a `HolderFence` is a `Step.fence` of `Ideal.Sys`, which has no quiet guard and no caller identity. The exemption therefore adds nothing to and removes nothing from the export theorem: `cover_bounds_earlier`, successor continuity and `seal_exact` use Cert, replication and NextOk of the seal that follows the fence, whoever fenced. Prove that the map from keeper steps to `Ideal.Step` is the same for a holder fence and a non-holder fence.
  2. **Lease side (class 2).** Corollary of `P4-03-holder-fence-order` obligation 1: no holder fence lands inside a lease judged true, so task "Head lease outside `Ideal.Sys`" may exempt the holder (LK-12's holder clause) without weakening `leased_read_covers_acks`.
  3. **Signer custody.** A `HolderFence` for `S` verifies only under `S`'s `genesis.segment_key`, which `Signer::generate` creates per genesis in the process holding the writer; `fence_unused` signs only a prepared segment this process never installed, and `relinquish` signs only after it broke its own writer `Fenced` under the same hold of the state lock. These are the only two signing sites. Residual premise: the segment signing key never leaves its process (external X-6).
- premise owners: obligation 1, 01 (export); obligation 2, 03 (`P4-03-holder-fence-order`); obligation 3, 01 (X-6).
- maps-to: `spec/rtdb.allium` § Provider contract LK-12 (holder clause) and X-6; Logkeeper `verification/PROOF-TASKS.md` `HOLDER-FENCE` (1), (2); PROOF-TASKS "Head lease outside `Ideal.Sys`", "FencedLog and TerminalLog from Logkeeper `Ideal.Sys`".
- negative controls: (a) a keeper step map that sends a holder fence to a step other than `Step.fence` (for example one that also raises `accepted`) must break obligation 1; (b) `fence_unused` signing with the signer of an installed segment must break obligation 3 (a live writer is fenced at once); (c) a keeper admitting the exemption for the node identity without `HolderFence` (Logkeeper `HOLDER-FENCE` control (a)) must break obligation 2.
- Verify: the Logkeeper `HOLDER-FENCE` checks, and `lake build RTDB.Writer.HeadLease` once task "Head lease outside `Ideal.Sys`" lands.

## P4-11-receipt-undo-parity An undone receipt reads as a redacted receipt in both hosts

- status: todo
- note: RTDB × Logkeeper Phase 4 lane 11 (refinement chain) states the model obligation for lane 08's N-T cut (`d0f7383176`, a storage-format change). Lane 08 chose one class: an undone receipt answers exactly as a redacted receipt at its recorded position, so persisted no longer answers `rtdb/receipt-restored`. Phase 5 lane 08 replaced the set that fed it by the receipt row itself (`P5-08-receipt-row-is-evidence`). Nothing was proved or run.
- gap: `RTDB.Core.Resolve` models a receipt as `Record.intact` or `Record.redacted` with `applyErase`; it has no restore, so neither host's restore answer has a model image, and `KeyedRetryOnce` and `UndoneRecordsAnswerMayHaveApplied` rest on source reading.
- files: model `verification/rtdb/RTDB/Core/Resolve.lean` (`Record`, `answer`, `record`, `applyErase`, `RetryUnverifiableDefinite`), `verification/rtdb/RTDB/Core/Controls.lean`; persisted `rust/crates/tx/src/transact/receipts.rs` (`find_receipt_at`), `rust/crates/fold-persisted/src/history/lineage.rs` (`Lineage::receipt_undone`, `receipt_cap`); embedded `rust/crates/typed-memory/src/memory.rs` (`undo_receipts`), `rust/crates/typed/src/judge/judge_step.rs` (`decide_receipt`).
- obligation:
  1. **Model.** Add `def applyRestore (s : State Result) (cap : Pos) : State Result`, which maps a record at `pos > cap` to `.redacted pos expires result` at its own position, intact or redacted alike, and leaves every record at or below `cap`. `answer` gains no case.
  2. **Definite and effect-free.** `theorem retry_undone_definite (undone : (applyRestore s cap) ticket.key = some (.redacted pos expires result)) (above : cap < pos) (openWindow : t < expires) : RetryUnverifiableDefinite (answer (applyRestore s cap) ticket t) (record (applyRestore s cap) ticket t) (applyRestore s cap) pos`, an instance of `retry_unverifiable_definite`.
  3. **Undo and redaction commute.** `theorem restore_erase_commute : applyRestore (applyErase s scope bound) cap = applyErase (applyRestore s cap) scope bound` and `theorem restore_idempotent : applyRestore (applyRestore s cap') cap = applyRestore s cap` for `cap ≤ cap'`, so nested restores and a later erase never change an undone answer.
  4. **Host parity.** For one history of puts, erases and restores, `theorem hosts_agree (h : History) (k : Key) : persistedAnswer h k = embeddedAnswer h k ∧ embeddedAnswer h k = answer (replay h) k`, where `persistedAnswer` is `find_receipt_at` over the row and the lineage's undone intervals and `embeddedAnswer` is `undo_receipts` then `decide_receipt`.
  5. **Consequence.** A key decided at `q` with `cap < q` records no second receipt or effect after the restore (`KeyedRetryOnce`), and its answer is `MAY_HAVE_APPLIED` (`UndoneRecordsAnswerMayHaveApplied`).
- premise owners: the row's survival through every rewrite and the iid keying premise, both `P5-08-receipt-row-is-evidence`; retention expiry (`Record.expiresAt` as `time + retention`) "One lapse law for leased claims".
- maps-to: `spec/history.allium` `UndoneReceiptReadsAsRedacted` (08); `spec/transaction.allium` restored-receipt lines (07); `spec/rtdb.allium` `KeyedRetryOnce`, `UndoneRecordsAnswerMayHaveApplied` (01).
- negative controls: (a) the persisted host at `cdd7b69535`, whose `find_receipt_at` answers `rtdb/receipt-restored`, must break `hosts_agree` on 08's R1 (record `k` at `p > c`, restore to `c`); (b) `applyRestore` skipping a redacted record must break `restore_erase_commute` on 08's R2 (erase then restore below); (c) `applyRestore` dropping the record (absent) must break obligation 5 (the retry re-executes); (d) `applyRestore` redacting at the cap instead of the record's own position must break `hosts_agree` (the embedded host answers the recorded position).
- Verify: `lake env lean RTDB/Core/Resolve.lean` and `RTDB/Core/Controls.lean` from `verification/rtdb`.

## P4-11-loss-image Every production declared loss is an `Ideal.Step.declareLoss`

- status: todo
- note: RTDB × Logkeeper Phase 4 lane 11 (refinement chain). Composes Logkeeper `LOSS-COVER` (restated at Logkeeper `41bd6a50`), `LOSS-EVIDENCE` (01, `c9ff818d`) and 05's fork-edge guard. Nothing was proved or run.
- obligation: Every `End{Lost}` the production seal commits over `Hot S` is the image of a `Step.declareLoss s S g c` with:
  `hev` from `LOSS-EVIDENCE` over one fence round of the lost segment (`LossFence::judge`: each named member silent and gone by X-4, each other member fenced; Lean `judged_loss_evidence`);
  `hminority` from `LossEvidence::covers_with_replication`;
  `hv` from `Checkpoint::verify` of the given or walked checkpoint;
  `hcov` from `law::loss_covers` (`LOSS-COVER` (3));
  and, for RTDB, the successor root written by `loss_successor_root` equals `c.root` through `c.through`.
  Then `loss_rpo`, `loss_no_commit_after` and `loss_freezes_appends` hold of production, and `spec/rtdb.allium` `DeclaredLoss` is their image.
- written in Logkeeper and never compiled (Phase 5 lane 11, Logkeeper `cc7e4160`), so each stays owed:
  1. Birth basis. `Logkeeper.Ideal.DeclaredLoss.birth_reachable` and `birth_loss` give an `End{Lost}` on `DurablePoint::Empty` or `Fork { parent, cap }` a pre-image: a ghost segment holds the inherited records and is sealed at `cap`. The ghost raises the register version, so an export that numbers tenures must subtract it.
  2. Plan model. `Logkeeper.SealPlan` refuses what production refuses (uncovered point, unverified checkpoint, exhausted walk, a fence round of another segment or other evidence), and `LossRefinement.planned_loss_is_declared` composes it with `covered_loss`.
- gaps (open, each with its owner):
  1. Fork dependence (RTDB). `Ideal.Sys` has no fork edge, so `loss_rpo` says nothing about a fork child born from a checkpoint above `c.through` (13 N-R, F13-1). 05's guard (task `P4-05-loss-reaches-fork-births`) is a premise of RTDB's `DeclaredLoss`, outside the image: `∀ child, forkEdge parent child T → T ≤ c.through ∨ independent child`.
  2. Root clause (RTDB). The equality of `loss_successor_root` and `c.root` needs the durable point to name a published root (`P5-06-published-evidence`, LK-16). Logkeeper checks that the point verifies and covers, not that RTDB published it.
  3. Revision (12). The Logkeeper rules above are at or above `ed991e35`. An RTDB build that pins an earlier revision has the two-round rule, for which `judged_loss_evidence` is not a model.
- maps-to: `spec/rtdb.allium` § Provider contract recovery class (LK-10) and `DeclaredLoss`; `spec/log.allium` `DeclaredLossRestsOnItsCertificate`, `RecordDeclaredLoss`, `DeclaredLossCoversSuffix` (05); PROOF-TASKS `P3-09-loss-cover`, "Declared loss statement under attested silence".
- negative controls: Logkeeper `LOSS-COVER` (a) to (g) and `LOSS-EVIDENCE` (2); a loss successor root written from a point other than the committed head's durable point must break the root clause (RTDB `loss_successor_root`).
- Verify: the Logkeeper `LOSS-COVER` and `LOSS-EVIDENCE` checks, then the composition module of "Declared loss statement under attested silence".

## P4-10-drop-rests-on-a-published-root

- status: todo
- files: `rust/crates/writer/src/pipeline/flush.rs` (`SegmentScan::prepare`, `drop_prepared_segments`, `stage_prepared_root`, `commit_cut`, `complete_cut`), `rust/crates/fold-persisted/src/durable_roots.rs` (`select_image`, `carried_checkpoint`), `rust/crates/fold-persisted/src/durable_roots/publication.rs` (`put_root`, `PublishedCheckpoint::of`), `rust/crates/reclaim-ledger/src/collection.rs` (`RootRegister::root_published`, `write_root_register`, `CollectionRecords::drop_journalled_segment`), `rust/crates/writer/src/pipeline/cut_evidence.rs` (`puncture_segment_records`); Logkeeper `contract/src/roles.rs` (`admit_drop`), `law/src/segment.rs` (`trim_through`, K6).
- obligation (13 C10-1): for every live writer drop of segment `S` with fenced end `E(S)` sent under coverage `K`: (1) `K` is the checkpoint carried by the root object of a root `R` whose `RootPublish` the writer applied (`R` is the state's newest root when the scan was taken and when the drop is sent); (2) `R`'s object was written before its `RootPublish` was appended; (3) `E(S) <= K.through` and `E(S) <= b` for a predecessor end `b` that the root register records as published (live and not pending); (4) consequently no drop rests on a certified root object whose `RootPublish` never landed, which collection removes with its writer epoch's upload tag. A parked drop rests on the Cold head's checkpoint, whose root object `puncture_segment_records` reads before any send.
- maps-to: `spec/reclamation.allium` `SegmentRetirement.DropRestsOnAPublishedRoot`; `spec/rtdb.allium` `RetentionSafety`, `ExactRecovery`.
- premises: `StoredObject.ImmutablePublication` (a root object's key names its content); the register is writer-epoch fenced (`root_register_at`).
- mutation-controls: take coverage from `newest_checkpoint` (any root object, published or not): with a root certified at 7 whose `RootPublish` an erase overtook and a published root at 4, the drop cites the root at 7 (must fail); count a pending register entry as published (a drop rests on a root whose `RootPublish` may never land, must fail); write the root object after the `RootPublish` append (a crash leaves a published root with no object, must fail).
- regression source (unrun): `durable_roots.rs` `births::a_drop_rests_on_the_published_root_not_a_newer_unpublished_one`.
- Verify: none yet (Lean home `RTDB.Reclaim` beside the retention-hold kernel step).

## P4-10-leased-claims-progress

- status: todo
- files: `rust/crates/value/src/lapse.rs` (`lapsed`), `rust/crates/erasure/src/passes/collection/root_objects.rs` (`retire_root_objects`: pins and scoped holds against the collector's own keeper witness), `rust/crates/reclaim/src/kernel_step.rs` (`retention_hold_step`).
- obligation (13 C10-3): under `DueAction.WeakFairness` and the liveness premise `WitnessedInstant.EventuallyAdvances` (for every deadline `d`, some later keeper witness has lower bound `>= d`), every leased claim whose holder stopped renewing ends, and `ReclamationProgress` then deletes what it alone retained. Negative half: without a witness a leased claim never lapses, whatever the host clock reads (safety, `RetentionSafety`). Unleased claims (registered roots, open fork edges, birth references) end only by their owner's durable end record and are outside this task.
- maps-to: `spec/reclamation.allium` claim-end lines (Progress, C10-3); `spec/rtdb.allium` `ReclamationProgress` and `WitnessedInstant.EventuallyAdvances`.
- mutation-controls: lapse a claim on the host clock with no witness (a suspended collector deletes a live pin's root, must fail); never lapse a claim even when a witness passes its deadline (a dead reader's pin retains its root forever, progress must fail).
- Verify: none yet.

## P4-03-holder-fence-order Every holder fence follows every lease judgment it could invalidate, and a fenced-after-send keyed write applies once

- status: todo
- note: Phase 4 lane 03 (writer authority and progress), 13 N-K, C03-3, C03-4. Source only; nothing was proved, run or checked. The ordering rests on Logkeeper `9551cbf4` (`Lifecycle::holder_fence`); before RTDB pins it, Logkeeper `869916a4`'s `relinquish` already breaks the writer before it signs under the same lock hold.
- files: `rust/crates/log/src/seat.rs` (`Seat::has_head_lease`); Logkeeper `src/writer.rs` (`Lifecycle::holder_fence`, `WriterCore::relinquish`), `src/log/maintenance/fence.rs` (`fence_recover`).
- obligation:
  1. **Holder-fence order (13 N-K).** For every `HolderFence` of segment `S` that reaches a keeper, and every `Seat::has_head_lease` call over `S`'s capability that returned true, the call's `writer.needs_reseal()` read, its last, precedes `WriterCore::relinquish`'s critical section in `S`'s state-lock order. Then the read the lease admits linearizes before the fence lands, so before any successor commit. Paths that reach Logkeeper `fence_recover` with the writer registered: `Log::seal` over the `Hot` head (wake self-seal, park, `fence_for_move`, the parks of a drop and a restore), `Writer::reseal` (`Seat::roll`, `Seat::recover_append`, `Seats::roll` after `withdraw`), `Maintenance::fence` (`NodeDueExecutor` segment fence, which skips a held orphan). None needs `held.write()` for this order; `Seat::roll` and `recover_append` take it for their own reasons.
  2. **Response side (13 F13-8).** `confirm_leased` reads the applied head after `has_head_lease` returned true, on the writer's actor between append groups, so the value is the committed state at the judgment's `needs_reseal` read, and the read was invoked before it. A response delivered after a successor commits is then linearizable at that read. Paired controls: (a) judgment before the relinquish, response after the successor's commit: allowed; (b) `needs_reseal` read before the clock and a relinquish between them with a value from after it: excluded by reading `needs_reseal` last.
  3. **Late acknowledgement (13 C03-3).** `acknowledged_send` lives on the stand a send captured, is max-merged from a `sent` read before `append_with_ceiling`, and a roll installs a new stand with none. A late acknowledgement never moves the lease start later and never writes a newer stand's.
  4. **Fenced after send (13 C03-4).** A keyed write sent on `S`, fenced at a quorum by a successor admitted after `q` of silence before that quorum stored it, answers `WRITE_OUTCOME_UNKNOWN` (MayHaveApplied); the writer's reseal recovers `S`'s end, and a retry under the same key applies the write exactly once.
- maps-to: `spec/log.allium` `HeadLeaseExcludesASuccessorFence`; Logkeeper CONTRACT §5 "Writer authority and the head lease", PROOF-TASKS HOLDER-FENCE (2); `spec/rtdb.allium` Provider contract LK-12, LK-14 and LK-15 (01 owns the text).
- negative controls (to register, not run): (a) in `Seat::has_head_lease` drop `!writer.needs_reseal()`: fails `log::seat::tests::a_holder_fence_on_any_path_ends_the_head_lease_without_a_withdrawal`; (b) in `Seat::send_on` record `sent` after `append_with_ceiling`, or at receipt: fails `a_delayed_ack_cannot_restart_the_head_lease_at_receipt`; (c) in Logkeeper `Lifecycle::holder_fence` also sign for `Live`: fails Logkeeper `only_a_writer_broken_fenced_proves_a_holder_fence`.
- regression sources (authored, not run): `log::seat::tests::{a_holder_fence_on_any_path_ends_the_head_lease_without_a_withdrawal, a_delayed_ack_cannot_restart_the_head_lease_at_receipt}`, `host` `cell::a_write_fenced_after_send_by_a_successor_after_silence_is_unknown_and_its_keyed_retry_applies_once`, which restores the end-to-end exactly-once retry after a fence following a send that Phase 3 deleted, with a successor admitted after `q` of silence instead of the node identity.
- shell re-pointing (proof owner; the source no longer matches):
  - `verification/rtdb/shells/seat-roll.json`, "the segment lease checks monotonic elapsed time and both fence signals": replace with `let Some\\(elapsed\\) = lease_now\\(\\)\\.and_then\\(\\|now\\| now\\.checked_sub\\(sent\\)\\) else \\{ return false \\};\\s*logkeeper_contract::head_lease_holds\\(elapsed, quiet\\)\\s*&& !stand\\.fence_seen\\(\\) && !stand\\.unknown_seen\\(\\) && !writer\\.needs_reseal\\(\\)`.
  - `verification/rtdb/RTDB/Serve/Lease.lean`: the lease's last read is `needs_reseal`; state obligation 1 over it.
- Verify (shared build core): `cargo test --locked -p rtdb-log seat::tests`, `cargo test --locked -p rtdb-host --test cell a_write_fenced_after_send_by_a_successor_after_silence`, then the shell gate after re-pointing.

## P4-03-own-segment-wake-progress A restarted node's wake of its own segment makes bounded progress and never redirects to itself

- status: todo
- note: Phase 4 lane 03 (writer authority and progress), 13 N-Q. Source only; nothing was proved, run or checked. Coupled with Logkeeper `9551cbf4` (`law::fence_retry_us`, `logkeeper_contract::fence_retry_after`); RTDB needs the Logkeeper pin at or above `9551cbf4`.
- files: `rust/crates/cell/src/decide.rs` (`wake_refused`, `WakeRefused::Wait`, `SILENCE_WAITS`), `rust/crates/cell/src/lifecycle/acts/wake.rs` (`wake_locked`), `rust/crates/cell/src/lifecycle/seats.rs` (`seat_refused`), `rust/crates/cell-records/src/errors.rs` (`WRITER_NOT_SILENT`); Logkeeper `law/src/segment.rs` (`fence_retry_us`), `contract/src/tenure.rs` (`fence_retry_after`), `testkit/src/reference/mod.rs` (`fence_locked`).
- obligation:
  1. **No self-redirect.** For every wake, `wake_locked` answers `Outcome::Redirect { writer }` only for `place = Writer(writer)`, and `decide::place` gives `Writer(w)` only for `w ≠ me`. Statement: `∀ error place n w, wake_refused error place n = Answer (Redirect w) → place = Writer w`.
  2. **Bounded progress.** `wake_locked` runs at most `WAKE_ATTEMPTS + SILENCE_WAITS` seals: each iteration returns, or increments `moved` (bounded by `WAKE_ATTEMPTS`), or increments `silence_waits`, which `wake_refused` bounds by `SILENCE_WAITS` (it answers `Fail` at the bound). Under Logkeeper HOLDER-FENCE (4)'s premises (the predecessor process stopped, at most one refusing member restarted during the waits, clocks within 1000 ppm), the seal after a `Wait` is not refused `NotSilent`, so a restarted node seats within `q` plus one `fence_retry_us` margin per wait after its predecessor's last append. Otherwise the wake answers `WRITER_NOT_SILENT` with `retry_after`, never seals over a live writer, and holds the turn at most `SILENCE_WAITS · fence_retry_after(remaining)`.
  3. **Safety unchanged.** A `Wait` only delays; it seals nothing the keepers did not admit, and a live duplicate's segment is never fenced before `q` of its silence (L-quiet).
- maps-to: `spec/log.allium` `OwnSegmentWakeWaitsOutSilence`; Logkeeper CONTRACT §5 "Writer authority and the head lease", PROOF-TASKS HOLDER-FENCE (4).
- negative controls (to register, not run): (a) in `decide::wake_refused` answer `Place::Here` with `Answer(Redirect { writer: me })` (the Phase 3 arm): fails `decide::tests::a_wake_of_its_own_head_waits_out_not_silent_and_never_redirects_to_itself`; (b) drop the `silence_waits < SILENCE_WAITS` bound: fails the same test and `lifecycle::acts::tests::a_self_wake_refused_not_silent_waits_seals_again_and_never_redirects_to_itself` (a live duplicate is waited on forever); (c) in `seat_refused` map `NotSilent` to `not_held` again: fails `lifecycle::seats::tests::a_definite_seat_refusal_is_a_moved_head_or_a_live_writer` and the acts test (four fence rounds inside `q`, then `WAKE_CONTENDED`); (d) in Logkeeper's reference `fence_locked` exempt every handle under the writer key: a restarted handle fences a live segment at once.
- regression sources (authored, not run): `cell::decide::tests::{a_refused_wake_redirects_to_a_live_writer_and_looks_again_otherwise, a_wake_of_its_own_head_waits_out_not_silent_and_never_redirects_to_itself}`, `cell::lifecycle::acts::tests::a_self_wake_refused_not_silent_waits_seals_again_and_never_redirects_to_itself`, `cell::lifecycle::seats::tests::a_definite_seat_refusal_is_a_moved_head_or_a_live_writer`.
- generated prerequisites: `tools/crate-graph/persisted-names.json` gains `rtdb.multi/writer-not-silent` (regenerate; not hand-edited).
- Verify (shared build core, after 12 re-pins Logkeeper ≥ `9551cbf4`): `cargo test --locked -p rtdb-cell decide::tests`, `cargo test --locked -p rtdb-cell lifecycle::acts::tests::a_self_wake_refused_not_silent`, `cargo test --locked -p rtdb-cell lifecycle::seats::tests`.

## P4-N01-erasure-safe-materialization New row files hold no version an acknowledged erase hides

- status: todo
- note: Native execution completeness lane 01, closing Kernel4 F13-14. Source only; nothing was compiled, tested, proved or checked.
- files: `rust/crates/writer/src/pipeline/fork/boundary.rs` (`writerless_boundary`, `boundary_root`, `require_boundary_masked`, `cover_boundary`), `rust/crates/writer/src/pipeline/erasure.rs` (`masking_current`), `rust/crates/writer/src/pipeline/fork.rs` (`filtered_root`), `rust/crates/writer/src/opener.rs` (`arm_birth_erasures`), `rust/crates/cell/src/lifecycle/seats/fork.rs` (`arm_filtered_birth_erasures`).
- obligation:
  1. **Coverage.** For a boundary root at `E` published over mark `M`, every version in its files is unmasked by every ledger entry of the chain at or below `M`, entries above `E` and unresolved family erases included. This replaces "preserves every row and version at the cut" in P4-06-writerless-boundary obligation 2 with "preserves every row and version no acknowledged erase hides".
  2. **Race.** Let `R` be the pending registration and `C` the ledger read after it. An entry acknowledged before `C` is at or below `M` or the attempt writes no object. The job of an entry acknowledged after `C` starts after `R`, and `retained_roots` walks pending roots, so it reads the root's files.
  3. **Leftovers.** After publication, every root still pending at `E` was in the register when the chain's jobs ran from an empty mark over a database whose newest root is at `E`, or those jobs are armed.
  4. **Hold.** With an owed erase above its own ledger's mark, an unresolved erase owed from birth, or an unreadable ledger, no root is published.
  5. **Filtered birth.** No child head is adopted on a filtered birth before the jobs of every erasing issuer of its chain are armed, with the birth object already listed.
  6. **Replayed files (F02-1).** Let a `CatalogPublish` applied at open be named by neither the opened root nor a later applied `RootPublish`. The writer opens with `flush_cut.unrooted` at the empty mark, so the first root it registers as published names those files and every ledger of the chain with an entry had its job run or armed after that root was registered pending. Source: `rust/crates/tx/src/replay.rs` (`unrooted_publication`), `rust/crates/writer/src/pipeline/seat.rs` (`owe_erases_over_replayed_files`). Negative control: drop that call; fails `a_successor_owes_the_erase_jobs_over_files_its_predecessor_published_and_never_rooted`.
  7. **Staged payloads (F01-6).** Let a Stage record custody of payloads carrying unit `u`, then read the lineage's ledgers, then upload. For an erase of `u` whose mark is published at `m` and a job that reads custody after `m`: the job reads that custody, or the Stage's read follows `m` and no byte is uploaded. Source: `rust/crates/writer/src/pipeline/writer/publication.rs` (`install_stage`, `PublicationPages::finish`). Negative control: upload in `PublicationPages::upload`; or judge the units against the durable head alone; either fails `a_stage_overtaken_by_an_ancestors_erase_uploads_no_payload`. Census pages are outside this obligation: no job visits them.
- maps-to: `spec/log.allium` `RecoverWriterlessBoundary`; `dev/architecture/erasure.md` "Rows written into new files".
- negative controls (to register, not run): (a) project `state.transactions.head()` unmasked: fails `a_recovered_boundary_root_holds_no_row_an_erase_past_the_sealed_end_hides`; (b) drop the `masking_current` check: fails `an_erase_acknowledged_while_a_boundary_root_is_derived_is_not_published_over`; (c) drop `require_boundary_masked`: fails `a_boundary_root_is_withheld_while_its_erase_coverage_cannot_be_read`.
- regression sources (authored, not run): `writer::pipeline::tests::seated` (the three above, `a_recovered_boundary_root_holds_no_row_an_erase_below_the_sealed_end_removed`, `a_recovery_stopped_at_its_root_object_leaves_a_masked_pending_root_and_runs_again`), `writer::pipeline::tests::erasure::{a_projection_is_overtaken_by_an_ancestors_erase_acknowledged_after_its_mark, a_filtered_birth_arms_the_erase_job_of_each_issuer_of_its_chain_that_erased_anything}`, `writer::pipeline::fork::import::tests::a_sealed_replacement_that_never_flushed_holds_its_birth_owed_erases`.
- Verify (shared build core): `cargo test --locked -p rtdb-writer pipeline::`, `cargo test --locked -p rtdb-cell lifecycle::`.

## P5-02-annex-settlement An annex change of unknown outcome is never answered as a refusal

- status: todo
- files: Lean, next to the seal law of "One seal law over the head register (M29)"; source `rust/crates/log/src/scoped_head.rs` (`commit_exact_control`), `rust/crates/log/src/database_scope.rs` (`resend_annex`, `mark_lineage_stamp`), `rust/crates/log/src/version_ceiling.rs`, `rust/crates/log/src/restorable_floor.rs`.
- obligation: Over the head register of one database, with one write per version, and for one annex change `c` sent `n >= 1` times over versions the sender read:
  (A1) `commit_exact_control` answers `HeadMoved` only if no send of this call landed.
  (A2) `mark_lineage_stamp`, `raise_version_ceiling` and `install_restorable_floor` answer a `Definite` error only if no send of the call landed.
  (A3) each of the three answers success only if a head of the database held the change: the namespace in the set, the ceiling at or above the one asked, the floor at or above the one asked.
- premises: Logkeeper `SEAL-UNKNOWN-SETTLED` (items 8, 9 and 10: the annex settlement, `SealSends::conclude`, and one send per conditional write); a control digest identifies its prepared body (`prepare_control` is content-addressed). These cite Logkeeper, they are not reproved here.
- limit: A cancelled private restore returns the register to its base version, so a version can be written twice. (A1) holds for the history the register shows after the cancel, not for the discarded working head. `P6-06-cancelled-restore` states why no send crosses the cancel.
- maps-to: `spec/log.allium` `UnknownSealSettledByTheHead`.
- regression source (authored, not run): `rtdb-log` `an_annex_raise_refused_after_an_unknown_send_stays_unknown` for (A2) and (A3).
- negative controls: `commit_exact_control` answering `HeadMoved` for `Superseded` must break (A1) (`an_ambiguous_control_write_is_settled_by_its_exact_successor`); dropping `SealSends::conclude` from `raise_version_ceiling` must break (A2) (send 1 unknown, it lands, the head ends, the retry reads `Ended`); a store that resends a conditional write must break (A1).
- Verify: none yet. The Lean module is to be written with M29.

## P6-06-provider-write-outcome A provider answers a write with a refusal only when that write changed nothing

- status: todo
- note: Phase 6 lane 06 (settlement completeness), 13 C06-1, C06-2 and C06-4. Source only; nothing was proved, run or checked.
- files: `rust/crates/s3/src/blob_store.rs` (`single_send`, `map_write_error`, `create`, `replace`, `delete_tagged`), `rust/crates/gcs/src/blob_store.rs` and `rust/crates/azure/src/blob_store.rs` (`map_write_status`), `rust/crates/store/src/register.rs` (`write_error`), `rust/crates/blob/src/store.rs` (`BlobStore`).
- model: a call is one send. The provider applies it at most once, at any later time, and answers at most once. `Refused` is `Occupied`, `Conflict`, `false`, `IoLaneFull` or a denial. `Unknown` is every other error.
- obligation:
  1. **Refusal.** `answer c = Refused -> never (applied c)`.
  2. **Unknown.** `answer c = Unknown` implies nothing about `applied c`, now or later.
  3. **Retry.** For calls `c1, c2` on one key, `answer c1 = Unknown` and `answer c2 = Refused` do not imply `never (applied c1)`. A caller that resends keeps the doubt.
- premises, about the provider and not proved: a `412`, `409` or `429` answer is given only to a request that was not and will not be applied; the client library sends once under `single_send`.
- limit: an S3 tag names content, not a write. A tagged write in flight can land after the register returns to the same bytes, so (3) is not settled by a tag alone. The head registers carry a fresh nonce in every write and are excluded. The envelope of `store/src/register.rs` has none. Its fix is a write ID in the envelope, a change of stored bytes.
- negative controls: `503` mapped to `IoLaneFull` for a write must break (1); a `delete_tagged` that the client resends must break (1) (the first send deletes, another writer creates, the resend answers `false`).
- regression sources (authored, not run): `rtdb-s3` `a_conditional_write_is_sent_once_and_a_server_error_leaves_it_unknown`, `rtdb-gcs` `gcs_a_server_error_leaves_a_conditional_write_unknown`, `rtdb-azure` `azure_a_server_error_leaves_a_conditional_write_unknown`.
- maps-to: `spec/storage.allium` (provider write outcomes); Logkeeper `WRITE-REFUSAL-DEFINITE`.
- Verify: none yet.

## P6-06-publication-settlement An immutable publication is settled by its content

- status: todo
- note: Phase 6 lane 06, 13 C06-3. Source only; nothing was proved, run or checked.
- files: `rust/crates/blob/src/publish.rs` (`create_content`, `publish_staged`, `verify_occupied`).
- obligation:
  1. `publish k b = Published -> stored k = b`, for any interleaving of at most three sends and other writers.
  2. `publish_staged u = Published -> stored u.key` has the expected size and SHA-256.
  3. `publish_staged u = Err e` with `e` from the completion does not imply that `u` did not complete.
- premises: keys are create-only and no eraser removes `k` during the call; SHA-256 is collision free; an upload completes at most once.
- limit: a fork upload on S3 or Azure whose completion reply is lost stays pending, because `cancel_fork` there answers `Unconfirmed`. It holds storage and refuses with `Error::Closed`; it never answers that the object is absent.
- negative controls: `Occupied` taken as success with no comparison must break (1) (a rival's bytes); resending a register create through `create_content` must break (1) of `P6-06-provider-write-outcome`, since a register has no content identity.
- regression sources (authored, not run): `rtdb-blob` `an_unknown_publication_is_sent_again_and_settled_by_its_content`, `an_unknown_completion_is_settled_by_its_content`.
- maps-to: `spec/storage.allium` `ImmutablePublicationDigest`.
- Verify: none yet.

## P6-06-cancelled-restore No write sent before a cancelled private restore lands after it

- status: todo
- note: Phase 6 lane 06, 13 C06-5 and Q6-1. Verus checked pending frame separation, the typed empty-fence gate and physical revision advance. Authentication, caller field projection and provider implementation remain open.
- files: `rust/crates/log/src/scoped_head.rs` (`PendingRestore::encode`, `encode_with_birth`, `begin_restore`, `RestoreClaim::cancel_unstarted`, `cancel_fenced_empty_restore`, `visible`).
- model: the outer header contains a checked 128-bit revision derived from the exact predecessor. `tag` is a function of the bytes (S3) or a write counter (others). A version `v` may occur once in a discarded working head and once in the history after the cancel.
- obligation:
  1. **No crossing.** If a conditional put was sent under tag `g` before the cancel landed, it does not land after the cancel.
  2. **Privacy.** No reader without the restore's turn observes the working head, so no two readers see different heads at one version.
  3. **Emptiness.** The cancel lands only if no frame of the working segment is durable or can become durable: no segment was installed, or its fence proved it empty.
- The register has one key lifetime. A matched tag identifies the observed bytes. The provider compares and writes atomically. Logkeeper fence certificates are sound.
- negative controls: reinstalling the base without advancing its physical revision admits a delayed claim on a content-tagged store. A cancel without `fenced_end + 1 = at` must break (3).
- regression source (authored, not run): `rtdb-log` `a_write_sent_before_a_cancelled_restore_never_lands_after_it`.
- maps-to: `P5-02-annex-settlement` (limit).
- Verus `segment_collection` checked `restore_readback`, `cancel_original` and `two_restore_segments`. The latter separates an empty fence arriving before cancellation from the same observation after a fresh segment replaces it. The `cancel_position_only` control removes segment identity in code and contract and fails both cancellation proofs.
- Verus `competing_successor` checks annex readback over both adjacent identity gates. `seal_probe` derives competing wake and move plans from the pinned Logkeeper transition.
  Both ends must reject an immediately repeated seal nonce even when the annex bytes match exactly. Nonadjacent identities remain a separate obligation.
- Verus `evidence_readback` carries the exact nonzero writer epoch through `revision::stamp`, retaining the predecessor digest only for that epoch.
  `evidence::canonical` reconstructs every accepted scoped header including its unconsumed suffix.
- Verus `revision::stamp` refuses short inputs and overflow before mutation. `rollback::prepare` and `extend` derive admissibility for each production update after arbitrary delay. `no_crossing` rules out a stale delivery after any successful change. `readback` identifies a single intervening installation, even when equivalent senders propose the same bytes. `claim_and_cancel` carries the encoded base through a private claim, readback and release.
- Verus `rollback::binding` recovers the retry, predecessor epoch and parked physical generation from the issued input. `reservation` distinguishes equal retries and epochs over different generations. `no_rebinding` rules out any common turn for two bases separated by a successful change. The working values of different private claims can repeat a logical version and must be qualified by the claim. Proving caller authentication and the privileged eraser's separate authority remains open.
- Verus `eraser_readback` checks that erasure can discard the difference between an empty and a singleton fence after authenticating the end.
  Both yield the original parked history. `DatabaseLog::settle_private_rewind` still depends on the verified fence and faithful caller projections.
- Verus `rollback::retry_refusal` fixes the edited wrapper and distinguishes the empty and landed ends of its segment.
  `rollback::crashed_attempt` extends it to a writer that stopped anywhere before the reply to its append.
  The asynchronous `RestoreAttempt::finish` and the public result after cancellation remain caller obligations.
- Verus `unstarted` and `untouched` characterize full base equality. `delayed_release` separates the original claim from a later one. Reacquiring a comparison tag at release time allows an earlier caller to remove a new claim even with the same retry and epoch.
- Verus `parked_receipt` checks both exposed epochs over the pinned batch encoding.
  `masking_witness` distinguishes a stamp from a rewind by the final masking position.
  Birth, saved scope, root publication, caller authentication and delivery still require refinement.
- Verus `partial_restore` checks the compact claim encoding and the explicit edit phase.
  A claim stores its base once. Removing all working bytes of an edit cannot turn it into a claim.
  Validity and completeness of the opaque inner head bytes remain open.
- Verus `rollback::cycle_round` and `cycle_history` connect production framing and cancellation to repeated equal-payload claims.
  `public_probe` witnesses an immediate success and a delayed refusal in one legal delivery trace.
  `public_count` and `returning_states` derive the exact count on this restricted comparison language.
- Verus `rollback::physical_cost` counts exactly the comparisons applied in a delivery interval.
  `header_history` and `restore_budget` construct counter witnesses at every physical starting revision, including the last four.
  A completed route with `k` empty replacements uses `4 + k` physical revisions and `2 + k` logical versions.
  Proving every successful provider route projects to the prescribed sequence of drafts remains open.
- Verus `private_writer` and `private_park` show every hot installation retains the original first position and the version needed for parking.
  A parked seal ends the private sequence.
  `private_start` proves exact agreement on available versions and positions with Logkeeper's transition.
  `private_replacement` derives the required empty fence from its chosen segment base.
  `fenced_park` checks both cut decisions against its recovered end and chain.
  Mapping an actual quorum outcome into this transition, the plan into the head and the asynchronous read and write call sites still remain.
- Verus `born_stamp` binds a genesis frame to the one-position batch of a stamp.
  A private birth no longer consumes a separate head revision.
  The private Park preparation carries it until the parked head comparison, and the exposed version bounds retirement.
  The exact asynchronous transfer and retention until that comparison remain open.

## P5-06-published-evidence Only a root the register records as published covers a drop or is handed over

- status: todo
- Phase 5 lane 06 covers certified publication and handover and strengthens `P4-10-drop-rests-on-a-published-root` (1).
- [Register observation](rust/crates/reclaim-ledger/src/collection/register.rs) is checked in `segment_collection`.
  The production lookup scans only covered entries and stops at the first exact position and catalog, even on a seal mismatch.
  For any register, some digest is admissible for an identity exactly when that identity occurs in coverage.
  Under all image queries the distinguishable answers are absence, unrestricted publication and each particular sealed digest.
  `RegisteredEntry::realizable` characterizes the valid individual entries by the existence of well-formed replay evidence.
  This does not imply a common reachable history for an arbitrary collection of those entries.
  `writer_probe` applies the actual fresh writer edit and image lookup. `writer_residual` identifies the exact observations these probes distinguish.
  `writer_equivalence` proves that histories agreeing on all probes preserve every ordered field and the reply on retry, even if the historical visibility times differ.
  `independent_writers` runs the production edit twice from one register over two such histories, with neither writer seeing the other's result.
  The epoch, replies, winners and pending holds are equal. A register stores winners by position and holds by position, then catalog, so equal sets are equal lists.
  Both writers receive the same epoch, uploads and required positions. Within one tenure `edit_roots` borrows these inputs once and reuses them on every retry.
  Two successors never share an epoch, because each holds the head version its own seal installed. `rival_takeovers` therefore gives them different epochs, uploads and required positions.
  Both resume the installed seals of the shared register. The later epoch then stores the same register and returns the same reply, whether or not the earlier one landed first. If the later one landed first, the earlier one is fenced.
  The theorem takes equal image observations and an epoch above the shared register.
  Production forms the epoch only from a head this writer's own seal installed (`AppendAuthority`), and takes uploads and required positions from one captured opening (`WriterRoots`). Neither derivation is proved.
  The newest upload comes from the applied log prefix. The staged upload is local and absent on every path except `register_pending`.
  Required positions come from the retained log floor and the segment chain of the seat, so writers that observe different trims can ask for different positions.
  Native object selection, I/O, publication ordering and retirement calls still require refinement.
- [Register codec](rust/crates/reclaim-ledger/src/collection/codec.rs) writes format 7, the write identity and the register fields in one fixed binary layout.
  `RootRegister::injective` shows that two stored forms are equal exactly when their write identities, epochs, winners and holds are equal.
  `from_bytes` accepts exactly the outputs of `to_bytes`. `stored_register` decodes what was encoded and `canonical_register` encodes again to the same bytes.
  Each edit draws its own write identity, so two writers proposing equal fields store different bytes.
  The nil write identity and an invalid register are refused after the bytes are read. Conversion between `Uuid` and its sixteen bytes is external.
- [Register readback](rust/crates/reclaim-ledger/src/collection/readback.rs) recognises a lost write by its exact stored bytes.
  `register_readback` proves the answer is `Landed` exactly when the key holds this register under this write identity, after any interleaving of other edits. Its write then took effect over the predecessor it was computed from.
  A different register is never credited, even under a reused write identity. An equal register under another identity is not credited either.
  `losing_writer` repeats the edit over the stored register of the winner. Equal image observations and equal inputs leave every field unchanged and return the reply of the winner, so no second write is sent.
  Two assumptions are named in the harness. `conditional_write` states that the object store changes the key only over the exact predecessor and installs exactly the bytes sent. `other_write` states that no other edit reuses this write identity.
  The async loop, the provider tag comparison and later delivery of a send still in flight remain external.
- [Writer selection](rust/crates/reclaim-ledger/src/collection/winners.rs) merges the stored register and the replay by position in one pass.
  A delayed same-epoch register wins each tie. On takeover only its sealed observations precede replay.
  Among explicit position lists that preserve requested presence and the greatest cut, the result has minimum length.
  [Writer holds](rust/crates/reclaim-ledger/src/collection/boundary.rs) retain exact pending rivals and discard stale epoch holds.
  The `writer_retry` composition validates both inputs, writes a register, reopens the checkpoint with those seals and proves the repeated edit leaves the reply and all ordered register fields unchanged.
  The sorted storage order, its merge and its validation are not yet run through Verus.
  The source of requested positions, decoding and tagged persistence still require refinement.
- files: `rust/crates/fold-persisted/src/durable_roots/publication.rs` (`PublishedCheckpoint::{of, newest_in, carried}`, `put_root`), `rust/crates/fold-persisted/src/durable_roots.rs` (`RootNamed::Publication`, `select_image`, `carried_checkpoint`), `rust/crates/writer/src/pipeline/flush.rs` (`SegmentScan::prepare`, `drop_prepared_segments`, `complete_cut`, `publish_catalog`), `rust/crates/writer/src/pipeline/fork.rs` (`local_retained_root_covering`), `rust/crates/writer/src/pipeline/seat.rs` (`SeatLifecycle::roll`), `rust/crates/writer/src/pipeline/writer/recovery.rs` (`RollSegment`), `rust/crates/writer/src/recovery.rs` (`Withdrawn::reseal`), `rust/crates/reclaim-ledger/src/collection.rs` (`RootRegister::root_published`, `root_register_at`).
- A root is `(db, through, chain, publication, rootBytes)`.
  `Written r`, `Certified r` and `Published db r` are separate predicates.
  `Published db r` requires `(r.through, r.publication.root)` in the register's covered entries.
  A seal additionally requires `digest r.rootBytes` to equal the retained object digest.
  Pending holds supply no authorization.
- obligation:
  1. **Soundness.** `of db p = some c → Published db r ∧ Written r ∧ r.publication = p ∧ c.root = digest r.rootBytes ∧ c.through = p.through ∧ c.db.db = db`, at the register read, for the `r` whose object was selected. `Certified r` is not a conclusion: it follows from the producer (`put_root` accepts only the writer's own checkpoint) or from `Checkpoint::verify`, which Logkeeper runs on every use.
  2. **Handover.** `newest_in db s = some c → Published db r ∧ c.root = digest r.rootBytes ∧ c.genesis.id = s`.
     A sealed registration additionally binds the whole image.
     In its absence the register distinguishes only the position and catalog digest.
  3. **Use.** Every checkpoint passed to `Writer::reseal` by `SeatLifecycle::roll`, `RollSegment` and `Withdrawn::reseal`, and every coverage passed to `drop_covered` by `drop_prepared_segments`, is the image of a `PublishedCheckpoint`.
  4. **Order.** On every path that publishes and then drops, the ordinary log path needs the root object, `RootPublish` append, erase coverage, `RootCovered`, register promotion and drop in order. A crash after any prefix yields `none` or evidence for an earlier published root.
  5. **Replay.** A register write at epoch `e` refuses when the register holds an epoch above `e`, so a late writer cannot promote a root its successor superseded.
- non-implications to keep as separating histories: `Written ∧ Certified ∧ ¬Published` (an erase overtakes the root at 7; the published root is at 4); `Published r ∧ ¬Published r'` with `r.through = r'.through` (an overtaken twin under another publication).
- premises: `StoredObject.ImmutablePublication`; the register is fenced by writer epoch; a registered root's object is never collected (`rank_root_objects`, `protected_roots`).
- `Won::failover` may open the newest listed object.
  The register update through `RootRegister::for_writer` protects a staged image separately from the replayed winners.
  Prove promotion from the recovered log or installed seal against the erase ledgers.
- A declared loss takes its durable point only from a root the register publishes or a live fork edge admitted (`durable_roots::newest_owned_checkpoint`). Failover may open an unpublished certified root, but only as a replay base under the records above it.
- `segment_collection::publication_restart` checks the production publication list across trim, checkpoint selection and replay.
  At every image cut from the opening onward the same references pass the recovered publication guard.
  This also proves a unique shortest ordered list for those queries.
- `segment_collection::checkpoint_projection` checks the production checkpoint constructor, reopening and refreezing at the same cut with fewer required positions.
  Selection visits the earlier history entries or ordered request keys, whichever list is shorter. A later log control cannot contribute evidence at the cut.
  Among ordered coverage lists answering the newest visible basis and every requested position with exact evidence, the projection is uniquely shortest by entry count.
  `widening_witness` constructs two histories whose narrow checkpoints coincide while a new lookup at position one distinguishes their first catalogs.
  The caller supplies well-formed ordered indexes and request sets. Deriving those sets from retained segments and the erasure ledger remains separate work.
- `segment_collection::successor_coverage` checks frozen coverage and replays a competing control across an installed predecessor.
  It preserves the exact installed seal and every other covered position. Trimming retains every basis from the opening onward and at least the newest available one.
  The choice of required positions, authority for the installation and log delivery still require composition.
- `segment_collection::registered_recovery` opens the frozen checkpoint, validates the register, then applies the actual takeover loop twice.
  At each physical cut a published object constraint replaces the prior observation. All other evidence and the publication sequence stay unchanged.
  An inclusion lemma common to the publication and coverage indexes turns pointwise equality into equality of the ordered sequences.
- `segment_collection::recovery_residual` compares arbitrary decoded registers on rejection and complete recovered history.
  Equality on the empty checkpoint at zero is necessary and sufficient for equality on every checkpoint and cut.
  All invalid registers reject. Two valid registers agree exactly when their installed positions, catalog digests and complete object digests agree.
  The input checkpoint and register vary independently. This claim excludes validation cost, epoch fencing, retention observations and physical reachability.
- `segment_collection::boundary_retry` stages the proposed identity, promotes its sealed image, retries after a lost reply and checks a reader's object.
  A competing covered catalog keeps its original image constraint and the losing upload remains pending.
  The proof checks arbitrary decoded entries using the production validator. The staged and promoted registers also pass.
  The two validation sets hold exactly eight bytes per covered position and forty per pending identity on valid input, excluding tree allocation overhead.
  The production constructor checks the offered database id, physical cut, masking frontier, successor space and nonempty object against the selected root.
  A rejected offer leaves the prior staging decision intact. The retry sees the same installed register.
- `segment_collection::installed_checkpoint` composes that constructor with validation, epoch fencing, the park or wake edit and a reader's candidate.
  A park replaces all holds. A wake keeps an incumbent's exact object constraint.
  The Logkeeper header fields for the feed key and writer node are opaque in this proof and neither is read.
  Authenticating evidence, binding the catalog to the fetched object, envelope decoding, CAS delivery and intervening edits remain open.
- mutation-controls (to register, not run): return `some` for a pending root in `of` (fails `a_drop_rests_on_the_published_root_not_a_newer_unpublished_one`); match by catalog digest instead of the publication in `of` (an overtaken twin answers, same test); hand over `newest_checkpoint` in `roll` (fails `a_self_roll_after_an_uncommitted_catalog_only_root_retires_its_segment`); drop before the register promotes the root (coverage is `none` and the segment stays, `an_idle_self_roll_publishes_its_empty_boundary_root_and_retires_the_old_segment_at_once`).
- maps-to: `spec/reclamation.allium` `SegmentRetirement.DropRestsOnAPublishedRoot`; Logkeeper CONTRACT §4 "Certified is not published".
- [Seat roll](verification/rtdb/shells/seat-roll.json) guards the `PublishedCheckpoint::newest_in` call.
  [Retained trust](verification/rtdb/shells/retained-trust-predecessor.json) guards loading and rechecking the same observed publication.
  Neither shell was executed for this change.
- The remaining mathematical obligations belong in `RTDB.Reclaim` beside `P4-10-drop-rests-on-a-published-root`.

## P5-03-tenure-binding A held seat answers only for its own tenure, and a self-seal reopens inside it

- status: todo
- note: Phase 5 lane 03 (authority and tenure), 13 C03-1 to C03-5. Source only; nothing was compiled, tested, proved or checked. No Logkeeper change and no pin move.
- files: `rust/crates/writer/src/pipeline/seat.rs` (`SeatLifecycle::{open_writer, open_writer_with_grant}`, `SeatOpened`), `rust/crates/writer/src/recovery.rs` (`Won`, `Withdrawn::reseal`), `rust/crates/cell/src/residency.rs` (`Seated::writer_epoch`), `rust/crates/cell/src/lifecycle/seats.rs` (`Seats::{in_tenure, hygiene}`), `rust/crates/cell/src/lifecycle/seats/wake.rs` (`seat_from`, `roll`), `rust/crates/cell/src/lifecycle/acts/wake.rs` (`wake_locked`, `release_stale`), `rust/crates/cell/src/agent/residency.rs` (`held_verdict`, `serving`, `accept`), `rust/crates/log/src/scoped_head.rs` (`roll_epoch`, unchanged).
- obligation:
  1. **Tenure identity.** Over the scoped register, let `e(h)` be the writer epoch recorded with head `h`. For consecutive Hot heads `h`, `h'` of one database: if the envelope rolls from `h`'s segment under `h`'s writer then `e(h') = e(h)`, else if `h'` was sealed then `e(h') = version(h') > e(h)`; an annex-only write keeps `e`. So two Hot heads with one epoch are joined by rolls, each sent by the capability of its exact predecessor segment.
  2. **Reopen.** For every `Withdrawn::reseal` that answers `Won w`, if no later seal moved the head then `open_writer w` passes its head check and the writer's epoch is `e` of the withdrawn writer's head. The former check, `e(h) = version(h)`, is false of every self-seal, so it refused each of them `rtdb/no-writer`.
  3. **No accept across tenures.** If `held_verdict` answers `Accept {writer_epoch = e}` with a hold of seat `s`, then `s.writer_epoch = e` and some head read after the hold began was Hot, named this node and recorded `e`.
  4. **Progress.** A held seat whose epoch differs from the head's is released within one turn of the first request or wake that observes it, and that request goes on from the head. The release never drops a seat whose tenure the head names, since `hygiene` reads the head again under the turn that every seat and roll takes.
- refinement map: `Seated.writer_epoch` is the tenure and the placement (`AttachmentGeneration.writer_epoch`). No seat or placement carries a head version since Phase 6; `Won.version` only names the head the writer opens on.
- maps-to: `spec/log.allium` `HeldSeatAnswersOnlyForItsTenure`, `UnknownAppendResealsInPlace`, `SegmentFenceRejectsStaleEpoch`.
- negative controls (to register, not run): (a) in `open_writer` restore `&& observed.writer_epoch == won.version.0`: fails `a_fenced_self_seal_reopens_under_the_epoch_the_register_keeps`; (b) in `open_writer` drop the segment comparison: fails `a_writer_appends_nothing_until_the_head_names_its_segment`; (c) in `Seats::in_tenure` drop the epoch comparison: fails `a_wake_never_accepts_over_a_held_seat_of_an_earlier_tenure_of_its_node`; (d) set the epoch from `won.version` in `open_writer`: fails the first test at its role assertion.
- regression sources (authored, not run): `writer::pipeline::tests::seated::{a_fenced_self_seal_reopens_under_the_epoch_the_register_keeps, a_writer_appends_nothing_until_the_head_names_its_segment}`, `host` `cell::a_wake_never_accepts_over_a_held_seat_of_an_earlier_tenure_of_its_node`.
- shell re-pointing (proof owner; the source no longer matches): `verification/rtdb/shells/multi-replay.json`, "a writer observes its exact won head before opening": drop `\\s+\\&\\&\\s+observed\\.writer_epoch\\s+==\\s+won\\.version\\.0`; `verification/rtdb/shell_tests/writer.py:2095` mutates that comparison and must mutate the segment comparison instead.
- Verify (shared build core): `cargo test --locked -p rtdb-writer pipeline::tests::seated`, `cargo test --locked -p rtdb-cell`, `cargo test --locked -p rtdb-host --test cell a_wake_never_accepts_over_a_held_seat`, then the shell gate after re-pointing.

## P5-03-due-rank No exact report of a tenure outranks the reports its writer makes later

- status: todo
- note: Phase 5 lane 03 (authority and tenure). Source only; nothing was compiled, tested, proved or checked.
- files: `rust/crates/writer/src/due.rs` (`ReportPosition`, `DueSet::apply_report`), `rust/crates/writer/src/pipeline/{erasure.rs (due_report), seat.rs (open_writer_with_grant)}`, `rust/crates/cell/src/lifecycle/acts/{wake.rs (report_seat), suspension.rs (report_resume)}`.
- obligation: for a tenure of epoch `e`, the open's report, the seat report, the resume report and every later report of its writer are `Sealed` at `head_version = e`, so they order by log position alone. The former resume report stood at `e + 1`, so `apply_report` answered `Ignored` for every report the resumed writer made until a later seal of the head: an erase committed in that tenure armed no due through its report. Every report of a later tenure, and of the park that ends this one, has a greater `head_version`.
- covers: a `Cover` reported for a park that then does not seal outranked the tenure's later exact reports until Phase 6. It now joins the stored set and keeps the stored position (`P6-04-cover-keeps-its-rank`). The effect was a stale record only: invitations are armed before the record and the record's one reader is its own update, so no due was missed by it.
- maps-to: `spec/control-plane.allium` `ReportArmsInvitationsBeforeRecord`.
- negative control (to register, not run): report `completed.completion_version` in `report_resume`: fails `resume_reopens_the_keeper_seat_after_losing_its_installation_reply`.
- regression source (authored, not run): `cell::lifecycle::acts::tests::resume_reopens_the_keeper_seat_after_losing_its_installation_reply` (`exact:v23`).
- Verify (shared build core): `cargo test --locked -p rtdb-cell lifecycle::acts::tests`.

## P5-07-local-selector-incarnation A reassigned local name reaches nothing its predecessor held

- status: todo
- note: Phase 5 lane 07, 13 N-L2, C07-1 to C07-3 and C07-5. Source only; nothing was proved, run or checked.
- files: `rust/crates/domain/src/tenant.rs` (`AccountIncarnation`, `TenantSelector::{Local, from_member, member_in}`, `TenantMember::Local`, `TenantSelectors::{admits, for_local}`), `rust/crates/domain/src/admission.rs` (`PermitOrigin::Development`), `rust/crates/auth/src/lib.rs` (`account_member`, `Principal::{tenant_member, stable_actor, configured_provenance}`, `AuthConfig::{policy_digest, account_policy}`), `rust/crates/trust/src/actor.rs` (`actor_fields`), `rust/crates/trust/src/authorization/reaction.rs` (`authorize_keyed_reaction`), and the codecs `trust/src/copy_publication.rs`, `keys/src/family_head/recovery/image.rs`, `wire/src/admission.rs`, `adapter-server/src/protocol/decode/cell.rs`.
- model: a local actor is `(realm, name, incarnation)`. `rotate` changes a password and nothing else; `reassign` replaces `(name, i1)` by `(name, i2)` with `i1 != i2`. `member(p) = None` when the principal has no incarnation.
- obligation:
  1. **Audience.** For every birth audience `A` holding `(c, n, i1)` and no other selector of `n`, `admits(A, c, member(p))` is true for every `rotate`d principal of `(n, i1)` and false for `(n, i2)`, for a name without an incarnation, and in every cell other than `c` (a rebuilt cell included, since `rebased` keeps a local selector's realm).
  2. **Derived structures.** `actor_fields` is injective on selectors (type tag, length-prefixed texts, 16 fixed bytes last), so under collision resistance `digest(purpose, (c, n, i1)) != digest(purpose, (c, n, i2))` for every purpose. The fence lineage actor, the birth-binding owner, the F2 candidate, the terminal revocation and the configured grant id of `i2` are therefore none of `i1`'s.
  3. **Stale permit.** For a permit recorded with `Configured` or `Development` origin `(c, n, i1)`, `covers_write` under any recorded configuration that lists `n` at `i2` is false whatever `i2`'s grants, so `authorize_keyed_reaction` answers `Revoked` at or after the admitting position and `Lagging` before it, never `Admitted`.
  4. **In flight.** A configured decision holds only while the node's `policy_digest` equals the recorded revision. `policy_digest` is injective on the set of `(realm, name, incarnation)`, so the revision that records the reassignment refuses every node still holding `i1`, and a node holding `i2` proves only `i2`.
  5. **Encodings.** Every decoder of a local selector is a partial inverse of its encoder and is undefined without exactly 16 incarnation bytes. No decoder result equals a selector of another incarnation.
  6. **Grants.** `policy_digest` is defined only if every granted name is listed, so on a cell no grant exists that the next holder of an unlisted name could take.
- premises: `StablePrincipal` (an operator never gives an existing incarnation to another person); nil belongs to the root account; SHA-256 collision resistance; the grant-root stream serializes configured-policy revisions.
- maps-to: `spec/trust.allium` N-L2 lines and `StablePrincipal`; `spec/rtdb.allium` `KeyedRetryOnce`.
- mutation-controls (to register, not run): drop the incarnation comparison from `account_policy` (law 3 fails); drop it from `actor_fields` (law 2 fails); have `account_member` return `ROOT` for a missing incarnation (law 1 fails for the trusted unlisted name); accept a three-element local selector in either CBOR decoder, or an empty `incarnation` in either protobuf decoder (law 5 fails); skip the unlisted-name refusal in `policy_digest` (law 6 fails).
- paired positive controls: each law must also admit the password-rotated holder, so a model that refuses everyone fails.
- regression sources (authored, not run): `domain` `tenant::tests::{a_reassigned_local_name_leaves_its_predecessors_audience, a_local_selector_round_trips_its_incarnation_and_one_without_it_is_refused}`; `auth` `tests::{a_reassigned_local_name_is_another_actor_and_a_password_change_is_not, a_local_account_without_an_incarnation_is_no_tenant_member, the_configured_policy_digest_names_every_grant_and_nothing_else, a_recorded_policy_withdraws_only_write_coverage_and_refuses_an_unrecorded_preimage}`; `trust` `actor::tests`, `receipt_namespace::f2::tests`; `wire` `admission::tests::actor_preserves_issuer_bytes_and_refuses_foreign_local_realms`; `cell-records` `records::principal_receipt_births::tests::a_reassigned_name_neither_reads_nor_occupies_its_predecessors_binding`; `host` `config::authentication::installation_tests`.
- shell re-pointing (proof owner; the source no longer matches these checks):
  - `verification/rtdb/shells/authz-receipt-f2.json`, "the account encoding distinguishes local realm and exact OIDC issuer": the local arm is `TenantSelector::Local { realm, subject, incarnation }` and ends with `hash.update(incarnation.as_bytes());`.
  - `verification/rtdb/shells/submit-reader-scope.json`, "a sealed read-only permit cannot produce the database write projection": `TenantMember::Local(_)` is `TenantMember::Local { .. }`.
  - `verification/rtdb/shells/authz-write-admission-evidence.json`, "proved and named origins keep their own authority evidence": the development arm binds `{ realm, name, incarnation, rule }`.
  - `verification/rtdb/shells/authz-receipt-birth.json`, the private binding format is `"principal-receipt-birth", 4`, with its mutant in `shell_tests/control_plane.py`.
  - `verification/rtdb/shells/authz-deny-by-default.json`, "genesis requires one creator and dispatches its checked grant", with its mutant in `shell_tests/trust.py`: `GenesisCreator::Granted` holds one `subject` and `incarnation`, so the length check and `creator()` are gone and `audience` calls `TenantSelectors::for_local` with both.
  - `verification/rtdb/shell_tests/trust.py`, the mutant that builds `TenantMember::Local(principal.user_id()?)` needs the new shape.
- generated prerequisite: `tools/crate-graph/persisted-names.json` gains `rtdb.admission.v1.Local.incarnation=3` and `rtdb.cell.v1.IdentitySelector.Local.incarnation=3` (regenerate; not hand-edited).
- Verify: `cargo test --locked -p rtdb-domain --lib tenant`, `cargo test --locked -p rtdb-auth`, `cargo test --locked -p rtdb-trust --lib`, `cargo test --locked -p rtdb-wire --lib admission`, `cargo test --locked -p rtdb-cell-records --lib`, `cargo test --locked -p rtdb-keys --lib family_head::recovery`, then `cargo check --locked --workspace --all-targets`.

## P5-05-ancestry-least-cut One ancestry walk decides every shared prefix

- status: todo
- note: Phase 5 lane 05. Source only; nothing was proved, run or checked.
- files: `rust/crates/lineage/src/lineage.rs` (`Ancestry`, `Inherited`), `rust/crates/fold-persisted/src/meta/fold_meta.rs` (`shared_ancestor_through`, `inheriting_losses`), `rust/crates/erasure/src/passes/erasure/plan.rs` (`SourceCuts::read`).
- model: births are a partial map `parent : Db -> Option (Db x Cut)`, acyclic. A version of database `d` is inherited from its parent iff it is at or below the birth cut, otherwise `d` wrote it.
- obligation:
  1. `Ancestry::of(d)` yields `(a, c)` exactly when `a` is a strict ancestor of `d`, with `c` the minimum cut on the path, and `d` and `a` hold the same version at `v` for every `v <= c`.
  2. Above `c` the two lines share no version: equal positions name different versions.
  3. `shared_ancestor_through(a) = some c` in the folded ancestry of `d` agrees with (1) for every `a`, including each lost database that never flushed. A regional replacement has no folded ancestor in its Cell; its unflushed successors list it (`P6-07-imported-loss-ancestry`).
  4. The walk refuses a cyclic map and answers no prefix for it.
- refinement map: `parent d` is `lineage/<d>/manifest` `born_of` (`database`, `source_through`); the folded list is `Lineage::ancestors`.
- maps-to: `spec/history.allium` lineage birth lines.
- negative controls: answer the last cut crossed in place of the least (founder forked at 5, then the child at 12: the grandchild would share the founder through 12, must fail); list a lost database with the fork parent's root position in place of the selected cut (a capped fork, must fail).
- regression source (unrun): `lineage::tests::{an_ancestry_shares_each_line_only_through_the_least_cut_it_crossed, an_ancestry_refuses_a_parent_cycle}`.
- Verify: none yet.

## P5-05-unflushed-loss-erase-chain An acknowledged erase of a lost fork that never flushed still covers its successor

- status: todo
- note: Phase 5 lane 05. Source only; nothing was proved, run or checked.
- files: `rust/crates/lineage/src/lineage.rs` (`loss_links`, `through_losses`, `unflushed_losses`), `rust/crates/tx/src/replay.rs` (`Committed::from_cold`), `rust/crates/writer/src/pipeline/erasure/hold.rs` (`family_ancestors`).
- obligation: let `S` succeed `F` by declared loss, directly or through further losses of databases that never flushed. Then `F` is in the chain of `S` and of every descendant of `S`; every erase `F` acknowledged hides each version `S` inherited that the erase covers on `F`'s line; it hides no version `S` writes after its birth except by a unit closure or a whole-row boundary at or after that version's time; and a fence instance `F` issued gates `S`.
- paired histories: (a) `R` forks `F`, `F` erases an inherited row and is lost unflushed, `S` must not read the row; (b) the same with a sibling fork `G` of `R`, which must still read it; (c) `S` writes the row again, and that version is kept.
- premise: `F`'s ledger and manifest outlive `S`. `has_live_children` holds `F`'s disposal while `S` is linked.
- maps-to: `spec/erasure.allium` family masking lines; `spec/history.allium` lineage birth lines.
- negative controls: seed `loss_links` from the folded ancestors and the loss index alone, as before this task (history (a) must fail); omit `inheriting_losses` (an erase of exact versions and the fence gate must fail).
- regression source (unrun): `writer` `seated::an_unflushed_lost_forks_erase_still_hides_what_its_successor_inherits`, `lineage::tests::a_successor_reaches_every_loss_above_the_root_it_was_born_on`, `fork_child::tests::a_fork_inherits_through_the_lost_databases_that_never_flushed`.
- Verify: none yet.

## P5-05-loss-birth-handover A loss successor's birth reference takes over the catalog with no gap and no leaked edge

- status: todo
- note: Phase 5 lane 05. Source only; nothing was proved, run or checked. No regression source injects a release between the reference and the recheck.
- files: `rust/crates/fold-persisted/src/durable_roots.rs` (`put_birth_root`, `registered_inherited_loss`, `put_unflushed_loss_successor`), `rust/crates/writer/src/pipeline/fork.rs` (`fork_lost`).
- obligation:
  1. Safety: if the birth object of `S`, the successor of an unflushed `F`, exists, then at every instant since `F`'s birth the catalog `S` reads was named by `F`'s or `S`'s registered birth reference.
  2. No leak: no step of an unflushed loss adds an edge to `F`'s fork parent. In every reachable state each open edge `(p, c)` has a closer: `c`'s adoption or disposal, the abort of its fork, or `p`'s release of a pinned fork.
- interleavings to cover: release of `F`'s reference before `S`'s is written, between that write and the recheck, and after the recheck; a crash after each write followed by a retry with another witnessed time; two attempts for one `S`, where the second stalls before its recheck until `S` is rooted and `F` is released.
- maps-to: `spec/history.allium` registered birth lines; `spec/reclamation.allium` edge claims.
- negative controls: write the birth object before the recheck (safety must fail); decide the release of `S`'s reference from a birth object read before the recheck, or after a refusal that does not say `F` is unregistered (safety must fail); open the edge on `F`'s fork parent (no leak must fail: family hold capture is fenced and the parent's disposal never ends).
- known counterexamples to (2), repaired in source by Phase 6 lane 07: a crash in `fork_lost` between the pin and the birth of a successor never retried now leaves an armed due item; `restore_to` no longer keeps a fork. The release rule of this task is superseded by `P6-07-birth-admission`.
- regression source (unrun): `writer` `seated::{a_never_flushed_fork_childs_loss_successor_adopts_its_fork_root_basis_and_is_born_of_the_loss, fork_birth_open_and_unflushed_loss_require_the_registered_birth}`.
- Verify: none yet.

## P5-01-loss-freezes-effective No append of a lost segment becomes effective after the declaration

- status: todo
- note: Phase 5 lane 01. Source reading only; nothing was proved, run or checked. Proof implementation belongs to the RTDB proof owner.
- files: `verification/rtdb/RTDB/System/Assumptions/DeclaredLoss.lean` (`no_quorum_after_declared_loss`), Logkeeper `loss_freezes_appends`, `loss_no_commit_after`, `loss_freezes_effective` (`Ideal/Readable.lean`, Logkeeper `768bb04c`, never compiled and not in the current pin).
- defect: `no_quorum_after_declared_loss` bounds the members that respond at one instant. A commit counts admissions over time, so its conclusion does not exclude the adverse history below.
- obligation: Replace it with a statement over admissions. Let `admits k p t` say that member `k` admits position `p` at step `t`, and `effectiveAt p t` that a quorum has admitted `p` by `t`. Assume that after `declared` no named member admits (`LossAttestationSound`) and that every other member was fenced at or before `declared` (LK-10 `hev`). Then `∀ p t, effectiveAt p t → effectiveAt p declared`.
  This is `spec/rtdb.allium` `QuorumGoneAfterDeclaration`, and the image of Logkeeper `loss_freezes_effective`, which takes each member's evidence at an instant of its own. Prefer to derive it from that theorem under the loss image of `P4-11-loss-image`.
- exact statement, which replaces `no_quorum_after_declared_loss` and its inventory text in the same commit (no theorem consumes the old one):
  ```lean
  /-- A quorum has admitted `position` by step `at`. Members may have admitted it at different steps. -/
  def EffectiveAt {Keeper : Type} (budget : Nat) (members : List Keeper)
      (admits : Keeper → Nat → Nat → Prop) (position at : Nat) : Prop :=
    ∃ voters : Keeper → Bool, budget < members.countP voters ∧
      ∀ keeper ∈ members, voters keeper = true → ∃ step ≤ at, admits keeper position step

  theorem loss_freezes_effective {Keeper : Type} {budget : Nat} {members : List Keeper}
      {admits : Keeper → Nat → Nat → Prop} {named fenced : Keeper → Prop} {declared : Nat}
      (accounted : ∀ keeper ∈ members, named keeper ∨ fenced keeper)
      (silent : ∀ keeper ∈ members, named keeper →
        ∀ position step, declared < step → ¬ admits keeper position step)
      (refuses : ∀ keeper ∈ members, fenced keeper →
        ∀ position step, declared < step → ¬ admits keeper position step) :
      ∀ position at, EffectiveAt budget members admits position at →
        EffectiveAt budget members admits position declared
  ```
  `silent` is the external `LossAttestationSound` (X-4). `refuses` is fence permanence (LK-3) for a member fenced at or before `declared`. Keep the two apart: only the first is an assumption about the world.
  A member that is neither named nor fenced has no hypothesis, so its silence at one instant proves nothing. A single keeper is `budget = 0`, `members = [k]`, and the statement holds unchanged.
- not a conclusion: that the writer learns nothing after the declaration. An acknowledgement of a position effective before it may still arrive, and the position may lie above the lost end.
- separating histories, members `a`, `b`, `c`:
  - adverse: `a` admits 9; `a` and `b` stop for good; the evidence names both; `c` is neither named nor fenced; End is declared; `c` admits 9. At every instant at most one member responds, yet 9 becomes effective after End.
  - control: the same run with `c` fenced before End. `c` refuses 9.
- mutation-controls: drop the fenced hypothesis (the adverse history must satisfy the rest); state the conclusion over responders at one instant (the adverse history must satisfy it).
- maps-to: `spec/rtdb.allium` `LossDeclaration`, `DeclaredLoss`, `RetentionSafety`, `DefiniteOutcome`, Provider contract LK-10 and X-4.
- Verify: `lake build RTDB.System.Assumptions.DeclaredLoss` from `verification/rtdb`.

## P5-01-effective-appends The log premises range over effective appends

- status: todo
- note: Phase 5 lane 01. Source reading only; nothing was proved, run or checked.
- obligation: `LogSegment.PrefixDurable` and `FencedAppendExclusive` are images of `FencedLog` (`effective`, `acknowledged`, `appended_effective`, `cover_bounds_earlier`, `epochs_unique`, `definite_fence`) and of `P5-01-sealed-prefix-readable`. Show that a reachable `Ideal.Sys` satisfies both.
  - `PrefixDurable`: `effective_readable` before the seal, `sealed_prefix_readable` and `effective_is_history` after it, under fewer than a quorum of members ever `gone`.
  - `FencedAppendExclusive`: clause 1 is `Step.commit.hacc`; clause 2 is `effective_positions_unique`, which takes `base ≤ p` because every member of a new segment counts the inherited positions from its genesis; clause 3 is `quorum_fence_bounds_admitted` with `fenced_end = E`.
  - These theorems are in Logkeeper `Ideal/{Readable,QuorumFence}.lean` at `768bb04c`, written and never compiled.
- corrected: clause 3 said that no append of a fenced epoch becomes effective after the fence. `a` admits 9, `a` and `b` are fenced with end 9, and `c`, outside that quorum, admits 9: position 9 becomes effective after the fence. The run is lawful and the successor keeps 9, so the clause now bounds the position. `definite_fence` is not affected: it needs that no member admitted the attempt's first position before the quorum was fenced.
- mutation-control: state clause 3 with steps in place of positions. The run just named must refute it.
- mutation-control: quantify either premise over every append sent. The lawful run in which epoch 1 stores 5 at one keeper, is fenced, and epoch 2 commits 5 must refute it. A premise that run refutes makes every guarantee above it vacuous.
- deleted: `LogSegment.WitnessedTimeMonotonic`. No guarantee took it, and two keepers' witnessed times are not ordered. `InstantsStrictlyIncrease` is the writer's own clamp (`pipelined_decision_clamps_commit_time_to_speculative_head_after_keeper_clock_regression`, unexecuted here).
- maps-to: `spec/rtdb.allium` `LogAppend`, `LogSegment`, Provider contract refinement map and LK-8.
- Verify: with "FencedLog and TerminalLog from Logkeeper `Ideal.Sys`".

## P5-01-sealed-prefix-readable Replication, not certification, keeps a sealed prefix readable

- status: todo
- note: Phase 5 lane 01. Source reading only; nothing was proved, run or checked. The theorem belongs in Logkeeper `Ideal` (`RTDB-EXPORT` item 1); this task is its RTDB consumer.
- obligation: For a reachable `s` with `s.sealed S = some sr`, if fewer than a quorum of `S`'s members became `gone` since the seal's recovery round began and `S` is not dropped, some member that is not gone holds every position at or below `sr.E` with the writer's record. The hypothesis it needs is `Step.sealTo.hrep`.
  Logkeeper states it as `sealed_prefix_readable` and `sealed_prefix_is_history` in `Ideal/Readable.lean` (`768bb04c`, never compiled, task `READABLE-PREFIX`). This task consumes them after the pin moves and a Logkeeper build checks them.
- corrected: the losses were counted from the seal. `a` and `b` answer the round at `E`, `b` loses its disk, the CAS wins, then `a` is lost. Only one member was lost since the seal, and `E` is unreadable.
- separating histories: certified and not replicated, `E` held by one fenced member that is then wiped (all agreement theorems hold, the position is unreadable); replicated and not certified, a quorum holds through `E'` while a committed position lies above `E'` (readable, and an acknowledged record is lost).
- maps-to: `spec/rtdb.allium` LK-6r, `PrefixDurable`; consumers `ExactRecovery`, `DurableAcknowledgement`.
- Verify: none yet.

## P5-04-loss-judges-the-lost-segment A declared loss is admitted over the members of the segment it ends

- status: todo
- note: Phase 5 lane 04. Source reading only; nothing was proved, run or checked.
- files: `rust/crates/cell/src/decide.rs` `loss`, `sealed_by_quorum`, `LossEvidence::is_complete`; `rust/crates/cell/src/lifecycle/seats/loss.rs` `admit_loss`, `declare_lost`; `rust/crates/cell/src/lifecycle/acts/terminal.rs` `declare_lost`.
- obligation: let `cov N M R` be Logkeeper `covers_with_replication`, `M` the hot segment's members and `P` its sealed predecessor's. (1) `loss = Declare <-> cov N M R` for a Hot head, whatever `P` is. (2) `loss = SealedOnward <-> not cov N M R and cov N P R`. (3) Any other evidence is refused. (4) The act waits, births and seals only after `Declare` at the head version it read, so a refusal of the evidence has no effect. (5) No count of members appears outside `R`.
- separating histories: `M = P = {a, b, c}`, `a` and `b` destroyed after the roll, `N = {a, b}`: the loss is real and must be admitted. `R = LocalSingleKeeper`, `M = P = {a}`, `N = {a}`: the same at every segment after the first. `M = {d, e, f}`, `P = {a, b, c}`, `N = {a, b}`: `SealedOnward`. `N = {a, d}` there: refused.
- liveness note, not a safety conclusion: with `M = P` and live keepers, stale evidence passes (1), and the seal fences the hot segment before it refuses. `QuorumGoneAfterDeclaration` is not involved, because nothing is declared. The next wake fails the segment over.
- negative controls: judge `P` before `M` (the first two histories must be refused); replace `cov` by `|N| >= 2` (the single keeper must be refused, and `N = {a, d}` admitted); move `admit_loss` after the birth ((4) must fail).
- supersedes: "at least two named members" in the `LossAttestationSound` task above. The threshold is `members - quorum + 1` of `R`.
- maps-to: `spec/log.allium` `DeclaredLossRestsOnItsCertificate`; `spec/control-plane.allium` `DeclareLostWaitsQuietWindowAndCleansUpOnNotLost`; `spec/rtdb.allium` LK-10; Logkeeper `LOSS-EVIDENCE`.
- regression source (unrun): `cell` `decide::tests::{a_loss_is_judged_over_the_hot_segment_before_its_predecessor, a_loss_needs_distinct_named_members_confirmed_terminated}`; `tests/declared_loss.rs` `an_unproven_loss_is_refused_before_it_waits_or_births`.
- Verify: none yet.

## P6-08-bounded-identity-reclaims-its-row A key that shows its horizon needs no row once the witnessed bound reached it

- status: todo
- The [typed ledger proof](verification/verus/retry_identity/proof.rs) covers binding, derivation and the expiry decision under a nondecreasing witnessed floor.
  The ledger now retains all 32 digest bytes under an explicit class prefix.
  The checked fresh decision uses the stronger bound, an inclusive cap and an exclusive horizon.
  The original deadline survives lookup at every stronger folded witness, independently of the fresh sample.
  Reclamation now opens the visible key before using the horizon column.
  A different column is an error. For a redacted row the key is gone, so the proof requires faithful preservation of the column.
  The checked in-place loop returns exactly the ordered surviving rows. Any sequence of earlier rewrites at covered bounds gives the same result as one final rewrite.
  For every nonnegative planning floor, a singleton row with that deadline witnesses loss at any lower restored floor.
  [ReceiptReclamation](verification/rtdb/RTDB/System/Multi/ReceiptReclamation.lean) proves the exact condition for arbitrary row deletion and an independent requirement to preserve the ordered predecessor.
  From a complete installed image after trim, it handles any interleaving of covered partial rewrites and further records, including producer validity, a single decision per slot, the original operations and the next turn.
  Verus checks the production `HeadWitness` fold and checkpoint word. Reopening after every frame preserves exactly the maximum and every resulting expiry.
  The root now binds the witness together with the cut, lineage and erasure sections. The codec, root authenticity and caller obligations remain separate.
- note: Phase 6 lane 08. Narrows `P5-08-receipt-row-is-evidence`: its laws 1 and 3 and its storage bound (b) now hold for a key whose horizon the witnessed bound has not reached, and for every perpetual key.
- files: `rust/crates/value/src/retry_identity.rs`; `rust/crates/tx/src/ledger.rs` (`admit_key`, `expired_key`); `rust/crates/tx/src/transact/receipts.rs` (`find_receipt_at`, `Retained::Expired`); `rust/crates/tx/src/transact/decide.rs`; `rust/crates/maintenance/src/job.rs` (`CompactionJob::retry_floor`, `plan_catalog_tables`); `rust/crates/maintenance/src/merge.rs` (`masked_page`); `rust/crates/fold-persisted/src/history.rs` (`IndexHead::witness`); `rust/crates/cell-records/src/records/principal_receipt_births.rs`; `rust/crates/host/src/key_births.rs`.
- state: a key is a canonical byte string as defined in P7-05. A bounded key has its horizon in the low 63 bits of its first eight bytes. A perpetual key has no horizon. A line is a list of frames, each with a witnessed bound `w`; `W` of a head is the maximum over the frames it folds and the bound its birth or restore inherited. `Row k q` is a receipt row. `rewrite f F` is a compaction planned at a root with `W = f`.
- obligation:
  1. **Binding.** `horizon (bounded h n) = some h`, `bounded` is injective on `(h, n)`, and `horizon (perpetual b) = none`. So two requests with equal keys have equal horizons.
  2. **Derivation.** `horizon (derived k d) = horizon k`, and `derived` is injective on `(horizon k, d)` for a nonzero digest.
  3. **Monotone bound.** `W` never falls along commit, control entry, reopen and in-place restore. A fork child, a declared-loss successor and an imported birth start with `W` at least that of the root whose catalog they adopt.
  4. **Floor.** `rewrite f` drops `Row k q` only if `horizon k = some h` and `h <= f`. Every head that can read its output folds the planning root or a later one, so `W >= f` there.
  5. **Answer without the row.** If `horizon k = some h` and `h <= W` then lookup, admission, join and `TxStatus` answer `KeyExpired` with prior use unknown, as a function of `k` and `W` alone. The answer is the same for a present, an undone, a redacted, a dropped and a never recorded row.
  6. **At most once.** For every key, at most one effect is recorded on a line and on every line born from it at a cut at or above that effect, under any interleaving of 3, `rewrite` and retry. `KeyedRetryOnce` keeps its statement with `not_after` read from the key.
  7. **Unknown stays unknown.** `KeyExpired` reports prior use absent only when the decision has read the row's absence at a head with `W < h`, so the refusal came from the fresh sample.
  8. **Rebinding.** A Control birth binding is never deleted, so a key bound to one birth is never admitted at another, and an expired one is refused by the original birth.
  9. **Space.** At a head with bound `W` whose files were all rewritten at a floor `f`, the live receipt rows are those of perpetual keys, redacted rows with no preserved horizon, and bounded keys with `h > f`. Admission gives `h <= w0 + cap`, so the bounded part is at most the keys admitted since `f - cap`.
- premises: `KeeperTime` (a witnessed lower bound is at or below true time, and only a quorum attests it); iid keying is injective on `(anchor, namespace, key)`; SHA-256 collision resistance for `derived`; a caller keeps one key for one logical operation.
- refinement map: `horizon` to `retry_identity::horizon`; `W` to `DbHead::witnessed_lo`; `f` to `CompactionJob::retry_floor`; the absent-or-expired answer to `Retained::Expired` and `ledger::expired_key`; the clock-unaware drop to `retry_identity::expired` after `live::receipt_horizon`.
- mutation-controls, each must fail: take the horizon from a request field (1, a later field re-opens a dropped key); use a digest as a key without `perpetual` (2, half of all digests read as a horizon); read the row before the key (5, dropped and kept rows answer differently); answer an expired lookup as a miss (6, the retry executes again); set `retry_floor` from a host clock or the planner's sample instead of the folded bound (4, a head below the floor finds no row); start a fork child with no bound (3, the child executes a key its parent used); drop a redacted row without a preserved and reached horizon (5); delete a binding past its horizon (8); `expired` with `>` in admission and `>=` in compaction (4 at `W = h`).
- separating histories: H1 use at `h = 2`, witness 3, compaction, retry. H2 the same, then a restore to a cut at 1, then a retry. H3 the same, then a fork at a cut at 1 from the compacted root, then a retry in the child. H4 a witness that lags true time past `h`: the row stays and the retry replays. H5 a retry of `h = 2` sent as `h = 9` is another key and executes: the caller broke its premise, and no host can tell.
- maps-to: `spec/transaction.allium` `RefuseExpiredKeyBeforeReadingItsReceipt`, `AnExpiredKeyDecidesNothing`; `spec/history.allium` `UndoneReceiptReadsAsRedacted`; `spec/control-plane.allium` receipt birth lines; `spec/rtdb.allium` `KeyedRetryOnce`.
- regression source (unrun): `value` `retry_identity::tests`; `tx` `ledger::tests`; `maintenance` `merge::tests::compaction_drops_only_the_receipts_whose_key_shows_a_horizon_the_witnessed_bound_reached`; `writer` `pipeline::tests::{a_bounded_key_replays_until_its_horizon_and_no_other_horizon_names_it, a_key_whose_receipt_compaction_dropped_stays_refused_through_reopen_fork_and_restore, a_bounded_key_refuses_a_window_too_long_without_clamping_and_a_horizon_already_reached}`; `typed-memory` `a_bounded_key_replays_until_the_witnessed_bound_reaches_its_horizon_and_is_refused_from_there_on`; `cell-records` `a_binding_outlives_its_keys_horizon_and_another_horizon_is_another_key`; `session` `txn::tests`, `key_births::tests`.
- shell re-pointing (proof owner; the source no longer matches these checks):
  - `window-pending.json`: the three laws on the original horizon have no subject left (`retained_retry_fingerprint` is gone, retries compare `request.fingerprint()`); the Native cutoff law becomes "the key alone carries the horizon"; `decide_request` destructures `Window` without `not_after`. Mutants in `shell_tests/writer.py` `test_native_retry_cutoff_mutants`.
  - `funded-clock-range.json`: `guarded(key.clone(), resolved.claim, ...)` and `window: Window::default()`. Mutants in `shell_tests/writer.py`.
  - `authz-receipt-birth.json`: `ReceiptBirth` has no horizon, the retirement law is replaced by "a binding is never deleted" (`WriteDiscipline::CreateOnly`, format 5), `bind` takes no cutoff. Mutants in `shell_tests/control_plane.py`.
  - `anchored-receipts.json`: the port conversion has no `not_after`. Mutants in `shell_tests/transaction.py`.
  - `group-commit.json`: `can_prepare_time` asks `retry_horizon()`, and `can_use_append_witness` takes the head.
- generated prerequisite: `tools/crate-graph/persisted-names.json` loses `rtdb.v1.TransactRequest.not_after_micros`, both `rtdb.tx` `not_after` fields and the two `rtdb.session.v1.ClientKey` fields, and gains `ClientKey.identity=3` (regenerate; not hand-edited).
- Verify: none yet (Lean home a new `RTDB.Core.RetryIdentity`).

## P5-08-receipt-row-is-evidence The receipt row answers for its key through every restore, rewrite and birth

- status: todo
- note: Phase 5 lane 08. Source reading only; nothing was proved, run or checked. Supersedes `P3-07-undone-receipt-evidence`, `P4-08-undone-set-authenticated` and `P4-08-undone-set-complete`.
- files: `rust/crates/fold-persisted/src/history/lineage.rs` (`undone_spans`, `heritable_undone`, `receipt_undone`, `receipt_cap`); `rust/crates/fold-persisted/src/meta/fold_meta.rs` (`inherited_file_cap`, `with_filtered_birth_census`); `rust/crates/fold-persisted/src/history/fork_child.rs` (`imported_birth`, `fork_child_at_root_with_valid_time`); `rust/crates/fold-persisted/src/head.rs` (`scan_tries`); `rust/crates/maintenance/src/job.rs` (`CompactionInput::from_file`); `rust/crates/writer/src/pipeline/fork.rs` and `fork/import.rs` (`Projection`); `rust/crates/tx/src/transact/receipts.rs` (`find_receipt_at`).
- state: a history line is a list of frames with positions. `Row k q t` is the receipt row of key `k` recorded at position `q` and time `t`. `R` is the list of restores `(p, m)` of the line, `p < m`, with no `p` strictly inside an earlier interval. `undone q := exists (p, m) in R, p < q < m`.
- obligation:
  1. **Survival.** If `Row k q t` was recorded on the line, then after any sequence of commits, restores, compactions and cap materializations the head holds a row for `k` with position `q` and time `t`, its body intact or redacted. `receipt_cap` returns no cap of a member of `R`, and returns every fork cap.
  2. **Judgment.** `receipt_undone q = undone q`, whichever links were evicted from the kept restores and through a snapshot round trip.
  3. **Answer.** `find_receipt_at k` is `None` iff no row for `k` was ever recorded on the line at or below the birth cuts it inherits through; it is `Redacted q t` if `undone q` or the body is redacted; else it is the body.
  4. **Births.** For a child born at cut `c` of a parent line with restores `R`: the child holds the row of `k` iff `q <= c`, and its answer equals the parent's answer at `c`. The same for a declared-loss successor and for a regional replacement. A filtered child holds no row and no interval.
  5. **No capture.** No receipt the child records itself has a position inside an inherited interval: each inherited marker is at or below the birth root's version, and the child's first version is above it.
  6. **Consequence.** A key decided at `q` records no second receipt or effect on the line or on any line born from it at a cut at or above `q`: `KeyedRetryOnce`, with `UndoneRecordsAnswerMayHaveApplied`.
  7. **Projection.** A regional replacement's rows of every other table equal the source's rows at the cut as the source reads them, so a row a restore undid is absent.
- storage bound: (a) the `Restored` record and the fold's lineage are independent of the number of receipts undone; the lineage grows by one interval for each restore and never shrinks. (b) The table holds one row for each key used. (c) Lower bound: let `A` answer "used or fresh" from a state of `b` bits with no error. For `n` keys used out of `N`, distinct used sets need distinct states, so `b >= log2 (N choose n)`. A digest alone, or a horizon that does not bind the key, therefore cannot replace the rows; a filter with false positives is sound only if its positive answer is a durable refusal.
- refinement map: model record `.intact pos` or `.redacted pos` of `RTDB.Core.Resolve` to the row and its operation; `applyRestore s cap` of `P4-11-receipt-undo-parity` to appending `(cap, m)` to `R` with the rows unchanged.
- premises: iid keying is injective on `(anchor, namespace, key)` within one lineage (keyed hash); compaction keeps the newest version of every row whose operation is a put or a redaction; `P2` of the marker chain (`RESTORE_CHAIN`) for the nesting of `R`; a root published through version `v` folds every marker at or below `v`.
- mutation-controls, each must fail: `inherited_file_cap` without its receipts arm (after compaction an undone key is absent and is decided again, against 1); `receipt_cap` that ignores every cap (a fork child answers a key its parent used above the cut, against 4); `find_receipt_at` without the judgment (an undone APPLIED is replayed, against 3); `receipt_undone` over the kept restores alone (the first of 65 restores is forgotten, against 2); either birth without `heritable_undone` (an undone row answers its body in the child, against 4); `<=` at either end of the interval (the receipt at the cap is refused, against 3); `imported_birth` that drops the source's caps before the projection (rows a restore undid return in the replacement, against 7); a filtered child that keeps the intervals (its own receipt at a low position answers as redacted, against 5).
- separating histories: H1 keys 1 to 3 at positions 4, 7, 12, restore to 5 at 10, restore to 3 at 13: all three are refused as unverifiable and a key at 2 replays. H2 use at 7, restore to 5 at 10, compaction, then a retry. H3 use at 7, restore to 5 at 10, then fork, loss or import, then a retry in the new database. H4 use at 7, restore, erase of its unit, and the reverse order. H5 the first of 65 restores.
- maps-to: `spec/history.allium` `UndoneReceiptReadsAsRedacted`, `RecordInPlaceRestore`; `spec/transaction.allium` restored-receipt lines; `spec/rtdb.allium` `KeyedRetryOnce`, `UndoneRecordsAnswerMayHaveApplied`.
- regression source (unrun): `fold-persisted` `history::restore` `a_chain_of_restores_judges_every_receipt_it_undid`, `an_evicted_restore_still_judges_its_receipts_undone`, `a_restore_caps_no_receipt_file_and_a_fork_still_does`; `history::fork_child` `every_birth_inherits_the_undone_intervals_of_its_history`; `history::snapshots` `lineage_round_trips_its_edge_caps_pins_restores_and_kept_names`; `writer` `pipeline::tests::adapter` `an_undone_key_stays_used_through_nested_restores_and_compaction`; `pipeline::fork::import` `a_replacement_of_a_restored_source_keeps_undone_rows_gone_and_undone_keys_used`; `typed-memory` `an_undone_receipt_answers_as_a_redacted_one`.
- Verify: none yet (Lean home a new `RTDB.Core.RestoreReceipts`).

## P6-11-commit-time-after-intake A commit's recorded time is at or after a keeper clock read since its request arrived

- status: todo
- note: Phase 6 lane 11. Source reading only; nothing was proved, run or checked. Consumer: Bijection B3, `Bijection.Laws.Adapter.effected_authorization_was_in_time` (`verification/lean/Bijection/Laws/Adapter/Cutoff.lean`), which takes obligations 1 and 2 as premises.
- why: a keeper signs a position and its time before the sync that makes it durable. No stamp of a commit bounds when that commit became durable. The time of a second commit, sent after the first was acknowledged, does.
- files: `rust/crates/log/src/time.rs` (`WitnessRounds::{enter, collect}`, `stamp_round`, `prepare_cohort`, `KeeperTime::consume`); `rust/crates/writer/src/pipeline/writer.rs` (`can_prepare_time`, `can_prepare_open_time`, `can_use_append_witness`); `rust/crates/writer/src/pipeline/writer/decisions.rs` (`GroupTime::acquire`, the `fits_before` branch); `rust/crates/writer/src/pipeline.rs` (`grant_at_floor`); `rust/crates/tx/src/system_time.rs` (`assign`, `TimeReq::Observed`); `rust/crates/log/src/segment_log.rs` (`segment_log::acknowledged` / `Acknowledges` over Logkeeper `Appended::verify`, replacing deleted `valid_append` in RTDB `0993b4c474` atop Logkeeper `6f177ee4`/`dc625a85`). Model beside `verification/rtdb/RTDB/Writer/AppendWitness.lean` (Bijection consumer `Bijection.Laws.Adapter.TemporalEvidence` landed at `57c91c38664` deriving `roundAfterArrival` and `storeAddsError`).
- definitions:
  ```lean
  /-- One member's answer to a stamp round: the instant it read its clock and the value it signed. -/
  structure Reading where
    member : Nat
    at_ : Int
    value : Int

  /-- What production supplies for one commit. `arrived` is the request's intake, `sent` the round's. -/
  structure StampedCommit where
    arrived : Int
    sent : Int
    readings : List Reading
    time : Int
  ```
- obligation:
  1. **Round after intake.** For a request whose window has a `not_before`, `arrived <= sent` and `forall r in readings, sent <= r.at_`. The first holds because a waiting room closes to new members before its round is sent, a lone leader sends after it enters, and the ordered sample is taken for a group already closed. The second holds because each answer signs the round's nonce.
  2. **Time covers the round.** `forall r in readings, r.value <= time`. `grant_at_floor` observes the round's greatest value and only raises it: the predecessor step, the census floor and the retained lower bound are all maxima.
  3. **Quorum.** The members of `readings` are distinct, belong to the segment and number at least the quorum of its replication policy.
  4. **Conclusion.**
     ```lean
     theorem commit_time_after_intake (c : StampedCommit) (honest : Nat → Prop) (error : Int)
         (round : c.arrived ≤ c.sent ∧ ∀ r ∈ c.readings, c.sent ≤ r.at_)
         (covers : ∀ r ∈ c.readings, r.value ≤ c.time)
         (clock : ∀ r ∈ c.readings, honest r.member → r.at_ ≤ r.value + error)
         (oneHonest : ∃ r ∈ c.readings, honest r.member) :
         c.arrived ≤ c.time + error
     ```
  5. **Selection.** A window with a `not_before` never takes the append ceiling: `can_use_append_witness` and the `fits_before` branch both refuse it. Name this branch in the proof, since B3 fails without it.
  6. **Survival.** The time is in the frame before the append, and replay, a successor's recovery, a restore and a fork keep it. The conclusion therefore holds of the recovered commit with the same readings.
- the ceiling mode is weaker, and must be stated apart: for an acknowledged append, `segment_log::acknowledged` / Logkeeper `Appended::verify` (landed in RTDB `0993b4c474` atop Logkeeper `6f177ee4`/`dc625a85`, deleting `valid_append`) gives an identity-bound quorum of readings for that exact `(segment, end, chain)` at or below the ceiling. For a frame recovered from fewer members, only a member that accepted the append checked the ceiling, and `Repair` carries none. `oneHonest` is then about that member alone.
- negative controls, each must fail:
  - (a) ceiling mode with a quorum claimed after recovery. `a` runs 7 behind and stores the frame under ceiling 98 at real time 105; `b` and `c` refuse `WallAhead`; the writer stops; a successor fences `{a, b}` and repairs the frame from `a`. The commit has time 98, and no second clock read at or below 98.
  - (b) admit a member to a round after it was sent: a request that arrives at 105 joins a round answered at 99. Breaks 1.
  - (c) take the least reading in place of the greatest. Breaks 2 when the least is the slow member.
  - (d) use the time signed for the commit being dated: recorded 98, signed 99, synced 105. The signed time says 99 and the commit was durable at 105.
  - (e) drop `clock`: every reader runs 6 behind, arrived 105, time 99.
- remaining trusted: signatures and nonces do not repeat or forge; at least one answering keeper's clock is at most `error` behind real time. Nothing in either repository bounds `error`, so a consumer that subtracts nothing gets its result in keeper time.
- maps-to: `spec/writer.allium` `ClosedIntakeGrant` (`FreshStampAfterIntake`, `GrantCoversCurrentFloors`), `AppendWitnessGrant` (`AppendProvesGrant`); `spec/log.allium` bounded appends; Logkeeper `DURABLE-TIME` (`round_after_durable`).

## P6-07-birth-admission A birth is admitted or refused once, and an admitted child's catalog always has an owner

- status: todo
- note: Phase 6 lane 07. Source only; nothing was proved, run or checked. No regression source injects a close or a release between the reference and the recheck.
- files: `rust/crates/fold-persisted/src/durable_roots.rs` (`put_birth_root`, `borrowed_catalog`, `require_birth_source`, `registered_imported_loss`); `rust/crates/lineage/src/lineage.rs` (`record_parent`, `refuse_birth`, `require_birth_open`); `rust/crates/erasure/src/passes/collection.rs` (`settle_interrupted_births`).
- state: for a child `c` of owner `o` and root `r`: `src r` (the register, an open edge or the lost birth keeps `r`); `ref c`; `adm c : open | admitted | refused`; `obj c`. Attempts and collection passes interleave one storage operation at a time.
- steps: an attempt runs `ref := true; read src; cas adm open -> admitted; obj := true`, and stops on a false read or a refused state. A pass reads `src`, then `ref`, and deletes `r` only if both were absent. A settlement runs `cas adm open -> refused; ref := false`. `src` goes from true to false and never back.
- obligation:
  1. **Single decision.** `adm c` leaves `open` at most once, and `obj c` implies `adm c = admitted`.
  2. **No stale release.** While `adm c = admitted` and `c` has no root of its own and is not disposed, no step of any attempt or settlement makes `ref c` false.
  3. **Safety.** If `adm c = admitted` and `c` still reads `r`, then `r` is not deleted.
  4. **Reclamation.** If `adm c = open`, `src r` is false and passes keep running, then `ref c` is eventually false for good. A stalled attempt may write it again, and the next pass removes it.
- proof sketch: for (3), the admitting attempt read `src` true after `ref` was durable. A pass that deletes `r` read `src` false, so that read came later, and its read of `ref` later still, where (2) gives `ref` true.
- premises: the reads are in the order register, edges, references; `src` is monotone; manifest edits are compare-and-swap on one register; a disposed child is judged by its own certificate.
- refinement map: `adm c` is `lineage/<c>/manifest`: `born_of` present is admitted, `unlinked` without `placed_ever` is refused, or disposed when `born_of` is present too; `ref c` is `birth-roots/<c>` under `o`.
- negative controls, each must fail: admit before the recheck (3); swap the reference and the recheck (3); release the reference because the birth object is absent (2), which is F5-7; remove the reference before the refusal is durable (3); let a pass read references before the register (3).
- paired histories: A stalls after the reference, the edge's due item closes it, the parent retires the root, A resumes: refused. A stalls after admission in the same history: the root stays.
- not covered: a birth that was admitted and then abandoned before its head keeps its reference with no automatic owner.
- maps-to: `spec/history.allium` birth admission lines; `spec/reclamation.allium` claim lines.
- regression source (unrun): `lineage::tests::{a_birth_is_either_admitted_or_refused_and_a_refusal_never_drops_an_admitted_reference, an_interrupted_birth_refusal_is_completed_by_the_next}`; `writer` `seated::a_failed_birth_attempt_keeps_the_reference_of_a_successor_another_attempt_admitted`; `erasure_suite` `a_collection_pass_refuses_only_an_interrupted_birth_whose_root_nothing_else_keeps`.
- Verify: none yet.

## P6-07-edge-has-a-closer Every open fork edge of a birth has a durable closer

- status: todo
- note: Phase 6 lane 07. Source only; nothing was proved, run or checked.
- files: `rust/crates/cell/src/lifecycle/seats/fork.rs` (`arm_fork_edge`, `settle_fork_edge`, `prepare_fork`); `rust/crates/cell/src/lifecycle/seats/birth.rs` (`birth`); `rust/crates/writer/src/pipeline/fork.rs` (`fork_lost`).
- obligation: in every reachable state, an open edge `(p, c)` opened by `birth` or `prepare_fork` has an unfired due item naming `(p, c)` or a running operation that will close it. Closing it early never breaks `P6-07-birth-admission` (3).
- premise: less than `FORK_EDGE_BOUND` passes between arming the item and opening the edge. Without it the item can fire first, and a later crash leaves the edge open.
- negative controls: arm the item after the edge opens (a crash between the two must be a counterexample); clear the item when the close failed.
- maps-to: `spec/history.allium` and `spec/reclamation.allium` edge lines.
- regression source: none for the crash itself.
- Verify: none yet.

## P6-07-imported-loss-ancestry An erase of a lost regional replacement covers every unflushed successor

- status: todo
- note: Phase 6 lane 07. Source only; nothing was proved, run or checked. Extends `P5-05-unflushed-loss-erase-chain` to imported births.
- files: `rust/crates/fold-persisted/src/catalog/roots.rs` (`open_imported_birth`); `rust/crates/fold-persisted/src/meta/fold_meta.rs` (`sharing_imported`); `rust/crates/erasure/src/passes/erasure/plan.rs`; `rust/crates/tx/src/restore_proof.rs` (`matches_folded_basis`).
- obligation: let `L` be born on an image certified at `c`, and let `S1, .., Sn` each succeed the one before by declared loss, where none of `L, S1, .., S(n-1)` published a root.
  1. `Sn` opens, and its folded ancestors are `[S(n-1), .., S1, L]`, each at `c`.
  2. An erase that any of them acknowledged hides exactly the versions at or below `c` it covers, before any rewrite, in `Sn` and in every fork of `Sn`.
  3. It hides no version `Sn` wrote above `c` at an equal position on another line.
  4. A `DeclaredLoss` restore proof is accepted at version `v` iff `v = c`, for `L` and for every `Si`.
- negative controls, each must fail: leave the ancestors empty (2); require the immediate loss to be the catalog's owner, as before this task (1, at `n = 2`); list `L` at its head in place of `c` (3); compare with zero when there is no ancestor (4, for `L`).
- maps-to: `spec/history.allium` folded ancestry lines; `spec/erasure.allium` family masking lines.
- regression source (unrun): `writer` `pipeline::fork::import` `an_erase_of_a_lost_replacement_reaches_every_unflushed_successor_and_its_fork` (a whole-row erase; none drives an erase of exact versions through an import), `a_replacement_restores_to_its_certified_cut_and_replays_it`; `tx` `restore_proof::a_fork_restore_proof_matches_the_folded_version_above_the_birth_lsn`.
- Verify: none yet.

## P6-01-premises-have-readers Every environment premise is a parameter some guarantee reads

- status: todo
- note: Phase 6 lane 01. Source reading only. `ClockInterval.MonotonicAdvance` (`measured >= 0`) is deleted: a stopped clock satisfies it, so it supported no progress, and `ClockInterval.RateBounded` already makes a host timer advance.
- obligation: in `RTDB.Env`, `ReclamationProgress` takes `WitnessedInstant.EventuallyAdvances` and no host clock; `ServiceProgress` takes `ClockInterval.RateBounded` and `ClockInterval.BoundedSkew`. Each theorem must use every premise its `premises:` line names.
- negative controls, each must fail: a host clock frozen at 0 meets the deleted premise and a timer never fires; host clocks exact, keeper lower bound frozen, and a dead reader's pin must still lapse; a host wall clock an hour ahead, every other premise true, and a wake must still succeed.
- maps-to: `spec/rtdb.allium` `ClockInterval`, `WitnessedInstant`, `ReclamationProgress`, `ServiceProgress`; `verification/rtdb/TRACE.md` guarantee table.
- Verify: none yet.

## P6-04-cover-keeps-its-rank A refused park leaves no report its writer cannot supersede

- status: todo
- note: Phase 6 lane 04. Source only; nothing was compiled, tested, proved or checked.
- files: `rust/crates/writer/src/due.rs` (`DueSet::apply_report`, `ReportPosition`).
- obligation: let the stored record be `(p, S)`. (1) An exact report at `q` applies iff `q > p`. (2) A cover at `q >= p` yields `(p, S join C)`; one at `q < p` changes nothing. (3) So after any sequence of covers, an exact report applies iff it would have applied without them. (4) Every due of `C` is in the record or joined toward firing with an earlier instant, until an exact report above `p` replaces it.
- separating histories: tenure 7 stands at `Sealed(7, 40)`. A park covers at version 9 and is refused, then the writer reports `Sealed(7, 41)`: it applies. Control: the park seals at 9 and reports `Sealed(9, 41)`, then a delayed `Sealed(7, 42)`: it is ignored.
- negative controls: store the cover at its own position (the first history fails (3)); let a lower cover join (a cover of an ended tenure returns into its successor's record, against (2)).
- regression source (authored, not run): `writer` `due::tests::a_refused_parks_cover_never_outranks_the_tenure_that_stays`.
- maps-to: `spec/control-plane.allium` `ReportArmsInvitationsBeforeRecord`; `P5-03-due-rank`.
- Verify: none yet.

## P8-06-successor-readable-history Refine replication, member read tally, typed history holdings, and trim/restore guards into successor-readable history

- status: todo
- Phase 13 source assessment (unverified). The installed history authenticates a cut.
  RootReference selects the original checkpoint database, position, chain, digest and masking frontier even when flush and park store the same bytes.
  RootRef.matches_exact and materialized_unique concern a checked fetch and publication, conditional on X-1 and honest decoding.
  Neither supplies a missing root, decrypted payload or restored application state.
  Evidence.Installed.roll accounts for a retained predecessor signer below the installed fence end without assuming an original acknowledgement there.
  RecoveredImage.three_positions compares replay from birth and two published images of one history.
  The operational directory omits the original admission sample and last grant.
  The comparison still requires faithful decoding, protected pages, binding for the compared inputs and suffix access.
- Phase 12 source assessment (unverified). HistoryRunSteps.authenticated_position binds the full signed packet.
  Reading a repaired slot still requires a verified opening or retained application evidence.
- Phase 11 source assessment. Conditional. Log/Logkeeper.lean extends an ordered history through explicit installation. database_scope.rs walks linked holdings across pools. Verified page openings, predecessor completeness and regional read availability remain obligations.
- note: Phase 8 lane 06 (Logkeeper `842c2b9a`, RTDB `1fdaabe21c`, `37f2e437f3`), Phase 9 lanes 06/07 (`lk:1d65cf8f5a7d`, `rt:1761f5f9d9`), and **Phase 10** (Parent Codex `0f7048b9cb20` + `1c48001c62a8` landing `RTDB.Log.Logkeeper.{acknowledged_range_survives, acknowledged_range_readable, acknowledged_range_on_successor_page}`; Lane 04 `lk:bfeccbde8f5d` authenticated canonical `RKX1 || u64::MAX` `Buckets::{unretired, unretired_page}` + `Logkeeper/KeyHome.lean`, `rt:5ab0661d21e1` predecessor tiling / authentic `settle_observed_tombstone` / `segment_collection_frontier` & `journal_tiles_predecessor_prefix` fixes / `RetiredKeyLeases::holds_unbounded` / `PreBarrierAuthorization` / `KeySweepCursor`, and Slice 2 adopted in `RT_ADOPT` `bfc0a935d2` pinning `lk:0840467df624`). Consolidates and supersedes `P7-09-successor-readable-history` and `P7-11-successor-readability-and-key-custody`. Source inspection only; nothing compiled, tested, proved, or checked. Codex owns RTDB proof implementation under `verification/rtdb/**`.
- files: `verification/rtdb/RTDB/Log/Logkeeper.lean`, `verification/rtdb/RTDB/Recovery/{Cover,Successor,Image}.lean`, `verification/rtdb/RTDB/Erase/Keys.lean`; Logkeeper (`842c2b9a`, `1d65cf8f5a7d`): `law/src/history.rs` (`is_non_empty_segment`, `MemberReadKind`, `MemberReadTally`, `ReadOutcome`, `KeyReadState`, `HistoryLossCause`, `SuccessorPosition`, `successor_position`), `law/src/keyhome.rs` (`BucketObject`, `ObserveVerdict`, `observe_verdict`), `contract/src/{roles.rs, keys.rs}` (`feed_via`, `admit_drop`, `SegmentKeys::observe_retirement`, `SegmentKeyRetirement::{Retired, Present, Absent, Unsettled}`, `SegmentKeyObservationError`), `keyhome/src/{home/commit.rs, home.rs, segment.rs}` (`ObservedKey`, `Buckets::observe`, `KeyHome::observe`, `observe_segment_key_retirement`), `src/log/reads.rs`, `verification/lean/Logkeeper/Ideal/{System,Invariant,Theorems,DeclaredLoss,Example,Readable,Export}.lean`; RTDB (`1fdaabe21c`, `37f2e437f3`, Phase 9 Slice 2 `1761f5f9d9`): `rust/crates/log/src/{refusal.rs, database_scope.rs, deadline.rs, scoped_head.rs, segment_log.rs, segment_log/commitment.rs, segment_log/retained.rs, recovery_history/segments.rs}` (`HistoryHolding`, `HistoryLoss`, `HistoryLoss::into_refusal`, `HistoryLossEvidence::{QuorumMissing, Lapsed}`, `HistoryRead`, `HistoryRelease`, `HISTORY_LOST` in `judge_anomaly`, `SegmentKeyState::{Live, Missing, Unsettled, Inaccessible, Tombstoned}`, `observe_key_state`, `tombstoned_extent`, `trimmed_release`, `classify_segment_read_refusal`, `predecessor_evidence`, `resolve_history_holding`, `checkpoint_genesis`, `held_segment`, `segment_at_base`, `decided_row_deadline_roots`, `ScopedHeadRegisters::settle_row_deadline_reservation`, `step_predecessor_for_birth`), `rust/crates/cell-records/src/{floor_evidence.rs, seal_history.rs}` (repaired `F07-02`/`F12-09` fail-closed consumers), `rust/crates/fold-persisted/src/history/evidence.rs`, `rust/crates/writer/src/pipeline/{restore.rs, seat.rs, cut_evidence.rs, adapter_submit.rs}`, `rust/crates/cell/src/{head_access.rs, lifecycle/seats/fork.rs}`, `spec/log.allium`.
- obligation:
  1. **Logkeeper export consumption (`SuccessorReadable`).** Lift Logkeeper's `Logkeeper.Ideal.Export.{OpenableReadable, sealed_prefix_openable_or_erased}` and `Logkeeper.Ideal.Readable.{HistoryInv, MemberHolds, KeyOpenable, SegmentOpenable, CheckpointCovers, SuccessorReadable, sealed_prefix_successor_readable, hot_committed_successor_readable, uncreated_member_blocks_loss}` into `RTDB.Log.Logkeeper`, `RTDB.Recovery.Cover`, and `RTDB.Recovery.Successor` across every head transition (`Birth`, `Wake`, `Roll/Move`, `Park`, `ColdMove`, `Trim`, `DropKey+Drop`, `Terminal`, `Split`, `DeclaredLoss`): every effective position `p` in `[g.base .. sr.E]` of a sealed (or hot) unlost segment with `< quorum` member losses since the recovery round began is either directly openable (`SegmentOpenable`) or covered by a verified checkpoint (`CheckpointCovers`) whose root agrees with history through `p`.
  2. **Member-specific history & quorum read aggregation (`MemberReadTally`).** Prove `MemberReadTally::resolve` (shared by Logkeeper `reads.rs` and RTDB `SegmentShipper::read_chunk` via `37f2e437f3`) returns `ReadOutcome::Held` whenever any surviving member supplies verified data (even if `>= quorum` other members answer `Tombstoned`, `Trimmed`, or `NotFound`); reports `min(base)` over valid `base > from` trims and `Corrupted` on `base <= from`; and never returns `Missing` or `Trimmed` on `< quorum` `NotFound` plus `Unavailable`.
  3. **Authentic successor-readable classification & zero guessed release (`C15-09`, `C12-11`, `C12-12`, `C12-13`, Phase 9 `06-proof.md`/`07-proof.md`).** Prove `successor_position`, `SegmentLog::page`, `tombstoned_extent`, `resolve_history_holding`, `predecessor_evidence`, `checkpoint_genesis`, `classify_segment_read_refusal`, and `decided_row_deadline_roots` return `CoveredByCheckpoint` / `HistoryRelease` ONLY when (a) a verified root/checkpoint boundary precedes the chain (`BeforeChain`), (b) keepers report valid advancing `Trimmed { base > at }` (`HistoryInv.trim_covered`), or (c) Logkeeper's reader answers `Refusal::Punctured`, which `logkeeper_law::tombstone_cause` decides only on quorum keeper tombstones AND a `SegmentKeyRetirement::Retired` key home. `Ok(None)` on a declared `Predecessor::Segment` MUST fail closed (`Err(Refusal::Unreachable)`). `Refusal::Lapsed` (a live or absent key) maps to `Lost(Lapsed)`, and a pending retirement arrives as `Err(Refusal::Unreachable)`. `decided_row_deadline_roots` returns `Err(Refusal::NotFound)` only on `HistoryRead::Uncommitted`, mapping `Lost` to `HistoryLoss::into_refusal` (`HISTORY_LOST` preserved across `ScopedHeadRegisters::unreadable` and `judge_anomaly`). `cell-records/src/{floor_evidence, seal_history}.rs` never swallow `NotFound`/`Trimmed`/`Punctured` or `HistoryHolding::Lost` into `Ok(None)`. `held_segment` follows `Predecessor::Checkpoint` and returns `Undescribed` on undescribed `Predecessor::Segment`; `segment_at_base` handles `Trimmed`.
  4. **Trim vs open/restore safety (`C15-10`).** Prove `SegmentLog::read_retained_prefix(end, ..)` returns `HISTORY_WINDOW` whenever `ScanError::Trimmed { floor }` has `floor > end` rather than an empty prefix; `Forks::restore_under_party` holds a `ReadPin` at `Version(position)` across `flushed_point` and re-checks `RestorableFloor`, `open_restore_basis(Exact)`, and lane history before `append_restore`; non-scoped `restore_private` re-checks head version and `RestorableFloor` before `reserve_restore_segment`.
- refinement map:
  - `Logkeeper.Ideal.Readable.SegmentOpenable` ↔ `ReadOutcome::Held` ∧ `KeyReadState::Live` ↔ `HistoryHolding::Segment` + `HistoryRead::Held`.
  - `Logkeeper.Ideal.Readable.CheckpointCovers` ↔ `SuccessorPosition::CoveredByCheckpoint` ↔ `HistoryRelease::{BeforeChain, Trimmed, Dropped}`.
  - Uncovered loss ↔ `SuccessorPosition::Lost` ↔ `HistoryLoss { from, to, evidence: QuorumMissing | Lapsed }` → `HistoryLoss::into_refusal` (`rtdb/history-lost`).
  - Transient outage / partial tombstone / active key loss ↔ `SuccessorPosition::Unavailable` ↔ `Err(Refusal::Unreachable | Busy | Punctured | StorageDenied | SegmentKeyConflict)`.
  - Durable birth-reference retention (`RTDB.Serve.ForkBirthRetention`) -> `P7-07-abandoned-birth-completion`, `P7-07-edge-durable-ownership`, `P7-07-disjoint-birth-references`.
- paired histories & negative controls (each ablates one guard/premise and must falsify the named obligation):
  - (a) Early-returning `Err(Refusal::Punctured)` on `dropped >= quorum` inside the member loop violates (2) when member 2 holds verified records and replies slower than tombstoned members 0 and 1.
  - (b) Treating `Refusal::Lapsed` on an empty predecessor (`base = 6, end = 5`) or a non-empty one as `Feed::History` / `Released::Dropped`, mapping `Predecessor::Segment` + `Ok(None)` to `BeforeChain`, or collapsing a pending retirement to `Dropped`/`Lost` violates (3).
  - (c) Mapping `NotFound` on a fenced tail segment, `Punctured` on the active hot segment (`newer == 0`), or `HistoryHolding::Lost`/`HistoryRead::Lost` in `decided_row_deadline_roots` to `Trimmed`/`NotFound`, or taking max instead of min `Trimmed { base }`, violates (2)/(3).
  - (d) Dropping `floor <= end` in `read_retained_prefix`, or dropping `_restore_pin` / post-flush `RestorableFloor` re-check in `restore_under_party`, violates (4) (`C15-10`).
  - (e) Removing `uncreated_member_blocks_loss`, or dropping `K_S` / trimming without a verified covering checkpoint, or counting member losses from seal CAS `r` rather than recovery round start `b`, violates (1).
- regression sources (authored, not run):
  - Logkeeper (`842c2b9a`, `1d65cf8f5a7d`): `law/src/history.rs::tests::*`, `law/src/keyhome.rs::tests::*`, `keyhome/src/{home.rs, segment.rs}::tests::*`, `tests/log/reads_and_feeds.rs::*`;
  - RTDB (`1fdaabe21c`, `37f2e437f3`, Phase 9 Slice 2 `1761f5f9d9`): `log` `database_scope::{history_holding_tests, retirement_observation_tests}::*`, `deadline::tests::*`, `refusal::tests::*`, `segment_log::tests::page_rejects_not_found_and_active_puncture_without_guessing_trimmed`, `recovery_history::segments::tests::segment_shipping_classifies_trimmed_corrupted_and_missing_replies_without_masking`.
- maps-to: `spec/rtdb.allium` `PrefixDurable`, `DestroyedKeyUnreadableInEveryRegion`; `spec/log.allium` successor-readable history & retirement observation rules; Logkeeper `READABLE-PREFIX` (`Logkeeper.Ideal.Readable`); `06-proof.md`, `07-proof.md`.
- Verify: `lake build RTDB.Log.Logkeeper RTDB.Recovery.Cover RTDB.Recovery.Successor RTDB.Erase.Keys` from `verification/rtdb` (after Codex implements these obligations).

## P8-07-retirement-evidence Positive-evidence-only below-root and parked segment retirement without silent drops

- status: todo
- Phase 13 source assessment (unverified). A reader can still be active at the bare key duration.
  regional_reader_expired uses the post-settlement upper bound, the effective rate and a later lower bound.
  stalled_window_refuses and window_checks_through_return bound chunk use and synchronous return, subject to X-5 through X-7.
  Existing plaintext recipients and suspended processes remain in the custody boundary.
- Phase 12 source assessment (unverified). SegmentExtent retains predecessor identity across empty spans.
  Lost log disposal requires affirmative evidence.
  Key destruction also needs regional settlement and lease expiry.
- Phase 11 source assessment. Conditional. database_scope.rs complete_walk and the observed register constrain residual retirement. Flush protects journal keys and collection registers pending custody before deletion. ReaderRetention still needs certified coverage. Interrupted release can retain debt indefinitely.
- note: Phase 8 lane 07 (`rt:9ba8c378e2`), Phase 9 lanes 06/07 (`lk:1d65cf8f5a7d`, `rt:1761f5f9d9`, `rt:4712bd3633`), and **Phase 10 Lane 04** (`lk:bfeccbde8f5d` canonical `Buckets::{unretired, unretired_page}` + paged `Bucket::list_sizes_page` / `KeyHome::unretired_page` / `SegmentKeys::{list_page, inspect_live}` + `Logkeeper/KeyHome.lean`; `rt:5ab0661d21e1` enforcing `predecessor_drop_admitted`, persisting authentic `settle_observed_tombstone` without fabricating `begins_log`, deleting ephemeral RAM `FlushCut::cleared_purged_barrier`, restricting `LiveSegmentReachability::from_walked` to `pub(crate)` behind `PreBarrierAuthorization` + post-discovery `observe_head` recheck, enforcing `RetiredKeyLeases::holds_unbounded` + terminal `Head::End` guards, and adding durable `CollectionKey::KeySweepCursor`; Slice 2 adopted in `RT_ADOPT` `bfc0a935d2` wiring `inspect_live`/`list_page`/`KeyHome::unretired_page` with zero full-domain `list()`). Remaining: RTDB Lean proofs for `predecessor_drop_admitted`, `segment_collection_frontier`, `PreBarrierAuthorization`, and `KeySweepCursor` partition completeness, plus shell rebinds in `P8-12`. Source inspection only; nothing compiled, tested, proved, or checked. Codex owns RTDB proof implementation (`verification/rtdb/**`).
- files: Logkeeper (`1d65cf8f5a7d`): `law/src/keyhome.rs` (`BucketObject`, `ObserveVerdict`, `observe_verdict`), `contract/src/keys.rs` (`SegmentKeys::observe_retirement`, `SegmentKeyRetirement`, `SegmentKeyObservationError`, `ListedSegmentKey`), `keyhome/src/{home/commit.rs, home.rs, segment.rs}` (`ObservedKey`, `Buckets::observe`, `KeyHome::observe`, `observe_segment_key_retirement`); RTDB (`9ba8c378e2`, Phase 9 Slice 2 `1761f5f9d9`): `rust/crates/log/src/{database_scope.rs, lib.rs}` (`SegmentKeyState::{Live, Missing, Unsettled, Inaccessible, Tombstoned}`, `SegmentRetirementProbe`, `observe_key_state`, `DatabaseLog::{segment_key_state, confirm_tombstoned_segment_drop, delete_segment_key, probe_predecessor_retirement, probe_parked_retirement, retire_pre_barrier_keys, retire_remaining_keys}`, `LiveSegmentReachability`, `PreBarrierRetirement`, `MAX_RESIDUAL_ORPHAN_DELETES_PER_PASS = 16`, `MAX_TERMINAL_KEY_DELETES_PER_PASS = 64`), `rust/crates/reclaim-ledger/src/collection.rs` (`MAX_SEGMENT_DROP_RETRIES_PER_PASS = 16`, `journal_tiles_predecessor_prefix`, `CollectionRecords::{record_outstanding_segment_drop, edit_segment_drop, outstanding_segment_drops, reconcile_segment_drop_if_tombstoned, settle_pre_barrier_drop, finish_segment_drops, resume_segment_drop, retire_local_segments}`), `rust/crates/writer/src/recovery.rs` (`walk`, `walk_through`, `walk_through_mode`, `walk_covered_predecessors`, `walk_for_read`, `walk_through_for_read`), `rust/crates/writer/src/pipeline/{cut_evidence.rs, flush.rs, park.rs, seat.rs, restore.rs, erasure/hold.rs}`, `rust/crates/erasure/src/passes/collection/{history_floor.rs, ../collection.rs}`, `spec/{log.allium, reclamation.allium, writer.allium}`.
- propositions:
  1. **Domain-scoped two-region positive retirement (`P9-06-retirement-evidence`, `observe_verdict`, `KeyHome::observe`, `observe_key_state`).** `observe_verdict(p, s, same) = ObserveVerdict::Retired` iff `p = Tombstone ∧ s = Tombstone`; one-region partial tombstones (`(Tombstone, Live | Absent)`) yield `Unsettled` (never `Retired` or `Absent`, mapped to `Refusal::Busy`). `Buckets::observe` reads primary first (`Denied` surfaces directly without hiding behind secondary), checks `Corrupt` before `above_verdict`, bounds retries (`RETRIES = 8`), and fails closed on outages/divergence. `SegmentKeys::observe_retirement(domain, db, segment)` checks `domain == home.domain()` before I/O, reads `(db, segment)` independently of `PoolId` (handling moved pools cleanly without `Kms::unwrap`, decryption, or `L_KEY` lease access), and preserves all five `SegmentKeyState` variants (`Live`, `Missing`, `Unsettled`, `Inaccessible(Refusal)`, `Tombstoned`). `Tombstoned` proves future-unwrap impossibility only; `DestroyedKeyUnreadableInEveryRegion` requires `(both_mirrors_tombstoned ∧ elapsed_since_tombstone >= key_lease_wait(L_KEY, max_rate_ppm))`.
  2. **No silent drop of retirement obligations (`F13-P7-8`).** For every covered predecessor `S` reachable on the verified predecessor chain (including `Predecessor::Segment` and same-database `Predecessor::Checkpoint` links via `walk_covered_predecessors`) below the covering root in `walk_through_mode` (and every local parked segment in `open_writer`), if recovery returns `Ok`, then for `S` either (a) `SegmentKeyState::Tombstoned` was positively observed, (b) `S` is placed in the contiguous `tail`, or (c) an unsettled `SegmentRetirement` (`Pending` or `Withdrawn`) row for `(db, S)` with `S`'s exact `(base, end)` span is durably stored in `CollectionRecords` (failing closed if the store write fails). `walk_covered_predecessors` performs zero `SegmentKeys::list` calls and never blocks covered-root service.
  3. **Concurrent tombstone convergence (`C15-11(b)`).** If `segment_key_state` initially observes a non-tombstoned state and a concurrent sweeper tombstones `K_S` before keeper genesis/predecessor read returns `NotFound | Punctured | None`, the recheck observes `Tombstoned` and resolves cleanly without recording spurious `Pending` work or failing recovery.
  4. **Out-of-order drop detection, `tail` contiguity, & oldest-first monotone retirement (`C15-11(a)`, `07-proof.md`).** `walk_through_mode` never splices a segment past a tombstoned, missing, unsettled, or inaccessible segment into `tail`; when a tombstoned predecessor's genesis (including `probe_parked_retirement` best-effort `Tombstoned { opened: Some(segment) }`) is still readable on keepers, recovery continues walking older predecessors and durably records any older non-tombstoned segment in `CollectionRecords`. Parked segment recovery (`seat.rs`, `restore.rs`, `flush.rs`) never drops a parked segment ahead of an older unsettled drop (`extent.end < parked.base`) or unretired predecessor; `finish_segment_drops` attempts at most `MAX_SEGMENT_DROP_RETRIES_PER_PASS = 16` `Pending` retries per pass oldest-first while preserving all remaining `Pending` rows in the returned `pending` count (`F07-03`/`F09-03`); `retire_local_segments` deletes oldest-first; `retire_remaining_keys` caps at `MAX_TERMINAL_KEY_DELETES_PER_PASS = 64` per pass and fails closed (`Ok(false)`) when `segment_key_reconciliation` is `None`.
  5. **Preparation safety, non-blocking covered-root recovery, & purged-barrier reachability (`C15-11(c)`, `C12-14`, `P9-07-predecessor-recovery`).** An unprepared outstanding `SegmentRetirementState::Pending` row (`prepared() == false`) never bypasses `admit_drop` + `prepare()`, blocks `segment_collection_frontier`, `FramesDestroyed`, `certify_history_collection`, and `drop_rolled_for_park` (`PARK_TAIL_RETAINED`). When `journal_tiles_predecessor_prefix` is `true`, zero `SegmentKeys::list` calls occur. When `journal_tiles_predecessor_prefix` is `false` behind a positively regionally tombstoned and keeper-purged barrier (`Tombstoned { opened: None }`) covered by a verified published root within `drop_limit`, `drop_prepared_segments` verifies fresh head ownership via `SeatedLog::matches_observed` and calls `retire_pre_barrier_keys` (`<= 16` keys/pass oldest-first across all pools of `domain`), selecting only keys with `k.expected < min(oldest_walked_expected, head_version)` disjoint from `protected` (`head`, `walked`, checkpoints, `birth`, `last_restore`, journalled segments above `drop_limit` or `>= barrier_base`) after confirming `head ∈ listed(domain)`, confirming two-region `Tombstoned`, settling matching rows (`settle_pre_barrier_drop`), and refusing `PARK_TAIL_RETAINED` while `more_remaining == true`. Behind unread, live, unsettled, or inaccessible history (`Unresolved` / `Undropped`), `retire_pre_barrier_keys` is NEVER invoked.
- refinement map:
  - `SegmentKeyState::{Live, Missing, Unsettled, Inaccessible, Tombstoned}` refines Logkeeper's two-region key-home state (`Present`, `Absent`, `Unsettled` primary-only tombstone, `Error`, `Retired` both-region tombstone), with `is_tombstoned() ↔ primary = Tombstone ∧ secondary = Tombstone`.
  - `CollectionRecords` `SegmentRetirement` (`Pending`) refines `OwedRetirement(db, S, base, end, prepared := false)`; `SegmentRetirementState::{First, Shared}` refines `prepared := true`; `Settled(deadline)` refines `RegionalTombstoneConfirmed ∧ lease_deadline`.
  - `LiveSegmentReachability::pre_barrier_candidates` refines strict pre-barrier unreachability under monotone `HeadVersion` and `ListedSegmentKey.expected`.
- negative controls (each ablates one guard/premise and must falsify the named proposition):
  - (a) Breaking silently on `Predecessor::NotFound | Punctured` with `Live` `K_S`, or mapping `Unsettled` / `Missing` to `Tombstoned`, violates (1)/(2).
  - (b) Omitting the key-home recheck on `Predecessor::Punctured` violates (3); hiding primary `Denied` behind secondary read or feeding `Corrupt` primary into `above_verdict` violates (1).
  - (c) Stopping at the first `Tombstoned` predecessor when keepers still describe `S2`'s genesis while `K_{S1}` is `Live`, or dropping parked `S_p` ahead of older unsettled `extent.end < S_p.base`, violates (4).
  - (d) Failing `walk_through_mode` on key-home `Unavailable` below a covering root, or removing the `prepared()` check in `drop_journalled_segment`/`resume_segment_drop`, violates (5).
  - (e) Omitting `listed.contains(head_segment)`, `k.expected < ceiling`, `SeatedLog::matches_observed`, `barrier_end <= drop_limit`, or barrier-tombstoned+purged guard in `pre_barrier_candidates` / `drop_prepared_segments` violates (5) (`C12-14` NC-6..NC-8).
  - (f) Dropping remaining `Pending` count at the `MAX_SEGMENT_DROP_RETRIES_PER_PASS = 16` cap in `finish_segment_drops` (`F09-03`), or returning `Ok(true)` from `retire_remaining_keys` when `segment_key_reconciliation == None`, violates (4).
- regression sources (authored, not run): Logkeeper (`1d65cf8f5a7d`) `law::keyhome::tests::*`, `keyhome::{home, segment}::tests::*`; RTDB (`9ba8c378e2`, Phase 9 Slice 2 `1761f5f9d9`) `log::database_scope::retirement_observation_tests::*`, `writer::recovery::tests::{fold_recovery_reports_missing_predecessor_as_genesis_missing_and_propagates_outage, below_root_retirement_records_outstanding_work_..., walk_through_handles_purged_barrier_moved_pool_and_unsettled_tombstone_without_listing_or_blocking}`, `writer::pipeline::tests::seated::{a_parked_probe_propagates_failed_sealed_reads, live_s1_behind_purged_s2_retires_durably_without_collecting_reachable_held_or_stale_owner_keys, parked_recovery_preserves_oldest_first_order_behind_older_unretired_predecessor}`, `reclaim-ledger::collection::tests::*`.
- maps-to: `spec/log.allium`, `spec/reclamation.allium`, `spec/writer.allium`, `spec/rtdb.allium` `DestroyedKeyUnreadableInEveryRegion`; `06-proof.md` (`P9-06-retirement-evidence`), `07-proof.md` (`P9-07-predecessor-recovery`).
- Verify: `lake build RTDB.Erase.Keys RTDB.Reclaim.Kernel RTDB.Recovery.Successor RTDB.Recovery.Cover` from `verification/rtdb` (after Codex implements these obligations; plus Logkeeper Verus `verification/verus/log_rules/` for `observe_verdict`).

## P7-06-redacted-receipt-reclamation Redacted bounded receipts reclaim at their horizon while redacted perpetual receipts stay

- status: todo
- The [receipt proof](verification/verus/retry_identity/proof.rs) covers horizon validation, agreement with expiry on the visible key and preservation on a redacted row given the original column.
  It also checks the in-place removal loop given a faithful horizon projection. The Arrow projection, masking transitions and compaction scheduling remain outside that proof.
- files: `rust/crates/format/src/event.rs` (`RETRY_HORIZON_FIELD`, `PageEvent.retry_horizon`), `rust/crates/format/src/batch.rs` (`EventBatch.retry_horizon`, `append_retry_horizons`), `rust/crates/fold-persisted/src/live/{rows.rs, transaction.rs, state/table.rs}`, `rust/crates/maintenance/src/merge.rs` (`masked_page`), `rust/crates/maintenance/src/merge/layout.rs`.
- model: each `rtdb$receipts` row is `(op : Put | Redacted, key_class : Bounded(h) | Perpetual, col_h : Option Timestamp)`. `inv(row)`: `key_class = Bounded(h) -> col_h = Some h` and `key_class = Perpetual -> col_h = None`.
- obligation:
  1. **Redaction preserves horizon without payload.** Live redaction (`masking_erased`), compaction redaction (`mask_page_for_compaction`), and page-patched erasure (`slot_event_page`) preserve `inv(row)` while clearing all document cells and admission bytes.
  2. **Safety (no premature drop / perpetual preservation).** Under a true-time-safe witnessed floor `lo` (`lo <= t_end`): `expired_receipt(row, lo) = true` iff `col_h = Some h ∧ h ≤ lo`. A perpetual row (`col_h = None`) is never dropped (live or redacted).
  3. **Eventual reclamation.** Once `lo ≥ h`, the next compaction/reclamation pass drops both live and redacted rows with `col_h = Some h`.
- refinement map: `col_h` to Arrow column `_retry_horizon` (`Int64`, nullable); `expired_receipt` to `live::receipt_horizon` followed by `retry_identity::expired`; `masking_erased` and `mask_page_for_compaction` to the redaction transition.
- limits / open assumptions: true-time soundness of the `lo` passed by `maintenance` is closed in source by Lane 05 (`8a82a62d15`, single-widening `DbHead.witnessed_lo()` / `effective_retry_floor()`, closing `F15-P8-2`/`F15-P8-4`) and Lane 04 + Cut 2 (`dcf5060bf4`, `1091224031` pinning Logkeeper `fc7c0b02` keeper-signed per-answer `ClockBounds`).
- separating histories (H2): bounded receipt (`h = 100`) and perpetual receipt both depend on closed unit `u`. Pass 1 (`lo = 99`) redacts both: bounded keeps `_retry_horizon = Some 100` and file summary keeps `earliest_retry_horizon = Some 100`; perpetual keeps `None`. Pass 2 (`lo = 100`) drops redacted bounded row, retains redacted perpetual row, and clears `earliest_retry_horizon = None`.
- negative controls (each ablates one guard/premise and must falsify the named obligation): (a) dropping `_retry_horizon` on `EventOp::Redacted` breaks (3) (redacted bounded leaks forever); (b) dropping any `EventOp::Redacted` with `col_h = None` breaks (2) (redacted perpetual re-admitted as fresh); (c) overloading `valid_time` breaks `ReceiptRead::visible` while `cut.system_time > h > witnessed_lo` (F13-P7-4).
- regression sources (authored, not run): `format` `batch::tests::retry_horizon_survives_redaction_and_compaction_copy`; `maintenance` `merge::tests::redacted_bounded_receipts_reclaim_at_their_horizon_while_redacted_perpetual_receipts_stay`.
- maps-to: `spec/transaction.allium` `RefuseExpiredKeyBeforeReadingItsReceipt`; `spec/erasure.allium` `ReceiptsRedactWhatErasureCovers`.
- Verify: none yet.

## P7-06-quiet-receipt-reclamation Quiet receipt files and quiet databases reclaim without looping or starving erasure

- status: todo
- The [Verus area](verification/verus/retry_identity/proof.rs) checks the production writer page fold, the combiner used by the compactor and the complete expiration filter.
  At every witnessed floor a valid file summary reports exactly whether the filter shortens the file. The resulting summary is never due at that floor.
  Equal summaries are necessary and sufficient for all such answers, and every bounded horizon plus the perpetual case occurs on a singleton file.
  At a fixed root the [maintenance scan](rust/crates/maintenance/src/jobs/receipt.rs) reports exactly the due files' existence and the minimum future file deadline.
  Keeping only the minimum over the whole catalog would forget the future wake when earlier files are due. With no assumed floor the same scan gives the writer's initial wake.
  The proof assumes faithful physical and catalog projections. File selection, publication of empty outputs and eventual scheduling need separate arguments.
- files: `rust/crates/catalog/proto/publication.proto` (`Summary.earliest_retry_horizon`), `rust/crates/writer/src/flush_cut.rs`, `rust/crates/maintenance/src/merge/layout.rs`, `rust/crates/maintenance/src/job.rs` (`plan_receipt_reclamation_jobs`, `JobRank::ReceiptReclamation`), `rust/crates/maintenance/src/key_tables.rs` (`publish_outputs`), `rust/crates/maintenance/src/jobs/domain.rs` (`receipt_work`), `rust/crates/writer/src/due.rs`, `rust/crates/writer/src/pipeline/{erasure.rs, writer.rs}`, `rust/crates/cell-due/src/due.rs`, `rust/crates/cell/src/agent/residency.rs`.
- model: `FileSummary.earliest_h = min { h | row ∈ file ∧ row.col_h = Some h }`. Planner selects untaken `rtdb$receipts` files at `level ≥ 1` with `earliest_h ≤ lo` (and `masked ∨ ¬tainted`), capped by `RECEIPT_RECLAMATION_REWRITES_PER_PLAN`.
- obligation:
  1. **Summary soundness.** Every flushed (L0) and compacted `rtdb$receipts` file satisfies `earliest_retry_horizon = min { h | row ∈ file ∧ row.col_h = Some h }`.
  2. **Progress & termination (no rewrite loop).** After rewriting a selected file at `retry_floor = lo`, every surviving row has `col_h = None ∨ col_h > lo`, so either the output is empty (retired with 0 replacement files by `publish_outputs`) or its new `earliest_retry_horizon > lo` or `None`; therefore the file is not selected again at `lo`.
  3. **Quiet-database liveness without wall-clock expiry.** `DuePurpose::ReceiptReclamation { at_micros }` wakes the database via `DueKind::Maintenance` as a pacing hint only; `advance_receipt_witness` commits a checkpointed `Beacon` only when keeper-witnessed `sample.lower() ≥ earliest` (never subtracting `max_ahead_us` twice and never reading a host wall clock).
  4. **Priority discipline.** `JobRank::ReceiptReclamation > JobRank::Compaction > JobRank::Erasure`, and `exclusive = true` withholds receipt reclamation while closed-unit removal is behind.
- refinement map: `earliest_h` to `Publication.Summary.earliest_retry_horizon`; planner to `plan_receipt_reclamation_jobs`; empty retirement to `publish_outputs`; quiet wake to `DeriveInput.earliest_receipt_reclamation_micros` → `DueKind::Maintenance` → `advance_receipt_witness`.
- limits / open assumptions: `F15-P8-4` is closed in source by Lane 05 (`8a82a62d15`: `meta.witnessed_lo()` is already widened once); obligation (3) requires keeper-witnessed liveness (`WitnessedInstant.EventuallyAdvances`) and `DueAction.WeakFairness`.
- separating histories (H1): quiet L1 `rtdb$receipts` file holding bounded (`h = 100`) + perpetual; at `lo = 99` no job planned; at `lo = 100` one `ReceiptReclamation` job planned and rewrites file to perpetual-only (`earliest_retry_horizon = None`); subsequent plan at `lo = 100` plans 0 jobs; bounded-only file retires with 0 outputs; `exclusive = true` with a purge hit withholds receipt reclamation.
- negative controls (each ablates one guard/premise and must falsify the named obligation): (a) omitting `job.retry_floor.is_some()` in `publish_outputs` leaves empty stub files, breaking (2); (b) planning without checking `earliest_retry_horizon ≤ lo` loops infinitely on perpetual-only files, breaking (2); (c) advancing witness from wall clock instead of `sample.lower()` expires unexpired keys early, breaking (3).
- regression sources (authored, not run): `maintenance` `job::tests::quiet_receipt_files_are_planned_once_witnessed_lo_reaches_earliest_horizon_and_never_loop_on_perpetual_files`; `cell-due` `due::tests::receipt_reclamation_arms_maintenance_at_or_after_earliest_horizon`.
- maps-to: `spec/transaction.allium` `RefuseExpiredKeyBeforeReadingItsReceipt`.
- Verify: none yet.

## P8-09-idle-reclamation-progress Control deletes expired bounded receipt births and pool receipts behind monotone keeper floors with tenure-fenced CAS and bounded idle-cell progress

- status: todo
- Phase 13 source assessment (unverified). The reserved cursor, dispatched source and completed probe are separate events.
  Quiet maintenance must revisit reached rewrites even without a new witness.
  Cleanup can use an existing covered floor, while witness progress still needs useful visits under churn.
- Phase 12 source assessment (unverified). A partial probe window reserves its cursor before dispatch and DrainOnly permits cleanup under a durable floor.
  Recurrent reservation without useful dispatch and completion is insufficient.
- Phase 11 source assessment. Conditional. records/receipt_clock.rs serializes pool policy with expiry decisions. Control rotates after failed probes. ReceiptRace monotonicity alone gives neither first contact nor progress. Rank observation requires stable authority and successful writes.
- note: Phase 8 lane 09 (`2317b67dd2`), Phase 9 lane 09 (`aa89d3c65256`), and **Phase 10 Lane 01** (`c0252947ae`, `c278572f74`, `8e70ced950`; closing `F06-06`, `F06-07`, `F06-08`, `F06-20`, `F12-13` in source): replaces live `ForkTime` `(i64, i64)` / `None` fallback and dual cutoff helpers with scope-aware `ForkTimeWitness` + `TargetClockPolicy` + single `receipt_watermark_cutoff -> ReceiptCutoff`, bumps `ControlFamily::ReceiptSweep` format `1 -> 2` (`policy_floor`, durable `PoolBacklogCursor.probe_after_pool`) and `ControlFamily::PrincipalReceiptBirthFloor` format `3 -> 4` (`policy_floor`), deletes volatile `reclamation_probe_offset` and `receipt_watermark_cutoff_for_bounds`, binds `advance_pool_backlog_cursor` CAS strictly to selection-time `PoolBacklogBatch.observed`, propagates `probe_more` into `cycle_more` across multi-batch pools, and adds declaration-driven `cell_control_only_denials` covering `ReceiptSweep`, `RegionImport`, and all future `CellControlOnly` families (generated `registers-policy.generated.json.tftpl` and `persisted-names.json` deferred; folded into Bijection `RTDBStorageFormat 29 -> 30`). Source only; nothing compiled, tested, proved, or checked. Codex-owned RTDB proof task.
- files: `rust/crates/cell-records/src/timing.rs` (`ValidatedClockBounds`, `ForkTimeWitness`, `TargetClockPolicy`, `ReceiptCutoff`, single `receipt_watermark_cutoff`), `rust/crates/cell-records/src/records.rs` (`ControlFamily::PrincipalReceiptBirthFloor` format 4, `ControlFamily::ReceiptSweep` format 2), `rust/crates/cell-records/src/records/authority_cut.rs` (`Family::Receipts` includes `C::ReceiptSweep`; `active_authority_incarnation`), `rust/crates/cell-records/src/records/principal_receipt_births.rs` (`ReceiptBirthFloorRow.policy_floor`, `BirthFloorAdvanceEvidence`, `BirthFloorAdvance`, `receipt_birth_floor_policy`, `claim_receipt_birth_sweep`, `reclaim_expired_receipt_births_owned`), `rust/crates/cell-records/src/records/receipt_reclamation.rs` (`PoolReceiptSweepRow.policy_floor`, `PoolBacklogCursor.probe_after_pool`, `PoolBacklogBatch.observed`, `WatermarkAdvanceEvidence`, `pool_sweep_policy_floor`, `next_reclaim_pools_batch`, `advance_pool_backlog_cursor`, `reclaim_expired_receipts_owned`), `rust/crates/cell-membership/src/membership/control.rs` (`ControlRank::Reclamation`), `rust/crates/cell/src/{control.rs, control/reclamation.rs, agent.rs, agent/residency.rs, agent/mover.rs, lifecycle/desk.rs, lifecycle/seats/fork.rs, peer.rs, peer/node.rs, peer/control_client.rs, disposal/tests.rs}` (`LifecycleReadAnswer::ForkTime`, `peer::Request::ReclaimReceiptBirths`, `ControlPlane::{reclamation_turn, reclamation_leader_authority, run_reclamation, reclaim_cell_step}`, `MAX_FORK_TIME_PROBES_PER_STEP = 4`, `MaintenanceProgress`), `rust/crates/host/src/control.rs`, `rust/crates/deploy/src/iam/register_access.rs` (`cell_control_only_denials`), `spec/{control-plane.allium, transaction.allium}`.
- model:
  - Cell receipt-birth state `(authority : Uuid, floorRow : Option { floor : WitnessedLower, policy_floor, sweep : Option (epoch, owner, authority), pass : Option { cursor, pass_floor, incomplete }, swept_through, tag, write }, births : Map Key (BirthRowState, Tag, WriteId))`.
  - Cell pool-receipt state `(backlog : Option { authority, phase, cursor, probe_after_pool, cycle_more }, per-pool watermark : Option (i64, Tag, WriteId), per-pool sweep : Option { tenure, policy_floor, pass, swept_wm, tag, write }, receipts, routes, forks)`.
  - Quiet-DB maintenance state `(root : JobRoot, witnessed_lo : Option Timestamp, receipt_horizons, jobs_owed, in_tenure, maintenance_due)`.
  - Separate minimal safety premises (conditional CAS/`WriteId`/`MutationSends`, non-deletable `PrincipalReceiptBirthFloor`/`ReceiptSweep`/`AuthorityCut`, monotone `ReceiptWatermark`, X-7 `ForkTimeWitness.policy_floor`, explicit honest issuance-clock boundary `t_issue - issued_at_millis <= reserve_ms` for `t_now - t_issue >= retry_for` vs unconditional contractual `retry_for` from `issued_at_millis`, zero quorum/liveness required) from explicit minimum progress premises (`P-Time`, `P-Store`, `P-Leader` allowing restarts between every step with stable `AuthorityCut` across `ceil(N / 4)` steps, `P-Fair` quiet-writer `DueRunner` + `require_in_tenure`, `P-Finite`; `01-proof.md` §2).
- obligation:
  1. **Safety without quorum / prior floor & scope-aware policy coverage (`F06-06`, `F06-07`, `C12-09`).** Strictly separate **expiry-permission writes** (`PrincipalReceiptBirthFloor`, `ReceiptWatermark`, receipt/birth deletions — strictly **zero writes** without a covering `ForkTimeWitness` or prior durable floor, or when `ReceiptCutoff` is `UncoveredPolicy` / `< 0`) from **durable scheduler navigation** (`PoolBacklogCursor.probe_after_pool` in `ControlFamily::ReceiptSweep` — written ONLY when `live_pools.len() > 4` and probes fail/miss coverage, or once to pin a healthy covering source after an earlier probe failed; **zero writes** at steady healthy `step == 0` and **zero writes** when `live_pools.len() <= 4` fail with no prior floor). No perpetual/unexpired `PrincipalReceiptBirth` and no unexpired/unfinished/active-move/active-fork/`fork_expires_at > watermark` `ControlFamily::Receipt` is ever deleted. Deleted birth keys refuse subsequent `Lookup`/`Bind` with `KeyExpired (prior_use_unknown)`.
  2. **Monotone floor/watermark, dual-leader fencing on unchanged watermark, & `AuthorityCut` reset (`C15-14`, `C15-15`, `C12-18`).** Both `PrincipalReceiptBirthFloor` and `ControlFamily::ReceiptSweep` strictly advance `tenure.epoch` and mint fresh `WriteId` on every claim/takeover; takeover on `ReceiptSweep` fences a stale leader immediately even when `ReceiptWatermark` is unchanged. Rotating `AuthorityCut` (`auth_1 -> auth_2`) immediately fences any `auth_1` lease and resets `pass`, `swept_through`/`swept_watermark_millis`, and `PoolBacklogCursor` (`probe_after_pool = None`) while preserving floor/watermark and persisted `policy_floor` monotonicity.
  3. **Mid-pass monotone floor/watermark advance safety.** If floor rises `F1 -> F2` (or watermark `W1 -> W2`) mid-pass, `pass_floor_micros` (`pass_watermark_millis`) stays frozen at `F1` (`W1`) so clean wrap advances `swept_through` only to `max(old, F1) < F2` (`more = true`), preventing stranded skipped prefixes `(F1, F2]`.
  4. **Head-of-line non-starvation & restartable progress (`C12-17`).** Front-of-page `Conflict`/`Pending`/`Superseded` or per-row decode errors set `incomplete = true`, increment `deferred`, advance `cursor` past the key so later expired keys reclaim in `<= ceil((K + E) / min(P, D))` steps even across restarts after every step, and wrap without advancing `swept_through`/`swept_watermark_millis`. Live-referenced-only pages (`had_live_retained == true`, `incomplete == false`) wrap with `more = false` without busy spinning.
  5. **Bounded multi-pool rotation, 5-pool/4-probe restart fairness, selection-time CAS, & duplicate zero-churn idempotence (`F06-07`, `F06-08`, `F06-20`).** `PoolBacklogCursor` visits `Live`, `Draining`, `Closed`, and `Tracked` (lost) pools carrying `cycle_more` (including `probe_more` when deferred uncovered pools await a wider witness); durable `probe_after_pool` reaches healthy pool `E` behind 4 failing pools `A..D` even under leader restart after every step; `advance_pool_backlog_cursor` CASes strictly against selection-time `PoolBacklogBatch.observed` (never rereading `current`). When idle (`skip_if_idle == true`, `pass == None`, `authority` matches, `swept >= floor/watermark`), duplicate/older/`None` observations perform 0 writes and 0 listings; RPCs route via `ControlRank::Reclamation(cell)` and serialize on `reclamation_turn`.
  6. **Quiet-database writer receipt reclamation progress (`F09-04`/`F12-07`).** `NodeServing::maintain_held` returns `MaintenanceProgress::Done` iff `!owed && receipt_work(after_root) == Some(ReceiptWork::default()) && !cancelled && require_in_tenure(db, &hold)`. Surviving bounded receipts return `RetrySoon` / `RetryAt { at_micros }` (`FireOutcome::Later`), never dropping `DueKind::Maintenance` across early coalesced fires, fast wall clocks, keeper outages, or multi-horizon files (`H1 < H2`); fenced writers fail `require_in_tenure`.
- refinement map: `floor / tenure / pass / swept` ↔ `PrincipalReceiptBirthFloor` (format 3); pool `sweep` + `PoolBacklogCursor` ↔ `ControlFamily::ReceiptSweep` (format 1); `claim`/`delete` ↔ `claim_receipt_birth_sweep`, `sweep_expired_receipt_births_page`, `claim_pool_receipt_sweep`, `sweep_expired_receipts_page`, `reclaim_expired_receipts_owned`; `scheduler` ↔ `ControlPlane::{run_reclamation, reclaim_cell_step}` + `NodeServing::maintain_held` + `Mover::maintain` (`maintenance_fire_outcome`).
- negative controls (each ablates one guard/premise and must falsify the named obligation):
  - (a) Omitting `ReceiptBirthOwner::claim` post-check or permitting `PrincipalReceiptBirthFloor` deletion breaks (1).
  - (b) Checking only `owner` without `epoch`/`authority`/`write`, or checking only `ReceiptWatermark` without `ControlFamily::ReceiptSweep` (`C12-18`), or omitting `AuthorityCut` reset breaks (2).
  - (c) Replacing `prepare_delete` with unconditional `delete`, or advancing `swept_through` to `lease.floor` instead of frozen `pass_floor_micros`, breaks (2)/(3).
  - (d) Volatile in-memory `receipt_cursors` (`C12-17`), fail-fast on front-of-page conflict/malformed row, or stepping past without `incomplete = true` breaks (4).
  - (e) `bool` / `wall.now() >= earliest` gate in `maintain_held` (`F09-04`/`F12-07`) strands quiet bounded receipts permanently on early fire / fast wall clock / multi-horizon `H1 < H2`, breaking (6).
  - (f) Truncating `lo_micros / 1_000` (`div_ceil`) or ignoring `bounds.max_ahead_us` (`C12-09`), or passing raw `RawSignedLower`/bare `Timestamp` to `advance_receipt_birth_floor` (`C15-07`), breaks (1).
- regression sources (authored, not run): `cell-records` `records::principal_receipt_births::tests::*` (9 tests), `records::receipt_reclamation::tests::*` (6 tests), `cell` `control::reclamation::tests::reclamation_wait_retries_promptly_after_error_while_draining_and_backs_off_when_idle`, `cell` `agent::mover::tests::quiet_maintenance_progress_rearms_for_early_fast_clock_and_multi_horizon_receipts`, `deploy` `iam::tests::the_principal_receipt_birth_floor_is_nondeletable_and_control_only`.
- maps-to: `spec/control-plane.allium` (`:99-108`), `spec/transaction.allium` (`:412-413`); `09-proof.md`.
- Verify: none yet (zero existing shell regex drift confirmed; Codex implements Lean proof & new shells).

## P7-06-fork-restore-expiry-irreversibility Expiry and reclamation are irreversible across historical forks, filtered forks, imported births, declared loss, and restore

- status: todo
- note: Phase 7 lane 06 (`7ba6056986`, `81f58fd036`), reconciled and extended in Phase 8 lane 12 (`put_unflushed_loss_successor`, `registered_inherited_loss`, `registered_imported_loss` monotonicity fix). Source only; nothing was compiled, tested, proved or checked. Codex-owned proof task.
- files: `rust/crates/fold-persisted/src/durable_roots.rs` (`ForkRoot.witnessed_floor`, `ImportedRoot.witnessed_floor`, `WITNESSED_FLOOR`, `put_unflushed_loss_successor`, `registered_inherited_loss`, `registered_imported_loss`), `rust/crates/fold-persisted/src/catalog/roots.rs` (`open_fork_birth`, `open_projected_birth`, `open_imported_birth`), `rust/crates/fold-persisted/src/history/restore.rs` (`IndexHead::restore_in_place`), `rust/crates/writer/src/pipeline/{fork.rs, fork/import.rs}`, `rust/crates/writer/src/runtime.rs`, `rust/crates/cell/src/lifecycle/seats/{fork.rs, loss.rs}`, `rust/crates/typed-memory/src/memory.rs` (`fork`, `restore`, `reclaim_expired_receipts`).
- model: lineage DAG of database heads `(witnessed_lo : Option Timestamp, receipts : Map Key Receipt)` with transitions `Witness(lo)`, `Reclaim`, `Restore(cap)`, `Fork(parent, cut, filtered)`, `Import(source, cut)`, and `UnflushedLoss(lost, witnessed_lo)`.
- obligation:
  1. **Monotonicity across restore.** `Restore(cap)` preserves `witnessed_lo' ≥ witnessed_lo`, so a key expired (and reclaimed) before restore remains refused `KeyExpired` even when restored to a cut before its first use.
  2. **Monotonicity across every fork, import, and declared-loss birth.** `Fork` (head, historical `Exact`, bitemporal, cold, filtered, and declared-loss) records `ForkRoot.witnessed_floor = max(parent.witnessed_lo, keeper.lower)` and applies `meta.witnessed(floor)` on open (`open_fork_birth`, `open_projected_birth`); regional replacement `Import` records `ImportedRoot.witnessed_floor` and applies it in `open_imported_birth`; unflushed declared-loss successors (`put_unflushed_loss_successor`) raise `witnessed_floor = max(inherited.witnessed_floor, keeper.lower)` for both `ForkRoot` and `ImportedRoot`, and birth validation (`registered_inherited_loss`, `registered_imported_loss`) refuses any downward `witnessed_floor` (`BASIS_RETIRED`).
  3. **Irreversibility.** Once `expired(k, witnessed_lo)` holds on any head `H`, no reachable descendant of `H` via any sequence of `Witness`, `Reclaim`, `Restore`, `Fork`, `Import`, and `UnflushedLoss` (on `Fork` or `Imported` births) ever admits `k` as unused or executes `k` afresh.
- refinement map: `ForkRoot.witnessed_floor` and `ImportedRoot.witnessed_floor` to `WITNESSED_FLOOR = 7` wrapper in `durable_roots.rs`; `open_fork_birth` / `open_projected_birth` / `open_imported_birth` to birth head install; `put_unflushed_loss_successor` / `registered_{inherited,imported}_loss` to `UnflushedLoss`; `IndexHead::restore_in_place` and `MemoryDatabase::{fork, restore, reclaim_expired_receipts}` to `Restore`/`Fork`/`Reclaim`.
- limits: `ColdRoot::Empty` carries no `witnessed_floor` field in the current format (an empty-born database that never flushed before declared loss starts from `ColdRoot::Empty` without a persisted floor; adding `WITNESSED_FLOOR` to `ColdRoot::Empty` requires a coordinated `RTDBStorageFormat` change). `import_image` sets `ImportedRoot.witnessed_floor` from the source image's folded `witnessed_lo()` (not a fresh replacement-cell keeper read).
- separating histories (H4 & H5): commit `bounded(100)` and `perpetual` after `before_use`; advance `witnessed_lo = 100` and reclaim (`bounded(100)` dropped, `perpetual` kept); fork at `before_use` (and projected/filtered fork) refuses `bounded(100)` with `KeyExpired`; restore to `before_use` refuses `bounded(100)` with `KeyExpired` and answers `RetryUnverifiable` for undone `perpetual`; unflushed `Fork` or `Imported` birth with `witnessed_floor = Some(10)` losing at keeper `lower = T > 10` installs `witnessed_floor = Some(T)` and rejects any successor proposing `Some(5)`.
- negative controls (each ablates one guard/premise and must falsify the named obligation): (a) omitting `ForkRoot.witnessed_floor` or `ImportedRoot.witnessed_floor` serialization/apply lets a historical fork or regional import adopting an older root (`witnessed_lo = 50 < 100`) re-admit `bounded(100)` (violating (2)/(3)); (b) using `birth_time` (`upper()`) instead of `witnessed.lower()` expires unexpired keys early on the child; (c) rewinding `witnessed_lo` on restore lets reclaimed keys execute twice (violating (1)/(3)); (d) omitting `witnessed_floor.max(Some(witnessed.lower()))` in `put_unflushed_loss_successor` or removing `fork.witnessed_floor < inherited.witnessed_floor` in `registered_{inherited,imported}_loss` lets an unflushed loss successor revert to its birth floor (violating (2)/(3)).
- regression sources (authored, not run): `fold-persisted` `catalog::roots::tests::a_projected_fork_rejects_a_cut_other_than_the_recorded_one`; `fold-persisted` `durable_roots::tests::{a_recovered_root_and_a_fork_of_it_carry_owed_family_erases_and_a_root_owing_none_keeps_its_bytes, an_imported_root_round_trips_and_names_its_own_catalog_at_position_zero, births::an_unflushed_loss_successor_raises_witnessed_floor_monotonically_for_fork_and_imported_roots}`; `typed-memory` `memory::tests::reclamation_and_expiry_are_irreversible_across_restore_and_historical_fork_while_perpetual_stays`.
- maps-to: `spec/history.allium` `UndoneReceiptReadsAsRedacted`; `spec/transaction.allium` `RefuseExpiredKeyBeforeReadingItsReceipt`.
- Verify: none yet.

## P6-04-unanswered-fence-read An unanswered fence read changes neither the tenure nor the capability

- status: todo
- note: Phase 6 lane 04. Source only; nothing was compiled, tested, proved or checked.
- files: `rust/crates/log/src/seat.rs` (`Seat::unfenced`), `rust/crates/writer/src/pipeline/seat.rs` (`SeatLifecycle::roll`), `rust/crates/writer/src/pipeline/writer/recovery.rs`.
- obligation: (1) `unfenced` answers `true` only if a quorum answered unfenced and no fence was seen by then, and `false` only if a fence was seen. (2) `Unreachable` or `Busy` changes no state: the seat, its epoch, its segment and its fence mark are as before. (3) No safety conclusion uses (1): an append of a fenced segment fails at its quorum whatever the read said.
- progress: while the quorum stays silent the writer neither rolls nor reseals. Both need that quorum.
- negative controls: map a refusal to `false` (the writer is torn down with nothing proved); map it to `true` (a roll in place starts with the fence unknown).
- regression sources (authored, not run): `log` `seat::...::an_unanswered_fence_read_marks_no_fence`; `writer` `pipeline::tests::seated::a_roll_whose_fence_check_is_unanswered_keeps_the_writer`.
- maps-to: `spec/log.allium` `UnansweredFenceReadKeepsTheWriter`.

## P6-09-receipt-dependencies A retry after an erase tells nothing the erase covered, and no key is decided twice

- status: todo
- note: Phase 6 lane 09 (source only; nothing proved, model-checked or run). Supersedes `P5-09-receipt-dependencies`. Stale bulk-closure shells moved to consolidated task `P8-12-stale-shells-and-dependencies`.
- files: `rust/crates/fold-core/src/erasure/dependency.rs` (`Dependencies`), `rust/crates/fold-core/src/erasure/mask.rs` (`closes_dependency`, `closed_dependencies`, `on_history`), `rust/crates/fold-persisted/src/erasure.rs` (`unit_mask_columns`, `event_mask`, `closes_any`), `rust/crates/fold-persisted/src/persisted/read_set.rs` (`ReadSet::dependencies`), `read_set/cells.rs` (`Counted`, `folded_table`), `rust/crates/fold-persisted/src/history/group_counts.rs` (`counted_table`), `rust/crates/tx/src/transact/receipts.rs` (`bind_receipt_units`, `acknowledges_only`), `rust/crates/typed/src/submit.rs` (`Evidence::acknowledges_only`), `rust/crates/erasure/src/passes/erasure/plan.rs` (`SourceCuts::ordered_by`, `ReceiptDependencies`), `rust/crates/typed-memory/src/memory.rs` (`MemoryReceipt`, `Folded`), `memory/submissions.rs`, `memory/predecessor.rs`, `memory/purge.rs` (`Family::reached_since`).
- definitions: `Dep := unit u | subject (t, i) | aggregate t | unresolved | any | withheld`. `order(e, l)` is the version at which line `l` orders erase `e`: `e`'s own version on a line that holds it, else the version of `l`'s reflection of it, else infinity. `names(e, l)` is the set of `(t, i)` that `e` names whole, or by a source version at or below the prefix `l` shares with `e`'s issuer. For a receipt `r` on `l`, `closes(e, d, r)` is: `u ∈ units(e)`; `(t, i) ∈ names(e, l) ∧ r < order(e, l)`; `(∃ i, (t, i) ∈ names(e, l)) ∧ r < order(e, l)`; `l` owes `e` a resolution; `r < order(e, l) ∨ l owes e a resolution`; true. `deps(d)` is `ReadSet::dependencies ∪ units(writes)`, minus the units `d`'s own erase closes when `ack(d)`, plus `withheld` when `d` erases and not `ack(d)`.
- propositions:
  1. **Cover.** If erasing `e` changes any value a decision `d` read, then some entry of `deps(d)` is closed by `e` for the receipt of `d`, when `receipt(d) < order(e, l)`. Consequence (non-interference): two histories that differ only in the content of the rows `e` names give equal retry, status and publication answers after `e` for every key recorded before it.
  2. **Own erase.** If `d` erases and `ack(d)`, its answer is a function of its request, its commit position and the set of erases recorded there, up to the fence states it reports. If not `ack(d)`, no answer after the first reply is a function of anything but its key, position and time.
  3. **Widening.** `closes(e, ·, r)` is monotone under `Dependencies::entries`: if `e` closes an entry before a collapse for `r`, it closes an entry after it.
  4. **Occupancy.** A redacted receipt answers `RetryUnverifiable` or `KeyExpired`, never `Proceed` (T-Once unchanged). No change of `deps` changes whether a row exists.
  5. **Uniformity.** For two erases at one coordinate that name rows of the same tables and close no unit of `deps(d)`, the receipts redacted through aggregates are the same.
  6. **Physical.** For every line `l` of the issuer's subtree, `ReceiptDependencies::held_versions` selects exactly the receipt versions the mask redacts for `e` through a unit, a subject, an aggregate or the lineage-wide entry once `l` has resolved `e`, whether or not `e` closed a unit. The withheld receipt of `e` is selected by `e`'s own pass.
  7. **Order transport.** If a fork of `l` at cut `c` records `order(e, l') = v ≤ c`, then `order(e, l) = v`. If no member records a reflection of `e` on `l`, then every receipt held in a published file of `l` is below the reflection `l` will record.
  8. **Parity.** Both hosts satisfy 1, 2 and 4, the embedded one given that its every erase closes a unit of each row it names.
- refinement map: `deps` to `TransactionRecord.receipt_units` to the row's `_units`; `closes` to `LineageErasures::closes_dependency`; `order` to `DbHead::erase_on_history` in the mask and to `SourceCut.below` in the purge; `ack` to `ResolvedTransact::acknowledges_only`.
- maps-to: `spec/erasure.allium` "Receipts under erasure", `ReceiptOfAnErase`, `ReceiptsRedactWhatErasureCovers`; `spec/rtdb.allium` `LogicalErasure` receipt line. Lean home: `RTDB.Core.Resolve` receipt redaction, whose `deps` is today a set of units.
- premises: versions rise along one history; a member's published root carries every reflection its rows follow; an iid names one row of one table; a table's name is carried by every bound parent and every count row that folds it.
- negative controls: replay the first answer of a conditional erase whose arms both erase (the branch tells whether the erased row existed); keep the own closed units in an acknowledgement (its retry never replays); drop the unresolved entry beside an aggregate (a fork serves a fold over an erased row until it resolves); leave a constraint group's count out of the folds (a recorded refusal by count survives the erase of a member of the group); order the purge by the erase's time (a receipt a fork decided after that time and before its reflection keeps its bytes); drop the withheld entry from the reader's mask columns (an empty mask serves the answer); truncate instead of widening past 256.
- separating history: the issuer at 9 erases row `a`; a fork taken at 5 commits a bounded write at 8 over a total that holds `a`, at a time after the erase, and reflects the erase at 11. With the time order the fork's receipt keeps its stored body. With the reflection order the issuer's pass rewrites it, and a fork receipt at 12 keeps its answer.
- limits: the first reply, and a caller joined to it before release, carry the whole answer. For a request with no alternative and no guards, withholding shows one bit. An erase that names no version of a table closes no aggregate of it, so a fold over a row whose history already left the table keeps its answer.
- regression source (unrun): `dependency.rs` `a_dependency_names_its_table_and_row_and_widens_past_its_bound`; `mask.rs` `an_erase_closes_the_dependencies_of_the_receipts_before_it`, `a_withheld_answer_is_closed_whatever_the_ledger_holds`, `an_inherited_erase_closes_dependencies_below_its_reflection`; `read_set/tests.rs` `a_count_is_a_read_of_the_rows_it_counted_on_every_shard`, `an_unlisted_fold_depends_on_its_table_and_a_bare_row_on_its_own`; `plan.rs` `a_line_orders_an_inherited_erase_at_its_own_reflection`, `a_receipt_file_attached_to_a_closed_unit_is_searched_and_its_versions_become_tombstones`; `memory/tests.rs` `an_erase_redacts_every_earlier_receipt_over_a_bounded_total_of_its_table`, `an_erase_withholds_an_answer_that_tells_of_the_rows_it_erased`; `writer/src/pipeline/tests/adapter.rs` `a_conditional_erase_withholds_its_branch_from_every_retry`.
- Verify: none yet.

## P7-11-trust-assumption-register Closed register of remaining external, free-hypothesis, and correspondence trust assumptions

- status: todo
- note: Phase 7 lane 11, reconciled and upgraded in Phase 8 lane 12 (`C15-17`, synced with Lane 13 `2b673395`/`2bb848a919`/`13-proof-tasks.md`, Lane 11 `9c99db93`, Lane 04 `dcf5060bf4`, Lane 05 `8a82a62d15`, and Lane 08 `e085097b53`). Every non-discharged assumption across Logkeeper, RTDB, and Bijection must appear as an explicit typed parameter in `RTDB.System.Assumptions` (and planned `RTDB.Env` / `RTDB.System.Constitution` under task `System constitution C1–C7 over RTDB.Env`), never a hidden axiom or unlabelled proof obligation.
- files: existing `verification/rtdb/RTDB/System/Assumptions.lean`, `verification/rtdb/RTDB/System/Params.lean`, `spec/rtdb.allium` (§ Provider contract, Premise ledger), Logkeeper `docs/endgame/CONTRACT.md` §9.4; planned (under `System constitution C1–C7 over RTDB.Env`) `verification/rtdb/RTDB/Env.lean`, `verification/rtdb/RTDB/System/Constitution.lean`.
- obligation: The register is `spec/rtdb.allium` § Provider contract, Premise ledger (X-1 to X-22): one phrasing, one producer, one consumer list and a status per premise, with enforcement sites and separating histories in its per-id notes. This task neither restates nor renames any row; it owns the Lean traceability and the obligations that are not environment premises:
  1. **Lean traceability.** Every field of `RTDB.System.Assumptions` is a carrier of a ledger row (named in its doc comment) and is read by some theorem: Phase 18 lane 06 removed the unread `aNode`, `aStore`, `aObj`, `aDet` (premises embodied by model construction) and `aIdentity` (X-4 is consumed through the LossCertificate), and made `aLoss` (`fault_window_leaves_majority`) and `aHistoryKeys` (`governing_quorum_has_an_honest_signer`) read. The ledger's Carrier column names where each field-less premise is embodied; Phase 18 lane 05 replaced `aClock`, which bounded every process's wall clock, by `aKeeperTime`, X-7 per answer over Logkeeper `DurableTime.BoundedRound` (read by `witnessed_round_sound`). A change to a carrier is a change to its ledger row, never a local note here.
  - X-7 operational and formal residuals (non-blocking): (i) client-side Bijection `bijection-store` `ReadLease`/`Pin::should_renew_with_bounds` (`17361c2a547`) defaults to `ClockBounds::DEFAULT` unless callers construct via `*_with_bounds` (`04-handoff.md` §3); (ii) `segment_log.rs::idle_intervals` labels replayed idle `SafeLowerBound` with `widened_under = ClockBounds::DEFAULT` (`F15-P8-9`, numeric bound unchanged); (iii) Logkeeper Lean `Composition.FreshPostSyncRound` keeps `b : ClockBounds` universally quantified rather than constrained `>= join(signed bounds)` (`F15-P8-10`, tracked in `P8-11-logkeeper-formal-exports`).
  2. **Protocol discipline and reclassified hypotheses (not environment premises):**
     - `P6-06-cancelled-restore`: private restore writer never enters `Residency` or `LocalCatalog` (tracked in `P8-10-authority-and-succession`).
     - `HeadSettlement.{EndsFinal, LastSeal}`: discharged over non-cancelled linear histories by `Logkeeper.Composition.HeadTrace`, NOT a free hypothesis there; applies across cancelled restore ONLY via the verified physical revision step and matched-tag premise (`P6-06-cancelled-restore`).
     - Causal `sentAfterDurable` (`known <= arrived`) for B3 closing commits (`TemporalEvidence.IrreducibleClockTrust`).
  3. **Model-to-Rust correspondence (unmechanized outside Verus/Link):** Each Rust step in Logkeeper (`CONTRACT.md` §9.1–§9.3), RTDB, and Bijection refines its Lean transition outside mechanically linked Verus/Link areas.
- negative controls (each ablates one external assumption and must falsify its dependent guarantee): drop X-1 (forged fence inflates `E`); drop X-2 (concurrent CAS installs two Hot successors); drop X-3 (reply before WAL sync breaks `DurableAt` before cutoff); drop X-4 (attested-gone keeper answers after `declareLoss`); drop X-5 (paused clock during suspend overlaps head/due lease); drop X-6 (leaked `HolderFence` fences active holder inside lease); drop X-7 (common-mode skew `-11` beyond `maxBehind = 10` across all 3 keepers breaks B3 cutoff with zero quorum spread, `TemporalEvidence.control_common_mode_skew_beyond_bounds_indistinguishable`).
- maps-to: `spec/rtdb.allium` § Provider contract, Premise ledger; Logkeeper `docs/endgame/CONTRACT.md` §9.4; Bijection `verification/kernel-boundaries-and-guarantees.md`, `Bijection.Laws.Adapter.TemporalEvidence.IrreducibleClockTrust`; `P8-13-assumption-reduction`.
- Verify: `lake build RTDB.System.Assumptions RTDB.System.Params` (and `RTDB.Env RTDB.System.Constitution` once `System constitution C1–C7 over RTDB.Env` lands) from `verification/rtdb`.

## P8-02-shared-mutation-settlement Unified register write, conditional delete, WriteId identity, and send-doubt settlement via logkeeper-law

- status: todo
- Phase 13 source assessment (unverified). SwapIntent seals the generation across retries.
  KeyHome.close_through excludes a delayed conditional write and every fresh base through that generation.
  Phase 14 (unverified) binds recovery to per-path receipts and the post-barrier revision in RTDB.Reclaim.Residual.current_revision_covered.
  An unknown past landing still requires regional settlement, image inspection and a witnessed reader wait.
  A missing closure or reader record leaves debt.
- Phase 12 source assessment (unverified). Fork authorization consumes a recorded allocation by exact operation.
  This relies on unique issuance and conditional storage ordering, including after an unknown write.
- Phase 11 source assessment. Conditional. store/src/register.rs settles PreparedWrite and delete through settle_tagged_mutation and its delete counterpart. Identity and read-back rely on X-1 and X-2, including ABA exclusion. Provider cancellation has separate custody obligations.
- note: Phase 8 lane 02 (`318231d0d3`), Phase 9 lane 08 (`lk:d6c0a095` + `a1931c2e`, `rt:0e53382348` + `1761f5f9d9`), and **Phase 10 Lane 05** (`lk:39166bcaf462` adding `CancelObligation`, `cancel_physically_settled`, `settle_cancel_obligation` with Verus `verus_spec` + full 530-line staged/cancelled Lean correspondence, `OpImmutableRegister`, `ErasableOpRegister`, `impossibility_unfenced_{absent,other_op_post_erasure}_resurrection`, `mutationSends_foldPrior_{append,monotone}`, and 7 negative controls in `Logkeeper/MutationSettlement.lean`, closing `F06-11`; adopted in `RT_ADOPT` `bfc0a935d2` pinning `lk:0840467df624`). Source only; nothing compiled, tested, proved or checked; Codex owns RTDB Lean/Verus proof implementation (`verification/rtdb/**`).
- files:
  - Logkeeper (upstream single owner, `842c2b9a`, `9c99db93`, `d6c0a095`, `a1931c2e`, `39166bcaf462`): `law/src/mutation.rs` (`ImmutableSettlement`, `settle_immutable`, `TaggedSettlement`, `settle_tagged_mutation`, `settled_tagged_write`, `DeleteSettlement`, `settle_tagged_delete`, `MutationSends`, `StagedUploadSettlement`, `settle_staged_upload`, `staged_upload_content`, `staged_upload_operation`, `CancelSettlement`, `settle_cancelled_upload`, `CancelObligation`, `cancel_physically_settled`, `settle_cancel_obligation`), `law/src/head.rs` (`Sent`, `Attempt`, `settle_send`), `proto/src/{lib, objects}.rs` (`create_idempotent`), `keyhome/src/home/commit.rs` (`Buckets::{put, retire}`, `superseded_live_revision`, `follow_current`), `verification/lean/Logkeeper/MutationSettlement.lean` (full Regime I–III + staged/cancelled/impossibility correspondence authored in `lk:39166bcaf462`, unverified).
  - RTDB (`318231d0d3`, `0e53382348`, Slice 2 `1761f5f9d9`): `rust/crates/blob/src/{error.rs, publish.rs, lib.rs}` (`Error::is_unknown_write`, `create_content`, `verify_occupied`), `rust/crates/store/src/{register.rs, fork_upload/staging.rs}` (`WriteId`, `Identified`, `WritePrecondition`, `PreparedWrite`, `PreparedWrite::settle_observed`, `SendOutcome`, `WriteSettlement`, `PreparedDelete`, `PreparedDelete::settle_observed`, `DeleteSendOutcome`, `DeleteSettlement`, `Envelope`, `Register::{read_identified, read_if_changed_identified, prepare_create, prepare_replace, prepare_cas, send, settle, prepare_delete, send_delete, settle_delete, update}`, `is_outcome_unknown`, `WritingForkStaging::attach`, `ForkStaging::{observe_identified, settle_identified, settle}`), `rust/crates/store/src/value_envelope.rs`, `rust/crates/store/tests/register_contract.rs`, `rust/crates/cell-records/src/records{.rs, /drop.rs, /terminal_principal_revocations.rs, /tests.rs}`, `rust/crates/cell-records/src/grant_roots.rs`, `rust/crates/row-deadlines/src/{enrollments,lanes,lib,member,reaction_cuts,reaction_debt}.rs`, `spec/storage.allium`.
- definitions:
  - A register state at key `K` is `s ∈ Option (Format × WriteId × Value)` with `WriteId ≠ 0`.
  - Under the S3 content-tag provider model (`A-s3-etag-injective`), `tag(f, w, v) = H(encode(f, w, v))` where `encode` is injective in `(f, w, v)` and `H` is collision-free on drawn random `WriteId`s.
  - `FreshWriteId`: every new logical mutation draws a `WriteId` distinct from every prior stored `WriteId` and every concurrent distinct mutation; retries of a single `PreparedWrite` reuse its fixed `WriteId` and bytes and latch `MutationSends` on `Kind::Unavailable(UnavailableKind::OutcomeUnknown)`.
  - `allows_replace(d)` holds iff `d ∈ {Cas, CasThenDelete}`; `allows_delete(d)` holds iff `d ∈ {CreateThenDelete, CasThenDelete}`.
- propositions:
  1. **No A→B→A replace aliasing (`P8-02-no-aba-replace`):** If `s_i = Some(f, w_1, A)`, `s_j = Some(f, w_2, B)` (`j > i`), and `s_k = Some(f, w_3, A)` (`k > j`) with `w_3 ≠ w_1`, then `tag(s_k) ≠ tag(s_i)` and any delayed `replace(K, tag(s_i), _)` arriving at `s_k` is refused (`Conflict`).
  2. **No A→B→A or delete→recreate delete aliasing (`P8-02-no-aba-delete`):** Under `A(w_1) → B(w_2) → A(w_3)` or `A(w_1) → None → A(w_3)` (`w_3 ≠ w_1`), any delayed `delete_tagged(K, tag(s_i))` arriving at `s_k` is refused (`Conflict`), leaving `s_k` intact.
  3. **No false `Unchanged` poll (`P8-02-no-false-unchanged`):** Under `A(w_1) → B(w_2) → A(w_3)` or `A(w_1) → None → A(w_3)` (`w_3 ≠ w_1`), `read_if_changed(K, tag(s_i))` at `s_k` returns `Changed(s_k)`, never `Unchanged`.
  4. **Single-owner write settlement equivalence (`P8-02-write-settlement`):** `PreparedWrite::settle_observed(obs).tagged() = logkeeper_law::settle_tagged_mutation(is_create, d.allows_replace(), d.allows_delete(), obs.is_some(), obs.matches_write(w), obs.matches_predecessor(pre))` and `WriteSettlement::law_outcome = logkeeper_law::settled_tagged_write`; `Applied(o)` implies `o.write = w` was installed; `NotApplied(_)` holds only for `CreateOnly ∧ pre = Absent ∧ o.write ≠ w`; `Pending(_)` proves non-application as of the read (without ruling out an in-flight earlier send while `in_doubt`, where resending the exact same `PreparedWrite` relies on single-send conditional-write atomicity and stopping stays `Ambiguous`). `Register::update` settles lost-reply wins via `PreparedWrite` (`WriteId`) and returns `OUTCOME_UNKNOWN` on `Pending`/`Unknown`/interrupted read-back without silently resending or drawing a new `WriteId`.
  5. **Single-owner conditional delete settlement equivalence (`P8-02-delete-settlement`):** `PreparedDelete::settle_observed(obs).law() = logkeeper_law::settle_tagged_delete(obs.map(|current| current.matches_target(tag, write)))`; `Pending(o)` holds iff exact `(tag, write)` still stands; `Absent` iff `obs = None`; `Superseded(o)` for any other `(tag', write')` (including delete→recreate with identical payload or aliased tag). `ForkStaging::{settle, settle_identified}` routes through `prepare_delete`/`send_delete`/`settle_delete`.
  6. **Monotone doubt latch, interrupted read-back preservation, & `STORAGE-DENIED-DEFINITE` (`C12-16`, `F12-11`):** Once any send answers unknown, `MutationSends::in_doubt()` latches `true` monotonically across `Register::{settle, settle_delete, update}` (interrupted `read_identified` -> `OUTCOME_UNKNOWN`), `WritingForkStaging::attach` (reads back ONLY on `is_outcome_unknown` and preserves `error` on read-back failure), `blob::create_content` + `verify_occupied` (delegates to `logkeeper_proto::settle_immutable` and preserves `unknown_error` on `Occupied` + absent/read error), `logkeeper_proto::create_idempotent` (post-doubt `Denied`/`Busy`/absent read-back -> `RegisterError::Ambiguous`), and `keyhome::Buckets::{put, retire}` (post-doubt `Denied`/exhaustion -> `Error::Unavailable`, superseded live `observed > revision < RETIRED` while in doubt -> `follow_current` + `Error::Unsettled`). Local `Error::Io(PermissionDenied)` is excluded from `is_unknown_write()` / `OUTCOME_UNKNOWN`. `ControlRecords::{bind_pool_domain, bind_pool_class, begin_receipt, delete_unfinished_receipt, record_drop, revoke_principal}` all preserve doubt across `prepare_create`/`send`/`settle`.
  7. **Codec disjointness & determinism:** `register::decode_envelope` refuses any `{format, value}` payload without a non-nil `write` field; `value_envelope::decode_value` refuses any register envelope carrying `write`; `value_envelope::encode_value` is a pure deterministic function of `(format, value)` for `row-deadlines` CoW B-tree rows.
- refinement map:
  - `WriteId` → `rtdb_store::register::WriteId` (`Uuid::new_v4()`, non-nil validated on serde deserialize; independent axis `ι` in `P8-01-basis-independence`).
  - `encode` → `rtdb_store::register::encode_envelope_with_id` (`Envelope { format, write, value }` JSON).
  - `Logkeeper.MutationSettlement.settleImmutable` ↔ `logkeeper_law::settle_immutable` ← `logkeeper_proto::create_idempotent` & `rtdb_blob::publish::verify_occupied`.
  - `Logkeeper.MutationSettlement.settleTaggedMutation` ↔ `logkeeper_law::settle_tagged_mutation` ← `PreparedWrite::settle_observed` / `Register::{settle, update}`.
  - `Logkeeper.MutationSettlement.settleTaggedDelete` ↔ `logkeeper_law::settle_tagged_delete` ← `PreparedDelete::settle_observed` / `Register::settle_delete` / `ForkStaging::settle_identified`.
  - `Logkeeper.MutationSettlement.MutationSends` ↔ `logkeeper_law::MutationSends` ← `PreparedWrite::sends`, `PreparedDelete::sends`, `blob::create_content`, `create_idempotent`, `keyhome::Buckets::{put, retire}`.
  - Deterministic KV rows → `rtdb_store::value_envelope::{encode_value, decode_value}`.
  - Head register analogue → Logkeeper `HeadRecord { version, nonce }` (`Logkeeper.HeadSettlement`) + RTDB `ScopedHeadRegisters` 16-byte checked physical revision (`P6-06-cancelled-restore`).
- limits & remaining trust assumptions:
  - Delayed `create` (`If-None-Match: *`) on deletable families (`CreateThenDelete`, `CasThenDelete`): because object absence carries no tag on S3/GCS/Azure, a delayed `create` sent before an intervening create+delete can land once the key becomes absent again; `WriteId` distinguishes incarnations and blocks stale `replace`/`delete_tagged`, while non-resurrection requires `CreateOnly`, unique keys, or terminal tombstones.
  - S3 ETag collision resistance (`A-s3-etag-injective`, X-1) and single-send provider refusal definiteness (`P8-08-provider-settlement`, X-2).
- negative controls:
  1. Strip `WriteId` / compare `observed.value == expected` instead of `observed.write == w1` (`C15-03` Pair 1; Lean `MutationSettlement.control_payload_aba_not_landed`): `A(w1) → B(w2) → A(w3)` yields false `Applied`, stale `replace`/`delete_tagged`, and false `Unchanged`.
  2. Delete→recreate (`w → None → w''`, including same payload or aliased tag; `C15-03` Pair 2; Lean `MutationSettlement.control_delete_recreate_superseded_not_resend`): matching only `observed.is_some()` or tag without `WriteId` yields false `Pending`/`Resend` instead of `Superseded`.
  3. `CreateOnly` absent while `in_doubt` (`C15-03` Pair 3): mapping `Pending(None)` to `NotApplied`/`Lost` violates non-application soundness when a delayed earlier send lands after the read.
  4. Mint a fresh `WriteId` when retrying an ambiguous `PreparedWrite`, or return raw `read_identified` error in `Register::{settle, settle_delete}` while `in_doubt()` (`C12-16`), or match only `Error::Remote` in `blob::create_content`: breaks (4)/(6).
  5. Return `Ok((false, current))` on `observed > revision < RETIRED` while `in_doubt` in `Buckets::put`, or `Error::Denied` after `Unknown` tombstone put in `Buckets::retire` (`F12-11`), or `RegisterError::Denied`/`Unprovisioned` after `Ambiguous` in `create_idempotent`: breaks (6).
- regression sources (authored, not run):
  - Logkeeper (`d6c0a095`, `a1931c2e`): `proto::objects::tests::*`, `keyhome::home::tests::*`;
  - RTDB (`318231d0d3`, `0e53382348`): `rtdb-blob` `lib::tests::*`, `rtdb-store` `register::tests::*`, `value_envelope::tests::*`, `tests/register_contract.rs::*`, `rtdb-cell-records` `records::tests::*`, `rtdb-cell-due` `due_queue::tests::*`, `rtdb-identity-issuer` `pool_domains::tests::*`.
- maps-to: `spec/storage.allium` `CreateOnlyRegister`, `CompareAndSwapRegister`; `02-contract.md`; `01-contract.md` Regime II; `Logkeeper.MutationSettlement`; `08-proof.md` (`P9-08-staged-and-cancel-settlement`).
- Verify: none yet.

## P8-10-authority-and-succession Commit-point epoch-fenced placement, residency, hold-fence park safety, and delayed callback isolation

- status: todo
- Phase 12 source assessment (unverified). PacketSettlement retains every opening through acknowledgement.
  A current seat must still own the sending capabilities after the evidence awaits.
- Phase 11 source assessment. Conditional. writer append arms the guard before scheduling. segment_log.rs checks the sending origin and owned roll after awaits. A final observation cannot exclude later revocation. Placement and restore still need independent correspondence.
- note: Phase 8 lane 10 (`95c46a304e`), Phase 9 lane 10 (`lk:c28543546f` + `780d1d6d`, `rt:53ecdf0fe6` + `1761f5f9d9`), and **Phase 10** (Parent Codex `0e849f355e1f` landing `RTDB.Log.Logkeeper.{tenureAtPrefix, acknowledged_epoch_before_reopening}` and `RTDB.System.Multi.{reopening_fences_acknowledged_writer, readback_distinguishes_roll_from_return}`; Lane 02 `lk:0840467df624` landing `TenureExtends`, `TenureStep`, `TenureHistorySteps`, `HistoryRunSteps`, `OperationAckBinding.liftContinuation`, `effective_append_{roll_preserves,takeover_fences,aba_return_fences,cold_wake_advances}_original_epoch`; Lane 03 `rt:21b67feccd37` + `a5041334e3f8` + `0e6f2fc28194` hardening `Stand::rolled_end -> Option<Lsn>` with `own_segments`, `PreWarmReady.predecessor_epoch`, `PreWarmedTargetHost::{take_staged_for, discard_for}`, `MoveFenceTarget::ExpectedTenure`, `LifecycleActs::{park_seat, roll_seat}`, and deleting unbound `NodeServing::reseal`; adopted via `RT_ADOPT` `bfc0a935d2`). Upgrades and supersedes `P7-10-authority-and-tenure` and retired duplicates `P3 PlacementToken::continues`, `P6-04-placement-is-the-tenure`, `P6-01-tenure-is-an-epoch`, and `P7-11-ideal-to-terminal-log` item 4. Remaining: constructing `WriterFaithfulTenure` from RTDB's persisted opening head CAS versions + roll edges so `A -> Cold -> A` fresh opener is derived rather than premised, plus shell rebinds in `P8-12`. Source only; nothing compiled, tested, linted, generated or proved. Codex owns RTDB proof implementation (`verification/rtdb/**`).
- supersedes: `verification/rtdb/RTDB/Serve/Placement.lean` (stale Phase 3 model: `Head { database, version, segment }`, `Origin`, `CanRoll`, `RollChain`, where `CanRoll` accepted any higher `HeadVersion` on the same database with no `writer_epoch`, no real ownership, no restore, no stale reopen claim, no commit-point action fencing, and no delayed callbacks). Replace `RTDB.Serve.Placement` in full and update `verification/rtdb/TRACE.md` and `verification/rtdb/inventory.tsv`; do not keep the deleted Phase 3 token beside the replacement.
- files:
  - Logkeeper (`c28543546f`, `780d1d6d`): `contract/src/roles.rs` (`Writer::installed_head`), `contract/src/tenure.rs` (`Tenure::{writer, writer_node}`, `TenureEvidence::verify`), `src/{writer.rs, log/genesis.rs, log/heads/seal.rs, log/local.rs}`, `testkit/src/{fault.rs, reference/{heads,hooks,mod,writer}.rs, reference/faults/tests.rs}`.
  - `rust/crates/database/src/attached.rs` (`AttachmentGeneration`, `LocalCatalog::{insert_open, reopen, reopens, reopen_settled, detach, with_current_attachment}`)
  - `rust/crates/session/src/connection/attached_connection.rs` (`SessionPlacement::{check_open, answer_release, while_placed, wait_for_admitted_reopen}`, `Node::admit_attached`)
  - `rust/crates/session/src/serving/held_query_delivery.rs` (`HeldQueryDelivery::before_page`)
  - `rust/crates/cell/src/residency.rs` (`Seated`, `TenancyState`, `Residency::has_unserved_seat`, `Holdings::{attach, swap_state, enter, leave, record_progress}`)
  - `rust/crates/cell/src/lifecycle/seats{.rs, /wake.rs, /parking.rs, /restore.rs}` (`Seats::{seat_from, roll, in_tenure, matches_active_tenure, park_for, seal_park, restore}`, `restore_private`, `expose_stamped_head`; `matches_held_tenure` deleted)
  - `rust/crates/cell/src/lifecycle/{acts.rs, acts/on_writer.rs, acts/restoration.rs}` (`execute_seal_plan_locked`, `on_writer_locked`, `release_unserved`, `restore_locked`)
  - `rust/crates/cell/src/agent/{residency.rs, mover.rs}` (seat-bound `NodeServing::{held_verdict, evict_idle_for_pressure, require_in_tenure, settle_unparked, serve_unparked, park, park_idle_seat, refresh_parked, reseal, prune_history, visit_soon_for, visit, plan_jobs_for, chores_for, needs_reseal_for}`, `Mover::{scope_job_here, maintain_here}`, `Parking::drop`, `InUse::drop`)
  - `rust/crates/cell/src/node_dues.rs` (`NodePoolDueWork::hold_fence_close`, `NodeDueExecutor::{park_if_held, fire_after_erase, fire_hold_fence_close}`)
  - `rust/crates/cell/src/handoff.rs` (`LocalPreWarmTarget::pre_warm_seat`, `PreWarmedSeat::activate_after_fence`)
    The installed predecessor fixes the staged interval, and a fresh observation checks the active seat after replay.
    `System.Multi.RecoveredImage.Election.cut` derives freshness from a changed Hot identity.
    `Suffix.between_heads` derives the intervening decoded fold across a finite Hot history, including equal cuts.
    `Directory.selected_split` locates either a denied decoded transaction or a distinguishing common continuation after installation.
    `Directory.interrupted` recovers the intermediate readers of a held comparison from the admitted decoded run.
    `resolved_by` reduces the original ledger scan to the earliest marked local version per issuer position.
    `outstanding_restart_iff` requires fresh coverage of every omitted original obligation across samples.
    Native completeness of the captured ledger and its mark remains external to this fold.
    `Suffix.selected_summary` and `replay_boundary` relate the writerless opening-root filter to the replayed queue for one ledger sample and a mapped version bound.
    `restored_pair` and `pin_obligation` separate old readers and held catalogs from the new receipt observer.
    Directory.cuts_iff derives matching admission and partial observations from readable status, retry, publish and work probes along the installed paths.
    `Suffix.successors` locates a committed occurrence inside the protected prefix and `Suffix.absorbed` excludes a miss through masking and repeated takeover.
    `RecoveredImage.Protected.selected` binds the returned header and pages to the selected checkpoint before directory hydration.
    `SeatLifecycle::open_reader` takes no independent decoded root.
    Birth decoding, physical catalog reads, retained dependency availability and native failure correspondence remain owed.
    `SeatStatus::opened_checkpoint` captures the hydrated catalog and physical suffix start before catch-up and reports them only after a serving open.
    Binding native packet verification, catalog contents and the scoped seat observations to those ideal steps remains a refinement obligation.
  - `rust/crates/cell/src/lifecycle/region_recovery/source.rs` (`WriterImageSource::capture`, `ResidentTenures::signer`)
  - `rust/crates/tx/src/replay.rs` (`Committed::{contains_root_publish, verify_branch_prefix}`)
  - `rust/crates/writer/src/{due.rs, recovery.rs, pipeline/{seat.rs, park.rs, flush.rs, restore.rs, erasure.rs, writer.rs, writer/publication.rs}}` (`DueSet::apply_report` cover-park merge on `Ordering::Less`, `Won::failover`, `Withdrawn::reseal`, `SeatLifecycle::{open_writer_with_grant, open_writer, roll, park_cold_with, seal_parked_under}`, `take_reusable_prewarmed`, `SeatStatus::tenure`, `seat_version`, `WriterStatus.seat`, `WriterHandle::{owns_observed_head, matches_observed_head}`, post-await authority checks in `advance_idle_owner_time` / `advance_receipt_witness`, `report_due`, `report_collection`, `retire_staged_payload_keys`, `Forks::{restore_under_party, reconcile_awake_row_deadlines}`)
  - `rust/crates/log/src/{scoped_head.rs, seat.rs, segment_log.rs}` (`roll_epoch` verifying `db`/`pool`/`version+1`/`writer`/`writer_node`/`Predecessor::Segment`, `HeadObservation::{matches_segment_tenure, matches_owned_tenure}`, `Stand::installed_head`, `Seat::{observe_head, observe_head_at, owns_observed_head, matches_observed_head, recover_append, install_rolled}`, `SeatedLog::{head_epoch, matches_observed, owns_observed, installed_head}`, `restore_register_cas`, `cancel_unstarted_restore`, `cancel_fenced_empty_restore`)
  - Phase 9 `10-proof.md` obligations `P10-01`..`P10-06`: writer-faithful `roll_epoch` tenure partition (`Logkeeper.Ideal.Export.WriterFaithfulTenure`), exact CAS-installed `Writer::installed_head` binding across immediate takeover, capability-less `Seat::recover_append` continuous lineage & changed-branch prewarm rejection (`verify_branch_prefix`), `DueSet::apply_report` cover-park vs surviving-writer due monotonicity (`C12-19`), post-await authority & `Arc<Seat>` pointer-identity callback isolation, and late acknowledged prefix within valid tenure (`02`/`03` seam).
  - `spec/{log.allium, control-plane.allium}`
- model (replacement for `RTDB.Serve.Placement`):
  ```lean
  structure Token where
    database : Nat
    epoch : Nat
    deriving DecidableEq, Repr

  def Token.continues (current earlier : Token) : Bool :=
    current == earlier

  inductive HeadKind where
    | hot (writer : Nat) (epoch : Nat) (segment : Nat)
    | cold (epoch : Nat)
    | ended
    deriving DecidableEq, Repr

  structure RegisterHead where
    version : Nat
    kind : HeadKind
    deriving DecidableEq, Repr

  inductive HeadTransition where
    | birth
    | coldWake (writer : Nat) (segment : Nat)
    | sameWriterRoll (writer : Nat) (priorEpoch : Nat) (nextSegment : Nat)
    | annexWrite
    | takeover (writer : Nat) (segment : Nat)
    | handoff (successor : Nat) (segment : Nat)
    | movePool (destPool : Nat)
    | park
    | restoreCold (successorEpoch : Nat)
    | stampedRestore (preservedEpoch : Nat)
    | cancelledPrivateRestore (nonce : Nat)
    | terminate
    deriving DecidableEq, Repr

  /-- Commit-point action gated by an observed (database, epoch, segment) witness or Logkeeper head/segment CAS. -/
  inductive CommitAction where
    | append (segment : Nat)
    | parkCover (epoch : Nat) (segment : Nat)
    | parkSeal (expectedVersion : Nat) (segment : Nat)
    | restoreRowDeadlines (expectedVersion : Nat) (epoch : Nat) (segment : Nat)
    | restoreNoOp (epoch : Nat) (segment : Nat)
    | tenureSign (epoch : Nat) (segment : Nat)
    | holdFenceCloseSettle (epoch : Nat)
    | answerRelease (token : Token)
    | preWarmActivate (targetDb : Nat) (predEpoch : Nat) (wonDb : Nat) (wonEpoch : Nat)
    deriving DecidableEq, Repr

  structure SeatRef where
    id : Nat
    token : Token
    segment : Nat
    liveWriterRole : Bool
    served : Bool
    deriving DecidableEq, Repr

  structure CatalogSlot where
    attached : Option (Nat × Token)        -- (attachmentId, placement token)
    reopenClaim : Option (Nat × Token)     -- (claimId, placement token being reopened)
    deriving DecidableEq, Repr
  ```
- propositions (quantifying over asynchronous interleavings between check and commit):
  1. **Carried epoch, segment binding & register monotonicity.** Along every public head history of database `d`, `head.version` increases strictly on every non-cancelled transition; `epoch <= head.version`; every tenure-starting `Hot` seal (`coldWake`, `takeover`, `handoff`, `resume`) installs `epoch = next.version` strictly above all prior versions and epochs; `sameWriterRoll` and `annexWrite` alone preserve `epoch`. Every held seat installed by `Seats::seat_from`, `Seats::roll`, or `PreWarmedSeat::activate_after_fence` satisfies `seat.token.database = d ∧ seat.token.epoch = head.epoch ∧ seat.liveWriterRole = true`, and `PreWarmedSeat::activate_after_fence` rejects `wonDb ≠ targetDb` or `wonEpoch ≤ predEpoch`.
  2. **Placement exactness.** For two public attachments `a, b` of `d`, `b.token.continues a.token = true` iff every public transition strictly between `a` and `b` is `sameWriterRoll` or `annexWrite`. Takeover, handoff (away and back to the same node), park + cold wake, pool move (away and back), committed restore + wake, stamped restore + wake, and terminal End all yield `continues = false`.
  3. **Reopen claim eviction & `answer_release` atomicity.** `insert_open(t_new)` atomically clears any `reopenClaim` with `!t_new.continues(t_old)` and wakes waiting stale sessions; `check_open` admits a reopen claim only when `attached = none`; `answer_release` holds the catalog read lock across minting `AnswerRelease` (`with_current_attachment`) and waits only across same-tenure reopens.
  4. **Commit-point stale-authority rejection (`C15-16`).** Across every asynchronous interleaving where a takeover/park/restore/end supersedes `(epoch, segment)` between initial admission and effect:
     - `append` and `parkSeal` are rejected at Logkeeper's segment fence / head-version CAS (`Refusal::Fenced` / `HeadMoved`);
     - `parkCover` (`Seats::{park_for, seal_park}`) and `park_cold_with` reject before arming maintenance, certifying a park image, or reporting `ReportPosition::cover(successor)` and release the stale seat;
     - `restoreNoOp` and `restoreRowDeadlines` (`Forks::{restore_under_party, reconcile_awake_row_deadlines}`) reject on `(segment, epoch)` mismatch (including across `HeadMoved` retries) instead of returning false `Undo::Nothing` or overwriting a successor tenure's row-deadline roots;
     - `restore_locked` with `keep_as = Some(_)` rejects `target == frontier` no-op if standing or frontier changed during the pre-restore fork, and `SealOp::Restore` releases any local tenancy immediately upon seal confirmation;
     - `tenureSign` (`WriterImageSource::capture`, `SeatStatus::tenure`) rejects superseded `(segment, epoch)` with `Fenced` instead of exporting or signing a recovery certificate;
     - `holdFenceCloseSettle` (`fire_hold_fence_close`, `fire_after_erase`, `NodePoolDueWork::hold_fence_close`, `Mover::{scope_job_here, maintain_here}`) runs tenure hygiene / `require_in_tenure` before settling locally or returning `HoldCloseOutcome::Nothing`.
  5. **Hold-fence park-failure safety & liveness (no stranded unserved seat).** Whenever `fire_hold_fence_close`, `fire_after_erase`, `park_if_held`, `on_writer_locked`, `park`, `park_idle`, or `refresh_parked` finishes outside an active serving loop, `has_unserved_seat = false`. On hold-fence park failure: pre-fence failure (`UncertifiedCoverage`, `read_standing`/`derive`/cover error) invokes `release_unserved` (`TenancyState::Released`, retry owned by `DueRunner` + `DueKind::Awake`); post-fence failure (`tail_moving`, `seal_park` error) releases the fenced seat (`TenancyState::Released`, retry owned by `DueRunner` + `DueKind::Awake` / `Won::failover`).
  6. **Delayed callback isolation & cancelled private restore isolation.** Exact `Seat` pointer fencing (`Parking::drop`, `InUse::drop`, `record_progress`, `plan_jobs`, `prune_history`) + `DueSet::apply_report` rank + `P6-06-cancelled-restore` isolation (cancelled private restore never enters `Residency`/`LocalCatalog` and advances the physical revision).
- refinement map:
  - `Token.{database, epoch}` ↔ `rtdb_database::attached::AttachmentGeneration.{database, writer_epoch}`
  - `CatalogSlot.{attached, reopenClaim}` ↔ `LocalCatalog.{value, reopening}` (`insert_open`, `reopen`, `reopens`, `reopen_settled`, `with_current_attachment`)
  - `SeatRef.{id, token, segment, liveWriterRole, served}` ↔ `TenancyState::Held(Seated)` + `WriterStatus::role` + `Entry.attachment` (`has_unserved_seat`)
  - `CommitAction.parkCover` ↔ `Seats::{matches_held_tenure, park_for, seal_park}`
  - `CommitAction.parkSeal` ↔ `SeatLifecycle::{park_cold_with, seal_parked_under}` → `DatabaseLog::seal_park`
  - `CommitAction.restoreRowDeadlines` / `restoreNoOp` ↔ `Forks::{restore_under_party, reconcile_awake_row_deadlines}`, `LifecycleActs::restore_locked`
  - `CommitAction.tenureSign` ↔ `WriterImageSource::capture`, `SeatStatus::tenure`, `ResidentTenures::signer`
  - `CommitAction.holdFenceCloseSettle` ↔ `NodeDueExecutor::fire_hold_fence_close`, `NodePoolDueWork::hold_fence_close`, `Mover::scope_job_here`, `NodeServing::require_in_tenure`
  - `CommitAction.answerRelease` ↔ `SessionPlacement::answer_release` (`with_current_attachment`)
  - `CommitAction.preWarmActivate` ↔ `PreWarmedSeat::activate_after_fence`
- rejection histories (all 10 Phase 7 histories plus 6 Phase 8 interleavings):
  1–10. Takeover+ABA with held reopen claim; Park+cold wake; Committed restore+wake; Stamped restore+wake; Cancelled private restore; Stale `on_writer` seat; Failed park after fenced roll; Transient due wake on parked non-suspended db; Mismatched `PreWarmedSeat`/`seat_from` role; Delayed callbacks after seat replacement.
  11. **Hold-fence park failure (pre-fence & post-fence):** `fire_hold_fence_close` wakes cold `issuer` (unserved seat), then `park` fails with `UncertifiedCoverage` or `seal_park` error → `release_unserved` / `seal_park` leaves `TenancyState::Released`, `has_unserved_seat = false`, returns `Err` so `DueRunner` retries `HoldFenceClose`, and `DueKind::Awake` guarantees recovery.
  12. **Stale local / forwarded `HoldFenceClose` or `Maintain`:** Node N holds stale epoch 3 after Node M took over at epoch 5 → local `fire_hold_fence_close` / `NodePoolDueWork::hold_fence_close` runs `release_stale` and forwards to Node M; forwarded `Mover::{scope_job_here, maintain_here}` fails `require_in_tenure` and releases stale seat instead of returning `HoldCloseOutcome::Nothing`.
  13. **Stale park cover report:** Node N holds stale epoch 3 while Node M holds epoch 5 → `Seats::{park_for, seal_park}` rejects before arming `DueKind::Maintenance` or reporting `ReportPosition::cover(6)` and releases epoch 3.
  14. **Restore-in-place racing takeover (`Undo::Nothing` & `reconcile_awake_row_deadlines`):** Epoch 3 calls `restore_to` while epoch 5 took over before `Undo::Nothing`, or right after `append_restore` before `reconcile_awake_row_deadlines` → rejected with `no_writer` instead of false `Ok(Restored)` or overwriting epoch 5's `row_deadline_roots`.
  15. **Regional recovery signing under superseded epoch:** Epoch 3 superseded by epoch 5 before `WriterImageSource::capture`, `SeatStatus::tenure`, or `park_cold_with` certification → rejected with `Fenced` / `no_writer`.
  16. **Pre-warmed activation with cross-database `Won` & pre-restore fork head move:** `PreWarmedSeat::activate_after_fence` with `Won` for `D2 ≠ D1` shuts down `handle` and fails `TAKEOVER`; `restore_locked` with `keep_as = Some(_)` rejects no-op restore with `HEAD_MOVED` if head moved during fork.
- negative controls (each mutant must fail the corresponding law):
  - (a)–(g): Phase 7 controls (`CanRoll` restoration; omit `insert_open` eviction / `database().is_err()`; omit `while_placed` in `answer_release`; omit role/epoch checks in `seat_from`/`roll`/`activate_after_fence`; revert `settle_unparked`/`transient`; omit `run_hygiene` in `on_writer_locked`; omit `ptr_eq` in `plan_jobs`/`prune_history`/`Parking::drop`/`InUse::drop`).
  - (h) Omit `if parking.is_err() { self.acts.release_unserved(issuer).await; }` in `fire_hold_fence_close`: breaks (5) on History 11.
  - (i) Omit `require_in_tenure` in `Mover::scope_job_here` or `release_stale` in `NodePoolDueWork::hold_fence_close` / `fire_hold_fence_close`: breaks (4) on History 12.
  - (j) Omit `matches_held_tenure` / segment check before `report_due` in `Seats::seal_park`: breaks (4) on History 13.
  - (k) Omit `(seat_segment, writer_epoch)` check in `Forks::{restore_under_party, reconcile_awake_row_deadlines}`: breaks (4) on History 14.
  - (l) Omit `observe_head()` tenure check in `SeatStatus::tenure` / `WriterImageSource::capture` / `park_cold_with`: breaks (4) on History 15.
  - (m) Omit `won.log.database() != self.ready.db_id.uuid()` check in `PreWarmedSeat::activate_after_fence` or `keep_as` re-check in `restore_locked`: breaks (1)/(4) on History 16.
- pre-existing shell drift (`standing.json:55`), `hold-close-due.json:58` rebind, and `TRACE.md:153` re-point moved to `P8-12-stale-shells-and-dependencies`.
- regression sources (authored, unrun):
  - `rust/crates/cell/src/handoff.rs` `tests::prewarmed_seat_refuses_activation_for_another_database` (`95c46a304e`)
  - `rust/crates/writer/src/pipeline/seat.rs` `a_superseded_writer_refuses_tenure_signing_and_restore` (`95c46a304e`)
  - `rust/crates/database/src/attached.rs` `placement_tests::{a_claim_held_across_a_takeover_does_not_join_the_tenures, a_placement_is_continued_exactly_within_its_own_tenure}`
  - `rust/crates/cell/src/agent/residency.rs` `{unserved_held_seat_is_distinguished_from_serving_and_released, requests_and_progress_follow_the_owning_attachment}`
  - `rust/crates/host/tests/cell.rs` `{a_session_reads_on_across_a_fenced_self_seal, a_park_and_a_wake_on_the_same_node_end_a_sessions_placement, a_handoff_away_and_back_ends_a_sessions_placement, a_statement_prepared_before_a_handoff_away_and_back_is_not_delivered, a_failover_back_ends_a_sessions_placement, a_restore_in_place_ends_a_sessions_placement, a_pool_move_away_and_back_ends_a_sessions_placement, a_drop_ends_a_sessions_placement}`
- maps-to: `spec/log.allium` `HeldSeatAnswersOnlyForItsTenure`, `SegmentFenceRejectsStaleEpoch`; `01-contract.md` §1 (`τ Tenure`) & §2; `verification/rtdb/TRACE.md` (`RTDB.Serve.Placement`, `RTDB.Writer.Tenure`).
- Verify: none yet.

## P7-01-durable-mutation-algebra Connect RTDB durable-mutation consumers and `HeadTrace` settlement to Logkeeper `law::mutation` and `HeadSettlement`

- status: todo
- note: Phase 7 lane 01, consolidated in Phase 8 lane 12 with `P7-11-head-settlement-and-register-algebra` (retired duplicate; Regime II register details live in `P8-02-shared-mutation-settlement`, provider settlement in `P8-08-provider-settlement`, upstream Lean adoption in `P8-11-logkeeper-formal-exports`). Implementation only; nothing compiled, proved, tested, linted or generated. Binds Logkeeper `HeadTrace` ↔ `HeadSettlement` (`Logkeeper.Composition`), `logkeeper_law::mutation` (`Logkeeper.MutationSettlement`, landed in Logkeeper `9c99db93`), `logkeeper_proto::put_if_exact`, and `logkeeper_contract::{settle_annex_outcome, annex_conflict, Versioned::seal_over}`.
- files: planned new `verification/rtdb/RTDB/Log/Seal.lean` (extending M29), existing `verification/rtdb/RTDB/Reclaim/{PlacedRegister,Provider}.lean`, `verification/rtdb/RTDB/Serve/{SealEvidence,RestoreChain}.lean`; production `rust/crates/log/src/scoped_head.rs` (`commit_head`, `commit_exact_control`, `check_seal_predecessor`, `cancel_unstarted_restore`, `cancel_fenced_empty_restore`), `rust/crates/keys/src/keyrings/keyring.rs` (`Keyrings::update`), `rust/crates/blob/src/publish.rs` (`create_content`). Upstream Logkeeper laws: `law/src/mutation.rs`, `proto/src/objects.rs`, `contract/src/verify.rs`, `verification/lean/Logkeeper/{HeadSettlement,MutationSettlement,Composition}.lean` (`9c99db93`). Concrete RTDB register implementation unified onto `logkeeper-law` in RTDB `318231d0d3` (`P8-02-shared-mutation-settlement`).
- definitions:
  - Five independent basis coordinates `(ι Identity, τ Tenure, ε Evidence, θ Time, ρ Reachability)` (`P8-01-basis-independence`) across Regime I (immutable publication), Regime II (mutable tagged register with fresh non-nil `WriteId` decomposed by `(can_replace, can_delete)`), and Regime III (monotone-versioned head/keyhome/witness).
  - Monotone send-doubt latch `MutationSends`: `in_doubt' = in_doubt ∨ (sent = Unknown)`; once `in_doubt = true`, any later `Refused` or loop exhaustion yields `Attempt::Settle` (unknown), never a definite non-application error.
- obligation:
  1. **`Ideal.Sys` head history discharges `HeadSettlement` premises.** Lift Logkeeper's `HeadTrace` invariant (`head_trace_ends_final`, `head_trace_last_seal`, `head_trace_settle_landed_installs_hot`, `head_trace_settled_lost_never_landed`) into `RTDB.Log.Seal`, discharging `HeadSettlement.EndsFinal` and `HeadSettlement.LastSeal` over non-cancelled linear histories rather than taking them as free hypotheses.
  2. **Cancelled private restore boundary (`C13-13`, `P6-06-cancelled-restore`).** State explicitly that `ScopedHeadRegisters::cancel_*_restore` rewrites the base `HeadRecord` version under the next 16-byte checked physical revision. Prove under X-2 (single-send conditional atomicity) and X-1 (`A-s3-etag-injective`) that pre-cancel conditional writes tagged with pre-cancel bytes fail `412` on S3, GCS, and Azure, so `HeadSettlement` applies to the surviving post-cancel linear history. (Non-entry of the private writer into `Residency`/`LocalCatalog` is a separate `P7-10` / `P7-11-trust-assumption-register` premise.)
  3. **Exact-byte head CAS settlement (`ScopedHeadRegisters::commit_head`).** Show `commit_head` refines `logkeeper_proto::put_if_exact`: definite `Lost`/`Denied`/`Refused`/`Busy`/`Failed`/`Unprovisioned` skips read-back; `Ambiguous` wins only on exact byte read-back and otherwise stays `RegisterError::Ambiguous` (never downgrading to `Busy` or `Lost`).
  4. **Exact-successor annex / control settlement (`ScopedHeadRegisters::commit_exact_control`).** Show that on `RegisterError::Ambiguous`, `commit_exact_control` settles `Ok(current)` only when `current.head.version == expected + 1`, `current.last_seal == observed.last_seal` (no seal won `expected + 1`), `current.head.value` is not `Head::End`, and `current.head.annex == record.annex`; settles `Refusal::Ended` when `Head::End` won `expected + 1` (or on `Lost` against `Head::End`), `Refusal::HeadMoved` when another open write or seal won `expected + 1`, and `WriteError::Unknown(Register)` for `version <= expected` or `version > expected + 1` (closing `F7-01-1` and `A -> B -> A` false `Landed`).
  5. **Split-preserving predecessor check (`check_seal_predecessor`).** Show `check_seal_predecessor` preserves `Refusal::Ended` when `current` is `Head::End { cause: Split, .. }` (even when `expected == current.version`, as invoked by `database_scope.rs`) and delegates version-mismatch and `u64::MAX` `Exhausted` checks to `Versioned::seal_over`.
  6. **Monotone send-doubt preservation in `Keyrings::update` and `publish::create_content`.** Show that once any `home.commit` returns `Err(Error::Unsettled(msg))`, `Keyrings::update` latches `MutationSends` (`Sent::Unknown`) and never downgrades a subsequent `home.read` failure/absence, `change` refusal, `Held::Absent`, definite `home.commit` error, or `RETRIES` exhaustion (`Error::Busy`) into a definite error; only exact payload match settles `Ok(KeyringCommit::Behind | InStep)` and a settled tombstone in both buckets settles `Err(Error::Punctured)`. In Regime I (`publish::create_content`), once any `store.create` returns `Err(Error::Remote)`, a subsequent definite refusal (`IoLaneFull`, `PermissionDenied`, etc.) on a resend returns the preserved `Error::Remote` (unknown); only `Created` or `Occupied` + exact `(size, sha256)` read-back settles `Ok(Published)`, and mismatched bytes settle `Err(Error::ConflictingObject)`.
- refinement map: `HeadTrace` to `ScopedHeadRegisters` post-cancel CAS sequence; `MutationSends` to `logkeeper_law::MutationSends` / `logkeeper_proto::MutationSends`; `commit_head` to `logkeeper_proto::put_if_exact`; `commit_exact_control` to `logkeeper_contract::{settle_annex_outcome, annex_conflict}`; `check_seal_predecessor` to `Versioned::seal_over` plus the `EndCause::Split` guard.
- maps-to: `spec/rtdb.allium` § Durable mutation algebra & X-2; `spec/log.allium` `HeadSealIsTheOnlyAuthorityChange`, `UnknownSealSettledByTheHead`; `spec/storage.allium`; Logkeeper `docs/endgame/SPEC.md` §9.4 & `verification/PROOF-TASKS.md` `DURABLE-MUTATION-ALGEBRA`, `SEAL-UNKNOWN-SETTLED`.
- negative controls (each ablates one guard/premise and must falsify the named obligation):
  - (a) `commit_exact_control` returning `Ok(current)` when an `End` or open seal wins `expected + 1` with identical annex bytes (`F7-01-1`), or when `A -> B -> A` returns the same annex at `expected + 2`: falsifies (4).
  - (b) `commit_exact_control` returning `Refusal::HeadMoved` instead of `Refusal::Ended` when `Head::End` displaced the control write: falsifies (4).
  - (c) `check_seal_predecessor` dropping the `EndCause::Split` check before calling `seal_over(current.version)`: admits a seal over a split head when `expected == current.version`, falsifying (5).
  - (d) `Keyrings::update` returning `Error::Busy` on retry exhaustion or a later definite error after an earlier `Error::Unsettled` on the same update call: falsifies (6).
  - (e) `publish::create_content` returning definite `Error::IoLaneFull` on resend #2 after resend #1 returned `Error::Remote`: falsifies (6).
  - (f) Cancelled restore reusing the pre-cancel header bytes without a fresh nonce: breaks single-write `History` uniqueness and admits delayed pre-cancel puts (`C13-13`), falsifying (2).
- regression source (unrun): `scoped_head.rs` `an_ambiguous_control_write_rejects_winning_seal_end_and_aba_return`; `keyrings.rs` `a_keyring_update_preserves_unsettled_across_later_errors_and_exhaustion`; `publish.rs` `an_immutable_create_preserves_unknown_when_a_resend_is_refused`.
- Verify: `lake build RTDB.Log.Seal RTDB.Reclaim.PlacedRegister RTDB.Serve.SealEvidence RTDB.Serve.RestoreChain` from `verification/rtdb` (after Codex implements `RTDB.Log.Seal` and these obligations).

## P7-04-lease-and-expiry-margins Apply X-7 clock bounds and rate margins to leases, pins, retention, scheduled work, and retry horizons

- status: todo
- note: Phase 7 lane 04 (`ade8643bc3`), normalized and reconciled in Phase 8 lane 12 with Lane 01 (`38147f97`/`2d83056b63`), Lane 04 + Cut 2 (`fc7c0b02`, `dcf5060bf4`, `1091224031`, Bijection `17361c2a547`: keeper-signed per-answer `ClockBounds`, `observe_clock_bounds`, `has_head_lease_with_rate`, `seat_refused_with_rate`, `through_suspend()` `rtdb_value::lapse::held_for`, retiring `D-clock-config` on RTDB), Lane 05 (`8a82a62d15`, four-tier `WitnessedLower`/`lapsed_deadline` single-widening fold deleting `safe_folded_lower`/`lapsed_with_margin`/`safe_expiry_lower` and closing `F15-P8-2`..`F15-P8-4`), Phase 1Q 03 (`eab8a63da1`), and `P7-11-authenticated-time-and-x7-composition` item 5 (retired duplicate). Codex-owned RTDB proof implementation.
- depends-on: `P7-03-clock-uncertainty`, `P8-01-basis-independence`, `P8-04-universal-clock-contract`, `P8-05-temporal-evidence-types`, `P6-08-bounded-identity-reclaims-its-row`, `One lapse law`
- files:
  - `verification/rtdb/RTDB/Serve/Lease.lean`, `verification/rtdb/RTDB/System/Params.lean` (`RTDB.Erase.Timed` archived by Phase 19 lane 04: its arm/withhold design is deleted, and deadlines are `Logkeeper.WitnessedTime` arm and before)
  - `rust/crates/value/src/lapse.rs`: `lapsed`, `lapsed_deadline`, `RawSignedLower`, `WitnessedLower`, `rate_inflated`, `deadline_with_rate_margin`, `holder_lease_holds`, `renewal_notice_sufficient` (`2d83056b63`, `8a82a62d15`)
  - `rust/crates/deploy/src/{config.rs, deployment.rs}` (`ClockBoundsConfig`, `resolved_clock_bounds`) & `rust/crates/host/src/logkeeper_logs.rs` (`dcf5060bf4`)
  - `rust/crates/log/src/restorable_floor.rs` (`record_release`) & `rust/crates/log/src/database_scope.rs` (`segment_key_lease_deadline`, `clock_bounds`, `observe_clock_bounds`)
  - `rust/crates/cell-due/src/due_runner/firing.rs` (`run_claimed`, `rtdb_value::lapse::held_for`, `claim_monotonic_exhausted`, `claim_lease_exhausted`, `DueRunnerConfig.clock_bounds`)
  - `rust/crates/history/src/history_pin.rs` (`HistoryPinState::holds`, `CursorPinWindow::starting_for`) & `rust/crates/writer/src/pipeline/{backup.rs, writer.rs, writer/append.rs}` (`update_cursor_pin`, `order_cursor_pin`, `Authority::witnessed_lower`)
  - `rust/crates/fold-persisted/src/meta/fold_meta.rs` (`witnessed_lo`, `effective_retry_floor`) & `rust/crates/fold-persisted/src/history/{mod.rs, scoped_hold.rs, pins.rs}` (`witness`, `live_scoped_hold_floor`, `hold_scoped`)
  - `rust/crates/cell-records/src/timing.rs` (`receipt_watermark_cutoff`, `receipt_watermark_cutoff_for_bounds`)
- obligation:
  - Under `spec/rtdb.allium` Premise ledger X-7 and X-5, where Logkeeper `law::quorum_time_bounds` yields `earliest_end_us = raw_lo - max_ahead_us <= t_end` and `t_begin <= latest_begin_us = raw_hi + max_behind_us`, and X-5 bounds local elapsed time by `max_rate_ppm`:
    1. **One lapse law (`IrreversibleLapseSound`):** For any protective claim (history pin, cursor pin, scoped hold, fork terminal-retention hold, dropped-DB retention hold, retry receipt, adapter receipt, publication staging release) with deadline `D`, `lapsed_deadline(D, safe_lower)` holds only when `t_end >= D` in true time, and `lapsed_deadline(D, None)` is always `false` (silence never lapses), with `max_ahead_us` subtracted **exactly once** at the Logkeeper-to-RTDB boundary (`P8-05-temporal-evidence-types`).
    2. **Key-lease collection wait (`KeyLeaseWaitSound`):** When `KeyHome` caches a segment key at true time `t_0 <= now.upper()` and evicts after `L_KEY` on its local `BootClock` (rate error `<= max_rate_ppm`), eviction completes by true time `t_evict <= now.upper() + key_lease_wait_us(L_KEY, max_rate_ppm)` (via `rate_max_elapsed_us` + `LEASE_PRECISION_US`). The home's own policy sets that rate, which the collector's round does not state, so `WitnessedDeadline::after_key_lease` takes `MAX_CLOCK_RATE_PPM`, the largest rate any policy admits. Certifying release only on `until.judge(later) == Verdict::Past` proves `t_certify >= t_evict`.
    3. **Monotonic due-claim holder exclusion (`DueClaimNoOverlap`):** Anchoring `last_confirmed_send` and `last_confirmed_boot` (`through_suspend()`) BEFORE sending `Attempt::Claim` / `Attempt::Renew`, failing closed to `Duration::MAX` if boot clock disappears or regresses (`rtdb_value::lapse::held_for`, `dcf5060bf4`), and stopping when `!holder_lease_holds(elapsed, ceiling, skew_budget, bounds.max_rate_ppm)` guarantees the runner stops strictly before a successor can overlap across backwards wall-clock jumps, host suspend, or stalled renewal RPCs.
    4. **Cursor pin warning-to-renewal continuity (`CursorPinSupersedeNoStarvation`):** `CursorPinWindow::starting_for` enforces `CURSOR_PIN_NOTICE > bounds.max_behind_us + bounds.max_ahead_us` and `warn_at > witnessed_upper`, `update_cursor_pin` treats any repeat `Enroll` with `witnessed.upper() >= warn_at` as a superseding re-enrollment, and `order_cursor_pin` prediction agrees identically with the deterministic head fold (`8a82a62d15`, closing `F15-P8-3`).
    5. **Retry horizon admission-vs-reclamation safety (`RetryReclaimNeverPrecedesRefusal`):** Whenever `reclaim_floor <= admit_floor` and every admission, status (`anchored_tx_status`), and reclamation consumer derives monotonically from one widened `effective_retry_floor` (`8a82a62d15`, closing `F15-P8-4`), no reclaimed receipt row can ever be admitted as unused or judged inconsistently.
    6. **Lifecycle receipt watermark margin (`WatermarkPreservesSkewAdmitted`):** `receipt_watermark_cutoff_for_bounds(safe_lower_ms, RETRY_FOR, bounds)` reserves `RETRY_FOR` plus configured future skew so no lifecycle key admitted at `issued_at <= now + max_future_skew` is expired before `RETRY_FOR` true time elapses.
- limits: client-side Bijection `bijection-store` (`ReadLease` / `Pin::should_renew_with_bounds`, `17361c2a547`) defaults to `ClockBounds::DEFAULT` unless callers construct via `*_with_bounds` (`P7-11-trust-assumption-register`).
- negative controls (each ablates one guard/premise and must falsify the named obligation):
  - (a) Omit `rate_inflated` / `rate_max_elapsed_us` in `record_release` / `segment_key_lease_deadline` (or take the collector's own `500 ppm` while a reader runs under a `3_000 ppm` policy): breaks (2) when `BootClock` runs slow.
  - (b) Revert `claim_lease_exhausted` in `due_runner/firing.rs` to check wall clock only, or omit suspend-counting `held_for`: breaks (3) on backwards wall-clock jump or host suspend.
  - (c) Revert `backup.rs` to `witnessed.lower() < warn_at`: breaks (4) when `witnessed.lower() < warn_at <= witnessed.upper()`.
  - (d) Compare raw `RawSignedLower` directly against a deadline without `widen_once` (compile-fail in `8a82a62d15`), or re-subtract `max_ahead_us` on replay: breaks (1) (`F15-P8-2`).
  - (e) Allow `reclaim_floor > admit_floor` or compare `anchored_tx_status` on raw `lo` against widened admission: breaks (5) (`F15-P8-4`).
  - (f) Omit `max_future_skew_millis` subtraction in `receipt_watermark_cutoff_for_bounds`: breaks (6) for a key issued `+max_future_skew` ahead.
- regression sources (authored, unrun):
  - `rust/crates/value/src/lapse.rs` `tests::{rate_inflated_covers_slow_boot_clock_and_timer_precision, holder_lease_holds_reserves_skew_budget_and_two_sided_rate_drift, renewal_notice_separates_progress_margin_from_uncertainty_band}` + `lapsed_deadline` compile-fail doctest (`8a82a62d15`)
  - `rust/crates/cell-due/src/due_runner/firing.rs` `tests::{a_backwards_wall_clock_jump_cannot_extend_an_expired_due_claim, a_forward_wall_skew_or_rate_margin_boundary_stops_conservatively}` (extended in `dcf5060bf4`)
  - `rust/crates/history/src/history_pin.rs` `tests::cursor_pin_starting_for_rejects_enrollment_whose_warning_is_already_passed_by_upper_bound` (extended in `dcf5060bf4`)
  - `rust/crates/log/src/restorable_floor.rs` `tests::a_collection_receipt_waits_for_the_persisted_lease_deadline`
  - `rust/crates/cell-records/src/timing.rs` `tests::receipt_watermark_cutoff_reserves_retry_window_and_future_skew`
  - `rust/crates/writer/src/pipeline/writer/append.rs` `tests::{witnessed_lower_subtracts_seat_max_ahead_us_before_admit_before_refusal, pending_lower_prediction_matches_deterministic_fold_across_x7_margin}` (`8a82a62d15`)
  - `rust/crates/tx/src/transact/tests.rs` `anchored_tx_status_and_admit_key_agree_across_x7_ahead_margin` (`8a82a62d15`)
- maps-to: `spec/reclamation.allium` `ClaimEnd`; `spec/history.allium` `DurableCursorPin`; `spec/rtdb.allium` X-5, X-7.
- Verify: `lake build RTDB.Serve.Lease RTDB.System.Params` from `verification/rtdb` (after Codex implements these obligations).

## P7-07-abandoned-birth-completion Abandoned admitted births and unsealed forks settle durably without ever retiring a born child

- status: todo
- note: Phase 7 lane 07 (`3cccedc68f`), normalized in Phase 8 lane 12. Source only; nothing compiled, tested, linted, generated, or proved. Codex owns RTDB proof implementation (`RTDB.Serve.ForkBirthRetention`).
- files: `rust/crates/log/src/ended.rs` (`LogEnded::from_unborn_receipt`, `LogEnded::unsealed_fork`), `rust/crates/cell/src/lifecycle/acts.rs` (`AbandonedUnborn`, `LossSuccessorStatus`, `HeadAuthority::{retire_abandoned_unborn, arm_unbound_birth, clear_unbound_birth, arm_unborn_disposal, loss_predecessor, loss_successor_status}`), `rust/crates/cell/src/lifecycle/pool_heads.rs` (`PoolHeads::{retire_abandoned_unborn, loss_successor_status}`), `rust/crates/cell/src/lifecycle/node_heads.rs`, `rust/crates/cell/src/lifecycle/seats/birth.rs` (`Seats::{birth, arm_unbound_birth, clear_unbound_birth, arm_unborn_disposal, loss_predecessor}`), `rust/crates/cell/src/lifecycle/acts/birth.rs` (`birth_under_turn`, `discard_under_turn`), `rust/crates/cell/src/lifecycle/acts/terminal.rs` (`end_unbound_locked`, `declare_lost`), `rust/crates/cell/src/disposal.rs` (`ObservedHead`, `HeadRegisters::head`, `RegisterDisposer::drop_proven`, `DisposalRunner::dispose_until`), `rust/crates/cell/src/node_dues.rs` (`NodeDueExecutor::{run_dispose, run_purpose}`), `rust/crates/cell-due/src/due_runner/firing.rs`.
- propositions:
  1. **Mutual exclusion of unborn retirement and birth head.** For any database id `d`, Logkeeper's head slot admits either `HeadSlot::Head` (born) or `HeadSlot::RetiredUnborn` (fenced unborn), never both; `retire_abandoned_unborn` fails closed on `Unknown` and returns `Occupied` whenever a head already exists.
  2. **Bound, attached, and accepted-loss protection.** `end_unbound_locked` never drops or retires a database that is bound by name, attached as a fork, or accepted as the successor of an `End{Lost}` head; a declared-loss successor whose seal can still land (`loss_can_land`) is deferred retryably (`LOG_BUSY`), born or not, never ended prematurely; on `AbandonedUnborn::Occupied`, `end_unbound_locked` re-checks bindings before touching the head.
  3. **End-to-end unborn and unsealed-fork disposal.** Any `HeadSlot::RetiredUnborn` slot constructs `LogEnded::from_unborn_receipt` (`EndKind::Unborn`), completes storage disposal without requiring a head record, and authorizes control-plane `RegisterDisposer` via `ObservedHead::RetiredUnborn`; an unsealed fork ended at its inherited cut with no root register upgrades to `EndKind::UnsealedFork` and disposes without a child root.
  4. **Keeper-time pacing.** `DueKind::Unbound` and `DueKind::Fork` fire only once `rtdb_value::lapse::lapsed(deadline, Some(witnessed_lo))` holds; a local wall clock never expires them early.
- refinement map: head slot to `logkeeper_contract::HeadSlot`; unborn disposal witness to `LogEnded::from_unborn_receipt` (`EndKind::Unborn`); unsealed fork witness to `LogEnded::unsealed_fork` (`EndKind::UnsealedFork`); register disposal proof to `ObservedHead::RetiredUnborn` -> `DropProof::Proven`.
- separating histories:
  - (H1) Crash after `record_child` + `put_birth_root` before `create_head`: `DueKind::Unbound` fires after keeper expiry -> `retire_abandoned_unborn` writes `RetiredUnborn` -> `arm_unborn_disposal` -> `run_dispose` + `DisposalRunner` + `RegisterDisposer` remove all birth references, storage, and cell/pool registers; a delayed `create_head` fails `RetiredUnborn`.
  - (H2) Concurrent birth wins `create_head` and `bind_name` while `end_unbound_locked` runs: `retire_abandoned_unborn` returns `Occupied`, the loop re-reads bindings, observes the bound name, and returns `Ok(false)` without ending the child or releasing its birth reference.
  - (H3) Declared-loss successor created before `declare_lost` seals `End{Lost}`: while the predecessor is `Hot` at the version the seal replaces, `end_unbound_locked` returns retryable `LOG_BUSY`; once `End{Lost}` accepts it, `end_unbound_locked` returns `Ok(false)`; once the predecessor is past that version, it ends.
- negative controls (each must fail): skip `arm_unborn_disposal` after `RetiredUnborn` (abandoned birth storage/registers remain leaked); skip re-checking bindings after `AbandonedUnborn::Occupied` (race drops a newly bound child); remove `LossSuccessorStatus::{Accepted, SealPending}` guards (timer drops an accepted or in-flight loss successor); reject `ObservedHead::RetiredUnborn` in `RegisterDisposer::drop_proven` (registers stay stranded).
- limits: `PoolHeads::retire_abandoned_unborn` derives its deterministic `FeedKey` from `db` (`abandoned/<db>`) when no `NamedRecord` reservation exists, matching Logkeeper's `Condition::Absent` head-slot fence; liveness requires keeper time to advance (`WitnessedInstant.EventuallyAdvances`) and `DueRunner` to drain pool dues.
- regression sources (authored, not run): `log::ended::tests::an_unborn_end_requires_the_expected_retirement_receipt`; `cell::disposal::register_disposal_accepts_a_retired_unborn_head_slot`; `cell::tests::lifecycle_cutover::unbound_and_fork_expiry_retire_abandoned_unborn_births_and_protect_accepted_loss_successors`.
- maps-to: `spec/history.allium` birth admission and unbound timers; `spec/reclamation.allium` `ClaimEnd` and `DisposalPass`.
- Verify: none yet.

## P7-07-edge-durable-ownership Durable attempt-scoped fork edges, keeper-time staging deadlines, and A->B->A-free lineage manifests

- status: todo
- note: Phase 7 lane 07 (`3cccedc68f`), normalized in Phase 8 lane 12 (`RTDBStorageFormat` bumped `25 -> 26` in Bijection `b8eb021bca8`). Source only; nothing compiled, tested, linted, generated, or proved. Codex owns RTDB proof implementation (`RTDB.Serve.ForkBirthRetention`).
- files: `rust/crates/lineage/src/lineage.rs` (`FORMAT = 7`, `EncodedManifest`, `DecodedManifest`, `EdgeOwner::BirthAttempt`, `ForkEdge::is_expired_birth`, `open_birth_edge`, `close_birth_edge`, `prune_expired_edges`, `begin_fork_root_pin`), `rust/crates/writer/src/due.rs` (`DuePurpose::ForkEdge`, `DueKey::ForkEdge`), `rust/crates/cell-due/src/due_runner/firing.rs`, `rust/crates/cell/src/lifecycle/seats/fork.rs` (`ArmedForkEdge`, `arm_fork_edge`, `settle_fork_edge`, `abort_fork_edge`, `write_fork_staging`), `rust/crates/store/src/fork_upload/staging.rs` (`WritingForkStaging::abort`), `rust/crates/cell/src/node_dues.rs`, `rust/crates/cell/src/erasure_bridge.rs`, `rust/crates/erasure/src/passes/collection.rs` (`close_fork_edge_attempt`, `prune_expired_birth_edges`).
- propositions:
  1. **Attempt-scoped closure.** `close_birth_edge(parent, child, attempt)` removes `edges[child]` iff its owner is `EdgeOwner::BirthAttempt { attempt: a, .. }` with `a == attempt`; it never removes a newer retry's `BirthAttempt`.
  2. **One lapse law for birth edges and staging.** `prune_expired_edges(parent, witnessed_lo)` removes a `BirthAttempt` edge iff `rtdb_value::lapse::lapsed(Timestamp(expires_at), Some(witnessed_lo))`; `DuePurpose::ForkEdge` waits for `lapsed(Timestamp(at_micros), Some(lo))` before calling `close_fork_edge_attempt`; `write_fork_staging` computes its deadline from keeper time and calls `WritingForkStaging::abort` on write failure.
  3. **A->B->A exclusion on lineage manifests (C13-1).** Every format-7 manifest write embeds a fresh non-nil `write: Uuid`, so any sequence of CAS edits returning to the same logical `Lineage` produces distinct bytes and fails `Manifest::is_current` against an older observation; format 5 and format 6 are refused `LINEAGE_MANIFEST_FORMAT`, and nil `write` is refused `LINEAGE_MANIFEST`.
- refinement map: `EdgeOwner` to `lineage::EdgeOwner`; manifest freshness to `EncodedManifest.write`; staging abort to `WritingForkStaging::abort`.
- separating histories:
  - (H4) Attempt 1 stalls >5m while attempt 2 opens a fresh `BirthAttempt` edge for `(parent, child)`: attempt 1's `DueKind::ForkEdge` timer fires after attempt 1's expiry, invokes `close_birth_edge(..., attempt_1)` -> no-op; attempt 2's live edge and pinned roots survive intact.
  - (H5) Attempt 1's `open_birth_edge` lands after its `DueKind::ForkEdge` timer already fired and deleted itself: subsequent parent `collect_after_head` or `ByReachability::dispose` invokes `prune_expired_birth_edges` once keeper time reaches `expires_at` and clears the orphaned edge.
  - (H6) `open_birth_edge` followed by `close_edge` on `founder`: `Manifest::is_current` against the pre-open observation is `false` even on content-hashed S3 ETags.
- negative controls (each must fail): match `close_birth_edge` by child id without comparing `attempt` (breaks H4); drop `EncodedManifest.write` or allow `Uuid::nil()` (breaks H6 / C13-1); drop `lapsed` check in `NodeDueExecutor::run_purpose` for `ForkEdge` (allows local clock skew to close an unexpired birth edge early).
- limits: `Lineage` manifest format bumped `6 -> 7` (hard cutover, zero users); requires Lane 12 / Native Query 12 `RTDBStorageFormat` coordination and snapshot regeneration outside implementation-only mode.
- regression sources (authored, not run): `lineage::tests::{never_placed_n1_lineage_bytes_match_the_golden_manifest, lineage_manifest_format_five_is_refused, a_birth_attempt_edge_is_closed_only_by_its_own_attempt_or_after_keeper_expiry}`; `writer::tests::erasure_suite::erasure::collection_prunes_expired_birth_edges_and_disjoint_loser_references_without_releasing_a_born_child`.
- maps-to: `spec/history.allium` format 7 manifest and birth edges; `spec/reclamation.allium` `ClaimEnd` and `ForkEdge`.
- Verify: none yet.

## P7-07-disjoint-birth-references Disjoint-parent loser birth references are reclaimed without touching the winning born child

- status: todo
- note: Phase 7 lane 07 (`3cccedc68f`), normalized in Phase 8 lane 12. Source only; nothing compiled, tested, linted, generated, or proved. Codex owns RTDB proof implementation (`RTDB.Serve.ForkBirthRetention`).
- files: `rust/crates/lineage/src/lineage.rs` (`admits_birth_owner`, `live_birth_catalogs`, `refuse_birth`), `rust/crates/fold-persisted/src/durable_roots.rs` (`put_birth_root`), `rust/crates/erasure/src/passes/collection.rs` (`settle_interrupted_births`), `rust/crates/erasure/src/passes/collection/root_objects.rs` (`lineage_protected_roots`).
- propositions:
  1. **Exact owner admission across loss hops.** `admits_birth_owner(store, owner, child)` returns `true` iff walking `child`'s admitted `born_of` chain across `Birth::DeclaredLoss` hops reaches `owner` (the exact owner predicate used by `incoming_birth_catalog`), or the walk ends at a register without a birth whose database is no founder by its birth record (a lost register).
  2. **Winner preservation, loser reclamation.** When `child` is admitted under `owner_B` (`admits_birth_owner(store, owner_A, child) == false`), `owner_A`'s `refuse_birth`, `put_birth_root` conflict cleanup, `settle_interrupted_births`, `live_birth_catalogs`, and `lineage_protected_roots` release/exclude ONLY `owner_A/birth-roots/<child>` and NEVER modify `child`'s manifest, `child`'s birth secret, or `owner_B/birth-roots/<child>`.
  3. **Never release a born child's legitimate reference.** Whenever `admits_birth_owner(store, owner, child) == true`, neither `refuse_birth` nor `settle_interrupted_births` nor `lineage_protected_roots` releases `owner/birth-roots/<child>`.
- refinement map: owner walk to `lineage::admits_birth_owner`; reverse reference release to `lineage::release_birth_root`.
- separating histories:
  - (H7) Parent A and Parent B race to birth `child`: both write reverse birth-root references, Parent B wins `record_child`, Parent A fails `FORK_PARENT_CONFLICT` or crashes before cleanup. Parent A's `put_birth_root` cleanup / `settle_interrupted_births` / `lineage_protected_roots` removes `parent_A/birth-roots/<child>` so Parent A's root is reclaimable, while `parent_B/birth-roots/<child>`, `child`'s manifest, and `child`'s birth secret stay intact.
  - (H8, control) `lost` forks from `parent_B` and never flushes, then `successor` is born via `record_loss(lost, successor)` with a birth-root reference on `parent_B`. `admits_birth_owner(parent_B, successor)` is `true`; `parent_B`'s collection and root retirement retain `parent_B/birth-roots/<successor>`.
- negative controls (each must fail): check only direct `born_of.database == owner` without walking `Birth::DeclaredLoss` hops (breaks H8 control, releasing a legitimate unflushed loss successor's reference!); call `forget_birth(child)` when `admitted && !admits_birth_owner` (destroys the winning child's birth secret in H7); omit `!admits_birth_owner` from `settle_interrupted_births` and `lineage_protected_roots` (leaves `parent_A`'s loser reference pinned forever).
- limits: `admits_birth_owner` caps ancestry traversal via `Ancestry` cycle protection (`LINEAGE_CYCLE`); `put_birth_root` cleans up on `FORK_PARENT_CONFLICT`/`LINEAGE_UNLINKED` best-effort, with `settle_interrupted_births` and `lineage_protected_roots` as the durable backstop.
- regression sources (authored, not run): `lineage::tests::a_disjoint_parent_loser_reference_is_reclaimed_without_touching_the_winning_child`; `writer::tests::erasure_suite::erasure::collection_prunes_expired_birth_edges_and_disjoint_loser_references_without_releasing_a_born_child`.
- maps-to: `spec/history.allium` birth admission; `spec/reclamation.allium` `ClaimEnd` and `BirthRootReference`.
- Verify: none yet.

## P8-08-provider-settlement Operation- and content-bound provider settlement, GCS expired-session recovery (F13-P7-10), durable cancellation, and normalized abort across S3, Azure, GCS, FS, and Memory

- status: todo
- Phase 13 source assessment (unverified). Cancellation and exact late completion compete for the attached operation.
  Equal bytes from a sibling provide no release evidence.
  An unattached empty allocation still needs provider cleanup.
- Phase 12 source assessment (unverified). Fork staging v8 separates recorded allocation from transfer authority.
  Draining reserves a cursor before the bounded provider call.
  A lost empty allocation before durable recording still needs provider cleanup.
- Phase 11 source assessment. Conditional. staging.rs checks Writing membership and rotates cancellation debt through node_dues. unit_store.rs probes completion on denial. Allocation before durable attachment and eventual provider fencing remain external. Expired sessions cannot discharge custody alone.
- note: Phase 8 lane 08 (`e085097b53`), Phase 9 lane 08 (`lk:d6c0a095` + `a1931c2e`, `rt:0e53382348` + `1761f5f9d9`), and **Phase 10 Lane 05** (`lk:39166bcaf462` adding `CancelObligation`/`settle_cancel_obligation` + `Logkeeper/MutationSettlement.lean` impossibility proofs for unfenced S3/Azure physical termination; RTDB Slice 1 `d15c78b164ea` hard-deleting unused `settle_intent`/`UploadIntent`/`UploadCancellation`/`resume_staged_intent`, fixing GCS missing-bucket `404` cancel, adding `UnitSpace::get_tagged` + `existing_immutable_unit` dedup; RTDB Slice 2 `9530d5e9cf` adopted in `RT_ADOPT` `bfc0a935d2` refining `UploadOutcome::{Committed, ConvergedOther, Abandoned, Pending}`, bumping `"fork-staging"` format `5 -> 6` with `ForkStagingPhase::LogicallyClosed { physical_obligations }` + `DrainOutcome`, fencing child head via `end_unbound` before `LogicallyClosed` and returning `FireOutcome::NotYet` without starving other due children in `collect_fork_staging`, removing S3 ETag-shape SHA-256 heuristics (`sha256: None`), and upgrading `verify_occupied` to tag-stable `get_tagged`; closes `F06-11`, `F06-12`, `F06-13`, `F06-17` in source; folded into Bijection `RTDBStorageFormat 29 -> 30`). Source only; nothing compiled, tested, linted, generated, or proved; Codex owns RTDB Lean/Verus proof implementation (`RTDB.Reclaim.Provider`, `RTDB.Storage.StagedPublication`) and `shells/staging-disposal.json` retirement/rebinds (`P8-12`).
- files:
  - Logkeeper (`d6c0a095`, `a1931c2e`, `28a01ce50a`, `39166bcaf462`): `law/src/mutation.rs` (`StagedUploadSettlement`, `settle_staged_upload`, `staged_upload_content`, `staged_upload_operation`, `CancelSettlement`, `settle_cancelled_upload`, `CancelObligation`, `cancel_physically_settled`, `settle_cancel_obligation`), `proto/src/lib.rs`, `net/src/s3_objects.rs`, `verification/lean/Logkeeper/MutationSettlement.lean` (full staged/cancelled/obligation correspondence + impossibility proofs + 7 controls authored in `lk:39166bcaf462`, unverified).
  - RTDB (`e085097b53`, `0e53382348`, `1761f5f9d9`, `d15c78b164ea`, `RT_ADOPT` `bfc0a935d2`): `rust/crates/blob/src/{object.rs, error.rs, store.rs, publish.rs, spaces.rs, memory.rs, faulty.rs, probe.rs, contract.rs, lib.rs}` (`UPLOAD_OPERATION_METADATA_KEY`, `UploadOperationId`, `Crc32c`, `DeleteOutcome`, `AbortOutcome::{Revoked, AlreadyEnded { completed }, Unconfirmed}`, `BlobStore::completed_fork`, `UnitSpace::get_tagged`, tag-stable `verify_occupied`, `EndedUploadObservation`, `settle_ended_upload_observation`, `Error::is_unknown_write`, `publish_staged`), `rust/crates/gcs/src/blob_store.rs` (`GcsCancelResult`, missing-bucket `404` cancel guard, `abort`, `cancel_fork`, `completed_fork`), `rust/crates/s3/src/blob_store.rs` (`head_with_operation` unconditional `sha256: None`, `abort`, `completed_fork`), `rust/crates/azure/src/blob_store.rs`, `rust/crates/store-fs/src/blob_store.rs`, `rust/crates/unit-store/src/{publication.rs, unit_store.rs}` (`publish_fork_staged`, `existing_immutable_unit`, `UnitStore::settle_fork_upload`; unused `settle_intent`/`UploadIntent`/`UploadCancellation`/`resume_staged_intent` hard-deleted in `d15c78b164ea`), `rust/crates/unit-store/tests/fork_staging.rs`, `rust/crates/store/src/{register.rs, fork_upload.rs, fork_upload/staging.rs}` (`UploadOutcome::{Committed, ConvergedOther, Abandoned, Pending}`, `"fork-staging"` format `6`, `ForkStagingPhase::LogicallyClosed`, `DrainOutcome`, `has_open_writers`, `has_physical_obligations`, `physical_obligations`), `rust/crates/cell/src/node_dues.rs` (`collect_fork_staging -> Result<FireOutcome>`), `spec/storage.allium`.
- definitions:
  - Upload operation identity `op : UploadOperationId` minted uniquely per `stage` (or from `ForkUploadId`), persisted in `UploadToken` and attached atomically to provider object metadata under `UPLOAD_OPERATION_METADATA_KEY = "rtdb_upload_op"` (GCS initiation JSON `metadata`, S3 `CreateMultipartUpload` metadata, Azure `Put Block List` `x-ms-meta-rtdb_upload_op`; FS generation tag; Memory `StoredEntry.creator`).
  - Provider ended-session replies: GCS HTTP `404 | 410` (non-missing-bucket), S3 `404 NoSuchUpload`, Azure `400 InvalidBlockList | InvalidBlockId`.
  - Normalized cancellation outcome: `AbortOutcome::Revoked` (provider-fenced active upload cancelled by this call), `AbortOutcome::AlreadyEnded { completed: Option<BlobMeta> }` (`completed = Some(m)` iff `completed(token)` verified `(op, size, sha256)` + GCS `crc32c`; `completed = None` ONLY when provider-fenced), vs `AbortOutcome::Unconfirmed` (S3 `abort`, Azure `abort` including zero-byte tokens, GCS contradictory `2xx` + `None` where provider cannot fence a racing completion).
  - Fork fencing honesty: `ForkCancellation::Fenced` iff the provider guarantees no delayed part/block/completion using that token can create the object after cancellation (`Memory`, `Fs`, `GCS` `499`/session-`404`/`410`/`412`); `ForkCancellation::Unconfirmed` otherwise (`S3`, `Azure`, GCS `2xx`). `StageExpiry` bucket lifecycle rules (`blob/src/profile.rs`) are NEVER a fence.
- propositions:
  1. **Single-send conditional and multipart completion (`P8-08-single-send`).** Every S3 `create`, `replace`, `delete_tagged`, `complete_multipart`, and `abort_multipart` executes with `single_send()`. Consequently `412 PreconditionFailed` or `409 ConditionalRequestConflict | OperationAborted` on a single-send write proves non-application; `5xx`, `408`, transport drops, and HTTP 200 XML `<Error>` stay `Error::Remote` (`is_unknown_write == true`).
  2. **Operation- and content-bound `completed` & `completed_fork` (`P8-08-op-binding`).** Across all `BlobStore` implementations, `completed(token)` / `completed_fork(...)` returns `Ok(Some(meta))` iff the current object at key carries that exact operation identity `op`, `size`, `sha256` (and `crc32c` on GCS). An aborted token `t1` returns `Ok(None)` even when another token `t2` (`op2 != op1`) writes identical bytes at the same key.
  3. **Staged upload algebraic fiber product & ended-session settlement (`P8-08-ended-session`, `P9-08`, `settle_staged_upload`).** For all `(p, c, o) : Bool^3`, `staged_upload_content (settle_staged_upload p c o) = settle_immutable p c` and `staged_upload_operation (settle_staged_upload p c o) = settled_tagged_write (settle_tagged_mutation true false false p (c && o) false)`. All 4 provider ended-upload handlers (`memory`, `gcs`, `s3`, `azure`) delegate exclusively to `rtdb_blob::settle_ended_upload_observation` (`logkeeper_proto::settle_staged_upload`), mapping `Owned -> Created`, `Conflict -> ConflictingObject`, `OtherOperation -> Closed`, and `Unsettled -> Remote` (`is_unknown_write == true`).
  4. **GCS probe binding (`P8-08-gcs-probe`, resolves `C15-13`).** `probe_resumable` returns `Some(CreateOutcome::Created(tag))` iff HTTP `200`/`201` carries matching `bucket`, `name`, `size`, `crc32c`, `metadata["rtdb_upload_op"] == op`, and live `generation > 0`; `412` returns `Some(Occupied)`; `308`, `404`/`410`, missing/mismatched `crc32c` or `rtdb_upload_op`, or transport errors return `None` (preserving unknown `Error::Remote`).
  5. **Operation-bound unknown completion settlement (`P8-08-publish-staged`).** In `publish_staged`, `Ok(Occupied)` settles by content (`verify_occupied`); `Err(e)` with `!e.is_unknown_write()` fails immediately without read-back; `Err(e)` with `e.is_unknown_write()` settles `Ok(Published)` iff `store.completed(token)` verifies THIS exact token published `(size, sha256)`, surfaces `ConflictingObject` on rival bytes, and preserves `Err(e)` on absence or matching bytes from another upload.
  6. **Provider error-code discrimination (`P8-08-error-codes`).** S3/Logkeeper `409` narrows to `IoLaneFull`/`Busy` only on conditional/abort codes, `401`/`403` precede conflict/missing, weak ETags are refused, `404 NoSuchBucket` never becomes `Missing`/`Lost`; Azure `409 -> Occupied` only for `BlobAlreadyExists`, `404 -> Missing/Conflict` only for `is_missing_blob` (never `ContainerNotFound`); GCS `404` on `replace` and missing-bucket `404` stay `Error::Remote`; local `Error::Io(PermissionDenied)` is excluded from `is_unknown_write()`.
  7. **Cancelled upload non-fabrication, logical closure vs physical debt, & unfenced impossibility (`P9-08`, `F06-12`, `F06-17`, `lk:39166bcaf462`).** `settle_cancelled_upload provider_fenced p c o = Committed` iff `p && c && o` (terminating S3/Azure lost-success unknown-forever via `completed_fork` even when `provider_fenced == false`). Whenever `provider_fenced == false` and `¬(p && c && o)`, `settle_cancelled_upload` stays `Pending` — proved necessary by `Logkeeper.MutationSettlement.{impossibility_unfenced_absent_resurrection, impossibility_unfenced_other_op_post_erasure_resurrection}`. Under the durable attempt fence (`Writing -> Draining`) and `end_unbound(child)` on `ForkDisposition::Discarding`, `ForkStaging::drain` routes each upload through `settle_cancel_obligation(true, settlement)`, removes discharged entries (never admitting `Unarmed`), moves attached `Pending` entries to `ForkStagingPhase::LogicallyClosed { physical_obligations }`, releases the parent fork edge, keeps `has_writers() == has_physical_obligations() == true` and refuses `settle`, and returns `FireOutcome::NotYet` (retiming without starving other due children); `resolve` atomically transitions empty `LogicallyClosed -> Finished`.
  8. **Honest fork fencing & pre-allocate dedup safety (`F06-13`, `F06-17`).** Unused `settle_intent`/`UploadIntent`/`UploadCancellation`/`resume_staged_intent` are hard-deleted (`d15c78b164ea`). `UnitStore::sealer` writes `ClaimName` before `publish_fork_staged` runs `fork.ensure_open()` + `existing_immutable_unit` (tag-stable `get_tagged` + `settle_immutable`); TOCTOU races converge via tag-stable `verify_occupied` on fenced providers and fail closed (`Error::Closed`, retaining attached handle) on unfenced providers. `UnitSpace::transfer_fork` settles `Occupied` only when `cancel_fork` returns `ForkCancellation::Fenced`.
- refinement map:
  - Abstract upload state `Upload(op, key, digest, crc32c, size) ∈ {Active, Committed(tag), Cancelled, Expired}` + `ForkStagingPhase ∈ {Preparing, Writing, Draining, LogicallyClosed { physical_obligations }, Finished}` + provider map `Store : Key -> Option<(bytes, tag, Option<op>)>`.
  - `settle_ended_upload_observation` ↔ `logkeeper_law::settle_staged_upload`; `UnitStore::settle_fork_upload` ↔ `logkeeper_law::settle_cancelled_upload`; `ForkStaging::drain` ↔ `logkeeper_law::settle_cancel_obligation`.
  - External provider premises (`spec/rtdb.allium` Premise ledger): X-2 for single-send `If-None-Match: *` / `ifGenerationMatch=0` atomicity and GCS `499`/session-`404`/`410`/`412` single-use session invalidation, X-8 for atomic custom-metadata attachment (`rtdb_upload_op`) and GCS `crc32c` fidelity (`2xx` and missing-bucket `404` are NOT fencing; S3 `AbortMultipartUpload`+`ListParts`, Azure `discard_uncommitted`, and `StageExpiry` lifecycle rules are explicitly NOT fencing).
- limits & remaining trust assumptions:
  - Physical termination of permanently absent unfenced S3/Azure attached uploads is proved impossible under current provider contracts (`impossibility_unfenced_absent_resurrection`); `LogicallyClosed` keeps physical obligations durably visible until delayed completion/discharge or stronger provider contracts (linearizable fenced sessions or short-lived per-attempt STS/SAS tokens with bounded drain).
  - S3 `ETag` is content-derived (never trusted as SHA-256 regardless of hyphen shape; `head_with_operation` sets `sha256: None` unconditionally), so register uniqueness across `A -> B -> A` relies on `WriteId` (`P8-02-shared-mutation-settlement`).
- negative controls (each mutant must fail the corresponding law):
  1. `settle_cancelled_upload(false, true, true, false) -> ConvergedOther` or `settle_cancelled_upload(false, false, false, false) -> Abandoned` (breaks (7) / `C12-15` post-erasure resurrection; proved in `Logkeeper.MutationSettlement`).
  2. `settle_fork_upload` returning `Pending` before calling `completed_fork`, or admitting `Unarmed` into `LogicallyClosed`, or passing `authority_fenced = true` before `Writing -> Draining` / `end_unbound` (breaks (7) / `F06-17`).
  3. S3/Azure `abort` returning `Revoked` or `AlreadyEnded { completed: None }`, GCS `cancel_resumable` treating missing-bucket `404` as `Ended`, or GCS `2xx` + `None` as `Fenced` (breaks (7) / `C12-15`).
  4. Removing `rtdb_upload_op` check from `completed`/`completed_fork`/`settle_ended_upload_observation`, trusting S3 `x-amz-checksum-sha256` on non-hyphenated ETags, or using untagged `read` in `verify_occupied` (breaks (2)–(5)/(8)).
  5. Removing `.config_override(single_send())` on S3, returning `Err` instead of `FireOutcome::NotYet` on `LogicallyClosedPhysicalOwed` (starving other due children), or misclassifying non-conflict `409`/`NoSuchBucket`/`ContainerNotFound` (breaks (1)/(6)/(7)).
- regression sources (authored, unrun):
  - Logkeeper (`d6c0a095`, `28a01ce50a`): `logkeeper-law::mutation::tests::*`, `logkeeper-net::s3_objects::tests::*`;
  - RTDB (`e085097b53`, `0e53382348`, Slice 2 `1761f5f9d9`): `rtdb-blob`, `rtdb-gcs`, `rtdb-s3`, `rtdb-azure`, `rtdb-store-fs`, `rtdb-unit-store` (`publication::tests::*`, `tests/fork_staging.rs::*`).
- maps-to: `spec/storage.allium`; `RTDB.Storage.StagedPublication`; `verification/rtdb/shells/{staged-publication, staging-disposal}.json`; `08-proof.md` (`P9-08-staged-and-cancel-settlement`).
- Verify: none yet.

## P7-03-clock-uncertainty Explicit X-7 clock bounds, directional Witnessed intervals, identity-bound durability, and true-time B3/ceiling soundness

- status: todo
- note: Phase 7 lane 03, reconciled through Phase 8 (`1091224031`), Clock-04 (`3126bcecbe` format 28 `IDLE_BEACON` 20-byte `floor`), Clock-05 (`103f6b9148`), and **Phase 9 lanes 02, 03, 04, 05** (Logkeeper `4eba2287` `VerifiedClockRound` + `93d0668f` `VerifiedAppend` + `e1201e508df5` per-answer `DurableTime`/`AckBinding`/`Composition` closing `F15-P8-9` and `F15-P8-10` in source; RTDB Slice 2 `1761f5f9d9` pinning Logkeeper `e1201e508df5`, fixing `C05-9`, `C12-07`..`C12-10`, `C12-18`, `F12-04`, `F12-08`, and deleting legacy `segment_log::acknowledged` / `Acknowledges`). Source inspection only; nothing compiled, proved, tested, linted or generated. Codex owns RTDB Lean/Verus proof implementation under `verification/rtdb/**`.
- files: `verification/rtdb/RTDB/System/{Params,Assumptions,Assumptions/RecordedTime}.lean`, `verification/rtdb/RTDB/Writer/{AppendWitness,AdapterWindow}.lean`, `verification/rtdb/RTDB/Core/History/Time.lean`; production `rust/crates/log/src/{errors.rs, time.rs, signed_time.rs, database_scope.rs, seat.rs, segment_log.rs}` (`IDLE_BEACON_SUPERSEDED`, `Witnessed`, `RoundTimer`, `LatestWitness`, `FoldedWitness`, `KeeperTime::{witness, witness_scope, observe_append, advance_online}`, `SeatedLog::stamp_round`, `DatabaseLog::{configured_clock_bounds, policy_floor, widen_policy_floor, fleet_clock_bounds, clock_bounds, observe_clock_bounds, authenticated_clock_bounds}`, `IdleTimeSample`, `IdleBeaconProjection`, `sample_idle_time`, `project_idle_beacon`, `frame_idle_beacon`, `observe_verified_group`, `VerifiedPending`), `rust/crates/history/src/frame_header.rs` (`derive_idle_witness` with `proven_lo >= i64::MAX - 1` guard, `checked_idle_witness`), `rust/crates/writer/src/pipeline/{writer.rs, backup.rs, pipeline.rs, writer/append.rs, writer/decisions.rs, writer/submission.rs}` (`published_witnessed_lo`, `ensure_horizon_published`, `advance_idle_owner_time`, `advance_receipt_witness`), `rust/crates/tx/src/{log_entry.rs, system_time.rs, replay.rs, transact.rs, transact/receipts.rs}`, `rust/crates/fold-persisted/src/{meta/fold_meta.rs, history.rs, history/pins.rs}`. Upstream Logkeeper (`e1201e508df5`): `law/src/clock.rs` (`quorum_*_with_floor`, `ClockBounds::rate_only`), `contract/src/{clock,api,stamps}.rs` (`VerifiedClockAnswer`, `VerifiedClockRound`, `VerifiedAppend`), `keeper/src/{clock,witness}.rs`, `keeper/src/store/{commit,commit_core}.rs`, `verification/lean/Logkeeper/{DurableTime,FreshRounds,AckBinding,Composition}.lean`. Bijection counterpart: `verification/lean/Bijection/Laws/Adapter/TemporalEvidence.lean` (Slice 4 adopts `lk:e1201e508df5`).
- definitions:
  - Validated 7-field `ClockBounds { maxBehind, maxAhead, maxRatePpm, nonnegBehind, behindLeAhead, aheadLeCap (≤ 600_000_000), rateLeCap (≤ 5_000) }` (`RawClockBounds.toClockBounds?`).
  - Per-answer `Answer { keeper, nonce, time, bounds : ClockBounds }` with honest predicate `BoundedReading a.bounds (signedAt a) a.time`; `SelectedAnswers` and zone-level `DistinctFaultDomains` / `ZoneSelectedAnswers` / `ZoneBoundedRound` (`C12-10`).
  - Three strictly separated bounds (`C05-9`, `F12-08`): pure `roundSignedBounds`, explicit caller `policyFloor` (`DatabaseLog::policy_floor()`, NEVER polluted by `observe_clock_bounds`), and fleet envelope `roundFleetBounds = roundSignedBounds ⊔ policyFloor` (`DatabaseLog::fleet_clock_bounds()` for lease/rate margins).
  - Exact computable per-answer order statistics `roundEarliestEnd?` (`sortedLo[n - 1 - f]`) and `roundLatestBegin?` (`sortedHi[f]`), pure-signed `(n - f)`-cluster consistency (`ClusterConsistent`) under `rateMaxElapsedUs`, and distinct `deriveOnlineBounds?`, `deriveOfflineBounds?`, `deriveAppendLower?`, `deriveIdleFold?`.
- obligation:
  1. **Per-answer X-7 quorum bounds, distinct fault domains, & zero false positives (`Logkeeper.DurableTime`, `O04-03`, `05-proof.md` §2.1).** Connect `RTDB.System.Params` / `RTDB.System.Assumptions` to `Logkeeper.DurableTime.{ClockBounds, SelectedAnswers, ZoneSelectedAnswers, BoundedRound, ZoneBoundedRound, RateBoundedMeasurement, deriveOnlineBounds?, deriveOnlineBounds_sound, deriveOnlineBounds_zero_false_positives_of_rate}`. Pure-signed `(n - f)` cluster consistency runs BEFORE applying `policyFloor` (so wide `policyFloor` never masks tight signed keeper disagreement, `C12-07`), and `sample_idle_time` checks committed chains BEFORE `observe_clock_bounds`.
  2. **Identity-bound append durability & pre-sync stamp exclusion (`VerifiedAppend`, `Logkeeper.AckBinding.SegmentAck`, `Composition.effective_append_durable_round`).** Bind append durability to exact pre-reply `AppendExpectation` + `VerifiedAppend` (`lk:93d0668f`, `rtdb:1761f5f9d9`, deleting `segment_log::acknowledged`/`valid_append`) and per-answer `FreshPostSyncRound` (`lk:e1201e508df5`). Pre-sync `ZERO_NONCE` stamps yield `SafeLowerBound` (`deriveAppendLower?`) only and never satisfy `OnlineBounds` / `durable_before_cutoff`.
  3. **Sampled-to-sealed idle Beacon parity & monotone in-flight strengthening (`O04-01`, `O04-02`, `O04-04`, `C05-9`, `F12-08`, `C12-08`, `C12-09`, `C12-18`).** Prove `project_idle_beacon`, `frame_idle_beacon`, `derive_idle_witness` (`< i64::MAX - 1`), `observe_verified_group` (`log.policy_floor()`), and offline `checked_idle_witness` / `certificate.rs` agree identically under unchanged `policy_floor()` (`deriveIdleFold_covers_online_same_floor`, `same_policy_floor_online_offline_agree`). In-flight `widen_policy_floor` uses `floor₁ ⊔ floor₂`, refuses regressive Beacons pre-append (`IDLE_BEACON_SUPERSEDED` -> `BeforeAppend` without mutating `carried_at`), and `advance_receipt_witness` verifies post-await `authority()?.epoch == epoch.epoch`, single-round projection, and BOTH committed AND published `DbHead::witnessed_lo() >= horizon` before returning `ReceiptWitness::Advanced`.
  4. **Derived `roundAfterArrival`, `storeAddsError`, and exact true-time B3 commit cutoff (`decisions.rs`, `grant_witnessed`, `grant_at_floor`, `tx/src/system_time.rs`).** Refine `Bijection.Laws.Adapter.TemporalEvidence.{ArrivalOrder, KeeperTimeWitness, WriterCommitAssignment, ClosingTimeEvidence}` under per-answer `deriveOnlineBounds?` (`ob.latestBeginUs < cutoff` exclusive, `C12-09`) vs inclusive expiry deadlines (`lo >= horizon`).
  5. **True-time `before`-only append ceiling (`decisions.rs` `use_append_witness`).** When `use_append_witness` is active (`not_before == None`), the inclusive keeper wire ceiling is `assigned - max_behind_us`, so every honest accepting keeper satisfies `t_decision <= raw_at + max_behind_us <= assigned < before`.
  6. **Single-widening folded-lower safety & historical derivation provenance (`P8-05-temporal-evidence-types`).** `FoldedWitness` (`DurableTimeFact`), `WitnessedTime::pending_lower`, `Authority::witnessed_lower`, `order_cursor_pin`, `update_cursor_pin`, and `DbHead.witnessed_lo()` widen `max_ahead_us` ONCE under `policy_floor()` and tie replay to `DurableTime.HistoricalDerivation`.
- refinement map: `ClockBounds` to `logkeeper_law::clock::ClockBounds`; `VerifiedClockRound` to `Logkeeper.DurableTime.VerifiedClockRound`; `Witnessed`/`OnlineBounds` to `Logkeeper.DurableTime.deriveOnlineBounds?`; `IdleBeacon` to `Logkeeper.DurableTime.deriveIdleFold?`; append binding to `Logkeeper.AckBinding.SegmentAck` & `Logkeeper.Composition.OperationAckBinding`; B3 cutoff to `Bijection.Laws.Adapter.TemporalEvidence.ClosingTimeEvidence.funded_close_exact`.
- maps-to: `spec/rtdb.allium` `WitnessedInstant` & X-7; Logkeeper `verification/PROOF-TASKS.md` `CLOCK-UNCERTAINTY`, `ACK-BINDING`; `P8-04-universal-clock-contract`; `P8-05-temporal-evidence-types`; `P8-11-logkeeper-formal-exports`; `04-proof.md`, `05-proof.md`.
- remaining trust assumptions: see closed register in `P7-11-trust-assumption-register` (X-5, X-7 common-mode skew across `> f` zones `control_common_mode_skew_external_premise`, suspend-counting `RateBoundedMeasurement`, causal `sentAfterDurable`; `F15-P8-9` and `F15-P8-10` closed in source by `3126bcecbe` and `e1201e508df5`).
- negative controls (each ablates one guard/premise and must falsify the named obligation; 28 Lean controls in `lk:e1201e508df5` + `04-proof.md` controls):
  - (a) Mixed 2-of-3 fleet (`k1=(21.5s, 1.5s), k2=(30.0s, 10.0s), f=1, floor=1.5s, horizon=15.0s`): uniform-join `11.5s` vs per-answer `20.0s` (`control_two_of_three_mixed_fleet_per_answer_vs_uniform_join`, `C05-9`/`F12-08`).
  - (b) Wide `policyFloor = 60s` masking tight `1.5s` keepers at `(t, t+10s, t+20s)` (`control_wide_floor_cannot_mask_signed_disagreement`, `C12-07`), or same-zone collusion (`control_same_zone_collusion_defeats_f`, `C12-10`), or bad-chain mutating `observed_clock_bounds`.
  - (c) Omitting `max_behind_us` addition or `max_ahead_us` subtraction, swapping order-statistic ranks (`control_wrong_ordering_rank_swap_unsound`), violating exact `< cutoff` vs `>= deadline` boundaries (`C12-09`), or `i64`/`u64` overflow (`control_representability_overflow_fails_closed`).
  - (d) Allowing `use_append_witness` with `not_before.is_some()`, pre-arrival cached rounds, `ZERO_NONCE` in `online_bounds`, or omitting post-publish `published_witnessed_lo() >= horizon` / post-await `authority()` check (`C12-18`).
  - (e) Common-mode skew across `> f` zones: irreducible X-7 boundary (`control_common_mode_skew_external_premise`).
- regression sources (unrun): Logkeeper (`4eba2287`, `e1201e508df5`) `law::clock::tests::*`, `contract::tests::stamps::*`; RTDB (`1761f5f9d9`) `log::segment_log::tests::{idle_beacon_seal_reopen_and_offline_verify_agree_across_config_and_observed_bounds, idle_beacon_c05_9_mixed_fleet_in_flight_widening_and_pending_intervals}`, `writer::pipeline::tests::seated::receipt_witness_closes_c05_9_mixed_fleet_exact_horizon_and_unpublished_root`.
- Verify: `lake build RTDB.System.Params RTDB.System.Assumptions RTDB.System.Assumptions.RecordedTime RTDB.Core.History.Time RTDB.Writer.AppendWitness RTDB.Writer.AdapterWindow` from `verification/rtdb` (after Codex implements these obligations).

## P7-05-typed-retry-identity Sealed typed RetryIdentity, disjoint canonical encoding, and end-to-end wire/ledger admission

- status: todo
- [retry_identity](verification/verus/retry_identity/area.json) mounts the constructors, decoder, borrowed inspection, derivation, horizons and expiry in `value/src/retry_identity/ledger.rs`.
  This covers proposition 1, ledger derivation in 2, strict inspection in 3, proposition 4 and the parser, encoder and scan bound in 5.
  The checked [publication address](rust/crates/tx/src/publication/address.rs) has one possible receipt, range and name. Even a name containing cell tags and zeroes cannot change the partition.
  Every valid address precedes the exclusive restore bound. Any endpoint of at most forty bytes misses at least one valid address.
  At a valid entry the production staging interval selects exactly the requested receipt. At a reverse row it selects exactly the requested unit and the parser recovers the original address.
  The production charge agrees with the actual reverse key and descriptor lengths or refuses overflow.
  Using the previous constant instead would miss one byte per perpetual unit and eight per bounded unit.
  The [staged payload proof](verification/verus/staged_payload/proof.rs) checks canonical reopening, total body length and minimum direct page charge for a fixed 64 KiB payload bound.
  The allocated reference codec proves exact field recovery and a 73-byte fixed prefix. Two protobuf framing bytes bring each empty-summary reference to 75 bytes.
  The extension charge checks tag, minimal length and nested message bytes, lease growth and overflow, given the two embedded payload lengths.
  The checked writer balance implements the growth rule over exact slot charges, including refused edits, renewals and releases. An arbitrary finite sequence agrees with mathematical replay from empty and preserves the exact aggregate.
  Distinct allocation checks, the UUID wrapper, protobuf, authentication and payload I/O remain separate obligations.
  Follow the wrapper, caller, physical slot identity, tree traversal and wire paths separately.
- note: Phase 7 lane 05 (`5330114b0c`), reconciled in Phase 8 lane 12 (`b0eed1dd87` added `KeyExpired` refusal in `anchored_tx_status`, unified with `admit_key` on single-widened `effective_retry_floor()` in Lane 05 `8a82a62d15`, closing `F15-P8-4`). Stale shells moved to `P8-12-stale-shells-and-dependencies`.
- files:
  - `rust/crates/value/src/retry_identity.rs` (`RetryIdentity`, `PerpetualIdentity`, `BoundedIdentity`, `RetryLifetime`, `PERPETUAL_TAG = 0x00`, `BOUNDED_BIT = 0x80`, `decode_ledger_bytes`, `horizon_of_ledger_bytes`, `expired_ledger_bytes`, `derived`, tagged serde `#[serde(tag = "lifetime", rename_all = "snake_case", deny_unknown_fields)]`)
  - `rust/proto/rtdb.v1.proto` (`BoundedRetryKey`, `RetryKey`, `TransactRequest.retry_key = 14`, `TxStatusRequest.retry_key = 4`; reserved field 1 `"key"`)
  - `rust/proto/data/types.proto` & `rust/proto/data/submit.proto` (`BoundedRetryKey`, `RetryKey`, `SubmitRequest.retry_identity = 36`, `PublicationTarget.publication_identity = 6`; reserved `"retry_key"` = 2 and `"publication_key"` = 4)
  - `rust/proto/rtdb.session.v1.proto` (`ClientKey { sint64 horizon_micros = 4; bytes key_nonce = 5; }`; reserved 1, 2, 3 `"nonce"`, `"not_after"`, `"identity"`)
  - `rust/crates/typed/src/{submit.rs, judge.rs}`, `rust/crates/tx/src/{ledger.rs, publication.rs, request.rs, transact.rs, transact/decide/router.rs, transact/receipts.rs, transaction_api.rs, transaction_api/request.rs, typed/routers.rs}`
  - `rust/crates/adapter-api/src/typed/submit.rs` (`retry_key_to_wire`, `retry_key_from_wire`), `rust/crates/native-api/src/transact.rs` (`decode_retry_key`, `encode_retry_key`), `rust/crates/adapter-server/src/protocol/fields.rs` (`retry_identity` distinct from lifecycle `retry_key`)
  - `rust/crates/session/src/{txn.rs, key_births.rs, scoped_writer.rs}`, `rust/crates/cell-records/src/records/principal_receipt_births.rs` (`ReceiptBirthOwner.issued_key: RetryIdentity`)
  - `rust/crates/writer/src/{runtime.rs, opener.rs, speculation.rs, flush_cut.rs, publication/directory.rs}` (fixed 33-byte perpetual and 40-byte bounded publication directory parsing)
  - `rust/crates/fold-persisted/src/live/{rows.rs, state/table.rs}`, `rust/crates/maintenance/src/{merge.rs, merge/layout.rs}`, `rust/crates/typed-memory/src/memory.rs`
- definitions:
  - `PerpetualIdentity`: `bytes = [0x00, ..payload]` where `16 <= payload.len() <= 63` and `payload.iter().any(|&b| b != 0)` (canonical length `17..=64`).
  - `BoundedIdentity`: `bytes = [(horizon.0.to_be_bytes()[0] | 0x80), horizon.0.to_be_bytes()[1..8], ..nonce]` where `horizon.0 >= 0`, `16 <= nonce.len() <= 56`, and `nonce.iter().any(|&b| b != 0)` (canonical length `24..=64`).
  - `RetryIdentity = Perpetual(PerpetualIdentity) | Bounded(BoundedIdentity)`.
- propositions:
  1. **Disjointness and exact canonical bijection.** The byte images of `PerpetualIdentity` (leading byte `0x00`) and `BoundedIdentity` (leading byte in `0x80..=0xFF`) are disjoint; `decode_ledger_bytes(id.as_bytes()) == Ok(id)` for every constructed `RetryIdentity`; `0x01..=0x7F` leading bytes, empty slices, lengths `< 17` or `> 64`, bounded lengths `< 24`, negative horizons, and all-zero payloads/nonces all return `Err(INVALID_RETRY_IDENTITY)`.
  2. **Lifetime and horizon preservation under derivation and wire roundtrip.** For any `id: RetryIdentity` and non-zero `digest: [u8; 32]`: `id.derived(digest)` preserves `id.lifetime()` and `id.horizon()` without mutating or masking any bit of `digest`; `retry_key_from_wire(Some(&retry_key_to_wire(&id))) == Ok(id)` and `decode_retry_key(Some(&encode_retry_key(&id))) == Ok(id)`.
  3. **No silent high-bit aliasing at admission or reclamation.** `horizon_of_ledger_bytes` and `expired_ledger_bytes` decode strictly via `decode_ledger_bytes`, so corrupted or untagged `0x01..=0x7F` bytes in `rtdb$receipts`, `PrincipalReceiptBirth`, `flush_cut`, `fold-persisted`, or `maintenance::merge` return `Err(INVALID_RETRY_IDENTITY)` instead of silently returning `None`/`false` (perpetual).
  4. **Perpetual non-expiry and bounded monotonicity.** `PerpetualIdentity` returns `horizon() == None` and `expired(_) == false` for all witnessed timestamps including `Timestamp::MAX`. `BoundedIdentity` returns `expired(Some(w)) == (w >= horizon)` and `expired(None) == false`.
  5. **Publication directory key-length soundness.** `publication::directory::parse_entry`, `accumulate_release`, and `settle_restore` split `(receipt_key, part_kind)` at 33 bytes for `0x00`-prefixed perpetual publication keys and 40 bytes for `>= 0x80`-prefixed bounded publication keys, refusing any other prefix or length.
  6. **Control lifecycle isolation.** Control lifecycle retry keys (`CreateRequest`, `RetirePoolRequest`, `SuspensionId`, `ForkRequest`, `RestoreRequest`) remain separate from `RetryIdentity`, never invoke high-bit decoding, and never write to `rtdb$receipts`.
- refinement map:
  - `RetryIdentity` ↔ `rtdb_value::retry_identity::RetryIdentity`
  - Wire codec ↔ `rtdb_adapter_api::typed::{retry_key_to_wire, retry_key_from_wire}`, `rtdb_native_api::transact::{encode_retry_key, decode_retry_key}`, `rtdb_adapter_server::protocol::fields::retry_identity`
  - Ledger admission ↔ `rtdb_tx::ledger::{validate_key, admit_key}`
  - Publication directory parsing ↔ `rtdb_writer::publication::directory::{parse_entry, accumulate_release, settle_restore}`
- negative controls (each must fail):
  1. Accept leading byte `0x01..=0x7F` in `RetryIdentity::decode_ledger_bytes` as `Perpetual`: breaks disjointness and reintroduces raw-byte lifetime aliasing.
  2. Mask bit 7 of a 32-byte digest (`digest[0] &= 0x7F`) in `PerpetualIdentity::from_digest` or `RetryIdentity::derived`: collides digests differing only in MSB.
  3. Return `Ok(None)` or `Ok(false)` on malformed bytes in `horizon_of_ledger_bytes` / `expired_ledger_bytes`: silently turns corrupt receipt bytes into immortal perpetual rows.
  4. Hardcode 32-byte receipt key offset in `publication::directory::parse_entry`: corrupts every 33-byte perpetual and 40-byte bounded staged publication entry.
  5. Allow `horizon_micros < 0` in `BoundedIdentity::new` or untagged raw byte array in `RetryIdentity` serde `Deserialize`: breaks nonnegativity and wire-tag exclusivity.
- regression sources (authored, unrun):
  - `rtdb-value`: `retry_identity::tests::{perpetual_roundtrips_without_masking_any_bit, bounded_roundtrips_and_checks_expiry_monotonically, untagged_and_malformed_ledger_bytes_are_refused, derived_preserves_lifetime_and_horizon, serde_requires_explicit_lifetime_tag}`
  - `rtdb-native-api`: `transact::tests::typed_retry_key_rejects_missing_or_malformed_inputs`
  - `rtdb-cell-records`: `principal_receipt_births::tests::expired_bounded_receipt_births_reclaim_behind_monotone_floor_while_perpetual_bindings_stay`
  - `rtdb-typed-memory`: `memory::tests::reclamation_and_expiry_are_irreversible_across_restore_and_historical_fork_while_perpetual_stays`
- maps-to: `spec/transaction.allium` (`Typed retry identity`), `spec/writer.allium`, `dev/architecture/transaction.md`, `05-draft.md`, `13-challenges.md` (`C13-8`), `13-findings.md` (`F13-P7-3`).
- Verify: none yet (pending owner-authorized build/test and Codex proof implementation).


## PQ-11-native-query-refinement Native Query 01–10 RTDB operators, X13-4 router masking, and stale answer-guard shell rebind

- status: todo (implementation only, Phase 1Q lane 11; nothing compiled, tested, linted, generated, or proved; Codex owns RTDB Lean/Verus proof implementation under `verification/rtdb/**`).
- files:
  - `rust/crates/typed/src/algebra.rs` (`Requirements`, `Properties`, `compose_filter`, `compose_join`, `compose_group`, `compose_counted_bag`, `compose_expand_copies`, `compose_order_limit`, `check_right_columns_available`)
  - `rust/crates/typed/src/planning.rs` (`JoinAccess::{Points, Runs, Batch, Existence}`, `join_access`, `JoinAccessInputs::from_properties`, `adaptive_right_window`)
  - `rust/crates/typed/src/query/{tuple_expr.rs, tuple_predicate.rs, equijoin.rs, join_chain.rs, resumable.rs, group_page.rs}` (`JoinKey`, `KeyEquality::{Standard, Exact}`, `Tuples::keys_by` `require_present`, 3-valued boolean vs 2-valued comparison `F13-Q6`, `MaterializedRight`, `plan_group_seek`, `OrderedGroups`, `group_page_properties`)
  - `rust/crates/typed/src/maintained.rs`, `maintained/relational.rs`, `maintained/top_k.rs` (`MaintainedRelation`, `PartnerScope::{Complete, ProbedKeys}`, `KeyOutOfScope`, `empty_global` `F13-Q9`, `MaintainedTopK`, `F13-Q12` lookahead > limit, `classify_ranked_maintenance`, `ExactVectorCounter`)
  - `rust/crates/typed/src/temporal_join.rs` & `rust/crates/index/src/section.rs` (`Timeline::{spans, present_witness, next_edge_after, intersect}`, `IndexRead::next_valid_boundary`)
  - `rust/crates/typed/src/workspace.rs` (`Account`, `Hold`, `RetainedBudget`, `RetainedEntry`, `Admission::headroom`)
  - `rust/crates/index-witness/src/witness.rs`, `rust/crates/typed/src/read.rs`, `rust/crates/tx/src/typed/routers.rs`, `rust/crates/tx/src/transact/adapter_resolve/witness.rs`, `rust/crates/database/src/read_progress.rs`, `rust/crates/adapter-server/src/protocol/interests/witnesses.rs` (`Sections::ExactVector`, `FeedWatch::router_tables`, `first_calibration`, `X13-4` `committed_routers` closed-unit lineage masking & unresolved/inherited erasure witness invalidation)
  - `rust/crates/erasure/src/passes/{collection.rs, erasure/images.rs, erasure/frames.rs, erasure/swap.rs}` & `rust/crates/reclaim-ledger/src/collection.rs` & `rust/crates/reclaim/src/removal.rs` (`RetiredKeyLeases` `L_KEY` lease window `F13-Q13`, leased `Claimant::EraseJob`, early dropped-log retirement `F13-9`, absent upload-claim keyring tombstoning `X08-3`)
  - **Stale proof-shell carryover to rebind (Codex-only):** `verification/rtdb/shells/answer-guard.json:66` and `verification/rtdb/shell_tests/transaction.py:4126` still reference `router_model_change` / `uses_rank_routers` (replaced by `first_calibration` + `Sections::ExactVector` / `FeedWatch::router_tables` in `80577e2e59` / `81b01c4496`).
- propositions:
  1. **Stale answer-guard shell rebind & calibration watch separation.** Rebind `answer-guard.json:66` and `shell_tests/transaction.py:4126` to `first_calibration` / `FeedWatch::router_tables` / `Sections::ExactVector`; show exact-only and `ReaderLabels`-fallback vector watchers stay quiet on router calibration while approximate and `NoActiveRouter`-fallback watchers wake end-to-end.
  2. **Governed join access & composite/exact key soundness.** Show `join_access` with `per_row == true` NEVER selects `JoinAccess::Batch` or `JoinAccess::Existence` (strictly `Points` iff `unique_point && !residual`, else `Runs`); `JoinKey(Vec<Value>)` compares componentwise with zero packing collision; `KeyEquality::Exact` with `require_present == true` suppresses null-tail matches on absent outer parents; `tuple_expr` separates 3-valued `Not(Null) = Null` from 2-valued `Not(Gt(Null, 1)) = true` (`F13-Q6`).
  3. **Resumable seek & RAII workspace exact-once release.** Show `plan_group_seek` two-phase `NonNull` → `Null` preserves `nulls_last` parity with `OrderedGroups`; `adaptive_right_window` always returns `rows >= 1`; `Account` / `Hold` / `RetainedBudget` / `RetainedEntry` roll back atomically on child overflow and release charged bytes strictly once on drop/eviction.
  4. **Incremental relational & top-k snapshot equivalence.** Show `MaintainedRelation` matches nested-loop join+group snapshots across inserts/updates/deletes, refuses `KeyOutOfScope` before mutating state under `PartnerScope::ProbedKeys`, and initializes `empty_global` at construction (`F13-Q9`); show `MaintainedTopK` poisons and requests refill (`LookaheadExhausted` / `ScoreDropBelowCutoff`) rather than serving a short `k - 1` answer (`F13-Q12`).
  5. **X13-4 router unit-closure masking & temporal interval join soundness.** Show `committed_routers` masks any router whose `training_units` intersects `snapshot.lineage_erasures()` across fork/restore, and `witness_part_at` invalidates unit-bearing/router-dependent witnesses on unresolved or inherited erasures; show `Timeline::intersect` preserves half-open `[from, to)` gaps and `IndexRead::next_valid_boundary` ignores retracted/erased/expired slices.
  6. **Query 10 physical erasure lease & claim safety.** Show `RetiredKeyLeases` records witnessed `L_KEY` deadlines before deleting claims or retirement records (`F13-Q13`), `EraseJob` claims reclaim only when `witnessed_lower >= expires` while preserving landed patches, and absent upload-claim keyrings are tombstoned in both regions (`X08-3`).
- refinement map:
  - Bijection counterpart laws: `Bijection.Laws.Read.{RelationalJoin, RelationalMaintenance, TemporalRelation, Ranked, RankedCursor, DirectReadReply}` (Bijection Phase 1Q Lane 11).
- negative controls (each must fail):
  1. Allow `join_access` to return `JoinAccess::Batch` or `JoinAccess::Existence` when `per_row == true` (breaks governed non-disclosure).
  2. Ignore `require_present` in `Tuples::keys_by` on `KeyEquality::Exact`: fabricates spurious null-tail matches in `a LEFT JOIN (b LEFT JOIN_exact c)`.
  3. Drop `resident_len > limit` check on truncated `MaintainedTopK` (`F13-Q12`): serves a short `k - 1` answer after lookahead exhaustion.
  4. Omit `lineage_erasures().closes(&unit)` check in `committed_routers`: leaks erased-unit router across fork/restore (`X13-4`).
  5. Route exact-only vector witnesses through `FeedWatch::router_tables` (or approximate witnesses through `Sections::ExactVector`): breaks calibration quiet/wake separation.
- maps-to: `spec/read.allium`, `spec/erasure.allium`, `spec/reclamation.allium`, Bijection Phase 1Q `11-findings.md` / `11-final.md`.
- Verify: `python3 verification/rtdb/shell_tests/transaction.py` and `lake build` from `verification/rtdb` (after Codex implements these obligations).

## P8-01-basis-independence Minimal five-coordinate protocol basis independence and single-owner lapse delegation

- status: todo
- Phase 12 source assessment (unverified). Separate opening, identity, lower, coverage and lapse checks remain local evidence.
  A global minimality argument remains open.
- Phase 11 source assessment. Open. WriteId, opening identity, witnessed lower, coverage and lapse have separate constructors. Examples of substitution do not prove independence or unique delegation in every regime.
- note: Phase 8 lane 01 (`38147f97`, `2d83056b63`), Phase 9 lane 01 (`lk:562a5f27`, `lk:7677163a`, `rt:1761f5f9d9`, `bj:d7aed69b0a6`), and **Phase 10** (`lk:0840467df624` adopted at `RT_ADOPT` `bfc0a935d2`: preserves `Logkeeper.ProtocolBasis` and `Logkeeper.lean` aggregate imports across `KeyHome`, `MutationSettlement`, `Ideal.Export`, `Plain.Path`, `Composition`). Kept **OPEN** until Lean build, axiom audit, Verus, and Rust tests execute. Codex owns RTDB proof implementation (`verification/rtdb/**`, including the thin bridge lemma connecting import-free `reclaim/src/kernel_step.rs:243` `retention_hold_step` to the floor-only lapse `Logkeeper.WitnessedTime.canon.passed ⟨lower, none⟩` (`Discharge.lower_passed_iff`), which replaced the deleted `Logkeeper.ProtocolBasis.irreversibleExpiryReached` in Phase 20 lane 11, per `01-proof.md` §4).
- files: Logkeeper (`562a5f27`, `7677163a`): `law/src/{lease,clock,mutation}.rs`, `contract/src/tenure.rs`, `verification/lean/Logkeeper/ProtocolBasis.lean`, `verification/lean/Logkeeper.lean`, `verification/formal-inventory.md`; RTDB: `rust/crates/value/src/lapse.rs`, `rust/crates/store/src/register.rs`, `rust/crates/reclaim/src/kernel_step.rs` (`retention_hold_step`); Bijection (`d7aed69b0a6`): `crates/store/src/port/{pinned.rs, contract/retention.rs}`.
- propositions:
  1. **Scoped five-coordinate factorization, coverage, & independence (`C15-01`, `Logkeeper.ProtocolBasis`).** Formalized in `Logkeeper.ProtocolBasis` (`scoped_factorization`, `non_basis_metadata_invariant`, `support_<family>` for all 12 `ScopedFamily` families, `separate_id_tagged_aba`, `separate_tenure_post_takeover`, `separate_evidence_quorum_commit`, `separate_time_holder_lease_and_lapse`, `separate_reach_orphan_and_split`, `coordinate_independent`, `cannot_drop_coordinate`, `scoped_coverage_positive_and_refusal`) over real named transitions (`abaRegister`, `Ideal.Reachable` traces, `WriterFaithfulTenure`, `Step.dropOrphan`) with zero outcome-bit encoding and zero catch-all evidence field.
  2. **RTDB `lapse` & Bijection `store` single-law delegation equivalence (`C15-02`).** Each `rtdb_value::lapse` adapter equals its single-owner `logkeeper_law::lease` rule (`lapsed`, `rate_inflated`, `deadline_with_rate_margin`, `holder_lease_holds`, `renewal_notice_sufficient`); Bijection `pinned.rs`/`retention.rs` derive X-7 defaults and lapse/renewal guards directly from `rtdb_value::lapse`; Codex proves `reclaim/src/kernel_step.rs:243` (`retention_hold_step`) equals the floor-only lapse `Logkeeper.WitnessedTime.canon.passed ⟨lower, none⟩` (Phase 20 lane 11 deleted `ProtocolBasis.irreversibleExpiryReached`, a private copy of it).
  3. **Rate-inflation & `F12-06` #2 saturation identities.** `Logkeeper.ProtocolBasis` proves `keyLeaseWaitUs_eq_spec`, `holderLeaseHoldsUs_bounds`, `fenceRetryUsWithRate_saturates_bad_rate` (`>= 500_000`), `fenceRetryUsWithRate_saturates_overflow_ms` (`> u64::MAX / 1000`), `keyLeaseWaitUs_phase7_vector`; the definitional equality `irreversibleExpiryReached_eq_durableTime_reachedBy` is retired with both copies (Phase 20 lane 11: the lapse is `WitnessedTime.canon.passed` on a floor-only witness).
- refinement map: RTDB `Timestamp(i64)` maps to Logkeeper µs `i64`; `Duration` maps to µs by `ceil` (elapsed, budgets) or `floor` (lease length, notice windows); see `01-proof.md` §3 for full three-repo symbol correspondence.
- negative controls (authored in `Logkeeper.ProtocolBasis`, unchecked; each ablates one guard/premise and must falsify the named proposition):
  - (a) `control_min_rate_breaks_lease_wait`, `control_dropping_precision_breaks_vector`, `control_strict_inequality_breaks_boundary`.
  - (b) `ε × ρ` observability boundary (`reachability_release_requires_authentic_evidence`, `control_missing_key_not_retired`, `control_partial_walk_floor_blocks_orphan_delete`), duplicate-member/wrong-digest quorum commit refusal, send-doubt monotonicity, silence non-lapse, and same-pool takeover separation (`control_same_pool_different_tenure`).
- maps-to: `spec/rtdb.allium` § Durable mutation algebra & Provider contract; `01-contract.md`, `01-proof.md`.
- Verify: `cd verification/lean && lake build Logkeeper.ProtocolBasis` + `audit_axioms.py` (Logkeeper), `cargo test --locked -p logkeeper-law lease`, `-p logkeeper-contract --test tenure`, `-p rtdb-value lapse`, Bijection `-p store port::pinned` & `port::contract::retention`, and Codex RTDB bridge lemma in `verification/rtdb/**`.

## P8-04-universal-clock-contract Authenticated per-keeper ClockBounds, universal rate/skew propagation, and suspend-safe leases

- status: todo
- Phase 12 source assessment (unverified). RoundTimer propagates missing elapsed time and ForkTime requires online evidence.
  Offline history alone cannot authorize an online deadline.
- Phase 11 source assessment. Conditional. log/src/time.rs retains a lower with its covering policy, rechecks at consumption and discards a weaker sample. records/receipt_clock.rs orders pending decisions against widening. Certified pool membership and X-5/X-7 still required.
- note: Phase 8 lane 04 (`fc7c0b02`, `dcf5060bf4`, `1091224031`), Clock-04 (`3126bcecbe`), Phase 9 lanes 01/04 (`lk:4eba2287`, `rt:1761f5f9d9`, `bj:d7aed69b0a6`), and **Phase 10** (Lane 01 `rt:c0252947ae` + `8e70ced950` propagating `Witnessed.{policy_floor, effective_bounds}` & `ForkTimeWitness` across live `LifecycleReadAnswer::ForkTime` / `ReclaimReceiptBirths` and retiring `receipt_watermark_cutoff_for_bounds` + `None` fallback; Lane 02 `lk:a806f772` + `7d964728` + `0840467df624` adding `ClockRoundScope`, `PostSyncClockProbe`/`PostSyncClockRound`, `WitnessSelection`, `BoundFreshPostSyncRound` with `RateBoundedMeasurement`; Lane 03 `rt:21b67feccd` retaining `VerifiedClockRound` in `PreparedWitness` + `KeeperTime::consume` policy strengthening and retiring `observe_verified_group` & raw `Appended.upper`; adopted via `RT_ADOPT` `bfc0a935d2`). Source inspection only; nothing compiled, tested, linted, generated, or proved. Codex owns RTDB Lean under `verification/rtdb/**`.
- files:
  - Logkeeper (`fc7c0b02`, `4eba2287`): `law/src/clock.rs` (`ClockBounds::{covers, union, union_all, rate_only, to_be_bytes, from_be_bytes}`, `quorum_*_with_floor`, `quorum_*_per_answer`, `fence_retry_us_with_rate`), `contract/src/{clock,api,stamps,segment,tenure,lib}.rs` (`SignedWitness.clock_bounds`, `SignedPosition.clock_bounds`, `VerifiedClockAnswer`, `VerifiedClockRound`, `Witnessed::verify_online_round`, `Stamps::verify_online_round`, `head_lease_holds_with_rate`, `fence_retry_after_with_rate`), `keeper/src/witness.rs`, `proto/src/wire/{mod,encode,decode}.rs`.
  - RTDB (`dcf5060bf4`, `1091224031`, `3126bcecbe`, Slice 2 `1761f5f9d9`): `rust/crates/deploy/src/{deployment,config}.rs`, `rust/crates/host/src/logkeeper_logs.rs`, `rust/crates/log/src/{errors,limits,database_scope,restorable_floor,time,signed_time,seat,segment_log}.rs` (`DatabaseLog::{configured_clock_bounds, policy_floor, widen_policy_floor, fleet_clock_bounds, clock_bounds, observe_clock_bounds, authenticated_clock_bounds}`, `IdleTimeSample`, `IdleBeaconProjection`, `sample_idle_time`, `project_idle_beacon`, `frame_idle_beacon`, `observe_verified_group`, `Seat::has_head_lease_with_rate`), `rust/crates/history/src/{history_pin.rs,frame_header.rs,frame_header/idle.rs}` (`derive_idle_witness` `< i64::MAX - 1`), `rust/crates/cell-due/src/{due_runner,firing}.rs`, `rust/crates/cell/src/{agent.rs,lifecycle/seats.rs,lifecycle/wake.rs}`, `rust/crates/cell-records/src/timing.rs`, `rust/crates/writer/src/pipeline/{backup.rs,writer.rs,writer/append.rs,writer/decisions.rs}`, `spec/{log.allium, writer.allium, reclamation.allium}`.
  - Bijection (`17361c2a547`, `d7aed69b0a6`): `crates/store/src/port/{pinned.rs,contract/retention.rs}`.
- propositions:
  1. **Authenticated per-keeper bounds & separate `policy_floor` vs `fleet_clock_bounds` (`F15-P8-1`, `F15-P8-8`, `C05-9`, `F12-08`, `O04-01..03`):** every `SignedWitness`/`SignedPosition` signs the keeper's active `ClockBounds`; `quorum_online_bounds_with_floor` checks pure-signed `(n - f)` cluster consistency BEFORE per-answer widening under `policy_floor`; `DatabaseLog::policy_floor()` stays strictly separate from `observe_clock_bounds()` (`fleet_clock_bounds()`), so a transient wide keeper never smears its skew onto tighter keepers in `sample_idle_time`, `project_idle_beacon`, `frame_idle_beacon`, or `observe_verified_group`, while `fleet_clock_bounds()` governs lease/rate envelopes; `sample_idle_time` verifies committed chains BEFORE `observe_clock_bounds`; `use_append_witness` refuses before authenticated bounds are observed.
  2. **Changed-bounds replay determinism & monotone in-flight strengthening (`F15-P8-7`, `C12-08`, `O04-01`, `O04-02`):** persisted format-28 `IDLE_BEACON` headers carry `floor: ClockBounds` + signed per-keeper bounds; `derive_idle_witness` evaluates purely from durable `(floor, rounds, tail)` with `proven_lo < i64::MAX - 1`; in-flight `widen_policy_floor` uses `floor₁ ⊔ floor₂`, refuses regressive Beacons pre-append (`IDLE_BEACON_SUPERSEDED` -> `BeforeAppend`), and gates `ReceiptWitness::Advanced` on BOTH committed AND published `DbHead::witnessed_lo() >= horizon` plus post-await `authority()?.epoch == epoch.epoch` (`C12-18`, `O04-04`).
  3. **Universal rate/skew propagation (`C15-06`):** `CursorPinWindow::starting_for`, `DueRunnerConfig`, `SeatedLog::has_head_lease`, `seat_refused_with_rate`, `receipt_watermark_cutoff_for_bounds`, `ReadLease::from_start_with_bounds`, and `Pin::should_renew_with_bounds` all consume active `ClockBounds` (`fleet_clock_bounds()`) rather than hard-coded defaults and fail closed when rate drift or skew exceeds the lease/claim ceiling. The key-lease wait of `restorable_floor::record_release` and `DatabaseLog::segment_key_lease_deadline` takes `MAX_CLOCK_RATE_PPM`, because another host's clock times that lease.
  4. **Host-suspend lease safety (`C15-08`):** `cell-due::firing` computes `lapse::held_for = max(mono_elapsed, boot_elapsed)` using `CLOCK_BOOTTIME` (`through_suspend()`, failing closed to `Duration::MAX` if boot clock disappears or regresses); `bijection-store::ReadLease` pairs monotonic `Instant` with a `SystemTime` anchor so Linux host suspend cannot extend a local read lease past `MAX_READ_LEASE`.
- refinement map:
  - `logkeeper_law::ClockBounds::{covers, union, union_all, rate_only}` ↔ `Logkeeper.DurableTime.ClockBounds` lattice join;
  - `logkeeper_contract::VerifiedClockRound` / `quorum_*_with_floor` ↔ `Logkeeper.DurableTime.{VerifiedClockRound, deriveOnlineBounds?, deriveOfflineBounds?, deriveAppendLower?}`;
  - `rtdb_log::DatabaseLog::{policy_floor, fleet_clock_bounds}` ↔ `policyFloor` vs `roundFleetBounds`;
  - `rtdb_value::lapse::held_for` ↔ suspend-safe elapsed duration over `(monotonic, CLOCK_BOOTTIME)`;
  - `bijection_store::port::pinned::effective_read_lease_for` ↔ two-sided rate + skew + precision lease budget (`rtdb_value::lapse`).
- negative controls:
  1. Mixed 2-of-3 fleet (`C05-9`/`F12-08`): feeding `signed_bounds = 10s` back into `policy_floor` drops `20.0s -> 11.5s`; wide `policy_floor = 60s` masking `1.5s` cluster disagreement (`C12-07`); same-zone collusion (`C12-10`); tampered `clock_bounds` signature failure.
  2. Higher drift rate (`C15-06`) & cross-node skew saturation: `3_000 ppm` strictly tightens holder windows / lengthens waiter delays vs `500 ppm`; invalid rate fails closed; `cell-due` / `Pin::should_renew_with_bounds` fail closed on wide skew.
  3. In-flight policy widening (`C12-08`) & post-await authority (`C12-18`): omitting `IDLE_BEACON_SUPERSEDED` or `published_witnessed_lo() >= horizon` returns false `ReceiptWitness::Advanced`.
  4. Host suspend (`C15-08`): `cell-due::firing` (`boot_elapsed > ceiling`) aborts claim; `ReadLease::is_expired_at` (`wall_elapsed >= span`) expires lease.
- maps-to: `spec/{log.allium, writer.allium, reclamation.allium}`, `spec/rtdb.allium` (`X-5`, `X-7`), `P7-03-clock-uncertainty`, `P7-04-lease-and-expiry-margins`, `P7-11-trust-assumption-register`, `04-proof.md`.
- Verify: none yet.

## P8-05-temporal-evidence-types Four-tier temporal evidence algebra, single-widening fold, and online vs offline separation

- status: todo
- Kernel 26 source (unexecuted). `VerifiedGroupObservation::observe` passes the verified group to `WitnessedTime::observe_verified`.
  `append_floor_reload` projects the RTE fields through future maximum folds under the original fault rank.
  Byte decoding, authenticated membership and actual clock discipline remain boundaries.
- Phase 12 source assessment (unverified). ReceiptRace connects the projected lower to retained expiry.
  The consumer takes the effective floor without further widening.
- Phase 11 source assessment. Conditional. log/src/signed_time.rs quorum_offline_lower_with_floor folds replay separately from online acquisition. KeeperTime consumes widened bounds once. A replay lower cannot substitute for a fresh cutoff round. Full path correspondence remains open.
- note: Phase 8 lane 05 (`452dcb3e`, `8a82a62d15`), Clock-04/05 (`3126bcecbe`, `103f6b9148`), Phase 9 lanes 04/05 (`lk:4eba2287`, `e1201e508df5`, `rt:1761f5f9d9`), and **Phase 10** (Lane 01 `rt:c0252947ae` keeping `Witnessed.policy_floor` distinct from `effective_bounds`, policy-aware `KeeperTime::advance_online`, persisted `policy_floor` on `PoolReceiptSweepRow`/`ReceiptBirthFloorRow`, honest issuance-clock premise; Lane 02 `lk:0840467df624` adding `Stamps::raw_range`, `PostSyncClockProbe`/`PostSyncClockRound`, `VerifiedAppendEvidence`, `BoundFreshPostSyncRound`; Lane 03 `rt:21b67feccd` adding `Unfolded.policy_floor`, `WitnessedTime::{unfolded_under, pending_lower_under}`, `PreparedWitness(VerifiedClockRound)`, retiring raw `Appended.upper`; adopted via `RT_ADOPT` `bfc0a935d2`). Source inspection only; nothing compiled, tested, linted, generated, or proved. Codex owns RTDB Lean under `verification/rtdb/**`.
- files:
  - Logkeeper (`452dcb3e`, `4eba2287`, `e1201e508df5`): `law/src/clock.rs`, `contract/src/{api,stamps,clock}.rs`, `verification/lean/Logkeeper/DurableTime.lean` (`SignedReading`, `SafeLowerBound`, `EvidenceOrigin`, `OnlineBounds`, `OfflineBounds`, `BoundedInterval`, `DurableTimeFact`, `HistoricalDerivation`, `IrreversibleDeadline`, `DeadlineVerdict`, `VerifiedClockRound`, `deriveIdleFold?`).
  - RTDB (`8a82a62d15`, `3126bcecbe`, `103f6b9148`, Slice 2 `1761f5f9d9`): `rust/crates/value/src/lapse.rs` (`RawSignedLower`, `WitnessedLower`, `lapsed_deadline`), `rust/crates/log/src/{signed_time,time,segment_log}.rs` (`LatestWitness::{Online, Replayed}`, `RoundTimer`, `FoldedWitness`, `WitnessedTime::{resume, peek_unfolded_rounds, mark_unfolded_carried, settle_recovered}`), `rust/crates/history/src/frame_header.rs` (`derive_idle_witness`, `checked_idle_witness`), `rust/crates/fold-persisted/src/{history/pins,meta/fold_meta}.rs`, `rust/crates/tx/src/{log_entry,replay,transact.rs,transact/receipts.rs,transact/adapter_resolve/receipt_admission.rs}`, `rust/crates/writer/src/pipeline/{backup,writer,writer/append,writer/row_deadlines,turns,seat}.rs`, `spec/{log.allium, writer.allium, reclamation.allium}`.
- propositions:
  1. **Single-widening soundness:** every raw keeper reading (`SignedReading` / `RawSignedLower`) is widened ONCE under per-answer `signed_i ⊔ policy_floor` at the Logkeeper-to-RTDB boundary (`WitnessedTime::witnessed`, `quorum_*_with_floor`), producing `SafeLowerBound` / `WitnessedLower` / `DurableTimeFact` satisfying `safe_lower_us <= t_end`.
  2. **No missing margin, no double margin, & historical provenance (`HistoricalDerivation`):** persisted `FoldedWitness` (`RTE\x04` or `RTZ\x04`), `HeadWitness` (`DbHead.witnessed_lo()`), and `FrameHeader` `ContinuingTime::Idle` store already-widened `SafeLowerBound` / `DurableTimeFact`; replay, writer prediction (`order_cursor_pin`), receipt status (`anchored_tx_status`), receipt admission (`admit_key`), and pin expiry (`expire_pins`) read that exact floor without re-subtracting `max_ahead_us`, connected in RTDB Lean (`RTDB/System/Assumptions/RecordedTime.lean`, `RTDB/Writer/{AppendWitness,AdapterWindow}.lean`) to `Logkeeper.DurableTime.{HistoricalDerivation, deriveIdleFold?, VerifiedClockRound}`.
  3. **Online vs offline separation (`C15-08`):** only a measured post-ack `PostSyncClockRound` bound to the exact verified append may certify `durable_before_cutoff`. The timing inequality `round_began_before` on `OnlineBounds` alone supplies no ordering. `LatestWitness::Online` records a locally observed append, without a durability upper bound; offline verification (`deriveOfflineBounds?`, `Witnessed::offline_bounds`, `Stamps::offline_bounds`) and post-restart `WitnessedTime::resume` / `settle_recovered` on cold state produce `OfflineBounds` / `LatestWitness::Replayed` and never pose as online bounds.
  4. **Idle Beacon consistency:** `project_idle_beacon`, `frame_idle_beacon`, `derive_idle_witness`, `checked_idle_witness`, and `certificate.rs` agree on the exact per-answer order-statistic lower bound under `policy_floor` (`same_policy_floor_online_offline_agree`, `deriveIdleFold_covers_online_same_floor`).
- refinement map:
  - `Logkeeper.DurableTime.SignedReading` ↔ `logkeeper_law::SignedReading` / `rtdb_value::lapse::RawSignedLower` / raw `SignedPosition.at_us`.
  - `Logkeeper.DurableTime.SafeLowerBound` ↔ `logkeeper_law::SafeLowerBound` / `rtdb_value::lapse::WitnessedLower` / `FoldedWitness::safe_lower()`.
  - `Logkeeper.DurableTime.OnlineBounds` ↔ `logkeeper_law::OnlineBounds` / `rtdb_log::Witnessed` (`is_online`) / `PreparedWitness` / `IdleTimeSample` (`VerifiedClockRound`).
  - `Logkeeper.DurableTime.OfflineBounds` ↔ `logkeeper_law::OfflineBounds` / `Witnessed::offline_bounds` / `Stamps::offline_bounds`.
  - `Logkeeper.DurableTime.DurableTimeFact` / `HistoricalDerivation` ↔ `logkeeper_law::DurableTimeFact` / persisted `FoldedWitness` / `Committed.witnessed` / `HeadWitness`.
  - `Logkeeper.DurableTime.IrreversibleDeadline` ↔ `logkeeper_law::IrreversibleDeadline` / `WitnessedDeadline` / `HistoryPin.expires` / `RetryIdentity.horizon`.
- negative controls:
  1. Compile-fail doctests (`logkeeper_law::IrreversibleDeadline::reached_by`, `logkeeper_law::round_began_before`, `rtdb_value::lapse::lapsed_deadline`).
  2. Lean controls (`Logkeeper.DurableTime`, `e1201e508df5`): `control_missing_margin_raw_lapses_early`, `control_double_margin_stalls_lapsed_deadline`, `control_offline_bounds_not_online`, `control_offline_accepts_jittered_round_without_zero_duration`, `control_changed_bounds_replay_deterministic`.
  3. RTDB regressions (`8a82a62d15`, `1761f5f9d9`): `pins.rs`, `append.rs`, `tx/src/transact/tests.rs`, `segment_log.rs`, `signed_time.rs` (`settle_recovered_removes_only_independently_confirmed_folded_witnesses_and_merges_floor`).
- maps-to: `spec/{log.allium, writer.allium, reclamation.allium}`, `spec/rtdb.allium` (`WitnessedInstant`, `X-7`); `05-proof.md`.
- Verify: `lake build Logkeeper.DurableTime` (Logkeeper), `cargo test --doc -p rtdb-value`, and Codex RTDB Lean consumption.

## P8-11-logkeeper-formal-exports Adopt Logkeeper `Genesis.nodup`, `WriterFaithfulTenure`, `MutationSettlement`, `VerifiedAppend`, and per-answer trace-bound `effective_append_durable_round` into RTDB Lean proofs

- status: todo
- Phase 13 source assessment (unverified).
  The same checked Home basis indexes the opener, owner projections, verified pages and historical JournalPrefix.
  JournalPrefix.mapped traces a retained transaction to an actual physical history slot under chain injectivity.
  Historical writer turns supply serialized admission, including the original sample that a native receipt need not encode.
  serialized_install folds selected writes between their actual neighbors and excludes a second contribution for that slot.
  StreamBasis.tail_coverage relates physical upload claims to the projected version at collection.
  Opening fidelity, authenticated basis selection, and concrete Rust refinement remain external to this induction.
- Phase 12 source assessment (unverified). Logkeeper b90a8560 checks the signed response vector before repair.
  JournalPrefix requires ordered events from verified pages and transactionDecoder uses the same projection.
  Faithful frame opening, event decoding, stream mapping and observed authority remain distinct premises.
- Phase 11 source assessment. Conditional. Log/Logkeeper.lean consumes HistoryRunSteps and same-state WitnessSelection. System/Multi/Logkeeper.lean binds a repaired slot to the prior digest. Exact acknowledgement and an interior slot are distinct. Physical opening, installation and live retry evidence remain inputs.
- note: Phase 8 lane 11 (`9c99db93`), Phase 9 (`8e7ebbfa0a0b`, `lk:e1201e508df5`, `rt:1761f5f9d9`), and **Phase 10** (Parent Codex `0f7048b9cb20`, `0e849f355e1f`, `1c48001c62a8` landing `RTDB.Log.Logkeeper.{acknowledged_range_survives, acknowledged_range_readable, acknowledged_range_on_successor_page, acknowledged_range_before_cutoff, tenureAtPrefix, acknowledged_epoch_before_reopening}`, `RTDB.Log.LogkeeperControls.stale_or_late_round_cannot_certify_range`, and `RTDB.System.Multi.{reopening_fences_acknowledged_writer, readback_distinguishes_roll_from_return}`; Lane 02 `lk:a806f772`, `7d964728`, `0840467df624` landing `TenureExtends`/`TenureHistorySteps`/`HistoryRunSteps`/`OperationAckBinding.liftContinuation`, `Plain.Path` interior Merkle proofs, `VerifiedAppendEvidence` deriving `batchDigestAt_eq_chainTo` & interior `toOperationAckBinding`, `WitnessSelection` + `BoundFreshPostSyncRound`, `verified_append_interior_durable_and_fenced`, and 13 controls; Lane 03 `rt:21b67feccd`, `a5041334e3`, `0e6f2fc281` hard-deleting `observe_verified_group` & raw `Appended.upper`, adding `VerifiedGroupObservation`, `ObservedAuthority`, sealed `Landed`, `Stand::rolled_end -> Option<Lsn>`, synchronous cancel-unknown drop guards, and same-node `A -> B -> A` prewarm/callback guards; Lane 04 `lk:bfeccbde8f5d` `KeyHome.lean`; Lane 05 `lk:39166bcaf462` `MutationSettlement.lean`; adopted via **`RT_ADOPT` `bfc0a935d2`** pinning `lk:0840467df624`). Keeps `P8-11` **OPEN (`status: todo`)** until remaining RTDB Lean work (Rust→Lean constructor refinement for `VerifiedGroupObservation`/`VerifiedAppendEvidence`, RTDB opening-head-CAS `WriterFaithfulTenure` construction, post-pin-cut RTDB adoption of `BoundFreshPostSyncRound`/`TenureExtends`, optional low precision fix `F06-21` `Arc::ptr_eq` across `Seat::forget`, and `lake build` + Verus + Cargo execution) completes.
- files:
  - upstream Logkeeper (`9c99db93`, `93d0668f`, `e1201e508df5`, `a806f772`, `39166bcaf462`, `7d964728`, `bfeccbde8f5d`, `0840467df624`): `contract/src/{api, roles, stamps, keys}.rs` (`VerifiedAppend` interior/stored/path helpers, `ClockRoundScope`, `PostSyncClockProbe`, `PostSyncClockRound`, `Stamps::raw_range`, `SegmentKeys::{list_page, inspect_live}`), `law/src/mutation.rs` (`CancelObligation`, `settle_cancel_obligation`), `keyhome/src/{home, home/commit, segment, bucket}.rs` (`unretired_page`), `verification/lean/Logkeeper/Ideal/Export.lean` (`TenureExtends`, `TenureStep`, `TenureHistorySteps`, `TenureHistory`, `WriterFaithfulTenure.{init, extendQuiet, extendRoll, extendNewEpoch}`), `verification/lean/Logkeeper/Plain/Path.lean` (`buildSiblings`, `merkle_binds_interior_leaf`, `merkle_binds_ordered_commitments`, `batch_seal_verifies_every_interior_position`), `verification/lean/Logkeeper/KeyHome.lean`, `verification/lean/Logkeeper/MutationSettlement.lean`, `verification/lean/Logkeeper/Composition.lean` (`SyncExtends`, `HistoryStep`, `HistoryRunSteps`, `OperationAckBinding.liftContinuation`, `VerifiedAppendEvidence`, `WitnessSelection`, `BoundFreshPostSyncRound`, `verified_append_interior_durable_and_fenced`).
  - RTDB production (`1761f5f9d9`, `8f5830ed05`, `21b67feccd`, `a5041334e3`, `0e6f2fc281`, `RT_ADOPT` `bfc0a935d2`): `rust/crates/log/src/{seat.rs, segment_log.rs, signed_time.rs, time.rs}` (`Stand::{own_segments, rolled_end -> Option<Lsn>, is_current_authority}`, `VerifiedGroupObservation`, `ObservedAuthority`, `SeatedPending`, `SeatedLog::{send_group, send_group_on, append_group}`, sealed `Landed`, synchronous `Drop` guards, `PreparedWitness(VerifiedClockRound)`, `Unfolded.policy_floor`, `WitnessedTime::{unfolded_under, pending_lower_under}`; deleted `observe_verified_group`), `rust/crates/writer/src/pipeline/{writer.rs, backup.rs, restore.rs, writer/row_deadlines.rs, writer/append.rs, writer/recovery.rs}` (`CancelUnknownGuard`, `PrefixCancelGuard`, `HistoricalOnly` stop; deleted raw `Appended.upper`), `rust/crates/cell/src/{handoff.rs, agent/{mover.rs, residency.rs}, lifecycle/{acts.rs, acts/parking.rs, acts/wake.rs, seats/movement.rs}}` (`PreWarmReady.predecessor_epoch`, `MoveFenceTarget::ExpectedTenure`, `LifecycleActs::{park_seat, roll_seat}`).
  - RTDB Codex-owned proof files: `verification/rtdb/RTDB/Log/LogkeeperControls.lean` (`8e7ebbfa0a0b`, `0f7048b9cb20`, `1c48001c62a8`, unverified), `verification/rtdb/RTDB/Log/Logkeeper.lean` (`0f7048b9cb20`, `0e849f355e1f`, `1c48001c62a8`, unverified), `verification/rtdb/RTDB/System/Multi/Logkeeper.lean` (`0e849f355e1f`, unverified), `verification/rtdb/RTDB/Log/Seal.lean`, `verification/rtdb/RTDB/Core/History/Time.lean`, `verification/rtdb/RTDB/Writer/AppendWitness.lean`.
- propositions:
  1. **Distinct genesis members (`F15-P8-5`):** Verify Codex's 7-field `Genesis` update in `RTDB/Log/LogkeeperControls.lean` (`8e7ebbfa0a0b`) and thread `g.nodup` through `RTDB.Log.Logkeeper` and `RTDB.System.Multi.Logkeeper`.
  2. **Faithful writer tenure (`C01-a` / `RTDB-EXPORT`):** Construct `Logkeeper.Ideal.Export.WriterFaithfulTenure` from RTDB's `AttachmentGeneration` `(database, writer_epoch)` and segment genesis `(writer, writer_node)` (`P8-10`/`10-proof.md`), replacing any unconstrained `TenurePartition`.
  3. **Trace-derived operation-bound durability with per-answer `FreshPostSyncRound` (`C15-04`, `F15-P8-6`, `F15-P8-10`):** Extend Codex's `RTDB/Log/Logkeeper.lean::acknowledged_record_on_successor_page` (`8e7ebbfa0a0b`) with upstream per-answer `Logkeeper.Composition.{FreshPostSyncRound, FreshPostSyncRound.ofZoneRound, effective_append_durable_round}` (`e1201e508df5`), proving all 8 conjuncts (distinct genesis members, exact durability `< cutoff`, history survival, exact content uniqueness, faithful export effectiveness, `ob.policyFloor = floor`, `ob.bounds.Covers floor`, `∀ a ∈ answers, ob.bounds.Covers a.bounds`).
  4. **Pre-reply `VerifiedAppend` binding & uncertain-suffix state machine (`P9-02-verified-append-binding`, `P9-03-uncertain-suffix-state-machine`, `02-proof.md`, `03-proof.md`):** Prove monotone `AppendExpectation::refine`, anti-spoofing step order in `Appended::verify` (`EndMismatch` only after authentic quorum/seal/links check), `WriterCore::advance` fail-closed gate, rolled-segment `S1` preservation vs `S2` stale-tail rejection (`C12-03`), prefix-only evidence advancement in `Landed`/`observe_verified_group`/`DeadlineWriter` (zero lease/capacity/bounds/witness mutation on rejected or wrong-end replies, `C12-02`/`C12-05`/`C12-06`), `InFlightGuard` cancellation marking `stand.mark_unknown()` BEFORE releasing `held`, and exact recovery witness settlement via `folded_witness_through_in` collecting BOTH `framed.witnessed` and `header.idle_rounds()` (`F12-03` #1, never pruning by `through <= head`).
  5. **Regime I–III mutation settlement (`C15-03`, `P9-08`):** Bind `RTDB.Log.Seal`, `rtdb-store::register`, and staged/cancelled upload settlement (`P8-02`, `P8-08`) to upstream `Logkeeper.MutationSettlement` and `Logkeeper.Composition.{HeadTrace, export_*}`.
- refinement map:
  - `Genesis.nodup` ↔ `logkeeper_contract::Replication::accepts_members` (distinct keeper and zone).
  - `AppendOp = (seg, pos, chainDigest)` ↔ `VerifiedAppend` constructed solely by `Appended::verify(&segment, &expected, verifier)` from immutable pre-reply `AppendExpectation` (`lk:93d0668f`, `rtdb:1761f5f9d9`).
  - `SyncTrace` + `stepTimeMono` ↔ keeper `Committer::decide` / `wait_ticket_settled` before releasing any segment reply (irreducible X-3).
  - `FreshPostSyncRound` / `PostSyncOrder` ↔ `Logkeeper.FreshRounds.Run` + `SegmentReads::stamp` / `Clock::witness` (`nonce ≠ ZERO_NONCE`, `deriveOnlineBounds?`).
  - `WriterFaithfulTenure` ↔ RTDB `AttachmentGeneration` / `ScopedHeadRegisters::roll_epoch` / `Writer::installed_head` (`P8-10-authority-and-succession`).
  - `MutationSettlement` ↔ `logkeeper_law::mutation` consumed by `rtdb-store::register`, `rtdb-blob`, and `rtdb-unit-store` (`P8-02`, `P8-08`).
- negative controls (authored in Logkeeper Lean `9c99db93`/`e1201e508df5` + `02-proof.md`/`03-proof.md` Rust tests, unchecked; mirror in RTDB proofs):
  - Duplicate member inflation (`F15-P8-5`), unrelated segment/foreign quorum (`C15-04` ii), `ZERO_NONCE` / round-before-sync (`C15-04` iii), stale tenure / unfaithful merge (`C15-04` iv), same-position different content (`F15-P8-6`), earlier-position sync, Regime I–III settlement (`C15-03`).
  - Phase 9 `02-proof.md`/`03-proof.md`: post-reply expectation substitution / `Sealed -> PlainRoot` downgrade, `unbound_writer()` (`InvalidWriterBinding`), forged short-quorum/wrong-end returning `EndMismatch`, stale `S1` reply injected on rolled `S2` (`C12-03` H2), 3-group split folding group 3 after group 2 fails (`C12-05`), wrong-end with valid 10s bounds mutating witness/bounds (`C12-06`), dropping unsettled `VerifiedPending` without `stand.mark_unknown()`, pruning `unfolded` by `through <= head` or omitting `header.idle_rounds()` (`F12-03` #1).
- maps-to: `FencedLog and TerminalLog from Logkeeper Ideal.Sys`, `P7-01-durable-mutation-algebra`, `P8-02-shared-mutation-settlement`, `P7-03-clock-uncertainty`, `P7-11-trust-assumption-register`, `02-proof.md`, `03-proof.md`, `05-proof.md`.
- Verify: `lake build RTDB.Log.LogkeeperControls RTDB.Log.Logkeeper RTDB.System.Multi.Logkeeper RTDB.Log.Seal RTDB.Writer.AppendWitness` from `verification/rtdb` (after `lake-manifest.json` refresh and Codex RTDB Lean updates).

## P8-13-assumption-reduction Enforce non-Linux clock fail-closed, boot-clock anchor integrity, process memory hardening, and closed X-1..X-7 register

- status: todo
- Phase 12 source assessment (unverified). The X-1 through X-7 premises remain external.
  No proof execution or deployment evidence follows from these source changes.
- Phase 11 source assessment. External. Preserve spec/rtdb.allium X-1 cryptography, X-2 conditional storage, X-3 durable disk, X-4 declared loss, X-5 clock rates, X-6 key secrecy and destruction, X-7 clock bounds. Local refusal mechanisms cannot discharge these assumptions.
- note: Phase 8 lane 13 (`2b673395`, `2bb848a919`), Phase 9 (`lk:e1201e508df5`, `rt:1761f5f9d9`, `bj:d7aed69b0a6`), and **Phase 10** (`lk:0840467df624`, `RT_ADOPT` `bfc0a935d2`): keeps all external boundaries explicit across `01`–`05-proof.md` — `X-1` (`ChainInjective H`, collision-free `plainHash`, AEAD `VerifiedAppendEvidence.logMatchesEncrypted`), `X-2` (provider conditional-write/metadata honesty, unfenced S3/Azure physical-termination impossibility, `StageExpiry` non-fence, unversioned key-home buckets), `X-3` (keeper WAL fsync & `factMatchesAcceptances`), `X-4`/`X-6` (RPC/checkpoint fetch availability, external Logkeeper `Maintenance::drop_segment` bypass), and `X-7` (common-mode skew across `> f` zones, suspend-counting monotonic clock `RateBoundedMeasurement`, honest receipt issuance-clock boundary `t_issue - issued_at_millis <= reserve_ms` vs unconditional contractual `issued_at_millis` TTL). Codex-only RTDB proof implementation under `verification/rtdb/**`; nothing compiled, tested, proved, or checked.
- files: Logkeeper (`2b673395`): `keeper/src/clock.rs` (`os_clock_reading`), `keeper/src/witness.rs` (`TimeSigner::{elapsed_since_anchor_us, check_reading, witness_reading}`), `keeper/src/hardening.rs` (`harden_process_memory`), `server/src/main.rs`, `keyhome/src/files.rs`, `docs/endgame/CONTRACT.md` §9.4; RTDB (`2bb848a919`): `rust/crates/host/src/process_runtime.rs` (`harden_process_memory`), `rust/crates/cli/src/main.rs` (`run_process`), `spec/rtdb.allium` § Provider contract (External X-1..X-7).
- propositions:
  1. **Non-Linux clock probe fail-closed (`C15-17`):** Every production call to `os_clock_reading()` on a host lacking Linux `adjtimex` returns `ClockReading::Unsynced { reason: ProbeUnavailable }`, causing `open_signer`, `TimeSigner::{witness_reading, position_reading}`, and `Segments::tombstones_due` to refuse without issuing deadline-grade timestamps.
  2. **No production raw-wall bypass:** `TimeSigner::witness` (raw `wall_us`, synthetic `max_error_us = 0`) is compiled only under `#[cfg(test)]`; every production signing path passes a `ClockReading`.
  3. **Boot-clock anchor integrity (`X-5`/`X-7`):** Once `TimeSigner` establishes `last_at_boot_ms = Some(then)`, any subsequent signing attempt where `(self.boot)()` returns `None` or `now < then` refuses with `SegRefusal::ClockAhead` (`ClockFault::Unsynced { ProbeUnavailable }`) without mutating `last` or `anchor_wall_us`.
  4. **Process memory hardening (`X-6`):** Both `logkeeper keeper` and `rtdb run` invoke `harden_process_memory()` before loading key material or opening stores, setting `RLIMIT_CORE = 0` (Unix/Apple/Linux) and `PR_SET_DUMPABLE = 0` (Linux), and abort startup on OS error.
  5. **Closed trust register:** Every `RTDB.Env` / `RTDB.System.Assumptions` external parameter is a carrier of a `spec/rtdb.allium` Premise ledger row (X-1 to X-22; Phase 17 lane 08 split the former X-1..X-7 register so that each row has one producer) (`D-clock-config`, `F15-P8-9`, `F15-P8-10`, and Bijection X-7 read-lease default duplication all closed in source across `1091224031`, `3126bcecbe`, `e1201e508df5`, and `d7aed69b0a6`), with zero hidden free hypotheses (`EndsFinal`, `LastSeal`, `syncedAt`, `members.Nodup`) outside derived reachable invariants.
- refinement map: `os_clock_reading` → `keeper/src/clock.rs::os_clock_reading`; `boot_anchor_ok` → `keeper/src/witness.rs::TimeSigner::elapsed_since_anchor_us`; `process_hardened` → `logkeeper_keeper::harden_process_memory` & `rtdb_host::process_runtime::harden_process_memory`; `ExternalTrust` → `spec/rtdb.allium` External class `X-1`..`X-7` & `P7-11-trust-assumption-register`.
- regression sources (unexecuted): Logkeeper `keeper/src/clock.rs::tests::{unsynced_reading_exposes_no_wall_or_error, non_linux_os_clock_reading_fails_closed}`, `keeper/src/core/tests/witness.rs::{boot_clock_loss_or_regression_after_anchor_refuses_to_sign, clock_discipline_gates_reject_unsafe_readings}`, `keeper/src/store/tests.rs::a_fresh_signed_store_refuses_unsynced_probe_unavailable_clock`, `keeper/src/hardening.rs::tests::process_memory_hardening_disables_core_dumps_and_linux_dumpable`; RTDB `rust/crates/host/src/process_runtime.rs::tests::process_memory_hardening_disables_core_dumps_and_linux_dumpable`.
- negative controls:
  1. Restore `ClockReading::Synced { wall_us: wall_us(), max_error_us: 0 }` on non-Linux: breaks (1).
  2. Replace `Err(ClockFault::Unsynced { ProbeUnavailable })` with `0` in `elapsed_since_anchor_us`: breaks (3).
  3. Remove `harden_process_memory()` from `server/src/main.rs` or `cli/src/main.rs`: breaks (4).
  4. Drop `sync_parent` after `rename`/`remove_file` in `keyhome/src/files.rs`: breaks X-3 durability across power loss.
- maps-to: `spec/rtdb.allium` § Provider contract, Premise ledger; Logkeeper `docs/endgame/CONTRACT.md` §9.4; `P7-11-trust-assumption-register`.
- Verify: none yet.

## P1T-05-wire-clock-bounds-evidence Authenticated fleet ClockBounds on ReadPage, PinFeedReply, PlaceCensusReply (Bijection Phase 1T Lane 05, F06-01)

- status: source implemented, unchecked
- note: RTDB.Read.Fresh.WireClock models emission, unavailable and untimed replies, and verification under X-1, authenticated RPC dispatch and X-7. The earlier unconditional coverage and absence claims below are narrowed to timed replies. Configured principals can receive no envelope when the database has no fleet observation. The generic page validator checks present scalars only. Rust refinement, crypto and clock honesty remain assumptions.
- files:
  - `rust/proto/data/evidence.proto` (`ClockBoundsEvidence`), `rust/proto/data/read_results.proto` (`ReadPage.clock_bounds = 19`), `rust/proto/data/changes.proto` (`PinFeedReply.clock_bounds = 3`), `rust/proto/data/read.proto` (`PlaceCensusReply.clock_bounds = 9`)
  - `rust/crates/adapter-api/src/evidence/clock_bounds.rs` (`ClockBoundsSeal`, `decode_bounds`, `encode_unsealed`, `seal`, `verify`, `verify_unsealed`), `rust/crates/adapter-api/src/evidence/mod.rs`
  - `rust/crates/writer/src/pipeline/writer.rs` (`WriterHandle::fleet_clock_bounds`)
  - `rust/crates/database/src/replica.rs` (`ReplicaHandle::fleet_clock_bounds`), `rust/crates/database/src/lib.rs` (`DatabaseHandle::fleet_clock_bounds`), `rust/crates/database/src/serving.rs` (`HostedDatabase::fleet_clock_bounds`)
  - `rust/crates/cell/src/head_access.rs` (`SealedDatabase::fleet_clock_bounds`)
  - `rust/crates/adapter-server/src/data/adapter.rs` (`Call::clock_bounds_evidence`, `ReadCall::read`), `rust/crates/adapter-server/src/cell/heads/route/sealed_read.rs` (`BoundHeads::sealed_snapshot_read`), `rust/crates/adapter-server/src/data/service.rs` (`DataService::pin_feed`, `DataService::place_census_with_report`), `rust/crates/adapter-server/src/protocol/pages.rs` (`typed_read_page`), `rust/crates/adapter-server/src/verbs.rs` (`verbs::pin_feed`), `rust/crates/adapter-server/src/verbs/data.rs` (`verbs::data::read_page`)
  - `spec/read.allium`, `spec/history.allium`
- propositions:
  1. **Committed-only coverage without idle beacons (`F06-01`):** Every cut-bearing `ReadPage`, recorded `PinFeedReply`, and `PlaceCensusReply` emitted by a seated/fresh-probed writer, follower, or sealed reader carries validated `ClockBoundsEvidence` reflecting `DatabaseLog::fleet_clock_bounds()` (`policy_floor ∪ observed_clock_bounds`), never substituting `ClockBounds::DEFAULT` when bounds are absent or invalid.
  2. **Seal binding and domain separation:** On capability routes, `ClockBoundsSeal` binds `(activation, cell, pool, database_id, cut_position, cut_time_micros, max_behind_us, max_ahead_us, max_rate_ppm)` under distinct domain `"rtdb.data.v1/clock-bounds/v1"`, rejecting tampered bounds, cut swaps, cross-database/cross-pool swaps, activation mismatches, and unsealed payloads; configured-principal routes reject unexpected seals via `verify_unsealed`.
  3. **Fail-closed on absence or invalid bounds:** Missing `fleet_clock_bounds()`, invalid `ClockBounds`, or missing `PoolSigner` on a capability route returns `Reason::Unavailable`, and `verbs::data::read_page` rejects any `ReadPage` carrying invalid `ClockBoundsEvidence`.
- regression sources (unexecuted):
  - `rtdb_adapter_api::evidence::clock_bounds::tests::{clock_bounds_seal_round_trips_for_positive_and_genesis_cuts, clock_bounds_seal_rejects_every_tampered_field_or_wrong_cut_or_key, clock_bounds_rejects_invalid_x7_bounds_on_encode_seal_and_verify}`
  - `rtdb_adapter_server::verbs::tests::adapter_read_page_validates_clock_bounds_evidence`
  - `rtdb_adapter_server::data::adapter::tests::races::ordinary_committed_read_emits_conservative_fleet_clock_bounds_without_idle_beacons`
- maps-to: `spec/read.allium`; `spec/history.allium` (`FeedPin`); Bijection `F06-01`.
- Verify: `cargo test --locked -p rtdb-adapter-api --lib evidence::clock_bounds::tests && cargo test --locked -p rtdb-adapter-server --lib adapter_read_page_validates_clock_bounds_evidence && cargo test --locked -p rtdb-adapter-server --lib ordinary_committed_read_emits_conservative_fleet_clock_bounds_without_idle_beacons && cargo check --locked -p rtdb-writer -p rtdb-database -p rtdb-cell -p rtdb-adapter-api -p rtdb-adapter-server --all-targets`.

## P8-12-stale-shells-and-dependencies Consolidated Codex rebind and retirement queue for drifted RTDB shells, shell_tests, TRACE.md, and Logkeeper dependency shells

- status: todo
- Phase 13 source assessment (unverified). logkeeper-frame-commitment binds exact root selection and stored witness validation.
  logkeeper-restorable-floor binds the KeyHome revision, inclusive generation guard and replica follow.
  keyring-lease binds read acquisition after ciphertext I/O and checks at each chunk and return.
  These source controls do not establish provider behavior or completion.
- Phase 12 source assessment (unverified). The keeper bindings follow FenceCertificate.check and packet_position.
  Paired controls challenge a substituted certificate, a split cut and a wrong interior commitment.
- Phase 11 source assessment. Open pending authorized verification. See the Phase 11 binding map below. Earlier line numbers and revision selections are historical investigation leads only.
- Phase 11 binding map under verification/rtdb. Each group names a guard that must survive mutation.
  - staging-disposal, shard-disposal, lifecycle-receipts and terminal-disposal follow durable attachment, exact transfer, pending cancellation and policy-covered time. Reject an absent Writing member, dropped debt or relabelled lower.
  - append-witness, seat-roll, group-commit, fired-row-dues, n1-idle-floor, exact-before-fence and window-pending follow the sending stand, historical observation, settlement and the typed retry key. Reject a foreign stand, replay as fresh time, a substituted horizon or missing canonical comparison.
  - row-deadline-head, suspension, restorable-floor, reclaim-wiring, terminal-successor and retained-trust-predecessor distinguish positive retirement from a missing read. Keep key custody, the complete group commitment, exact head and predecessor identity.
  - due-report, multi-replay, standing, hold-close-due and TRACE.md follow cover joins, replay and the current callback and placement owners. Reject rank regression and wrong tenure.
  - anchored-receipts, authz-receipt-birth, answer-guard, placed-ever and s3e-typed-refusals distinguish expiry, conflict, unavailable evidence and deletion. Keep adapter and coordinator openings intact.
  - Retire bulk-mask-before-unfence, bulk-mask-refuses-write and bulk-retire-after-resolution with their deleted protocol. Follow the surviving membership, predicate erasure, mask and retirement laws in SHELL-LAWS.md and spec/README.md.
  - dependencies/logkeeper-restorable-floor.json and logkeeper-seat-roll.json follow the selected Logkeeper settlement and signing sites. Dependency shells require the same checkout as the Cargo and Lake selections.
- Phase 12 source updates follow SealHistory.restore_chain through exact_floor_frame and VerifiedFloorFrames, Stage through install_stage and Publish through Retained and StoredReceipt.decide.
  The adapter-erase mutation now targets the ordered attempt after probe adoption.
  Keep paired controls for strict floor comparison, equal physical markers, archive database substitution, hidden intent, occupied keys and changed attempt epoch.
- Outstanding evidence. Neither positive bindings nor the paired shell_tests mutants were executed. Revisit transitive cell-records restore and floor evidence, staged-publication, adapter-erase and unchanged writer controls when auditing drift. No aggregate discharge follows from this map.
- maps-to: verification/rtdb/SHELL-LAWS.md, verification/rtdb/TRACE.md, spec/README.md and the P8 owner entries above.
- Verify: only on later authorization, run the shell gate against the selected dependency and the shell_tests discovery suite with nonempty coverage.

## X-23-served-claims A pool node keeps the served claims of a process that writes nothing

- status: decided 2026-12-22 and implemented (unbuilt, unrun, no proof): a node of the pool records a follower's or an analytical reader's served claims in its own served log, and such a process writes nothing.
  The follower role's explicit denial of writes and its unwrap-only key access stay as they are.
- files: `rust/crates/log/src/served.rs` (`ClaimKeeper`, `PoolLog::keep_for_reader`), `rust/crates/log/src/keeper/read_only.rs`, `rust/crates/cell/src/peer/served_claims.rs`, `rust/crates/cell/src/peer.rs` (`admits`), `rust/crates/database/src/replica.rs` (`Claimed`, `AppliedHead::at`).
- obligation: every position a reader releases from an unended segment is covered by a claim durable in some pool node's served log before the release, and that node's settlement raises its incident when a declared loss revokes it. A lost reply or a repeated request adds no record for a claim already held.
- premises: X-4, X-10 for the serving node's log, and X-23 narrowed to a certificate role checked at the node and again at the reader's own ports.
- mutation-controls: publish before `Claimed::keep` answers; take the claim's base from the request; accept a segment the head does not name; accept a member record of another role or pool; let `ReadPort` send an append.
- maps-to: `spec/log.allium` and `spec/rtdb.allium` (X-23, R-04a), `dev/architecture/log.md`; Lean `Logkeeper.Served`.
