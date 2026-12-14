# Proof tasks

Design sources for holistic-RTDB proof tasks live outside this repository at `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/` (each pass's `RECONCILED.md` and cross-pass amendments) and `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/implementation/DEVIATIONS.md`.
Target proof format (Pass P): Lean models under `RTDB.<Subsystem>` (`Spec` generated from `spec/<subsystem>.allium` by pinned `spec-lean`, hand-written `Laws` and guard-ablated negative-control theorems), Verus contracts inline on compiled product functions with ghost-only laws modules in the owning crate, and no TLA+/mCRL2/HyperLTL/Apalache/SMT.
Codex agents implement the proofs; Claude lanes write source, specs and tests only (owner, 2026-12-04, PROOFS-v1).
A source lane that changes code a proof mounts appends a task here instead of editing Verus, Lean or TLA, and keeps only the mechanical `area.json` path re-points the pre-push binding check needs.
No prover runs until the final pass: a written task names its checker command in the commit's `Verify:` trailer and in `VERIFY-DEBT.md`.
`status:` is `todo`, `claimed`, `written <sha>`, or `retired`.
S3E retired obligations for removed mechanisms. Their original statements remain in this ledger for historical reference.

## Trust original receipt scope

- Model and negative controls are in `verification/rtdb/RTDB/Trust/ReceiptScope.lean` and `verification/cases/lean-AuthzReceiptScope.json`.
- The model assumes an authenticated complete Control observation keyed by the stable principal and full issued retry key.
- Link the model to the live Control CAS, deciding receipt owner, and current recovery admission after those ports are connected.
- Verify: `lake env lean RTDB/Trust/ReceiptScope.lean` from `verification/rtdb` and the registered `lean-authz-receipt-scope-*` controls.

## Source citation for anchored receipt IIDs

- status: todo
- In `verification/rtdb/RTDB/Writer/AnchoredReceipts.lean`, change the source citation for `TableIids::at` from `keys/src/lineage.rs` to `value/src/id.rs`.

## Restore-chain start binding with an independent oldest link

- status: todo
- obligation: The original `the_first_entry_is_bound_to_the_start` in `d3244e7ae5` claimed that a verified nonempty page from a head implies `start = .fromHead (some oldest)` for an independent implicit `oldest`.
- reason: A verified singleton page starting from its opening link and ending at birth is a counterexample whenever `oldest` differs from the opening link.
- The checked start-binding law ties the authenticated head to the actual opening link.
- Any independent oldest-link assertion needs its own premise linking that value to the verified walk.

## Published compaction and legacy point erasure refusals

- status: todo
- files: `verification/rtdb/RTDB/Repr/Catalog/Representation.lean` and `verification/rtdb/RTDB/System/Execution/Compaction.lean`.
- obligation: The former `catalog_substitution_at_admitted_point` and `compacted_reread_keeps_admitted_point` required `(point.refuses earlierView ↔ reread.refuses laterView) ∧ (¬ point.refuses earlierView → ∀ event, point.wins earlierView event ↔ reread.wins laterView event)` under their original trace hypotheses.
- reason: `fe3063f73d` removed `Point.refuses` when P11 changed point reads to erase-filtered winners.
- The current applied trace tracks winner equality, which also holds for two views with no winners when only one view carries a later erase marker.
- The checked winner laws cover the current observation, and reintroducing a refusal observation would require an explicit source-level contract and evidence for it.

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

## P3 PlacementToken::continues
- status: written dc2fba27fa
- files: `rust/crates/node` catalog placement (`PlacementToken`, `PlacementAt`, `PlacementOrigin::SameWriterRoll`) (`0d3ec78b01`)
- obligation: a token minted at `(database, version, segment)` continues only at that head, or through `SameWriterRoll` to a later version of the same database; every other head CAS (wake, failover, handoff, move, restore, End, declared loss) places afresh.
- maps-to: `allium/rtdb-multi.allium` `NativeSqlCheckpointReads`
- mutation-controls: accept an equal segment at another version; accept a roll to another database; accept a roll to an earlier version.

## P4 OwedDestroysOutliveNoLineage and destroy ordering
- status: written 28b4ee5554
- answered: bug, fixed in 7aaaae9e3d: `owe_committed_revocations` owes each group the request names that the head holds revoked by this database, not the latest revocation's, and `transact_in` replies only once that owe succeeds, so retrying A owes A or fails.
- answered: bug, fixed in bdf77ea91a: `Work::batchable` refuses a request with any `revoked_groups`, as it refuses an erase, so every revocation goes through `transact_in`, which awaits `owe_committed_revocations` before it replies.
- answered: no other commit route can revoke. Funded writes are refused by `Transact::check_funded_shape` (`uses_custody`); managed workloads only carry a client transaction under `Write`/`CustodyWrite`, whose `check_write` denies `RevokeCustodyGroup`, or `CloseWriterGuarded`, which must have no ops; adapter submits carry only key-value `adapter::Op`s; Store appends, timed or not, refuse any op beside their one Store op and any `otherwise`; source ingest and binds build only `Put`/`Delete`/source ops; session writes build only `Put`/`Delete`/`Erase`/`Declare`; Store holds, beacons, closure scans and terminals append control records. The inherited revocation `revoke_inherited` issues goes through `transact_in`.
- answered: one transaction revoking several groups, or a revocation beside a custody release, was always owed in full: the fold stamps every revocation of a transaction with its basis.
- answered: disposal ordering. The remaining-due check runs before any deletion; a disposal with any unexecuted custody-due record deletes nothing and defers (as DisposalUnresolved), raising an incident within DEADLINE_MARGIN; `:183`'s skipped uncovered destroy makes `:648` defer, not proceed. Prove against the fixed ordering once it lands.
- files: `collection/custody-due` record writer and executor, `erase_ledger::MaskedThrough`, the key-home destroy (`538d2899b2`, `adee66a136`, `2dab06fb12`)
- obligation: a disposal that leaves a member of the family undisposed deletes nothing while an unexecuted custody-due record its database originated remains, and the family's last disposal, which removes the lineage's domain and key, deletes nothing while any unexecuted custody-due record of the family remains; a destroy executes only once its revocation is durable and the origin's masking mark covers it; hence no reader meets a destroyed key before a revocation explains it, and a missing key with no revocation or erase still Faults.
- maps-to: `dev/doc/gc.allium` `OwedDestroysOutliveNoLineage`; the missing-key law (`explain_missing_key`, 161289a7b1)
- mutation-controls: destroy before the mark advances; disposal ignoring a due record; revocation acked before the due record is written; the batch route replies before `owe_committed_revocations`, or a revocation is batched without it (`Work::batchable` admitting a request with `revoked_groups`); `owe_committed_revocations` owing only the head's latest revocation basis; delete-before-check: a disposal pass that sweeps, or removes a manifest or birth record, before its owed-destroy check (`discharge_before_disposal` moved after `sweep_disposed`, or `forget_ended`'s founder check moved after `forget_birth`); a disposal that proceeds after `discharge_family_destroys` skips an uncovered destroy; a deferral that raises `DisposalAwaitsDestroy` clear of the margin, or never raises it; a non-final disposal that waits on a parent's record; a last disposal that ignores a descendant's record (`ends_its_family` always false, or `refuse_while_owed` filtered by origin at the founder) — each must fail.

## P5 TypedRange ordering
- status: written 6c550c63bb
- files: `rust/crates/types/src/id.rs` (`EntityId::handle_bytes`, `TypedRange`) (`95e4f65e05`)
- obligation: for all ids a, b: `handle_bytes(a) < handle_bytes(b)` iff `a < b` under `EntityId`'s derived `Ord`; `TypedRange::contains` equals membership in the half-open interval; `between` refuses endpoints of different variants.
- maps-to: the `TypedRange` doc comment
- mutation-controls: integer encoding without the sign flip; little-endian integers; a length prefix on strings.

## P6 Erase applies at most once per key, and re-issue is safe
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
- files: `rust/crates/fold-core/src/temporal/event_step.rs` (`admit`, `admit_genesis`; `Admission` is now `Skip | Apply`), `rust/crates/database/src/read.rs` (`ReadAdmission::family_closure`, `ReadAdmission::mask`) and `rust/crates/fold-core/src/erasure/mask.rs` (`EraseMark::covers`); the Verus areas `verification/verus/temporal` (`laws.rs` `later_erasure_is_a_refusal_only_through_the_admission_head`, `link_projection.rs` `admit`, `admission` and `admission_projects_to_the_link`) and `verification/verus/temporal_admission`; the Lean link `verification/rtdb/link/areas/temporal` (`link_admit`, `link_admission`, `link_answer`, their `specs.json` rows and controls); the Lean core `RTDB.Core.Temporal` (`Fold.lean` `Admission.refuse`, `admissionRefuses`, `admit_refuses`, `answer`'s `.erasedUnderView`; `Refusal.lean`, `Ref.lean`, `OrderedRead.lean`, `FoldRows.lean`, `Controls.lean`) and its users (`Query/ReadAdmission.lean`, `Read/Changes.lean`, `Erase/Views.lean`, `Erase/Temporal.lean`, `System/Execution/ErasureRead.lean`, `System/Assumptions/ErasureHeldView.lean`, `Repr/Range.lean`, `Repr/Catalog/RangeRefinement.lean`); the trace generator `RTDB/Trace/Temporal.lean` and `verification/traces/temporal.tsv`, which still emit `expect-refuse`.
- obligation: masking, not refusal (E3, owner-approved; ERASE-INFLIGHT bounds it).
  Drift MUST be resolved by re-proving masking; restoring refusal semantics in any artefact is a regression, not a fix.
  Drifted artefacts, each to be re-proved or deleted: the Verus `temporal` area (`laws.rs` `later_erasure_is_a_refusal_only_through_the_admission_head`, `link_projection.rs` `admit`, `admission`, `admission_projects_to_the_link`) and its `area.json` mutation controls, any of which still targeting `refuse_if_erased`, `crossing_erasures` or `scan/admission.rs` (deleted in 98c2183b02) must be re-targeted or removed; the Verus `temporal_admission` area; the Lean link lemmas `link_admit`, `link_admission`, `link_answer` with their `specs.json` rows and controls; the Lean core lemmas `Admission.refuse`, `admissionRefuses`, `admit_refuses` and `answer`'s `.erasedUnderView` branch, and every user listed under files; `RTDB/Trace/Temporal.lean` and `verification/traces/temporal.tsv` (`expect-refuse` rows).
  Law: `admit` applies an event iff `time <= seen && !already_erased && (erase || (time <= cut && time < cap))`, so an erase in `(cut, seen]` applies and masks its entity's prior versions rather than refusing; `admit_genesis` applies only an erase at or before the head; a read admitted at `(cut, seen)` answers `Ref` over the history at `cut` with the versions covered by an admitted erase omitted, each erase covering its entity's versions through that erase's admission time, and later puts of the entity preserved, never `rtdb/erased-under-view`; the trace's refused rows become empty answers.
- answered: a ledger erase entry recorded no ordinal, so it covered all of `t_e` and over-masked a put its own transaction ordered after it, in a descendant's read, the erase pass, a merge's scoped erases and the adapter resolver (data loss).
  Fixed in 58105831e5 (FORMAT 91): each ledger page records its subjects as `(iid, ordinal)`, taken from the staged write's erase events, and every reader masks through `(t_e, ordinal)`; `EraseMark::through` is gone.
  A subject another database resolved for an erase by predicate keeps `u64::MAX`, since no order relates that database's versions at `t_e` to the erase.
  The search rectangle, which has no ordinal, keeps a rectangle at `t_e` as an inexact candidate that the scan's exact masks decide.
  The `captured-erasure.json` shell binds the ledger page, `LineageErasures::add`, the owed entry's staged ordinals and the pass's patch.
- maps-to: `verification/kernel/6-erasure.md` ER-2; `dev/doc/fts.allium` `CapturedReadAdmission`; `dev/doc/tx.allium` read-basis note; `verification/kernel/3-temporal.md` OD-T1, T4 and G11.2 (still state the refusal; rewrite them with the proof); `dev/doc/rtdb-engine-proof-properties.md` TD5.
- mutation-controls: the re-pointed `area.json` controls `ignore_later_erase` (erase Skips), `admit_erase_past_the_head` (erase past `seen` applies) and `erase_obeys_cap` (erase gated by the cap) must each fail; add one that drops `already_erased` and one where an erase past the cut Skips instead of masking.
  A ledger erase compared by time only must fail: `test_a_ledger_erase_cannot_be_compared_by_time_only` in `shell_gate.py` widens `LineageErasures::add` to `ordinal: u64::MAX`, drops the page's ordinals, takes the earlier of two ordinals, drops the staged ordinals from the owed entry, and reduces the patch's comparison to `system_from <= t_e`; each is rejected.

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
  `earliest_unheld_deadline` now takes, for each missed IID, the minimum recorded deadline over every `t_e` above what the basis masks it through, up to the retained one, falling back to `unrecorded` for the retained `t_e`.
  That covers the earlier missed erase's deadline; another erase admitted in that range may make it earlier still, which only re-bases the read sooner.
- answered: use the conservative aggregate. Including a held erase's earlier deadline only re-bases sooner (fail-safe); (7)'s guarantee is "served until at least min(deadline over the range)". No code change.
- files: the pure decisions in `rust/crates/db/src/domain/erase_predicate.rs` (`Resolver::complete`, `Resolutions::{complete, all}`, `PredicateErase::{read_resolve, job_resolves, key_spent}`, `key_id`); `rtdb_types::ErasePredicate::{matches, matches_handle, over_keys}` and `TypedRange::{between, contains_handle}`; the resolution and key-spend steps `resolve_predicate_roots` and `spend_predicate_key` and `resolve_before_disposal` of `ErasePlan` in `rust/crates/erasure/src/passes/erasure/plan.rs`, and `Entry::{scope, predicate, inflight}` with `subjects` in `rust/crates/db/src/domain/erase_ledger.rs`; the scope-only erase (`Op::EraseScope`, `Effect::EraseScope`, `OwedNotice::with_scoped`) and its use in `MultiDatabase::erase_rows`; and the in-flight bound in `rust/crates/index/src/erase_inflight.rs` (`EraseInflight::{new, recorded, deadline}`, `require_within`, `InflightBasis::missed`, `Missed::deadline`), `LineageErasures::{record_inflight_until, earliest_unheld_deadline}`, `Erasure::erases_above`, `MultiDatabase::recorded_inflight` and `MultiServing::check_erased_since`. Extend the ER-n laws of `verification/kernel/6-erasure.md` §4.7 with them.
- obligation: (1) the union an entry masks names only entities the predicate holds, and every version at or below t_e of such an entity that any database of the scope, or a fork of it taken later, will ever hold; (2) what the union masks of a database's versions at or below t_e is independent of the order in which resolvers ran; (3) a resolution counts as complete only when a writer made it or the job made it from a root cut at or after t_e; (4) every scope member, rooted, rootless or disposed, has a complete resolution before the predicate key is destroyed, every rooted one is covered, and no record outside the sealed predicate holds a value it names; (4c) disposal never outruns resolution: a database of the scope is tombstoned only after its complete resolution of every predicate erase naming it is recorded, and a deferred disposal within `DEADLINE_MARGIN` of the erase's deadline raises an incident; (4d) a read that must resolve a predicate whose key is destroyed is refused and raises an incident, never answered unmasked; (4a) no root or checkpoint a fork can still be cut from, of the issuer or any descendant, within W_max, needs the predicate after the key is destroyed: every version it holds at or below t_e that the predicate matches is named by the entry or a recorded resolution; (4b) a predicate that names no row of an issuer with a fork child records an entry naming the predicate, the scope and t_e with no issuer iids, which is resolved, masked and spent by exactly the rules of a non-empty one; (5) a retry seals under the same key; (6) a typed range between ids of two variants, and a predicate of no ranges, are refused; (7) work whose masks miss an erase is never served once the lower bound of a fresh keeper witness passes that erase's t_e plus the `T_INFLIGHT` its entry recorded, and is served while the witness has not passed the conservative aggregate deadline; (7a) for each erase the bound enforced equals the bound its receipt stated, whatever the cell's bound is later; (7b) where a read misses several erases of one IID, the deadline it is held to is no later than the minimum of their recorded deadlines, though the masks keep only the IID's latest `t_e`; (8) `Missed::deadline` is no later than the recorded deadline of every erase the current head holds that the basis does not, own folded erases and ledger erases alike, with a closed erase counted as past every deadline; (9) every `T_INFLIGHT` a cell accepts lies in one minute to one day, and with `ERASE_REWRITE_BOUND` stays within `LEGAL_ERASURE_BOUND`.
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

## P18 The adapter retry's log scan is the writer's
- status: written 525324e5f2
- files: `rust/crates/erasure/src/passes/adapter_erase.rs` (`erase_rows` is a free function over an `AdapterErase` holding the writer and its `EraseSite`; `never_committed`), `rust/crates/db/src/multi/erase_port.rs` (`ErasureView::committed_since` and `ATTEMPT_SCAN_RECORDS`, moved from `adapter_erase.rs` unchanged); `verification/rtdb/TRACE.md` P6 row.
- obligation: the P6 trace still holds over the split: a retry erases only where `committed_since` answers `Some(false)` for the attempt it recorded, and that scan reads the same log, coordinates and floor as before.
- maps-to: `RTDB.Erase.AdapterRetry` `at_most_one_erase_per_key`, `committed_without_receipt_expires`
- mutation-controls: `committed_since` answering `Some(false)` past `ATTEMPT_SCAN_RECORDS`; `never_committed` ignoring a recorded frame — each must fail.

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
  The incident laws cover the retained inventory of listed erases, deadline rereads, unreadable deadlines, and the original returned error.
- answered: keep every unresolved erase. Fixed in the source: on any early return `erase_positions` still owes each erase whose audit failed or did not finish, the one it was on and every later listed one (`still_owed`), and never `Some([])`; `run_erasures` reads the deadline of an owed erase it had not loaded, and an erase whose ledger entry it cannot read pages as the no-witness branch does, so `PassContended` and `PassFailedNearDeadline` carry `erase_by: Option<Timestamp>`. Owed on the proof lane: (13) over the retained set, and the `page-successors.json` shell rule "the incident path checks only owed deadlines" re-pointed to the `paged` match.
- answered: no fence at append is possible, since the ancestor's erase is in another database's log, so (10) is two parts: (a) a publish overtaken at the final ledger check, now the last await before `append_group` (after event residency and the unrooted write), is never appended; (b) an artefact whose `planned` mark predates an erase recorded after that check is appended but covered (IDEAL: outputs built before the latest erasure are refused or covered): reads mask it by the read law, and the erase job's footprint and audit must include every artefact `masked_under(planned)` below the erase, whatever its publish time.
- answered (b): bug, found by reading at the (a) fix, fixed in fbeeff71b2: each derived file now records `planned`, the ledger mark the writer stamps as it appends the `Publish` (FORMAT 88), and the pass holds every derived file the footprint reaches whose mark predates the erase, of any kind and whatever its file's content reads, patching the file again, dropping the file and puncturing it, while the audit's `held_artefacts` fails as long as a database of the subtree still reads one; a patch now drops the union of the derived files of every subtree view of the file, so a fork child's derived file on an inherited file goes too.
- answered: yes. The raw-original audit applies only to objects with no outside reach. A shared original legitimately stays readable to readers outside the erase scope (siblings and ancestors are separate databases, CONVERGENCE-3 §5.1); the overlaid-view audit covers shared files for in-scope readers. (7) states that split.
- files: `rust/crates/db/src/multi/flush.rs` (`FlushWriter::publish_derived`), `rust/crates/writer/src/multi/writer.rs` (`WriterHandle::planned_head`, `PlannedPublisher`), `rust/crates/writer/src/domain.rs` (`ledger_overtaken`), `rust/crates/maintenance/src/jobs/domain.rs` (`lineage_chain`), `rust/crates/erasure/src/passes/erasure.rs` (`LineageSuccessors::{follow, overlay, resolved}`, `Collector::{run_erasures, erase_positions}`, `within_margin`, `with_successors`, `successor_objects`), `rust/crates/erasure/src/passes/erasure/patch.rs` (`Patcher::patch_file`, `Replacement::{decode, encode}`), `rust/crates/erasure/src/passes/erasure/swap.rs` (`EraseSwap::{erase, rebuild, carried}`, `successors_over`, `add_edit`), `rust/crates/erasure/src/passes/erasure/plan.rs` (`Erased::{held, held_artefacts}`), `rust/crates/fold-persisted/src/catalog/publish_record.rs` (`PublishRecord::{planned_under, check_planned}`, `DerivedFile::planned_before`), `rust/crates/erasure/src/passes/erasure/audit.rs` (`ErasureAudit::replaced_by`), `rust/crates/keys/src/keyrings.rs` (`erase`, `page_successors`, `lost_pages`), `rust/crates/unit-store/src/unit_store.rs` and `view.rs` (`PageView`, `view_range`), `rust/crates/page-patch/src/lib.rs` (`patch_block`, `patch_metadata`); `verification/kernel/6-erasure.md` §4.7.
- obligation: (1) a reader's view of page `p` of object `O` is the end of the successor chain from `(O, p)` through the nearest scope of its lineage at each link, and every other page reads `O` as stored; (2) the pass records at most one successor per leaf it reads, and the leaf it records on is the one the reader's view of that page ends at, so each scope's chain stays a path; (3) a leaf is punctured only in the swap that records its successor, and only where no root outside the issuer's subtree reaches its object, so no reader outside the scope loses a page and no reader inside meets a punctured page without a successor; (4) a page patch keeps its page's plaintext length, so every offset into the view is an offset into the object; (5) the metadata a view reads is rebuilt over exactly the patched blocks the view reads, with their digests in its page directory and no column sketches, and the original metadata and derived files are punctured whole where only the subtree reads them; (6) a page the erase reached and the view does not overlay that is punctured with no successor is lost, and the file is refused rather than patched; (7) the raw-original audit covers only objects that no root outside the issuer's subtree reaches, and fails while such an original's patched page, or the metadata or a derived file of such an original whose metadata the issuer's erase replaced, still opens to the subtree; a shared original stays readable to readers outside the erase scope, since siblings and ancestors are separate databases (CONVERGENCE-3 §5.1), and the overlaid-view audit covers shared files for in-scope readers, failing while the subtree's overlaid view of one still reads an erased version; both count an erase slot as no erased version; (8) collection keeps every patch, patch page's successor and rebuilt metadata while the original is reachable, and lets them go with it; (9) `UnitKeyrings::erase` adds a `PageSuccessor` only where the leaf's successors, less that successor, equal its `over`, and otherwise leaves the keyring unchanged and refuses `SuccessorMoved`, and the job's `over` is read fresh after the view and holds no successor scoped to the reader's lineage, so under any interleaving of two passes on one leaf every reader's chain ends at a page built from the page its predecessor link ends at; (10) (a) every `Publish` of a derived file a Multi writer appends went through `FlushWriter::publish_derived` with a `LedgerMark` taken no later than the root its builder read, and `ledger_overtaken` over the whole lineage chain, read after every other await of the publish and immediately before `append_group`, found no newer entry, so no publish overtaken at that final check is appended; (b) an artefact whose mark predates an erase recorded after that check is covered: reads mask it, the writer stamps that mark on every derived file the `Publish` adds (`PublishRecord::planned_under`) and no log record or job reply adds one without it (`check_planned`), and the erase job's footprint and audit include every artefact `masked_under` a mark below the erase, whatever its publish time and its kind: the pass treats a reached derived file whose mark is below the erase as held whatever its file's content reads, patching the file again, dropping it and puncturing it, and the audit fails while a database of the subtree still reads such a file, so an output built before the latest erasure is refused or covered; (11) a metadata patch's `dropped` is the union of the artefact lists of every view of the subtree that reads the patched file's data and metadata keys (`EraseSwap::carried`), every one of them with an object is punctured in the same swap unless outside reaches it, `follow` removes exactly the dropped artefacts at each link, and `replaced_by` returns, over the metadata successor tree read fresh, the metadata and dropped objects of each link condemned by the issuer, so the objects the audit requires closed are those its patches punctured and no artefact published after a patch leaves a reader's view; (12) a pass that exhausts its `MOVED_REBUILDS` rebuilds on `successor-moved` raises `PassContended` exactly where a fresh keeper witness's upper bound is within `DEADLINE_MARGIN` of the erase's `erase_by`, or no witness can judge it, and still fails; (13) a pass that fails with any other code but `rtdb.multi/erasure-incident` raises `PassFailedNearDeadline` for each erase it still owes exactly where that erase's `erase_by` is within `DEADLINE_MARGIN` by the same judgement, raises nothing for an erase it completed or for a failure that carries an incident, and returns the error unchanged.
- maps-to: `allium/rtdb-multi.allium` `EraseCoversTheIssuerAndItsDescendants`; `dev/doc/db.allium` erased-page read; `dev/doc/gc.allium` erase punctures and patch reachability; `dev/doc/trie-cat.allium` page patch changes no trie state
- mutation-controls: `overlay` that stops at the first link; `page_successors` that ignores scope order; `erase` that records on `(O, p)` where the view reads `(P, q)`; `add_edit` that lets `Keep` override `Pages`; a `Puncture::Pages` of an object `outside` reaches; `patch_metadata` that keeps the sketches or the original digest; `lost_pages` filtered to unreached pages; `replaced_by` that answers for any issuer; `with_successors` that skips a page patch's own successors; `erase` that ignores `over`, or compares it including the successor being added; `successors_over` that accepts a successor scoped to the reader's lineage; `LineageSuccessors::resolved` reading through the lease; `ledger_overtaken` reading only the publisher's own ledger; a final ledger read moved back before event residency or the unrooted write; an artefact request whose mark is taken after its build; a pass that ignores the planned mark, skipping a clean file carrying an artefact whose mark is below the erase; an audit that ignores the planned mark; `planned_under` that keeps a worker's mark rather than the writer's; `planned_before` that reads a file with no mark as planned after; a `dropped` taken from the patching member's view alone; `follow` that clears every artefact on a metadata successor; `patch_file` recording `dropped` from the unfollowed descriptor; `replaced_by` reading the original's artefacts rather than a patch's `dropped`, or stopping at the first link ; a contended pass that raises `PassContended` clear of the margin, or never raises it; a failed pass that raises `PassFailedNearDeadline` clear of the margin, never raises it, raises it for an erase it completed, raises it beside an `erasure-incident` failure, or changes the error it returns — each must fail.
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
  In the inline custody control replace `crate::seal_evidence::verify` with `crate::protocol::seal_evidence::verify`.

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
- files: `rust/crates/ordered-index/src/maintenance.rs` (`tail_after`, `source_frontier`, `OrderedIndexMaintenance::{refresh_index, advance, rebuild}`, `read_flushed_root`), `rust/crates/ordered-index/src/pack.rs` (`chain`, `PackSpan::decode`, `PackPages::read`); `verification/verus/ordered_replay/area.json`, which still mounts `rust/crates/ordered-index/src/replay_coverage.rs`, whose row-count law no longer gates publication or reads.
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

- Status: written e70a76bbc5.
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

## P28 Drop the retired control record from the stage binding
- status: retired (bx-framing): `rust/crates/format/src/stage_binding.rs`, its only caller `format/src/envelope.rs` and the `acceptance_stage` area are deleted with the XTDB replica envelope (pass B X6-h, TB-47); see "XTDB source and replica framing retired". Earlier: written 718b117a8a
- claimed: codex-rtdb 2026-12-04T16:56:30+01:00
- answered: change the source signature: since 0de29fb8b4 `check_binding`'s `has_control` is always false, so `binds_outcome` and `check_binding` drop it and `envelope.rs` stops passing `false`. The source half is written but not landed: the `acceptance_stage` area mounts the changed lines, so it has to land in one commit with the proof half. That commit re-points two `area.json` controls: `accept_journal_without_matching_outcome` gets find `        if !self.binds_outcome(committed, tx_id, attempt_source) {` and replace `        if !self.binds_outcome(committed, tx_id, attempt_source) && certificate.is_none() {`; `accept_unrelated_attempt` gets find `            && attempt_source == self.source\n            && self.upper > 0` and replace `            && attempt_source >= self.source\n            && self.upper > 0`. It also drops the `false` argument from `laws.rs:25`'s `check_binding` call. The proof half is owed.
- files: `rust/crates/format/src/stage_binding.rs` (`check_binding`'s `has_control` parameter), `verification/verus/acceptance_stage/` (the harness and laws over it), and the caller `rust/crates/format/src/envelope.rs`, which now always passes `false`.
- obligation: with ATTACH and DETACH DATABASE deleted, no chained kernel frame carries the control record (field 4 of `SequencedKernelRecord` is reserved), so `check_binding` binds a frame's outcome without a control arm: remove `has_control` from the function and the proof together, and keep the binding law over the remaining arms.
- maps-to: `dev/doc/db.allium` (the chained kernel record)
- mutation-controls: the area's existing controls; a binding that accepts a frame claiming the retired control record (re-adding `has_control` as `true` at the caller) must fail `a_chained_frame_carrying_the_retired_database_control_record_is_refused`.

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
- files: `rust/crates/log/src/segment_continuity.rs` (`SegmentContinuation::continuation_of`), `rust/crates/types/src/writer_seal.rs` (`VerifiedSeal` and `BatchEnd::reaches`), `rust/crates/adapter-server/src/protocol/fields.rs` (`sealed` and `seal_kind`), and the call sites in `cell/src/{pool_watch,seal_history,lifecycle/quarantine}.rs` and `fold/src/durable_roots/recovery.rs`.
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
- files: `rust/crates/db/src/domain.rs` (`DisposalTombstone`, `forget_left_child`), `rust/crates/erasure/src/passes/collector.rs` (`Collector::dispose`), `rust/crates/erasure/src/passes/collection.rs` (`Disposal`, `disposal`, `Reclamation::{record_disposal, collect_db, collect_disposed, dispose_pass, forget_ended, finish_disposal}`), `rust/crates/db/src/multi/fork.rs` (`Forks::release_forks`), `rust/crates/erasure/src/passes/erasure/plan.rs` (`ErasePlan::unresolved_issuer`); callers for context: `rust/crates/cell/src/lifecycle/create.rs` (`CellLifecycle::unclaimed`), `rust/crates/cell/src/timers.rs` (`Runner::backstop_disposal`, `DueKind::Dispose`).
- obligation: (1) record before tombstone: in every reachable store state, `disposed/<d>` present implies the disposal's `RetirementRecord` at `DISPOSED_AT` was written, so no pass recomputes it after a page it names is deleted; (2) the tombstone goes last: `disposed/<d>` is deleted only when `d`'s lineage manifest and birth record are gone, `d` is not among its parent's children, no registry of its parent pins `d`, and for a founder after `families.destroy(d)` returned; (3) no live reader loses it: every pass that reads `disposed(d)` to decide a deletion (`Reachability::refresh`, `BranchProbes::outgoing`, `ends_its_family`, `sweep_disposed`, `forget_ended`'s parent step, `finish_disposal`, `release_forks`, `outside_reach`) reads it only for a database that is a lineage member or pinned, so it never reads a deleted tombstone as undisposed; (4) a pin is never stranded: a registered pin whose child's tombstone is kept is released by `release_forks` or `finish_disposal`, which then deletes the tombstone, and no pin of a child whose tombstone has gone stays registered; (5) a finished disposal stays finished: for an id with a `LogEnded`, `Disposal::Absent` makes `Collector::dispose` write nothing and `collect_disposed` answer `Gone`, and `collect_db` and `unresolved_issuer` act on nothing, so a stray timer never re-creates a tombstone or retries forever; (6) no id is re-born: a claimed create of an id whose tombstone has gone is refused `PLANNED_ENDED` from its `End` head, which the log never deletes.
- maps-to: `dev/doc/gc.allium` `TombstoneCollection`, `DisposalPass`; `allium/rtdb-multi.allium` `DeregisteredRootsAreGone`, `DeploymentAdministrationIsTheLifecycleApi`.
- mutation-controls: `Collector::dispose` writing the tombstone before `record_disposal` (must fail clause (1) in the model; no unit test can order a crash between them); `forget_ended` deleting the tombstone before `families.destroy` (must fail `the_family_lineage_secret_is_destroyed_with_its_last_member_and_never_created_again` under an injected destroy failure); `forget_left_child` skipping the pin check (must fail `a_disposed_childs_tombstone_stays_while_its_parents_registry_pins_it_and_goes_with_the_pin`); `forget_left_child` skipping the children check (must fail `a_database_reads_as_disposed_once_disposed_while_a_live_fork_child_keeps_it_in_its_lineage` once the parent's own pass runs); `release_forks` not deleting a released child's tombstone (must fail the pinned-child test's last assertions); `disposal` answering `Absent` without listing the root objects (must fail `a_finished_disposal_leaves_no_tombstone_and_a_repeat_writes_none`'s first dispose), or without reading the release marker (must fail `a_released_lost_database_loses_the_files_only_it_reached_and_its_successor_reads_its_birth_cut`; if it stays green, the proof lane adds a released database whose root objects have all gone); `Collector::dispose` treating `Absent` as `Undisposed` (must fail `a_finished_disposal_leaves_no_tombstone_and_a_repeat_writes_none`); `unclaimed` skipping the head and judging a claim by the tombstone alone (must fail `an_admin_create_under_an_id_whose_database_ended_is_gone`) — each must fail.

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

- wave3-epoch: In the P35 serving obligation, replace “and otherwise refuse `Suspended` under a `Suspended` admission, before route reads or writes. Read-only Heads may proceed with that header.” with “refuse `WriterEpochStale` for any other epoch mismatch, and refuse `Suspended` for a matching epoch under a `Suspended` admission. Revalidate each scoped read batch and changes page after taking its snapshot and each head confirmation before answering. Read the suspension register at every scope check. Compare the epoch against the writer seat only while local monotonic elapsed time from send plus the clock-rate drift margin and timer precision is strictly below the quiet window on the same segment, with no observed fence or head movement. Otherwise read Logkeeper’s current head.”
- mutation controls for that replacement: in `rust/crates/store/src/directory/registers/suspension.rs`, replace `writer_epoch != current_epoch || current_epoch == 0` with `current_epoch == 0`; `writer_epoch_mismatch_refuses_reads_retained_reads_range_batches_and_changes` must fail. In `rust/crates/adapter-server/src/adapter.rs`, replace `if delivery.is_some() && let Err(reason) = admitted.bound_scope().await {` with `if let Some(reason) = None::<Reason> {`; `a_read_delayed_past_writer_retirement_returns_gone_without_a_page` must fail.

- status: written 669ebff4e8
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
- files: `rust/crates/directory/src/registers/suspension.rs` (`SuspensionRecord::{admission, suspend_step, resume_step, suspended, verified, non_erase, resuming, resumed}`), `rust/crates/cell/src/lifecycle/wake.rs` (`wake_locked`, `resealing`, `read_rolled_or_warn`), `rust/crates/cell/src/lifecycle/handoff.rs` (`seal_handoff`), `rust/crates/cell/src/lifecycle.rs` (`admission`, `park_settled`, `read_tail`, `read_rolled`, `record_reading`), `rust/crates/cell/src/lifecycle/suspend.rs` (`CellLifecycle::{suspend, resume, require_unsuspended}`), `rust/crates/cell/src/lifecycle/restore.rs` (`restore_as`), `rust/crates/db/src/multi/suspension.rs` (`require_admitted`, `require_scope`, `require_append_admitted`, `drop_limit`, `release_segments`, `read_suspended`, `unread_segment`, `judge_unread_segment`, `erasures_only_between`, `commits`), `rust/crates/db/src/multi/flush.rs` (`drop_covered_segments`), `rust/crates/log/src/segment_log.rs` (`SegmentLog::drop_covered`), `rust/crates/db/src/multi/pipeline.rs` (`WriteView::admit`, `commit_one_reserving`, `commit_group`), `rust/crates/tx/src/log_entry.rs` (`effect_commits_beyond_erasure`, `effects_commit_beyond_erasure`; `Transact::erasure_only` and `ResolvedTransact::writes_beyond_erasure` are deleted, pass E §141), `rust/crates/flight-sql/src/adapter.rs` (`AdapterCall::bound_scope`, `writer_epoch_header`); callers for context: `rust/crates/host/src/agent.rs` (`open_won`), `rust/crates/host/src/lifecycle_api.rs` (`suspend`, `resume`, `read_suspension`).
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
- files: `verification/verus/system_time/proof.rs`, `verification/verus/temporal_admission/proof.rs`, and `verification/rtdb/shells/funded-clock-range.json`.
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

- Decide how schema erasure should handle field names that themselves contain personal data (c7, 2026-12-04).
  P8 can proceed under the page-value ruling.

## Archived format-floor obligation

The pre-admission format-floor task is preserved at [RTDB revision be9205186e5c](https://github.com/bijectionhq/rtdb/blob/be9205186e5cecd4be1fa83f6e38cbfaeb463841/PROOF-TASKS.md#format-floor-source-after-the-index-split).
Per-family schema admission replaced that transition.

## Row visibility source after the index split

- status: moved 4876c9af86
- Row visibility and its winner selection now live in `rust/crates/fold/src/visibility.rs` and `rust/crates/fold/src/visibility/winner.rs`.
- The current metadata package mounts the same Fold sources while its package consolidation is pending.
- The existing verification bindings and their mutation controls follow the new source paths.

## Store resolver source after the index split

- status: moved e2cb1a7df2
- The resolver and its proof-bound helpers now live under `rust/crates/fold/src/store.rs` and `rust/crates/fold/src/store/`.
- The row-effect key lives at `rust/crates/fold/src/store_rows/effect_key.rs`.
- The current Store and metadata packages mount these sources while their package consolidation is pending.
- The existing verification bindings and their mutation controls follow the new source paths.

## Trie inventory source after the index split

- status: moved 5f17f804d0
- The catalog, membership, replayed reset and tiered publication sources now live at their respective paths under `rust/crates/fold/src/`.
- The current trie inventory package mounts these sources while its package consolidation is pending.
- The existing verification bindings and their mutation controls follow the new source paths.

## Catalog publication decisions after the paged catalog split

- status: moved dc272556f3
- The catalog publication decisions now compile in `rtdb-fold` from `rust/crates/fold-core/src/publish_step.rs`.
- The paged catalog calls the Fold decision functions through `rtdb_fold_core::publish_step`.
- The existing verification bindings and their mutation controls follow the new source paths.

## Captured snapshot source after the index split

- status: moved 84192b8e22
- Snapshot composition now lives at `rust/crates/fold/src/snapshot.rs`.
- The current snapshot package mounts that source while its package consolidation is pending.
- The existing verification bindings and their mutation controls follow the new source paths.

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

## Temporal proof source bindings

The active temporal proof inputs `basis_step.rs`, `ceiling_step.rs`, `event_step.rs`, `order_step.rs` and `repr/steps.rs` live in `rust/crates/fold-core/src/temporal/`.
The `temporal` and `temporal_admission` Verus areas name those files.
The earlier move is preserved at [RTDB revision 036559588a](https://github.com/bijectionhq/rtdb/blob/036559588a/PROOF-TASKS.md#rebind-the-temporal-proof-sources-under-fold).

## Query partition scan source correspondence
- status: owed after the physical partition scan move.
- In `verification/verus/temporal_admission/proof.rs`, find `    include_str!("../../../rust/crates/query/src/scan.rs"),` and replace it with these two lines.
  ```rust
      include_str!("../../../rust/crates/query/src/scan.rs"),
      include_str!("../../../rust/crates/query-scan/src/partition.rs"),
  ```
- The executor retains capture and extension routing, while the partition module now calls the same temporal fold.

## S6 Store reader leases

- Status is owed after the reader lease cutover.
- In `verification/rtdb/RTDB/Core/FoldMetaDispatch.lean`, delete `  | retainStoreHold | releaseStoreHold | expireStoreHolds` and `  | .retainStoreHold | .releaseStoreHold | .expireStoreHolds => .one .store`.
- In `verification/rtdb/RTDB/Core/FoldMetaLaws.lean`, move the block from `structure StoreHold where` up to `theorem scoped_hold_expires_at_its_bound` into a reader-lease law outside the fold, replacing `StoreHold` with `ReaderLease`, dropping the `watch : Bool` field, and replacing `hold.watch || decide (lo < hold.expires)` with `decide (lo < hold.expires)`.
  Rename the expiry theorem to `reader_lease_expiry_keeps_only_live_leases` and replace `(hold.watch = true ∨ lo < hold.expires)` with `lo < hold.expires`.
  Delete `  storeHolds : List StoreHold := []` and ` next.own.storeHolds = state.own.storeHolds ∧` from the state and restore theorem, then remove one `rfl` from that theorem's conjunction proof.
- In `rust/crates/writer/src/multi/store_hold/admission.rs` and `verification/verus/retained_store_delivery/proof.rs`, replace the delivery predicate's `ordered` parameter and references with `cutoff_live`.
  The call now obtains that predicate from `turn.deadline.is_live()` and obtains registration from `reader_leases.contains(&turn.lease)`.
- Prove recovery grace from `expires <= admission.lower + MAX_LEASE_MICROS`, the predecessor's prefix confirmation after its admission sample, and the successor's `grace_until = takeover.upper + MAX_LEASE_MICROS`.
  The aggregate in the newest root bounds leases present at publication, and that root's history floor bounds leases admitted after it.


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
- obligation: In the ReverseBirth binding, replace the traversal in `Reachability::reader` and `ErasePlan::outside_reach` with `reclaim::collection::reach` and `BranchWalk::follow`.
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

- status: written; see the sub-statuses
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
- files: `rust/crates/fold-persisted/src/pages/pages/tables.rs` (`TableTries::image_complete`, now `frontier`), `rust/crates/fold-core/src/install.rs` (`image_complete`), `rust/crates/fold-persisted/src/catalog/publish.rs` (`RootPublish { frontier: Version, through: Lsn }`), callers `rust/crates/writer/src/multi/flush.rs` (`park_as`, `publish_catalog`), `verification/rtdb/RTDB/Repr/Flush.lean` (`imageComplete`).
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
- files: `rust/crates/fold-core/src/ready.rs` (`readiness`, spec `expected_readiness`), `verification/verus/fold/projections.rs`, `verification/rtdb/link/areas/fold/Equivalences.lean`.
- obligation: `cut` is a reader's version and `head` is the log head, a log position (engine audit A49). Restate the spec with `head` replaced by the head's frontier, `stream.version(head)`, so `Regressed`, `Fresh` and `Replaying` compare versions only. The function has no production caller yet: whoever wires it passes `stream.version(head)`. Prove that with `d = 0` the existing statement is the instance.
- maps-to: SHARD-v1 §4 and §11 F1 (engine audit A49).
- mutation-controls: an aligned map with `d > 0` and `cut = version(head)` (must be `Fresh` when linearizable); pass the raw `head` under `d > 0`, which must give `Regressed` and so fail.

## SHARD-v1 F1: `may_acknowledge` names one coordinate

- status: written cdec057960, 83187ceb2c
- files: `rust/crates/fold-core/src/ack.rs` (`may_acknowledge`), `verification/verus/fold/laws.rs`, `verification/rtdb/link/areas/fold/Equivalences.lean`.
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
- files: `rust/crates/tx/src/transact.rs` (`ANCHOR_CANONICAL`, `split_anchor`, `canonical_request`, `decode_canonical_request`, `ResolvedTransact::anchor`), `rust/crates/tx/src/transact/db_writer.rs` (`ReceiptRow::{id, from_cells, append}`, `Reads::receipt_at`), `rust/crates/tx/src/transact/receipts.rs` (`StoredReceipt::{of, row}`), `rust/crates/fold-core/src/temporal/time_map.rs` (`anchored_receipt_id`, `receipt_anchor`), `rust/crates/fold-persisted/src/persisted/read_set.rs` (`ReadKey::Receipt`), and the `ordered_effect_composition` Lean binding.
- obligation: the iid a decision reads a request's receipt under (`ReadKey::Receipt` at the request's anchor) is the iid staging writes its row under (`ReceiptRow::append` at the anchor `from_cells` recovers from `_id`), for every anchor; a record's anchor is recovered from its canonical request alone, so replay keys the row as the leader did; at `Home` both reduce to today's `receipt_id` and `TableIids::of`, and a home request's canonical bytes are unchanged.
- maps-to: SHARD-v1 §11 F8.
- mutation-controls: key an anchored row at its home iid, recover the anchor from the stored body instead of `_id`, or drop the anchor prefix from the canonical bytes the digest covers.
- note (RT-A): the `ordered_effect_composition` Lean binding was deleted with the ordered-Store engine; the obligation is proved in `RTDB.Writer.AnchoredReceipts` and bound in `shells/anchored-receipts.json`. The home payload never begins with `ANCHOR_CANONICAL` because its first byte is the bincode varint length tag of `key`, never `0xff`; this is bound in the shell, not proved over bincode.
- finding (RT-A): `receipt_anchor` reads `Home` whenever the `_id` equals the home id, so recovery assumes `place ‖ receipt_id[..12] ≠ receipt_id` (stated as `Separated`, a SHA-256 premise of probability about 2^-96). If it failed, staging would key the row at the home iid while the decision reads at the placed one.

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
- files: `rust/crates/fold-persisted/src/pages/publish.rs` (`TableCat::readmit`, `Life::{admitted_in, revocation_admitted_in}`, `decide_files`, `decide_derived`), `rust/crates/fold-persisted/src/pages/pages.rs` (`BoundedCatalog::readmit`), `rust/crates/fold-core/src/publish_step.rs` (`erase_witness_covers_input`, `covers_cut`, `revocation_taints_input`), `verification/verus/fold/laws.rs`.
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

## An adapter anchor never reaches a canonical request

- status: retired (coordinator ruling 2026-12-07)
- files: `rust/crates/tx/src/transact.rs` (`Transact::{adapter_anchored, canonical_request}`), `rust/crates/tx/src/adapter.rs` (`fingerprint`), `rust/crates/tx/src/adapter_request.rs` (`Submit::anchor`), and the `mixed_journal_roundtrip` Lean driver that mounts `canonical_request`.
- obligation: `Submit::anchor` is skipped by the positional encoding, so a canonical request that held an anchored adapter operation would drop it; `canonical_request` therefore refuses any request with an anchored adapter operation (`rtdb.place/anchor-unsupported`), and for a request without one it is byte-for-byte today's. The submit fingerprint of an unanchored submission is `SHA-256("rtdb.adapter.v1/submit\0" ‖ encode(submit))`, today's; an anchored one is taken under the distinct domain `rtdb.adapter.v1/anchored-submit\0` over `(group, locality)` first, so no anchored fingerprint equals an unanchored one or one of another anchor.
- maps-to: SHARD-v1 §11 F8 (proto fields approved by Bijection on 2026-12-06).
- mutation-controls: drop the `adapter_anchored` refusal from `canonical_request` (an anchored adapter request must then encode as its unanchored twin); hash an anchored submission under the unanchored domain; or fold the anchor into the unanchored fingerprint when absent.

- ruling: retired. Covered by 017ce9d628 (anchored-receipts binds canonical_request's ANCHOR_CANONICAL ‖ place ‖ encoding); the old Transact::adapter_anchored path is gone.
## SHARD-v1 V9: stage-1 epoch fencing at home's append

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written c8236ceb40 (path re-pointed in b021ebeb00; obligation (c) superseded by the V1 task, proved there)
- files: `rust/crates/shard/src/multi/home.rs` (`Home::current`, `Home::admit_batch`, `Home::append_group`, `Home::fence`, `ShardPort::grant` for `Home`), `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::transact_batch`, `ShardWriter::fenced`), `rust/crates/fold-persisted/src/history/shard_placement.rs` (`ShardPlacement::place`, `epoch`), and the TLA+ module `rtdb/verification/future/ShardedOrder.tla`.
- obligation: (a) home appends a frame only if its `(shard, epoch)` is the placement map's current one (home's own: the writer epoch) and its home epoch is home's, and every refusal is the definite `rtdb.shard/stale` that appended nothing of the batch; (b) once the unilateral `Place{places -> (shard, epoch + 1)}` of `Home::fence` commits, no frame and no grant of epoch `epoch` is accepted again, so every unwritten version of the old epoch is a hole that needs no record (V5 completeness then holds through the fence's version); (c) home appends frames in version order, so a frame at or below a version home's log holds is refused stale, every stream's versions increase through the log (V1), and every frame's `version - lsn` stays at or above the stream offset (the F2 header's unsigned offset); (d) a shard writer whose catch-up shows its epoch fenced fails its batch for good, and one that is only behind re-admits it; (e) at N = 1 the runtime is not built: no grant, frame or `Place` passes through it.
- maps-to: SHARD-v1 V1, V5, V9, §3 step 5 and §9 (a shard writer dies, stage 1).
- mutation-controls: accept a frame whose epoch is below the placement map's (an old writer's version must then appear after the fence); append a group unsorted (a lower version lands at a higher Lsn, and the offset underflows); skip the high-water check (a passed version lands below another stream's later one); let a fenced writer re-admit (it must then loop on stale or write under the old epoch).

## SHARD-v1 V6: the global-record gate holds for shards other than home and never for home

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 939f6eb614
- files: `rust/crates/writer/src/multi/sequencer.rs` (`GlobalGate::{Owner, Shard}`, `GlobalGate::ceiling`, `Sequencer::grant_to`), `rust/crates/shard/src/multi/home.rs` (`Home::begin_global`, `PendingGlobal::{commit, drop}`, `HomeState::armed`, `ShardPort::grant` for `Home`, `Home::append_group`, `Home::release`), `rust/crates/shard/src/owner/writer.rs` (`may_gate`, `ShardWriter::apply_global`, `ShardWriter::decide_granted`), `rust/crates/tx/src/log_entry.rs` (`gates_shard_grants`).
- obligation: (a) while any home version that holds, or may hold, a global record of the visible class (`gates_shard_grants`) is uncommitted and unreleased, no grant to a shard other than home takes a version above it; (b) a grant to home never waits on one (home speculates past its own global records); (c) every committed global record of the visible class is shipped with the next grant to every shard whose `globals_through` is below it, and the shard applies it before deciding any version above it; (d) a global record is dropped from home's list only once every placed shard has applied it; (e) a home version armed and then left unwritten is released (the gate opens) whether its decision answered, failed or its attempt failed before submission; (f) at N = 1 no grant passes through `Home`, and `Writer::grant` uses `GlobalGate::Owner`, so no grant ever waits.
- maps-to: SHARD-v1 V6, §4 ("Writes never stall on another shard") and §10 ("One participant ⇒ one record").
- mutation-controls: grant to a shard while `armed` is non-empty (a shard must then decide above a definition it never applied); gate home's own grants (home must then deadlock on its own global record); trim a global record before a placed shard that never asked applied it (that shard must then miss a `Place`); drop the release of an armed version on an answered decision (the gate must then never open).

## SHARD-v1 V1 at home's append: arrival order across streams, version order along each

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 2103f70375
- supersedes: obligation (c) and the "append a group unsorted" and "skip the high-water check" mutation controls of "SHARD-v1 V9: stage-1 epoch fencing at home's append", which stated the version-order rule this replaces.
- files: `rust/crates/shard/src/multi/home.rs` (`Home::admit_batch`, `Home::append_group`, `HomeState::{streams, begun, deferred, settle_home, requeue_deferred}`, `Home::release`, `coordinates`), `rust/crates/log/src/frame_header.rs` (`FrameCoordinates::{offset, version, require_aligned}`, `FrameHeader::{encode, decode}`, `signed`), `rust/crates/tx/src/replay.rs` (`StreamIndex`, `StreamIndexes`), and the TLA+ module `rtdb/verification/future/ShardedOrder.tla`.
- obligation: (a) home appends a frame iff its `(shard, epoch)` and home epoch are current under the placement map as the frames before it in the log leave it (V9) and its version is above the last version appended for its own stream; arrival order across streams is free, so no frame is refused for another stream's version and a single-shard transaction never aborts (§3); (b) every stream's versions strictly increase through the log (V1), including home's own stream, whose writer's batch above a begun and unappended global record waits until that record is appended or released; (c) within one group the frames are appended in version order, so a fencing `Place` lands after every frame of the epoch it fences that the group holds, and a frame of the fenced epoch queued after the fence in the same group is refused; (d) the header's offset is `version - lsn` as a signed value: a nonnegative offset encodes exactly as before (N = 1 bytes unchanged), a negative one sets the sign flag over its nonzero magnitude, and every header has one encoding; (e) a `StreamIndex` maps a stream's versions and log positions both ways and refuses a frame not above its stream's last in both coordinates; (f) at N = 1 nothing here runs: the writer uses home coordinates and `require_aligned` refuses a negative offset.
- maps-to: SHARD-v1 V1, V3, V9, §0 (stage 1), §3 ("Aborts: never") and §11 F2.
- mutation-controls: refuse a frame whose version is below another stream's last (a slow shard must then livelock on stale); drop the per-stream check (a stream's regression must then land and replay must refuse it as `rtdb/stream-regressed`); append home's writer batch past a begun global record (home's stream must then regress when the record commits); encode a nonnegative offset with the sign flag or zigzag (an aligned header's bytes must then change); accept a sign flag with no offset (two encodings of offset 0).

## SHARD-v1 V8: a split's handoff gives the receiver the giver's state for the moved places

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 992a2e84e4
- files: `rust/crates/shard/src/multi/topology.rs` (`split`, `adopt`, `give_back`, `take_back`, `retire`, `merge_into_home`, `global_records`, `reference`, `owns`), `rust/crates/shard/src/multi/topology/park.rs` (`merge_for_park`), `rust/crates/log/src/frame_header.rs` (`FrameCoordinates::require_aligned`), `rust/crates/fold-persisted/src/head.rs` (`HeadState::readmitted`), `rust/crates/shard/src/multi/writer/adoption.rs` (`ShardWriter::{apply_tail, append_adopted, adopted}`), `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::{catch_up, route, apply_global}`), `rust/crates/shard/src/multi/home.rs` (`Home::{place, complete_through, fence}`), `rust/crates/tx/src/log_entry.rs` (`masking`, `commits_beyond_erasure`, `gates_shard_grants` for `Adopted`), `rust/crates/tx/src/replay.rs` (`Committed::apply`, the `Adopted` arm), and the TLA+ module `rtdb/verification/future/ShardedOrder.tla`.
- obligation: for a `Place{R -> (B, epoch)}` at version `v` that moves places `R` from giver `H` to receiver `B`: (a) `H` decides no transaction anchored in `R` at a version above `v` (it applies the `Place` before deciding above `v`, V6, and answers `rtdb.shard/moved`), so every such version is a hole; (b) `B` appends `Adopted{place = v}` only once `H` is complete through `v` (V5: no version at or below `v` granted to `H` is unwritten and unreleased; a fence's `Place` voids the old epoch's); (c) `B`'s state after `adopt` equals `H`'s state at its root plus `H`'s frames in `(frontier, v]` and home's global records in the same range, applied in version order, so restricted to `R` it equals `H`'s state at `v` (V8); (d) `Adopted` is idempotent: a second `adopt` for the same `v` appends nothing; (e) the `Adopted` reference `[first, last]` contains the `Place` and every frame of `H` with version in `(frontier, v]`, which home's arrival-order log may hold after the `Place`; (f) `Adopted` is unmasking, commits beyond an erasure and gates no grant; (g) at N = 1 no `Place` or `Adopted` is written, and every other reserved kind stays refused; (h) a merge `Place{R_B -> H}` at `v` hands over the same way: `H` adopts `B`'s tail only if every tail transaction lies above `H`'s head (otherwise nothing is applied and `B` flushes first), re-admits `B`'s live files at the `Adopted`'s version, and `B` ends owning no place and leaves the root of roots, so after a park the placement map owns no range outside home and home's last frame has a nonnegative offset `d` that the wake reads.
- maps-to: SHARD-v1 V5, V6, V8, §8 (merging B into H, park, wake), §9 (split, steps 2-5) and CONVERGENCE R2.1 ("Split under crashes").
- mutation-controls: let `H` keep deciding `R` work after the `Place` (a version above `v` in `R` must then be lost to `B`); adopt while `H` holds an unwritten grant below `v` (its later frame must then be missing from `B`); drop the global records from a non-home giver's tail (`B` must then miss a definition or the `Place` itself); append `Adopted` on every call (two `Adopted` frames for one `v`).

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

## SHARD-v1 §8: the stage-1 trim keeps every shard's replay and bounds home's log above it by 2U

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written ab089de9d6 (proved in `RTDB.Multi.StageOneTrim`, bound in `shells/stage-one-trim.json`; (d) is proved for a ledger trimmed after its flush round, see the question)
- question: nothing calls `TrimGate::trim` (or trims home's shared log below `trim_point`) on home's stage-1 gate; only the stage-2 own-log gates are trimmed (`Sharded::trim_own`). Untrimmed, (d) fails at the instant an idle shard with an old root appends: its replay start, and so the trim point, drops to that root, and the ledger (and the log) above it then holds every frame since, until the laggard's flush. Proved under the premise that the log is trimmed below the trim point after each flush round, as `the_log_above_the_trim_point_stays_within_two_u_and_one_frame` does. Should the runtime trim home's log (and the ledger) after `enforce_trim`?
- ruling (coordinator 2026-12-08): defect. The runtime must trim home's shared log below `trim_point` after each flush round; routed to SHARD. The proof of (d) under the "trimmed each round" premise stands.
- sub-status: `stage1-trim-runtime: written b5cb0ef623` (source c9fb64f44a, with d0b79387e0 and 6d8fe3b63b: `Sharded::trim_home_log` trims home's shared log below the trim point after each flush round and commits the ledger's trim point only after the drop; `RTDB.Multi.TrimBound`'s second part takes the trim as that begin/commit, and the premise of (d) above, "trimmed after each flush round", is the `shells/home-trim.json` rule `home's shared log is trimmed below the stage-1 trim point after each flush round`).
- finding: `TrimLedger::appended` gives a shard with no root `lsn - 1`, the position before the batch's LAST frame, so a first multi-frame batch of an unrooted shard has its earlier frames treated as covered. Splits root the receiver before it writes (`Sharded::split` flushes it), so only a shard opened from stream heads with no listed root reaches this.
- ruling (coordinator 2026-12-08): defect. `TrimLedger::appended` must root an unrooted shard at the batch's first frame − 1; routed to SHARD.
- files: `rust/crates/shard/src/owner/flush.rs` (`TrimLedger::{rooted, appended, own_bytes, replay_start, trim_point, above, laggard, must_flush, admit, trim}`, `TrimGate::{submit, enforce}`), `rust/crates/shard/src/multi/home.rs` (`Home::submit`, the release of a batch's versions), and the TLA+ module `rtdb/verification/future/ShardedOrder.tla`.
- obligation: with `replay_start(s)` the log position after shard `s`'s root `through` while `s` has a frame above it and the log tail otherwise, and `trim_point = min_s replay_start(s)`: (a) trimming below `trim_point` removes no frame any shard's replay from its root reads; a shard's replay start falls below an earlier trim point only over positions that hold none of its frames; (b) `must_flush` names every shard whose own frames above its root exceed `U`, and the laggard (lowest replay start among non-idle shards) whenever the log at and above `trim_point` holds at least `2U`; (c) `admit` refuses a frame of a shard other than home and the laggard exactly while the log above `trim_point` holds at least `2U`, and a refused batch's versions are released at home before the refusal, so they are holes (V5) and no gate waits on them; (d) if every shard `must_flush` names is flushed before its next frame lands, the log above `trim_point` never exceeds `2U` plus one frame; with flushes that take `k` admitted frames to land it never exceeds `2U` plus those `k` frames; (e) at N = 1 the ledger is not built and the log is trimmed below its one root as today.
- maps-to: SHARD-v1 §8 ("Trim, stage 1"), V5 and CONVERGENCE R2.1 ("Stage-1 trim and forced flush").
- mutation-controls: count an idle shard's replay start as its root instead of the tail (one idle shard must then pin trim for ever); drop the laggard from `must_flush` past `2U` (a laggard under `U` must then deadlock every other shard); refuse the laggard too (its flush can then never land); refuse without releasing the batch's versions (completeness must then stall on them).

## SHARD-v1 §5: the Store append and the closure scan take their grant's time

- status: retired (coordinator ruling 2026-12-08, RT-C): Store-v1 timed appends deleted in c0402e70a5 (`Command::{ScanStoreClosure, TimedStore}`, `writer/src/multi/timed_store.rs`, `cell/src/database_handle/timed_store/**`, `MaintenanceWriter::scan_store_closure`), and no live code path matches the obligation: `resolve_store`, `PreparedScan`, `decide_closure_scan` and `scan_store_closure` have no definition left in `rust/crates`, and `automatic_time` is called only by `system_time::assign`. Earlier note: retired with cfe4648e61 (RT-A): the ordered-Store engine is deleted (`transact/store_resolve.rs`, `transact/address_close/**` including `scan.rs`, the Store grants and routes, `decide_closure_scan`, `scan_store_closure`), and `verification/lean/ordinary_stamped_effect_composition.py` is retired with it (`verification/rtdb/inventory.tsv`); no Store append or closure scan takes a grant's time, so nothing remains to prove or bind. `automatic_time` survives only inside `system_time::assign`, which "SHARD-v1 §5: an adapter grant is the adapter's time rule" covers.
- files: `rust/crates/tx/src/transact/store_resolve.rs` (`resolve_store`: `StoreResolve::time`, the `match time` after the `automatic_time` line), `rust/crates/tx/src/transact/address_close/scan.rs` (`PreparedScan::stage`), `rust/crates/tx/src/transact/pipeline.rs` (`TransactPipeline::decide_closure_scan` takes a `Frame`), `rust/crates/writer/src/multi/writer.rs` (`scan_store_closure` passes `grant.frame()`). The Lean binding `verification/lean/ordinary_stamped_effect_composition.py` still matches its quoted lines; the cut's `system_time` is now the grant's where a grant assigned one.
- obligation: (a) at N = 1 the grant's time, `assign(None, predecessor, Observed(now))` over the writer's `pipeline.predecessor()`, equals `automatic_time(last_sql_time, sample)` of `resolve_store` (a Store pair decides with nothing in flight, and an untimed Store append's view head is that predecessor) and equals the closure scan's `now.max(predecessor.system_time.next())` (it decides with nothing in flight), except that a time of `i64::MAX`, which `assign` refuses `Exhausted`, the scan stamped before; (b) the model's `candidate.systemTime` is the granted time where a frame carries one; (c) the reading-order check and `timed_store_may_publish` still judge the unmodified sample.
- maps-to: SHARD-v1 §5 and §3 step 5.
- mutation-controls: keep the store's own `automatic_time` when a grant is present (a shard's Store append then stamps below the database-wide predecessor); stamp the scan at `now` alone (a scan then ties its predecessor's time).

## SHARD-v1 V5: completeness of a shard through a version

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written a4d2f2a43c (proved in `RTDB.Multi.Completeness`, bound in `shells/shard-completeness.json`; the slot and stage-2 lost-append conjuncts only make completeness answer false more often and are not modelled; the model takes the sequencer's `last` as never moving back at home, which holds since home's `Sequencer` is only advanced by `took`)
- files: `rust/crates/shard/src/multi/home.rs` (`Home::completeness`, `Home::complete_through`, `Home::fence`, the `outstanding` and `streams` maps in `take`, `release` and `append_group`), `rust/crates/writer/src/multi/sequencer.rs` (`Sequencer::{last, took}`), `rust/crates/shard/src/owner/reads/fresh.rs` (`ShardReader::{complete, await_complete}`), and the TLA+ module `rtdb/verification/future/ShardedOrder.tla`.
- obligation: if `completeness(s, v)` answers true at some instant, then no frame of shard `s` with version at or below `v` is appended to home's log after that instant: either (a) `s`'s stream already holds a frame at or above `v`, and home appends a stream's frame only above its last (V1), or (b) `v` is at or below the sequencer's highest taken version, so every later grant lies above `v`, and every version at or below `v` granted to `s` is appended, released, or older than an epoch fence of `s` (V9), which home refuses from then on. `ShardReader::complete` answering true from the writer's own head (`applied >= v`) implies (a). At N = 1 nothing calls it.
- maps-to: SHARD-v1 V5, V9, §4, CONVERGENCE R2.2 O-B1.
- mutation-controls: drop the `through <= sequencer.last()` conjunct (a basis above every grant then reads as complete and a later grant lands below it); answer from `outstanding` without the fence's retain (a dead shard then blocks completeness for ever); answer the grant case from the stream head only (an idle shard then never completes).

## SHARD-v1 §4: the fresh-read rule on one shard and across shards

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written a69142cf52 (proved in `RTDB.Multi.FreshRead` over request/grant/settle/acknowledge instants, bound in `shells/fresh-read.json`; (c)'s "R equals the serial fold through `v_r` restricted to the touched places" is proved as its V5 half, every touched shard complete through `v_r` and no frame at or below it landing later, with the fold equality resting on each writer applying its stream in version order; the "count the requests before the round" control is a shell mutant only: the read also waits for the writer's head through the round's, so in the model that mutant breaks no stated obligation)
- accepted (coordinator ruling 2026-12-08): (c)'s serial-fold equality is out of scope; the V5 half proved suffices.
- files: `rust/crates/shard/src/owner/reads/fresh.rs` (`ShardProgress::{request, settled, applied_through}`, `GrantRequested`, `ShardReader::fresh`, `fresh_across`), `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::{attempt, settle_live, reader}`: the request guard is taken before `port.grant` and dropped after `acknowledge`), `rust/crates/shard/src/multi/writer/adoption.rs` (`append_adopted`), `rust/crates/shard/src/multi/home.rs` (`Home::stream_round`).
- obligation: strict serializability of fresh reads at N > 1. (a) If a transaction T was acknowledged at version `w` before a fresh read R on shard `s` began, R's answer includes every frame of `s` with version below `w`: each was granted before T's grant (versions are taken in order), so its grant request was issued before R began (V2), and R waits for every request issued before its round to settle, after which the writer's head covers each committed frame (O-M1). (b) A grant on the wire when R begins (requested, granted at home, not yet seen by the shard) is waited for (O-B1). (c) Across shards, `v_r` is the maximum of the touched shards' heads after (a); R reads each shard at `v_r` only once it is complete through `v_r` (V5), and every frame at or below `v_r` is then applied by its writer, so R equals the serial fold of the history through `v_r` restricted to the touched places (E-FD1). (d) Only a writer whose `(shard, epoch)` and home epoch are current at the round answers (V9). (e) At N = 1 a read touches one shard, `fresh_across` is `fresh`, and with no request in flight nothing waits.
- maps-to: SHARD-v1 §4, V2, V3, V5, V9, CONVERGENCE R2.2 O-M1, E-FD1, O-B1.
- mutation-controls: count the read's requests before the round instead of after (a frame the round saw is then missing from the head); settle the guard before `acknowledge` (the M1 test then sees B's head below its pending version); skip `await_complete` in `fresh_across` (the B1 test then answers before B's grant commits); skip the epoch check in `stream_round` (a fenced writer then answers).

### Audit-4 B4: a pool watch persists the issuing owner and its stream
status: folded into Pass C5, written 5ecd97d8d4 (source eaaf0cfb00; aa14ee7eba deleted the owner-page code this item names). A poll addresses only the ranges of the lookup that intersect its interval (`the_initial_position_covers_every_range_in_the_interval`); a range's cursor is replaced only by its own `More` page or dropped by its own terminal page once consumed (`a_more_page_moves_only_its_own_range`, `a_range_leaves_the_position_only_through_its_own_terminal_page`); a child starts at the exact start cursor its parent's terminal page carries (`every_successor_in_the_interval_is_live_or_pending`), never at the parent's position. The duplicate-seal clause is `seal_step`'s, bound in `shells/seal-evidence.json` (`the keeper path accepts only links and genuine reseals`); the retired per-keeper cursor shape was removed in 6dac070ae6 and `FeedPosition::decode` refuses any position without its tag; neither is modelled here.
ruling: (coordinator 2026-12-07) folded into Pass C5 (blocked on source).
Obligation: Poll and position sampling address only owners of the intersecting head-feed leaves.
A continuation keeps its issuing stream, owner, generation and exclusive sequence until an owner page is consumed.
A parent cursor can address a child without interpreting the parent's numeric position in the child stream.
Duplicate seal advances for the same segment, end and commit leave the database cut unchanged.
The adapter rejects the retired per-keeper cursor shape.
Code: `rust/crates/{adapter-server/src/cell/heads/route/pool_watch.rs,cell/src/pool_watch/page.rs,multi/src/logkeeper_logs/watch.rs}`.
Mutation controls: Broadcast to live keepers, drop the issuing owner during failover, persist the next owner cursor before consuming an entry, duplicate a consumed seal, or accept retired cursor fields.

## SHARD-v1 §9 step 2, V8: a replay follows an `Adopted` reference, restricted to the moved places

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 2640d89026 (proved in `RTDB.Multi.AdoptedReplay`, bound in `shells/adopted-replay.json`; the replay-equals-writer law takes the replay opened from the root the writer adopted over (`shard_root_head` puts the cut at that frontier); home's global records, `CensusIndex`'s per-row filter and cross-shard shares at their slot's version are shell-bound, not modelled)
- files: `rust/crates/tx/src/replay.rs` (`Committed::{open, open_shard, make_resident, fold_adopted, read_stream, rooted_through}`, the `Adopted` arm of `Committed::apply`), `rust/crates/tx/src/transact.rs` (`ResolvedTransact::retaining_places`, `row_place`), `rust/crates/shard/src/multi/writer/adoption.rs` (`ShardWriter::apply_tail`), `rust/crates/fold-persisted/src/head.rs` (`HeadState::shard_root_head`), and the TLA+ module `rtdb/verification/future/ShardedOrder.tla`.
- obligation: (a) for an `Adopted{place = v, from = g, tail = Reference{first, last}}` of the scope's own stream at version `a > v`, the replay applies exactly g's `Tx` frames at log positions in `[first, last]` whose versions lie in `(max(frontier, applied), v]`, in version order, each restricted by `retaining_places` to the places the scope owns once the `Place` at `v` folded; the writer's `apply_tail` applies the same frames with the same restriction (moved places and those the receiver already owned), so replay and writer states are equal (V8); (b) `retaining_places` keeps a row effect iff its row's place (iid prefix for a placed table, `Home` otherwise, the class from the head or the transaction's own `Place` effect) is owned, keeps definitions and placement classes, and keeps Store and erase-scope effects iff `Home` is owned; with every place owned it is the identity; (c) a merge's `Adopted` naming the giver's root re-admits exactly the giver's live files of the root the root of roots lists under that digest, at `a`, and drops the giver's entry; (d) a `FoldScope::Shard` replay opened from a shard root folds no frame at or below the root's frontier, and the epoch check skips only frames the opened root covers; (e) at N = 1 no frame is a shard frame and no root lists shards, so `open` does not read multiplexed and every path above is unreachable.
- maps-to: SHARD-v1 V8, §8 (merge steps 2 and 3, root of roots), §9 step 2 and 5.
- mutation-controls: apply the tail whole (the receiver then holds rows of the giver's kept places); restrict by the placement before the `Place` (the receiver then holds none of the moved rows); skip the `rooted` test in `fold_adopted` (a shard opened from a root past the `Adopted` then applies its tail twice, which `TransactState::apply` refuses); check epochs of rooted frames (a shard root's newer placement map then refuses an older epoch's frame below the root).

## SHARD-v1 §8: a Restored takes every shard's global replica back to the cap

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 4f668fa6e6 (proved in `RTDB.Multi.ReplicaRestore`, bound in `shells/replica-restore.json`; histories taken below their limit, so neither eviction is modelled)
- retired: the custody clauses of (b) and the control "restore custody by the shard's head", retired with f2baec448d (X13 custody exit), which removed custody groups from fold metadata; only definitions and the lineage's restore mark (`RTDB.Multi.ShardRestore`) make up the replica.
- premise: definition histories are taken below their limit, so a full history's eviction (home evicts above its image's floor, a shard at `MIN`) is not modelled.
- files: `rust/crates/fold-persisted/src/meta/fold_meta.rs` (`FoldMeta::{apply_global, apply_effect}`), `rust/crates/fold-persisted/src/history/restore.rs` (`FoldMeta::{restored, restored_global_replica}`, `definitions_set_by`, `custody_restored_at`), `rust/crates/fold-persisted/src/head.rs` (`HeadState::restored_shard`), `rust/crates/tx/src/transact/state.rs` and `rust/crates/writer/src/speculation.rs` (`fold_global`), `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::apply_global`), `rust/crates/shard/src/multi/writer/adoption.rs` (`ShardWriter::apply_restored`), `rust/crates/tx/src/replay.rs` (`Committed::fold_global`).
- obligation: let home's stream carry global records `g_1 < … < g_n` (definitions, custody creations and revocations) at times `t_1 < … < t_n`, and a `Restored{cap, position}` at version `r` above them. For every shard `s` other than home, whatever its own head `(p_s, h_s)`: (a) after applying the global records, each definition or custody group the shard holds from `g_i` carries home's time `t_i`, not the shard's head time, at the shard's own position, so the shard's reads by basis see it from its next version on; (b) after applying `Restored`, the shard's definitions equal home's after its own restore (exactly those set by `cap`) (the custody clauses of (b) are retired with f2baec448d (X13 custody exit)); (c) if `h_s > cap` the shard's rows in `(min(position, p_s), r)` read as never written, as at N = 1; if `h_s <= cap`, or the shard never wrote, its rows, files, cut, lineage and every field outside the replica are unchanged; (d) the live writer (`apply_restored`) and the multiplexed replay of `FoldScope::Shard(s)` (`fold_global`) produce the same fold metadata; (e) at N = 1 neither path runs.
- maps-to: SHARD-v1 V6 (`Restored` and definitions are visible-class global records), §7 (schema and custody are global state), §8 ("Restore to c").
- mutation-controls: stamp a shard's global definition at its own head time (an idle shard's post-cap definition then survives the restore); keep the early return for a shard at or below the cap (same); restore an idle shard's rows (its pre-cap rows are then capped away).

## SHARD-v1 §8: each shard flushes into its own catalog, and home publishes the root of roots on its own stream

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 5863a79379 (proved in `RTDB.Multi.ShardCatalogs`, bound in `shells/shard-catalogs.json`; the catalog-id hash is taken collision-free; (c)'s image equality with a replay's catalog is shell-bound, both folding the `Publish` records at the group's versions, and its chain is `RTDB.Multi.RootChain`'s)
- files: `rust/crates/shard/src/catalog_flush.rs` (`CatalogFlush::{flush_shard, flush_home, publish_roots}`), `rust/crates/shard/src/multi/home.rs` (`Home::append_exclusive`, the `idle` notification in `Home::lead`), `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::{note_frame, last_frame}`), `rust/crates/tx/src/replay.rs` (`Committed::make_resident`, the root-of-roots read for a multiplexed `RootPublish`).
- obligation: (a) a shard root returned for shard `s` names a top page under `shard_catalog_id(database, s)` at `through`, the log position of `s`'s last frame it covers, and records `s`'s places and `frontier`, the newest version `s` applied, so `s`'s replay from it (`open_shard`) folds exactly `s`'s frames above `frontier`; (b) `append_exclusive` appends its `count` records at consecutive log positions with no other stream's frame between them, at fresh versions of home's stream above every version home appended for it, and nothing else appends meanwhile; a failed build appends nothing and releases its versions; (c) home's `RootPublish` names the `Beacon` right before it (`through = lsn − 1`, `frontier` its version), and the image its digest names equals the catalog a replay of home's multiplexed log holds there, with the shard roots read from the published top page: home's writer folds its `Publish` records at the same versions as the replay; (d) the root-of-roots read changes only the catalog's shard-root list, which no record of home's stream folds; (e) at N = 1 nothing here runs.
- maps-to: SHARD-v1 §8 ("Flush", "Root of roots", "Trim, stage 1"), §11 F6 and F7.
- mutation-controls: append home's root in a shared group (another shard's frame then lies between the beacon and the root, and the replay refuses it); name a shard's root under the database id (two shards' pages then collide); take the shard roots from the head instead of the published page (the replay's digest check then refuses every root of roots).

## SHARD-v1 §5: an adapter grant is the adapter's time rule

- status: retired (RT-C, 2026-12-08) with 1c262dfaae: client-assigned adapter times are deleted (`SubmitRequest.requested_micros`, `Validated.requested_micros`), and with them `assign_time`, `AssignedTime`, `granted_time`, `resolve`, `GrantRequest::explicit` and `Grant::fallback`/`ShardGrant::fallback`; an adapter submission's time is now `SubmitJudge`'s witnessed `time::assign`, proved by "Pass A: prove `adapter_submit_judge`" (01b43a436c). No live writer path builds a `TimeReq::Explicit` or a `lead: Some(..)` grant, so nothing of this obligation remains to bind.
- finding (source, not a proof gap): the explicit-time plumbing that survives is unreachable: `GrantRequest::lead` and `Ask::lead` are always `None`, and `observed_at`'s `TimeReq::Explicit` arm in `writer/src/multi/sequencer.rs` has no caller that asks for one. It could be deleted.
- ruling: (coordinator 2026-12-08) deletion routed (the explicit-time plumbing, and `Home::restore_globals`, which has no caller); RT-C's premises stand.
- files: `rust/crates/writer/src/multi/sequencer.rs` (`GrantRequest::{explicit, of}`, `Sequencer::grant_on`, `Grant::fallback`), `rust/crates/shard/src/owner/port.rs` (`Ask::of`, `ShardGrant::fallback`), `rust/crates/shard/src/multi/home.rs` (`Home::take` predecessor), `rust/crates/tx/src/adapter.rs` (`assign_time`, `granted_time`, `resolve_at`, `resolve`), `rust/crates/tx/src/transact/adapter_resolve.rs` (`resolve_adapter`).
- obligation: for every predecessor time `p` (or none), requested time `r`, observed time `o` and lead `l`: `granted_time` of the sequencer's grant `(time, fallback)` for `Explicit{r, o}` with lead `l` after `p` equals `assign_time(l, p, r, o)` (same time, same recorded refusal, same unrecorded refusal); the sequencer's predecessor after the grant is the time the submission takes (the fallback where the explicit time was refused beyond the lead, unchanged where it was refused not after the predecessor); a grant beyond the lead never yields the requested time. At N = 1 the grant's predecessor is the pipeline head's time, the adapter's own `Head::time`, so `resolve_adapter` decides exactly as before.
- maps-to: SHARD-v1 §5 (the grant carries an explicit time within its lead), V1 (per-stream time order holds through grants).
- mutation-controls: grant with lead `None` (a request beyond the lead is then honoured); advance the predecessor by the refused explicit time (a later observed time then exceeds the adapter rule); leave the predecessor at the refused grant (the next grant can then fall below the fallback); fall back on `NotAfterPredecessor` (an unrecorded refusal is then recorded).

## AUDIT4-B4: a busy shard preserves the pool watch position

- status: folded into Pass C5, written 5ecd97d8d4 (source eaaf0cfb00, aa14ee7eba): a Busy (`Unavailable`) answer to a read or to the repair fails the page with a retryable error that carries no position, whatever the earlier iterations of the page advanced or repaired, so the caller's input position stands and no reset is published (`an_unavailable_read_fails_the_page`, `an_unavailable_repair_fails_the_page`; shell rule `an unavailable or malformed keeper answer fails the page`); a `Reset` is only a `Gap` from a refused replay, at the unchanged position.
- ruling: (coordinator 2026-12-07) folded into Pass C5 (blocked on source).
- files: `rust/crates/adapter-server/src/cell/heads/route/pool_watch.rs`, `pool_watch/row_feed.rs`.
- obligation: If any selected keeper shard replies Busy, the selection yields a retryable refusal and publishes no cursor or snapshot reset, even if a sibling's cursor expired. Recovery from a keeper expiry can start only after all selected shards have answered without a retryable refusal.
- maps-to: `collect_owner_pages`, `PoolWatch::sources`, `PoolWatch::poll_row_feed`.
- mutation-controls: return the first expiry before collecting later shard replies, turn Busy into an empty page, or rebaseline the selection on an unavailable shard.

## SHARD-v1 §5: a shard's timed write is decided by home's witness at the append that held its original

- status: retired with 67f2e3c84e and 9d2d9492d5 (RT-A): the two-record timed protocol (framed grant, terminal `Settle`/`Refuse` at `v + 1` decided by the append's witness) is deleted; a timed write is one `Record::Tx` whose deadline is judged at ordering on the grant's time, which "SHARD-v1 §3: every write kind runs on its shard writer at N > 1" (b) states and proves.
- files: `rust/crates/shard/src/owner/home/log.rs` (`HomeAppended`, `SegmentHomeLog::append` over `append_witnessed`, `MemoryHomeLog::witnessed_by`), `rust/crates/shard/src/owner/port.rs` (`Bound::upper`), `rust/crates/shard/src/multi/home.rs` (`Home::append_group`, `Home::append_exclusive`, `settled_effects`), `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::{transact, attempt, terminal, submit_terminal, decide_granted, admit, catch_up}`, `stream_record`), `rust/crates/shard/src/owner/reads/exact.rs` (`fold_exact`), `rust/crates/shard/src/multi/writer/adoption.rs` (`apply_tail`); the rule itself is `rust/crates/tx/src/transact/state.rs` (`PreparedAppend::after_original_ack`) and `pipeline.rs` (`TransactPipeline::terminal`).
- obligation: let a shard `s` decide a timed write with cutoff `b` at a framed grant `(v, v + 1)`, and let home append its original at `v` in a group whose keepers' witness is `[lo, hi]` (`upper = hi`, or `MAX` where nothing witnessed it). Then (a) the terminal `s` appends at `v + 1` is `Settle{v}` iff `hi < b` and the original's time `< b` and the receipt names `v + 1`, else `Refuse{v}` — the N = 1 rule with home's witness for the writer's clock; (b) a replay of home's multiplexed log, which re-checks the witness folded into the headers after `v` against `b`, reaches the same terminal, so the live writer and the replay agree; (c) no other decision of `s` lies between `v` and `v + 1` (a timed write ends its batch) and both versions are written or released, so `s` is complete through `v + 1` (V5) once the terminal lands or the decision appended nothing; (d) the `Settle`'s header masks iff the original's effects mask (`settled_effects`); (e) a shard's catch-up, an exact read and an adoption fold `Settle`/`Refuse` frames of the stream as `TransactState::apply` does at N = 1; (f) at N = 1 nothing here runs.
- maps-to: SHARD-v1 §5 ("the appender's witness decides the terminal"), V1, V5.
- mutation-controls: decide the terminal by the shard's own clock instead of `bound.upper` (a late append then settles); take `upper` from the terminal's own append (the witness then postdates the decision window); keep deciding later requests of the batch after a timed write (a `Refuse` then strands their frames above a dropped speculation); leave a framed grant's terminal version outstanding when the decision appends nothing (completeness then never passes `v + 1`); pass no settled effects for a masking `Settle` (its header then misses the mask).

## SHARD-v1 §3/§8/§9: the stage-1 runtime routes each write to its shard's writer, and splits, merges and parks through roots

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written cc6ad99410 (proved in `RTDB.Multi.ShardRuntime`, bound in `shells/shard-runtime.json`; (b)-(d)'s state equalities compose `RTDB.Multi.{SplitHandoff, AdoptedReplay, ShardCatalogs, ParkHandBack, HomeResume}`; the receiver's base taken before the `Place` is a shell rule, not modelled)
- files: `rust/crates/shard/src/multi/sharded.rs` (`Sharded::{transact, split, merge, merge_for_park, fail_over, flush_all, enforce_trim}`, `ShardedCore::{start_shards, merge_shards_for_park}`), `rust/crates/shard/src/owner/runtime.rs` (`MultiDatabase::shard_runtime`, resuming streams), `rust/crates/writer/src/multi/writer.rs` (`run`, the N > 1 routing).
- obligation: (a) a transaction is applied only by the writer the placement map names for its anchor place at the version it is granted, home's for `HOME` and every home-only operation; a `Moved` answer is retried at most `REROUTES` times and is never applied twice; (b) a split's receiver starts from the giver's root at `frontier`, applies exactly the giver's frames in `(frontier, Place]` restricted to the moved places, and its state for the moved places equals the giver's at the `Place` (V8); the root of roots published after it lists the receiver's root and the giver's root naming only the places it kept; (c) after `start_shards` on a log whose home root lists shard roots, each listed shard's writer state equals the state it had at its last frame before the restart, and home resumes every stream above the last version replay found on it; (d) after `merge_for_park` no shard other than home owns a place or is listed, and today's writer reinstalled over the merged head appends above every version of every stream; (e) at N = 1 `run` takes today's path for every command and `start_shards` is never called.
- maps-to: SHARD-v1 §3 (routing), §8 ("Flush", "Park", "Root of roots"), §9 (split, failover), V8, V9.
- mutation-controls: route by the writer's own placement instead of home's (a write racing a split then lands on the giver after the `Place`); build the receiver from the giver's head after the `Place` (the adopted tail is then empty and the moved places lose the giver's tail); skip the giver's second flush in a split (its listed root then names the moved places); resume home's sequencer from home's stream only (a shard's next frame then reuses a version).

## SHARD-v1 V5: a refused batch's versions are holes at once, and a lost submission's at the shard's next frame

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 623c6c965f (proved in `RTDB.Multi.RefusedHoles` over `RTDB.Multi.Completeness`'s home rather than the `ShardedOrder.tla` extension the task names, since that parked study models no outstanding sets, as for the idle-cover task; bound in `shells/refused-holes.json`; (d)'s "the writer folded a prefix of home's stream, which rises and holds no version 0" is a premise)
- restated (RT-A, 67f2e3c84e and 9d2d9492d5): the mutation control "clear outstanding versions above the appended frame (a timed write's terminal is then refused)" now reads "(the shard's next granted frame is then refused stale)"; the TLA `Refuse` action names a refused batch, not the deleted terminal record. Applied to the task text by RT-B 2026-12-08.
- files: `rust/crates/shard/src/multi/home.rs` (`HomeState::passed`, `Home::append_group` refusal and append paths, `Home::append_exclusive`), `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::{transact_batch, attempt, catch_up, close_holes}`, the `uncertain` flag).
- obligation: (a) a batch home refuses (`Stale`, or `Overloaded` through the trim gate) removes every version it names from the shard's outstanding set in the same step, so completeness through those versions holds once nothing lower is outstanding; (b) when a frame of stream `s` at version `w` is appended, no version `≤ w` of `s` stays outstanding, and every lower version left unwritten is never appended later (V1: a stream's frames land only above its last); (c) a submission whose outcome its shard did not learn keeps its versions outstanding until (b) or a fence, never released by the shard alone; (d) a shard that learned no outcome folds what home appended of its stream before it decides another batch, so its next frame's decision sees the lost batch iff it landed (V3); (e) at N = 1 nothing here runs. Model it in `verification/future/ShardedOrder.tla` as the `Refuse`/`Lose`/`Pass` actions on the outstanding sets.
- maps-to: SHARD-v1 V5, V1, V3, §9 step 4 ("closed by H's next frame").
- mutation-controls: keep a refused batch's versions outstanding (completeness then waits for a fence); release a lost submission's versions at the shard's catch-up (a late arrival then lands below a decision that did not see it); clear outstanding versions above the appended frame (the shard's next granted frame is then refused stale); skip the catch-up before the next batch after an unknown outcome (the next decision then misses a landed batch).

## SHARD-v1 §3/§5: a shard writer settles a terminal whose submission failed, under a fenced epoch

- status: retired with 67f2e3c84e and 9d2d9492d5 (RT-A): no write owes a terminal any more (`Kind::framed` is false, no `Settle`/`Refuse` record exists); a timed write's lost submission is resolved like any other by "SHARD-v1 §3/§5: a shard writer resolves every submission whose outcome it lost".
- files: `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::{terminal, settle_owed, attempt, catch_up}`), `rust/crates/shard/src/multi/home.rs` (`<Home as ShardPort>::reopen`, `Home::fence`), `rust/crates/shard/src/owner/home/log.rs` (`HomeLog::stream_end`), `rust/crates/shard/src/owner/port.rs` (`ShardPort::reopen`, `Reopened`).
- obligation: let a shard `s` under epoch `e` have its timed original acknowledged at `v` with witness `hi`, and its terminal submission at `v + 1` fail with its outcome unknown or its version released. Then (a) home commits a `Place` fencing `(s, e)` before it reads `s`'s stream, so no frame of `e` lands after the read; (b) if a terminal of `s` at `v + 1` is in the log, `s` folds it exactly once and appends none; otherwise home grants `v + 1` to `s` again and `s` appends the terminal decided by the same `hi`, under `e + 1`, so exactly one terminal for `v` lies in `s`'s stream and it equals the one the first submission carried; (c) no later decision of `s` is granted or framed while the terminal is owed; (d) `s`'s stream stays strictly increasing (V1) and `s` is complete through `v + 1` once the terminal lands (V5); (e) at N = 1 nothing here runs.
- maps-to: SHARD-v1 §3 (a single-shard transaction never aborts), §5 (the appender's witness decides the terminal), V1, V5, V9.
- mutation-controls: re-grant `v + 1` without the fence (an old-epoch frame can then land twice); read the stream end before the fence commits; decide the re-submitted terminal by `MAX` or a fresh witness (a settled write then turns refused); fold the landed frames at or below the original again (the pending original is then applied twice); let the next batch decide before the owed terminal settles.

## SHARD-v1 §5/§9: a new or reseated home resumes above the log's maximum (v, t), under a later home epoch, with its global records

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 2d925cde4e (proved in `RTDB.Multi.HomeResume`, bound in `shells/home-resume.json`; (a)'s time clause rests on the premise that home's head time, the lease's and the opened shards' last times cover every frame's time; on the production path (`shard_runtime`) (b) rests on the seat's writer epoch exceeding every earlier seat's, since its resume names home epoch 0, and (d) holds because every opened shard replays home's stream through its head and takes that head as `globals_through`, so `resume.globals` is empty there and `Home::restore_globals` has no caller)
- question: `start_shards` raises home's time only for placed shards that own a range (`ranges_of(shard)` nonempty). A shard merged back into home before the sleep owns none and is skipped, so (a)'s premise needs home's head time to cover that giver's frames' times through the merge's `Adopted` fold. Does the `Adopted` fold raise home's cut time to the adopted frames' times? If not, a resumed home can grant a time at or below the merged shard's last frame.
- ruling: (coordinator 2026-12-08) routed for a check and fix: the `Adopted` fold raises home's cut time to the adopted frames' times.
- sub-status: `home-resume-merged-time: written 751c6adb2d` (source 33fb694bdb: a resumed home grants above a merged shard's last time; `RTDB.Multi.HomeResume`, a copied tail's frames included)
- files: `rust/crates/shard/src/multi/home.rs` (`HomeResume::{after, of_frames}`, `global_records`, `Home::{new, resuming, open, raise_time}`), `rust/crates/shard/src/lib.rs` (`reseat_in_memory_home`), `rust/crates/shard/src/owner/runtime.rs` (`MultiDatabase::shard_runtime`), `rust/crates/shard/src/multi/sharded.rs` (`MultiDatabase::start_shards`, `Sharded::fail_over`).
- obligation: let a log hold frames whose maximum version is `v*` and whose transactions' maximum time is `t*`. A home resumed over it (a) grants no version `≤ v*` and no time `≤ t*` (V1, §5), whatever its shards' clock floors; (b) runs under a home epoch at least every home epoch a frame of the log names, and above it for a home that takes over from another, so every grant and frame of the old home is refused (V9); (c) holds the placement map the log's `Place` records leave in version order; (d) ships every global record of home's stream (the visible class, V6) above a shard's `globals_through`; (e) a seated home's predecessor is raised to every opened shard's last time before any grant. At N = 1 nothing here runs.
- maps-to: SHARD-v1 §5 ("After home failover"), §9 ("Home dies"), V1, V6, V9.
- mutation-controls: resume with no predecessor time (a lagging shard's grant then takes a time below `t*`); resume under the old home epoch (the old home's late grant then appends); fold the `Place` records in log order instead of version order (a multiplexed log then leaves another map); drop the rebuilt global records (a shard reopened below them then never applies a `Place`); give a failed-over shard its applied version as `globals_through` (it then skips global records above its own frames).

## SHARD-v1 §4: a read across shards serves each shard's owned rows once, under every captured erase

- status: written 5a751eb643 (proved in `RTDB.Multi.ShardShares`, bound in `shells/shard-shares.json`; the files moved: `PartitionShare` is `fold-persisted/src/read/partition_share.rs`, the sharded capture `fold-persisted/src/read/capture.rs`, the cap `context.rs` `cap_system_time`, and `with_wire_cut`/`set_reads`/`mask` no longer exist (each partition is its shard's read masked by `read`/`open`); the placement map's disjoint ranges of shards other than home are a premise)
- files: `rust/crates/query/src/context.rs` (`DatabaseSnapshot::{sharded, share, is_shared, narrowed_to, set_reads, mask}`), `rust/crates/query/src/scan/open.rs` (`ScanCursor::open`, the per-partition share), `rust/crates/query-scan/src/route.rs` (`PartitionShare::{of_table, shares_of}`), `rust/crates/query/src/settings.rs` (`QueryContext::with_wire_cut`).
- obligation: let a database snapshot hold one partition per share `PartitionShare::shares_of(s, placement)` for each shard `s` read. Then (a) the shares of every running shard partition the iid space of each placed table (disjoint, covering `[0, 2^128)`) and exactly one partition serves the tables placed at `Home`; (b) a scan of a table yields each row of a partition only where the partition's share serves it, so a row of a place a shard no longer owns (a split receiver's copy of its giver's files, a giver's stale copy of the moved places) is never yielded; (c) the captured erase masks (`mask`) apply to every partition, so the existing captured-erasure shell's obligation holds per share; (d) with every share `Whole` (N = 1) `ScanCursor::open` and `with_wire_cut` behave as before.
- maps-to: SHARD-v1 §4 ("Fresh read, several shards"), §7 (iid prefix = place), V3.
- mutation-controls: give home's placed share the whole prefix space (the moved places' rows are then read twice); serve `Home` tables from every partition; keep index acceleration on a shared database (an index answer then ignores the share); cap a shard's partition at its own head's time rather than the read's (a shard's later batch is then read).

## SHARD-v1 V6: home's own timed write that may write a global record ships at its one `Record::Tx` at `v`, and the gate holds until that frame lands or `v` is released or passed

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written a9590ee4e0 (proved in `RTDB.Multi.TimedGlobal`, bound in `shells/timed-global.json`; an expired write is appended as `Refused(rtdb/window-expired)` with no effects rather than released; (c) is proved for records that ship and for records without a retention effect, see the questions; `Home::restore_globals` has no caller, (d) is `HomeResume::of_frames`)
- question: a lost append of home's group settles its versions (`settle_home([*version])` in `append_group`'s `Err` arm) but never pushes the group's shipping records to `state.globals`. If the frame at `v` did land, the gate opens and every other shard is granted above `v` without receiving the record. Nothing ships it until a resumed home rebuilds `globals` from the log; `recover_lost` reads back only cross-shard endings. Should home read back its own lost frames that may gate (as `recover_lost` does for slots), or keep `v` armed until it learns the outcome?
- ruling: (coordinator 2026-12-08) defect, routed. A possibly-landed gating home global keeps `v` armed until recovery reads back home's own lost frames.
- sub-status: `v6-lost-append: written 5bef752b31` (source 1169e281fd)
- question: a home transaction whose only global effects are retention ones (`SetHistoryWindow`, pins, an unaddressed `ScopedHold`) never ships, because `gates_shard_grants` is false for it. Yet a shard-scope replay folds it (`Folds::Global` → `fold_global_effects` folds every unaddressed `Meta`), so a live shard and its replay disagree on the shard's retention metadata. Either ship such records (without gating) or have the replay skip them. Stale doc: `Committed::fold_global`'s comment still says home's timed transaction folds at its `Settle`, not on a `Refuse`.
- ruling: (coordinator 2026-12-08) defect, routed. Ship retention-only records as non-gating globals so a live shard equals its replay.
- sub-status: `v6-retention-ship: written 426aea1748` (source 969bcfb292; see the task "SHARD-v1 V6: a retention-only home transaction ships to every shard as a non-gating global")
- restated (RT-C, 67f2e3c84e and 9d2d9492d5): the title's "ships at its Settle, and the gate holds through its terminal" reads "ships at its one `Record::Tx` at `v`, and the gate holds until that frame lands or `v` is released or passed"; the maps-to "§5 (terminals)" reads "§5 (deadline judged at ordering)". The obligation text above is already the single-record one.
- restated (coordinator ruling 2026-12-08, RT-C): `TimedGlobals::step` was adapted away in 67f2e3c84e (with the Settle/Refuse records deleted in 9d2d9492d5), so the files and obligation now name the live single-record path: the version is armed at its grant, disarmed when its one frame lands or it is released, and the deadline is judged by `decide` before any effect exists.
- files: `rust/crates/shard/src/multi/home.rs` (`Home::grant_for` arming `state.armed` for an `ask.global` grant of home, `GlobalGate::Shard { uncommitted: state.armed.first() }` and the `state.armed.is_empty()` wait for other shards; `Home::append_group`'s home branch: `HomeState::settle_home([version])` on landing, `ships_to_shards` pushing to `state.globals`; `Home::release` → `settle_home`; `HomeResume::of_frames`), `rust/crates/shard/src/owner/writer.rs` (`may_gate`, `ShardWriter::admit`), `rust/crates/tx/src/log_entry.rs` (`gates_shard_grants`), `rust/crates/tx/src/transact/decide.rs` (`time >= before` refused `rtdb/window-expired` before any effect), `rust/crates/tx/src/replay.rs` (`Committed::{fold_global, fold_global_effects}`).
- obligation: let home grant its own timed transaction that may write a global record (`may_gate`, `Ask::global`) the version `v` (no terminal: `framed` is false), which `Home::grant_for` inserts into `armed`. (a) No grant to a shard other than home takes a version at or above `v` until the frame at `v` lands (`append_group` → `settle_home`), or `v` is released (`release` → `settle_home`) or passed (V6, `armed`); (b) its deadline is judged at ordering in its one `Record::Tx`: admitted, home ships that record to every shard at `v` iff it is of the visible class (`ships_to_shards`); expired, it is `Outcome::Refused(rtdb/window-expired)` with no effects, so `gates_shard_grants` is false and nothing ships; (c) a shard-scope replay of the multiplexed log folds the admitted record's global effects at `v` and nothing of an expired one, so a live shard and a replay agree; (d) a home resumed over the log rebuilds the same shipped records (`HomeResume::of_frames`); (e) home's own grants never wait (V6). At N = 1 nothing here runs.
- maps-to: SHARD-v1 V6 (home owns every global record; the gate applies to other shards only), §5 (deadline judged at ordering).
- mutation-controls: leave `v` unarmed (a shard is then granted a version above the record before it lands); ship an expired timed write's record (a refused definition then reaches the shards); fold an expired record's effects in a shard-scope replay (the replay then disagrees with the live shard); keep refusing the request `SHARD_UNSUPPORTED`.

## SHARD-v1 §3: shard writers run as their own tasks behind a routing pipeline

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written b97f12f4c8 (proved in `RTDB.Multi.ShardLanes`, bound in `shells/shard-lanes.json`; task scheduling is modelled as a wait relation with ranks and as lane iterations, not as an async runtime; reroutes reuse `RTDB.Multi.ShardRuntime`, and (e) is `RTDB.Multi.GroupCommit`'s, unchanged)
- files: `rust/crates/shard/src/multi/lane.rs` (`Routes::{owner, dispatch, open, close}`, `Lane::{spawn, halt, rest}`, `drive`), `rust/crates/shard/src/multi/sharded.rs` (`Sharded::{dispatch, transact, resume, rest, enforce_trim}` and every topology operation's `rest`), `rust/crates/writer/src/multi/writer.rs` (`run`: the per-turn `resume`, the trim branch, `Command::Transact` dispatch).
- obligation: (a) every dispatched request is answered exactly once: by its writer, by a `Moved` past `REROUTES`, or by the queue's drop when the runtime is dropped at a park; none is applied twice, and a rerouted request is applied only by the writer home's placement map names after the rerouting writer caught up; (b) a lane stops only between two batches, so a topology operation, a flush or a park sees no batch in flight and every writer's state at an acknowledged head; (c) requests a lane did not take stay in its queue across a rest and are taken by the next lane over it, or routed to the new owner when the shard was merged; (d) no task waits on another task's progress: a grant waits on home only, the router never waits on a lane, and a rest waits only for batches in flight, so the runtime is deadlock-free; (e) per-stream order (V1) and home's epoch checks (V9) are those of `Home::append_group`, unchanged by concurrent submitters; (f) at N = 1 no lane, router or trim branch exists.
- maps-to: SHARD-v1 §3 (routing, one serial writer per shard), requirement 4 (N shards write N batches at once), V1, V9.
- mutation-controls: stop a lane mid-batch (a topology operation then sees a granted, unsubmitted version); drop a queue at rest (its requests are never answered); reroute a `Moved` before the writer catches up (it can bounce until `REROUTES` for one move); have the router wait for the lane's answer (N shards then write one batch at a time).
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
- note (RT-A 2026-12-08): bound against the current serving code: `open_query_view`, `open_sharded`, `view_claim`, `engine_snapshot`, `QueryFiles::replace_snapshot` and `require_erasures_masked` no longer exist (Pass J staged admission): (a) binds `Attachment::{admit_query, admit_sharded}`, (c) `AdmittedRead::open`'s per-part `read::open` (`check_erasure_pending`). (e)'s "each `(table, iid)` of a version at most once" is proved as the task's own control states it: each `(table, iid)` comes from one part only, the first holding it, with every write of that part to it (a batch writing an iid twice keeps both rows). The ascending feed is modelled; descending reverses the same groups.
- files: `rust/crates/session/src/serving/multi.rs` (`Attachment::{open_query_view, open_sharded, view_claim}`, `FeedPort::{changes, merged_changes}`), `rust/crates/cell/src/database_handle/sharded_read.rs` (`select`, `ShardCuts::{read, require_erasures_masked}`), `rust/crates/cell/src/database_handle/read_capture.rs` (`DatabaseRead::{sharded, cut, with_system_time_cap, into_engine_parts}`), `rust/crates/session/src/cut.rs` (`route`), `rust/crates/session/src/query_view.rs` (`engine_snapshot`, `QueryFiles::replace_snapshot`), `rust/crates/session/src/feeds/merged.rs` (`merged_change_page`, the per-version row dedupe).
- obligation: (a) at one shard (`shard_reads` is `None`) `open_query_view` is exactly today's `admitted_reply` then `open_admitted`, so the view-cache shell's obligation holds there unchanged, and `open_sharded` is the only other way a view is built; (b) every part of a sharded view reads at its own last batch at or below one version `v_r` that `fresh_across` answered, every shard read being complete through it, and the view's cut is `v_r` at the latest part time; (c) every part passes `require_erasures_masked` at its own cut before its rows are served; (d) `route` returns a superset of the shards owning any row the statement can read (a scan no predicate bounds routes to every shard); (e) the merged feed emits each version at most once and each `(table, iid)` of a version at most once, a stream contributing only above its `born`, and a cursor taken before a split or a merge resumes with no version skipped or repeated.
- maps-to: SHARD-v1 §4 ("Fresh read, several shards", change feed), V5; the view-cache and change-feed shells.
- mutation-controls: route a table-named read to home alone when one table is placed by a column; read a part at its own head above `v_r`; skip `require_erasures_masked` on parts other than home's; drop the `born` window (a receiver re-emits its adopted tail); dedupe rows within one part (a batch writing an iid twice loses a row).
## SHARD-v1 §8: home's RootPublish carries the frame chain at its beacon

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 618b56e6ed (proved in `RTDB.Multi.RootChain`, bound in `shells/root-chain.json`; the control "keep the anchor at the first root" is modelled as an anchor whose chain moves but whose position does not, which relinks the first root's frames; an anchor frozen whole at the seed gives the same chain by composition and is kept as an ablation)
- files: `rust/crates/shard/src/multi/home.rs` (`Home::{append_exclusive, append_rooted}`), `rust/crates/shard/src/owner/home/log.rs` (`HomeLog::chain`, `SegmentHomeLog::chain`), `rust/crates/shard/src/catalog_flush.rs` (`CatalogFlush::flush_home`, `chain`), `rust/crates/writer/src/multi/flush.rs` (`FlushRead::chain_from`).
- obligation: the `RootPublish` home appends at log position `p` with `through = p − 1` carries `chain = fold(chain_link, c0, evidence(f) for f at from..=p−1)`, where `(c0, from)` is the newest root's `(chain, through + 1)` or `(chain_seed(database), log_floor)` at an untrimmed or forked log, exactly the value `FlushRead::chain_at` gives for a root covering `p − 1`; no frame lands between the group's records and the `RootPublish` (the exclusive hold spans both appends); after the flush the anchor moves to `(chain, p)`. A failed chain read leaves the `RootPublish` unappended and its version a hole.
- maps-to: SHARD-v1 §8 ("Root of roots"), §11 F6/F7; today's flush chain (IDEAL root chain).
- mutation-controls: keep `chain: [0; 32]`; link from the beacon's successor (drops the beacon's evidence); keep the anchor at the first root (the second root then re-links frames the first covers); append the `RootPublish` in the same append as the records (its chain cannot then cover their encoded evidence).

## SHARD-v1 §8: each shard's flush masks its files under the erase ledgers and home logs the chain's punctures

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 1cca6f5256 (proved in `RTDB.Multi.ShardFlushErasure`, bound in `shells/shard-flush-erasure.json` with eleven mutants; (d) is shell-bound; that the erasures handed after `refresh_ledgers_now` cover every entry written before the flush, and `last_masking`'s fold of `Punctured`, are premises)
- files: `rust/crates/shard/src/catalog_flush.rs` (`CatalogFlush::{write, erasures, take_unrooted}`), `rust/crates/shard/src/multi/sharded.rs` (`MultiDatabase::{shard_flush, shards_rooted, shard_punctures}`, `Sharded::{erasures, take_unrooted, append_home_control}`, `start_shards`), `rust/crates/writer/src/multi/erasure.rs` (`refresh_ledgers_reading` handing the reading to the shards), `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::{append_control, close_holes}`).
- obligation: (a) every file a shard flush writes holds no version the lineage erasures last handed to the flush erase (`FrozenLive::masking_erased`), as today's `cut_upload` does; (b) the earliest mark of any files written and not yet rooted is merged into the database's unrooted mark before `cover_unrooted` runs after home's root of roots, so every erase newer than what a rooted file was masked under is run for that root; (c) each puncture `unlogged_punctures` names is appended as `Punctured` on home's stream before `record_logged_puncture` records it, so `last_masking` on home's log passes it; (d) at N = 1 none of this runs and today's flush is unchanged.
- maps-to: SHARD-v1 §8 ("Flush"), the captured-erasure shell (per shard), today's `cut_upload`/`publish_root_once` erasure rules.
- mutation-controls: freeze without masking (an erased version then reaches a shard's file); drop the unrooted mark (an erase landing during the flush is then never run for the new root); record the puncture before appending it (a crash then loses the `Punctured`).

## SHARD-v1 §3: every write kind runs on its shard writer at N > 1

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 382127b346 (proved in `RTDB.Multi.WriteKinds`, bound in `shells/write-kinds.json`; (e), the serving grant, the no-terminal ask and the cross-shard write's running alone at `v − 1` are shell-bound; see the two questions)
- question: (RT-A 2026-12-08) (b) says a timed write decides as (a) at grant time `t < before`, but its deadline is judged at the decision's time `window_now.max(t)` (`decide_write`'s `now.max(cut.system_time)`, `decide_ops`'s `time >= before`), with `window_now` the admission floor raised to `witnessed_lo` (or `witnessed_lo` itself under a `not_before`). Home grants `t` at or above the floor, so the deadline is judged at `max(witnessed_lo, t)`: a write granted at `t < before` whose grant's `witnessed_lo` is already at or past `before` is refused `rtdb/window-expired`. That is the conservative reading (the keepers witnessed a time past the deadline), and it is what is proved (`a_write_at_or_past_its_deadline_is_refused`, `a_write_before_its_deadline_decides` under `max(witnessed_lo, t) < before`). Is the witness meant to bound the deadline, as it does here, or is `t` alone the ordering time? Not weakened.
- question: (RT-A 2026-12-08) A request doing anything but row work (`home_only`) whose anchor is a place another shard `s` owns (a client may name the anchor, `cell/src/database_handle/transaction.rs`) is routed to home by `Routes::owner`, refused `Moved` naming `s` by home's `ShardWriter::route` (and by `admit_cross`, its rows lying at `s`), and routed back to home on every reroute, until `REROUTES` answers it `SHARD_MOVED` (Busy, retryable): it is admitted nowhere and never refused definitely (`a_home_only_write_anchored_off_home_is_admitted_nowhere`). Should home refuse it definitely (`SHARD_CROSS_SHARD`, as `admit_cross` words a home-only write across shards), or should the anchor of a home-only write be home? Not weakened: (c) is proved as the obligation states it.
- answered: (RT-C 2026-12-08) fixed in source by 69d4bd95b5: home refuses it with the definite `SHARD_HOME_ONLY_ANCHOR_ELSEWHERE` before any `Moved`. `a_home_only_write_anchored_off_home_is_admitted_nowhere` is replaced by `a_home_only_write_anchored_off_home_is_refused_definitely_at_home` and `a_home_only_write_anchored_off_home_is_refused_before_any_moved` in `RTDB.Multi.WriteKinds`, the reroute loop kept as the ablation `Controls.admitAtReroute` (see "SHARD-v1 follow-ups after 69d4bd95b5").
- note (RT-A 2026-12-08): `Kind::framed` no longer exists: a timed write's ask is `Ask::of` (observed time) and home grants an ordinary batch `Slots::One`, so its grant has no terminal; the control "let framed reserve a terminal" is the shell mutant `Slots::One` to `Slots::Framed` in `Home::grant_for`.
- files: `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::{run, attempt, admit_ready, decide_granted, route}`, `home_only`), `rust/crates/shard/src/owner/writer/entry.rs` (`Ready`, `Kind::{check_grant, framed}`), `rust/crates/shard/src/owner/writer/cross.rs` (`ShardWriter::{transact_cross, decide_cross}`), `rust/crates/shard/src/owner/port.rs` (`ShardGrant::{frame, witnessed_lo}`), `rust/crates/shard/src/multi/lane.rs` (`Routes::owner`), `rust/crates/shard/src/owner/reply.rs` (`Reply`), `rust/crates/writer/src/multi/writer.rs` (`run`: the N > 1 arms for `Write`, `ServingSubmit`, `AdapterSubmit` and scoped `Write`), `rust/crates/shard/src/multi/sharded.rs` (`WriterCore::{shard_dispatch, shard_granted, shard_adapter}`), `rust/crates/tx/src/transact/decide.rs` (`decide_ops`: the window checks).
- obligation: at N > 1 each live write kind runs on the writer of the shard owning its anchor and decides the record today's writer decides at N = 1 from the same head, claims and time, at the version home grants, with `not_before` judged on the grant's `witnessed_lo` (never the shard's own clock; below it the answer is `NotYet` with no frame and its versions released), and its decision time floored at `witnessed_lo` (`floor.max(grant.witnessed_lo)`):
  - (a) an ordinary witnessed write, plain or under a serving grant (whose grant names home's writer epoch and is unexpired at admission), decides at its grant and appends at exactly the granted version;
  - (b) an ordinary timed write (`window.before` set) asks no terminal (`Kind::framed` is false, so its grant has no `terminal`) and its deadline is judged at ordering in its one record: at grant time `t ≥ before` it is refused `rtdb/window-expired` with no effects, at `t < before` it decides as (a); no later version of its batch depends on it;
  - (c) a catalog write (any op but row work, `home_only`) runs only on home's writer; on any other shard it is refused `Moved` naming home;
  - (d) a cross-shard write (`decide_cross`) runs alone, reads every other shard at `v − 1`, is refused `SHARD_CROSS_SHARD` when timed (`window.before` set, SHARD-v1 §13 A3), and splits its decision into each participant's share by place;
  - (e) a scoped write is refused `SHARD_UNSUPPORTED` in stage 1, and at N = 1 none of these arms runs.
- maps-to: SHARD-v1 §3 steps 1-3 (routing, admission, grant), §5 (deadline judged at ordering, Pass E DeadlineJudgedAtOrdering), §6.3 (cross-shard), §13 A3, V9; Pass E-window.
- mutation-controls: judge `not_before` on the admission floor or the grant's `commit_ts` instead of `witnessed_lo` (a write commits before its window opens); decide at a time below `witnessed_lo` (drop the floor); judge `before` on the shard's clock instead of the grant's time (a write past its deadline commits); let `framed` reserve a terminal for a timed write (an unwritten version after it); admit a catalog write on a non-home shard; admit a timed cross-shard write.

## SHARD-v1 V9: a shard reader reads under the epoch its writer holds now

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 031a556768 (proved in `RTDB.Multi.ReaderEpoch`, bound in `shells/reader-epoch.json`; `settle_owed` is gone, the one fence site is `reopen_lost`)
- restated (RT-C, 67f2e3c84e and 9d2d9492d5): `ShardWriter::settle_owed` no longer exists (no write owes a terminal); the files read `ShardWriter::{hold_epoch, reader}` and its one fence site `ShardWriter::reopen_lost` (`self.hold_epoch(reopened.epoch)`). The obligation is unchanged.
- files: `rust/crates/shard/src/owner/reads/fresh.rs` (`ShardProgress::{epoch, hold_epoch}`, `ShardReader::{fresh, epoch}`), `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::{hold_epoch, settle_owed, reader}`).
- obligation: every `stream_round` a `ShardReader` sends names the epoch its writer holds at that moment; the writer publishes a fence's epoch to its progress in the same step it takes it, so no reader cloned before a self-recovery fence names the fenced epoch afterwards, and a round under a fenced epoch is refused `Stale` by home, so no fresh read is answered under it.
- maps-to: SHARD-v1 V9 ("Only a writer whose `(shard, epoch)` is current at the read's version may answer"), §4 fresh read, one shard.
- mutation-controls: keep the epoch the reader was built with (a lane's reader is then refused for good after its writer's self-recovery); publish the epoch before the fence commits (a round then names an epoch home does not yet hold).

## SHARD-v1 §3/§5: a shard writer resolves every submission whose outcome it lost

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 6be5ca0ceb (proved in `RTDB.Multi.LostResolution`, bound in `shells/lost-resolution.json` with eleven mutants, for a shard other than home; home's own writer in f0f07eadb9, home-reopen-marker)
- ruling: (coordinator 2026-12-08) home's reopen appends a marker before reading stream_end and releases unlanded versions; routed to SHARD.
- home-reopen-marker: written f0f07eadb9 (`RTDB.Multi.LostResolution`: `home_s_end_read_after_its_marker_is_final`, `no_granted_home_version_is_outstanding_after_the_marker`; home branch and `home_s_reopen_*` bound in `shells/lost-resolution.json` with seven mutants)
- restated (RT-A, 67f2e3c84e and 9d2d9492d5): clause (c) is retired (a timed write is one record: a landed one is answered by its receipt like any other, one that did not land by the submission's error), and so is the mutation control "settle a lost original by a stale witness"; the maps-to "a timed transaction's Settle or Refuse" no longer applies. Applied to the task text by RT-B 2026-12-08.
- files: `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::{attempt, append_control, reopen_lost, stream_applied, transact_batch}`), `rust/crates/shard/src/owner/port.rs` (`is_definite`), `rust/crates/shard/src/multi/home.rs` (`Home::reopen`, `Home::fence`).
- obligation: (a) a submission that fails with anything but a definite refusal (`Stale`, the trim gate's `Overloaded`, home's late-decision refusal) is followed by a reopen whose fence commits before the stream's end is read, so the frames read are exactly the submission's frames that will ever land; (b) the writer folds exactly those frames, answers each request whose frame landed by its receipt and every other request by the submission's error, and takes the fence's epoch; (c) retired (a timed write is one record, answered as in (b)); (d) after the resolution no version the batch was granted is outstanding at home; (e) a port that cannot reopen leaves today's catch-up path unchanged.
- maps-to: SHARD-v1 §3 step 5-6, V5, V9; today's `recover_writer` after an `Unknown`.
- mutation-controls: read the stream's end before the fence commits (a late frame of the old epoch then lands unread); answer a request that did not land with a receipt; leave a granted version outstanding when its frame did not land (completeness then stalls); reopen after a definite refusal (a needless fence gates every shard's grants).

## SHARD-v1 §5/§8: shard timed writes are admitted as today and home's writer is under the trim gate

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 3c29485c60 ((a), the admission half of (d), and (e) of home's writer, in `RTDB.Multi.TrimAdmission` and `shells/trim-admission.json` with seven mutants; see the question on (d)'s bound)
- note: (RT-B 2026-12-08) (a) as the code has it: the witnessed lower is read once by the group's one appender (the leader holding `appending`) before it takes home's state lock, checks the group and appends it, as today's `Authority::append` reads it before its append; it is not read under the state mutex. A lower bound read earlier is still a lower bound at the append, so a batch it refuses is late; one it admits may land after the bound passed its cutoff, as today.
- question: (RT-B 2026-12-08) (d) "the bytes above the trim point stay within 2U" holds only as an admission rule: `TrimLedger::admit` refuses a frame of a shard other than home and the laggard once `above() ≥ 2U`, but home's frames and the laggard's are admitted past it, and home's control frames (the root group through `Home::append_exclusive`, global records through `begin_record`, the `recover_lost` marker, endings appended on a participant's behalf) are appended by `Home` itself, not through the `TrimGate`, so `appended_batch` never enters their bytes (nor moves the ledger's `tail`). Is the bound meant as the admission rule proved here, or should the ledger count home's control frames and the bound be `2U` plus home's and the laggard's frames? (e) holds of home's `ShardWriter` (`submit_through` the gate), not of those control frames. Not weakened.
- ruling: (coordinator 2026-12-08) the ledger must count every frame on home's shared log (control frames admitted, never refused, but counted). The bound is 2U plus a named per-round control allowance. Source fix routed to SHARD. The admission-rule proof (3c29485c60) stands as the shard-frame half.
- trim-ledger-control-frames: written 4764f1c61b (`RTDB.Multi.TrimBound`, `shells/trim-bound.json` with six mutants and four Lean ablations; the bound `above ≤ 2U + control_allowance_bytes + 2 × max_batch_bytes`, plus a segment's rollover for the retained log, is proved for a run that opens within `2U`, counts at most `CONTROL_FRAMES_PER_ROUND + MAX_GROUP_FRAMES` control frames and at most two unfit or home batches: see the question)
- question: (RT-B 2026-12-08) the step bound is unconditional: the gate grows only by control frames, home's own batches and shard batches admitted without the fit, which are the laggard's or over an empty log, each under `max_batch_bytes`. The full bound needs three run premises the code does not establish. (1) Two batches: the laggard is admitted without the fit on every batch, not once, and the flush it asks runs asynchronously (the lane's `due.notify_one`, then the writer loop's `trim_due` arm), so any number of laggard batches can land before it; and home's own writer's batches (shard `HOME`, not control) skip both the cap and the fit, so they are bounded by nothing at the gate. (2) Opening within `2U`: a settled trimmed round does (`a_settled_trimmed_gate_opens_within_2u`), but a round past `2U` only moves the trim point to the next replay start, which is not shown to bring the log back under `2U` before the next round adds its allowance. (3) No admission inside a round: `enforce_trim` rests every writer before its first root and the loop resumes them only after `trim_home_log`, but a flush failing after a root (`flush_shard` or `publish` erring) skips the trim, and the lanes resume over a ledger whose raised trim point hides frames the log still holds; `Controls.admitting_inside_a_round_passes_2u` exhibits it. The control count is the one `control_appended` debug-asserts. Is the ruling's bound meant under these premises, or should the gate refuse the laggard past `2U` once its one batch is in, cap and fit-check home's own batches, and trim the ledger on a failed round?
- restated (RT-C, 67f2e3c84e, 9d2d9492d5 and 3006f24173): `ShardWriter::{terminal, submit_terminal}` and `admit_before` in `entry.rs` no longer exist; every shard batch is built with `AppendTerms { admit_before: None, .. }` (`writer.rs`, `home.rs` own path), so (a) is a lemma of `admit_terms` alone (a batch with `Some(t)` lands only if the witnessed lower read under home's lock is below `t`; with `None` no time check runs) and needs no shard caller; (b) is retired with 3006f24173 (funding and `admit_timed` are deleted, no funded shard write exists). What remains to prove is (a) as stated of `admit_terms`, (d) as restated and (e).
- restated (RT-A, 67f2e3c84e and 9d2d9492d5): clause (c) is retired, since no `Settle` or `Refuse` exists; clause (d) now reads "the trim gate exempts no batch (its terminal exemption is deleted), and the bytes above the trim point stay within 2U"; the mutation controls "refuse a terminal-only batch at the gate" and "let a Settle refused late stay owed" are retired. Applied to the task text, with RT-C's (b) retirement, by RT-B 2026-12-08.
- files: `rust/crates/shard/src/multi/home.rs` (`Home::append_group`, `admit_terms`), `rust/crates/shard/src/owner/home/log.rs` (`HomeLog::witnessed_lower`), `rust/crates/shard/src/owner/writer.rs` (`decide_granted`), `rust/crates/shard/src/owner/flush.rs` (`TrimGate::submit`), `rust/crates/shard/src/multi/sharded.rs` (`start_shards`).
- obligation: (a) a batch with `admit_before = Some(t)` lands only if the witnessed lower bound read under home's sequencing lock is below `t`, which is today's `Authority::append` check; a refused batch appends nothing and releases its versions; (b) retired with 3006f24173 (no funded shard write exists); (c) retired (no `Settle` or `Refuse` of a timed write exists); (d) the trim gate exempts no batch, and the bytes above the trim point stay within 2U; (e) every frame of home's own writer passes the trim gate.
- maps-to: SHARD-v1 §5 (append-time checks stay with the appender), §8 (2U), V5; today's `Authority::append`, `admit_timed`, `recover_writer`.
- mutation-controls: read the witnessed lower outside home's lock (a lower bound passing `t` between check and append is missed); bypass the gate for home's writer (its frames escape 2U).

## SHARD-v1 §5: home's writer prepares a timed custody workload write as today's writer does

- status: retired (RT-C) with 3006f24173, 67f2e3c84e and 9d2d9492d5: the managed-workload write path is deleted (`managed_workload_serial`, `prepare_custody`, `Kind::Workload`, `shard_workload` no longer exist; `entry.rs` keeps only the serving write under a workload grant, refused once the grant expires, `rtdb.auth/workload-grant`), and no write carries a terminal or a shard `admit_before`. The grant-expiry refusal is part of "SHARD-v1 §3: every write kind runs on its shard writer at N > 1" (a).
- files: `rust/crates/shard/src/owner/writer/entry.rs` (`ShardWriter::{prepare_workload, prepare_custody}`, `Kind::Workload`), `rust/crates/shard/src/owner/writer.rs` (`decide_granted`), `rust/crates/writer/src/multi/writer.rs` (`managed_workload_serial`, `shard_workload`).
- obligation: for a custody or original-family workload write with cutoff `c`, the shard path appends its original only if every refusal of `managed_workload_serial` would admit it: decision time `< c`, the witnessed lower bound `< c` before and after `prepare_custody`, every claim verified by its route, `check_effect` passing at that bound; the custody it seals is the one N = 1 seals under the same vault and origins; it decides under `ROW_CUSTODY` and its original carries `admit_before = c`.
- maps-to: SHARD-v1 §5 (append-time checks stay with the appender, home in stage 1); today's `managed_workload_serial`.
- mutation-controls: skip the second witnessed-lower read (a cutoff passed during sealing is missed); seal without the head's custody origins (a fork child seals an inherited group under its own key); decide without `ROW_CUSTODY`; check the effect at the decision time instead of the witnessed bound.

## SHARD-v1 §3/§11 F1: home's bounded group commit and an adapter submission's own append

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 2defb44d2d (proved in `RTDB.Multi.GroupCommit`, bound in `shells/group-commit.json`; (c) is proved at group level, arrival order across groups and `append_group`'s sort by version within one, with "a stream's later batch lies above its earlier one" a premise from one submission in flight per stream)
- files: `rust/crates/shard/src/multi/home.rs` (`take_group`, `Home::lead`, `Home::append_group`), `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::attempt`), `rust/crates/shard/src/owner/writer/entry.rs` (`ShardRequest::alone`), `rust/crates/tx/src/replay.rs` (`StreamIndexes::lsn`), `rust/crates/writer/src/multi/cut_evidence.rs` (`WriteView::cut_lsn`).
- obligation: (a) every group home appends is a prefix of its queue in arrival order, nonempty, of at most 64 frames unless its one batch is larger; (b) a batch with `alone` is the only batch of its group, so the append holding an adapter submission's frame ends at it and holds nothing else; (c) since each stream has at most one submission in flight, splitting the queue into groups keeps every stream's versions strictly increasing in log order (V1); (d) on a multiplexed log `cut_lsn(v)` is the log position of the unique frame at version `v`, so the Exact seal is the seal of the append holding that frame.
- maps-to: SHARD-v1 §3 step 4 (home appends in arrival order), §11 F1 (seals by log position), V1; today's group commit `CAPACITY` and adapter submit as its own append.
- mutation-controls: let a later batch join an `alone` batch's group (the seal then covers other shards' frames); take the queue out of arrival order; map a version through `state.stream`'s offset on a multiplexed log; drop the size bound (one group grows without limit).

## SHARD-v1 §8: a shard's root drops inherited-erase sketches and is cut again once overtaken

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written aa052b2889 (proved in `RTDB.Multi.RootSketches`, bound in `shells/root-sketches.json` with eight mutants; (d) is shell-bound, not modelled)
- note: (RT-B 2026-12-08) (c) as the code has it: unlike today's `publish_root`, which reads the ledgers after its root object is written and does not append an overtaken root, the shard runtime has already appended home's `RootPublish` when `cut_overtaken_roots` reads them, so an overtaken root of roots is published and then superseded by a newer one; after `DROP_ATTEMPTS` re-flushes the loop fails `rtdb/root-overtaken` without re-checking the last roots it wrote, which stay published. The obligation allows this ("followed by a newer root ... or the flush fails"); the model proves only that a root the loop returns needs no drop under a read made after it was written.
- files: `rust/crates/shard/src/catalog_flush.rs` (`CatalogFlush::{flush_shard, flush_home, drops_sketches}`), `rust/crates/shard/src/multi/sharded.rs` (`Sharded::roots_overtaken`, `MultiDatabase::{shard_flush, shard_enforce_trim, cut_overtaken_roots}`).
- obligation: (a) every root a shard writes names a catalog for which `sketch_drops` under the erasures read before the flush is empty; (b) home's `SketchesDropped` precedes its `Beacon` and `RootPublish` in one exclusive group, so a replay of home's log folds the same catalog the root names; (c) after the roots are written the ledgers are read again, and a root whose catalog must now drop sketches is followed by a newer root that drops them, or the flush fails `rtdb/root-overtaken` after `DROP_ATTEMPTS`; (d) no shard publication is folded after an erase of its table that lands between its plan and its fold (the writer is at rest; the catalog refuses otherwise).
- maps-to: SHARD-v1 §8 "Flush" and "Root of roots"; today's `publish_root`, `drop_inherited_sketches`, `absorbing_later_erases`.
- mutation-controls: compute home's drops before the publications fold (a table the flush registers keeps sketches of an erased value); append the drop after the `RootPublish`; skip the post-root ledger read; drop sketches on a shard with no places (the loop never clears).

## SHARD-v1 §6: the fold of the cross-shard records

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 47aad48286 (proved in `RTDB.Multi.CrossFold`, bound in `shells/cross-fold.json` with ten mutants; "once" rests on `RTDB.Multi.LostEnding`'s one ending and V1's no transaction at the slot's version, premises here)
- note: (RT-B 2026-12-08) (c) the share a participant folds is `share_for`'s (its receipt row kept only where the participant owns the anchor), not the bare `share_transaction`; the split is the coordinator's and taken as given. (e) as the code has it: a replay decodes an `Apply`'s share only where its frame is not rooted (`if !self.rooted(frame_version)`), so an invalid share behind a root is refused at `masking`/`commits_beyond_erasure`, which read every appended frame, not at the fold.
- files: `rust/crates/tx/src/replay.rs` (`Committed::apply`, `Committed::fold_adopted`, `cross_shard`), `rust/crates/tx/src/log_entry.rs` (`masking`, `commits_beyond_erasure`, `share_transaction`), `rust/crates/shard/src/owner/writer.rs` (`stream_record`), `rust/crates/shard/src/owner/reads/exact.rs` (`fold_exact`, `folds_at`).
- obligation: (a) on a log that is not multiplexed every `Slot`, `Settle`, `Apply` and `Void` is refused before its witness folds, so N = 1 replays exactly as before; (b) on home's multiplexed log a `Slot`, a coordinator's `Settle` and a `Void` fold no row and no metadata; (c) an `Apply{slot, share}` folds exactly its share's resolved transaction at position `slot`, once, unless a root whose frontier reaches the `Apply`'s own frame version holds it; (d) an `Apply`'s masking class and its commit-beyond-erasure class are its share's; (e) a share that is not one resolved transaction is refused.
- maps-to: SHARD-v1 §6 (Apply names an earlier version, V1's one exception), §10 "One participant ⇒ one record", multi-replay shell.
- mutation-controls: fold the share at the `Apply`'s frame version (the transaction then has two serialization points); decide rootedness by the slot (an `Apply` landing after a root at the slot is lost); admit the records on a log that is not multiplexed; classify an `Apply` unmasking whatever its share erases.

## SHARD-v1 V5: an idle shard's marker frame carries `last_grant` to a follower, which proves completeness from the log alone

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 3b15f12f46 (proved in `RTDB.Multi.IdleCover`, a Lean model rather than the `ShardedOrder.tla` extension maps-to suggests, since that parked study models no outstanding sets or markers; bound in `shells/idle-cover.json`; see the note)
- note: (RT-B 2026-12-08) (c) as the code has it: a marker is a grant (`append_control_frame` asks `ShardPort::grant`), so a participant held by an open cross-shard slot marks only once its ending lands; the liveness bound is one `IDLE_MARK` period after the hold is released. Every frame a follower reads of the stream (the marker included) bounds its completeness, which `complete_through` takes as the max of the shard's own fold and its stream's last version, both read through the same prefix `end`.
- restated (RT-A, 67f2e3c84e and 9d2d9492d5): in (b) "appended after any owed terminal settles" is retired (no write owes a terminal); the mutation controls "append a marker while a terminal is owed" and "skip the owed-terminal settle in `mark_idle`" are retired. Applied to the task text by RT-B 2026-12-08.
- files: `rust/crates/shard/src/multi/home.rs` (`HomeState::content`, `Home::lags`), `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::mark_idle`), `rust/crates/shard/src/multi/lane.rs` (`drive`, `IDLE_MARK`), `rust/crates/writer/src/multi.rs` (`MultiDatabase::follower_shard_heads`), `rust/crates/cell/src/database_handle/sharded_read.rs` (`FollowerPart::complete_through`, `complete_cuts`).
- obligation: (a) a follower that has read shard s's stream through its last version `h_s` (a marker's included) is complete through `h_s` for s: every version at or below `h_s` granted to s is in the log or is a hole home never appends (V1, home appends a stream's frames only above its last); so `complete_cuts` never answers a version above the lowest `h_s` of the touched shards, and every row at or below it is in the parts it reads; (b) a marker is a fresh grant above every version s was granted, so no granted version it passes is one that may still land; (c) liveness: once no non-marker frame is appended above `c`, every live shard's stream reaches `c` within one `IDLE_MARK` period of its lane, so a follower's `v_c` reaches `c`; (d) markers never raise `content`, so they terminate: after one round no stream lags.
- maps-to: SHARD-v1 V5 (completeness), §4 (fresh read, several shards), V1, V9; extends `ShardedOrder.tla` with a follower that sees only appended frames and a marker action.
- mutation-controls: let a marker raise `content` (markers chase each other forever); compute `complete_through` from the stream head of home's replay without the shard's own fold through the same prefix (a read above rows the follower has not folded).

## AUDIT4-B4 keeper range continuation

status: folded into Pass C5, written 5ecd97d8d4 (source eaaf0cfb00, aa14ee7eba): one cursor per range (`the_initial_position_holds_a_range_once`, `a_successor_is_held_at_most_once`), a predecessor kept until its terminal page is consumed (`a_terminal_page_s_entries_are_delivered`, `a_range_leaves_the_position_only_through_its_own_terminal_page`), a merge successor activated only once no held predecessor overlaps it (`an_activated_successor_overlaps_no_live_cursor`, `a_pending_merge_waits_on_a_live_predecessor`), and Busy failing the page with no position; the listed mutants are `Controls` and shell mutants in `shells/pool-feed.json`.
ruling: (coordinator 2026-12-07) folded into Pass C5 (blocked on source).
obligation: Each selected Logkeeper range birth has one exclusive cursor even when several selected intervals intersect it.
A predecessor remains present until its terminal page is fully consumed.
A merge successor replaces its terminal predecessors only when all predecessors held in the selection have terminated.
Busy preserves every input cursor, even when a sibling reports an expired floor.
maps-to: `keeper_ranges::{queries,advance_terminals}`, `PageSource::position`, `collect_owner_pages`.
mutation-controls: duplicate a range for disjoint intervals, promote a merge after one terminal while its other predecessor is still held, publish a terminal before the last entry is consumed, or return expiry from a page containing a Busy source.

## SHARD-v1 §6: home's slot ledger, the participant hold and the installed end

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written f48ead2cb3 (proved in `RTDB.Multi.SlotLedger`, bound in `shells/slot-ledger.json` with 19 mutants; exactly one ending rests on `RTDB.Multi.LostEnding`, the grant wait on `RTDB.Multi.SlotHold`; see the notes and the question)
- note: (RT-B 2026-12-08) (c) as the code has it: a participant of a committed slot whose share the `Settle` does not name gets a `Void` (`SlotLedger::record`), which folds nothing, as an empty share would; an `Apply` is written iff the end is committed and names the participant's share.
- note: (RT-B 2026-12-08) (d) as the code has it: `grant_slot_for` checks the hold of the coordinator only, so a held participant may be named by a later slot, whose `Slot` lands on its stream before its earlier ending. A `Slot` folds nothing and `may_end` keeps the `Apply`s in slot order, so no transaction of the stream folds between a slot and its `Apply`, which is what (d) needs; "granted no version" holds of the participant's own grants (`grant_for`, `grant_slot_for` as coordinator).
- question: (RT-B 2026-12-08) home's own control frames take versions of home's stream without `SlotLedger::holds(HOME)`: `begin_record` (a `Place`, the census and restore sections through `begin_global_sections` in `sharded.rs` and `fork.rs`) and `append_exclusive` (`recover_lost`'s marker, `catalog_flush`'s `RootPublish`). While home is a participant of an open slot at `v`, such a frame can land on home's stream between home's `Slot` and its `Apply`, which then folds its share at `v` below it. None is a transaction, so (d)'s fold admission holds as proved; but is a `Restored` section (a restore cap) or a `Place` landing above `v` before home's `Apply` at `v` sound for the replay (the restore or placement then applies before a share that serialises earlier)? If not, `begin_record`/`append_exclusive` should wait on `holds(HOME)` as `grant_for` does. Not weakened; not modelled.
- ruling: census, recover_lost markers and RootPublish may proceed (they fold nothing); a Restored section or a Place must wait on home's slot hold. Source fix routed to SHARD.
- slot-ledger-home-hold: unblocked by 9ee84c9a10 (`begin_record` with `after_slot` refuses `HOME_SLOT_HELD` while home is held; `begin_global_after_slot`, `place`); written 9ab155695d (RT-B: (d') in `RTDB.Multi.SlotLedger`, the shell rules and mutants being `slot-hold.json`'s and `fence-place.json`'s; the fence's `Place` moving no place is a premise)
- ruling: (coordinator 2026-12-08) AGREED: slot-ledger-home-hold is unblocked by 9ee84c9a10. SlotLedger gains "a restore or placement never lands inside a slot that holds home", with the fence exemption (fence-only, rule ca6ee2403a).
- files: `rust/crates/shard/src/multi/xacts.rs` (`XactLedger`), `rust/crates/shard/src/multi/home.rs` (`ShardPort::{grant, grant_slot, slot_durable, slot_end, completeness}` for `Home`, `Home::{append_group, queue_due, behalf_batch, fence, install_end, complete_through, release}`, `HomeResume::of_frames`), `rust/crates/shard/src/owner/writer.rs` (`take_granted`), `rust/crates/shard/src/multi/lane.rs` (`drive`).
- obligation: (a) every participant's stream holds its `Slot` at `v` above every lower version of that stream and below every later one (V1); (b) a committed `Settle{v + 1}` lands only from the slot's coordinator under the epoch its Slots name, after every participant's `Slot` landed; (c) each participant gets exactly one ending of each of its slots, an `Apply` of its share iff the log holds a committed `Settle` before the coordinator's installed end, else a `Void`, and its endings land in slot order; (d) a participant is granted no version while one of its slots has not ended, so no transaction of its stream folds between a slot and its `Apply`, and the `Apply`'s fold at `v` is admitted; (e) completeness of a participant through `x ≥ v` holds only once its ending landed; (f) after a fence of the coordinator, and after a home reseat, every undecided slot is voided and no later `Settle` of the fenced epoch lands (O-M2).
- maps-to: SHARD-v1 §6.3 steps 1, 2, 5, 6, §6.6, §6.8, V1, V5, V9; CONVERGENCE R2.2 O-M2; ordering review M6.
- mutation-controls: append a participant's `Slot` while a lower version of its stream is outstanding; admit a committed `Settle` with a `Slot` owed; decide a fenced coordinator's slot without reading its stream back; let a participant's grant pass an open slot (the `Apply` then folds below a later transaction and is refused); end a higher slot on a participant before a lower one.

## SHARD-v1 §7: the native TxStatus anchor in the view-cache shell

- status: written 85742084a5 (shell-only: five rules in `shells/view-cache.json` with six mutants; the handler is `native-api/src/grpc/session_service.rs` `v1_tx_status`, not `flight-sql/src/v1.rs`, which no longer exists)
- files: `rust/crates/flight-sql/src/v1.rs` (`v1_tx_status`), `verification/rtdb/shells/view-cache.json` (binding re-pointed mechanically to `tx_status(request.key, anchor, …)`).
- obligation: a receipt read still passes session admission after the anchor is decoded; the anchor only chooses the shard the receipt is read at, never the admission.
- maps-to: the view-cache shell's "Flight passes transactions and receipt reads through session admission".
- mutation-controls: read an anchored receipt through the handle without `admit_attached`; resolve the anchor's place before the attachment is admitted.

## SHARD-v1 §6: a lost or refused cross-shard ending

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written cfad73edba (proved in `RTDB.Multi.LostEnding`, bound in `shells/lost-ending.json`; the read back's finality after the marker is a premise of the `readBack` event, from home being its log's one appender)
- files: `rust/crates/shard/src/multi/xacts.rs` (`XactLedger::{refused, lost, not_landed, landed}`), `rust/crates/shard/src/multi/home.rs` (`Home::{append_group, recover_lost}`).
- obligation: (a) each participant still gets exactly one ending of each slot when home loses an ending's append answer, whether it landed or not; (b) a lost ending is re-owed only after a later append of home's committed and the participant's stream, read back above its head before the lost append, holds no ending of that slot; (c) the participant takes no version while its ending is lost; (d) a refused ending is re-owed at a fresh version under the participant's then-current epoch, retried at once at most `IMMEDIATE_RETRIES` times in a row.
- maps-to: SHARD-v1 §6.3 step 6, §6.6, V1, V5, V9; extends the "home's slot ledger" task above.
- mutation-controls: re-owe a lost ending before the marker commits (a duplicate `Apply` folds the share twice); read the stream back from its head after the lost group rather than before it; release the participant's hold while its ending is lost; retry a refused ending without bound.

## SHARD-v1 §6: the coordinator, its reads at v − 1 and its shares

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 8a68531318 ((a)-(e) proved in `RTDB.Multi.CrossCoordinator`, bound with (f) in `shells/cross-coordinator.json`; (d)'s "every exit after the grant settles the slot" holds from the decision on, not for three earlier exits, see the question)
- question: (RT-B 2026-12-08) (d) says every exit of `cross_attempt` after the grant settles the slot. Three exits between `grant_slot` and `decide_cross` append no `Settle`: `self.take_granted(&granted).await?` (an `apply_global` census load or decode error, or a fold error in `stream_record`/`apply`), `self.check_grant(&grant)?` and the `grant.terminal` fault. The slot then stays open until the coordinator's fence or a home reseat voids it (`SlotLedger::installed`/`resumed`); while it is open every participant takes no version (§13 A2), and `transact_cross` re-admits only a `Stale`, so a live, unfenced coordinator after a transient `take_granted` error leaves its participants held. Proved here: from the decision on, every outcome settles (`settle`, the shell rule on `cross_attempt`'s match). Suggest: on those three exits, append a refused `Settle` before returning, as the definite-refusal branch does, or route them through the same settle path. The obligation is not weakened; the gap is a source finding.
- note: (RT-B 2026-12-08) resolved by d5849e2bc5: the three pre-decision exits now settle the slot refused through `refuse_granted`, bound in `shells/shard-cross-settle.json`; with `shells/cross-coordinator.json` from the decision on, (d) holds on every exit after the grant. `shells/cross-coordinator.json` re-checked against d5849e2bc5 and passes.
- coordinator ruling (2026-12-08, for the placed cross-shard move's premise): also prove (a) a one-shard write at a moved row's OLD place is serialised against the move by the §6 participant slot hold on the old place's shard (`SlotLedger::holds` in `Home::{grant_for, grant_slot_for}`), so it decides before the move's slot or after its ending folds, never resurrecting the row there; then add a follow-up under "A move of a placed row across shards is one cross-shard transaction" discharging that half of its concurrency premise.
- ruling (a) written by RT-A in 4de6c28f39 (`RTDB.Multi.SlotHold`, `shells/slot-hold.json`).
- files: `rust/crates/shard/src/owner/writer/cross.rs` (`ShardWriter::{cross_participants, transact_cross, cross_attempt, decide_cross, fold_own_ending}`, `PeerContext::state_at`, `split_keys`, `resolve_across`), `rust/crates/shard/src/owner/writer.rs` (`run`, `decide_granted` claims with peers, `stream_record`), `rust/crates/shard/src/owner/reads/exact.rs` (`fold_exact` own shard), `rust/crates/tx/src/log_entry.rs` (`share_for`), `rust/crates/tx/src/replay.rs` (Apply fold), `rust/crates/fold-persisted/src/persisted/read_set.rs` (`ReadSet::adopt`), `rust/crates/shard/src/multi/lane.rs` (`Routes` as `PeerReads`).
- obligation: (a) a decision at `v` reads every shard other than its own exactly at `v − 1`: only once that shard is complete through `v − 1` (V5), from a published head plus forwarded frames composed without a torn head, by MVCC at `(v − 1, t_v − 1)`; (b) the shares partition the decision's effects by owner, the coordinator always has one, and the receipt row folds only on the anchor's owner, recomputed at every fold; (c) a share for a shard outside the grant's participants never commits (a miss settles refused); (d) a committed `Settle` follows `slot_durable`; every exit after the grant settles the slot, refused unless committed; (e) an unknown `Settle` outcome is resolved by the coordinator's own fence and the slot's installed end, and a voided slot answers a definite `Stale`; (f) a coordinator never waits on a participant writer's grant.
- maps-to: SHARD-v1 §6.2, §6.3 steps 1 to 6, §6.6, V1, V5, V9; O-M2.
- mutation-controls: read a peer at its head without the MVCC cut; fold a peer's forwarded frames after its head moved; write the receipt row in every share; settle committed before `slot_durable`; answer a voided slot committed; wait on a participant's `settled` grant progress.

## SHARD-v1 §6: every exit after a cross-shard grant settles its slot (RT-B)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 6db15e0a8b (proved in `RTDB.Multi.CrossSettle`; `shells/shard-cross-settle.json` from d5849e2bc5 plus the reporting law, see the note)
- note: (RT-B 2026-12-08) (c) as the code has it: a refused `Settle` that does not land is always warned of, and leaves the writer uncertain on an unknown outcome or when home appended nothing; on a definite refusal it does not, since nothing landed and there is nothing to catch up. (a)'s "exactly one" is of `Settle`s that land: the decision's path submits a second, refused, `Settle` only after home refused the committed one definitely, and home admits no `Settle` of a decided slot (`RTDB.Multi.SlotLedger`).
- files: `rust/crates/shard/src/owner/writer/cross.rs` (`ShardWriter::{cross_attempt, refuse_granted}`), `verification/rtdb/shells/shard-cross-settle.json`.
- obligation: (a) after `grant_slot` returns a grant, every way out of `cross_attempt` appends exactly one `Settle` of that slot, `Refused` on every exit before a decision (`take_granted` fails, `check_grant` fails, the grant carries no terminal) and the decision's own on every exit after it, so a live coordinator never leaves a participant's `Slot` held until a fence or a reseat; (b) the refused `Settle` is never appended on the success path, so no slot is settled twice; (c) a refused `Settle` that does not land is reported (a warning, and the writer is left uncertain so its next request catches up) and never swallowed, home's installed end (O-M2) staying the backstop; (d) the returned error is the cause, not the settle's; (e) the exits that name no slot (`grant_slot` itself fails, an empty grant list) have nothing to settle. Also on record, outside this fix: `Home appended no Settle`, a failed `reopen_lost` and a failed `slot_end` return after the `Settle` was submitted, so they rest on O-M2 alone: O-M2's obligation explicitly names these three post-Settle exits ("Home appended no Settle", `reopen_lost` failing, `slot_end` failing), covered by the lost/reopen path; no local Settle is added on them, to avoid a double settle.
- maps-to: SHARD-v1 §6.3 steps 1 to 6, §6.6, V5, V9; O-M2; extends the "the coordinator, its reads at v − 1 and its shares" task above.
- mutation-controls: `take_granted(..)?` returns without settling; `check_grant(..)?` returns without settling; the missing-terminal fault returns without settling; the refused `Settle` is sent `Committed`; the refused `Settle` is never submitted; the helper returns its own error in place of the cause.

## SHARD-v1 V7: the version lease and the beacon

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 3c260a2bc4 ((c) is proved as the code has it: a version at or below the old lease is complete once the stream's head reaches it, or a frame above the lease clears the floor; (b)'s resume reuses `RTDB.Multi.OwnWake`)
- files: `rust/crates/shard/src/multi/home/own.rs` (`Home::{check_lease, renew_lease, beacon, admit_own, landed_own, refused_own, lost_own, reopened_own}`, `next_lease`), `rust/crates/shard/src/multi/home.rs` (`Home::{open, take, begin_record, append_group, queue_due, in_home_log, below_lost_lease, grant_for, grant_slot_for}`, `ShardPort::completeness` for `Home`, `HomeResume::of_frames`), `rust/crates/shard/src/multi/own/own_log.rs` (`OwnLogPort`, `move_to_own`).
- obligation: (a) no version above, and no time above, the newest `VersionLease` durable in home's log goes to a shard whose stream lives in its own database; (b) a home that resumes over a log holding a lease grants nothing at or below either bound again, so V1 and the monotone `t` hold across the failover; (c) after a takeover, a moved shard counts as complete through a version at or below the old lease only once its stream holds a frame above that bound (the beacon or any later frame), so a version the old home granted and the new one never saw is a hole only then (V5); (d) the frames home owes a moved participant (§6.8) land in its own log at the versions home chose, in version order with the shard's own frames, exactly once each; (e) home's log holds no frame of a moved shard above its `Stream`.
- maps-to: SHARD-v1 V7, V5, V1, V9, §6.8, §9 "Moving a shard to stage 2"; `ShardedOrder.tla` leases.
- mutation-controls: grant a moved shard past the lease while a renewal is in flight; resume a new home at its log's last version, ignoring the lease; drop `below_lost_lease` from completeness; land a beacon at a version at or below the old lease; let home's log admit a moved shard's frame above `Stream`.

## SHARD-v1 §8 stage 2: the copied adopted tail and the merge back

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written ceef1a21ce (the copied body's codec round trip is a premise; no `rtdb-tx` unit test pins it)
- status (copied-frame round trip, coordinator 2026-12-08): written 6d74a23f03 (`roundTrip` restated for every frame `copied_frame` accepts, `copiedAccepts`: not a non-`Beacon` record with sections; `an_accepted_frame_keeps_its_shape`; control `a_record_with_sections_loses_its_record`; the b2d94c59f3 unit test bound in `shells/copied-tail.json`)
- status (copied-frame-refusal): written 29f633af90 (unblocked by 147d398445: `copiedFrameShape`, `a_copied_frame_never_drops_a_record`; the refusal and the extended round-trip test are bound in `shells/copied-tail.json`; `shells/own-wake.json` re-checked after the `copied` call fix)
- files: `rust/crates/tx/src/replay.rs` (`fold_adopted`, `adopted_frame`), `rust/crates/tx/src/log_entry.rs` (`copied_frame`, `decode_copied`), `rust/crates/shard/src/multi/own/own_log.rs` (`merge_own_into_home`, `tail_across`, `copied`, `fail_over_own`, `dispose_prepared`).
- obligation: (a) a copied `Adopted` folds exactly the giver frames at or below its `Place` that a live merge applied, at the same versions, restricted to the receiver's places, as a referenced one does (V8); (b) the tail read across home's log through `Stream` and the own log above it misses no frame of the giver's stream and repeats none; (c) the giver's database is disposed of only after the receiver's `Adopted` and the `Stream{nil}` are durable; (d) a failover takes the own database over before home's fence, so the installed end home reads is final (§6.6); (e) only a prepared database no `Stream` names is disposed of.
- maps-to: SHARD-v1 §8 steps 2 and 4, §9 split step 1 and "A shard writer dies" stage 2, §6.6, V8, V9.
- mutation-controls: fold a copied frame above the `Place`; read the own log from the giver's root frontier rather than from `Stream`; dispose before `Stream{nil}` commits; fence before the takeover; dispose of a database a `Stream` names.

## SHARD-v1 V5 stage 2: the follower's merge across logs

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written e1ff58442d (7d2884fa80 before the land rebase)
- files: `rust/crates/shard/src/multi/remote/stream_merge.rs` (`merge_streams`, `fences`, `StreamRead::complete_through`).
- obligation: (a) the merged frontier is at most the version through which every stream is complete by its own frames or a fence of its epoch (V5, V9); (b) every frame at or below the frontier and above `after` is delivered exactly once, in version order; (c) a stream out of version order, or two streams at one version, is refused, never merged (V1); (d) only a `Place` that raises a shard's epoch counts as its fence.
- maps-to: SHARD-v1 §4, V1, V5, V7 (the beacon covers the lease's void), V9.
- mutation-controls: take the frontier as the maximum rather than the minimum; count a same-epoch `Place` as a fence; deliver a frame above the frontier; merge two frames at one version.

## SHARD-v1 V5/V9 stage 2: a lost own-log append is resolved definitely

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written da7c54bd4d
- files: `rust/crates/shard/src/multi/home/own.rs` (`lost_own`, `lost_mail_own`, `resolve_lost_own`, `OwnStreams::lost_through`), `rust/crates/shard/src/multi/home.rs` (`complete_through`, `completeness`), `rust/crates/shard/src/multi/own/own_log.rs` (`OwnLogPort::recover_lost`, `reopen`, `fail_over_own`, `copied_within`, `adopt_own`).
- obligation: (a) while an append to a shard's own log whose answer was lost is unresolved, home takes the shard as complete through none of its versions (V5); (b) it is resolved only from a read of the log after a takeover that fenced every earlier seat, or after the shard's epoch fence (V9), so a frame read back landed and a frame not read back never lands; (c) a lost frame home owed that did not land is owed again, and one that landed is forwarded exactly once; (d) a copied adopted tail past `U` is refused before the receiver applies or appends anything.
- maps-to: SHARD-v1 §3, §8 merge step 2 (stage 2 copies at most U), §9 split step 1, V1, V5, V9.
- mutation-controls: resolve before the takeover; read the stream from above the highest lost version; drop the lost check from `completeness`; report a landed frame twice to `forwarded`; check `U` after `apply_tail`.

## SHARD-v1 §8/V5/V7 stage 2: the wake from own logs and the own-log trim

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 47a3319c04 (the V8 fold of a copied `Adopted` on the wake is bound in the shell, not modelled; the old lease's grants rest on `Home::open`, also bound by the V7 task)
- files: `rust/crates/shard/src/multi/sharded.rs` (`MultiDatabase::{start_shards, wake_own_shards}`, `Sharded::trim_own`), `rust/crates/shard/src/multi/writer/adoption.rs` (`ShardWriter::{replay_stream, fold_copied}`), `rust/crates/shard/src/multi/home/own.rs` (`Home::resumed_own`), `rust/crates/shard/src/multi/own/own_db.rs` (`LogShardDatabases::trim`), `rust/crates/shard/src/owner/flush.rs` (`TrimGate::trim`).
- obligation: (a) a woken own-log shard's state equals its listed root folded with its stream's frames above the root's frontier, read by version across home's log through `Stream` and its own log above, with home's global records interleaved by version (V1, V6; V8 for a copied `Adopted`); (b) the wake takes each shard database over before reading it, so no append of the old seat lands after the read; (c) the new home grants no own-log shard a version or time at or below the old lease, and takes it as complete through a version at or below the old lease only once its stream holds a frame at or above that version (the replayed head or the beacon) (V5, V7); (d) an own log is trimmed only through a root that a published root of roots lists, that covers a frame of that log (frontier above `Stream`), and below whose `through` the shard's own trim gate keeps no replay start.
- maps-to: SHARD-v1 §8 "Wake" and "Trim, stage 2", §9 stage 2, V1, V5, V6, V7, V9; `ShardedOrder.tla` leases.
- mutation-controls: replay the own log by its root's `through` rather than by version; read the stream before the takeover; skip `resumed_own` so a replayed version reads incomplete, or raise the head past the replayed frames; trim through a root not yet listed, or one at or below `Stream`; trim while the own gate's replay start is at or below the root's `through`.

## SHARD-v1 §6.2: a session write's joined read across shards in the funded-clock-range shell

- status: written 1c14cce2e2 (part (b)'s agreement of the parts holding a row is a premise of `materialization_finds_a_row_on_any_part_holding_its_table`, as the spec states it)
- pass-A-reconcile (RT-B): unaffected by 3006f24173 (all nine rules survived it). d3b8d044b9 then deleted the across-shards path: the rules "an across batch's base is home's part re-cut at the read's version", "materialization looks an entity up in the base and every other part holding its table" and "the anchor chooses only the request's place" and the shell_gate test are gone, so `RTDB.Multi.JoinedRead`'s across-shards laws (`an_across_write_seals_its_claim_at_the_read_s_version`, `materialization_finds_a_row_on_any_part_holding_its_table`, `the_anchor_never_chooses_the_claim` and their controls) now bind no live code and should be retired; the one-shard laws, `part_at` and `anchor_write` keep their rules. Not yet retired: left for a fresh batch.
- re-bound under §6.2 (RT-B): 67f2e3c84e restored the across-shards path, so nothing is retired. `shells/funded-clock-range.json` again holds "the anchor chooses only the request's place and the claim is sealed from the evidence alone" (`placed_write.rs`, `Across::anchor`), "an across batch's base is home's part re-cut at the read's version" (`SqlResolve::open_across`, `part_at(home, shards.cut)`) and "materialization looks an entity up in the base and every other part holding its table, keeping the first found" (`peers`, `entities_ever` on each peer, `or_insert`), and `shell_gate.ShellTests.test_a_session_write_s_joined_read_across_shards_seals_its_claim_at_the_read` mutates all three; `an_across_write_seals_its_claim_at_the_read_s_version`, `materialization_finds_a_row_on_any_part_holding_its_table`, `the_anchor_never_chooses_the_claim` and their controls bind live code again (JoinedRead's header re-cited in aa4e078542).
- restore-reconcile (RT-A): moot. 67f2e3c84e restored the across-shards path and the three rules and the shell_gate test (`test_a_session_write_s_joined_read_across_shards_seals_its_claim_at_the_read`), so every law of `RTDB.Multi.JoinedRead` binds live code again and none is retired. The header now cites `ClaimEvidence::basis` for the retired `claim_scope` (f8c685522d).
- files: `verification/rtdb/shells/funded-clock-range.json` (unchanged: its rules still match, but pin only the one-shard path of `rust/crates/session/src/connection/placed_write.rs` (`batch_at`), `rust/crates/session/src/node_runtime/database.rs` (`open_batch`, not the new `open_across`) and `rust/crates/resolve/src/resolver/writer_batch.rs` (`entities_ever` on the base, not on `peers`)); `rust/crates/fold-persisted/src/read.rs` (`part_at`); `verification/verus/system_time/proof.rs` and `verification/verus/temporal_admission/proof.rs` mount the same files (lane xshard3).
- obligation: (a) a session write still resolves at the one linearizable read it opened and seals its claim at that read's cut: at one shard as before, across shards through `open_across` on every part of that read, its base home's part re-cut by `part_at` at the read's version `v_r`, so `claim_scope(base.cut().basis)` is `v_r` (home wrote nothing between its part's cut and `v_r`); (b) `materialize` looks an entity up in every part holding its table and takes the first found, and the parts holding a row agree on its `_id` and locality value; (c) the request's anchor (`Across::anchor`) only chooses the shard that decides it, never the claim.
- maps-to: the shell's "the attachment seals its recorded reads at the original linearizable cut", "the placed resolver uses the supplied read and the attachment resources", "materialization uses the resolver's attachment files and budget" and "materialization binds the read footprint to the original batch cut"; widen them to pin the across-shards path too.
- mutation-controls: open an across-shards batch at a fresh read instead of the opened one; drop `part_at`, sealing the claim at home's part's own cut instead of the read's (a peer's write between the two then reads stale forever); let `part_at` accept a cut below the part's; look an entity up only in home's part; anchor at `Home` a write whose places all lie on another shard.

## A placed row is deleted at its place

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 65221fd3ea
- shard-runtime-reconcile (RT-B): d3b8d044b9 deleted `shard/src/owner/writer.rs`; the `row_places`, `home_only` and `may_gate` rules went with it, and the `deletePlacedRoute` conjunct of `a_placed_delete_goes_to_the_shard_of_its_put` and its control are retired. `retaining_places`, `effect_masks` and `writes_beyond_erasure` still bind.
- restore-reconcile (RT-A): reversed. 67f2e3c84e restored `row_places`, `home_only` and `may_gate` and their three rules in `placed-row-keys.json`, so the `deletePlacedRoute` conjunct, its control `a_delete_routed_by_id_reaches_another_shard` and the TRACE row's routing and gate clause are restored verbatim from before 00f72a28d5.
- note (RT-B): `session_ops` is in `rust/crates/resolve/src/lower.rs`, and the `ordinary_store_selection` and `ordered_effect_composition` Lean bindings are retired (inventory: input deleted at cfe4648e61); the obligation is proved in `RTDB.Writer.PlacedDelete` and bound in `shells/placed-row-keys.json`. The serde tags are positional: `Effect::DeletePlaced` is tag 8 (after `Place`, before `CensusIndex`) and `Op::DeletePlaced` tag 13 (after `ErasePlaced`), as `transact/encoding.rs` `a_placed_delete_takes_the_next_tags_and_round_trips` pins, not the 11 and 28 above; the round-trip is left to that test.
- files: `rust/crates/tx/src/transact.rs` (`Op::DeletePlaced`, `ResolvedTransact::{retaining_places, written_rows, writes_beyond_erasure}`), `rust/crates/tx/src/transact/db_writer.rs` (`Effect::DeletePlaced`, its `stage_over` arm), `rust/crates/tx/src/transact/candidate.rs` (`key_placed_delete`, `delete_at`, the `Op::Delete` and `Op::DeletePlaced` arms), `rust/crates/tx/src/transact/session_ops.rs` (`session_ops`), `rust/crates/tx/src/log_entry.rs` (`effect_masks`), `rust/crates/fold-persisted/src/live/transaction.rs` (`TransactionBuffer::delete_iid`), `rust/crates/shard/src/owner/writer.rs` (`row_places`, `home_only`, `may_gate`), `rust/crates/tx/src/transact/funding/appointment.rs` (`check_ops`, mounted by `verification/verus/system_time/proof.rs`), and the `ordinary_store_selection` and `ordered_effect_composition` Lean bindings, whose anchors the change kept. Log format: `Effect::DeletePlaced` takes serde tag 11 and `Op::DeletePlaced` tag 28, after every earlier tag (lane move).
- obligation: for every row of a table placed by a column other than `_id`, the iid a delete stages (`Effect::DeletePlaced`) is the iid its put staged (`TransactionBuffer::row_iid` over the put's cells), whether the delete names the row's locality value (`Op::DeletePlaced`) or follows a put of the same request (`Op::Delete` after `key_placed`); an `Op::Delete` by `_id` alone of such a row that no earlier write of the decision keyed is refused `rtdb.place/locality`; a home table's or a table placed by id's delete still stages `Effect::Delete`, so a request deleting no column-placed row encodes, stages and replays exactly as before (N = 1); a placed delete is a row write that never masks and never gates a grant (V6); and a share split by `retaining_places` keeps a placed delete on the shard owning its iid's prefix.
- maps-to: SHARD-v1 §7 (iid row), §6.1 (participants from the rows written), V6, §11 F5.
- mutation-controls: stage a placed delete as `Effect::Delete` by `_id` (must refuse at staging); key `Op::DeletePlaced` at the home iid of its `_id`; classify `Effect::DeletePlaced` as masking (a suspended database must then admit it); route a placed delete by its `_id`'s place in `row_places`; let an unkeyed `Op::Delete` by `_id` of a column-placed row stage.

## A placed row moves as a delete at its old place and a put at its new one

- status: written 1d9e33e1ce
- note (RT-B): the staging order is bound at `stage_put` (moves' deletes, then puts) and `assemble_since` keeps the buffer's append order (`owned_event_batch` builds rows "in the same row order as the events"), so `session_ops` lowers the move as a `DeletePlaced` then a `Put`, the order `note_keyed` admits; that order through `table_events` is relied on, not bound. The delete's valid interval is bound to the `_valid_from`/`_valid_to` columns `stage_put_with_iids` reads on its row path; its `mutation_put_batch` fast path is not bound here.
- files: `rust/crates/tx/src/transact/db_writer.rs` (`Reads::note_keyed`, `PlacedWrite`, `PlacedRow`, `vacated_iid`), `rust/crates/tx/src/transact/candidate.rs` (`key_placed`, `key_placed_delete`, `count`), `rust/crates/resolve/src/resolver/mutation_encoding.rs` (`stage_put`, `stage_moves`), `rust/crates/resolve/src/resolver/transaction_sql/sql_argument_table.rs` (`try_argument_table`), `rust/crates/resolve/src/resolver/transaction_sql.rs` (`execute_lowered`), `rust/crates/resolve/src/lower/dml.rs` (`RowKind::Put { read_at }`, `update_put`, `put_columns`) (ex-lower: the `PREVIOUS_IID` column-name contract became the typed `read_at` field).
- obligation: within one decision a row of a column-placed table is keyed at one iid, except that a put at a new iid is admitted once, only after a delete at its keyed iid, and the row then lies at the new iid with the old one vacated; any other second iid is refused `rtdb.place/locality`; an UPDATE whose new locality value keys a row at an iid other than the one it was read at stages a delete at the old iid over the update's valid interval before its put; the decision's tallies count the vacated place's row as present before and absent after; an insert, an update keeping its locality value, and any write to a home table or a table placed by `_id` stage exactly as before (N = 1).
- maps-to: SHARD-v1 §7 (iid row; the spec is silent on a row's identity across a move, so a move is a delete plus an insert of a new iid), §6.1 (participants from the rows written), V6.
- mutation-controls: admit a put at a new iid without a prior delete (two live rows); admit a second move in one decision; stage the move's put before its delete; drop `stage_moves` (the old row stays live); count the vacated row as absent before the move.

## A move of a placed row across shards is one cross-shard transaction

- status: written 5f2c633c5a (un-mooted at 67f2e3c84e, which restored `placed_route.rs` and `shard/src/**`; formerly retired with d3b8d044b9). Proved in `RTDB.Writer.PlacedCrossMove`, bound in `shells/placed-row-keys.json`. The all-or-nothing clause and the concurrent-serialisation clause are stated premises, not discharged: §6.3 ("the coordinator, its reads at v − 1 and its shares", "a lost or refused cross-shard ending") and §13 A4 (`claim_cut` across shards) are still todo, and §6.2 (`RTDB.Multi.JoinedRead`) gives only that a claim sealed at its read's version fails on a later write touching it, which `a_write_read_before_the_move_is_refused` reuses.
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
- files: `rust/crates/format/src/log_record/restore.rs` (`restore_cap_time_micros`), `rust/crates/log/src/frame_header.rs` (`RestoredControlFields::{valid, encode_canonical, decode_canonical}`, `RestoredRecordOpening::{from_plaintext, digest, verifies, verify_plaintext, encode, decode}`, `restore_open_salt`, `restore_digest`, `restore_digest_from_plaintext`, `FrameHeader::{encode, decode}` v5 `HEADER_RESTORE`), `rust/crates/log/src/sealed_frame.rs` (`SealedRestore::verify`), `rust/crates/unit-store/src/record_payload.rs` (`RecordPayload::{restore_open_salt, restore_digest, restored_opening, opening_with_restore}`), `rust/crates/tx/src/log_entry.rs` (`restored_control_fields`, `agrees_with_header`), `rust/crates/writer/src/record_protection.rs` (`LogRecordProtection::{open_payload, seal, puncture}`), `rust/crates/reclaim/src/collection/placed.rs` (`ReplicaFrame::is_restore`, `Clip::excludes_from_puncture`), `rust/crates/writer/src/multi/cut_evidence.rs` (`puncture_segment_records`), `rust/crates/adapter-server/src/protocol/seal_evidence.rs` (`verify_restored_opening`, `verify_sealed_restore`), `rust/crates/adapter-server/src/protocol/verbs/directory.rs` (`head_last_restore`) (lane moved-restore-opening, RESTORE-OPEN-v2).
- obligation: a verified opening `(salt_r, canonical(marker, cap, previous_marker, restore_time))` determines the four control fields uniquely through `FrameHeader.restore_digest` -> `header_leaf` -> `commit` -> `plain_root` -> the Exact `BatchSeal` at `marker`; `canonical(4)` is closed (no extra or trailing bytes accepted at encode or verify); a key-holding reader or replay recomputes `restore_digest` from the decrypted entry and faults the writer (`rtdb.log/plain-commitment`) on mismatch; `restore_time` equals the single shared `restore_cap_time_micros` function already public in `Heads`; `Restored` control records are excluded from segment puncture.
- maps-to: `allium/rtdb-multi.allium` restore cut evidence; `dev/doc/bounded-writer-cutover.md` FORMAT 226; `verification/rtdb/shells/frame-commitment.json`.
- mutation-controls: an extra-byte plaintext accepted at encode (`restore_digest_from_plaintext`) or verify (`decode_canonical` / `verify_restored_opening`); skipping `restore_digest` recomputation in `agrees_with_header` / `open_payload`; puncturing a `Restored` control record in `puncture_segment_records` / `puncture_frame`; keying the puncture exemption on `header.restore_digest.is_some()` alone instead of the decoded `Record::Restored` kind in `LogRecordProtection::puncture`, `SegmentLog::puncture_frame`, or `puncture_segment_records`.

## RESTORE-CHAIN: authenticated restore chain walk to birth or RestorableFloor

- status: written d3244e7ae5 (against 374e2d8db9; the first control, an entry accepted after a birth-terminated link, is now refused by the unmodified verifier: `an_entry_after_a_birth_terminated_link_is_refused`)
- files: `rust/crates/cell/src/seal_history.rs` (`SealHistory::restore_chain`, `ChainEnd`, `RestoreChainPage`), `rust/crates/cell/src/head_access.rs` (`HeadAccess::restore_chain`), `rust/crates/adapter-server/src/cell/heads/route/seal_history.rs` (`BoundHeads::restore_chain_page`), `rust/crates/adapter-server/src/protocol/seal_evidence.rs` (`verify_restore_chain_page`, `verify_restorable_floor`), `rust/crates/adapter-server/src/protocol/verbs/directory.rs` (`restore_chain_request`, `restore_chain_reply`) (lane moved-restore-opening, RESTORE-OPEN-v2).
- obligation: each link's `previous_marker` equals its predecessor's `marker_position`; the walk ends either at `Birth` (oldest link has `previous_marker == None`) or at `Floor` carrying valid authenticated `RestorableFloor` evidence whose floor lies strictly above the retired predecessor marker, never silent truncation; `restore_chain` and `last_restore` enforce exactly `HeadEvidence` read authorization.
- maps-to: `allium/rtdb-multi.allium` restore chain and restorable floor; `rust/proto/rtdb.adapter.v1.proto` `RestoreChainPage`.
- mutation-controls: a chain skipping a link (`newer.previous_marker != Some(older.marker_position)` accepted); a `Floor` end without valid `RestorableFloor` evidence (or with `floor.cut.position <= stopped_at`); a `Birth` end accepted when `previous_marker` is `Some(_)`.
- question: (RT-B 2026-12-07) the obligation is false of the client verifier as written. `verify_restore_chain_page` (`adapter-server/src/protocol/seal_evidence.rs`) checks a link only `if let Some(expected) = expected_marker`, and sets `expected_marker = fields.previous_marker` after each entry. Once an entry with `previous_marker == None` (the oldest restore) has been accepted, `expected_marker` is `None` again, so any further authenticated `SealedRestore` of the same database is accepted unchecked. Counterexample: `from_marker = None`, entries `[A{marker 5, previous None}, B{marker 9, previous None}]`, end `Birth`: A passes (first entry), B passes unchecked (expected is `None` after A), and `Birth` passes (expected is `None` after B), although `A.previous_marker != Some(B.marker_position)`. This is the first mutation control ("a chain skipping a link accepted") holding of unmutated code. Suggested fix before the proof: refuse any entry after one whose `previous_marker` is `None` (e.g. track `expected: Option<Option<u64>>`, with the outer `None` only before the first entry when `from_marker` is `None`), so the page is a chain ending in `Birth` only at its last entry. The server walk (`SealHistory::restore_chain`) already stops at `previous_marker == None`. Released the claim.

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

- In `verification/verus/fold/proof.rs`, replace the mounts for `admission_bounds`, `cursor_decision` and `intake` with a mount of the pure section-routing and snapshot-restore decisions once Pass P extracts their proof kernel.
- In `verification/verus/fold/area.json`, replace the `proof::admission_bounds::*`, `proof::cursor_decision::*` and `proof::intake::*` required-function bindings and their mutation controls with section-fold controls for whole-entry refusal, unique family ownership and complete snapshots.
- In `verification/verus/codec/proof.rs` and `verification/verus/codec/area.json`, replace the `supported_codec` mount and required-function binding with the owner schema readability decision.
- The former `fold` oracle fixture belongs to the historical registration at `b4033d9565fb016431455682a23aba12fb63d3f5`.
- The current `intake::Watermarks` data remains a catalog metadata dependency until `Head<R>` snapshots replace that image.

## Pass C — control-plane models and retirement (I13-78, I13-79, I13-80, I13-91)

- status: split (coordinator ruling 2026-12-07): one task per numbered item below, C1–C5. The original task text is kept here; each item carries its share of the files, obligation and mutation controls.
- files: `rust/crates/cell/src/standing.rs` (`Standing::step`), `rust/crates/writer/src/due.rs` (`ReportPosition`, `DueSet::apply_report`, `Release::join`, `derive`), `rust/crates/cell/src/lifecycle/desk.rs` (`LifecycleDesk::admit`), `rust/crates/cell/src/lifecycle/acts.rs` (`SealPlan`, `LifecycleActs::execute_seal_plan`, `suspend`, `resume`), `rust/crates/cell/src/due_runner.rs` (`report_due`, `DueRunner::{fire_purpose, fire_work, record_failure}`), `rust/crates/cell/src/membership/{agent,pool}.rs` (`MembershipAgent::renew_once`, `PoolMembership`), `rust/crates/cell/src/pool_feed.rs` (`FeedPosition`, `classify_head`, `PoolFeed`, `FeedSubscription`) (lane cx-control).
- retire (Pass P / proof lanes): delete `RTDBTakeover` (and its composition into `RTDB.tla`), `RTDBTakeoverReceipts`, `ActiveLogletReadIndex`, `ForkPublication`, `HostedForkStage`, lease parts of `RTDBDeletion`, and `RTDBGatewayPaths`. Each model is deleted in the commit of the C item whose Lean laws replace it.
- maps-to: `allium/rtdb-multi.allium` (`ControlPlaneStandingAndDue`), `passes/C-control-plane/RECONCILED.md` §5, `DEVIATIONS.md` Amendments 6, 7, 8, 11.
- format (coordinator ruling 2026-12-07):
  - **Model layer:** Lean only. Each model is hand-written Lean `Laws`, plus negative controls written as ablation theorems over guard-ablated steps. They go in the existing `verification/rtdb/RTDB/` tree under `RTDB.Cell`, `RTDB.Lifecycle`, `RTDB.Due` or `RTDB.PoolFeed`.
  - **Code claims:** Verus contracts on the rtdb-cell functions that cx-control landed.
  - **Not used:** TLA+, mCRL2, Apalache and SMT. "Retiring RTDBTakeover" means deleting that TLA composition in the commit that lands its replacing Lean laws.
  - **Design sources:**
    - /Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/C-control-plane/RECONCILED.md, including the cross-pass amendments at its end;
    - /Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/P-specs-and-verification/RECONCILED.md, items 3–5;
    - /Users/sachaichbiah/code/tension-redesign/holistic-rtdb/implementation/DEVIATIONS.md, items 6, 7, 8 and 11.
- question (resolved by the format and design-source notes above): (RT-B 2026-12-07) the target format and the RECONCILED.md/DEVIATIONS.md sources were not named in the repo.

## Pass C1 — `Standing::step`

- status: written f0ea10658f (Lean laws, ablation controls and `shells/standing.json`; RTDBTakeover not retired, see question)
- C1-lifecycle-acts: written adb43abee0 (source 2b351218a1 resume, a49d53c14d suspend; `RTDB.Cell.StandingActs`: the landed park's seat released before the exact report and hygiene, a resume retiring through the suspension's writer epoch and serving only after its successor's seat lands; three controls; the shell rules and mutants are the source commits' in `shells/standing.json`)
- split from: Pass C (coordinator ruling 2026-12-07); format and design sources under Pass C.
- files: `rust/crates/cell/src/standing.rs` (`Standing::step`), `rust/crates/cell/src/lifecycle/acts.rs` (`suspend`, `resume`) (lane cx-control).
- obligation: `Standing::step` totality over `Live`, total refusal on `Ended`, quarantine blocking terminal seals, and Amendment 8 suspension invariants (no idle seat while `Suspended`, floor raises and pool moves preserving `SuspensionId`, `expected_head` CAS returning `(current_head, current_version, suspension_identity)` on mismatch).
- maps-to: `allium/rtdb-multi.allium` (`ControlPlaneStandingAndDue`), `passes/C-control-plane/RECONCILED.md` §5, `DEVIATIONS.md` Amendments 6, 7, 8, 11.
- mutation-controls: allow an event after `Standing::Ended`.
- retire: Retire `RTDBTakeover` (and its composition into `RTDB.tla`) and `RTDBTakeoverReceipts` in the commit that lands these laws, unless another C item replaces them.
- ruling: retirement moves to a new task, Pass C6 (Lean laws for writer takeover replacing `RTDBTakeover` and `RTDBTakeoverReceipts`; that commit deletes the TLA modules).
- ruling: defects routed (resume: retire_through = suspension writer_epoch, successor = writer_epoch+1, complete after the successor is seated; suspend: release the tenancy once the park seal has landed, retry report and hygiene separately).

## Pass C2 — `SealPlan`, `ReportPosition` and the due set

- status: written d297717f68 (Lean laws, ablation controls and `shells/due-report.json`; "fire once" assumes a `Done` item leaves the stored set, which `records` owns and the shell does not bind)
- split from: Pass C (coordinator ruling 2026-12-07); format and design sources under Pass C.
- files: `rust/crates/writer/src/due.rs` (`ReportPosition`, `DueSet::apply_report`, `Release::join`, `derive`), `rust/crates/cell/src/lifecycle/acts.rs` (`SealPlan`, `LifecycleActs::execute_seal_plan`), `rust/crates/cell/src/due_runner.rs` (`report_due`, `DueRunner::{fire_purpose, fire_work, record_failure}`) (lane cx-control).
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
- files: `rust/crates/cell/src/pool_feed.rs` (`FeedPosition`, `classify_head`, `PoolFeed`, `FeedSubscription`) (lane cx-control).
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
  - `StampsIncreasing`, `StartIndependentOfRecordedStamp` (stamp carry, fence on last stamp): bound to `tx/src/time.rs` `assign`, which steps past the predecessor instead of waiting: Verus `system_time` `a_witnessed_time_is_the_least_time_at_the_witness_and_after_the_predecessor`, `a_witness_behind_the_speculative_predecessor_steps_one_past_it`, `shells/witnessed-assignment.json` (Pass E-assign).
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
- files: `rust/crates/log/src/time.rs` (`KeeperTime::bounded`, `Witnessed`), `rust/crates/tx/src/time.rs` (`assign`), `rust/crates/tx/src/transact/pipeline.rs` (`assign_witnessed_time`), `rust/crates/writer/src/multi.rs` (`Speculation::grant_witnessed`, `Speculation::took`), and `rust/crates/writer/src/multi/writer.rs` (`WriteView::retry_receipt`, `WriteView::write_witness`, `Writes::decide_one`, `Writes::decide_group`).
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
- files: `rust/crates/log/src/time.rs` (`KeeperTime::bounded`, `Witnessed`), `rust/crates/tx/src/time.rs` (`assign`), `rust/crates/tx/src/decide.rs` (`check_not_before`, `window_pending`, `Dispatched::NotYet`, `dispatch_request`), `rust/crates/tx/src/transact/decide.rs` (`decide_request`), `rust/crates/writer/src/speculation.rs` (`SpeculativeHead::decide_kernel`, `SpeculativeHead::stage_decided`, `SpeculativeHead::assign_witnessed_time`), `rust/crates/writer/src/multi.rs` (`Speculation::grant_witnessed`, `Speculation::grant_witnessed_timed`, `Speculation::took`), and `rust/crates/writer/src/multi/writer.rs` (`WriteView::retry_receipt`, `WriteView::write_witness`, `Writes::decide_one`, `Writes::decide_group`, `plan`).
- binding update: In `verification/verus/temporal_admission/proof.rs`, extend `CORRESPONDENCE` after the `transact/state.rs` entry with `../../../rust/crates/tx/src/time.rs`, `../../../rust/crates/tx/src/decide.rs`, `../../../rust/crates/writer/src/speculation.rs`, and `../../../rust/crates/writer/src/multi/writer.rs` when the window law is connected to the installed writer.
- obligation: If `lo < not_before`, an unseen retry key returns `NotYet { retry_after }` (`rtdb/window-pending`, category `Busy`, `retry_after = not_before - lo`) and changes neither the append position nor the durable receipt ledger (`stage_decided` accepts only `Decided`). Once `lo >= not_before`, commit assigns `t >= hi >= lo >= not_before`. A matching durable receipt bypasses the window check and a different body conflicts only after the original is durable.
- maps-to: Pass E §3.2 and §3.3, X1, X1f, `dev/doc/tx.allium`.
- mutation-controls: Use the writer wall clock for `not_before`; use `hi` to open a lower window end; take a log position for `window-pending`; check the window before a durable receipt.
- ruling: defect; routed to source (judge not_before on the keeper-witnessed lo, as decide_request does). Follow-up proof binds the fixed paths. (Stage-1 shard writer at N > 1; the workload path is closed by deletion.)
- note: (RT-B 2026-12-07) out of scope by design and not bound: funded and appointment writes skip the window check in `decide_request` and book a decision-clock reading `≥ not_before` (`transact/funding.rs`); adapter submissions resolve before the window check and judge their `HistoryWindow` on the assigned time (`adapter_request.rs`). An empty window (`not_before ≥ before`) skips `NotYet` and is refused terminally as `rtdb/invalid-window` by `decide_ops`; it never commits.
- ruling (rtdb-ae): E:243 universal, no exemptions. Adapter Submit satisfies it on assigned time t: within: HistoryWindow against t, Outside(Early|Late) terminal and receipted, commit requires t ≥ not_before. Funded, appointment and decision-clock writes and the managed-workload path are deleted under pass A items 7/85/86, not exempted. (Source: `passes/E-write-admission/RECONCILED.md`, "Cross-pass amendment: scope of the window law, E:243".)

## RTDB.Erase.ReverseBirth — two-phase leaf birth-reference release

- status: written 8920e30e6b
- files: `rust/crates/reclaim/src/collection.rs` (`BirthReleaseCheck`, `BirthReleaseCheck::ready`, `kept_covered_by_birth`), `rust/crates/erasure/src/passes/collection.rs` (`Reclamation::collect_disposal`, `Reclamation::certified_leaf_birth_release`), `verification/rtdb/shells/reverse-birth.json`, `verification/rtdb/shell_gate.py`.
- obligation: Keep `BranchWalk::follow` and `reach` (`BirthPages::Protect`) unchanged so birth index pages stay protected throughout phase one (`settle_records`, `collect_orphans`, `sweep_disposed`) and no later step can observe `missing-object`. Model phase two of a disposed fork leaf: `BirthReleaseCheck::ready` holds iff `certified_disposal && !has_lineage_holds && !has_pending_registry && has_incoming_birth`; before sweeping a disposed leaf whose own retirement records still have pending entries, re-settle its records under certified disposal and prove `kept_covered_by_birth(edges, birth, kept)` holds for every still-stored object (and erasure successor) remaining in its pending retirement records — i.e., each is either a protected index page of `birth` (`protects_page`) or reachable through `birth` (`shares`), so every solely-child-created object is deleted and punctured in phase one and every physically shared object stays referenced by any remaining reader or the birth owner once `forget_ended` releases the child's incoming birth reference.
- maps-to: `verification/rtdb/RTDB/Erase/ReverseBirth.lean`; `verification/rtdb/shells/reverse-birth.json`.
- mutation-controls: Drop `certified_disposal`, `!has_lineage_holds`, `!has_pending_registry`, or `has_incoming_birth` in `BirthReleaseCheck::ready`; skip `edges.shares(birth, &wanted)` in `kept_covered_by_birth`; bypass `certified_leaf_birth_release` in `collect_disposal` or hardcode `Ok(true)` instead of `kept_covered_by_birth` (all enforced by `test_two_phase_leaf_birth_release_guards_pending_disposal` in `verification/rtdb/shell_gate.py`).

## SHARD-v1 stage 2: an aligned replay turns multiplexed at the first multiplexed frame

- status: written 27967bad40 (the Lean model covers the stream index; the fold-digest equality of a published root rests on the shell-bound fold paths, as for V6 global stamping)
- files: `rust/crates/tx/src/replay.rs` (`Committed::read_multiplexed_if_sharded`, `Committed::begin_multiplexed`, `multiplexes`, `Committed::apply`, `Committed::from_cold`, `Committed::open`), `rust/crates/shard/src/multi/home.rs` (`ships_to_shards`, `TimedGlobals::step`), `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::apply_global`), `rust/crates/shard/src/multi/topology.rs` (`global_records`).
- obligation: a home-scope replay that opened aligned (a root of one stream, or a follower's or writer's prefix from before the database ran shards) and meets another stream's frame, a cross-shard record or a `Prepare`, `Stream` or `VersionLease` records every applied frame on home's stream at the version the aligned offset gave it, then folds exactly as a replay opened multiplexed on the same log would; a root of roots, or a placement naming an own stream, opens multiplexed. Every shard writer, home's included, folds `Prepare`, `Stream` and `VersionLease` at their versions, so the fold digest of a root it publishes equals the one a replay of the log rebuilds. At N = 1 no frame triggers the switch.
- maps-to: SHARD-v1 §8 (root of roots), §9 (stage 2 records), §13 A5, V1, V7; `verification/rtdb/shells/inherited-restore.json` mounts `replay.rs`.
- mutation-controls: skip `begin_multiplexed` and refuse the record as at N = 1; seed home's stream index with nothing; drop `VersionLease` or `Prepare` from `ships_to_shards`; fold only `Stream` in `apply_global`.

## SHARD-v1 V6: global records stamped at home's version on every shard

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written c2d52a6f01
- files: `rust/crates/fold-persisted/src/meta/fold_meta.rs` (`FoldMeta::apply_global`, `FoldMeta::lookup_basis`, `FoldMeta::table`), `rust/crates/fold-persisted/src/meta/fold_meta/view.rs` (`definition`, `tables`, `custody_placements`), `rust/crates/fold-persisted/src/meta/fold_meta/custody.rs` (`custody_inventory`), `rust/crates/fold-persisted/src/history/restore.rs` (`restored_global_replica`), `rust/crates/fold-persisted/src/head.rs` (`HeadState::restored_shard`), `rust/crates/fold-persisted/src/read.rs`, `rust/crates/tx/src/transact/state.rs` and `rust/crates/writer/src/speculation.rs` (`fold_global`), `rust/crates/tx/src/replay.rs` (`Committed::fold_global`, `fold_global_effects`), `rust/crates/shard/src/owner/reads/exact.rs` (`fold_global`, `fold_table_free_meta`), `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::apply_global`).
- obligation: On a shard other than home, every effect of home's global record at `vg` (definition, catalog change, custody group creation and revocation, a replica restore's catalog change) carries the basis `(db, vg)` and home's time, never the shard's own head, and the shard's own cut is unchanged by the fold. Every positional metadata lookup at the head reads every folded global record (`lookup_basis(head) = ⊤`); one at any other basis `b` reads exactly the effects stamped at or below `b`. Hence a basis home issued compares with the shard's `defined_at`, `changed_catalog`, `custody_revocations` and `latest_custody_revocation` as with home's. A replica restore takes custody back to home's `(position, cap)`, unclamped by the shard's head. At N = 1 `apply_global(e, head.position, head.time) = apply(e)` byte for byte and `lookup_basis` is the identity on every stamp home holds (all at or below its head).
- maps-to: SHARD-v1 V6, §8 "Restore", §13 A4; claim-basis v2 review counterexample 1.
- mutation-controls: stamp `apply_global` at the shard's own head (the regression); map every basis at or above the head to ⊤ instead of the head alone (an exact read between the head and `vg` sees a later definition); clamp the replica restore's position to the shard's head; skip `lookup_basis` in `FoldMeta::table` or `FoldMetaView::tables` (the head misses a definition above its cut). Tests: `meta::fold_meta::tests::{a_global_record_is_stamped_at_home_s_version_and_seen_at_the_shard_s_head, a_global_record_at_the_head_s_cut_folds_as_home_folds_it, an_idle_shard_restores_its_global_replica_to_home_s_cut}`, writer `multi::shard::tests::exact::each_fold_path_stamps_home_s_global_records_at_home_s_versions`.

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

## SHARD-v1 §13 A4: claim_cut validates a claim basis across shards at v - 1 and refuses undone cuts

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 249f5d2f33 (with the cross-move premise half (b))
- coordinator ruling (2026-12-08, for the placed cross-shard move's premise): also prove (b) a write deciding on a moved row's NEW place's shard sees the old place only through the cross-shard read at `v - 1`, so `claim_cut`'s clause (c) (with `split_keys` fanning the claim's keys to the old place's shard) covers the old place's share; then add a follow-up under "A move of a placed row across shards is one cross-shard transaction" discharging that half of its concurrency premise.
- files: `rust/crates/fold-persisted/src/persisted/read_set.rs` (`ReadKey::CutTime`, `ReadSet::{read_across, across, adopt, cut_time}`, `prefetch`), `rust/crates/tx/src/transact/db_writer.rs` (`Reads::{across, cut_time}`), `rust/crates/tx/src/transact/decide.rs` (`claim_unchanged`), `rust/crates/tx/src/transact/state.rs` (`claim_cut`, `exact`), `rust/crates/shard/src/owner/writer/cross.rs` (`split_keys`, `resolve_across`), `verification/rtdb/shells/funded-clock-range.json`, `verification/rtdb/shell_gate.py`.
- obligation: In `claim_cut(meta, reads, head, basis)`: (a) for any basis of this database id, `meta.check_not_undone(basis.position())` runs first, so any basis inside an in-place restore's undone interval `(position, at)` is refused `CUT_UNDONE` on every shard (home, busy non-home, idle replica-restored non-home) and at N = 1; (b) without cross-shard reads (`reads.across() == None`) or for a foreign database id (`basis.database_id() != head.basis.database_id()`), `claim_cut` delegates to `exact(reads, head, basis)`, preserving N = 1 and refusing any basis above `head` or of another database with `rtdb/unknown-basis`; (c) when a decision at `v` read every shard complete through `below = v - 1` (`reads.across() == Some(below)`), any basis of this database at `basis.position() > below` is refused `rtdb/unknown-basis`, and any basis at `basis.position() <= below` takes the newest batch time at or below `basis.position()` across every shard (`ReadKey::CutTime` fanned out by `split_keys` to every shard and merged by `max` in `ReadSet::adopt`), with `position == 0` mapping to `Timestamp::MIN` and a missing retained time refused `rtdb/unknown-basis`. Together with V6 home-version global stamping (`fdd0923f23`) and idle-shard restore recording (`ea0b28878b`), a claim at home's head validated on another shard fails on any post-basis row write, redeclaration, or catalog change and is refused `CUT_UNDONE` on any undone basis.
- maps-to: SHARD-v1 §4, §6.2, §13 A4, V1, V5, V6; `verification/rtdb/shells/funded-clock-range.json` (`decide.rs`, `state.rs`).
- mutation-controls: skip `check_not_undone` in `claim_cut`; drop the `basis.database_id() == head.basis.database_id()` filter on `reads.across()` (accepts a basis from an unrelated shard/database); drop or weaken `basis.position() > below` (accepts a position above `v - 1`); take `head.system_time` instead of `reads.cut_time(basis.position())`; fall back to `Timestamp::MIN` when `position != 0` has no retained batch time (all enforced in `verification/rtdb/shell_gate.py::ShellTests::test_placed_claim_checks_point_erasure_valid_boundaries_and_compound_ranges`). Tests: `tx::transact::tests::a_claim_basis_above_the_head_needs_reads_across_shards_below_the_decision`, `writer::multi::shard::tests::executor::{a_claim_basis_above_the_deciding_shard_s_head_is_exact_below_the_decision, a_global_change_after_a_claim_s_basis_fails_the_claim_on_another_shard, a_claim_basis_a_restore_undid_is_refused_on_another_shard}`.

- SHARD-v1: home folds the keeper witnesses of its whole log
- status: written a51f437888 (with the aligned-switch witness-law follow-up)
- files: `rust/crates/tx/src/replay.rs` (the `Witnessed` fold under `FoldScope::Home`), `rust/crates/shard/src/owner/writer.rs`, `rust/crates/shard/src/catalog_flush.rs`, `rust/crates/shard/src/owner/home/log.rs`, `rust/crates/shard/src/multi/home.rs`
- obligation: home's writer and a `FoldScope::Home` replay fold the same `witnessed_lo` over every frame of home's log, from every stream, before and after `multiplexed_from`; a root of roots names the fold metadata after the witnesses its group's first frame carries; a `FoldScope::Shard` replay and a non-home writer fold none.
- maps-to: SHARD-v1 §0, §8 (root of roots), V1; supersedes the `multiplexed_from` witness clause of the aligned-replay task above.
- mutation-controls: fold the witnesses only below `multiplexed_from`; fold them under `FoldScope::Shard`; omit `pending_witness` from the root group's meta.
- aligned-switch stage-2 witness fold: pending law (not yet built)
- status: blocked: not built (pending law; at 8c1018dd32 `tx/src/replay.rs` folds `FoldMetaEffect::Witnessed` only under `FoldScope::Home` and no own-log shard writer in `shard/src/multi/own/own_log.rs` folds its own log's witnesses; the law is written when both fold them)
- files: `verification/rtdb/shells/aligned-switch.json`, `rust/crates/tx/src/replay.rs`, `rust/crates/shard/src/multi/own/own_log.rs`
- obligation: in stage 2 each own-log shard's writer folds the keeper witnesses of its own log into its fold metadata and its replay folds the same; home folds only its own log's. Not built: an own-log shard writer folds none, and its replay (`FoldScope::Shard`) folds none, which agree. No rule binds it yet; a rule is written when it is built.
- maps-to: SHARD-v1 §0, §9 (stage 2)
- mutation-controls: (none until built)

- SHARD-v1: a shard's write judges not_before on the keepers' witnessed lower bound (Pass E-window at N > 1)
- status: written e7102cf320 (home's grant bound from a fresh keeper round, in `RTDB.Writer.Window` and `shells/window-pending.json`; the shard-writer judgement is 5c7360714e's and the non-home no-witness-fold clause a51f437888's)
- files: `rust/crates/shard/src/owner/writer.rs`, `rust/crates/shard/src/owner/writer/cross.rs`, `rust/crates/shard/src/multi/home.rs`, `rust/crates/shard/src/owner/home/log.rs`, `rust/crates/shard/src/owner/port.rs`
- obligation: a write with a `not_before` decided by a shard writer commits only when the keeper-witnessed lower bound of its grant's round is at or above `not_before`, never on the shard's own clock; below it the decision is `NotYet` with no frame and no receipt, as `decide_request` does on a single writer; a shard writer other than home folds no witness into its fold metadata.
- maps-to: Pass E-window (RECONCILED.md E:243), SHARD-v1 §5
- mutation-controls: decide `not_before` at the shard's clock; carry the grant's `commit_ts` as the bound; take the bound from a non-fresh round.

## SHARD-v1 F6: a shard's flush publishes its root only when its image is complete

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 227001e379 (proved in `RTDB.Repr.ShardFlush`, composed with `RTDB.Repr.ShardImage`; the ordering law and four mutants added to `shells/shard-image.json`; see the question)
- question: (RT-B 2026-12-08) the union theorem takes every listed root complete against its own frontier, home's included, but home's root in the shard runtime is published by `CatalogFlush::flush_home` (through `publish_roots`), which judges no `image_complete` before `write_root`: only `flush_shard` and the single-writer `multi/flush.rs` paths (publish, park; `shells/image-frontier.json`) do. Is home's image complete against its beacon by construction (its flush writes every staged allocation, `self.write(&head, &head.with_staged_allocations()?)`, and the group holds the log to itself), or should `flush_home` judge `image_complete(beacon)` and fail Busy as `flush_shard` does? `RTDB.Repr.ShardFlush.an_exact_read_across_published_roots_sees_every_version_at_or_below_it` states home's completeness as the premise that each listed root was published by a flush that judged it. Not weakened.
- ruling: defect. flush_home checks image_complete(beacon) and fails Busy as flush_shard does; routed to SHARD.
- F6-home-flush: unblocked by 2de839ddcb (`flush_home` judges `image_complete(beacon)` and fails Busy inside the group); bound in `shells/root-sketches.json`'s group rule only by its order; written 6bb6f5c58e (RT-B: `flushHome` in `RTDB.Repr.ShardFlush`, the union theorem now discharges home's root too; two mutants added to `shells/shard-image.json`'s home rule; that the entry's frontier `bound.through - 1` is the beacon is read off the code)
- ruling: (coordinator 2026-12-08) AGREED: F6-home-flush is unblocked by 2de839ddcb. ShardFlush discharges completeness for home's root too.
- note: (superseded by 6bb6f5c58e) until then, ShardFlush's discharge of the completeness premise covered shard roots only.
- files: `rust/crates/shard/src/catalog_flush.rs` (`flush_shard`), `verification/rtdb/shells/shard-image.json`
- obligation: `flush_shard` writes and returns a `ShardRoot` only if `catalog.image_complete(frontier)` holds for the catalog it writes, as home's `publish_catalog` and park do; otherwise it fails `rtdb/shard-image-incomplete` (Busy) before any root is written, leaving the shard's head unchanged. So the union theorem for exact reads across shard roots may assume every listed shard root's image complete.
- maps-to: SHARD-v1 §0, exact reads across shard roots; `image_complete` (FL-3(a)).
- mutation-controls: drop the `image_complete` check in `flush_shard` (enforced in `verification/rtdb/shell_gate.py::ShellTests::test_an_exact_read_takes_each_shard_root_complete_against_its_frontier`); check against `Version(through.0)` rather than `frontier`.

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

- Pass K: generalize `rank_cutoff` in `rtdb-query-operators::sort` to `OrderBound`
- status: written eef038b82c (source 017cb39174: the extraction to `sort/bound_cutoff.rs` with its Verus area `verification/verus/bound_cutoff`, the dead `rank_cutoff` retired; eef038b82c links it to `RTDB.Query.RankCutoff`, see "Pass K: link `bound_cutoff`" below)
- files: `rust/crates/query-operators/src/sort/rank_cutoff.rs`, `rust/crates/query-operators/src/sort/batches.rs`, `verification/verus/rank_cutoff/{proof,laws}.rs`, `verification/verus/rank_cutoff/area.json`, `verification/rtdb/link/specs.json`, `verification/rtdb/link/areas/rank_cutoff/controls.json`
- obligation: `rank_cutoff.rs` moved from `rtdb-query-scan` to `rtdb-query-operators::sort::rank_cutoff` with all Verus/Link bindings mechanically re-pointed when the legacy `QueryRanking` and `OrderedTopK` scan routes were deleted (Pass K §3.6–§3.7). Generalize the cutoff proof from `u64` score bits + optional UUID tie-break to `BatchSort`'s `OrderBound` stopping rule (`candidates.prefix_precedes(..., limit, &bound)`) so `SortLimit` early stopping is discharged by Verus and linked to Lean.
- maps-to: Pass K §3.6 (`SortLimit` bound stopping), `verification/verus/rank_cutoff/`.
- mutation-controls: allow equal bound to stop early; drop unread bound check (`remaining()`).

- ruling: (coordinator 2026-12-07, on RT-A's question) a source extraction is routed: the `SortLimit` stop decision of `MemoryRun::prefix_precedes` (`sort/batches.rs`) moves into a pure, self-contained `rust/crates/query-operators/src/sort/bound_cutoff.rs` (generic over an ordered key and an `Ordering`-valued `compare_key`; inputs: the sort key's direction, the bound's direction, whether the `limit`-th ordered row exists, the tie-column shape, the cutoff row's key and iid, the bound's key and optional iid), called from `prefix_precedes`. `sort/rank_cutoff.rs` (dead code: nothing outside its own tests calls `can_stop`, `can_stop_with_uuid` or `RankKey`) is deleted with its area, or its area is re-pointed to `bound_cutoff.rs`. Once the extraction lands, the Verus contracts go on `bound_cutoff.rs`: stop only if the cutoff row strictly precedes the bound under the bound's direction (an equal key with no bound iid never stops; with a bound iid, an equal key stops only when the row's iid strictly precedes it), never with fewer than `limit` ordered rows, never on a direction or tie-column mismatch; the listed controls (equal bound stops early; dropped `remaining()` check) bind there, and `verification/verus/rank_cutoff/`, `verification/rtdb/link/specs.json` and `verification/rtdb/link/areas/rank_cutoff/controls.json` are re-pointed or retired with the area.

## Pass A: prove `adapter_submit_judge` in Verus (`rtdb_tx::adapter::SubmitJudge`)

- status: written 01b43a436c (ghost-only contracts on `tx/src/adapter/judge_step.rs`, area `adapter_submit_judge`; the head-as-floor refusal is modelled as a reset anchor: `a_retired_basis_is_older_than_the_reported_floor`, `a_guard_reanchored_at_the_reported_floor_is_retained`; the caller-time control is the shell rule binding `SubmitJudge::judge` to `time::assign`)
- note: (RT-A) `next_position` compares `head_time == Some(i64::MAX)` on an `Option<i64>`; if the pinned vstd has no exec `PartialEq` specification for `Option`, the area fails on that line and the fix is an executable rewrite (`matches!(head_time, Some(i64::MAX))`), a source change.
- files: `rust/crates/tx/src/adapter/judge.rs`, `rust/crates/tx/src/adapter/mod.rs`, `rust/crates/tx/src/adapter/window.rs`, `verification/verus/adapter_submit_judge/` (new)
- obligation: Replace the retired Store judge areas (`store_append_judge`, `store_append_application`, `retained_store_watch`, `replayed_store_row`, `hosted_store_read_clock`, `hosted_transaction_evidence`, deleted in `f8392ecb2a`, `cfe4648e61`, and `3006f24173`) with a Verus proof over the passive `SubmitJudge` covering: witnessed-clock time assignment via `rtdb_tx::time::assign`; `within: Option<HistoryWindow>` refusal (`Outside(Early | Late)`) before guard evaluation with no alternative selection; `Guard::{Unchanged, Absent}` evaluation against one predecessor and retired-evidence refusal when `Unchanged.since` is below the retention floor; and one receipt rule (`Applied | Refused(kind)`) under `(principal, retry_key)`.
- maps-to: Pass A `RECONCILED.md` §5, §7 (`I13-54`), §8 (P); `dev/architecture/transaction.md`.
- mutation-controls: let `Outside` fall through to an alternative arm; skip the `since < floor` retired-evidence check; allow an inverted `HistoryWindow::Between`; assign time from a caller field instead of `rtdb_tx::time::assign`.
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

## Pass P1 — `spec-lean` elaborator pin and single `proof/` Lake package

- status: blocked: tooling (spec-lean / Verus-to-Lean bridge not vendored; pass P owner to name source and revision)
- design: `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/P-specs-and-verification/RECONCILED.md` (§1 items 1–4, §2, §3.2, §4, X11) and `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/implementation/DEVIATIONS.md` (SHARD-v1 stands; item 12).
- format: Lean models under `RTDB.<Subsystem>` (`Spec` generated from `spec/<subsystem>.allium`, hand-written `Laws` and guard-ablated negative-control theorems), Verus on product functions, no TLA+.
- files: `proof/lakefile.lean` (new), `proof/lake-manifest.json` (new), `proof/lean-toolchain` (new), `proof/RTDB/<Subsystem>/Laws.lean` (new, one per `spec/<subsystem>.allium`), `proof/RTDB/System.lean` (new); merges surviving Lean proofs from `verification/rtdb/RTDB/**`, `verification/lean/*.lean`, `verification/multi/lean/*.lean`, and `verification/ordered-index/*.lean`; migrates differential fixtures `verification/rtdb/RTDB/Repr/fixtures/{catalog,merge-key,merge-stream,temporal}.tsv`.
- obligation:
  - Pin the external `spec-lean` elaborator as a Lake dependency in `proof/lakefile.lean` and `proof/lake-manifest.json` (never vendored).
  - Generate `RTDB.<Subsystem>.Spec` inside the `lake build` for each checked-in `spec/<subsystem>.allium`.
    Translate `use` to `import`, entities to `State`, each rule to a `Step` constructor with guards as premises and `ensures:` as the post-state, and each invariant to `Inv_<Name>`.
    Translate each named guard to a guard-ablated `Step` and each uninterpreted function to a shared `Model` field.
    Fail elaboration on any prose-only rule, invariant or guarantee body.
  - Generate `RTDB.Env` and the twenty `RTDB.System.Guarantee_<Name>` statements from `spec/rtdb.allium`.
  - Migrate and consolidate every surviving Lean theorem into `proof/RTDB/<Subsystem>/Laws.lean` and `proof/RTDB/System*.lean`:
    - redistribute `RTDB.Recovery` to `RTDB.History` (`Image`, `Install`, `Cursor`, `Framing`, `Cover`, `CoverLedger`, `Select`, `Successor`; `Controls` as ablation theorems in `RTDB.History.Laws`; `Trace` as the `history` trace schema), `RTDB.Read` (`Readiness`), `RTDB.OrderedIndex` (`OrderedIndex`, `OrderedTemporal`), and `rtdb-model` (`Oracle`);
    - merge `verification/ordered-index/*.lean` into `RTDB.OrderedIndex`;
    - split `verification/multi/lean/*.lean`: bitemporal laws into `RTDB.Read`, recovery/activation into `RTDB.History` and `RTDB.ControlPlane`, drop keeper-internal laws (Logkeeper's) and rewrite `funded` as generic capacity under `BoundedResources`;
    - merge surviving `verification/lean/*.lean` into their owning `RTDB.<Subsystem>` namespaces (query material into `RTDB.Query`, deleting twins and stubs);
    - restate surviving safety/liveness properties from deleted `verification/tla/`, `dev/tla/` (recovery, deletion, cell-transfer into `RTDB.History`/`RTDB.ControlPlane`), `verification/mcrl2/` (`CheckpointDiscovery`), and `verification/hyperltl/` (`CheckpointRecovery`) as inductive invariants / relational theorems in their owning `RTDB.<Subsystem>.Laws`; once Pass C6 lands and kernel TLA models are restated, delete the remaining `verification/tla/RTDB*.tla` files (leaving `verification/future/ShardedOrder*.tla` intact per the SHARD-v1 owner ruling).
  - Add reachable-witness theorems and guard-ablated violation theorems in each `RTDB.<Subsystem>.Laws`.
- maps-to: `spec/*.allium`, Pass P §1–§4.
- mutation-controls: for every named guard in `spec/<subsystem>.allium`, a hand-written ablation theorem in `RTDB.<Subsystem>.Laws` reaches a violation of a named `Inv_*` under the generated guard-ablated `Step`; reachable-witness theorems rule out vacuous invariants.
- note: (RT-A 2026-12-07) not taken: binds no live code yet. There is no `proof/` tree, and no `spec-lean` elaborator exists to pin (no repository or revision is named in the task, RECONCILED.md §2 or the repo); every obligation after the pin (generated `Spec`, `Inv_*`, guard-ablated `Step`s, `Guarantee_*`) is the elaborator's output, so the hand-written `Laws` cannot be written against it. This lane may not add them: the toolchain pins are external packages (never vendored) with no named repository or revision, and Pass P4's in-place contracts are product-source edits.

## Pass P2 — `RTDB.Read` snapshot model and Pass I `RTDB.Query` reference semantics (X2 / X2' / X2'(b') / X2'(d'))

- status: blocked: tooling (spec-lean / Verus-to-Lean bridge not vendored; pass P owner to name source and revision)
- design: `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/P-specs-and-verification/RECONCILED.md` (§2, §3.1, §8 I & J, X2', X2'(b'), X2'(d')) and `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/I-query-language-definition/RECONCILED.md`.
- format: Lean models under `RTDB.Read` and `RTDB.Query` (hand-written `RTDB.Query` with no Allium source; `RTDB.Read.Laws` instantiates generated `RTDB.Read.Spec.Model`), Verus contracts on `rtdb-lang`/`rtdb-eval`/`rtdb-plan` kernels, no TLA+.
- files: `proof/RTDB/Read/Snapshot.lean` (new), `proof/RTDB/Read/Laws.lean` (new), `proof/RTDB/Query/Eval.lean` (new), `proof/RTDB/Query/Laws.lean` (new), `proof/RTDB/System/ReferenceAnswer.lean` (new).
- obligation:
  - Define hand-written `RTDB.Read.Snapshot`, `RTDB.Read.visible` (at a statement instant), and `RTDB.Read.names` (catalog name answers from the snapshot's catalog facts), mirroring `rtdb-fold-core`'s resolver, per-partition scan resolver, and name port. `RTDB.Read` MUST NOT import `RTDB.Query` (X2'(d')). Instantiate `RTDB.Read.Spec`'s `Model` fields in `RTDB.Read.Laws`.
  - Implement Pass I's `RTDB.Query.eval (ext) : Plan -> Snapshot -> BoundParameters -> StatementInputs -> Answer` (total, deterministic at fixed snapshot and inputs, `Answer = rows Rows | refused Refusal | unmodelled Construct`):
    - import `Snapshot`, `visible`, and `names` from `RTDB.Read` and read a snapshot through nothing else (`Scan` denotes `RTDB.Read.visible`, `regclass`/`regproc` cast denotes `RTDB.Read.names`, `StatementInputs` carries statement instant and zone and no name answers);
    - generate `Plan` and `Expr` in full from `rtdb-plan` over Pass I's catalog ids via the Verus-to-Lean bridge;
    - match every plan-node and structural `Expr` constructor exhaustively with NO wildcard arm so any new plan node fails `lake build` until handled (possibly returning `unmodelled`, X2'(b'));
    - obtain built-in scalar meanings strictly from bridge translations of functional Verus contracts on `rtdb-lang` kernels (looked up per overload, never hand-matched); return `unmodelled` for uncontracted built-ins, `Volatile` calls, and `Effect` nodes; denote `Extension(id)` of volatility at most `Stable` via `ext`;
    - cover materialised CTEs, aggregates over CTEs before `LIMIT`/`OFFSET`, `ORDER BY` via bridged `OrderKey`, `LEFT JOIN`, `RANK_ADMITTED_COUNT` (including `rtdb/rank-bound` refusal), and `ENTITY_SORT_KEY`.
  - Prove `RTDB.System.Guarantee_ReferenceAnswer` and page stability (identical rank totals across pages of a `QueryContinuation`) in `RTDB.System` by composing `RTDB.Read`'s `QueryContinuation` and `visible` laws with `RTDB.Query.eval` determinism.
- maps-to: `spec/read.allium`, `spec/rtdb.allium` (`ReferenceAnswer`, `ExactCut`), Pass P X2'/X2'(b')/X2'(d').
- mutation-controls: ablation of `QueryContinuation` same-basis/same-interpretation guards breaks page stability; removing a `Plan` or `Expr` arm fails `lake build` (exhaustive match).
- note: (RT-A 2026-12-07) not taken: binds no live code yet. `RTDB.Read.Spec.Model` and `RTDB.Read.Spec` come from P1's elaborator, and `Plan`/`Expr` and the built-in meanings come from the Verus-to-Lean bridge, which does not exist yet; `RTDB.Query.eval`'s no-wildcard match is over those generated types. This lane may not add them: the toolchain pins are external packages (never vendored) with no named repository or revision, and Pass P4's in-place contracts are product-source edits.

## Pass P3 — `RTDB.Env` premises and `proof/providers/` Logkeeper package (X11)

- status: blocked: tooling (spec-lean / Verus-to-Lean bridge not vendored; pass P owner to name source and revision)
- design: `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/P-specs-and-verification/RECONCILED.md` (§1 item 7, §2, §3.4, §4, X11).
- format: `RTDB.Env` generated from `spec/rtdb.allium` inside `proof/`; separate `proof/providers/` Lake package discharging provider contracts; no axioms, no TLA+.
- files: `proof/RTDB/Env.lean` (generated from `spec/rtdb.allium`), `proof/providers/lakefile.lean` (new), `proof/providers/lake-manifest.json` (new), `proof/providers/RTDB/Providers/Logkeeper.lean` (new); retires `verification/rtdb/RTDB/Log/Logkeeper*.lean`, `verification/rtdb/RTDB/System/Multi/Logkeeper.lean`, `verification/rtdb/RTDB/System/Scope.lean`, and `require logkeeper` from the core package.
- obligation:
  - Generate `RTDB.Env` from `spec/rtdb.allium` holding `LogContract`, `ObjectStore`, `KeyService`, `Clock`, and `Capacity` premise structures; `RTDB.Env` imports NO other RTDB module.
  - Quantify every `RTDB.System.Guarantee_*` theorem over the exact `RTDB.Env` premises it needs as parameters (never `axiom`s); pass `Clock` only into deadline and liveness guarantees (`ServiceProgress`, row-deadline/retention-expiry liveness), never into safety guarantees.
  - Delete `Scope.lean`'s `Mode`, `inScope`, G1–G22 numbering, `clientPrincipal`, and `funded` hypotheses; deployment scope follows from which `RTDB.Env` premises a provider discharges.
  - Create `proof/providers/` requiring `proof/` and Logkeeper's published contract package at the same pinned revision as `Cargo.lock`, proving `Logkeeper.Contract -> RTDB.Env.LogContract` and Logkeeper-profile guarantee instantiations. Do NOT add `KafkaSatisfiesLogContract` (Kafka log left with Classic mode per X11).
- maps-to: `spec/rtdb.allium`, `spec/log.allium`, `spec/storage.allium`, `spec/trust.allium`, Pass P §3.4 & X11.
- mutation-controls: verify core `proof/` builds with zero `require logkeeper` edge and zero axioms (`#print axioms` on every `RTDB.System.Guarantee_*`); verify no safety guarantee accepts a `Clock` premise.
- note: (RT-A 2026-12-07) not taken: binds no live code yet. `RTDB.Env` is generated by P1's elaborator from `spec/rtdb.allium`, and the `Guarantee_*` statements it quantifies come from the same generator; `proof/providers/` also needs Logkeeper's published contract package at a pinned revision, which is not named. This lane may not add them: the toolchain pins are external packages (never vendored) with no named repository or revision, and Pass P4's in-place contracts are product-source edits.

## Pass P4 — In-place Verus contracts on product functions and external Verus-to-Lean bridge

- status: blocked: tooling (spec-lean / Verus-to-Lean bridge not vendored; pass P owner to name source and revision)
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
- note: (RT-A 2026-12-07) not taken: binds no live code yet. Its contracts are inline `verus_spec` attributes on product functions in product crates (no `#[path]` mount), which is a product-source change, and its bridge is an unpinned external tool. This lane may not add them: the toolchain pins are external packages (never vendored) with no named repository or revision, and Pass P4's in-place contracts are product-source edits.

## Pass P5 — `rtdb-model` executable, `abs` trace refinement, and `proof-status` query

- status: blocked: tooling (spec-lean / Verus-to-Lean bridge not vendored; pass P owner to name source and revision)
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
- note: (RT-A 2026-12-07) not taken: binds no live code yet. `rtdb-model`, `abs` and `proof-status` read P1's generated `Step`/`Inv_*`/`Guarantee_*` and the bridge's translated observation types, and `RTDB.Query.eval` from P2. This lane may not add them: the toolchain pins are external packages (never vendored) with no named repository or revision, and Pass P4's in-place contracts are product-source edits.

## Pass P6 — Post-migration proof tree and ledger retirement

- status: todo (blocked on Pass P1–P5 and Pass O CI proof jobs)
- design: `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/passes/P-specs-and-verification/RECONCILED.md` (§1 item 8, §3.2, §4, §6, X11) and `/Users/sachaichbiah/code/tension-redesign/holistic-rtdb/implementation/DEVIATIONS.md` (item 12; SHARD-v1 stands).
- format: plain `lake build` (in `proof/` and `proof/providers/`) and `cargo verus` wired in Pass O's CI workflow; no legacy proof trees or trackers.
- files: retires `verification/rtdb/{RTDB/,RTDB.lean,lakefile.lean,lake-manifest.json,lean-toolchain,oracle/,recovery_fixtures/,system/,link/,check_verus_bindings.py}`, `verification/verus/`, `verification/lean/`, `verification/multi/`, `verification/ordered-index/`, `PROOF-TASKS.md`, `VERIFY-DEBT.md`; keeps `verification/rtdb/shell_gate.py`, `verification/rtdb/shells/`, `verification/rtdb/SHELL-LAWS.md` (DEVIATIONS item 12 until owner names a replacement) and `verification/future/ShardedOrder*.tla` (SHARD-v1 stands).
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
  5. Predicates are resolved for every EndKind; only Unborn and UnsealedFork (end == inherited cut) skip coverage.
  6. The RH hold is Dropped-only, judged on keeper-witnessed time, never defers erasure, releases early on whole-database destroy, and is pinned by cert-compact.
  7. Forks protect only by reachability.
  8. A loss without a successor constructs no CheckedEnding. This absorbs the old loss-path disposal order.
- maps-to: shells disposal-tombstone and reverse-birth (rules from d32114ef7d and 16e14987a5).
- mutation-controls: one per obligation. Use the mutants landed with those commits, plus Verus area controls for the following:
  - Unknown projected to Known;
  - the conjunction in 2 weakened to a disjunction;
  - Gone with a lapsed hold judged on local time.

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

## SHARD-v1 restore: restore Lean production correspondence headers (`d3b8d044b9` restored)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written aa4e078542 (GlobalStamp's find text is indented two spaces in the file; applied as such)
- files: `verification/rtdb/RTDB/Multi/AlignedSwitch.lean`, `verification/rtdb/RTDB/Multi/GlobalStamp.lean`, `verification/rtdb/RTDB/Multi/LostOwn.lean`, `verification/rtdb/RTDB/Multi/OwnWake.lean`
- obligation: Revert the doc-comment edits from `d3b8d044b9` now that `rust/crates/shard/src/**` is restored (owner ruling 2026-12-07 21:12, "(a) Keep SHARD-v1", updating `MultiDatabase` to `WriterCore` and dropping the retired `TimedGlobals::step` mention). Exact find/replace edits:
  1. `verification/rtdb/RTDB/Multi/AlignedSwitch.lean`:
     - Find:
       ```text
       - retired shard runtime (`ShardWriter::fold_witnessed`) and
         retired shard runtime (`fold_witnessed`, with `pending_witness`).
       - retired shard runtime (`ships_to_shards`, `TimedGlobals::step`),
         retired shard runtime (`global_records`) and retired shard runtime
         (`ShardWriter::apply_global`): every shard writer folds `Prepare`, `Stream` and `VersionLease` at their versions.
       ```
     - Replace:
       ```text
       - `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::fold_witnessed`) and
         `rust/crates/shard/src/catalog_flush.rs` (`fold_witnessed`, with `pending_witness`).
       - `rust/crates/shard/src/multi/home.rs` (`ships_to_shards`),
         `shard/src/multi/topology.rs` (`global_records`) and `shard/src/owner/writer.rs`
         (`ShardWriter::apply_global`): every shard writer folds `Prepare`, `Stream` and `VersionLease` at their versions.
       ```
  2. `verification/rtdb/RTDB/Multi/GlobalStamp.lean`:
     - Find:
       ```text
         retired shard runtime (`fold_table_free_meta`), retired shard runtime
         (`ShardWriter::apply_global`).
       ```
     - Replace:
       ```text
         `shard/src/owner/reads/exact.rs` (`fold_table_free_meta`), `shard/src/owner/writer.rs`
         (`ShardWriter::apply_global`).
       ```
  3. `verification/rtdb/RTDB/Multi/LostOwn.lean`:
     - Find:
       ```text
       - retired shard runtime: `OwnStreams::lost_through`, `Home::{lost_own, lost_mail_own,
         lost_floor, resolve_lost_own, landed_own}`.
       - retired shard runtime: `Home::complete_through`, `ShardPort::completeness` for `Home`.
       - retired shard runtime: `OwnLogPort::{recover_held, reopen}`, `fail_over_own`,
         `copied_within`, `adopt_own`, `merge_own_into_home`.
       ```
     - Replace:
       ```text
       - `rust/crates/shard/src/multi/home/own.rs`: `OwnStreams::lost_through`, `Home::{lost_own, lost_mail_own,
         lost_floor, resolve_lost_own, landed_own}`.
       - `rust/crates/shard/src/multi/home.rs`: `Home::complete_through`, `ShardPort::completeness` for `Home`.
       - `rust/crates/shard/src/multi/own/own_log.rs`: `OwnLogPort::{recover_held, reopen}`, `fail_over_own`,
         `copied_within`, `adopt_own`, `merge_own_into_home`.
       ```
  4. `verification/rtdb/RTDB/Multi/OwnWake.lean`:
     - Find:
       ```text
       - retired shard runtime: `MultiDatabase::{start_shards, wake_own_shards}`,
         `Sharded::{publish, flush_shard, trim_own}`.
       - retired shard runtime: `tail_across`.
       - retired shard runtime: `ShardWriter::{replay_stream, fold_copied}`.
       - retired shard runtime: `Home::resumed_own`; `home.rs`: `Home::open` (lease resume),
         `below_lost_lease`.
       - retired shard runtime: `LogShardDatabases::trim`; `flush.rs`: `TrimGate::trim`.
       ```
     - Replace:
       ```text
       - `rust/crates/shard/src/multi/sharded.rs`: `WriterCore::{start_shards, wake_own_shards}`,
         `Sharded::{publish, flush_shard, trim_own}`.
       - `rust/crates/shard/src/multi/own/own_log.rs`: `tail_across`.
       - `rust/crates/shard/src/multi/writer/adoption.rs`: `ShardWriter::{replay_stream, fold_copied}`.
       - `rust/crates/shard/src/multi/home/own.rs`: `Home::resumed_own`; `home.rs`: `Home::open` (lease resume),
         `below_lost_lease`.
       - `rust/crates/shard/src/multi/own/own_db.rs`: `LogShardDatabases::trim`; `flush.rs`: `TrimGate::trim`.
       ```
- maps-to: `verification/rtdb/shells/{aligned-switch,global-stamp,lost-own,own-wake}.json`, `verification/rtdb/SHELL-LAWS.md`.

## Pass E: suspension admission keyed on the request kind (ox-assembly)

- status: written 327e133633 (RT-C: `RTDB.Writer.SuspensionKind` (a)-(e) with thirteen controls; the shell rules and mutants are the source commits' in `shells/suspension.json`; the lowering's kind preservation and an `Adds` condition's non-emptiness are premises; files 1 and 2 re-pointed, and `RTDB.Writer.Suspension` drops the retired `erasure_only` model)
- finding (RT-C): the wake rule is stricter than `transact_kind`: a submit with no primary mutation whose alternative (a guard condition) erases only is the erasure kind at the writer, yet `submit_frame_erases_only` requires a primary mutation, so such a first submit does not wake a parked suspended database (`Controls.an_erasure_with_no_primary_mutation_does_not_wake`; closed by 12734b7401 and 73bb2d6c0d). Safe (nothing writes), but it is an erasure a suspension refuses; aligning `submit_frame_erases_only` with `all_ops` non-empty would close it.
- wake-classification: written 73bb2d6c0d (RT-C: one `erasesOnly` for `Submit.ErasesOnly`/`transactKind` and the wake; law `the_wake_and_the_writer_classify_erasure_by_one_function`; the control `an_erasure_with_no_primary_mutation_does_not_wake` is now the law `an_erase_only_alternative_with_no_primary_mutation_wakes_and_records`, with the old wake check kept as `Controls.a_wake_that_requires_a_primary_mutation_diverges_from_the_writer`; TRACE P35 binds the data-api and flight-sql regressions); source landed (lane wake-classify, `fix(tx,cell-api,writer,data-api): the wake and the writer classify erasure by one function`): `tx/src/adapter_request.rs` `erases_only(ops, alternative)` (an operation in either branch, every operation of either branch an erase, no adding condition) is the one classification; `writer.rs` `transact_kind` and `log_entry.rs` `erasure_derived_tables` call it (with `otherwise` empty), and the wake (`data-api` `suspended_submit_purpose`) decodes the frame, lowers its branches through `cell-api` `lower_submit_branches` (which `lower_data_submit` also uses) and calls it. `cell-api` `submit_frame_erases_only` is deleted. Owed in `verification/rtdb/RTDB/Writer/SuspensionKind.lean`:
  1. Header (around line 49): find `` `cell-api/src/protocol/flight.rs` `submit_frame_erases_only` (`submitFrameErasesOnly`): `a submit frame erases only when every mutation of either branch erases` ``; replace with `` `tx/src/adapter_request.rs` `erases_only` (`erasesOnly`): `a submit erases only when it has an operation and every operation of either branch erases`; `adapter-server/src/data/adapter.rs` `suspended_submit_purpose` over `adapter-server/src/protocol/native.rs` `lower_submit_branches`: `the wake and the writer classify erasure by one function`; `cell-api` `lower_data_submit`: `the writer lowers a submit's branches as the wake lowers them` ``.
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

## SHARD-v1 V5 and marker basis: an idle marker is never a client-visible version (marker-basis lane)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 7f562cbbea (RT-C: `RTDB.Multi.MarkerBasis` (a), (c), (d) with seven controls; (b) is `RTDB.Multi.IdleCover`'s and home's reopen `RTDB.Multi.LostResolution`'s (f0f07eadb9); (e) is test-bound (`n1_writes_nothing_of_the_multi_shard_protocol`); 93d81dd073's lazy admission is format bookkeeping with no law here; the shell rules and mutants are `shells/idle-marker.json`'s; premises listed in the module header)
- finding (RT-C): `fresh_across`'s marker branch waits for every touched shard to be complete through `max(marker, v_r)` and then folds each shard's current `real`, which a write landing meanwhile may have raised above that version: the read then answers at a version another touched shard was never waited complete through (`Findings.a_marker_basis_read_across_shards_can_answer_above_what_it_waited_for`). Answering at no marker still holds; completeness (V5, §4) does not. Capping each `real` at the awaited version, or awaiting completeness through the answer, would close it.
- marker-basis-clamp: fixed in source by 4f0917ba74; the finding is now the law `a_fresh_read_across_shards_answers_within_the_checked_bound` with the old fold as `Controls.answering_the_post_wait_maximum_passes_the_checked_bound` (see "SHARD-v1 follow-ups after 69d4bd95b5")
- question (RT-C): `MarkerMap` and home's marker set remember the newest `MARKERS_KEPT` markers only, and a marker no longer remembered maps to itself. A follower's `complete` is the lowest stream end of the touched shards; if that end is a marker evicted by newer markers of other streams (a shard that stopped marking, e.g. fenced, while others keep marking), `complete_cuts` answers at a marker's version. Is the bound meant to be unreachable by construction (each content round re-marks every lagging live stream), or should the map keep every stream's last marker?
- marker-map-eviction: routed to source (coordinator 2026-12-08), fixed by 704d2bdc5e and 12499056c1; written b5cb0ef623 (RT-C): the premise "a marker no longer remembered maps to itself" is dropped from `RTDB.Multi.MarkerBasis`, replaced by `no_stream_s_last_marker_is_ever_evicted` and `a_marker_at_a_stream_s_end_is_remembered` (shell rules `no stream's last marker is ever evicted` and its home twin in `shells/idle-marker.json`)
- files: `rust/crates/fold-persisted/src/sections.rs` (`IdleMarker`, `idle_marker`, `is_idle_marker`), `rust/crates/shard/src/owner/writer.rs` (`append_idle_marker`, `mark_idle`, `close_holes`, `note_stream_frame`, `real_applied`), `rust/crates/shard/src/owner/reads/fresh.rs` (`ShardProgress::{publish, real}`, `ShardReader::fresh`, `fresh_across`, `ShardReads::{real_below, provable_through}`), `rust/crates/shard/src/multi/home.rs` and `home/own.rs` (`mark`, `is_marker`), `rust/crates/tx/src/replay.rs` (`StreamIndexes::{mark, marker_map}`, `MarkerMap`), `rust/crates/cell/src/database_handle/sharded_read.rs` (`select`, `complete_cuts`, `real_selector`, `cuts_at`).
- obligation: (a) a frame is an idle marker iff it is a `Beacon` holding the `IdleMarker` section, never by the `Beacon`'s shape, and only `mark_idle` and `close_holes` write that section; (b) V5 is unchanged: a shard is complete through `v` iff its stream holds a frame at or above `v`, a marker's included, or `last_grant` is in it or voided by a fence, and markers never raise `content`, so they do not chase each other; (c) no client-visible version is a marker's: a fresh read, a head, a session or query basis and a change-feed position answer at a version no marker holds, a basis or floor that is a marker's maps to the last real version below it, a follower's `complete` maps down the same way, and the version of a park or lease beacon is real; (d) a reported system time is that of the last version every touched shard has a frame at or above, so a follower can prove every shard complete through it; (e) at N = 1 no frame carries an `IdleMarker` section.
- maps-to: SHARD-v1 V5, A7, §4 (reads), §13; the design partner's ruling (a), 2026-12-08.
- mutation-controls: `verification/rtdb/shells/idle-marker.json` and its `shell_gate.py` mutants (the park path writes the section; a fresh read returns the marker; `is_idle_marker` classifies by `Beacon && sections.is_empty()`); `a_fresh_read_on_an_idle_shard_that_covered_its_stream_with_a_marker_answers_below_the_marker` must fail if `fresh` returns the head, and `an_idle_database_s_head_is_its_last_real_version_and_a_follower_at_least_it_returns_at_once` if `complete_cuts` leaves `complete` unmapped.


## Byte-erase retry scan retired (erase-legacy)

- status: retired 59811dde10 (RT-C: the code went with 9aa3679e45 and the shell laws were restated on the typed path by 80eeb21b8d; the surviving receipt decision is the Verus `adapter_submit_judge` area's, named in the TRACE P18 row; the two scan theorems are marked as models with no product binding; the W2b `committed_attempt` control and the erasure-crate entry's `committed_since` controls retire with the code)
- cause: the owner ruling of 2026-12-08 ("Remove 5, then restate") and 9aa3679e45 removed the byte adapter erase, whose retry kept a stored attempt and cleared it by scanning the writer log.
  Its last pieces had no caller and are deleted: `WriteView::committed_since`, `committed_attempt`, `ATTEMPT_SCAN_RECORDS` and the `WriterHandle::{committed_since, check_expected_head, erase_publication, seal_predicate}` controls.
  A typed submit's retry is decided by its retained receipt alone (`tx/src/adapter.rs` `SubmitJudge::judge_at` over `judge_step::decide_receipt`, still bound in `shells/adapter-erase.json`).
- files: `verification/rtdb/RTDB/Erase/AdapterRetry.lean` (`recorded_retry_requires_clear_scan`, `recorded_retry_past_scan_budget_expires`): drop any production-correspondence text naming `committed_since`, `ATTEMPT_SCAN_RECORDS` or `erase_port.rs`, and mark both theorems as models of the retired byte-erase retry with no product binding.
  The earlier entry's mutation control on `committed_attempt` (the `Ok(None)` to `Ok(Some(false))` replacement and `record_scan_erase_retry_requires_a_complete_absence`) is retired with the code.
- maps-to: `verification/rtdb/TRACE.md` P6 and P18 rows.

## SHARD-v1 V6: a lost append of home's armed frame keeps its version gating until home reads it back (RT-C, design-partner ruling 2026-12-08)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 5bef752b31 (in `RTDB.Multi.TimedGlobal`, replacing the question case; the shell rules and mutants are 1169e281fd's in `shells/global-gate.json`; (b)'s fold of a found frame is shell-bound, the model covers the gate and the shipped list's order)
- files: `rust/crates/shard/src/multi/home.rs` (`Home::append_group`'s `Err` arm: `HomeState::{settle_begun, lost_globals}`; `Home::recover_lost`; `HomeState::{recovered_global, fold_home_meta}`).
- obligation: replaces the question case `a_lost_append_opens_the_gate` of `RTDB.Multi.TimedGlobal` (a lost append no longer opens the gate). (a) a frame of home's stream that is armed (its version may hold a global record of the visible class) and whose append's outcome is lost stays in `armed`, so no grant to a shard other than home takes a version above it, until `recover_lost` has read home's stream back above its head before the lost group, after a later append of home's committed; (b) a frame found there is folded as an appended frame is (placement map, stage-2 records, restore cap), joins `state.globals` in version order when `ships_to_shards`, and its version leaves `armed`; one not found, or a log that reads nothing back, only leaves `armed`; (c) a begun record whose append was lost stops deferring home's own batches at once; (d) a failed read back leaves the version armed, and the next lost append or a reseat retries; (e) home's own grants never wait.
- maps-to: SHARD-v1 V6, §6.6 (a lost append is read back once a later append committed).
- mutation-controls: settle the version in the `Err` arm (`settle_home` for `settle_begun`: a shard is then granted above a frame that landed without receiving it); record no `lost_globals` entry; read back above `u64::MAX`; drop the push to `state.globals`; never settle after recovery (the gate stays shut for ever); unit tests `a_lost_global_that_landed_keeps_the_gate_shut_until_home_reads_it_back` and `a_lost_global_that_did_not_land_opens_the_gate_when_home_reads_the_log_back`; shell rules in `shells/global-gate.json` (`a possibly-landed home global keeps its version gating until recovery`).

## SHARD-v1 V6: a retention-only home transaction ships to every shard as a non-gating global (RT-C, design-partner ruling 2026-12-08)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 426aea1748 (in `RTDB.Multi.TimedGlobal`; the shell rules and mutants are `timed-global.json`'s)
- note: (RT-B 2026-12-08) the mutation "drop the declared-placement clause" is equivalent at the law level: `declared_placements` lists exactly the `Effect::Place` effects, and `gates_shard_grants` already gates (so ships) every transaction with one (`the_placement_clause_is_subsumed_by_the_gate`); only the shell rule's regex kills that mutant.
- files: `rust/crates/tx/src/log_entry.rs` (`folds_on_shards`, beside `gates_shard_grants`), `rust/crates/shard/src/multi/home.rs` (`ships_to_shards`), `rust/crates/tx/src/replay.rs` (`Committed::{fold_global, fold_global_effects}`, unchanged), `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::apply_global`, unchanged).
- obligation: replaces the question case `a_retention_only_record_is_folded_by_a_replay_but_never_shipped` of `RTDB.Multi.TimedGlobal` and restates `an_admitted_record_ships_exactly_when_it_is_of_the_visible_class`: an admitted home record ships to every shard iff it gates shard grants (`gates_shard_grants`) or a shard's replay folds it (`folds_on_shards`: a metadata effect that addresses no table, or a declared placement class). A retention-only record is shipped but never arms its version beyond what `may_gate` already armed, and `gates_shard_grants` stays false for it. A live shard (`apply_global`) and a shard-scope replay (`fold_global`) therefore fold the same records, and a resumed home (`HomeResume::of_frames`) rebuilds the same shipped list. The replay is unchanged: retention applies on shards.
- maps-to: SHARD-v1 §7 ("History window, pins, holds: global records that never gate grants"), V6.
- mutation-controls: drop the Meta clause of `folds_on_shards` (a retention-only record is then folded by the replay and never shipped); drop the declared-placement clause; ship only what gates (`ships_to_shards` without `folds_on_shards`); unit test `a_retention_only_record_gates_no_grant_and_is_folded_on_shards`; shell rules in `shells/timed-global.json`.

## SHARD-v1 §5, §8: a resumed home's time covers every adopted frame, a copied tail's included (RT-C)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 751c6adb2d (proved in `RTDB.Multi.HomeResume` (f), the shell rules and mutants being `home-resume.json`'s and `adopted-replay.json`'s; the one `(v, t)` order over the cut and the adopted frames, and `apply` setting the cut's time to the frame's, are premises; a nested copied `Adopted` is flattened in the model)
- files: `rust/crates/tx/src/replay.rs` (`Committed::fold_adopted`: each adopted frame above the cut is applied through `transactions.apply`, which sets the cut's time to the frame's, so a replay's home cut time is at or above every adopted frame's), `rust/crates/shard/src/multi/home.rs` (`HomeResume::observe`: new, reads the frames of a stage-2 `Adopted`'s copied tail), `rust/crates/shard/src/owner/runtime.rs` (`WriterCore::shard_runtime` resumes at the replayed head's cut time).
- obligation: a home resumed over a log (from the replayed head's cut, or `HomeResume::of_frames`) grants versions and times above those of every frame of a shard merged back into it before the log slept: a stage-1 giver's frames are in the same log and the replay applies them; a stage-2 giver's frames lie copied in the `Adopted` (`AdoptedTail::Copied`), which `HomeResume::of_frames` now reads, as before only the home-stream replay's cut did (the lease bound covered it where a lease was held).
- maps-to: SHARD-v1 §5 (V1: every later grant's time lies above the log's maximum), §8 step 2, §9.
- mutation-controls: drop the `apply` of an adopted frame in `fold_adopted`; do not read the copied tail in `observe`; unit tests `a_resumed_home_grants_above_a_merged_shard_s_last_time`, `a_resumed_home_reads_the_time_of_a_copied_adopted_tail`; shell rules `home's cut time covers every adopted frame` (`shells/adopted-replay.json`) and `a resumed home's time covers every adopted frame, a copied tail's included` (`shells/home-resume.json`).

## Explicit system time retired: `TimeReq::Explicit`, `GrantRequest::lead`, `Ask::lead` are deleted (RT-C, design-partner ruling 2026-12-08)

- status: written 37994a8054 (Verus `system_time`: the explicit law and controls `accept_an_explicit_time_beyond_lead`, `admit_an_explicit_tie` retired as gone by design, `lose_the_predecessor_time` re-pointed at `automatic_time`'s step past the predecessor; link controls re-pointed; `Sequencer.lean` without `lead`; the trace and `temporal.tsv` without the seven explicit cases; the Rust trace test's explicit filter is now a no-op, left for a test edit) (proof-text re-point; behaviour-neutral: no production caller built an explicit request or a lead, every ask took `TimeReq::Observed` and `lead: None`).
- cause: nothing constructs `TimeReq::Explicit` outside `rust/crates/tx/src/system_time.rs`'s own tests and `verification/`; `Ask::of` and `GrantRequest::observed` are the only builders of an ask and set `Observed`/`None`; the sequencer's `observed_at` re-wrapped it. `TimeReq::Hint` stays (the `lead` argument of `assign` stays for it); `TimeRefusal::{NotAfterPredecessor, LeadsTooFar}` stay, now never produced by `assign`.
- files:
  1. `verification/verus/system_time/laws.rs`: drop the `TimeReq::Explicit` uses (`no_assignment_uses_the_open_endpoint`'s `explicit` case; remove `explicit_time_has_an_inclusive_lead_bound` and its entry in `area.json` `required_functions`, or restate it for hints); `link_projection.rs`: kinds above 1 no longer exist (`assign`, `time_assignment_projects_to_the_link`); `area.json` controls `accept_an_explicit_time_beyond_lead` and `admit_an_explicit_tie` retire with the arm.
  2. `verification/rtdb/RTDB/Writer/Sequencer.lean` (`request.lead` at lines 194 and 308; `GrantRequest` loses `lead`, `assign` is applied to `none`), `verification/rtdb/link/areas/system_time/{Equivalences.lean,controls.json}` (`.explicit`, `lean_interprets_a_hint_as_an_explicit_time`), and the Lean reference trace `verification/traces/temporal.tsv`: its seven `explicit` time cases are no longer run (`system_time/trace_tests.rs` skips the kind and asserts 9 cases); regenerate it without them and restore the case count there.
- maps-to: SHARD-v1 §5 (system time is the grant's, from the keepers' witness; no client names a time).
- mutation-controls: `shells/funded-clock-range.json` forbid `the writer's grant asks carry no explicit time and no lead` with mutants that put `TimeReq::Explicit` and a `lead` field back.

## `Home::restore_globals` deleted (RT-C)

- status: written e67e04c0f4 (RT-C: the home-resume and timed-global entries name `HomeResume::of_frames` alone; no Lean module, TRACE row or shell rule cited `restore_globals` beyond the forbid in `shells/home-resume.json`, which holds; `RTDB.Multi.HomeResume`'s premise never used it) (proof-text re-point only; behaviour-neutral).
- cause: it had no caller anywhere in the repository; a resumed home's shipped list is `HomeResume::of_frames`'s `globals` (and a shard's `topology::global_records`).
- files: the `SHARD-v1 V6: home's own timed write ...` entry above names `Home::restore_globals` in its files and in obligation (d): read "`HomeResume::of_frames`" alone; `verification/rtdb/TRACE.md` and the `RTDB.Multi.TimedGlobal` text that cite it, if any, likewise.
- maps-to: SHARD-v1 V6.
- mutation-controls: `shells/home-resume.json` forbid `a resumed home rebuilds its shipped globals only from its log's frames, never by a later restore`, with a mutant that puts the function back.

## SHARD-v1 follow-ups after 69d4bd95b5, 4f0917ba74, 9218f27e40 and b65f75c04e (RT-C)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written 8a0b7d1baa (RT-C: `RTDB.Multi.MarkerBasis` clamp laws and the unclamped ablation; `RTDB.Multi.ShardedServing` `everyShard`, `Wellplaced.rangedRun` and `homeRuns` replaced by theorems, new (f) with three ablations; `RTDB.Multi.WriteKinds` typed route refusal, the definite refusal before any `Moved` and the reroute ablation; the shell rules and mutants are the source commits'; that `statement_shards`' captured placement and `every_shard`'s are the same map is a premise)
- cause: three SHARD source fixes closed findings and questions the proofs had recorded: `fresh_across` answers only among reals at or below its checked bound (4f0917ba74); `ShardReads::every_shard` comes from placement and `provable_through` is 0 over a shard no writer serves (9218f27e40, with the feed's regression b65f75c04e); home refuses a home-only write anchored at another shard's place definitely, before any `Moved` (69d4bd95b5).
- files: `verification/rtdb/RTDB/Multi/MarkerBasis.lean` (the finding `a_marker_basis_read_across_shards_can_answer_above_what_it_waited_for` becomes a law, the unclamped answer an ablation), `verification/rtdb/RTDB/Multi/ShardedServing.lean` (`Wellplaced.rangedRun` becomes a theorem over the placement-based set; reads and the merged feed refuse a placed owner without a reader; `provable_through` is 0 over an unserved shard), `verification/rtdb/RTDB/Multi/WriteKinds.lean` (`a_home_only_write_anchored_off_home_is_admitted_nowhere` becomes the definite refusal at home, the reroute loop an ablation), `verification/rtdb/TRACE.md`.
- obligation: (a) `fresh_across` answers at or below `checked = max(marker, v_r)`, at or above `v_r`, at no marker, and every touched shard checked complete through `checked` is complete through the answer; (b) `every_shard` is home plus every shard the placement map gives a range, so every place's owner is in it whatever runs here; a fresh read or the merged feed over it refuses `SHARD_INCOMPLETE` for a placed owner without a reader, and `provable_through` over a set holding a shard no writer serves is 0; (c) home refuses a home-only write anchored at a place another shard owns with the definite `SHARD_HOME_ONLY_ANCHOR_ELSEWHERE` on its first attempt, before any `Moved`, whatever the reroutes left; a non-home shard still moves a home-only write to home.
- maps-to: SHARD-v1 §3, §4, V5, A7; shells `fresh-read.json`, `sharded-serving.json`, `write-kinds.json`, `refused-holes.json`.
- mutation-controls: the shell mutants of the source commits; Lean ablations: the unclamped fold, every shard read from the running readers, the unguarded `provable_through`, the `Moved` reroute of a home-only write.

## SHARD-v1 §8 trim: the three run premises of the 2U bound closed in code (trim-premises lane)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: written b5cb0ef623 (RT-C: `RTDB.Multi.TrimBound` second part (`LGate`), the three premises as theorems, own gates over their own log, eight `LiveControls`; the one-shard premise of the full bound discharged after 54b6c07121)
- question: (RT-C 2026-12-08) the exemption was spent per shard, so a round could land one unchecked batch per shard when the laggard changed within it. answered by 54b6c07121 (the exemption is one gate-wide flag, reset only by `end_round`): `RTDB.Multi.TrimBound` proves `a_round_lands_at_most_one_unchecked_batch_whatever_its_shard`, the full bound drops the one-shard premise, and the per-shard key is the ablation `LiveControls.keying_the_exemption_per_shard_lands_a_second_unchecked_batch_in_the_round` (test `a_round_lands_one_unchecked_batch_even_when_the_laggard_changes_mid_round`).
- cause: RT-B proved the per-step trim bound; the full `above ≤ 2U + control allowance + 2 × max_batch_bytes` rests on run premises the code did not establish. Each commit closes one.
- files: `rust/crates/shard/src/owner/flush.rs` (`TrimLedger`, `TrimGate`), `rust/crates/shard/src/multi/sharded.rs` (`trim_home_log`, `trim_own`), `rust/crates/shard/src/multi/home.rs` (`is_control_frame`); shells `stage-one-trim`, `trim-bound`, `trim-admission`, `home-trim`, `own-wake`.
- obligation (1a, `fix(writer,shard): the laggard lands one unchecked batch per round`): `TrimLedger::reserve_batch` spends the laggard's exemption when it admits a batch the fit check would refuse (`admission` answers `Ok(true)`); `exempt` is false for the laggard from then until `end_round`, so the laggard lands at most one batch that skips the fit check per round, whatever its flush's latency. The two-batch premise of `RTDB.Multi.TrimBound` becomes: at most one unfit batch per round beyond the empty-log one.
- maps-to: SHARD-v1 §8 (2U), `RTDB.Multi.TrimBound`, `RTDB.Multi.StageOneTrim`.
- mutation-controls: `shells/stage-one-trim.json` rules `the laggard lands at most one unchecked batch per round` (the exemption without its spent test; admitting without spending it) and `the laggard's exemption comes back when the round ends`.
- obligation (1b, `fix(writer,shard): home's data batches pass the trim cap and fit check`): `TrimLedger::{admit, admission, reserve_batch}` and `Reservation::of` name no shard specially but the laggard: a home data batch is capped, fit-checked and reserved like any shard's. Only a batch of home's control frames (`is_control_batch`: shard home, every frame `home::is_control_frame`, the definition `count_appended` counts control by) skips the gate, counted at its append by `control_appended`, which holds no reservation (`enter`). `RTDB.Multi.TrimBound`'s "home batches" premise (the two unfit/home batches) reduces to the empty-log batch and the laggard's one of the round; the control allowance is unchanged.
- mutation-controls (1b): `shells/stage-one-trim.json` forbid `home's data batches pass the cap and the fit check: no step of admission names home` (four mutants); `shells/trim-bound.json` `home's control frames are never reserved or refused...` and `...a batch with one data frame is a data batch`; `shells/home-trim.json` one definition of a control frame.
- obligation (2, `fix(writer,shard): the trim gate stays closed above 2U`): `TrimLedger::closed` is set by `enter` when the log above the trim point reaches `2U` and cleared only by `trim` when the log left is under `2U` (never by a root, an admission or a round end); `admit` refuses every shard but the laggard's one unspent batch while it holds. So a round that ends past `2U` leaves the gate closed, and the next round's control allowance is added to a log that is already refusing, not to an open one: the run premise "each round opens within `2U`" of `RTDB.Multi.TrimBound` is the gate's, as the gate is closed from the round that crossed `2U` until a trim brings it under. Liveness: a closed gate asks a trim round (`Sharded::trim_pending`, the lane's notify, and `shard_enforce_trim`'s trim without a flush), and the own gate's `trim_own` now trims before its early `continue`s, so no closed gate waits on a flush that is not due.
- mutation-controls (2): `shells/stage-one-trim.json` `the gate stays closed while the log is above 2U` (admission, closes at 2U, only a trim reopens, and a forbid on any other reopening), `shells/home-trim.json` (a closed gate asks a trim round, the round runs with no flush due, a lane asks it).
- obligation (3, `fix(writer,shard): the trim point advances only after a successful drop`): `TrimLedger::floor` (read as `committed_trim`) is the ledger's trim point and the frames it counts are those at or above it (`above`); it moves only in `commit_trim`, which `Sharded::trim_home_log` and `trim_own` call after `drop_covered_segments_through` / `ShardDatabases::trim` returned `Ok` (or when the own log has no drop to make). `TrimGate::begin_trim` ends the round and names the candidate `trim_point` and forgets nothing. A round whose `flush_shard` or publish failed after recording a root therefore leaves the ledger's trim point, its frames, its bytes above and its gate as they were: no root hides a frame the log still holds. This closes the third run premise of `RTDB.Multi.TrimBound` (the ledger's bytes above the trim point are the log's, whatever rounds failed).
- mutation-controls (3): `shells/stage-one-trim.json` `the ledger's trim point advances only after a successful drop` (begin forgets nothing, commit takes the given point, a forbid on any other write of the trim point) and `the log above the trim point is every frame the log still holds` (derived-from-roots mutant); `shells/home-trim.json` (home's commit follows its drop and only its success; a forbid on a commit before the drop); `shells/own-wake.json` (the own gate's commit follows its drop).
- note (trim-premises lane): the end-to-end regression "a failed publish does not raise the ledger's trim point" needs a store or log fault hook the repository does not have; the ledger and gate contracts are tested (`a_round_that_did_not_drop_leaves_the_ledger_s_trim_point_unchanged`, `the_gate_begins_a_trim_without_advancing_the_ledger_and_commits_it_after_the_drop`) and the call order in `trim_home_log` is bound by the shell rule.
- obligation (control classification, `fix(writer,shard): classify control frames by content, never by shape`): `RTDB.Multi.TrimBound`'s control frames are `shard::control::is_control_frame`: every `ShardRecord` variant, a `Beacon` all of whose sections are of a control family (bare beacons included), and a `TxBatch` that ships to the shards; a data frame is any other. The control allowance bounds exactly these. Mutants in `shells/home-trim.json` (classify by Beacon shape, add a wildcard).
- obligation (own gate, `fix(writer,shard): an own-log gate counts only frames its own log holds`): each gate's ledger holds only frames of the log it gates, and its roots are positions of that log: an own gate takes a root only above the shard's `Stream`; home's ledger takes every shard's root as a home position (`rooted_at`). A closed own gate asks its shard's flush. `shells/own-wake.json` `an own-log gate counts only frames its own log holds` (three mutants).
- obligation (one exemption per round, `fix(writer,shard): a round lands at most one unchecked batch, whatever its shard`): the unfit-batch term of `RTDB.Multi.TrimBound` is one per round for the whole gate, also when the laggard changes within the round; the round's one exemption is `TrimLedger::spent`, cleared by `end_round` alone. `shells/stage-one-trim.json` `a round lands at most one unchecked batch, whatever its shard`.

## XTDB source and replica framing retired (bx-framing, pass B X6-h)

- status: open (proof half: mark the Lean models below as having no product binding)
- cause: pass B §4 (`format::envelope` (+ `log_headers`) delete; `format::placed_admission` delete from RTDB, TB-47) and cross-pass X6-h (no pass decodes or emits an XTDB log or replica message) delete `rust/crates/format/src/envelope.rs`, `format/src/envelope/**` (`decoder`, `decoder_leaves`, `wire`, `framing_bytes`, `log_headers`, `prost_port`, `extension`, `chained`, `barrier`, `lineage`, `seal_header`, `intake`, `detached`), `format/src/stage_binding.rs`, `format/src/placed_admission.rs` and `xtdb/log/proto/replica-log.proto` with the source-log messages of `log.proto`.
  None had a producer outside rtdb-format.
  The Verus areas `framing_decoders`, `protobuf_wire_port` and `acceptance_stage`, the foreign-contract leaves `prost-log-message` and `prost-replay-payload` (`foreign_contracts/prost_replay.rs`, `prost.md`) and the link area `link/areas/framing_decoders` are deleted with the code they bound; their laws are gone by design (the bx-framing commit body carries the law table).
  The one SHARD-v1 law they carried that has a live owner, the recorded frontier of a root publication, moved to `shells/shard-image.json` on `fold-persisted/src/sections/catalog.rs` (`RootPublish`) with two mutants.
- files: `verification/rtdb/RTDB/Recovery/Framing.lean` (`boundedFieldEnd` lost its `link_bounded_field_end` link to `framing_decoders/bounds.rs`), `RTDB.Recovery` production-correspondence text naming `format/src/envelope/*`, `ReplicaFrame`, `SourceMessage`, `PlacedAttempt` or the log headers.
- obligation: drop the production-correspondence text naming the deleted files and mark `RTDB.Recovery.Framing` as a model of the retired XTDB framing with no product binding, or retarget it under pass P's `RTDB.History` redistribution (`Framing` is in its list) onto `rtdb-history`'s section decoding.
- maps-to: `verification/rtdb/TRACE.md` rows naming `format/src/envelope/*` (re-pointed in the same commit), pass P `RTDB.History`.
- mutation-controls: none survive; the deleted areas' controls (`framing_decoders`: 19, `protobuf_wire_port`: 2, `acceptance_stage`: 8) mutated only deleted code.

## SHARD-v2 V11: system time is non-decreasing in version (v2-time)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `verification/rtdb/RTDB/Core/History/Time.lean` (`cut_is_time` mounts a strictly increasing `batchTime`), `verification/rtdb/RTDB/Multi/HomeResume.lean` (grant time strictly above `previous`; emission, still true), `verification/rtdb/RTDB/Multi/{StreamMerge,StreamOrder,MultiplexedReplay,GroupCommit}.lean` (version order only; check none assumes time order), `verification/verus/system_time/{laws.rs,area.json}` (`advances` and its control `admit_a_tied_timestamp` describe the emission contract, which is unchanged; `SubmitFrame::decode` no longer calls `advances`), `rust/crates/tx/src/adapter/frame.rs` (`SubmitFrame::decode`), `rust/crates/tx/src/transact/state.rs` (`check_record`), `rust/crates/fold-persisted/src/persisted/batch_times.rs` (`batch_at`).
- obligation: replace the strict `batchTime` premise of `cut_is_time` by a monotone one, so a time names the last cut at or below it (`cut_at_time x = max {v | t v <= x}`) and two cuts with equal times are told apart by version; state the decoder and replay contract as `previous <= time` (a tie is admitted, a fall is refused) beside `assign`'s unchanged strict emission; check that the stream-order, merge and replay lemmas order by version alone.
- maps-to: SHARD-v2 §6 law V11, `shells/version-time.json`.
- mutation-controls: a decoder that refuses a tie (`time.0 <= last`), a lookup that answers the first version at the time, a feed that resumes at the first version above the time.

## SHARD-v2 §2: the §8 trim bound and its shells are deleted (v2-stage2 lane)
- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `verification/rtdb/RTDB/Multi/StageOneTrim.lean`, `verification/rtdb/RTDB/Multi/TrimBound.lean`, `verification/rtdb/RTDB/Multi/TrimAdmission.lean` and the `verification/rtdb/TRACE.md` rows naming `TrimLedger`, `TrimGate`, `control.rs` and the shells `stage-one-trim`, `home-trim`, `trim-bound`, `trim-admission`, `trim-root`.
- obligation: retire the three modules and their TRACE rows. Their code is deleted by SHARD-v2 §2 (TrimLedger, TrimGate, the 2U bound, `MAX_BATCH_BYTES`, `CONTROL_FRAMES_PER_ROUND`, the shared-log trim of home's log, `control.rs`). The five shells are removed with their selftests. Per-shard flush at `U` is now `Unpublished`/`UnpublishedGate` in `shard/src/owner/flush.rs` and needs no bound proof beyond N = 1's.
- maps-to: SHARD-v2 §2 (deleted: A1, A10, A19, the §8 trim laws), §8 Laws "Removed".
- mutation-controls: none survive; the shells' mutants mutated only deleted code. `own-wake` is rebound to `Sharded::{trim_own, publish, flush_shard, must_flush}` with mutants for the trimmed-through, own-root and U-flush rules.

## SHARD-v2 §2: stage-1 topology, multi-stream resume and `plan_exact` are deleted (v2-stage2b lane)
- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `verification/rtdb/RTDB/Repr/ShardImage.lean` (the part theorems `a_part_is_its_stream_through_the_read`, `an_exact_read_sees_every_version_at_or_below_it`, `each_version_is_read_from_its_owner` that bound `plan_exact`), `verification/rtdb/RTDB/Multi/HomeResume.lean` (`of_frames` folded several streams), `verification/rtdb/RTDB/Multi/{MultiplexedReplay,StageOneAdopt}.lean` if present, and the `verification/rtdb/TRACE.md` rows naming `plan_exact`, `adopt`, `take_back`, `merge_into_home`, `fail_over`, `tail_across`, `HomeResume.streams`.
- obligation: rebind the exact read to its v2 form: a shard's state at `v` is its newest root at or below `v` plus its own database's frames through `v` with home's global records over the same versions (`WriterCore::shard_head_through`, `fold_exact`, `own_tail`); `plan_exact`, `exact_suffix` and `ExactShard` are gone, and so is the stage-1 `adopt`/`take_back` pair (the receiver's copied tail is `adopt_own`, the merge's is `merge_own_into_home`). `HomeResume` resumes one stream, `stream: Option<Version>`, and `of_frames` refuses another stream's frame.
- maps-to: SHARD-v2 §2 (deleted: A1, A10, home as a multi-stream appender), V10, §8 Laws "Removed".
- mutation-controls: `shells/shard-image.json` lost its two `plan_exact` rules and their mutants; `home-resume`, `version-lease`, `split-handoff`, `shard-runtime`, `copied-tail`, `own-wake`, `idle-cover`, `adopted-replay`, `slot-ledger` were rebound with mutants (a home log that admits another shard's batch; `of_frames` taking another stream; an `own_tail` that reads below `through`; a park that merges one shard only).

## SHARD-v2 §2: the per-scope multiplexed replay is deleted (v2-stage2b lane)
- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `verification/rtdb/RTDB/Multi/MultiplexedReplay.lean` and the TRACE rows naming `FoldScope`, `Folds`, `folds`, `Committed::open_shard`, `fold_global`, `check_epochs`, `shard_frontier`; the shells `multiplexed-replay`, `aligned-switch`, `multi-replay`, `adopted-replay`, `copied-tail`, `cross-fold`, `cross-coordinator`, `receipt-handoff`, `shard-placement`, `shard-records`, `global-stamp`, `replica-restore`, `timed-global`.
- obligation: a replay of home's log folds home's stream whole (every frame is `Folds::All`); there is no shard scope, no `Global`/`Nothing` fold and no epoch check of another shard's frame, and a frame of another stream is refused. The shard-scope replay laws (a scope folds its own stream whole and home's through its globals; fold_global skips a rooted record; a shard replay opens with its root's frontier) are retired with their code; the exact fold of a shard's own database (`fold_exact`, `shard_head_through`) carries the global-record folding laws (`timed-global` is rebound to `fold_table_free_meta`).
- maps-to: SHARD-v2 §2 (deleted: A10), V10.
- mutation-controls: `multiplexed-replay` keeps the refusal of another stream's frame and the header-version index; `aligned-switch` keeps the switch and the witness fold; `multi-replay` keeps the park hand-back; `adopted-replay`, `copied-tail`, `cross-fold`, `receipt-handoff` keep their mutants rebound to home's own places (`ShardId::HOME`).

## SHARD-v2 §4: one `Xact` record replaces Slot / Settle / Apply / Void (v2-xact)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `verification/rtdb/RTDB/Multi/SlotLedger.lean`, `SlotHold.lean`, `LostEnding.lean`, `CrossSettle.lean`, `CrossCoordinator.lean`, `CrossFold.lean`, `GlobalGate.lean`, `TimedGlobal.lean`, `ShardFence.lean`, `VersionLease.lean`, `TrimAdmission.lean`; `RTDB/Erase/Receipts.lean` and `RTDB/System/Assumptions/ErasureSettlement.lean` only where they name the shard records; the TLA+ obligations of §4 and §7.
- obligation: restate the slot ledger as the `Xact` ledger (`shard/src/multi/xacts.rs`): X1 hold acknowledged before a committed `Xact` is admitted; X2 the coordinator's `Xact` only after every participant answered on a durable prefix (here `completeness(p, v - 1)` plus the acknowledgement); X3 the record always lands with outcome Commit or Refuse; X4 a participant's `Xact` / `Refuse` / `Void` copy keyed by `v` before any later frame (conservatively: no participant version above an open transaction until its copy); X6 the installed end reads the coordinator's stream; X7 the outcome is decided only by durability or the installed end; X8 `SLOT_WINDOW_MAX` drives liveness only; X10 a feed takes each participant's writes from the `Xact` once. Prove atomic outcome (V7') over `Xact` and copies, and A20 restated (a gating global's append waits for every `Xact` below it; a `Place` waits for the open transaction of a participant it involves). The Lean files above cite the shell files `slot-ledger`, `slot-hold`, `lost-ending`, `shard-cross-settle`; those rules now live in `xact-ledger`, `xact-hold`, `lost-copy`, `xact-refuse`, `cross-coordinator` and `cross-fold` (the citations were re-pointed mechanically in the same commit).
- maps-to: SHARD-v2 §4 (X1 to X10), §1 A20 restated, §6 timed cross-shard admission, §7 frame-validity condition 5; `verification/rtdb/shells/xact-ledger.json`, `xact-hold.json`, `lost-copy.json`, `xact-refuse.json`, `cross-coordinator.json`, `cross-fold.json`, `write-kinds.json`, `stream-merge.json`.
- lean-restate (v2-leanref, mechanical re-point of `slots.rs` to `xacts.rs` / `Home::ack_holds`): `SlotHold.lean` and `SlotLedger.lean` still state the SHARD-v1 slot laws; their statements must be re-stated for Xact X1 (the participant acknowledges the hold, `Home::ack_holds`) and X9 (`XactLedger`). SlotLedger's Settle / Apply / Void cases are retired by SHARD-v2 §4. status: todo.
- mutation-controls: every shell rule above carries a mutant in `verification/rtdb/shell_gate.py`; the Mark's V5' (a copy at u counts as its frame at u) and V9' stay with lane `v2-mark`.

## SHARD-v2 §5: the narrowed V6' gate (v2-gate)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `verification/rtdb/RTDB/Multi/GlobalGate.lean`, `TimedGlobal.lean` and the TRACE rows naming `GlobalGate`, `armed`, `gates_shard_grants`; `rust/crates/shard/src/multi/gate.rs` (`Armed`, `Reach`), `home.rs` (`reach_of`, `window_may_open`, `Home::await_window`, `ShardPort::grant` for `Home`).
- obligation: (a) a grant to a shard other than home takes no version above an uncommitted global of the visible class, and none above an uncommitted `Place` or `Stream` that names that shard (the receiving shard and the owners of the ranges moved; the shard named by a `Stream` or `Prepare`); a shard failover (a `Place` over the ranges the shard holds under epoch + 1) and a retention-only global gate nobody; (b) a grant to home never waits on a global; (c) the global asks of one grant batch take consecutive versions; (d) a new gate window opens only when one is already open, no shard other than home holds a grant in flight, or `gate_window_gap` sequencer rounds passed since the last window closed; (e) A20 and A21 are unchanged: a gating global's append waits for every `Xact` below its version, and a possibly-landed home global gates until recovery reads it back.
- maps-to: SHARD-v2 §5, §1 (A13, A20, A21); `verification/rtdb/shells/global-gate.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_the_v6_prime_gate_narrows_place_and_stream_batches_windows_and_spares_retention` (a Place gating every shard, a failover gating, a retention-only record gating, the window gap dropped or off by one, home gated, the batch taken one ask at a time).

## SHARD-v2 §3: the home Mark replaces the idle markers (v2-mark)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `verification/rtdb/RTDB/Multi/IdleCover.lean`, `MarkerBasis.lean`, `RefusedHoles.lean`, `LostResolution.lean`, `VersionLease.lean`, `MultiplexedReplay.lean`, `AdoptedReplay.lean`, `GroupCommit.lean`, `ShardRestore.lean`, `ShardCatalogs.lean`, `HomeResume.lean`, `ReplicaRestore.lean`, `CrossFold.lean`, `TimedGlobal.lean`, `RTDB/Writer/Sequencer.lean`, `RTDB/System/Execution/ErasureRead.lean` where they name `IdleMarker`, `is_idle_marker`, `mark_idle`, `close_holes`, `VersionLease`, `append_marker`, `MarkerMap` or `StreamIndexes`; the TRACE rows naming them; the TLA+ obligations of §7.
- obligation: replace the idle-marker cover (A7) and the invisible marker versions (A12) by the Mark: a Mark carries `w`, the lease and `last_grant` (a delta of the shards whose last grant changed, a full vector at every K-th Mark, the first, and in each home root checkpoint through the placement map); `last_grant_s` counts every version at which `s` owes a record, including a predicted participant of an `Xact` at its version `v`; V5': `s` is complete through `v` iff it has a frame at or above `min(last_grant_s, v)` in the earliest durable Mark with `w >= v` (plus the latest full vector at or before it), or is fenced past it, a participant's `Xact`/`Refuse`/`Void` copy counting as its frame at its version, and no "coordinator fenced therefore complete" shortcut; the Mark is written on demand, at lease extension and as a backstop only while a registration is live and a grant is unaccounted for, never while idle and never at N = 1; the lease is durable (the Mark landed) before any grant above it; a reseated home reads its open transactions from its Marks and decides each by its coordinator's stream through its installed end (X7), never by voiding it.
- maps-to: SHARD-v2 §3, V5', V7, §7 (frame-validity conditions 3 and 5), §8 (A7 and A12 removed); `verification/rtdb/shells/home-mark.json`, `version-lease.json`, `xact-ledger.json`, `stream-merge.json`, `fresh-read.json`, `lost-resolution.json`, `refused-holes.json`.
- mutation-controls: every `home-mark` rule carries a mutant in `verification/rtdb/shell_gate.py` (`test_home_s_mark_replaces_the_idle_markers_and_v5_prime_reads_it`): the earliest-Mark selection, `min(last_grant, v)`, the full-vector cadence, the delta rule, the unknown-lease floor, the owed participants, the three triggers, the backstop's two conditions, the no-timer and N = 1 forbids, and the reseat's read of its Marks.

## SHARD-v2 §7: home failover V9' and the zombie (v2-failover)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- owner: Codex
- files: a new TLA+ model `verification/rtdb/tla/HomeFailover.tla` with its `.cfg` (to be created), `verification/rtdb/RTDB/Multi/VersionLease.lean` and `HomeResume.lean` where they name the lease or the resume; `rust/crates/shard/src/multi/home/failover.rs` (`Registry`, `Takeover`, `Home::await_registration`, `Home::successor_registered`), `home.rs` (`admit_batch`, `Home::resuming`, the registry hold in `grant_for` and `grant_xact_for`), `home/own.rs` (`Home::beacon`, `owe_beacon`), `own_log.rs` (`OwnLogPort::follow`, `fail_over_own`, `submit`), `writer.rs` (`ShardWriter::register_home`, `check_grant`).
- obligation: a TLA+ model of home failover that includes the zombie, with a deposed home that keeps granting from the unused versions inside its lease. State: the old and new home epochs, the lease `(lease_v, lease_t)` of the last durable Mark, each shard's registered home epoch and Logkeeper epoch, the grants each home made, the frames each shard appended, the `Xact` ledger and the gating globals. Actions: the old home grants within its lease, the new home resumes above the lease and beacons every shard, a shard registers the new epoch, a shard is failed over after one detection interval and its successor registers, the new home grants and acknowledges, the zombie grants, a shard accepts or refuses a grant, a shard admits or voids a frame granted before it registered. Check (a) no frame granted under an old home epoch lands above the successor's first beacon version; (b) the new home acknowledges nothing until every shard has registered the new epoch or been failed over, and a shard that registered refuses a new grant of an older home epoch; (c) the five frame-validity conditions of §7 (version and time at or below the lease, the shard's Logkeeper epoch current, no grant above the lease, no grant to a shard other than home above an uncommitted gating global, every home-coordinated `Xact` the frame depends on at or below home's installed end) decide validity, and a frame that fails one is void and re-admitted; (d) strict serializability across the failover: the order of acknowledgements agrees with version order, and with per-shard registration instead of the every-shard rule the model has a counterexample (the zombie's `T2` at `v' <= lease_v` acknowledged after the new home's `T1` at `v > lease_v`); (e) N = 1 has no registry, Mark or lease, and fails over as today.
- maps-to: SHARD-v2 §7, §8 (V9'), §1 (A21: a possibly-landed home global keeps gating); `verification/rtdb/shells/home-failover.json`, `version-lease.json`, `shard-fence.json`, `home-resume.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_home_failover_registers_every_shard_before_it_grants_and_keeps_only_valid_frames` (the lease bounds off by one or dropped, the gating comparison flipped, the shard epoch and stream order checks dropped, a voided `Xact` admitted, the registry that never holds, a successor that never drops the dead seat's beacon or registers, the straggler list emptied, a grant that never waits on the registry, the current-epoch test relaxed, a registration that never reaches home, an old-epoch frame delivered after the beacon, a writer that lowers its registered epoch or accepts an older grant). The TLA+ model carries its own mutants: per-shard registration, a grant before every shard registered, a frame admitted above `lease_v`, and a zombie grant accepted after registration.
## Audit 7 S8: shard-owned due firing under a claim (sc-due)

- status: todo
- files: `rust/crates/cell/src/due_queue.rs` (`DueRegisters::{retime, announce, arm_sole, rebuild, current}`), `rust/crates/cell/src/due_runner.rs` (`report_due`, `DueRunner::{review_shards, run_shard, fire_work, fire_marker}`).
- obligation: (a) one invitation generation is fired at most once: a fire acts only after its CAS retires that generation (`retime(.., Attempt::Claim)`), and no other step re-indexes a retired generation; (b) no due is lost across a shard hand-off or a runner crash: at every step of `retime` the item is named by an indexed generation whose invitation is either a queue row or an entry of its shard summary's `publishing` set, which `rebuild`, `due_batch` and `repair_page` publish; (c) the act is bounded below the claim, so the successor never comes due while the act runs; (d) a report arms every invitation of its set before the record CAS, so the record never names an item the time index lacks.
- The foreign-source invitation obligation is archived with the [pre-removal S8 task](https://github.com/bijectionhq/rtdb/blob/723fad63497994a47db0aa2a93de13ee2389a6d5/PROOF-TASKS.md#audit-7-s8-shard-owned-due-firing-under-a-claim-sc-due).
- maps-to: `spec/control-plane.allium` `DueShardTenure`, `ClaimDueInvitation`, `ReportArmsInvitationsBeforeRecord`; `verification/rtdb/shells/due-report.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_due_report_never_falls_below_what_the_head_owes` (claim and current check dropped, the act's bound widened, ownership filter or per-batch rank check dropped, acquisition reconciliation dropped, generation filter or announcement dropped from `retime`, the retired row left behind, the sole-kind check weakened, a pool-wide relist injected).

## SHARD-v2 §4: the cross-shard `Xact` protocol in TLA+ (v2-model-laws)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- owner: Codex
- files: a new TLA+ model `verification/rtdb/tla/XactAtomic.tla` with its `.cfg` (to be created); `rust/crates/shard/src/multi/xacts.rs` (`XactLedger`), `home.rs` (`Home::ack_holds`, `grant_xact_for`, `decided_below`), `writer.rs` and `own_log.rs` (the participant's copy, `fail_over_own`), and the randomized model it mirrors, `rust/crates/shard/src/multi/tests/model/protocol.rs` with the checkers `laws::v7_xact_atomic` and `laws::v5_owed_completeness`.
- obligation: a TLA+ model of one coordinator C and participants over the version line, with one durable stream per shard. State: the sequencer's grant `(v, v + 1)` and its holds, each participant's acknowledgement, durable prefix and copies, C's stream and installed end, and the messages in flight. Actions: the grant, `Hold` and its acknowledgement, a participant's `Ready` once every grant below `v` is durable (X2), C's `Xact` append with outcome `Commit` or `Refuse` (X3), C's decision messages, a participant's copy (X4), a lost message of each kind, a coordinator crash before the append and between the append and the decision, a participant that times out and fails C over (X6, X8), and the successor's re-sent decisions. Check (a) V7': every participant has exactly one copy at `v`, `Xact` where C's `Xact` is durable with `Commit`, `Refuse` where it is durable with `Refuse`, `Void` where it is not durable at C's installed end, so the transaction commits everywhere or nowhere (X7); (b) X4: a participant appends no frame above `v` before its copy; (c) X1: the sequencer grants a participant nothing above `v` until it acknowledged the hold; (d) V5' for owed copies: a reader's completeness through `v` from the earliest Mark with `w >= v` never passes a participant whose copy at or below `v` is not yet durable; (e) A20: a gating global's append waits for every `Xact` below it. The §7 failover model (`v2-failover`) composes this one.
- maps-to: SHARD-v2 §4 (X1 to X10), §3 (V5', owed copies), §5 (A20), §8 (V7'); `verification/rtdb/shells/model-laws.json`, `xact-ledger.json`, `xact-hold.json`, `lost-copy.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_the_shard_v2_model_laws_bind_to_their_checkers` binds each law to its checker in the randomized model; the TLA+ model carries its own mutants: a participant that voids on timeout without failing C over, a copy written after a later frame, a grant above `v` before the acknowledgement, a Mark that omits owed participants, a coordinator process that appends after its successor took over.

## SHARD-v2 R4: the remote shard port's lost-reply semantics

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/remote/home_side.rs` (`HomeEndpoint`, `Resending`), `rust/crates/shard/src/multi/own/own_log.rs` (`OwnLogPort::{keyed, report, flush, deliver_held}`), `verification/rtdb/RTDB/Multi/LostOwn.lean`, `OwnWake.lean` where they name the port's calls.
- obligation: a call of an own-log port over a network that may lose any reply and repeat any request is equivalent to the same call over a lossless link: (a) a grant keyed `(shard, id)` is made once, whatever number of times its request arrives, and a repeated key answers the grant first made; (b) a mail batch is handed again until a report settles it, and a report settles it once, so a copy lands in the participant's log at most once per version (X4) and a landed copy is reported before the port asks for more mail; (c) a registration whose reply was lost expires and is never renewed; (d) no decision reads how long a repeat took. Extend the TLA+ model of §4 (X1 hold-ack, X3/X6 decision delivery) with a lossy channel between the participant and home, and check that V5' completeness and X7 atomicity still hold.
- maps-to: SHARD-v2 §0 R4, §3, §4 (X1, X4, X6), §7; `verification/rtdb/shells/remote-port.json`, `lost-own.json`, `home-failover.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_every_remote_shard_call_is_keyed_or_idempotent_and_safe_under_a_lost_reply` (the grant memo bypassed, the memo forgotten below the wrong key, a pending batch dropped on handing, a report settling a batch twice, a lost call not repeated or any error repeated, a port's grant not keyed, the outbox not flushed first), `test_a_database_of_one_shard_runs_no_shard_endpoint_and_nothing_listens`, `test_no_shard_peer_call_decides_on_a_clock`.

## Pass D kernel step: the disposal gate no longer awaits predicates (px-erase)

- status: todo
- cause: owner ruling 2026-12-10 ("Go for it"): the predicate-erase family is deleted. `rust/crates/reclaim/src/kernel_step.rs` loses `DisposalFacts.predicates_resolved` and `Disposal::AwaitPredicates` (every caller passed `true`), and `rust/crates/reclaim/src/disposal.rs` loses `DisposalEvidence.predicates_resolved` and `AwaitReason::PredicateResolutionPending`. The spec fns `absent_drop`, `swept_clear` and `retire_of` in the same file lose the conjunct and the branch, so `disposal_of` and `disposal_step` still agree.
- files: `verification/verus/reclaim_kernel_step/laws.rs` (lines 52, 139, 165–178: `retire_and_gone_resolve_predicates_and_cover_every_ending` and the obligation 3 law name `facts.predicates_resolved`, which no longer exists, so the area does not verify until repointed), `verification/verus/reclaim_kernel_step/area.json` (line 42 names that law), `verification/rtdb/RTDB/Reclaim/Kernel.lean` (`Evidence.predicatesResolved` at 207, `absentDrop` 239, `swept` 245, `.predicateResolutionPending` at 260 and 894, theorems at 599, 637, 658, the fixture at 804), and TRACE.md line 178 ("every ending resolves its predicates before Retire").
- obligation: repoint, do not weaken. The surviving law is obligation 5's coverage half: every ending that does not skip coverage awaits certified coverage before Retire, only Unborn and an UnsealedFork at its inherited cut skip it, and Gone needs swept evidence with coverage known or skipped. Rename the Verus law (for example `retire_and_gone_cover_every_ending`) and drop the `predicates_resolved` conjuncts and the `predicateResolutionPending` await from the Lean model and its theorems; obligation 5 in the Pass D kernel entry above reads "only Unborn and UnsealedFork (end == inherited cut) skip coverage".
- maps-to: shells disposal-tombstone (law renamed "every EndKind awaits its coverage before Retire and only Unborn and UnsealedFork skip it"), reclaim-kernel-step, reclaim-wiring.
- mutation-controls: the area's existing controls that do not name predicates (a drop skipping coverage, a hold lapsed on local time, the own-root conjunction weakened) still fail; shell_gate.py keeps the coverage mutants (`EndingStep::Dropped => true`, `EndingStep::Lost(_) => true`, `UnsealedFork { .. } => true`, the `AwaitCoverage` check deleted) and the eight swept-conjunct mutants.

## SHARD-v2 R12: a handoff carries the deadline slots of its places (v2-slots-move)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: `ShardWriter::carry_slots` now runs before the receiver's `Adopted` in `adopt_tail`, `finish_merge_own` and `merge_remote`, and `ShardPort::adopt_slots` / `HomeLog::{moved_slots, adopt_slots}` move the row-deadline slots of the moved places into the receiver's database head (SHARD-v1 V8: the receiver's state for the moved places equals the giver's, deadline slots included).
- files: `rust/crates/shard/src/multi/writer/adoption.rs` (`ShardWriter::carry_slots`), `rust/crates/shard/src/multi/own/own_log.rs` (`adopt_tail`, `finish_merge_own`), `rust/crates/shard/src/multi/remote/topology.rs` (`merge_remote`), `rust/crates/shard/src/owner/home/log.rs` (`HomeLog::{moved_slots, adopt_slots}`), `rust/crates/fold-persisted/src/row_deadlines.rs` (`RowDeadlineIndex::{moved_slots, stage_handed}`).
- obligation: extend the V8 handoff statement (`ShardedOrder.tla`, the adopted-replay laws) so the receiver's deadline-slot map restricted to the moved places equals the giver's at the `Place`, and a repeat of the handoff changes nothing (keyed by the `Place` version). No law of the ordering model changes; the slot map is a state component beside the folded rows.
- maps-to: SHARD-v2 R12, SHARD-v1 V8; `verification/rtdb/shells/shard-slots-move.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_row_deadline_slot_moves_with_its_place_and_a_missing_one_is_a_fault` (no carry before `Adopted`, the receiver's stale slots kept, the unmoved places carried, the carry not published by head CAS, a missing slot a quiet end).

## SHARD-v2 R1: a shard's collected prefix is evidence for the history floor receipt (v2-floor-evidence)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: `ShardPlacement` keeps the databases a shard's stream left (`retired`, snapshot field 12), `Sharded::collection_evidence` joins each shard's certified collection onto home's line, and `FlushRead::collect` hands it to `collect_confirmed_with_shard_evidence`.
- files: `rust/crates/fold-persisted/src/history/shard_placement.rs` (`stream`, `retired_of`), `rust/crates/shard/src/multi/collection_evidence.rs` (`home_line`), `rust/crates/shard/src/multi/sharded.rs` (`collection_evidence`, `storage_view`, `collect_own_databases`), `rust/crates/writer/src/multi/flush.rs` (`collect`).
- obligation: a floor receipt (`collected_before` reaching the raise) implies every shard's every storage incarnation through the placement epoch has collected below the raise: the minimum over the current database's mapped position and the retired databases, each gone, is at or above the raise.
- maps-to: SHARD-v2 R1, A13, A21; `verification/rtdb/shells/floor-evidence.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_shards_collected_prefix_is_evidence_on_homes_line_for_every_storage_incarnation` (a retired incarnation not required gone, a silent shard assumed collected, the root's through taken inclusively, no evidence passed, the epoch dropped).

## SHARD-v2 R1: a retired shard database is driven to its disposal receipt, and every shard segment drop is journalled (v2-disposal)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: a merge left a retired shard database undisposed beyond the log's end, and a shard's trim dropped segments without a drop intent, so the settled extents never tiled the log and the floor receipt stayed pending.
- files: `rust/crates/writer/src/multi/cut_evidence.rs` (`drop_journalled_segment`), `rust/crates/shard/src/multi/own/own_db.rs` (`trim`, `drive_disposal`), `rust/crates/shard/src/multi/sharded.rs` (`collect_own_databases`), `rust/crates/writer/src/reclaim.rs` (`dispose_ended`).
- obligation: a floor receipt at N > 1 implies every retired shard database's disposal receipt is published, whose settled segment extents tile its whole log; every segment of a shard database that leaves the log leaves through a recorded drop intent.
- maps-to: SHARD-v2 R1, A13, A21; `verification/rtdb/shells/shard-disposal.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_every_shard_segment_drop_is_journalled_and_a_retired_database_is_driven_to_its_receipt` (trim without the journal, a drop before its record, a settle before the drop, a retired database never driven, Pending read as Gone).

## SHARD-v2 §2: a receiver database holds nothing before its Place (v2-prepared)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/writer/adoption.rs` (`require_placed`), `rust/crates/shard/src/multi/sharded.rs` (`collect_own_databases`, `split`), `rust/crates/fold-persisted/src/history/shard_placement.rs` (`prepare`, `stream`, `unplaced`)
- obligation: no write into a receiver database (deadline slots, Adopted, re-admitted files) precedes the Place that names its shard; a database prepared for a shard no Place names is retired or unplaced and holds no frame.
- maps-to: SHARD-v2 §2, R1; `verification/rtdb/shells/receiver-placed.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_receiver_database_holds_nothing_until_its_place_is_durable_and_an_unplaced_one_is_disposed_of`.

## SHARD-v2 R28: a handoff carries the kept-total counts of its places (v2-carry-trim)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: `ShardWriter::carry_kept_totals` runs before the receiver's `Adopted` in `adopt_tail`, `finish_merge_own` and `merge_remote`, reading the giver's head (`DbHead::moved_carries`) and making the receiver's kept counts at the moved places exactly the giver's (`DbHead::with_handed_carries`), so an erase the giver's log was trimmed past still reaches the receiver.
- files: `rust/crates/shard/src/multi/writer/adoption.rs` (`carry_kept_totals`), `rust/crates/shard/src/multi/own/own_log.rs`, `rust/crates/shard/src/multi/remote/topology.rs`, `rust/crates/fold-persisted/src/history/erasure.rs` (`moved_carries`, `with_handed_carries`).
- obligation: extend the V8 handoff statement (`ShardedOrder.tla`, the adopted-replay laws) so the receiver's kept-count map restricted to the moved places equals the giver's at the `Place`, whether the giver's counts come from its root or its tail, and a repeat of the handoff changes nothing (keyed by the `Place` version).
- maps-to: SHARD-v2 ix-guard R28, SHARD-v1 V8; `verification/rtdb/shells/shard-kept-totals.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_kept_total_carry_moves_with_its_place_from_the_givers_head_not_its_tail_alone` (the carry read from the tail alone, the stale copy kept, an unmoved place carried, no carry before `Adopted`, the repeat not idempotent).

## SHARD-v2 R28: a handed carry is durable before the receiver's Adopted (v2-carry-durable)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: a split's receiver root, listed in the root of roots, and a merge's home root hold the folded kept-total counts before `Adopted` is appended (`ShardWriter::publish_carries`, `Sharded::split`, `finish_merge_own`, `merge_remote`), and the giver's database is disposed of only after.
- files: `rust/crates/shard/src/multi/sharded.rs` (`split`), `rust/crates/shard/src/multi/own/own_log.rs` (`stage_adoption`, `finish_merge_own`), `rust/crates/shard/src/multi/remote/topology.rs` (`merge_remote`), `rust/crates/shard/src/multi/writer/adoption.rs` (`publish_carries`).
- obligation: in the V8 handoff statement, an `Adopted` in a receiver's log implies the receiver's newest listed root holds the kept counts of the moved places equal to the giver's at the `Place`, and a disposal of the giver implies the same.
- maps-to: SHARD-v2 ix-guard R28, SHARD-v1 V8; `verification/rtdb/shells/shard-kept-totals.json`, `copied-tail.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_kept_total_carry_moves_with_its_place_from_the_givers_head_and_is_durable_before_adopted` (publish dropped, published after `Adopted`, the dispose gate removed, no flush passed, `adopt_own` used for a split).

## Wave 46 I9 signed SQL section proof bindings

- status: todo
- Round 27 converged 3 and 15 and wave 46 I9 remove owner-pack member offsets, ordinal document windows, ordered valid-time block coordinates and page slots, and replay-block receipts. The `search_member`, `search_windows`, `ordered_replay`, `verification/ordered-index/domain.rs`, and `verification/ordered-index/seek.rs` proof inputs remain available for the formal verification pass. Their source helpers are no longer mounted in the runtime crates.
- Move the surviving `search_windows` conservative-impact obligation from `extend_impact` in `rust/crates/search/src/rank_windows.rs` to `Weights::term_bound` in `rust/crates/text/src/score/weights.rs` and the signed posting inputs in `rust/crates/search/src/plugin.rs`. Control the switch to unit statistics, a substituted frequency or length, and omitted rounding padding with the `sort-cutoff` shell mutants.
- Move the surviving ordered seek obligation from packed `partition` and `slot` in `rust/crates/ordered-index/src/seek.rs` to `IndexRead::entries_bitemporal` in `rust/crates/index/src/section.rs` and the signed range construction in `rust/crates/ordered-index/src/plugin.rs`. Cover both half-open endpoints and a range that nets an earlier version against a later retraction. Mutate the exclusive endpoint to inclusive and skip the retraction.
- Move the surviving `ordered_replay` completeness obligation from `classify_replay_block` and `replay_complete` in `rust/crates/ordered-index/src/replay_coverage.rs` to `section_coverage` and `repaired_sections_at` in `rust/crates/fold-persisted/src/index.rs`. Preserve the existing `section-coverage` and `pin-floor` controls for a missing live or file section, treating missing sections as empty, and incomplete owner evidence.
- Map these obligations to `spec/search.allium`, `spec/ordered-index.allium` and `spec/index.allium`. Retire only the packed-format assertions when the formal pass rebinds the surviving laws.

## SHARD-v2 R55: the sequencer judges a submission's window at grant; the requested-time machinery is unreachable

- status: todo
- cause: `Sequencer::grant_on` sets `Grant::fit` from `TimeWindow::fit` of the assigned instant, and home returns it on every grant (`ShardGrant::fit`). `TimeReq::Hint`, the `lead` argument of `system_time::assign` and `TimeRefusal::{NotAfterPredecessor, LeadsTooFar}` have no builder (RECONCILED-52 item 2 deletes them), yet they stay: `system_time.rs` is mounted by Verus, `verification/traces/temporal.tsv` holds their Lean cases, and `rtdb.shard.v1` (`Ask.Hint`, `TimeRefusal.Kind`) and `rtdb.data.v1` (`Refusal.NotAfterPredecessor`, `LeadsTooFar`) are pinned.
- files: `rust/crates/tx/src/time_window.rs`, `rust/crates/writer/src/multi/sequencer.rs` (`grant_on`), `rust/crates/tx/src/system_time.rs`, `verification/rtdb/RTDB/Core/History/Time.lean`, `verification/traces/temporal.tsv`.
- obligation: add the window verdict to the V11 statement (the assigned time is the line's, never the submission's; `fit` is Late iff at >= before, Early iff at < not_before and not Late, and the verdict never changes the assigned time or the slot taken). Then drop `Hint`, `lead` and the two dead refusals from the Verus spec and the Lean model, regenerate the temporal trace without them, and delete them from `system_time.rs`, `codec.rs`, `tx::adapter` and `outcome.rs` (the wire values stay reserved).
- maps-to: SHARD-v2 §6 V11, RECONCILED-52 item 2; `verification/rtdb/shells/time-window.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_time_window_is_filled_at_grant_and_an_impossible_one_is_refused_by_kind`.

## SHARD-v2 R56 X18: only the settled scoped erase prefix advances the masking mark

- status: todo, first in the final verification pass with the other R56 obligations.
- Reconstruct the book from every durable scoped grant through home's installed end and the live masking mark.
- Prove that the mark never passes an unresolved lower grant, or a committed lower grant without an entry built from all its authenticated copies.
- Model a crash after sealing the entry, after publishing its keys and after raising its mark.
- Prove that each retry preserves the exact evidence and that the successful acknowledgement follows the observed mark.
- maps-to: R56 final note K7–K8/X18, `spec/erasure.allium` `ScopedErasePublication`, `verification/rtdb/shells/scoped-erase-publication.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_scoped_erase_publication_waits_for_the_complete_durable_prefix`.

## SHARD-v2 R56: a read-only participant owes no copy and takes no hold

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: `XactLedger::decide` releases a participant of a committed `Xact` whose share is empty with no copy, so `holds`, `open_through`, `owed_entries` and the X9 floor stop counting it at the decision; a shard the transaction only reads is never a participant. The model (`model/protocol.rs`, `model/laws.rs`) still owes every participant of a commit its copy (`CopyOf::Xact`), and `XactAtomic.tla` and the V5' statement count every participant.
- files: `rust/crates/shard/src/multi/xacts.rs` (`decide`), `rust/crates/shard/src/owner/writer/cross.rs` (`cross_participants`), `rust/crates/shard/src/owner/reads/peers.rs` (`PeerContext::state_at`), `rust/crates/shard/src/multi/tests/model/protocol.rs`, `rust/crates/shard/src/multi/tests/model/laws.rs`.
- obligation: restate V7' and V5' so a participant with an empty share of a committed transaction owes no copy and is complete through `v` once the decision is durable (its stream has no frame at `v`), and X4/X5 bind only participants with a non-empty share; a `Refuse` and a `Void` stay copied by every participant. Add the read-only case to the model's commit step and to `XactAtomic.tla` (a reader's later writes take versions above `v`; atomicity is unchanged because the reader's rows are untouched).
- maps-to: SHARD-v2 §4 X2, X4, X5, X9, V5', V7'; `verification/rtdb/shells/read-only-participant.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_read_only_participant_takes_no_hold_no_copy_and_owes_no_version`.

## SHARD-v2 R56: a cross-shard transaction shares its grant and append with the writes queued ahead

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: `Home::grant_xact_for` grants `joined` single-shard writes and the framed `(v, v + 1)` in one sequencer round, so the writes' versions are contiguous with `v`; the coordinator appends their frames and its `Xact` as one `FrameBatch`. The waits-for argument that keeps X2/X4 deadlock free (every wait goes to a strictly lower version) relies on that contiguity: a separate grant for the writes would let another coordinator's transaction take a version between theirs and `v`.
- files: `rust/crates/shard/src/multi/home.rs` (`grant_xact_for`), `rust/crates/shard/src/owner/writer/cross.rs` (`transact_cross_after`, `cross_attempt`), `rust/crates/writer/src/speculation.rs` (`withdraw_from`), `rust/crates/shard/src/multi/tests/model/protocol.rs`.
- obligation: extend V7' and the TLA+ model `XactAtomic.tla` with a coordinator whose one append holds its single-shard frames below `v` and the `Xact` at `v + 1`: the atomicity of the `Xact` is unchanged (the writes below `v` are independent of its outcome, and land on a `Refuse` too), X4 holds (no frame above `v` before the `Xact`), and the waits-for relation over versions stays acyclic. Add the grouped step to the model's coordinator and a mutation control that grants the writes in a separate round.
- maps-to: SHARD-v2 §4 X1, X2, X4, X5, V1, V7'; `verification/rtdb/shells/xact-grouped.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_cross_shard_transaction_shares_its_append_with_the_writes_queued_ahead_of_it`.

## SHARD-v2 R58: V5' over the owners of a read's places

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: a feed or a typed read over explicit places is now bounded by the complete-through of those places' owners alone (`owners_between`, `ShardReads::owners_of_places`, `merge_streams_over`), not every shard's, and a read across owners now carries a cut certificate (home's Mark at or above the cut plus each touched owner's seal, `CutCertificate::verify`). The model and the TLA+ Mark model state V5' only over every shard.
- files: `rust/crates/shard/src/multi/remote/stream_merge.rs` (`merge_streams_over`), `rust/crates/shard/src/multi/marks.rs` (`Marks::frontier` over a subset), `rust/crates/shard/src/owner/reads/fresh.rs` (`owners_of_places`), `rust/crates/shard/src/owner/reads/evidence.rs` (`CutCertificate::verify_with`), `rust/crates/fold-persisted/src/history/shard_placement.rs` (`owners_between`).
- obligation: restate V5' for a subset S of shards: S is complete through v iff each s in S has a frame at or above min(last_grant_s, v) or is fenced past it, whatever the other shards hold; a feed over the places of S passes no version above that, and a place that moves inside the window contributes its giver and its receiver (`owners_between`). State the certificate's soundness: a certificate that verifies proves each touched owner complete through v from a Mark with w >= v. Add the subset reader and a stalled unselected shard to the model's V5' law, with a mutation control that reads a subset's frontier from a shard outside it.
- maps-to: SHARD-v2 §3 V5', RECONCILED-52 items 3 and 9; `verification/rtdb/shells/owner-scoped-reads.json`, `verification/rtdb/shells/cut-certificate.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_feed_or_read_over_places_waits_only_on_those_places_owners`, `::test_a_cut_across_owners_carries_a_certificate_that_checks_the_mark_and_every_owner_s_seal`.

## SHARD-v2 R57: ownership by cell, a cell is never owned by two shards at one cut

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: the placement map is an interval map over the 64-bit cell space (`iid[0..8]`), not over four-byte prefixes; `owner(Place)` and `owner_at(Place, ..)` are deleted for `owner_at(Cell, ..)`, `owners_at` and `sole_owner_at`; a `Place` range may begin or end inside a place (`PlaceRange::Cells`), and the trail is validated in canonical form (no cap on slices; adjacent ranges of one owner join).
- files: `rust/crates/fold-persisted/src/history/shard_placement.rs`, `rust/crates/fold-persisted/src/read/partition_share.rs`, `rust/crates/shard/src/placement/tiling.rs`, `rust/crates/tx/src/transact.rs` (`retaining_places`), `rust/crates/shard/src/owner/writer.rs` (`route`, `row_cells`), `rust/crates/shard/src/multi/topology/handoff.rs`; Lean mounts `RTDB/Multi/{ShardPlacement,ShardShares,SplitHandoff,AdoptedReplay,ReceiptHandoff,WriteKinds,CrossCoordinator,CopiedTail,ShardFence}.lean`.
- obligation: restate the placement map over cells: the carved map gives each cell exactly one owner at every cut (so `owners_at` tiles a place's `2^32` cells and the whole `2^64` cells with no gap and no overlap), a Prefixes range is the cells `[s << 32, e << 32)`, a failover over the same cells (compared as joined ranges) gates nobody, and the tiling check (each owner names its cells at the pinned cut; the union tiles the window) refuses a gap or an overlap; the slice bound holds of every folded map.
- maps-to: SHARD-v2 R57 §1 to §4, §7; `verification/rtdb/shells/{cell-aligned,cell-owner,cell-tiling,no-place-owner,one-placer}.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_place_range_boundary_is_always_a_whole_cell`, `::test_a_cell_is_never_owned_by_two_shards_at_one_cut`, `::test_the_owners_answers_tile_the_cell_space_at_the_pinned_cut`, `::test_no_site_asks_a_place_for_its_owner`, `::test_derived_entries_take_their_base_rows_cell_through_one_placer`.

- status: todo
- files: `verification/rtdb/RTDB/Multi/{SplitHandoff,AdoptedReplay,OwnWake}.lean` (mounting `rust/crates/shard/src/multi/writer/adoption.rs`, `read.rs`, `remote_peers.rs`)
- obligation: restate the handoff with a bound snapshot: the receiver's slots for the moved places equal the giver's at a re-read taken after the receiver held them, a giver that kept changing is refused and nothing is adopted; and the deadline holder of a moved cell is answered only once the receiver's stream holds the `Adopted` of (or a listed root above) the custody `Place`
- maps-to: SHARD-v2 R63; `verification/rtdb/shells/deadline-adopted.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_deadline_holder_is_answered_only_after_adoption_and_its_snapshot_is_bound_to_the_handoff`.

## SHARD-v2 R57 §5 to §7: range-filtered handoff, guards at every owner, holds at the source cell

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: a handoff may move a cell range inside a place; a claim over a placed table commits as an Xact over every owner of a split place (`claims::split_owners`, `cross_participants`); a held copy is kept and decided by the owner of its source row's cell (`hold_source`); the placement trail is canonical form without a slice cap and shares structure (`imbl::OrdMap`).
- files: `rust/crates/shard/src/multi/topology/handoff.rs`, `rust/crates/shard/src/placement/footprint.rs`, `rust/crates/shard/src/writer/{adoption,cross}.rs`, `rust/crates/tx/src/typed/hold_places.rs`, `rust/crates/tx/src/transact.rs`, `rust/crates/fold-persisted/src/history/shard_placement.rs`
- obligation: a row, slot and index entry move to exactly one of giver and receiver by the cell of the base row, and no place aggregate moves with a slice; adopting twice or crashing between steps leaves one owner per cell; `join` keeps the map canonical and `owners_at` still tiles each place.
- maps-to: SHARD-v2 R57 §3, §5, §6, §7; `verification/rtdb/shells/{slice-handoff,cell-owner,shard-placement}.json`.
- mutation-controls: `slice-handoff.json` mutants in `test_a_range_inside_a_place_is_handed_off_per_row_and_per_entry_and_guarded_at_every_owner`.

## SHARD-v2 R41/R43/R49/R62 read-side needs: one cut for a witness's owners, the certified cut, cursor holds

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: a witness over places and a membership group on several owners is judged on one pinned cut by one merge of every owner's part (live and ordered), a database of shards certifies a cut under home's tenure (one Mark covering the newest grant), and a change-feed cursor hold clamps every owner's floor and `collected_before` until its fixed deadline.
- files: `rust/crates/shard/src/owner/reads/witness.rs`, `rust/crates/shard/src/owner/reads/pinned.rs`, `rust/crates/shard/src/owner/writer/cross.rs`, `rust/crates/shard/src/multi/reads/certified.rs`, `rust/crates/shard/src/multi/home.rs`, `rust/crates/shard/src/multi/home/cursor_holds.rs`, `rust/crates/shard/src/owner/reads/change_scan.rs`, `rust/crates/shard/src/placement/custody.rs`, `rust/crates/tx/src/transact.rs` (`OwnerJudgment`).
- obligation: (1) a witnessed guard's verdict at version v equals the merge of every owner's parts at v-1 (membership owner included, even with no data and no share) judged once, and equals the unsharded verdict at N = 1; (2) a certified version is at or above every decision acknowledged before the call, and only the current home tenure can answer it; (3) the cursor floor is the minimum of live holds, monotone under acknowledgement, never renewed, and `collected_before` never exceeds it; (4) a merged change page never contains an event above the position an unfinished owner reached.
- maps-to: SHARD-v2 R41, R43, R49, R61, R62; `verification/rtdb/shells/{witness-owners,certified-cut,cursor-hold,change-scan}.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_witness_is_judged_over_every_owner_of_its_data_and_membership_under_one_cut`, `::test_a_certified_cut_is_one_round_of_home_s_tenure_pinned_at_its_exact_version`, `::test_a_cursor_hold_clamps_every_owner_until_its_fixed_deadline`, `::test_an_owner_scan_stops_inside_a_commit_and_a_merge_never_outruns_an_owner`.

## SHARD-v2 R63: the placement map carries the durable adoption evidence

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: a deadline holder of a moved cell is judged by the placement map alone (`ShardPlacement::custody_at`): home folds each receiver's `Adopted` as an `Adoption` control record (log tag 58), so the cell's hot-home replay, a follower and a recovered home give the verdict the shard's own readers give.
- files: `rust/crates/fold-persisted/src/history/shard_placement.rs`, `rust/crates/shard/src/owner/reads/fresh.rs`, `rust/crates/shard/src/multi/home/adoption.rs`, `rust/crates/shard/src/multi/home.rs`, `rust/crates/tx/src/replay.rs`
- obligation: a cell moved by a `Place` is answered by its owner only at cuts at or above the version of an `Adoption` of that `Place` by the owner, or once a listed root of the owner lies above the `Place`; an `Adoption` is recorded only for a placed shard and a `Place` the map folded below it, and a repeat changes nothing; every `Adopted` that lands is eventually recorded (the landing hook, or the repair on attach), and a restart from a root loses none.
- maps-to: SHARD-v2 R63; `verification/rtdb/shells/deadline-adopted.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_deadline_holder_is_answered_only_after_adoption_and_its_snapshot_is_bound_to_the_handoff`.

## SHARD-v2 R61/R62 durable row addresses and cursor re-enrollment

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: a database of shards appends the payload-free address of each row event with its commit, which a scan admits by cell at the cut and by label; and a consumer near the lapse of its cursor hold enrolls a fresh one that supersedes the old.
- files: `rust/crates/tx/src/transact/db_writer.rs`, `rust/crates/fold-persisted/src/sections/addresses.rs`, `rust/crates/shard/src/owner/reads/change_scan.rs`, `rust/crates/shard/src/placement/custody.rs`, `rust/crates/history/src/history_pin.rs`, `rust/crates/shard/src/multi/home/cursor_holds.rs`, `rust/crates/writer/src/multi/backup.rs`.
- obligation: (1) an address names exactly the row events of its commit, holds no payload, and routes to the owner of its cell at the cut, whatever a purge did to the images, and retains no row key, label or cell in what a consumer is delivered (R61: no erased key material); a marker of a governed table reaches only a reader covering the whole table; (2) a re-enrollment never lowers the held cut, never ends before the hold it supersedes and never extends that hold's deadline: the floor is monotone across it and no version is uncovered at any keeper time.
- maps-to: SHARD-v2 R61, R62; `verification/rtdb/shells/{row-addresses,change-scan,cursor-hold}.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_row_address_is_authored_with_its_commit_by_a_database_of_shards_and_holds_no_payload`, `::test_a_change_scan_admits_a_marker_only_to_a_reader_covering_the_table`, `::test_a_cursor_re_enrollment_supersedes_its_hold_and_is_held_on_every_owner`.

## SHARD-v2 R57 §3: a router of a split place changes by one Xact; calibration is per owner

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: lane 2 ordered a router change at each owner of a split place one after another, so a read between two owners' orderings routed through an activation some owners held and others did not, and each owner staged its own generation id.
- files: `rust/crates/shard/src/owner/writer/cross.rs`, `rust/crates/shard/src/owner/writer/routers.rs`, `rust/crates/shard/src/multi/sharded.rs`, `rust/crates/tx/src/log_entry.rs`, `rust/crates/tx/src/typed/router_maintenance.rs`, `rust/crates/tx/src/transact/decide/router.rs`
- obligation: (1) a stage, activation or taint of a generation of a place whose `owners_at` holds more than one shard commits at every owner at the one version `v` of its `Xact`, or at none (X3/X4 instantiated with the router shares); (2) every owner holds the same generation id; (3) a calibration row names the database that measured it, an owner's maintenance treats any other as a seed, and an owner's measurement samples only rows of cells it owns; (4) at N = 1 the router path and the sample are today's.
- maps-to: SHARD-v2 R57 §3; `verification/rtdb/shells/{shard-routers,shard-calibration}.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_router_generation_is_its_place_s_and_its_owner_orders_it_and_every_holder_retires_its_copy`, `::test_calibration_is_per_owner_and_a_copied_calibration_only_seeds_the_receiver`.

## SHARD-v2 R52/R53: an erase's follow-ups are owner-targeted dues

- status: todo
- cause: `DuePurpose` gains `AfterErase(AfterErase)` and `DueKey::AfterErase`; it joins by the default arm (`(a, _) => a`) as `ResolveFamily` does, so the `Purpose` model of `RTDB/Due/Report.lean` needs no new case, but its binding inventory should name the variant as joined by the default arm.
- files: `rust/crates/writer/src/due.rs`, `rust/crates/cell/src/due_queue.rs`, `rust/crates/cell/src/due_runner.rs`, `rust/crates/cell/src/due_runner/node_executor.rs`, `rust/crates/writer/src/multi/erasure.rs`
- obligation: a follow-up is armed once per (erase position, owed kind, owner, placement version) before the masking mark passes the erase; a fire whose owner's witness is recorded changes nothing and wakes nothing; the pool-level erase job wakes no database.
- maps-to: SHARD-v2 R52, R53; `verification/rtdb/shells/erase-follow-up-dues.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_an_erases_follow_ups_are_owner_targeted_dues_and_the_erase_job_wakes_nothing`.

## SHARD-v2 R44 kept-event identity and the settle-once ledger

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: a database of shards carries, with each kept count an erase ends, the counted event's identity and expiry evidence; the owner of the erased row's cell at the erase cut settles it into its partial once per (event, place), through replay, repeated shares, resolution folds and handoff.
- files: `rust/crates/index/src/kept_total.rs`, `rust/crates/tx/src/transact/{db_writer,candidate,outcome}.rs`, `rust/crates/tx/src/log_entry.rs`, `rust/crates/fold-persisted/src/history/erasure.rs`, `rust/crates/shard/src/owner/reads/exact.rs`, `rust/crates/shard/src/multi/writer/resolve.rs`, `rust/crates/shard/src/multi/writer/adoption.rs`.
- obligation: (1) for every place, the kept total summed over its owners' partials counts each counted event at most once, whatever sequence of replays, share copies, resolution folds, failovers and handoffs presents it; (2) an event is settled only where its identity names the record that ends it, the erased row, version, place, projection section and generation, and the owner of the row's cell at that cut, with expiry evidence showing the row unexpired there; any other is refused before anything settles; (3) at N = 1 no event is carried and the kept counts equal today's.
- maps-to: SHARD-v2 R44 (needs file R44), R57 §3.1; `verification/rtdb/shells/kept-settlement.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_kept_event_settles_once_per_place_and_only_an_authenticated_identity_settles`.

## SHARD-v2 R51 owner corrections settle once per (decision, owner)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: a placed head applies an owner's numeric text-erase corrections through a settle-once ledger keyed by (decision version, owner), and the R44 settle-once ledger of a place moves with every handoff touching it.
- files: `rust/crates/fold-persisted/src/history/erasure.rs`, `rust/crates/tx/src/transact/db_writer.rs`, `rust/crates/shard/src/multi/writer/adoption.rs`.
- obligation: (1) an owner's corrections of one decision change the place's epochs exactly once, whatever replays, copies or catch-ups present them; (2) after any sequence of handoffs, an event settled at a place is settled at every later owner of it, and its count lies in exactly one partial.
- maps-to: SHARD-v2 R44, R51; `verification/rtdb/shells/{kept-settlement,shard-kept-totals,text-statistics-epoch}.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_kept_event_settles_once_per_place_and_only_an_authenticated_identity_settles`.

## SHARD-v2 R40: one reservation FIFO across owners under home's leased sequence; R45 refusal before hold

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: reservations (Bijection K1 points 3 to 7) had no order across the owners of a placed database, and a resumed home could reissue a sequence its predecessor issued.
- files: `rust/crates/shard/src/multi/home/reservations.rs`, `rust/crates/shard/src/multi/home/own.rs`, `rust/crates/shard/src/multi/home/mark.rs`, `rust/crates/shard/src/multi/home.rs`, `rust/crates/shard/src/owner/writer/turns.rs`, `rust/crates/shard/src/owner/writer.rs`, `rust/crates/shard/src/owner/writer/cross.rs`, `rust/crates/typed/src/reservation.rs`, `rust/crates/format/src/log_record/shard.rs`, `rust/crates/fold-persisted/src/history/shard_placement.rs`, `rust/crates/tx/src/transact.rs`
- obligation: (1) every decision that carries a turn, whichever owner decides it, is ordered by home's one book: a decision whose candidate changes an earlier live turn it yields to holds no effect (no frame, no share, its versions released); (2) no reservation sequence above the durable `lease_r` of the newest Mark is issued, and a home resumed over the log issues none at or below it, so across V9′ no ticket names two reservations and every post-takeover turn is ordered after every pre-takeover one (extend the §7 TLA model's lease with `lease_r`); (3) a turn ends only when its attempt settles with a receipt or lapses, and a replayed receipt asks no turn; (4) an `Xact` whose request writes, in every branch, a table whose constraint domain is the whole table and which its writer does not clear is refused before `grant_xact` (no X1 hold); (5) N = 1 unchanged (no Mark, no book at home).
- maps-to: SHARD-v2 R40, R45, V9′; `verification/rtdb/shells/{reservation-order,version-lease,shard-records}.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_reservations_are_ordered_by_homes_one_sequence_and_an_uncleared_domain_is_refused_before_a_hold`, `::test_the_version_lease_and_the_beacon`.

## SHARD-v2 R40: the reservation book is durable, replayed under V9′

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: home's book was in memory and dropped on failover, so a ticket of the old home was refused and repeated failovers could requeue a holder indefinitely, breaking K1's bound (queued reservations times the attempt lease).
- files: `rust/crates/shard/src/multi/home/reservations.rs`, `rust/crates/shard/src/multi/home.rs`, `rust/crates/format/src/log_record/shard.rs`, `rust/crates/fold-persisted/src/history/shard_placement.rs`, `rust/crates/typed/src/reservation.rs`.
- obligation: (1) a turn's `Reserved` record is durable before its ticket is answered, and the book a home rebuilds from its log is exactly the live turns of the book the old home held, in sequence order (a turn leaves it only by `Ended`, `Lapsed`, or its own lapse instant); (2) a lapse is judged on `max(caller's effects-port time, keeper-witnessed lower bound)`, never a wall clock, so replay and the writing home agree; (3) a dominating writer waits at most (turns queued on its footprint) x (attempt lease) across any number of failovers, since a failover neither requeues nor extends a turn; (4) no sequence at or below `lease_r` or a restored turn is issued after a takeover.
- maps-to: SHARD-v2 R40, V9′, K1 point 3; `verification/rtdb/shells/reservation-order.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_reservations_are_ordered_by_homes_one_sequence_and_an_uncleared_domain_is_refused_before_a_hold`.

## SHARD-v2 R52 every owner read is admitted under the committed family mask

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: a shard owner's read waited on home's R5c resolution of a family erase (`require_resolved_in`) instead of applying the issuer's committed mask; R52 makes the mask the read admission at every owner.
- files: `rust/crates/shard/src/owner/family.rs` (`FamilyClosure::admit`, `FamilyRead::refresh`, `admit_owner`), `rust/crates/shard/src/owner/reads/fresh.rs` (`ShardReads::{admit_family, fresh}`), `rust/crates/shard/src/owner/reads/pinned.rs` (`ShardReads::pin_cut`, `PinnedCut::family`), `rust/crates/shard/src/multi/reads/certified.rs` (`pin_certified_cut`), `rust/crates/database/src/{read.rs,sharded_read.rs,serving.rs,feeds/adapter_read.rs}` (`ReadAdmission::admit_owner`, `complete_cuts`), `rust/crates/session/src/serving/multi.rs` (`admit_sharded`), `rust/crates/writer/src/multi/{erasure.rs,fresh.rs}` (`read_masks`, the fresh confirmation).
- obligation: (1) every owner state a read across shards reads (fresh, pinned, ranked, witness, certified, followed) is admitted under a family mask read at or after the read began, through every chain ledger's live masking mark, so a version carrying a unit an erase acknowledged before the read hides at every owner and at every retained cut; (2) the admitted mask is the committed mask joined with the owner's own folded masks, so admission never shows a version either hides; (3) no read waits on, or consults, any member's resolution; (4) N = 1 unchanged.
- maps-to: SHARD-v2 R52; `verification/rtdb/shells/owner-family-admission.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_every_owner_read_is_admitted_under_the_committed_family_mask`.
## SHARD-v2 R59 with R45: a bound refuses only a cleared writer; an uncleared debit is owed as debt

- status: todo
- cause: a writer the bound is above must never learn whether a spend fits (R45 `ConstraintAboveWriter` law), so an uncleared debit commits and owes what free cannot cover, and a capacity refusal names its bound and carries the fit/full bit only for a cleared writer.
- files: `rust/crates/budget/src/escrow/bound.rs`, `rust/crates/typed/src/judge/bounds.rs`, `rust/crates/typed/src/submit.rs`.
- obligation: (1) the judge's outcome for a writer the bound is above is independent of the bound's rows beyond what the batch itself supplies: it never refuses on fit, and the refusal type carries no fit bit for it; (2) conservation `Σ(spent + headroom) + free = max + debt` holds across `overdraw`; (3) while `debt > 0` no block spends headroom locally (every lease at the owing cut is lapsed), so a cleared spend is refused exactly when `Σ spent + delta > max`; (4) only the selected arm's writes reach the bounds judge.
- maps-to: SHARD-v2 R59, R45, R39; `verification/rtdb/shells/{bound-judge,escrow-bounds}.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_the_writers_clearance_decides_whether_a_bound_refuses_or_owes_and_no_fit_bit_reaches_a_writer_it_is_above`.


## SHARD-v2 R53 the family window settles over the complete owner inventory

- status: todo
- cause: the erase pass required a settled disposal only for a shard the erase's own entry named that later left placement; a retired owner database merged away before the erase, or one of a family member, could still hold the unit in its log while the receipt settled.
- files: `rust/crates/fold-persisted/src/history/shard_placement.rs` (`ShardPlacement::owner_databases`, `OwnerDatabases::extend`), `rust/crates/erasure/src/passes/erasure.rs` (the erase pass's `owners` inventory and its retired settlement).
- obligation: (1) the inventory names every database an owner's stream lives in now and every retired one not yet collected, each in one set; (2) the erase at a position settles only once every retired database of the inventory joined over the issuer and every family member's newest root has its disposal settled past its key lease, with no member woken and no resolution record read; (3) N = 1 unchanged (an empty inventory).
- maps-to: SHARD-v2 R53, R1; `verification/rtdb/shells/erase-shards.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_the_erase_job_plans_every_shard_database_of_a_sharded_member`.

## SHARD-v2 R52/R53 owner mask fence and durable rewrite claims

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: an owner's writes and flush waited on a member's resolution of an erase by unit (R5c); a non-waking purge rewrote owner storage with no durable claim naming the owners, its work unattributed.
- files: `rust/crates/shard/src/owner/family.rs` (`FamilyClosure::fence`, `MaskFence`), `rust/crates/shard/src/owner/writer.rs` (`hold_committed`), `rust/crates/shard/src/catalog_flush.rs` (`fenced`), `rust/crates/shard/src/placement/cell_owner.rs`, `rust/crates/shard/src/kept_owner.rs`, `rust/crates/erasure/src/passes/erasure.rs`, `rust/crates/erasure/src/progress.rs`.
- obligation: (1) a write decided at an owner and a flush of its rows read the committed mask afresh and carry no closed unit, whether or not the erase was folded or resolved; (2) a purge claims the complete owner inventory durably before its first rewrite and attributes each work record to the owners its own claim named; (3) a kept event settles once, at the owner of its cell at the cut, from durable placement alone; (4) N = 1 unchanged.
- maps-to: SHARD-v2 R52, R53, R44; `verification/rtdb/shells/owner-mask-fence.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_an_owner_fences_its_writes_and_flush_against_the_committed_mask_and_a_purge_claims_before_it_rewrites`.

## SHARD-v2 R37 staged publication across owners at one Xact grant

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/owner/writer/cross.rs` (`cross_participants`, `decide_cross`, `judge_settlements`, `owner_shares`), `rust/crates/shard/src/staging.rs` (`judge_owner_settlement`), `rust/crates/shard/src/placement/parts.rs` (`part_custodian`), `rust/crates/shard/src/multi/sharded/publication.rs`, `rust/crates/writer/src/publication/directory/across.rs`, `rust/crates/tx/src/transact/adapter_resolve.rs` (`check_record` share rule).
- obligation: (1) a Publish commits every owner's parts at one version or none; (2) each owner's share installs exactly the staging edit prepared over the root it holds at `v - 1`, and only its own; (3) an owner whose root moved, or one of whose parts carries a unit closed since its stage, refuses the whole decision; (4) every settling owner is a participant; (5) N = 1 unchanged (no owner settlements).
- maps-to: SHARD-v2 R37, R57 §7, R56 K9/K10, X1-X4; `verification/rtdb/shells/staged-sharded.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_sharded_publication_settles_every_owner_at_one_grant_and_stages_at_the_cells_owner`.

## SHARD-v2 §5.1 (R56) X12: registration contains a unit's rows (K2, K3, K13)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: an erase by unit becomes an `Xact` scoped to the owners of the unit's registered places, so the registered places must contain every row of the unit, and a marker must never exist without its registration.
- files: `rust/crates/tx/src/transact/candidate.rs` (`register_units`, `attachable`), `rust/crates/tx/src/transact.rs` (`retaining_places`: `Effect::{Anchor, Marker}`), `rust/crates/fold-persisted/src/history/unit_scope.rs` (`UnitAnchor::folded`, `path_refusal`, `UnitScopes::{moved, with_carried}`), `rust/crates/fold-persisted/src/persisted/read_set.rs` (`ReadKey::{Anchor, Marker}`), `rust/crates/shard/src/owner/writer.rs` (`attaches_elsewhere`, `replan_attaches`), `rust/crates/shard/src/multi/writer/adoption.rs` (`carry_scopes`).
- obligation: (1) from `ScopeSwitch{Registering}` on, every committed put of a row carrying `U` at a cell of place `X` is preceded or accompanied, in one record, by `(U, X)` registered at `a(U)` and a marker `(U, X)` at the cell's owner at that version; (2) a marker never exists without its registration; (3) an attach whose anchor path holds a freeze or a closure at `u − 1` never commits; (4) an anchor holds at most one frozen plan; (5) a `Place` carries the moved anchors, the met places' markers and every closure before its `Adopted`; (6) N = 1 and a gated database register nothing.
- maps-to: SHARD-v2 §5.1 K2, K3, K13, X12; `verification/rtdb/shells/scoped-erase.json`; `spec/shard.allium` `RegisteredPlacesHoldEveryRowOfTheUnit`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_scoped_erase_registration_anchors_and_carries`.

## SHARD-v2 §5.1 (R56) X11, X18: the scoped erase Xact, its write-ahead grant and its ordered entry (K1, K4-K8, K12)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: an erase by unit, and a member's resolution of one, leave the §5 gating list and become one `Xact` scoped to the owners of the units' family; correctness now rests on the freeze, the participant set, the write-ahead `ScopedGrant`, the closure in every share and the in-order entry.
- files: `rust/crates/shard/src/multi/writer/scoped.rs`, `rust/crates/shard/src/multi/home/scoped.rs`, `rust/crates/shard/src/multi/home.rs` (`grant_xact_for` scoped branch), `rust/crates/shard/src/multi/xacts.rs` (`open_scoped`, `admit`, `decide`), `rust/crates/shard/src/owner/writer/cross.rs` (`CrossWork::Scoped`, `close_shares`, `xact_record`), `rust/crates/shard/src/multi/sharded.rs` (`ledger_scoped_erase`), `rust/crates/tx/src/anchors.rs`, `rust/crates/tx/src/transact/decide/anchors.rs`, `rust/crates/tx/src/transact/candidate.rs` (`close_unit`, `resolve_family`), `rust/crates/tx/src/transact/db_writer.rs` (`Effect::Closure`).
- obligation: (1) `P` holds every owner at `v − 1` of each place registered for the units and of each anchor, and no other shard but the owners of `T`'s cells; (2) `ScopedGrant(v)` is durable before any participant takes a hold or the coordinator its grant; (3) the `Xact` commits only where each unit's freeze of its plan stands at `v − 1`; (4) every participant folds the closure at `v` with its writes; (5) the entry is written and the mark raised in version order, every grant below decided first, and the acknowledgement follows the mark; (6) a voided or refused grant writes no entry; (7) N = 1 and a gated database unchanged.
- maps-to: SHARD-v2 §5.1 K1, K4-K8, K12, X11, X18; `verification/rtdb/shells/scoped-erase.json`; `spec/shard.allium` `AScopedEraseHoldsEveryHolderAndIsPublishedInOrder`; TLA+: add the scoped grant, the freeze and the in-order mark to the V7′/V9′ model (a successor home rebuilds the owed map from its log before any mark).
- mutation-controls: `verification/rtdb/shell_gate.py::test_scoped_erase_xact_grant_closure_entry_and_derived_erase`.

## SHARD-v2 §5.1 (R56) X19: no request is appended whose decision fold set misses a closure present at its append (K9, K10)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: an erase by unit published between a shard writer's decision and its append (a non-participant's own-ledger erase, a fork root's erase) would let a row of the unit land after the erase's acknowledgement (review break N2).
- files: `rust/crates/shard/src/multi/writer/fold_set.rs` (`AppendFolds`, `written_units`, `folds_at_append`, `cascade`), `rust/crates/shard/src/owner/writer.rs` (`attempt`, `rerun_cascaded`, `transact_batch_once` re-hold), `rust/crates/shard/src/owner/writer/cross.rs` (`cross_attempt` check before the `Xact`, `Attempted::Withdrawn`), `rust/crates/shard/src/multi/home.rs` and `home/scoped.rs` (`erased_through`, `scoped_marked`), `rust/crates/shard/src/owner/family.rs` (`forked`).
- obligation: (1) in a scoped database, no frame of a shard's append round lands a unit closed in the committed family mask or the shard's folded closures at the append; (2) the committed mask is re-read whenever the grant's mark exceeds the own entry the decision read, the mark is unknown, or the chain is forked; (3) every decision above a refused one in the round is withdrawn (generation moves) and none of them is appended in that round; (4) a cross-shard transaction decided over a withdrawn write commits nothing; (5) home's mark is monotone and never names an entry the masking mark has not passed; (6) N = 1 and a gated database check nothing.
- maps-to: SHARD-v2 §5.1 K9, K10, X19; `verification/rtdb/shells/scoped-erase.json`; `spec/shard.allium` `NoRowAppendedUnderAMissedClosure`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_scoped_erase_fold_set_check_and_cascade`.

## SHARD-v2 §5.1 (R56) K4, §2: the stale freeze clears, the anchor compacts, the scan registers every older row

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: the scoped erase is safe only if `Fam` is exact: a freeze whose coordinator died would block attaches for ever, a purged unit's anchor would keep the place ids of its family, and a row written before the switch would sit in a place no anchor names.
- files: `rust/crates/shard/src/multi/writer/scope_jobs.rs` (`stale_freezes`, `clear_stale_freezes`, `compact_purged`, `backfill_scope`, `migrate_scope`), `rust/crates/tx/src/anchors.rs` and `rust/crates/tx/src/transact/decide/anchors.rs` (`Backfill`, `Clear`, `Compact`), `rust/crates/fold-persisted/src/history/unit_scope.rs` (`tombstone`, `compacted`), `rust/crates/maintenance/src/unit_backfill.rs`.
- obligation: (1) a freeze is cleared only by the anchor's current owner, only for its plan, only once it stands since before X8 and only while the unit is open; a live freeze and another plan's stand; (2) an anchor is compacted only when closed, to `{digest, closed, plan history}` with no place, parent, child or freeze, in the live row and every retained version; (3) after the scan is durable at every shard, every (unit, place) a row within retention or a staged part carries is registered at its anchor and marked at its owner, and `Scoped` is appended only then; (4) the scan is idempotent: a pair marked is never registered again, and a unit frozen defers its file, never covers it.
- maps-to: SHARD-v2 §5.1 K2, K4, K12, X12, §6; `verification/rtdb/shells/scoped-erase.json`; `spec/shard.allium` `AnAnchorIsKeptHonestByItsOwner`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_scoped_erase_jobs_freeze_clear_compaction_and_backfill`.

## SHARD-v2 R37, R56 K9/K10: a staged part's install is judged against its persisted fold set, and its key retires only once no owner's root names it

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/staging.rs` (`judge_owner_settlement`, `closed_since_stage`), `rust/crates/shard/src/multi/sharded/publication.rs` (`retire_unheld` and its calls after a replacement, an Abandon and a Publish), `rust/crates/writer/src/multi/writer/publication.rs` (`retire_unheld_payloads`, `PublicationPages::retire_unheld_payloads`), `rust/crates/writer/src/publication.rs` (`StagingPages::retire_unheld_payloads`).
- obligation: (1) an install refuses `Erased` every part one of whose units is closed at the owner's `v − 1`, whether or not its decision fold set covers the closing copy, naming first a copy the fold set misses; (2) a protected payload's key custody is retired only when no staging root of any owner (home, every local shard, every seat once its staging mail drained) references the payload, and only for a claim at or below the ground's writer epoch; (3) N = 1 unchanged (one root, the writer's).
- maps-to: SHARD-v2 R37, R57 §7, R56 K9/K10, X19; `verification/rtdb/shells/staged-sharded.json`, `staged-publication.json`, `staged-remote.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_sharded_publication_settles_every_owner_at_one_grant_and_stages_at_the_cells_owner` and the staged-publication custody controls.

## SHARD-v2 R37, R56 K2/K3/K9, X12: a protected part attaches its units before it lands at its custodian

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded/publication.rs` (`stage_part`, `attach_staged`), `rust/crates/shard/src/multi/sharded.rs` (`Sharded::commit_anchors`), `rust/crates/shard/src/multi/lane.rs` (`Work::Anchors`, `Routes::owner`, `drive`), `rust/crates/shard/src/multi/writer/scoped.rs` (`commit_anchors` participants), `rust/crates/tx/src/anchors.rs` (`AnchorCommit::Stage`, `attaches`, `retry`), `rust/crates/tx/src/transact/decide/anchors.rs` (`decide_anchors`, `backfill_effects`), `rust/crates/writer/src/multi/writer.rs` (`stage_publication_part` sharded branch), `rust/crates/writer/src/publication.rs` (`ProtectedStage`).
- obligation: (1) in a registering database, no protected part lands at its custodian unless, at a version below its staging edit, every unit it carries is registered at its anchor for the place of every cell its rows write and of the part's own cell, with each marker at that cell's owner, in one record; (2) that attach commits only where no anchor on the unit's path is closed (refused `Erased`) or frozen (refused retryably); (3) the part's persisted decision fold set is captured at the custodian after the attach's copies are folded, and a closure the custodian holds then refuses the Stage; (4) the attach's `Xact` holds every anchor's owner and every marked cell's owner; (5) N = 1 and a gated database unchanged (no attach; the N = 1 Stage path is untouched).
- maps-to: SHARD-v2 §5.1 K2, K3, K9, K10, X12, R37; `verification/rtdb/shells/staged-sharded.json`, `staged-publication.json`, `shard-runtime.json`, `write-kinds.json`; `spec/shard.allium` `RegisteredPlacesHoldEveryRowOfTheUnit` (extend to staged parts).
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_sharded_publication_settles_every_owner_at_one_grant_and_stages_at_the_cells_owner`, `test_the_stage_one_runtime_routes_each_write_and_splits_merges_and_parks_through_roots`.

## SHARD-v2 §5.1 (R56) K4, §2, §6: the scoped-erase jobs run only as dues of their owner, on the keeper-witnessed clock

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- cause: a lane that ran the jobs on a clock of its own would run them on a wall time no decision judged, at an owner that may not be the anchor's, and never wake a parked database; the due that targets the owner and the owner's judgement on its own head's witnessed time are what keep the freeze clear, the compaction and the scan inside X8 and the purge receipt.
- files: `rust/crates/shard/src/multi/writer/scope_jobs.rs` (`run_scope_job`, `arm_backfills`, `arm_freeze_clears`, `next_freeze_clear`), `rust/crates/writer/src/due.rs` (`ScopeJobDue`, `OwedScope`, `DuePurpose::ScopeJob`), `rust/crates/writer/src/multi/erasure.rs` (`arm_after_erase`), `rust/crates/cell/src/due_runner/node_executor.rs` (`scope_job_owed`, `fire_scope_job`), `rust/crates/database/src/adapter.rs` (`settled`, `purge_landed`).
- obligation: (1) a job runs only when its due fires at the shard that owes it, and a lane runs none; (2) the freeze clear is armed at the owner of each anchor before the freeze is decided, for the instant X8 passes on the arming head's witnessed time, and the owner judges the bound on its own head; (3) a compaction is owed by each owner of an erase that closed a unit, runs only once the erase's purge receipt landed, and the receipt is the settlement `erase_status` answers `Purged` by; (4) the scan of every owner is armed before `Registering` is appended, a scan fired ahead of the stage waits, and home appends `Scoped` only once its own scan is complete and no other owner's is owed; (5) a job with work left asks again at the instant it comes due, never done; nothing is armed at N = 1.
- maps-to: SHARD-v2 §5.1 K4, X8, §2, §6, R56; `verification/rtdb/shells/scoped-erase.json`; `spec/shard.allium` `AnAnchorIsKeptHonestByItsOwner`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_scoped_erase_jobs_run_on_dues_owned_by_their_owner`.

## SHARD-v2 R56 K1, K4-K8, R37: a Publish carrying an erase by unit is one scoped erase Xact with its settlements and discards

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded/publication.rs` (`publish_across`), `rust/crates/shard/src/multi/writer/scoped.rs` (`transact_scoped` participants, `close_shares` derived shares), `rust/crates/writer/src/publication/directory/across.rs` (`prepare_publish_across` K6 discards), `rust/crates/writer/src/multi/writer.rs` (`publish_publication`: `ledger_erase` on the answer and on the retry).
- obligation: (1) in a database that scopes its erases, a Publish whose decision erases `U` by unit commits its parts' rows, every owner's settlement and `U`'s closure at one version `v`, or none; (2) its participants include every owner of `Fam(U)` and the anchors, every owner its rows land at and every settling owner; (3) every staged part, of any publication, that carries `U` at an owner holding it at `v − 1` is removed in that owner's share at `v`, and a participant with no share of its own installs no staging edit; (4) the Publish, and any retry of it, is answered only once the masking mark is at or above `v`; (5) before the switch-over such a Publish is refused before any owner is held; N = 1 unchanged.
- maps-to: SHARD-v2 §5.1 K1, K4-K8, X11, X18, R37; `verification/rtdb/shells/staged-sharded.json`, `staged-publication.json`; `spec/shard.allium` `AScopedEraseHoldsEveryHolderAndIsPublishedInOrder`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_sharded_publication_settles_every_owner_at_one_grant_and_stages_at_the_cells_owner`.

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

## SHARD-v2 §5.1 R56 a database is scoped from its first `Place`

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/history/unit_scope.rs` (`Registration`, `UnitScopes::{registers, scoped, registered}`), `rust/crates/fold-persisted/src/history/shard_placement.rs` (`fold_record` on `Prepare` and `Place`), `rust/crates/shard/src/multi/writer/first_split.rs` (`register_first_split`), `rust/crates/shard/src/multi/sharded.rs` (`register_before_first_place`, `split`, `split_to_node`).
- obligation: (1) registration is monotone from `Scanning` and `Placed`, a merge to one shard included; (2) a `Place` gives only covered cells, and the first one follows the staged-parts pass; (3) `scopes_erasure` implies `registers_units`; before the first `Place` erasure is home's global, and after that an incomplete scan still requires home's scoped erase copy (R87 K5′).
- maps-to: SHARD-v2 §5.1 K1, K3, X12 (R56); `verification/rtdb/shells/first-split.json`; `spec/shard.allium` `AFirstPlaceFollowsHomesRegistrationScan`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_the_first_place_never_appends_before_home_s_registration_scan`.

## SHARD-v2 §5.1 R56 the anchor table is a page the root names, and the post-purge compaction writes the owner's root

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/catalog/pages/root.rs` (`RootImage::{record_head, record_anchors, head}`, `AnchorImage::read`, `BoundedCatalog::anchor_table`), `rust/crates/fold-persisted/src/catalog/pages.rs` (`encode_top`, `decode_top`, `CatalogDelta::life_edges`), `rust/crates/fold-persisted/src/catalog/pages/read.rs` (`ReachWalk::step`), `rust/crates/fold-persisted/src/history/shard_placement.rs` (`ShardPlacement::is_absent` now reads `UnitScopes::snapshot_is_empty`, which the Lean mount `RTDB/Multi/ShardPlacement.lean` cites as "`is_absent` holds of the default map"; the snapshot no longer carries field 17), `rust/crates/shard/src/multi/writer/scope_jobs.rs` (`root_holds_purged_rows`, `compact_purged`), `rust/crates/shard/src/multi/sharded.rs` (`Sharded::run_scope_job`), `rust/crates/shard/src/multi/remote/seated.rs` (`deliver_scope`, `rerooted`, `Flushing::publish`).
- obligation: (1) for every head `h`, installing the root written from `with_head_image(h)` restores a head whose anchors equal `h`'s, and a head with no anchor writes no anchor reference, so its top page's bytes are those it wrote before (N = 1); (2) a root names a new anchor page iff the head's rows differ from the rows of the page the image names, so every replica that folds the same heads names the same page; (3) once a compaction job answers with no work left, the owner's current root names no anchor row of a purged unit other than its tombstone (X12 "compacted after the purge"), and an older root's page is reachable only from roots that name it; (4) `is_absent` still holds of the default map and the placement snapshot is written iff its recorded state (anchors excluded) is not absent.
- maps-to: SHARD-v2 §5.1 §2, X12 (R56); `verification/rtdb/shells/anchor-table-compaction.json`; `spec/erasure.allium` `RetainedAnchorsAreCompactedToTombstonesByTheOwnersNextRoot`; `spec/shard.allium` `AnAnchorIsKeptHonestByItsOwner`; Lean `RTDB/Multi/ShardPlacement.lean` (`is_absent`).
- mutation-controls: `verification/rtdb/shell_gate.py::test_retained_anchors_are_compacted_to_tombstones_by_the_owners_next_root`.

## R60 RV3 check_lease and the version ceiling

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/own.rs` (`Home::check_lease` now also requires `last <= ceiling`, `ceiling` being `OwnStreams::ceiling`; `Home::renew_lease` writes its lease Mark only after `Home::cover_lease` raised the ceiling over `lease.through`), `rust/crates/log/src/version_ceiling.rs` (`stride_over`, `DatabaseLog::raise_version_ceiling`), `verification/rtdb/RTDB/Multi/VersionLease.lean` (`checkLease`).
- obligation: (1) `checkLease` takes the ceiling as an argument and admits a grant only when `last <= l.through && time <= l.time && last <= ceiling`, so `a_grant_to_an_own_log_shard_lies_within_the_lease` also concludes `last <= ceiling`; (2) every lease home holds satisfies `through <= ceiling`, since a lease Mark is appended only after the ceiling raise answered a ceiling at or above it (RV2); (3) `stride_over(t) >= t`, it is a multiple of 2^32 or `u64::MAX`, and it lies less than one stride above `t`; (4) the ceiling is monotone and a raise of an `End` head is refused.
- maps-to: R60 §6 RV2, RV3, §8 (design-r60 NOTE-final); `spec/shard.allium` `ALeaseNeverPassesTheVersionCeiling`; `verification/rtdb/shells/version-ceiling.json`; `verification/rtdb/shells/version-lease.json` (check_lease rule rebound).
- mutation-controls: `verification/rtdb/shell_gate.py::test_the_version_ceiling`; in Lean, drop the ceiling conjunct (must fail the strengthened theorem) and let `stride_over` return `t - 1` (must fail (3)).

## SHARD-v2 §5.1 K1, K5, R71 one scoped `Xact` carries every leg kind, and holds the owners its transaction guards, reads or claims

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/tx/src/typed/spread.rs` (`Reach::{is_gating, read_owners, anchor}`: an erase by unit is a global only where `!scopes_erasure`), `rust/crates/shard/src/multi/writer/scoped.rs` (`transact_scoped`, `scoped_read_owners`), `rust/crates/shard/src/placement/footprint.rs` (`footprint_owners`).
- obligation: (1) V6′/K1: in a database that scopes its erases, a typed submission that erases by unit and writes placed rows on other owners is admitted as one scoped `Xact` and gates no grant; one that defines, stages or drops stays refused `global-mixed` where it writes another owner's place, and at N = 1 (never scoped) an erase is home's gating global as before; (2) X11/K5: the scoped grant's `P` contains the coordinator, the anchor owners, `owners_at(Fam, v−1)` and every owner of a cell T writes, stages, guards, reads or claims (a split place's every owner included, R57 §5); (3) X3/X7: every member of `P`, a guard-only owner included, holds a non-empty share (its closure at least) and copies the `Xact` (Commit or Refuse) or a `Void`; no leg commits without the others; (4) K9 holds over the whole `P` at the append.
- maps-to: SHARD-v2 §5, §5.1 K1, K5, X11, R71 (Bijection round 54); `verification/rtdb/shells/typed-place.json`, `verification/rtdb/shells/scoped-erase.json`; TLA `XactAtomic.tla` (a participant whose share is the closure alone).
- mutation-controls: `verification/rtdb/shell_gate.py::test_r71_a_scoped_erase_carries_every_leg_and_holds_the_owners_its_transaction_guards_reads_or_claims`, `::test_a_typed_table_is_placed_by_one_declaration_one_placer_and_never_changes_its_placement`.
## SHARD-v2 R60 restore in place of a database of shards: the pause, the keyed completion and the cut

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/restoring.rs` (`Restoring`, `HomeState::{check_not_restoring, check_admission_held}`, `Home::{enter_restoring, leave_restoring, await_owners_settled}`), `rust/crates/shard/src/multi/home.rs` (`grant_for`, `grant_xact_for`), `rust/crates/shard/src/multi/home/own.rs` (`admit_own`), `rust/crates/shard/src/multi/sharded/restore.rs` (`Sharded::{restore_to_time, restore_paused}`, `line_batch_at`), `rust/crates/shard/src/multi/fork.rs` (`restore_with`), `rust/crates/shard/src/multi/writer/adoption.rs` (`ShardWriter::{apply_restored, check_restorable}`).
- obligation: (1) while home is Restoring no version is granted to any shard, so each owner's outstanding set only shrinks, and once every owner is settled no acknowledgement of a version above the held cut is ever given (M1); (2) the held cut only lowers (L7); (3) `line_batch_at` returns the largest version `C` of the line such that every timed frame at or below `C` has time at or below `T`, given every owner's batch times are monotone along the line; (4) the `Restored` record is begun only after every owner's root covers its stream head, so no owner holds a live row above `C` when it applies the record (A2), and V6′ plus A20 still hold (the record waits on `decided_below`).
- maps-to: SHARD-v2 R60 §1 RC1, RC5, RC6, §2 L1 (M1), L7, §4 A1, A2; `verification/rtdb/shells/shard-restore-in-place.json`; TLA+ obligation "the procedure L1–L6 with a home failover at every step" (R60 §9.5).
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_restore_of_shards_pauses_flushes_and_cuts_the_whole_line`.

## SHARD-v2 R60 a declared loss of an owner: the loss records, A20's exemption and undone by cut

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/format/src/log_record/{shard.rs, wire.rs, wire/shard.rs}` (`ShardRecord::{ShardLossDeclared, ShardSuccession}`, tags 62, 63), `rust/crates/fold-persisted/src/history/shard_placement.rs` (`ShardPlacement::succeed`), `rust/crates/shard/src/multi/home/loss.rs` (`HomeState::{fold_loss, check_not_naming_declared}`, `Home::{declare_owner_lost, succeed_owner, end_losses}`, `PendingGlobal::waits_on_a20`), `rust/crates/shard/src/multi/home.rs` (`PendingGlobal::commit`, `reach_of`, `fold_home_meta`, `ships_to_shards`), `rust/crates/shard/src/multi/xacts.rs` (`XactLedger::undo_by_cut`), `rust/crates/shard/src/multi/home/own.rs` (`admit_own`).
- obligation: (1) no gating global but a loss record is appended before every `Xact` below it is decided (A20), and the loss records never wait (no cycle: R1); (2) after `ShardSuccession{s, C}` lands no participant is owed a copy of an `Xact` above `C` that names `s`, so no `Void` ever follows a `Commit` (L3), and `undecided_below` holds only of transactions a survivor or the successor can still decide; (3) no committed `Xact` naming a declared owner is admitted after its `ShardLossDeclared`; (4) the succession raises the shard's epoch strictly and every version granted to the old epoch is a hole (V5′).
- maps-to: SHARD-v2 R60 §1 RC2, RC3, §2 L1, L2, L3, L7; `verification/rtdb/shells/shard-loss.json`; TLA+ "RC2 under a loss" and "L1–L6 with a zombie seat and a home failover at every step" (R60 §9.5).
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_declared_loss_pauses_and_its_succession_undoes_by_cut`.

## An admitted Home history hold clamps both readers and collection

- status: todo
- files: `rust/crates/writer/src/pipeline/backup.rs` (admission, release and history clamp), `rust/crates/fold-persisted/src/history/retention.rs` (durable retention fold).
- obligation: An admitted, unexpired named hold remains a lower bound for dropping the history it retains until release.
- obligation: Admission below the raised floor refuses; a release removes the durable bound without emitting any separate owner mail.
- maps-to: `spec/history.allium` `FeedHold.AnAdmittedHoldIsEveryOwnersFloor`; `verification/rtdb/shells/named-floor.json`.

## SHARD-v2 R60 §3, a restore fences the reservation book at its own record

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/history/restore.rs` (`DbHead::{restored, restored_global_replica}` now also fold `ShardPlacement::restore_reservations`), `rust/crates/fold-persisted/src/history/shard_placement.rs` (`restore_reservations`, `fenced`, `reservation_fence`, the `Reserved`/`Redeemed` fold, `reservation_book`), `rust/crates/shard/src/multi/home.rs` (`fold_home_meta`, `HomeResume::of_frames`), `rust/crates/shard/src/multi/home/reservations.rs` (`Reservations::{resumed, restored}`, `incarnation`, `stale_conflict`), `rust/crates/typed/src/reservation.rs` (`Book::{fence, require_current, foreign}`).
- obligation: (1) for a placed database, the placement map after a restore at marker `m` holds no live turn and a fence `through` at or above every sequence issued before `m` (the lease bound of V9', every live turn and every grant receipt), equal whether folded by home's live state, by `of_frames` or by a writer's `restored`/`restored_global_replica`; (2) no turn at or below the fence is ever live again, and a ticket at or below it is refused `Restored` before its lapse or any receipt is judged; (3) every sequence issued after the restore is above the fence; (4) a conflict of an ended incarnation is refused before `RedemptionState::Replay` is consulted; (5) a database never placed is unchanged, byte for byte (N = 1). The Lean mounts `RTDB/Multi/ShardRestore.lean` and `RTDB/Multi/ReplicaRestore.lean` abstract fold state other than the lineage, so their statements are unchanged; their production correspondence now includes the placement fold.
- maps-to: SHARD-v2 R60 §3 ("Reservation book"), R40; `verification/rtdb/shells/reservation-order.json`, `verification/rtdb/shells/shard-restore.json`, `verification/rtdb/shells/fold-subfolds.json`, `verification/rtdb/shells/inherited-restore.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_restore_fences_every_earlier_reservation_and_a_successor_names_its_predecessor`, `verification/rtdb/shell_gate.py::test_an_idle_shard_records_home_s_restore`.

## R60 RE5 no pre-purge inheritance at N > 1: purge frontier, checkpoint before receipt, re-purge before serving

- status: todo
- files: `rust/crates/fold-persisted/src/history/purge.rs` (`PurgeLogged`, `PurgeFrontiers::{log, validate}`), `rust/crates/fold-persisted/src/history.rs` (`IndexFamily::PurgeLogged`, the optional snapshot), `rust/crates/erasure/src/progress.rs` (`RewriteClaimed.checkpointed`, `EraseProgress::{PurgeLogged, PurgeCheckpointed}`, `EraseEvidence::{awaits_checkpoint, checkpointed, owed_purge_logs, purge_log_owed, completion}`), `rust/crates/erasure/src/receipt.rs` (`completed_claim`, `awaiting_checkpoints`, `Owed::Checkpoint`), `rust/crates/erasure/src/passes/erasure.rs` (`placed_owner_databases`, `rooted_purges`, `checkpoint_pending`), `rust/crates/erasure/src/repurge.rs` (`due_units`, `due_erases`), `rust/crates/erasure/src/passes/erasure/repurge.rs` (`Collector::repurge_inherited`), `rust/crates/shard/src/owner/writer.rs` (`log_purge_completions`, `purge_root_owed`), `rust/crates/shard/src/multi/sharded.rs` (`log_purges`), `rust/crates/writer/src/due.rs` (`OwedAfterErase::PurgeLog`).
- obligation: (1) a head's purge frontier of a unit is the version of the newest `PurgeLogged` naming it, monotone, and every root cut at or above that version records it; (2) at N > 1 a completed claim discharges a placed owner it rewrote only once a `PurgeCheckpointed` mark for (owner, pass) is recorded, and that mark is recorded only from a durable root of the owner whose purge frontier of every unit the erase closes is at or above the logged version; (3) hence a purge receipt never lands while a placed owner's newest durable root predates the rewrite it counts; (4) `due_units` selects exactly the units with a completion at the predecessor whose inherited frontier is absent or below the newest completion, an unlogged completion above every frontier, and reads no ledger or masking position (review rev 2 R5); (5) N = 1 unchanged: no claim names a checkpoint set, no purge family is written or admitted, no `PurgeLog` due is armed.
- maps-to: R60 RE5(a), RE5(b), §8; SHARD-v2 §5.1 K11, R53; `verification/rtdb/shells/purge-frontier.json`, `verification/rtdb/shells/purge-receipt.json`; `spec/erasure.allium` `NoPrePurgeInheritanceAtManyShards`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_r60_a_purge_receipt_waits_for_a_durable_root_of_each_placed_owner_and_a_successor_repurges_by_purge_frontier`.

## SHARD-v2 R60 M2: an unreachable owner stalls only the work that names it

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home.rs` (`HomeState::unreachable`, `Home::{begin_record, decided_below, fence}`, `PendingGlobal::commit`), `rust/crates/shard/src/multi/home/loss.rs` (`HomeState::check_reachable`, `Home::{mark_unreachable, unreachable_owners}`, `fold_loss`), `rust/crates/shard/src/multi/xacts.rs` (`XactLedger::undecided_naming`), `rust/crates/shard/src/multi/remote/topology.rs` (`fail_over_stalled`), `rust/crates/shard/src/multi/home/restoring.rs` (`await_owners_settled`).
- obligation: (1) once an owner is past X8, no gating global but a loss record is armed while an undecided `Xact` names it; (2) a gating global already armed and waiting on such an `Xact` is withdrawn: its version is released as a hole and its gate disarmed (its `PendingGlobal` drops holding its record), so V6′ still holds (no grant passes an armed global; a released one gates nothing) and no shard's grants stay held on the silent owner's account; (3) a grant to a healthy shard that names no unreachable owner is never held by (1) or (2); (4) the mark clears only by the owner's fence (a successor seat) or its `ShardSuccession`.
- maps-to: SHARD-v2 R60 §2 M2 (review rev 3 M2), §9.5 "M2's withdrawal keeping V6′"; `verification/rtdb/shells/shard-unreachable.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_an_unreachable_owner_stalls_only_its_own_work`.

## SHARD-v2 R37, R71 at N > 1: a placed stage lease is enforced at each owner's append and decided at one grant

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded/publication.rs` (`stage_part`, `commit_edits`, `discard_lapsed_staged`), `rust/crates/shard/src/owner/writer.rs` (`commit_staging_edit`, `append_control_frame_before`), `rust/crates/shard/src/multi/home/staging_mail.rs` (`StagingWork::lease_cutoff`), `rust/crates/shard/src/staging.rs` (`discard_lapsed_edits`), `rust/crates/writer/src/publication/directory/lease.rs` (`discard_lapsed`), `rust/crates/writer/src/publication/directory/handoff.rs` (`adopt_moved` carries the leaf), `rust/crates/writer/src/multi/writer.rs` (`stage_publication_part` admission).
- obligation: (1) a leased part at an owner is live at an instant strictly before its deadline, and its deadline only moves later, by a Stage at the held digest admitted before the held deadline; (2) an owner's append of a Stage or renewal lands only if the keepers' witnessed grant time at home lies strictly before its cutoff, for an owner seated here or elsewhere, and a grant at or past it appends an empty frame and folds nothing; (3) a Publish decided at one grant over every owner's parts lands only if the grant lies strictly before the earliest deadline of all of them, atomically across owners, and a manifest mixing leased and unleased parts is refused; (4) a part whose deadline the keepers' lower bound reached is discarded at its owner with its stock and its payload keys retire once no owner's root names them, and a part without a lease never lapses; (5) a handoff carries the lease with the leaf and its stock; (6) N = 1 and an unleased Stage are unchanged.
- maps-to: SHARD-v2 R37, R57 §7, R71; `verification/rtdb/shells/stage-leases.json`, `staged-remote.json`, `staged-sharded.json`; `spec/writer.allium` stage-lease rule (extend to owners).
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_placed_stage_lease_is_enforced_at_each_owner_s_append_and_decided_at_one_grant`, `test_a_remote_owner_stages_through_its_seat_and_home_never_calls_a_seat`.

## SHARD-v2 R60 §2 L1–L6: the procedure of a declared loss of owners while home survives

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded/loss.rs` (`Sharded::{lose_owners, lose_declared, open_successor, loss_bound, durable_root}`), `rust/crates/shard/src/multi/sharded/restore.rs` (`flush_owners`, `commit_restore`, `snap_ties`, `line_time`, `RestoredShards`), `rust/crates/shard/src/multi/home/restoring.rs` (`Restoring::{lowered, cut}`, `HomeState::{check_admission_held, unsettled}`, `Home::{fix_cut, await_acknowledgement_hold, snap_ties}`), `rust/crates/shard/src/owner/home/times.rs` (`VersionTimes::snapped`), `rust/crates/shard/src/multi/own/own_db.rs` (`LogShardDatabases::declare_lost`), `rust/crates/writer/src/multi/restore.rs` (`Forks::publish_restore_marker`).
- obligation: (1) from the completion of L1 (every survivor settled, a held version counting as settled) no acknowledged version above the eventual cut `C` is ever acknowledged: a held batch is answered only once `C` is fixed, and refused above it (L1, M1); (2) `C` ≤ every declared `c0`, `C` ≤ `batch_at(T)` of a joined restore, `C` is snapped below ties (RC6) and below earlier undone intervals, and `C` ≥ the floor (RC5); (3) `ShardSuccession` for every lost owner lands at `C` before `Restored`, so no participant writes a `Void` over a `Commit` (L3) and `Restored` waits only on decidable transactions; (4) each successor opens from its durable root, at frontier ≥ `C` where `issued_s` > `f_s`, and serves nothing before `Restored` and before its inherited root's re-purge (L4, RE5(b)); (5) a zombie seat of the lost database appends nothing after the `End{Lost}` seal, and home credits no answer of the old epoch (L5); (6) every step is a durable record or idempotent, so a repeat after a failure at any step finishes the procedure (L7).
- maps-to: SHARD-v2 R60 §1 RC1–RC6, §2 L1–L7, §9.5 "the procedure L1–L6, with a zombie seat and a home failover at every step", "RC2 under a loss"; `verification/rtdb/shells/shard-owner-loss.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_an_owner_lost_while_home_survives_restores_the_whole_database_in_place`.

## Held images use one unit selection (R42, R52, R53/K11, R66, R75)

Bind the index, erase judge and family read mask to the attached hold unit and still-open exact generations in `spec/erasure.allium` and `spec/read.allium`.
Check that a closure masks an image even before a member resolves exact versions, including when a fork, promotion or restore inherits the image.
Bind retained-file purge to the matching coordinates of that file view and require that a descriptor predating hold and generation evidence cannot exclude it.
Model reseal as replacement by an injective generation unit and prove that closing an older generation cannot select the successor on that attachment.

## SHARD-v2 R73, R37, R57 §7: a staged publication carrying reaction edits settles in one Xact over every custody owner

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded/publication.rs` (`Sharded::publish_across`, the `involved` set), `rust/crates/shard/src/owner/writer.rs` (`custody_owners`, `reacts`), `rust/crates/shard/src/owner/writer/cross.rs` (`cross_participants`, `owner_shares`), `rust/crates/shard/src/multi/writer/scoped.rs` (`transact_scoped`), `rust/crates/writer/src/multi/writer.rs` (`WriterCore::{require_reaction_index, stage_publication_part, publish_publication_ordered}`), `rust/crates/writer/src/publication/directory/across.rs` (`prepare_publish_across`).
- obligation: (1) a Publish whose staged parts or terminal carry a reaction edit is never settled at home alone while a shard other than home holds a range: its `Xact`'s participants include every custody owner, and each receives a share; (2) every custody root applies the publication's enrollments and withdrawals at the one version of the `Xact`, or none does; (3) a cursor advance the publication carries is guarded by the coordinator's append and covered by each copy, so a stale guard refuses the whole publication, its manifest unsettled; (4) the edits are admitted only over a durable deadline index and under the publisher's unrestricted read authority; (5) N = 1 unchanged.
- maps-to: SHARD-v2 R73, R37, R57 §7; `verification/rtdb/shells/reaction-custody.json`, `verification/rtdb/shells/staged-sharded.json`; `spec/transaction.allium` R73 comment block.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_staged_publication_carrying_reaction_edits_settles_in_one_xact_over_every_custody_owner`.

## SHARD-v2 R73 at N > 1, R60 §4: a restore of shards adopts each custody root's exact reaction checkpoint or refuses

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/fork.rs` (`require_exact_reactions`, `restore_with`), `rust/crates/shard/src/multi/writer/adoption.rs` (`ShardWriter::{apply_restored, reaction_restore_basis}`), `rust/crates/shard/src/owner/home/log.rs` (`HomeLog::{reaction_restore_basis, restore_reactions}` for `SegmentHomeLog`, `MemoryHomeLog`), `rust/crates/fold-persisted/src/row_deadlines/reaction_cuts.rs` (`ReactionBasis::judge`, `RowDeadlineIndex::{reaction_restore_basis, stage_reaction_rewind}`), `rust/crates/writer/src/multi/writer/row_deadlines.rs` (`MemoryDeadlines::{settle_all, reaction_restore_basis, restore_reactions}`).
- obligation: (1) every change of a custody root's enrollments or slots by an owner append records a checkpoint at that decision's version, so a root whose enrollments applied at or below the cut are all in its checkpoint at the cut, and above which no `Place` lies, holds at the cut exactly that checkpoint; (2) a restore of shards is refused before its `Restored` record is begun unless (1) holds at every custody root that holds custody and every owner of its own database is read here; (3) once the record commits, every custody root's enrollments are its checkpoint's and each slot the checkpoint's generation at the cap (re-keyed under the marker where its firing lies above the cap), nothing decided above the cut survives, and applying the record again changes nothing; (4) N = 1 and a database whose roots hold no custody are unchanged.
- maps-to: SHARD-v2 R73, R60 §4, R63; `verification/rtdb/shells/reaction-custody.json`, `shard-restore-in-place.json`; `spec/control-plane.allium` `AReactionCustodyRestoreAdoptsTheExactCheckpointOrRefuses`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_restore_of_shards_adopts_each_owner_s_exact_reaction_checkpoint_or_refuses`.

## SHARD-v2 R73 over §5.1 K6 and R52: an erase that names no row wakes every interest whose selection holds a row it ends

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/writer/src/multi/writer/row_deadlines.rs` (`ErasedReactions::{decision, stage}`, `MemoryDeadlines::observe_erased`), `rust/crates/writer/src/multi/writer/row_deadlines/reactions.rs` (`ReactionInterests::observe_rows`), `rust/crates/fold-persisted/src/head/row_lookup.rs` (`HeadState::{capture_mask, closed_unit_rows}`), `rust/crates/shard/src/owner/writer.rs` (`ShardWriter::{note_closure, note_erased}` at every fold site), `rust/crates/shard/src/owner/writer/row_expiry.rs` (`publish_erased_reactions`), `rust/crates/shard/src/multi/sharded.rs` (`apply_sharded_lineage_mask`), `rust/crates/shard/src/owner/home/log.rs` (`HomeLog::stage_erased_reactions`).
- obligation: (1) for a scoped erase's closure folded at an owner at `v`, and an inherited family mask applied at `vg`, every visible row of that owner the erase ends is read off its head before the erase applies; (2) before the owner decides above the erase, every reaction interest of its custody root enrolled below the erase's version whose selection (table, member place, hash range) holds one of those rows has observed the erase at its version, exactly as an erase naming the row would have; (3) an interest enrolled at or above the version, or holding no such row, observes nothing; (4) a replay or a successor that observes the same erase again arms no second wake; (5) N = 1 and an owner whose custody holds no enrollment are unchanged.
- maps-to: SHARD-v2 R73, §5.1 K6, R52, R61; `verification/rtdb/shells/reaction-custody.json`, `kept-settlement.json`, `refused-holes.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_an_erase_that_names_no_row_wakes_the_interests_holding_the_rows_it_ends`.

## SHARD-v2 V11 (R70): a peer predecessor and an inherited settlement go by version, never by an instant derived from the grant or the data head

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/owner/reads/peers.rs` (`PeerContext::{state_at, predecessor_time}`, `peer_context`), `rust/crates/shard/src/placement/cell_owner.rs` (`CellOwnerEvidence::applying`), `rust/crates/shard/src/kept_owner.rs` (`settle_inherited`, `settle_masked_meta`), `rust/crates/fold-persisted/src/history/erasure.rs` (`DbHead::{settle_kept_event_at, settle_kept, keep_total_count_at, settle_inherited_expiry}`), `rust/crates/fold-persisted/src/history/expiry_carries.rs` (`DbHead::{settle_expiry_contribution_at, settle_erased_contribution_at, settle_grouped_contribution}`).
- obligation: (1) a cross-shard decision at `v` that reads a peer whose head lies above `v - 1` reads it at `(v - 1, T(v - 1))`, `T` the version line's time (home's granted time of the last timed version at or below, else the peer's durable record there), never at a time computed from `v`'s grant; under a non-decreasing clock `T(v - 1) <= T(v)` and may equal it; (2) an inherited mask's kept count, settle-once ledger entry and grouped carry are each admitted at the mask record's own `(time, version)`, so no read at a cut below the record sees them and every read at or above does, whatever the settling owner's data head; (3) the settle-once law is unchanged: an event settles once per (event, place); (4) N = 1 unchanged.
- maps-to: SHARD-v2 §6 V11, R70 (wr-ticks); `verification/rtdb/shells/time-window.json`, `cross-coordinator.json`, `kept-settlement.json`, `owner-mask-fence.json`, `expiry-folded-total.json`, `kept-total-erasure.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_an_inherited_settlement_and_a_peer_predecessor_go_by_the_applying_version`.

## SHARD-v2 R73 at N > 1, R60 §4: a restore at a cut a handoff touched carries the handoff's custody again; custody is readable over the transport

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/fork.rs` (`require_exact_reactions` now answers the handoffs to carry again, `recarry_reaction_custody`, `restore_with`), `rust/crates/shard/src/multi/topology/handoff.rs` (`MovedPlaces::of_placed`), `rust/crates/shard/src/multi/writer/adoption.rs` (`ShardWriter::{moved_places, port}`), `rust/crates/shard/src/owner/port.rs` (`ShardPort::{reaction_enrollments, moved_slots}`), `rust/crates/shard/src/multi/remote/home_side.rs` (`HomeSide::custody_firing`, `RemoteShardPort::custody_firing`), `rust/crates/shard-api/src/{service,client,paths}.rs` (`CustodyFiring`).
- obligation: (1) a restore in place keeps the layout: after every custody root adopted its exact checkpoint at the cut, each `Place` above its receiver's checkpoint (above the cut for a receiver with none) is replayed in version order from its givers' restored roots (enrollments joined, then slots reconciled as the handoff did), so every custody slot of the state at the cut lies at one current owner of its place; (2) a restore is still refused, before its record, for an unrecorded enrollment, a trimmed trail or an owner not running here; (3) replaying again changes nothing; (4) a port that reaches home over the network reads a cursor's custody exactly as home's seat answers it, and a transport that carries no such read refuses, keeping the guard where it is; (5) N = 1 unchanged.
- maps-to: SHARD-v2 R73, R60 §4 and §7.1 (layout kept); `verification/rtdb/shells/reaction-custody.json`, `shard-restore-in-place.json`; `spec/control-plane.allium` `AReactionCustodyRestoreAdoptsTheExactCheckpointOrRefuses` (now with `recarried`).
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_restore_of_shards_adopts_each_owner_s_exact_reaction_checkpoint_or_refuses`.

## Held copies register, are judged and are scanned by stored attachments (R75, K3, K9, X12)

- status: todo
- files: `rust/crates/typed/src/judge.rs` (`held_copy`), `rust/crates/tx/src/transact/candidate.rs` (`Candidate::execute_row`), `rust/crates/shard/src/multi/writer/fold_set.rs` (`written_units`), `rust/crates/maintenance/src/unit_backfill.rs` (`FileAttachments::observe`, `scan_file`).
- obligation: capture preserves the canonical image and stores the hold unit and the source generations that the capture decision leaves open.
  Every attachment is checked for closure and registered at the copy's owner.
  A write attached to a closed unit is refused `Erased`.
  A subsequent erase of the hold unit or a stored generation attachment reaches the copy.
  Marker prefetch, registration, the K9 append check and the first split's file scan use the stored attachments.
- maps-to: `spec/erasure.allium` `EraseByUnit`, `verification/rtdb/shells/held-copy-subject-erase.json`, `erased-units.json`, `scoped-erase.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_no_subject_erase_masks_purges_or_refuses_a_held_copy`.

## SHARD-v2 R60 P1 §3: a merge composes home's catalog by owned-cells masks once, at its Adopted

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/catalog/publish.rs` (`TableCat::{compose_merge, merge_refusal, decide, publish}`, `file_span`, `owned_cells`, `MergeFence`), `rust/crates/fold-persisted/src/catalog/pages.rs` (`BoundedCatalog::{compose_merge, with_pending_merge, merge_fence}`), `rust/crates/fold-persisted/src/head.rs` (`HeadState::{composed, composed_with_census}`), `rust/crates/tx/src/replay.rs` (the `Adopted` composition), `rust/crates/tx/src/transact/state.rs` (`TransactState::fold_place`), `rust/crates/shard/src/multi/writer/adoption.rs` (`ShardWriter::{append_merge_adopted, compose_owed}`).
- obligation: rebind `RTDB.Repr.Catalog.Readmit` from `TableCat::readmit` to `TableCat::compose_merge`: (1) every file admitted before the `Place` reads its cells less the moved ones and no other cell changes; (2) every giver file whose owned cells meet the moved ones reads them here, joined into a file both list, keeping this catalog's lifetime, else admitted as this catalog's own at the `Adopted` (at 0 where a giver erase taints it), `first` unchanged; (3) `last_erase` is the later of the two; (4) the composition of a merge composed already is the identity, and an unpending one is refused; (5) a publication over an input admitted before a pending merge's `Place` whose owned cells meet the moved ones is refused `MergePending`, and one over an input whose mask changed after its plan `InputMaskChanged`; (6) every read of a masked file holds exactly its owned cells' rows; (7) N = 1, with no merge pending or composed, is unchanged.
- maps-to: SHARD-v2 R60 P1 §3, §5 (NOTE-final, owner change: masks are the only format); `verification/rtdb/shells/owned-mask.json`, `merge-readmission.json`, `merge-readmit-order.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::{test_owned_masks_compose_merges_once_fence_them_and_hide_masked_rows, test_merge_composition_keeps_producer_relative_erase_checks_sound, test_a_merge_composes_the_giver_s_root_before_it_disposes_of_the_giver}`.

## held-2 (R75, R57 §6, K3, K13) over the legal-hold final rule: a held copy registers by its hold's unit and exact generation units at its source row's cell, and pre-cutover held state is refused

- status: todo
- files: `rust/crates/tx/src/transact/candidate.rs` (`Candidate::registered_cell`), `rust/crates/maintenance/src/unit_backfill.rs` (`Locate`, `FileAttachments::observe`), `rust/crates/shard/src/multi/writer/first_split.rs` (`HomeFiles::next`), `rust/crates/fold-persisted/src/catalog/unit_filter.rs` (`held_copy_source`, `require_hold_selected`, `hold_unit_digest`), `rust/crates/fold-persisted/src/errors.rs` (`PRE_CUTOVER_HELD`).
- obligation: (1) a held copy's hold unit and each exact generation unit of its image are registered at the place of its source row, never at Home, never by a subject unit, in a live write and in the first split's scan alike, so the family of a hold is the set of places its copies lie at; (2) a `Place` carries a copy's markers with its place, so the receiver owns the hold's family there, and a restore installs the markers and anchors as they stood at the cut; (3) a held copy whose attachments omit its hold's unit, or a posting with no erasure unit, is refused `rtdb.held/pre-cutover` by the first split, which backfills nothing.
- maps-to: SHARD-v2 §5.1 K3, K13, R57 §6, R60 restore in place, R75; Bijection legal-hold contract (finish-rtdb 4fb5b0488e, 649ab2d6fa, 43a68e6e57; correction 265efb3e08), spec/erasure.allium EraseByUnit; `verification/rtdb/shells/held-copy-subject-erase.json`, `first-split.json`, `scoped-erase.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_held_copy_registers_by_its_hold_at_its_source_cell_and_legacy_held_state_is_refused`.

## SHARD-v2 R60 P1 §6: a reference between databases keeps what its referrer reaches, outside home only

- status: todo
- files: `rust/crates/reclaim/src/reach.rs` (`reach`, the `incoming_refs` walk), `rust/crates/reclaim/src/evidence.rs` (`DatabaseReference::readers`), `rust/crates/erasure/src/passes/collection.rs` (`Reachability::project_member`, `Reclamation::{governed_objects, retire_references}`), `rust/crates/unit-store/src/crypt/lineage.rs` (`reference`, `reference_owners`, `incoming_references`, `retire_reference`).
- obligation: (1) while a reference to the owner stands, no object any of its readers' current roots reach (the referrer, and the database whose root of roots lists it) is deleted by a collection of the owner, under every `ReachReaders` but `Live`, which excludes disposed readers; (2) a reference whose `via` is the member being collected is never consulted (home's own roots reach every image they list); (3) a reference is retired only when its readers' roots reach none of the owner's governed objects (its roots' reach, pending retirements and final retirement), and only under the tag it was judged at, so one a split, merge or birth wrote again since stands; (4) every reference is durable before the catalog naming the owner's objects is (split and merge before the `Place`, birth before the child's catalog); (5) N = 1 writes and reads no reference, so its collections decide as before. The Verus `reach_step` laws are unchanged; this extends the walk's successor set, which (1) needs proved over it.
- maps-to: SHARD-v2 R60 P1 §6 (NOTE-final), §2 (gc-shared-fix 9b865fd33a); `verification/rtdb/shells/db-references.json`, `reclaim-kernel-step.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_references_between_databases_keep_what_their_referrers_reach_outside_home`.

## SHARD-v2 R60 P1 K2: kept counts are exact as of any version until P2′ folds them

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/history/erasure.rs` (`DbHead::{with_handed_carries, with_absorbed_carries, kept_carries_as_of, moved_carries, fold_versioned_carries, require_versioned_carries}`, `own_counts`, `absorbed_counts_at`, `superseded_through`), `rust/crates/fold-persisted/src/history/kept_versions.rs` (`VersionedCarries`), `rust/crates/fold-persisted/src/history/fork_child.rs` (the child's kept counts), `rust/crates/shard/src/multi/writer/adoption.rs` (`carry_kept_counts`).
- obligation: (1) head view: after any sequence of absorb and replace carries, `moved_carries` equals the destructive pre-K2 fold's answer; (2) Lemma (exact at u): for every place P and version u, the sum over P's holders at u of `kept_carries_as_of(u, C, holds_P_at_u)` equals P's total at u, given every carry after u is versioned above u (R57 §3.1); (3) K-a: `fold_versioned_carries(v)` leaves the head view and every as-of view at u >= v unchanged and never lowers a total; (4) K-c: a D′ at u is refused iff some replace carry above u predates `versioned_carries_since`; (5) N = 1: no carry, no `VersionedCarries` section, bytes unchanged.
- maps-to: SHARD-v2 R60 P1 §4 "Kept counts (K2)" (NOTE-final K-a, K-b, K-c); `verification/rtdb/shells/kept-versioned.json`, `shard-kept-totals.json`, `cell-partials.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_versioned_kept_carries_keep_every_partial_exact_as_of_a_version`.

## SHARD-v2 R60 P1 P2′: a merged giver is retained until no later cut can lie below its merge

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/history/shard_placement.rs` (`ShardPlacement::{place, stream, succeed, merged_stream, database_at}`, `MergedStream`), `rust/crates/shard/src/multi/sharded/retention.rs` (`giver_disposable`), `rust/crates/shard/src/multi/sharded.rs` (`Sharded::collect_own_databases`), `rust/crates/shard/src/owner/home/times.rs` (`VersionTimes::after`), `rust/crates/shard/src/multi/own/own_log.rs` (`finish_merge_own`), `rust/crates/shard/src/multi/remote/topology.rs` (`merge_remote`).
- obligation: (1) a merged giver's database is disposed of only once its merge finished, home's checkpoint frontier covers the `Stream{giver -> nil}`, and home's checkpoint and every current owner's durable root frontier are at or above some w ≥ v_m⁺ (the first version whose time exceeds t(v_m)); (2) `VersionTimes::after(v)` answers a version ≥ v_m⁺ whenever it answers, including a resumed home whose ledger holds nothing at v; (3) hence every cut C a later birth takes (≤ every owner's durable frontier, snapped by RC6) is ≥ v_m, so `owner_at(·, C)` never names a disposed giver; (4) a merge never disposes of its giver itself; (5) the `merged` record is folded deterministically at the `Place`, ended at the `Stream`, and moved to a lost giver's successor at its `ShardSuccession`.
- maps-to: SHARD-v2 R60 P1 §4 "P2′ makes D′ at C possible" (NOTE-final), SHARD-v2 §7.1 H5; `verification/rtdb/shells/r60-dprime.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_merged_giver_is_disposed_of_only_once_p2_prime_holds_on_v_m_plus`.

## SHARD-v2 R60 P1 §3: composed merges are pruned at the root image, deterministically

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/catalog/pages/root.rs` (`BoundedCatalog::with_head_image`), `rust/crates/fold-persisted/src/history/shard_placement.rs` (`ShardPlacement::merge_finished`), `rust/crates/tx/src/replay.rs` (the `RootPublish` digest check and the `Adopted` composition), `rust/crates/shard/src/catalog_flush.rs` (`flush_home`).
- obligation: (1) the image a writer roots at position p and the image a replay computes at p from any earlier root are equal (the pruned set is a function of the head's placement at p alone); (2) every pruned merge's `Adopted` lies at or below p, so no replay from a root at or above p folds it, and no live merge path reads `composed` for it (its giver's stream is gone); (3) a merge in flight (no `Stream{-> nil}` at or below p) is never pruned, so `compose_owed` and the live repeats still find it.
- maps-to: SHARD-v2 R60 P1 §3 "Composing exactly once" (NOTE-final); `verification/rtdb/shells/r60-dprime.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_composed_merge_is_pruned_from_a_root_image_once_its_procedure_finished`.

## SHARD-v2 R60 P1 §3 L-a: a giver lost between its merge's Place and its Adopted rolls forward

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded/loss.rs` (`Sharded::{lose_declared, complete_lost_merge}`), `rust/crates/fold-persisted/src/history/shard_placement.rs` (`ShardPlacement::succeed` moves the merge to the successor).
- obligation: (1) every merge pending when the owner-loss procedure starts is composed and its `Stream{-> nil}` appended before the `Restored` commits; (2) the `Adopted` names a root listed in home's root of roots under the merge's shard entry by a `RootPublish` below the `Adopted`, at a frontier at or above the giver's last adopted `Place` (M0), so the replay of `Adopted` finds it; (3) no merge is abandoned after its `Place`; (4) a repeat after any step finishes what is left.
- maps-to: SHARD-v2 R60 P1 §3 "A giver lost between the Place and the Adopted" (NOTE-final), §7.1 L1–L6; `verification/rtdb/shells/r60-dprime.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_giver_lost_mid_merge_rolls_forward_through_its_successor_before_the_restore`.

## SHARD-v2 R60 P1 K-a: settled carries fold at home's record, never pruned

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded.rs` (`Sharded::fold_settled_carries`), `rust/crates/shard/src/multi/sharded/retention.rs` (`foldable_through`), `rust/crates/fold-persisted/src/history.rs` (`IndexFamily::CarriesFolded`), `rust/crates/fold-persisted/src/history/erasure.rs` (`IndexHead::fold_versioned_carries`), `rust/crates/shard/src/owner/writer.rs`, `rust/crates/shard/src/owner/reads/exact.rs`, `rust/crates/shard/src/multi/home.rs` (the live, replayed and shipped fold).
- obligation: (1) home logs `CarriesFolded{through}` only when home's checkpoint and every owner's durable root frontier are ≥ `line_after(through)` ≥ through⁺; (2) every owner folds it at the record's version, live and on replay, to the same head; (3) the fold preserves the head view and the as-of view at or above `through`, and prunes nothing (the K2 obligation (3)); (4) no D′ cut C chosen after the record lies below `through`.
- maps-to: SHARD-v2 R60 P1 §4 "Folding, never pruning (K-a)" (NOTE-final); `verification/rtdb/shells/r60-dprime.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_settled_kept_count_carries_fold_at_home_s_record_never_pruned`.

## SHARD-v2 R60 P1 §4: D′ composes every owner at u = C

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/loss/home_loss.rs` (`HomeLossPlan::of` survivors, `successor_listings`, `carry_places`, `require_versioned_listings`, `successor_head`), `rust/crates/shard/src/multi/fork.rs` (`birth_head_at`, `holds_place` at u).
- obligation: (1) every owner at C (`owner_at(·, C)`) is a listing, read from the root of the database that held its stream at C (a giver merged above C from its retained database) at a frontier ≥ C, at its cells at C; (2) every giver merged above C is an H2 survivor; (3) kept counts are each listing's as of C, filtered by `owners_at(P, C)` (K-b), so a place's total at C is exact (K2 lemma); (4) a cut below a pre-K2 replace carry of any listing is refused before anything is composed (K-c).
- maps-to: SHARD-v2 R60 P1 §4 "Births: fork child and D′" (NOTE-final), §7.1 H1–H5, S5; `verification/rtdb/shells/r60-dprime.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_home_loss_successor_composes_every_owner_at_c`.

## SHARD-v2 R60 L8: a receiver whose giver was lost after the Place adopts with `AdoptedTail::Lost`

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/own/own_log.rs` (`giver_lost`, `adopt_lost_tail`, `stage_received`), `rust/crates/shard/src/multi/remote/topology.rs` (`adopt_over_lost`), `rust/crates/shard/src/multi/remote/seated.rs` (`adopt_received`), `rust/crates/format/src/log_record/{shard.rs,wire/shard.rs}` (`AdoptedTail::Lost`, oneof tag 6), `rust/crates/tx/src/replay.rs` (`fold_adopted` refuses a lost tail at home).
- obligation: (1) a receiver adopts with a lost tail exactly when the database that held its giver's stream at the `Place` was retired by a `ShardSuccession` (neither the giver's current stream nor a merged one), so a live giver's tail is never skipped; (2) the receiver's state after its `Adopted{Lost}` equals the giver's durable root restricted to the moved places plus home's globals through the `Place`, and every version of the giver above that root lies above the loss's cut C (RC2, RC4 hold at C); (3) home never folds a lost tail (its lost giver's merge completes through the successor, L-a); (4) the adoption is idempotent, keyed by the `Place`.
- maps-to: SHARD-v2 R60 §2 L8, S4 (`docs/endgame/shard/SHARD-v2.md`, design-r60 NOTE-final); `verification/rtdb/shells/owner-loss-l8.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_receiver_whose_giver_was_lost_after_the_place_adopts_with_a_lost_tail`.

## SHARD-v2 R60 RV2: a lost home's successor starts its line at F′

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/history/restore.rs` (`DbHead::{with_succession, birth_succession}`), `rust/crates/fold-persisted/src/history/pins.rs` (`DbHead::with_carried_holds`), `rust/crates/tx/src/replay.rs` (the fork birth's fixed stream), `rust/crates/tx/src/log_entry.rs` (`encode_genesis`'s offset rule).
- obligation: (1) D′'s first frame holds `F′` > `C` and every later frame is aligned at `F′ − (at + 1)`, so no version of D′ equals one the lost line used at or above `C`; (2) `(C, F′)` is refused `feed-restored` and by `check_not_undone`, and every cursor at or below `C` continues; (3) only a declared-loss successor forked at a point may seal its genesis off offset 0, and only above its log position.
- maps-to: SHARD-v2 R60 §2 H4, §3 "Restore chain", "Cursor holds", §6 RV2 (design-r60 NOTE-final); `verification/rtdb/shells/r60-dprime.json`, `frame-address.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::{test_a_lost_homes_successor_starts_its_line_at_f_prime, test_every_genesis_is_sealed_at_offset_zero}`.

## SHARD-v2 R60 L8: a receiver lost before any root of it was listed re-adopts from its giver's retained tail

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded/loss.rs` (`Durable`, `Sharded::{durable_state, open_successor, readopt_successor}`), `rust/crates/shard/src/multi/home/handed.rs` (the giver-trim bound it relies on), `rust/crates/shard/src/multi/remote/seated.rs` (`adopted_base`).
- obligation: (1) `f_s` of an unrooted receiver is its `Place`, so C ≤ the `Place` and RC4 holds from durable state; (2) the giver-trim rule keeps every giver frame in (base frontier, `Place`] until a root of the receiver (or its successor) above the `Place` is listed, so the re-adoption reads the same tail the lost receiver adopted; (3) the successor's root above the `Place` and home's `Adoption` are durable before the `Restored`, so a replay never re-adopts nor loses the tail (R63); (4) a giver lost in the same procedure is never read above its durable root.
- maps-to: SHARD-v2 R60 §2 L8, §1 "Giver trim", F1/R6 (design-r60 NOTE-final); `verification/rtdb/shells/{owner-loss-l8,handed-trim}.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_an_unrooted_lost_receiver_re_adopts_from_its_giver_s_retained_tail`, the handed-trim mutants.

## SHARD-v2 R60 P1 §4 seam D: a birth's deadline holders at u, the giver's at D′

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/owner/reads/fresh.rs` (`Unadopted`, `deadline_owner_in_at`, `birth_custody`, `reaction_holders_in_at`), `rust/crates/shard/src/multi/birth_deadlines.rs` (`BirthDeadlines::at`, `reaction_holders`, `BirthDeadlineSources`), `rust/crates/fold-persisted/src/history/shard_placement.rs` (`custody_judged`, `trail_floor`).
- obligation: (1) the holder listings' shares tile the cell space at `u`, each cell in exactly one; (2) a cell's holder is its owner at `u` where the owner adopted its `Place` by `u` (home's record at or below `u`, or a root of its own at or below `u` above the `Place`), never judged at the map's head; (3) at a fork (`Unadopted::Refuse`) an unadopted owner refuses retryably; at D′ (`Unadopted::Giver`) its cells go to the owner just below that `Place`, judged at `u` by the same rule, recursively, and a holder the trail cannot determine (a trimmed trail, or a `Place` below the trail's floor with no root above the floor) refuses retryably; (4) an owner change after `u` changes nothing; (5) a reaction custody address is held by exactly the holders of a cell of its member place.
- maps-to: SHARD-v2 R60 P1 §4 "Deadline state", D-a (NOTE-final); the owner's ruling on DEADLINE_HOLDER_UNADOPTED at D′ (2026-12-11); `verification/rtdb/shells/birth-deadlines.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_birth_takes_each_deadline_slot_from_its_holder_at_u_rewound_to_the_cut`.

## SHARD-v2 R60 L4, L5, S4: an owner seated on another node is succeeded through a transient seat and handed back

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded/loss.rs` (`Sharded::{lose_owners, lose_declared, release_to_seats}`), `rust/crates/shard/src/multi/home.rs` (`Home::current`), `rust/crates/shard/src/multi/remote/seated.rs` (`start_seated` of the successor).
- obligation: (1) at most one writer of the successor database appends at a time: home's transient seat until `release_to_seats`, then the seat's start, whose take-over fences it; (2) the lost seat at epoch `e` (its database sealed `End{Lost}`) is never credited: every grant, root publication and mail answer is refused stale once the succession raised the epoch (authority = (database, epoch)); (3) the successor handed back holds the `Restored` through its listed root or catches it up from home's globals; (4) with a zombie seat and a home failover at every step, no acknowledged version after L1 is undone.
- maps-to: SHARD-v2 R60 §2 L4, L5, S4 (design-r60 NOTE-final), §9 item 5 ("the procedure L1–L6, with a zombie seat and a home failover at every step"); `verification/rtdb/shells/owner-loss-l8.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_an_owner_seated_elsewhere_is_succeeded_through_a_transient_seat_and_handed_back`.

## SHARD-v2 R60 RE5(b): a fork child composed at N > 1 is re-purged before its head is adopted

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/cell/src/lifecycle/seats/fork.rs` (`Seats::{fork_reaction_roots, repurge_composed_birth}`), `rust/crates/shard/src/multi/fork.rs` (`birth_head` purge frontiers, the lowest of every listing), `rust/crates/erasure/src/passes/erasure/repurge.rs` (`Collector::repurge_inherited`).
- obligation: (1) no head of a fork child born on a composed catalog is adopted before `repurge_inherited` succeeded over its root for every listing's database as predecessor (the parent's home database and every owner database the map names); (2) the child's purge frontier of each unit is the lowest of every listing's, so a file two listings share is judged at the lower; (3) every closed unit whose frontier is absent or below the newest K11 completion at a predecessor is re-run over the child's inherited files.
- maps-to: SHARD-v2 R60 RE5(b), R60 P1 §4 ("RE5(b) runs per listing at compose", NOTE-final); `verification/rtdb/shells/birth-deadlines.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_birth_takes_each_deadline_slot_from_its_holder_at_u_rewound_to_the_cut`.

## SHARD-v2 R60 §2 H2–H5: D′'s transient seats, X6, flush to C, references and RE5(b)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/loss/home_loss/successor.rs` (`compose`, `require_unplaced_since`, `owed_copies`, `append_copies`, `TransientSeat::flush_to`, `covering`), `rust/crates/writer/src/multi/fork.rs` (`Forks::{fork_lost, successor_birth, require_unplaced_since}`), `rust/crates/unit-store/src/crypt/lineage.rs` (`retire_lost_owners`, `lost_owner_disposable`).
- obligation: (1) every survivor's database is taken over before any frame of it is read, so no acknowledgement of it lands after D′ is composed; (2) every listing at C is a root covering its owner's stream through C by fold version; (3) the only decisions settled are committed Xacts at or below C whose nonempty share is unrooted and uncopied; (4) F′ > every version the lost line could have acknowledged; (5) D′ references every owner database, and every prepared one is retired, before its catalog is durable; (6) D′'s inherited files are re-purged against each listing's predecessor before its birth root is adopted; (7) a retired owner is disposed of only after ForkMaterialized and every carried hold passed C.
- maps-to: SHARD-v2 R60 §2 H1–H5, §3 RE5(b), §6 RV2, S5 (design-r60 NOTE-final); R60 P1 §4 (design-r60-p1 NOTE-final); `verification/rtdb/shells/{r60-dprime,shard-lifecycle-guard}.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::{test_a_lost_homes_successor_seats_fences_flushes_and_repurges, test_no_n_greater_than_one_fork_restore_or_loss_path_runs_the_n_equal_one_code}`.

## R79 tidy: re-point the Lean mounts of the moved frame header

- status: todo
- files: `verification/rtdb/RTDB/Multi/StreamOrder.lean`, `verification/rtdb/RTDB/Multi/ParkHandBack.lean`, `verification/rtdb/RTDB/Writer/Sequencer.lean`, `verification/rtdb/RTDB/Log/FrameAddress.lean` (their `log/src/frame_header.rs` citations).
- obligation: mechanical. `FrameHeader`, `FrameCoordinates`, `FrameAddress`, `RestoredControlFields` and their error codes now live in `rust/crates/history/src/frame_header.rs` (`rtdb_history::frame_header`, `rtdb_history::errors`), unchanged, so the shared certificate verifier in `rtdb-adapter-api` (Foundation only) can decode headers (R79 §3.3). Re-point the doc citations; no theorem changes.
- maps-to: R79 NOTE-final §3.3, §10 seams; `verification/rtdb/shells/{frame-address,frame-commitment,frame-overhead,stream-order,multi-replay,fork-filter-opening,restore-scales}.json` (re-pointed).
- mutation-controls: unchanged.

## SHARD-v2 R60 §2 H2, X6: a decision below a lost home's checkpoint is settled from the retained streams

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/loss/home_loss/successor.rs` (`compose`, `replayed_globals`, `TransientSeat`).
- obligation: (1) every committed `Xact(v)`, v at or below C, that a surviving stream or the lost home's retained stream holds and that names a survivor whose stream (its base root's frontier, or its last frame) ends below v, is appended to the survivor's own log as the copy home owed it, wherever the decision lies relative to any checkpoint; (2) a copy at or below the survivor's root frontier is never appended again (X5); (3) each survivor's transient replay folds the global records home's retained stream holds in (root, C], in version order, and no placement record the checkpoint's map holds.
- maps-to: SHARD-v2 §4 X5, X6, X9, R60 §2 H2 (design-r60 NOTE-final); `verification/rtdb/shells/r60-dprime.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_transient_seat_settles_decisions_below_the_checkpoint_and_replays_home_s_globals`.

## SHARD-v2 R60 §2 H5, R1: a lost home's retired owners are disposed of by its successor under the floor receipt

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/loss/home_loss/disposal.rs` (`dispose_lost_owners`, `due`), `rust/crates/unit-store/src/crypt/lineage.rs` (`retire_lost_owners`, `retired_owners_of`, `lost_owner_disposable`), `rust/crates/erasure/src/passes/collection/history_floor.rs` (`lost_owners_settled`, `certify_history_collection`), `rust/crates/writer/src/multi/flush.rs` (`collect`).
- obligation: (1) a retired owner of a lost home is driven to disposal only once its successor's head holds no fork edge and no cap and every live cursor hold of the successor has read past the owner's cut; (2) the successor's history floor receipt is never recorded while a retired owner has no published disposal receipt with its key leases past; (3) a database that succeeds no lost home of shards reads and writes none of it.
- maps-to: SHARD-v2 R60 §2 H5, R1 (design-r60 NOTE-final); `verification/rtdb/shells/r60-dprime.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_the_retired_owners_of_a_lost_home_are_disposed_of_by_its_successor_under_the_floor_receipt`.

## R79 §3.4 lemma L-V5: any durable Mark with `w ≥ v` certifies `v`

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `verification/rtdb/CertifiedCut.tla` (new invariant), `rust/crates/shard/src/multi/tests/model/protocol.rs` (a law judged by a later Mark), `rust/crates/shard/src/multi/home/mark.rs`, `rust/crates/shard/src/multi/marks.rs` (doc citations of the lemma).
- obligation: let `M` be a durable Mark with `M.w ≥ v` and `g_s = M.last_grant_s`; if every owner `s` has a durable frame or copy at a version `≥ min(g_s, v)`, or is fenced at or past it, then every record at a version `≤ v` that will ever be durable in any owner's stream is already durable. Model-check it judged by a later Mark, not the earliest, over the seven cases: (1) a release that lowers the listing; (2) home's owed retraction to 0 after its copy landed; (3) an `unknown_through` raise; (4) a release followed by a regrant above `w`; (5) a non-home `Xact` participant's owed entry resolved by a `Void` copy (X7); (6) an R60 `ShardSuccession` discharging grants above `C`; (7) a home failover combined with an owner segment roll under the S3 exemption.
- maps-to: R79 NOTE-final §3.4, §10 (CR2), §12.1; SHARD-v2 §3 V5′. **Spec amendment owed (later Logkeeper PR, recorded here because lanes do not edit Logkeeper):** SHARD-v2 §3 V5′ "take the earliest durable Mark with `w ≥ v`" becomes "any durable Mark with `w ≥ v`, the earliest being the tightest (lemma L-V5, R79)", a relaxation the lemma proves, not a redesign.
- mutation-controls: one mutant per case, each a Mark that omits the case's grant while a frame at it is still to land (the model law must fail it).

## R79 §3.1, §3.3: Verus for the fold, the Merkle trees and the range proof

- status: todo
- files: `rust/crates/history/src/merkle.rs` (`leaf_hash`, `node_hash`, `root`, `Peaks::{push, tree_root}`, `RangeProof::{prove, verifies}`), `rust/crates/history/src/mark_fold.rs` (`MarkFold::{encode, decode}`, every `FoldLeaf::{encode, decode}`), `rust/crates/history/src/frame_header.rs` (`PLACED`, `HEADER_CONTROL`, `mark_fold_digest`, `xact_control_digest`).
- obligation: (1) `Peaks::tree_root` of the peaks after `n` pushes equals `root` of the `n` leaves (RFC 6962); (2) `RangeProof::verifies(run, tree)` implies `run` is exactly the leaves at `[first, first + run.len())` of the list `tree` commits (binding under collision resistance), and `prove` is complete for every non-empty in-range run; (3) every fold and leaf decoding is the left inverse of its encoding and refuses every other byte string (one encoding); (4) a header carries at most one commitment, `PLACED` only on a continuing frame, and the control kind is bound under the seal.
- maps-to: R79 NOTE-final §3.1, §3.3, §10 (CR6 premises); unit tests `merkle::tests`, `mark_fold::tests`, `frame_header::tests::{placed_is_bit_0x80_of_the_variant_byte_and_never_rides_on_a_genesis, a_control_commitment_round_trips_at_the_length_of_a_restore_commitment_and_never_beside_one}`.
- mutation-controls: `RangeProof::verifies` without the unused-hash check; `Peaks::push` merging one peak too few; a decode that accepts a trailing byte.

## SHARD-v2 R60 P1 §4 seam D: a birth's folded deadline rows follow the slots' holders, and carried custody is read again

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/birth_deadlines.rs` (`BirthDeadlineSources::{folds, recarries}`, `fold_plan`, `recarries_of`), `rust/crates/cell/src/lifecycle/seats/fork.rs` (`Seats::{compose_birth_deadlines, listing_roots}`).
- obligation: (1) every row's folded deadlines at the cut and its slots are read from the same listing, the holder at u, so at D′ an unadopted owner's cells come from its giver for both; every cell is read from exactly one listing; (2) every custody a `Place` at or below u carried into a holder above the holder's newest reaction checkpoint at or below u is read again from its giver's checkpoint at the `Place` and joined with the holder's own by the handoff's rule, the holder's own last; (3) a holder whose checkpoint the trail does not reach is refused `PLACEMENT_TRIMMED`; (4) at N = 1 nothing is composed.
- maps-to: SHARD-v2 R60 P1 §4 "Deadline state" and D-a, R73 (design-r60-p1 NOTE-final); `verification/rtdb/shells/birth-deadlines.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_birth_takes_each_deadline_slot_from_its_holder_at_u_rewound_to_the_cut`.
## R79 §3.1 CR4, CR6: the Mark fold is a function of home's log, and every tenure's lease bounds its grants

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/history/shard_placement.rs` (`fold_record` Mark arm, `mark_step`, `compose_mark_fold`, `place` merge fence), `rust/crates/fold-persisted/src/history/shard_placement/mark_fold.rs` (`tenure`, `push_trail`, `owner_rows`, `placement_leaves`, `restored_fold`, `declared_loss`), `rust/crates/shard/src/multi/home/mark.rs` (`begin_mark`, `open_tenure`, `MarkLedger::tenure_due`), `rust/crates/shard/src/multi/home.rs` (`grant_for`, `grant_xact_for`, `PendingGlobal::commit`).
- obligation: (1) CR6: for every home log prefix ending at a Mark, the digest home composes equals the digest every replay of that prefix computes (home composes only once no global of its below the Mark is begun and unfolded); (2) CR4: every grant of a tenure lies at or above its row's `first_version` and at or below its `lease_v_at_end`; the tenure's Mark precedes its first grant to an owner other than home and a resumed home's first grant; a Mark of an older home epoch than the newest row is refused; (3) a merge fences its emptied giver at `v_m − 1`, so V5′ holds for it without its frames.
- maps-to: R79 NOTE-final §3.1, §4, §10 CR4, CR6; `verification/rtdb/shells/mark-fold-replay.json`; `CertifiedCut.tla` cases zombie home, home failover with a shard roll.
- mutation-controls: `verification/rtdb/shell_gate.py::test_the_mark_fold_is_replayed_composed_and_opens_each_tenure`.
## R79 §3.3: Lean refinement of the one cut verifier against CR1–CR5

- status: todo
- files: `rust/crates/history/src/certificate.rs` (`verify`, `judge`, `single_log`, `in_force`, `classify`, `tile`, `holds_segment`, `home_frame`, `owner_frame`), `rust/crates/adapter-api/src/evidence/certificate.rs` (the wire entry, which delegates), `rust/crates/embedded/src/memory.rs` (`MemoryRead.evidence`).
- obligation: model `verify` and prove that a verified certificate implies (CR1) the owner set is exactly `{home}` ∪ the shards whose canonical placement leaves under `E_v` meet a selected window of a placed table; (CR2) every owner is sealed at some `u` with `min(last_grant, v) ≤ u ≤ J.w` under `J`, or fenced at or past it, so by lemma L-V5 every record at or below `v` that will ever be durable is durable; (CR3) a non-home frame's epoch and database are the row's in force at `u`, its segment the entry of `J`'s index for `(shard, epoch)` with the greatest base at or below `L` (a later registration at or below `L` supersedes), and `u ≤ J.w`; (CR4) its home epoch is admitted by a tenure row of `J` at `u`, below that tenure's closing lease; (CR5) single-log evidence that verifies is never `PLACED`; and no field of `ClientState` changes unless `verify` returns `Ok`.
- maps-to: R79 NOTE-final §3.3, §3.5, §5, §10 (CR1–CR5); unit tests `rtdb_history::certificate::tests`, `rtdb_adapter_api::evidence::certificate::tests`, `rtdb_embedded::memory::tests::an_embedded_read_proves_no_frame_and_judges_through_the_one_verifier`; `verification/rtdb/shells/cut-verifier.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_the_one_cut_certificate_verifier`.

## SHARD-v2 §2 and R46: Cold park and terminal seal hold every shard's history at home

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded.rs`, `rust/crates/writer/src/multi/park.rs`, `rust/crates/cell/src/lifecycle/seats/terminal.rs`, `rust/crates/cell/src/lifecycle/node_heads.rs`.
- obligation: A Cold seal follows the durable merge of every local and remote owner, and its root contains every cell and stream without external shard roots.
  A terminal successor or split seal checks that property on the exact parked version it seals, including a head parked by an earlier writer.
- maps-to: SHARD-v2 §2, R46, SHARD-v1 §8 and `spec/shard.allium` (`ParkHandsBackToSingleWriter`).
- mutation-controls: skip the remote merge, skip prepare_park before the Cold fence, drop the placement or root check, or certify a head version other than the one the terminal seal expects.

## R79 §3.2 (S1, S2, S3, CR9): owner segments registered after the head CAS, accepted only from the current epoch and seat

- status: todo
- files: `rust/crates/log/src/seat.rs` (`Seat::{with_owner, register_owner, registered_epoch, send_on, roll}`, `owner_segment`), `rust/crates/shard/src/multi/own/own_log.rs` (`OwnLogPort::append`, `HomeRegistrar`), `rust/crates/shard/src/multi/home/segments.rs` (`Home::register_segment`), `rust/crates/fold-persisted/src/history/shard_placement.rs` (`accepts_segment`, the `OwnerSegment` fold arm), `rust/crates/fold-persisted/src/history/shard_placement/mark_fold.rs` (`register_segment`, `segment_holding`).
- obligation: in `CertifiedCut.tla`: (1) CR9, no owner record lands in a segment before that segment's `OwnerSegment` is durable, and every registration follows the head CAS that installed the segment, under the shard's current epoch; (2) a segment whose CAS lost, and a zombie seat's segment (its epoch fenced before its `OwnerSegment` landed), is never in the index; (3) S2, after any interleaving of retried rolls the index holds one segment per log range of `(shard, epoch)`; (4) S1, a frame of epoch `e` rolled under granted versions and followed by an epoch change stays provable under every later Mark until the floor prunes it; (5) S3, a resumed home's registration wait never blocks home's own control records, so a home failover combined with a shard roll terminates.
- maps-to: R79 NOTE-final §3.2, §6, §10 (CR3, CR9), Appendix A S1–S3; `verification/rtdb/shells/owner-segments.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_owner_segments_register_after_the_cas_under_the_current_epoch`.

## SHARD R85 adopted clearance across restart

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/tx/src/transact/state.rs` (`fold_place`), `rust/crates/shard/src/multi/writer/adoption.rs` (`replay_stream`, `compose_owed`), `rust/crates/shard/src/multi/remote/seated.rs` and `rust/crates/shard/src/multi/remote/peers.rs` (receiver root opening).
- obligation: The reopened receiver reconstructs the exact signed clearance image of its cells under the committed erase mask before replaying subsequent owner frames.
- maps-to: `spec/transaction.allium` Total group clearance, and `verification/rtdb/RTDB/Multi/OwnWake.lean`.
- mutation-controls: Omit the receiver checkpoint for clearance-only carries, fold a participant suffix before opening its owner image, or retain contributions from outside the receiving owner’s cells.
## SHARD-v2 R60 §3 and S2: an in-place restore reconciles ordinary ROW deadlines at every owner

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/row_restore.rs`, `rust/crates/shard/src/owner/home/log.rs` (`SegmentHomeLog::restore_row_deadlines`), `rust/crates/shard/src/multi/writer/adoption.rs` (`apply_restored`), `rust/crates/shard/src/multi/sharded.rs` (`start_shards`), `rust/crates/fold-persisted/src/row_deadlines.rs` (`restored_row_slots`, `row_restore_marker`, `record_row_restore`).
- obligation: each seated owner folds ordinary ROW arming history at C for the cells it holds in the preserved placement, drops slots armed above C and re-arms a firing above C under the restore's new event, while a surviving firing keeps its fired index entry.
  The slot and fired roots publish with the same restore marker, so replay can finish timer reporting and leaves later durable transitions in place.
  A reaction-custody handoff replay cannot change ordinary slots.
- maps-to: SHARD-v2 R60 §3, §4 and S2, P1 §4 seam D; `spec/shard.allium`; `verification/rtdb/shells/shard-restore-in-place.json`.
- mutation-controls: skip an owner's ROW rewind, read the current head instead of C, remove its cell filter, omit deletion of slots absent at C, publish without its marker, or replay ordinary handoff slots along with reaction custody.

## R79 §3.2: owner writers feed their seal archives through home's pack code

- status: todo
- files: `rust/crates/writer/src/multi/cut_evidence.rs` (`ArchiveSource`, `ArchiveFeed::{keep_packs, keep_committed}`, `packs_due`; `WriteView::keep_evidence` now delegates), `rust/crates/writer/src/multi/writer.rs` (home's commit decides due packs by `packs_due`), `rust/crates/shard/src/owner/home/log.rs` (`SegmentHomeLog::append` keeps due packs before answering), `rust/crates/shard/src/multi/own/own_db.rs` (every owner seat gets its database's feed).
- obligation: (1) re-point the mounts in `RTDB/Multi/GroupCommit.lean`, `RTDB/Serve/ForkBirthRetention.lean`, `RTDB/Reclaim/PlacedRegister.lean` from `WriteView::keep_evidence`'s body to `ArchiveFeed::keep_packs` (same steps, same order: pack, publish keys, repair name, index); (2) for owners: every Exact cut of an owner database at or above its restorable floor is, once its pack is full or its segment fenced, in that database's archive before the append that completed it answers, so a retained cut's owner seal outlives the segment (R79 §3.2 "Sources of seals" 4).
- maps-to: R79 NOTE-final §3.2, §10 seams (rtdb-writer: the owner archive feed); `verification/rtdb/shells/owner-seal-archive.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_owners_feed_their_seal_archive_before_replying`.

## SHARD area dependencies (NEW, SHARD-v2 §9 and N = 1 note §2)

- status: todo
- files: rust/crates/shard/AREAS.tsv, verification/rtdb/shells/shard-areas.json, tools/crate-graph/shard_areas.py
- obligation: Owner code uses only owner and placement, and placement uses only placement, modulo the shrinking inventory of references from before the split.
- maps-to: shard-areas shell; the placement, owner and multi crate module areas.
- mutation-controls: Import the Xact ledger from an owner module by an absolute path, by a relative path, or through the crate facade, and check that all three fail.
  Import an owner type from placement and check that it fails.

## R84 Lean replaced writer exclusion

- status: todo
- files: `verification/tla/FencedHandoff.tla`, `spec/transaction.allium`, `spec/history.allium`, and the Bijection tenure-fence driver and consumer bindings once the R84 source lands.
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

## SHARD placement bindings (MOVED, SHARD-v2 R37, R43, R44, R52, R53, R57, R61, R70, R77)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/placement/{cell_owner,custody,footprint,parts,tiling}.rs, rust/crates/shard/src/owner/reads/pinned.rs
- obligation: Preserve the existing tiling, custody, claims, part placement, and kept-settlement proofs at the moved definitions.
- maps-to: cell-tiling, change-scan, escrow-bounds, kept-settlement, no-place-owner, owner-mask-fence, partials-sum, place-census, scoped-erase, slice-handoff, staged-sharded and text-partials.
- mutation-controls: Replay the existing mutation controls at the relocated placements and at the pinned cut's tiling call.

## SHARD multi bindings (MOVED, SHARD-v2 §§2–9 and R79)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/**` and the ShardWriter child declarations in `rust/crates/shard/src/owner/writer.rs`.
- obligation: Preserve the existing production and model correspondences at the relocated definitions, including the R79 segment registration under Home.
- maps-to: adopted-replay, age-flush, aligned-switch, anchor-table-compaction, birth-deadlines, bound-judge, cell-partials, certified-cut, copied-tail, cross-coordinator, cursor-hold, cut-time, db-references, deadline-adopted, erasure-removal, escrow-bounds, first-split, floor-evidence, floor-raise, flush-mail, fresh-read, global-gate, group-commit, handed-trim, held-across-owners, held-copy-subject-erase, home-failover, home-mark, home-resume, index-prefetch, issued-bounds, kept-settlement, lost-copy, lost-own, lost-resolution, mark-fold-inputs, mark-fold-replay, merge-readmit-order, model-laws, named-floor, no-place-owner, own-wake, owned-mask, owner-catalog-maintenance, owner-family-admission, owner-loss-l8, owner-mask-fence, owner-pool-resolution, owner-root-floor, owner-seal-archive, owner-segments, partials-sum, placed-row-keys, pool-due-move, purge-frontier, quota-backstop, r60-birth, r60-dprime, r60-fork-paths, reaction-custody, read-lease, read-only-participant, reader-epoch, receipt-handoff, receiver-placed, refused-holes, remote-port, replica-restore, reservation-order, restorable-floor, restore-scales, retired-history, root-chain, root-sketches, row-settle, scope-remote, scoped-erase, seat-candidates, seated-adopt, seated-root, seated-trim, shard-calibration, shard-capacity, shard-catalogs, shard-clock, shard-completeness, shard-disposal, shard-due-route, shard-fence, shard-flush-erasure, shard-fork-child, shard-generation-floor, shard-holder-reads, shard-home-loss, shard-kept-totals, shard-lanes, shard-lifecycle-guard, shard-loss, shard-owner-loss, shard-quota, shard-remote-run, shard-restore-in-place, shard-routers, shard-runtime, shard-seat, shard-slots-move, shard-sweep, shard-total-clearance-transfer, shard-unreachable, slice-handoff, split-handoff, stage-leases, staged-handoff, staged-remote, staged-sharded, stream-merge, stream-order, suspension, text-partials, time-window, timed-global, typed-place, version-ceiling, version-lease, version-time, window-pending, write-kinds, x9-live, xact-grouped, xact-hold, xact-ledger.
- mutation-controls: Replay the existing mutation controls against the same definitions at their new paths.

## SHARD owner bindings (MOVED, SHARD-v2 §§2–9)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/owner/**`.
- obligation: Preserve the owner read, writer, and version-time correspondences at the relocated definitions.
- maps-to: adapter-judge-step, aligned-switch, answer-owners, birth-deadlines, bound-judge, cell-partials, cell-tiling, change-scan, claim-across, cross-coordinator, cross-fold, cut-certificate, cut-time, deadline-adopted, derived-read-footprint, erased-units, erasure-removal, escrow-bounds, floor-raise, floor-reads, fresh-read, global-gate, global-stamp, group-commit, held-across-owners, home-failover, home-mark, home-resume, index-prefetch, kept-settlement, lost-resolution, mark-fold-inputs, multiplexed-replay, named-floor, no-place-owner, own-wake, owned-mask, owner-catalog-maintenance, owner-family-admission, owner-mask-fence, owner-scoped-reads, owner-seal-archive, partials-sum, pin-floor, place-census, placed-membership-narrowing, placed-row-keys, primary-row-page, purge-frontier, r60-dprime, r60-fork-paths, reaction-custody, read-lease, read-only-participant, reader-epoch, refused-holes, remote-port, replica-restore, reservation-order, retired-history, root-chain, row-settle, scoped-erase, section-coverage, shard-calibration, shard-completeness, shard-due-route, shard-dynamic-family-witness, shard-expiry, shard-fence, shard-kept-totals, shard-lanes, shard-quota, shard-ranked-merge, shard-restore-in-place, shard-routers, shard-runtime, shard-slots-move, shard-sweep, shard-text-epochs, shard-total-clearance-transfer, shard-turn-occupancy, sharded-serving, slice-handoff, split-handoff, sql-stage-shares, stage-leases, staged-sharded, system-xact, text-partials, time-window, timed-global, typed-place, version-ceiling, window-pending, witness-owners, write-kinds, xact-grouped, xact-hold, xact-ledger, xact-refuse.
- mutation-controls: Replay the existing mutation controls at the relocated definitions.

## SHARD read bindings (MOVED, SHARD-v2 §§3–4, §6, R42 and R70)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/owner/reads/{held,peers,pinned}.rs`, `rust/crates/shard/src/multi/reads/reader_lease.rs`, `rust/crates/shard/src/multi/failover/registration.rs`.
- obligation: Preserve the held-cut lifetime and whole-set admission, the peer predecessor, and the feed registration renewals at the moved definitions.
- maps-to: read-lease, home-mark, claim-across, cross-coordinator, floor-reads, remote-port, time-window, and write-kinds.
- mutation-controls: Replay the existing controls and mutate the retention hold to ask for no owners.

## SHARD port bindings (MOVED, SHARD-v2 §§3–7)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/owner/port.rs`, `rust/crates/shard/src/multi/{port,flush_port}.rs`.
- obligation: Preserve the owner calls, their coordinated extensions, and the forwarding from the flush gate to its wrapped port.
- maps-to: certified-cut, funded-clock-range, group-commit, home-mark, refused-holes, shard-fence, shard-quota, time-window, write-kinds and xact-grouped.
- mutation-controls: Replay the existing call and forwarding controls under the split traits.

## R88 owner address and installed end (SHARD-v2 §2)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/own/{own_db,own_log}.rs`.
- obligation: Preserve the final-end and copied-tail correspondence when the receiver authenticates through a different pool and finishes an interrupted live move from its durable source end.
- maps-to: RTDB.Multi.CopiedTail, RTDB.Multi.LostOwn, owner-pool-resolution.
- mutation-controls: skip the persisted owner address, accept an end without a last segment, or let a different pool complete the move.

## R84 owner tenure fence folds

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/owner/writer.rs, rust/crates/shard/src/owner/writer/cross.rs, rust/crates/shard/src/owner/reads/exact.rs
- obligation: Home alone orders tenure fence mutations, and every live or replayed owner folds them at the original home version before deciding at a later grant.
- maps-to: SHARD-v2 §5 and A13, R84 F1 and F3.
- mutation-controls: Permit a fence edit in an Xact, omit the global fold during live delivery or replay, or stamp the owner-local version.

## R84 fence floors at ShardSuccession and D′

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/multi/sharded/loss.rs, rust/crates/shard/src/multi/fork.rs, rust/crates/shard/src/multi/loss/home_loss/successor.rs
- obligation: Preserve every durable tenure fence floor across succession by joining the owner's recovered head and surviving home, and at D′ by joining every surviving root independently of its row share at C.
- maps-to: SHARD-v2 RC7, R84 F1 and F2.
- mutation-controls: Use only one head at succession, skip roots that hold no cells at C, or retain predecessor confirmations.

## R87 §8(b).1 first-split staged retirement

- status: retired (S3E, GONE-WITH-MECHANISM)
- The first split and its exceptional cursor advancement are gone.
- Home Publish authenticates each held body before judgment.
- Home retirement requires a settled prefix, absence from the installed root, the current lineage, and a custody claim no newer than the writer epoch.
- The both-region custody settlement remains bound by `staged-publication`.

## R88 split receiver authority (SHARD-v2 §2, §7)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{sharded.rs,remote/seat_intents.rs,own/own_db.rs}`, `rust/crates/cell/src/shard_node.rs`, `rust/crates/host/src/shard_front.rs`.
- obligation: Preserve the unique installed seat and adoption correspondence across the durable intent, Place, source end and destination head.
- maps-to: RTDB.Multi.CopiedTail, shard-remote-run, r88-split-seat.
- mutation-controls: skip Open, pool class or PoolDomain, skip the domain mirror, select again after a durable intent, or trust a peer with a different physical pool.

### R79 durable openings and read certificate delivery

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/history/shard_placement/mark_fold.rs`, `rust/crates/shard/src/multi/reads/certificate.rs`, `rust/crates/database/src/serving.rs`
- obligation: prove that retained trail and judge openings still match the sealed Mark after pruning, and that every requested placed read emits a certificate accepted by the shared verifier or a retryable refusal.
- maps-to: R79 §3.3, §3.5, CR1–CR7 and SHARD-v2 §3 V5′.
- mutation-controls: skip saving a trail opening, verify a different selection, allow a placed Exact frame on the single-log path.

### R79 N8-a certificate evidence during merge adoption

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/reads/certificate.rs`, `spec/shard.allium`.
- obligation: Show that the server requires a sealed frame reaching the owed version for each pending merge giver, even if a pre-adoption Mark carries its Place fence or a succession changed the giver database.
- maps-to: R79 CR2, certified fork design §5.N8-a, `RTDB.Shard` `CertificateFencesRequireMergeAdoption`, `merge-fenced-at-adopted`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_build_refuses_to_emit_fenced_for_an_unadopted_giver`.

## R87 §8(b) first-split lane admission and held catalog

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded.rs` (`first_split_scan`, `split`, `split_to_node`), `rust/crates/shard/src/multi/writer/first_split.rs` (`RunningScan`, `AtHome`), `rust/crates/shard/src/multi/plane.rs` (`Request::Split`), `rust/crates/unit-store/src/reclaim_ledger.rs` (`RootRegister::walked`, `hold_first_split_root`, `release_first_split_root`), `rust/crates/tx/src/transact/decide/anchors.rs` (`registration_effects`).
- obligation: `ScanDoesNotHaltLanes` and `ScanKeepsSnapshotObjects` bind the at-rest Prepare, live scan, home lane ordering, collection root union across compaction, and release after the last read. A closed unit is skipped at the decision cut. A restore stops the stale scan and drops its hold before installing the new incarnation.
- maps-to: R87 §8(b), R56 K3 and X12, `spec/shard.allium`, `verification/tla/FirstSplitLiveScan.tla`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_first_split_live_scan`, `tlc-first-split-live-scan-halt`, and `tlc-first-split-live-scan-collect`.

## R84 grant enrollment across home drains

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/multi/home/tenure.rs, rust/crates/shard/src/owner/port.rs, rust/crates/shard/src/owner/writer/tenure.rs
- obligation: After a drain, only grants issued before the drain may rely on the old enrollment, and an owner decides a claim only with enrollment folded below its granted version.
- maps-to: R84 Appendix F L2, S1, G1 and TH9.
- mutation-controls: Keep the old grant enrollment after the drain, ignore a read issued before the drain, omit enrollment from a grant, bypass the owner's folded-version check or turn an unavailable register into a definite refusal.

## R79 S4 SPAN admission

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/span.rs`, `rust/crates/shard/src/multi/lane.rs`, `rust/crates/shard/src/multi/home.rs`, `rust/crates/shard/src/multi/xacts.rs`.
- obligation: a background turn enters the ordered owner queue only with a capacity reservation, ordinary grants never wait for capacity, and an in-flight turn holds its reservation until home records the decision or a restore undoes it.
- maps-to: `spec/shard.allium` `SpanAdmission.SpanBoundsOnlyBackgroundTurns`, `spec/transaction.allium` `RefuseEveryPlaceGuardWithoutAuthority`.
- mutation-controls: enqueue before reserving, omit an owner, release on grant, or keep the reservation after decision.

## R87 step 3 census fence at the owner's append

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/own/own_log.rs` (`OwnLogPort::submit`, `admit_append`), `rust/crates/shard/src/multi/own/own_db.rs` (`LogShardDatabases::segment_home_log`), `rust/crates/shard/src/owner/home/log.rs` (`SegmentHomeLog::census_fence`).
- obligation: Preserve the census read fence check and the V5′ wait through its version across grant, owner append, and a fence advance during that interval.
  Plain and coordinator batches use their earliest committed row time, and an append refused before sending settles its versions.
- maps-to: R87 §2.1 M5a, SHARD-v2 §3 V5′, `spec/shard.allium` `NoDecisionBelowTheCheckedCensusFence`, `verification/tla/OwnerCensusFence.tla`.
- mutation-controls: Check the grant-time fence, bypass the fresh read, bind the register to the wrong log, or refuse a time equal to the fence.

## R87 step 3 durable Mark time floor

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/mark.rs` (`Home::begin_mark`), `rust/crates/shard/src/multi/marks.rs` (`MarkVector`, `Marks::read`), `rust/crates/fold-persisted/src/history/shard_placement.rs` (`ShardPlacement::fold_record`, snapshot codec).
- obligation: A Mark composed from observed timed grants carries the time at its own cut, and a checkpoint never reassociates a floor with a different cut.
  No reader invents a time where a legacy Mark or a resumed composer lacks a timed grant.
- maps-to: R87 §2.3 R96 and V11, `spec/shard.allium` `MarkCarriesItsLineTime`, `verification/tla/MarkTimeFloor.tla`.
- mutation-controls: Substitute the lease bound, drop the persisted time, or move an older floor to the current Mark.

## R79 on-demand Mark admission

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home.rs`, `rust/crates/shard/src/multi/home/mark.rs`, `rust/crates/shard/src/multi/reads/certified.rs`, `rust/crates/shard-api/src/service.rs`.
- obligation: at most one Mark round for an epoch-free principal at the current home, and a durable Mark covering the request prevents an append even after the caller raced an in-flight Mark.
- maps-to: `spec/read.allium` `OnDemandMark`, SHARD-v2 R49 and R79 §3.6.
- mutation-controls: omit the principal on the peer hop, omit the per-principal registration, or test coverage outside the append admission.

## R87 step 3 Mark time floor without a placement schema change

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/history/shard_placement/mark_fold.rs` (`MarkFoldState::encode`, `decode`), `rust/crates/fold-persisted/src/history/shard_placement.rs` (Mark fold and snapshot restore).
- obligation: Preserve the signed placement snapshot schema identity and all bytes when there is no placed Mark time floor, including an unplaced reservation journal.
  Restore the optional floor only from the extended Mark fold payload at the recorded Mark version.
- maps-to: R87 §2.3 R96 and §9, `spec/shard.allium` `MarkCarriesItsLineTime`, `verification/tla/MarkTimeFloor.tla`.
- mutation-controls: Use the extended envelope without a floor, decode time in the original envelope, or discard the floor at replay.

## R87 step 0a Control readers (HC2, CR4 and R79 verifier step 1)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/history/src/{frame_header,certificate}.rs`, `rust/crates/tx/src/{log_entry,replay}.rs`, `rust/crates/fold-persisted/src/history/shard_placement.rs`, `rust/crates/shard/src/multi/{home/resume,remote/stream_merge,topology,own/own_db}.rs`.
- obligation: A Control frame is admitted only after the durable Prepare, including when its prefix is checkpointed.
  Show that interleaving Control preserves the projection of versioned Home frames, including a lower owed copy at a bounded cut, and that replay resumes over the maximum header version of the two streams.
  A Lease folds once by the Control address order and opens tenure at its explicit first grant.
  A Control Mark and a legacy Home Mark with the same authenticated fold judge the same cut, and neither a Lease nor a Home non-Mark is a judge.
- maps-to: R87 §2.10.5–§2.10.8 and §11 step 0a, `spec/shard.allium` `ControlPrefix`, `verification/tla/ShardControlReaders.tla`, R79 §3.3 step 1, SHARD-v1 V1 and SHARD-v2 V7/V9′.
- mutation-controls: `verification/cases/tla-ShardControlReaders.json` and the `control-only-after-prepare` and `control-stream-sites` shell mutants.
- shell classifications: MOVED — Home-only version routing, Home resume and hand-back, placement fold and tenure, follower Mark inputs, the R79 judge stream, and address and readback bindings now cover the dedicated Control stream. LOST — none.

## R87 §8(b) first-split coverage and home copy

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/writer/first_split.rs` (`HomeFiles`, `AtHome`, `RunningScan`), `rust/crates/shard/src/multi/sharded.rs` (`first_split_scan`, `scan_unmoved_cells`), `rust/crates/shard/src/multi/home/scoped.rs` (`scoped_owners`), `rust/crates/fold-persisted/src/history/shard_placement.rs` (`FirstSplitCoverage`), `rust/crates/fold-persisted/src/history/shard_placement/mark_fold.rs` (`MarkFoldState::encode`, `decode`), `rust/crates/maintenance/src/unit_backfill.rs` (`scan_file`, `observe_selected`), `rust/crates/fold-persisted/src/persisted/page_reader.rs` (`route_pages`).
- obligation: `MovedCellsCovered` requires staged parts and moving cells at the first Place, `HeldCopiesFollowSource` uses each copy's source cell, and `IncompleteCoverageCopiesHome` supplies home with each closure until the durable coverage union is complete.
  Routing skips pages only when their authenticated IID bounds exclude every selected cell.
  Coverage advances only after the registration receipts and outstanding home frames settle, survives replay and checkpoints, and preserves never-prepared bytes.
- maps-to: R87 §8(b) K5′, R56 K3 and X12, `spec/shard.allium`, `verification/tla/FirstSplitCellCoverage.tla`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_first_split_cell_coverage` and the move, held and erase controls registered for `FirstSplitCellCoverage`.

## R79 Exact Applied and verified acknowledgement watermarks

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/history/src/certificate.rs`, `rust/crates/shard/src/multi/reads/certificate.rs`, `rust/crates/shard/src/owner/writer/cross.rs`
- obligation: An Exact Applied raises the watermark only when the original frame and applicable owner identity have both verified.
  A placed cross-owner commit's opening binds the coordinator's frame at the following version.
- maps-to: R79 §3.3 step 6, §3.5 and CR3–CR5.
- mutation-controls: `verification/rtdb/shells/r79-applied.json`.

## R87 step 3 grant vector cache

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{grant_vector,home,remote/home_side,own/own_log}.rs`, `rust/crates/shard/src/owner/reads/fresh.rs`.
- obligation: Preserve the keyed grant and compose live gossip after memo lookup. The owner's cache is a gap-free bound on every grant and owed copy through its top. A local positive answer implies V5′, and lack of proof delegates to Home, including after a dropped reply or a Home change.
- maps-to: R87 §2.3 T5, §2.12 and §2.12.1, SHARD-v2 V5′, `spec/shard.allium` T5, `verification/tla/GrantVectorT5.tla`.
- mutation-controls: Guess complete from an inconclusive vector, guess incomplete without asking Home, keep a gapped vector, or omit gossip on memo replay.
- shell classifications: MOVED — `shard-completeness`, `remote-port`, `home-failover`, `home-resume`, `xact-grouped` and `fresh-read`. LOST — none.

### R97 erasure anchors across placement and recovery

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/scoped.rs`, `rust/crates/shard/src/multi/writer/scoped.rs`, `rust/crates/shard/src/multi/writer/first_split.rs`, `rust/crates/fold-persisted/src/history/unit_scope.rs`, `rust/crates/fold-persisted/src/catalog/anchor_table.rs`.
- obligation: Preserve the minter's cell and full closure digest together from registration and K5 admission through handoff and recovery.
  At the decision cut the bound cell selects the anchor owner, while the writing cell selects the marker owner.
  Recovery preserves the scope written ahead and the identity of every moved anchor.
- maps-to: R97 and SHARD-v2 §5.1 K2–K6, K12–K13 and X12.
  See `spec/shard.allium` and `verification/rtdb/shells/r97-shard-anchor.json`.
- mutation-controls: Substitute the writing cell, the place prefix or a constant for the bound cell.
  Drop the durable binding, reorder it independently of the digest, or use live placement in place of the freeze cut.

## R79 in-place restore certificate

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded.rs`, `rust/crates/history/src/certificate.rs`, `rust/crates/adapter-api/src/evidence/certificate.rs`.
- obligation: A restore or owner loss certificate authenticates the complete surviving roster under a Mark that covers the committed marker.
  The client installs the new incarnation only after authenticating the cut, the marker version and the marker's home log position.
- maps-to: R79 §3.5 and §6, SHARD-v2 R60 S7, CR2 and CR3.
- mutation-controls: `verification/rtdb/shells/r79-restore-certificate.json`.

## R87 step 3 coordinator trim floor

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/trim.rs`, `multi/remote/seated.rs`, `multi/sharded.rs`, and `multi/home/handed.rs`.
- obligation: The coordinator keeps each retained decision until every copy participant has durable evidence at or above the transaction's version. A read failure preserves the log and an empty share still owes a copy. The F1 adoption hold uses Home's published root inventory.
- maps-to: R87 §2.4 and §2.12 X9, SHARD-v2 §4 and R60 §1 F1, `spec/shard.allium` X9, `verification/tla/CoordinatorTrimX9.tla`.
- mutation-controls: Omit a participant, accept missing evidence, substitute the Stream registration for the published root, omit Refuse, or route trims to the old Home RPC.
- shell classifications: MOVED — own-wake, seated-trim, handed-trim, named-floor and shard-remote-run. LOST — none.

## R87 step 0b folded Control admission

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/tx/src/replay.rs`, `rust/crates/fold-persisted/src/history/shard_placement.rs`, `rust/crates/shard/src/multi/home/resume.rs`.
- obligation: Admit Control only when the predecessor placement fold is non-absent, including on an opening root with no retained Prepare frame.
- maps-to: R87 §2.10.8 m-l, `spec/shard.allium` `ControlRequiresPreparedFold`, `verification/tla/ShardControlReaders.tla` `PreparedControl` and `PreparedRootAccepts`.
- mutation-controls: Bypass the predecessor fold in replay, resume or placement, or require a retained Prepare despite a prepared root.
- shell classifications: MOVED — preparation admission at replay, replay's aligned switch and Home resume now bind to P_state. LOST — none.

## R87 step 6a: R59 escrow split folds before Place

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/topology.rs`, `rust/crates/shard/src/multi/tests/quota.rs`, `verification/tla/EscrowSplitR59.tla`.
- obligation: the giver returns headroom while it can still reach the parent at its pre-Place owner, and any re-borrow before the drain is conserved at every cut.
- maps-to: R87 §2.7.3, SHARD-v2 R59, `verification/rtdb/shells/escrow-fold-split-before-place.json` (MOVED from `shard-quota`).
- mutation-controls: `verification/rtdb/shell_gate.py::test_r87_escrow_folds_before_split_place`, `verification/tla/EscrowSplitR59AfterPlace.cfg`.

## R87 step 6a: R59 escrow split to a seated receiver

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/remote/topology.rs`, `rust/crates/shard/src/multi/sharded.rs`, `rust/crates/shard/src/multi/tests/quota.rs`.
- obligation: the seated receiver's Place follows the giver's fold and the seating intent, and a repeated split returns the original Place without folding again.
- maps-to: R87 §2.7.3, SHARD-v2 R59 and R4, `verification/tla/EscrowSplitR59.tla`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_r87_remote_escrow_folds_before_seating_place`; move the fold below Place or remove it.
- shell classifications: MOVED — shard-seat and shard-remote-run bind the same seating and journal laws through the borrowed giver writer. LOST — none.

## R87 step 7 named global expectations

- status: todo
- files: `rust/crates/typed/src/judge.rs`, `rust/crates/tx/src/transact/{adapter_resolve,entry}.rs`, `rust/crates/fold-persisted/src/history/{global_generations,fork_child,restore}.rs`.
- obligation: An owner accepts an expectation only when the generation from its ordered prefix matches. Home publishes only the selected branch's named mutations, and V6′ prevents a grant from overtaking them. Preserve the prior transaction descriptor IDs when no named mutation is recorded. Restore and fork take the named generation at their selected versions.
- maps-to: R87 §7 and §2.12 R94, SHARD-v2 A13 and V6′, `verification/tla/GlobalExpectR94.tla`, transaction and shard Allium specifications.
- mutation-controls: Bypass the expectation, grant ahead of a shipped global, stamp a local version, omit a named write, or write an empty snapshot.
- shell classifications: MOVED — timed-global, global-stamp, fold-meta, fold-subfolds, inherited-restore, replica-restore, generation-floor, placed-row-keys, shard-tenure-fences, row-deadline-head, staged-publication and r97-shard-anchor. LOST — none.

### R94 placed global guard identity

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/typed/src/judge.rs, rust/crates/tx/src/transact/adapter_resolve.rs, rust/crates/writer/src/publication/directory/across.rs, rust/crates/shard/src/owner/writer/cross.rs
- obligation: After the owner folds the named-global predecessor, both Submit and Publish identify the original common guard on a mismatch. Manifest order and terminal placement determine a single ordinal before any owner-specific projection. A mismatch emits no selected effect or settlement.
- maps-to: SHARD-v2 §1 A13 and §5, R94, R114 GX1
- mutation-controls: Omit the ordinal when the database is placed, rebase it to the current part or choose the first guard.

### R94 placed named-global stream

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/owner/reads/fresh.rs, rust/crates/fold-persisted/src/history/global_generations.rs, rust/crates/database/src/serving.rs
- obligation: Every emitted change is from a selected Home decision in the certified durable prefix, with one emission per key and decision when resumed exclusively. Home replacement preserves the order and retained cursor. Restore rewinds generations to its cut, invalidates the old cursor, and retains the marker in the new cursor even when the batch cut is older.
- maps-to: SHARD-v2 §1 A13 and A21, §4 X3 and X10, §7 V9′, R94 and R114 GX1
- mutation-controls: Accept a non-Home copy as history, capture an unconfirmed fold, stamp the cursor at the row-batch position, or drop the restore rewind.

## R87 step 6a: a repeated merge answers completion only after retirement

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/topology.rs`, `rust/crates/shard/src/multi/remote/topology.rs`, `rust/crates/shard/src/multi/sharded.rs`, `verification/tla/EscrowMergeCompletionR59.tla`.
- obligation: a merge interrupted after its Place or Adopted rolls forward on repeated use of the normal merge entry point without needing the original writer, and only the durable Stream retirement confirms completion even from a root with no placement trail.
- maps-to: SHARD-v2 R60 P1 §3, R87 §2.7.3, `verification/rtdb/shells/escrow-merge-completion.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_r87_merge_completion_comes_from_durable_retirement`, `verification/tla/EscrowMergeCompletionR59AtPlace.cfg`.
- shell classifications: MOVED — shard-seat covers the same remote-first rule alongside pending local merges. LOST — none.

## R87 step 6a: a split does not transfer the giver's escrow blocks

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/topology.rs`, `rust/crates/fold-persisted/src/head.rs`, `rust/crates/fold-persisted/src/snapshot/snapshot.rs`, `verification/tla/EscrowSplitR59.tla`.
- obligation: the catalog taken by reference and all live row views exclude the giver's owner-local block rows; the receiver's tail admits only blocks it holds itself.
- maps-to: R87 §2.7.3 and SHARD-v2 R59, `verification/rtdb/shells/escrow-fold-split-before-place.json`.
- mutation-controls: `verification/rtdb/shell_gate.py::test_r87_a_split_receiver_keeps_no_giver_block_rows`, `verification/tla/EscrowSplitR59CopyBlock.cfg`.

## R79 durable birth and placement observation

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/history/shard_placement/mark_fold.rs`, `rust/crates/log/src/scoped_head.rs`, `rust/crates/shard/src/multi/loss/home_loss/successor.rs`, `rust/crates/adapter-api/src/evidence/certificate.rs`.
- obligation: The first placed Mark remains pinned to the same head observation across trim and pool adoption.
  A placed fork or home loss authenticates the full predecessor placement at the cut named in its reply, and the birth CAS retains the parent certificate.
- maps-to: R79 §3.5 and §6, SHARD-v2 R60 P1 and H1–H5, CR1–CR7.
- mutation-controls: `verification/rtdb/shells/r79-lineage-head.json`.

### R87 step 6a, lost merge giver adopts before the rewind and folds after it

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{home/loss.rs,own/own_log.rs,writer/adoption.rs,fork.rs}`, `rust/crates/tx/src/replay.rs`, `verification/tla/EscrowLostGiverR59.tla`
- obligation: L-a names the installed successor and durably composes its copied adoption while client grants are paused. No succession moves escrow. Fold exactly once by system Xact over the rewound blocks after Restored and the pause. The custody-before-fold shell is MOVED across the end-of-pause boundary. The copied-tail, slots and kept-total laws are MOVED to both merge append branches. The split Lost tail and the home replay rejection remain bound by R60 L8.
- maps-to: R87 §2.7.4, R60 L-a and L8, `lost-giver-fold-after-restored`, `reaction-custody`.
- mutation-controls: fold inside succession, accept Lost in home replay, fold before ending the pause, write Lost instead of Copied into home's log.

### R87 step 6a, compose escrow blocks then fold before stream retirement

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/{fold-persisted/src/catalog/{pages,publish}.rs,shard/src/multi/{own/own_log.rs,remote/topology.rs,writer/adoption.rs},shard/src/owner/writer/system.rs,tx/src/{typed/bound_places.rs,transact/adapter_resolve.rs}}, verification/tla/EscrowMergeCompletionR59.tla
- obligation: Preserve spent plus headroom plus free through ordinary merge, restart between adoption and fold, and retirement. The giver's root contributes its block files whole at adoption while the existing receiver blocks are preserved. The listing of a giver in a parent and durable merge placement produce Busy until the fold. The shard-quota merge ordering is MOVED to the post-Adopted fold and the owned-mask bindings are MOVED to the shared composition helper. The bound-judge read-round binding is MOVED to include the folding decision.
- maps-to: R87 §2.7.3–§2.7.4, R59, escrow-fold-merge-after-adopted, escrow-merge-completion, shard-quota, owned-mask, bound-judge.
- mutation-controls: fold before adoption, spend after Place, publish giver blocks over home's, borrow through a pending giver, retire with an uncomposed merge.

## R87 step 0b Control writer (HC1, HC2, V1-H, V7, CR4, CR6 and SL′)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/{control,mark,issued,own,resume,scoped,segments}.rs`, `rust/crates/shard/src/multi/{home,xacts}.rs`, `rust/crates/shard/src/catalog_flush.rs`, `rust/crates/shard/src/owner/{home/log,runtime}.rs`, `rust/crates/log/src/seat.rs`, `rust/crates/writer/src/multi/seat.rs`, `rust/crates/tx/src/{replay,log_entry}.rs`, `rust/crates/fold-persisted/src/history/{shard_placement,unit_scope}.rs`.
- obligation: Prove one Control slot composes and stamps without taking a version or advancing the Home stream, and that replay, flush, park, and resume preserve both independent orders and their maximum.
  Mark composition must wait for CR6 without holding other callers behind it, and its header and authenticated fold must share the same top.
  Prove the version ceiling precedes its Lease, no grant crosses undurable version, reservation, timestamp or issued bounds, and tenure opens at the promised first grant above the preceding lease.
  Show that a lower outstanding Home frame cannot be overtaken and that the terminal of a framed grant settles its decision without requiring a second frame.
  Show a scoped grant is durable before answering or exposing its holds, and an owner's segment registration is indexed before sending from it.
  Prove that in-place reseal keeps its epoch on Unknown, reads exactly at the final end, and retries only the unlanded suffix, recomposing lost Marks and Leases.
  Prove that a different head or equivocation still withdraws the authority and that no settling record is emitted.
- maps-to: R87 §2.10.3–§2.10.9 and §11 step 0b, `spec/shard.allium` `ControlSlot`, `spec/log.allium` `UnknownAppendResealsInPlace`, `verification/tla/ShardControlWriter.tla`.
- mutation-controls: Advance Home from Control, stamp out of order, bypass CR6, let a blocked Mark hold the slot, overtake a Home frame, append a settlement record, mistake Unknown for a fence, retry a landed batch, or reuse a lost Mark's fold after re-stamping.
- shell classifications: MOVED — Home mark admission, age flush, lease renewal, issued bounds and owner segment durability bind to the Control slot. Home stream deferral, lost-copy and global read-back, reader epoch and root-chain bindings follow V1-H and SL′. R79 lineage binds the first placement certificate to the durable Control Mark and searches the two version orders independently. Seat fencing, lease checks and recovery distinguish Unknown from authority loss. LOST — none.

### R87 step 3, R96-E sealed judge time

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/history/src/{certificate.rs,frame_header.rs}`, `verification/tla/OwnerPageJudgeTime.tla`
- obligation: The verifier exposes only committed Mark header time after opening the Exact seal and rejects a timed Mark below any owner's committed time before raising client state. Equality is permitted by V11. Untimed Marks yield no judge time.
- maps-to: R87 §2.13.1 R96-E (m-v), R79 §3.3, SHARD-v2 §6 V11.
- mutation-controls: skip the owner-time check, reject a valid tied time, refuse every timed Control Mark.
- shell classifications: MOVED — cut-verifier step 1 follows the shared Mark authentication that opens the timestamp. LOST — none.

## Ordered erasure unit bindings

- Status: todo.
- Obligation: a write-only principal can attach a unit without acquiring read authority at the binding point.
- Obligation: a selected binding creation and its carrier linearize at one owner cut, concurrent first uses converge on one live binding, and a retained retry cannot mint again.
- Obligation: an exact reference to an erased incarnation still refuses after retirement, and later use of the subject has a fresh unit with the same R97 routing cell and a different closure digest.
- Obligation: SHARD must authenticate the binding owner's tenure and ordered premise before including both the binding and the carrier in one Xact.
- Mutation controls: `verification/rtdb/shell_gate.py::test_owner_binding_refuses_closed_and_reuses_live_incarnation` and `test_selected_binding_is_atomic_at_its_owner`.

### R87 step 3, SJ1 scope compaction identity

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/writer/scope_jobs.rs`, `rust/crates/tx/src/{anchors.rs,transact/decide/anchors.rs}`, `verification/tla/ScopeCompactionErase.tla`
- obligation: A due for compaction(e) proposes only its owner's uncompacted anchors closed by e, and the decision still finds that closure at the predecessor. An intervening re-close cannot reuse an earlier purge receipt or retry key. Root compaction and the named history floor keep their earlier obligations.
- maps-to: R87 §2.13.3 SJ1, SHARD-v2 §5.1 §2 and K11, R76.
- mutation-controls: Compact anchors of any closed erase at the decision, skip the receipt, omit the owner filter, or group different erases under one retry key.
- shell classifications: MOVED — scoped-erase and named-floor bind purge to the named erase and verify the same closure at the decision. Scope-remote still binds execution at the seat through the full due. LOST — none.

## R87 §2.4 X9 copy obligations

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{trim,xacts}.rs`, `verification/tla/XactTrimCopyObligations.tla`
- obligation: The coordinator's durable trim obligations match the runtime ledger for each retained decision. A non-coordinator with a nonempty committed share owes a copy, and every named participant of a refusal still owes its copy. An empty committed share cannot hold trim once the real copies are covered.
- maps-to: R87 §2.4 X9, SHARD-v2 §4 and R56, `spec/shard.allium` `CoordinatorTrim.X9`, `verification/rtdb/shells/coordinator-trim-x9.json`
- mutation-controls: Count an empty commit share, ignore an empty refusal share, or ignore a writing share.
- shell classifications: MOVED — X9 binds the projected copy obligations and keeps the durable-head and published-root checks. LOST — none.

### R87 step 6a, place escrow parents from their first IID

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/{typed/src/bound.rs,fold-persisted/src/{catalog/registry.rs,sections/addresses.rs},tx/src/{typed/bound_places.rs,replay.rs,transact.rs,transact/{adapter_resolve,db_writer}.rs},shard/src/{owner/writer/cross.rs,multi/writer/{resolve,adoption}.rs}}, verification/tla/EscrowParentPlacementR59.tla
- obligation: Creation, reads, replay, and handoff derive the same placed IID and owner from the existing bound key. Reject the old IID at open from either a checkpoint row or a retained put's authored address. A definition still deletes exactly each of its bounds at one version, with the read covering the bound place's owners and the deletes folded locally in each owner. The R59 parent read and definition ending bindings are MOVED from home to the key owner. The replan and write-elsewhere guards are MOVED to the placed owner and keep the refusal before staging. The merge-readmission and merge-readmit-order laws from the preceding merge fold are MOVED to the shared catalog call and after the post-Adopted fold.
- maps-to: R87 §2.7.1–§2.7.4, R59, escrow-parent-placed, bounds-parents-placed-iid, bound-judge.
- mutation-controls: pin to home, skip a bound place owner on the range read, apply foreign deletes, write an unplaced parent, accept an unplaced IID in a checkpoint or retained frame.

### R87 step 6b, base-row Place hint

- status: todo
- files: rust/proto/rtdb.data.v1.proto, rust/crates/tx/src/typed/placer.rs, rust/crates/adapter-server/src/data/{service,adapter}.rs, verification/tla/TypedPlaceHint.tla
- obligation: The authorized caller receives a cell and hint from one catalog. An absent key has the same route as a put of that key would at the observed placement. Moving ownership can stale the hint but never permits an operation to skip its own owner check.
- maps-to: R87 §5, typed-place-hint, R57 §1.
- mutation-controls: stale hints authorize decisions, derive a different cell from the writer, skip the database rebinding check or authority recheck, encode Home as cell zero.

## R87 §2.4 participant copy reseal (X4′ and SL′)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/own/own_log.rs`, `verification/tla/OwnerCopyReseal.tla`
- obligation: If an owner copy's send is unknown, the same seat's recovered end answers whether the copy landed at its address. A landed copy is reported once from the recovered seal. A retry of an absent copy uses the same address. An ordinary owner batch cannot pass it.
- maps-to: R87 §2.1 M5b and §2.10.9 (SL′), `spec/shard.allium` `OwnerCopySettlement`, `verification/rtdb/shells/owner-copy-reseal.json`.
- mutation-controls: Recover from the log's new next address, retry an already-landed copy, retry after the address changed, or admit the later batch while the copy is unknown.
- shell classifications: MOVED — the successful participant copy settlement binds to same-seat read-back and preserves the existing ordered loss reconciliation. The R79 CR9 port binding covers both append branches after segment registration, and the seat binding still requires fresh registration before retry. LOST — none.

### R87 step 6c, R40 reservation-book equivalence model

- status: todo
- files: verification/tla/ReservationBookR40.tla, verification/cases/tla-ReservationBookR40.json
- obligation: At first Prepare convert live sequence turns in FIFO order and lapse the turns without a version. After answering a new ticket, each available footprint owner has its turn through a Place; a restarting owner must restore its book before it judges. An overlapping rival receives the same verdict as with the central book and is answered only after every footprint owner durably records the turn.
- maps-to: R87 §2.6 M10 and §11, SHARD-v2 R40.
- mutation-controls: reverse conversion, admit a Reserve after the carry, answer before all owners acknowledge, admit a decision before recovery, and answer a deferred rival with only one durable footprint copy.
- runtime handoff: Bind the model to the owner's copied footprint and intake fence once A20-P lands. Bind the durable-decision action to the X2 guard receipt and the atomic R91 redemption row once key owners can participate.

### R87 step 3(b), HC3 sealed Control Mark time

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/{shard/src/multi/home/{control,mark}.rs,tx/src/log_entry.rs,log/src/{segment_log/commitment,seal_pack,scoped_head,sealed_frame}.rs}, verification/tla/ControlMarkHeader.tla
- obligation: The Mark's record supplies the committed header time from the same grant top and locked composition as its version. A Mark with an unknown floor stays Untimed. An already sealed Untimed Mark remains readable. A timed Mark's recorded floor and authenticated header must agree. Interleaved Home and Control header times do not impose an order on physical positions. Recover the recorded batch time from the owner stream, excluding Control.
- maps-to: R87 §2.13.1 HC3 and R96-E, SHARD-v2 §6 V11, control-header-time-cross-stream, spec/shard.allium ControlSlot, spec/log.allium.
- mutation-controls: Stamp from a different top, omit or forge the known floor, accept a mismatched time, index the Mark as a batch, or reject decreasing time across physical positions.
- shell classifications: MOVED — frame-commitment and mark-fold-header bind shard opening to the shared commitment and time check; control-stream-sites excludes all Control frames from batch time. LOST — none.

### Custody tenancy coordinate and prefix primitives

- status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/{value/src/place.rs,keys/src/lineage.rs}`
- obligation: Sliced member decoding preserves the ordering of every dyadic prefix through depth 32. The preimage framing and domain of sliced families differ from the unsliced place input.
- maps-to: Custody tenancy rev 3 §A.1 SL1 and SL2, R57 §1, `spec/shard.allium`.
- mutation-controls: Accept uppercase hexadecimal, reverse coordinate digit order, or reuse the unsliced place domain.

## wr-arms-shard ordered Alternative evidence (SHARD-v2 §4 X2, R38, R40, R43)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/owner/writer/cross.rs` (`resolve_across`, `resolve_keys_across`, `judge_witnessed`), `rust/crates/shard/src/multi/sharded/publication.rs` (`publish_across`), `rust/crates/tx/src/transact/answer_replay.rs` (`AnswerReplays::require_arm`), `rust/crates/tx/src/transact/adapter_resolve.rs` (`resolve_adapter`).
- obligation: at one granted predecessor, only common and condition evidence can precede arm selection, and only the selected observations can then contribute owner reads or a failed-guard footprint. A missing owner of an unselected observation cannot fail an ordinary transaction or take a hold for that observation.
- maps-to: `spec/shard.allium` (`OrderedAlternativeEvidence`), `verification/rtdb/shells/shard-arm-observations.json`.
- mutation-controls: collect witnesses for every arm, load primary evidence before selection, load the opposite arm, redeem both arms' seals, resume without the selected evidence.

## R87 §2.4 X6 and X7 coordinator read failure

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home.rs`, `verification/tla/XactCoordinatorRead.tla`
- obligation: Given a coordinator's installed end, recovery can void an Xact only after a successful read of that coordinator's stream shows no durable decision.
  Repeating recovery after the reader becomes available preserves a committed or refused Xact.
- maps-to: R87 §2.4, SHARD-v2 §4 X6 and X7, `spec/shard.allium` `XactCoordinatorRecovery`, `verification/rtdb/shells/{xact-ledger,x6-coordinator-read}.json`.
- mutation-controls: map a read error to an empty stream or read Home's log in place of a remote coordinator's.
- shell classifications: MOVED — xact-ledger still requires folding the coordinator's Xacts before installing absence, and x6-coordinator-read requires the read to succeed on the selected coordinator. LOST — none.

## P9 fence-owned escrow reservation

- status: GONE BY DESIGN (Bijection round 66 withdrew the only consumer on 2026-12-13).
- The ordinary ordered receipt, placed owner-frame and native bound laws remain tied to their shared implementations.

## R87 step 1a freeze-clear ownership and merged-back admission

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{writer/adoption.rs,writer/scope_jobs.rs,writer/scoped.rs,remote/seated.rs,sharded.rs,sharded/loss.rs}` and `verification/tla/ShardFreezeClearOwnership.tla`.
- obligation: A receiver that adopts a carried freeze has armed it before Adopted, and a serving successor has rearmed each folded open freeze even after appointment loss.
  A placed database that has merged back keeps scoped erasure when its only seat has no peers.
- maps-to: R87 E.9 1a.6, F2 and 1a.7, SHARD-v2 §5.1 K1, K4 and K13, `spec/shard.allium`, `verification/rtdb/shells/{carried-freeze-cleared,freeze-clear-armed-at-seat-open,merged-back-erase-scoped}.json`.
- mutation-controls: Omit the receiver's due, target Home instead of the anchor owner, arm only at Adopted, omit one successor's rearm, or route a peerless placed erase through the unscoped path.
- shell classifications: MOVED — none. LOST — none.

### Sliced definition qualifiers and ordinary descriptor identity

- status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/fold-persisted/src/history/{sliced,definitions}.rs`, `rust/crates/fold-persisted/src/history.rs`, `verification/rtdb/shells/{sliced-places,placed-only-descriptors-frozen}.json`.
- obligation: A sliced declaration qualifier applies only to its companion definition and follows that definition through a snapshot, rewind and fork cap. The extra families are lazy, preserving ordinary open admission and transaction framing.
- maps-to: custody tenancy §R4.1, PO-1 and PO-2.
- mutation-controls: use ordinal zero for every qualifier, make either sliced family non-lazy, omit the placement qualifier check on a live redefinition, or add a field to the existing transaction descriptor.

## R87 step 1a placed-only descriptor boundary

- status: todo
- files: `verification/rtdb/shells/placed-only-descriptors-frozen.json`, `rust/crates/fold-persisted/src/catalog/roots.rs`, `rust/crates/writer/src/pipeline/tests/differential.rs`.
- obligation: Preserve the admitted family set and generated SchemaIds of a never-placed open, including the full import closure of TxBatch.
  Every frame of a never-placed database is free of placed-only sections and their admissions.
- maps-to: Placed-only encoding PO-1, NOTE-final §9, `spec/shard.allium`, the existing N=1 frame golden.
- mutation-controls: Add a field to the existing Anchor effect descriptor, add a fixed owner section to transaction metadata, or move a placed-only family to the open inventory.
- PO-1 remains bound by `placed-only-descriptors-frozen`, including the ordinary open admissions and TxBatch import closure.

## R87 §2.13-C.1 HC3′ and the park covering Mark

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{home.rs,home/control.rs,home/mark.rs,sharded.rs}`, `rust/crates/writer/src/speculation.rs`, `verification/tla/ControlMarkHeader.tla`
- obligation: A Mark seals the greatest available line time and keeper-witnessed lower bound while holding the grant lock for the same top. Later grants and the successor, including the aligned writer after merge-back, respect that bound. The full park Mark follows settlement of every grant and copy and ends Control appends before parking publishes its root.
- maps-to: R87 C.1 HC3′, C.8 r2-m4 and r2-m7, SHARD-v2 V11, `owner-page-mark`, `control-header-time-cross-stream`, `spec/shard.allium` `ControlSlot` and `DurableMarkTime`.
- mutation-controls: Ignore the witnessed clock, skip raising or recovering the grant floor, mark before settlement, use a delta at park, leave grant admission open during park, or park without a Mark.
- shell classifications: MOVED — HC3, Mark admission and first-opening retention remain bound at the stamped top; Home resume and aligned assignment preserve their existing lease and predecessor premises alongside the new floor. LOST — none.

### Sliced definition birth admission

- status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/{writer/src/multi/writer.rs,tx/src/{log_entry,replay}.rs,fold-persisted/src/history.rs}`.
- obligation: A child retaining a sliced definition repeats exactly those lazy admissions alongside its authenticated genesis, before the first transaction. A fork that cuts before the definition and a database born without one keep the ordinary genesis bytes.
- maps-to: custody tenancy §R4.3(c), PO-3, and SHARD-v2 R60 P1 §4.
- mutation-controls: omit the birth append section, accept absent or unrelated admission on replay, or bypass the signed fork catalog and filter verification.

## R87 X.11 placed Held record opening

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/{format/src/log_record,tx/src/{log_entry,replay}.rs,fold-persisted/src/history/shard_placement.rs}`, `verification/tla/XactHeldReader.tla`.
- obligation: A Held opens only as a placed owner data frame with sealed slot time and ordered slots. Home replay retains the frame address and leaves transaction and placement folds untouched when Home is the only open stream.
- maps-to: R87 §2.4-X X.11, the reader portions of X1-S and XT-TIME, PO-1, `spec/shard.allium` HeldFrameOpening, and `held-data-frame-reader`.
- mutation-controls: Use a new envelope tag, accept a terminal at the decision slot, open Held on Control or without placed committed time, accept Held at the decision version, or apply a transaction or placement change during Held replay.
- shell classifications: MOVED — `aligned-switch`, `cross-fold` and `shard-records` classify Held alongside the existing cross-shard records while preserving their routing and folding laws. LOST — none.

## R87 X0, D′ replay at the fold-version cut

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/loss/home_loss/successor.rs`, `verification/tla/DPrimeCutT.tla`, `verification/cases/tla-DPrimeCutT.json`.
- obligation: Refine `CutAtomic` against the transient replay and resulting roots, including a retained Copy above C and the coordinator's own Xact at v+1 when C = v.
  Bind recovery to the base frontier and explicit Copy evidence, and show that reusing the root cannot skip a frame folding at or below C.
  Preserve the content cut for ordinary restore and fork.
- maps-to: R87 §2.4-X X.7, X.9, X.17 (CUT-T, X0), SHARD-v2 §4 X5 and X6, R60 H2, `spec/shard.allium` (CutFoldVersion and DPrimeCopyOwed).
- mutation-controls: `dprime-cut-keeps-copy-above-cut`, `dprime-cut-at-v-keeps-coordinator-share`, `restore-fork-cut-t-regression`, and the PositionalCut, SkipByEnd and CoverPastFold model cases.
- shell classifications: MOVED — r60-dprime H2 replay bound and X5/X6 copy settlement and evidence. LOST — none.

## R87 §2.13-C.3 scope due advance and pending purge

- status: todo
- files: `rust/crates/cell/src/{due_queue.rs,due_runner.rs,due_runner/firing.rs,due_runner/node_executor.rs}`, `verification/tla/ScopeDueAdvance.tla`
- obligation: A scope advance changes only the pending invitation for its key. A claimed advance survives a retime based on a stale purge read. Missing or unreadable receipt evidence never escalates or wakes a seat. The model also checks M8, whose passive production root check belongs to the owner-routing change.
- maps-to: R87 C.3 M7 and SJ3, C.8 r2-m5, `scope-due-pending-purge`, `spec/shard.allium` and `spec/control-plane.allium`.
- mutation-controls: Drop a claimed advance, count pending purge as failure, ignore the owner's root, delay a rearmed wait, or wake a non-Home database.
- shell classifications: MOVED — due-report binds indexed replacement through its shared CAS helper, pool-due-move retains ordinary arming at the destination, and scoped-erase binds the purge-before-wake check to NotYet. LOST — none.

## R87 X0-1, D′ keeps its cut and greatest replayed LSN

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/writer/adoption.rs` (`replay_stream_bounded`, `note_at_cut`, `close_through`), `rust/crates/shard/src/multi/loss/home_loss/successor.rs` (`flush_to`, `compose`), `verification/tla/DPrimeCutT.tla`.
- obligation: Refine `BirthCutPreserved` and `ReplayThrough` for CUT-T replay, with one and several folded frames physically above C.
  Each such frame advances the root through its original LSN, the root's frontier stays C, and those frames cannot cause RC6 to lower the birth cut.
  Show that regular replay continues to note physical versions and RC6 still resolves real ties.
- maps-to: R87 §2.4-X X.7 X0-1 and X.15.1 R3-2, SHARD-v2 R60 H2 and RC6, `spec/shard.allium` (`DPrimeReplayPosition`).
- mutation-controls: above-cut note at its physical version, first LSN at C, physical LSN replaced by version, composed cut replaced by the highest version.
- shell classifications: MOVED — H2 bounded replay and X0 share-fold bindings follow `replay_stream_bounded`, and the transient `close_through` remains bound from its H2 caller. LOST — none.

## R87 X0-2, only nonempty shares use the decision version at a D′ cut

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/loss/home_loss/successor.rs` (`fold_version`, `frames_through_cut`), `rust/crates/format/src/log_record/shard.rs` (`ShardRecord::share_of`), `verification/tla/DPrimeCutT.tla`.
- obligation: Refine `NonShareByFrameVersion` against `share_of`; an empty, refused or voided share does not make its frame eligible before its physical version.
  A nonempty participant copy and a nonempty committed coordinator share still replay at their decision version, including at the inclusive cut.
- maps-to: R87 §2.4-X X.7 X0 fix 1 and X.15.1 X0-2, `spec/shard.allium` (`CutFoldVersion`).
- mutation-controls: use the decision version for every Copy or Xact, fold empty participant or coordinator shares, or omit the coordinator from the fold-version selector.
- shell classifications: MOVED — X0 copy and coordinator bindings follow `share_of` and retain inclusive selection. LOST — none.

## R87 C.1 and C.11 D1 owner-page verifier (OP4, OP6)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/history/src/certificate.rs`, `spec/shard.allium`, `verification/tla/OwnerPageHandoff.tla`.
- obligation: authenticate one owner at the page end and refuse an owner page across a trail leaf. Prove the three warranted time outcomes, preserving the client state on refusal. A handoff's giver proves `vg - 1`; the boundary proves the receiver at `vg`.
- maps-to: R87 C.1 OP4–OP5, C.11 D1 OP6, H-scope and R96-L (verifier premises), R79 steps 3–5; shells `owner-page-handoff` and `owner-page-time-three-valued`.
- mutation-controls: authenticate the giver at the boundary, accept receiver time for the giver, accept a Mark despite outstanding grants, or substitute zero for absent frame time.
- shell classifications: MOVED — R79 membership still checks the exact owner set after adding Home as judge; R96-E still authenticates the same Mark header and checks opened completeness frames before updating client state. LOST — none.

## R87 X0-3, D′ own-stream copy evidence and replay order

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/loss/home_loss/successor.rs` (`compose`, `owed_copies`, `append_copies`, `frames_through_cut`), `verification/tla/DPrimeCutT.tla`.
- obligation: Refine `OwnCopyEvidence`, `ReplayOrder` and `AppendStrictlyIncreases` against the fenced survivor.
  Any Copy at v in its own retained stream settles the presence check regardless of CopyKind, and a Copy at v on another stream cannot settle it.
  Check excluded-before-included inversions before removing rooted or post-cut frames, and reject a first owed version at or before the stream's last version before appending any of its group.
  Preserve the typed distinction between a misaligned stream and a valid empty replay.
- maps-to: R87 §2.4-X X.7 X0 fixes 2 and 4 and X.15.1 X0-3, SHARD-v2 X5 and X6, SHARD-v1 V1, `spec/shard.allium` (`DPrimeCopyOwed`, `DPrimeReplayOrder`, `DPrimeCopyAppend`).
- mutation-controls: look for other streams' copies, ignore non-Xact Copy kinds, check order after filtering, skip inversion refusal, allow an equal append version, or omit the fenced end.
- shell classifications: MOVED — H2, RV2 and X5/X6/X9 bindings use the full survivor stream, with the original root and cut selection after validation. LOST — none.

## Custody tenancy SP7′, R79 verifier steps 3′ and 5′

- status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/history/src/{mark_fold,certificate}.rs`, `rust/crates/adapter-api/src/evidence/certificate.rs`, `spec/shard.allium`.
- obligation: Prove that a consecutive authenticated tenancy run establishes the occupied and vacant cells in a selection, that clipping and placement yield the owner epochs, and that crossing a tenancy trail entry preserves every selected cell when its changed hull is disjoint.
- maps-to: NOTE-rev3 §A.4, §A.7 and §R4.3(e), R79 steps 3′ and 5′.
- mutation-controls: omit a neighbouring span at a window edge, require a whole-span tile for a clipped window, omit the birth database from seating, and skip an intersecting edit.

## R87 C.1 owner-page reply wire reader

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/proto/rtdb.data.v1.proto`, `rust/crates/adapter-api/src/evidence/certificate.rs`.
- obligation: Preserve OP4/OP6 through decoding, including optional time presence, a certificate proving the expected scope owner, and equality of the returned time and epoch with the verifier's output. A failed wire check leaves client state unchanged.
- maps-to: R87 C.1 OP4 and C.11 D1 OP6; `OwnerPageHandoff.tla`; `owner-page-time-three-valued`.
- mutation-controls: treat absent time as zero, accept wire time without matching the proof, or accept an unauthenticated owner epoch.
- shell classifications: MOVED — sealed owner evidence for the completeness proof still uses the same decoder, now also used for the time witness. LOST — none.

## R97 Home unit prefix

- status: todo
- files: `rust/crates/value/src/{unit_digest,cell}.rs`, `rust/crates/fold-persisted/src/{history/shard_placement.rs,history/fork_child.rs,catalog/pages/root.rs}`, `verification/tla/HomeUnitAnchor.tla`, `verification/cases/tla-HomeUnitAnchor.json`, Bijection `UnitErase.lean`.
- obligation: Prove `anchor_owner_home_prefix` for `UnitAnchor` from `owner_at_home` and the refusal of `Place(Home, non-home)` for every retained cut.
  Refine residence and erasure routing through carry, restore, fork and D′, then discharge the separate Home case in Bijection's `UnitErase.lean`.
- maps-to: Home unit prefix design §§1–7, HP-1 through HP-5, SHARD-v2 §5.1 R97 K2–K6 and K13, `spec/{shard,erasure}.allium`, `home-unit-prefix`, `r97-shard-anchor`, PO-1.
- mutation-controls: NumericHome, CarryByNumber, ZeroIsHome, InstallAnywhere, HomeReplyEmpty, DbScopedPrefix.
- shell classifications: MOVED — anchor-table-compaction and fold-subfolds bind numeric reset and Home inheritance together at birth, and require an unwritten mixed page to be named on the next head image. Erased-units binds raw prefix parsing and shard-fork-child binds the byte-preserving birth path. LOST — none.

## R87 X1-S authenticate the Held slot in each entry reader

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/tx/src/log_entry.rs`, `rust/crates/writer/src/record_protection.rs`, `verification/tla/XactHeldReader.tla`.
- obligation: Standalone log decoding and protected entry opening both judge a Held against the version reconstructed at its authenticated position. A timed placed frame whose version equals or exceeds the transaction version cannot become durable hold evidence even when its physical position is lower.
- maps-to: R87 §2.4-X X1-S and X.11, `spec/shard.allium` HeldFrameOpening, and `held-data-frame-reader`.
- mutation-controls: Judge the slot by its physical LSN, accept the transaction version itself, or thread a constant position to either reader.
- shell classifications: MOVED — `held-data-frame-reader`, `frame-commitment`, `mark-fold-header` and `control-header-time-cross-stream` bind the authenticated position carried through both entry readers. LOST — none.

## R87 step 1a scoped freeze attempts

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/writer/{scoped.rs,scope_jobs.rs,resolve.rs}`, `rust/crates/tx/src/transact/{candidate.rs,entry.rs,decide/anchors.rs}`, `rust/crates/fold-persisted/src/history/{unit_scope.rs,anchor_attempts.rs}`, `verification/tla/ShardFreezeAttempts.tla`
- obligation: Serialize each coordinator's runs, bind the freeze retry key to its durable-head attempt, and require the exact attempt for closure and stale clear.
  A same-attempt retry is idempotent and only a later attempt by the same coordinator may replace its old freeze.
  After a clear, both client and K12 decisions re-freeze and resnapshot within the retry bound, and the member flush still requires the resolution.
  Pair the qualifier by effect ordinal through both owner entries and shares, require it after admission, and authenticate admission of attempt-bearing roots at birth.
- maps-to: NOTE-final §2.10-E E.1, E.2, E.7, E.8, E.9, F1, F2, PO-1, PO-2, PO-3, SHARD-v2 §5.1 K4, K6, K12, K13, `spec/shard.allium`.
- mutation-controls: Replay an old freeze receipt, admit two live runs, rewrite across coordinators, accept an attemptless freeze, clear by plan, skip the K12 resolution, drop a share's attempt section, accept absent qualifiers after admission or drop the birth admission.
- shell classifications: MOVED — scoped-erase, erased-units and expiry-folded-total bind the attempt-aware freeze, decision and clear. R97 and timed-global keep issuer anchors and TxBatch framing beside the new section. X4, cross-fold, read-only-participant, shard-routers and CUT-T bind the qualified shares including copy preservation. Anchor-table-compaction, sliced-places PO-3, refused-holes and shard-sweep bind restored anchors, birth admission and the same effect and expiry fold order with freeze due arming. LOST — none.

## Custody tenancy SL3, retained keyed event remainder

- status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/format/src/{batch,event}.rs`, `rust/crates/fold-persisted/src/live/state.rs`, `rust/crates/maintenance/src/merge.rs`.
- obligation: Preserve the optional fixed-width keyed digest remainder for every retained event through event materialization, erasure masking, flush and compaction.
- maps-to: NOTE-rev3 §R4.2 and SL3, SHARD-v2 K11.
- mutation-controls: omit the digest from an owned event, the live block schema or the compaction schema.

## R87 C.3 owner-side scope due recovery (SJ2)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/writer/{scope_jobs.rs,adoption.rs}`, `rust/crates/shard/src/multi/{sharded.rs,sharded/loss.rs,remote/seated.rs}`, `verification/tla/ScopeDueReseat.tla`.
- obligation: An owner opens or acknowledges adoption only after advancing any compaction due derived from an owned closed anchor or an older rooted row. A covering tombstone with no rooted debt requires no recovered compaction invitation.
- maps-to: R87 C.3 SJ2; `scope-due-reseat`, `spec/shard.allium`.
- mutation-controls: arm only the giver, acknowledge before arming, or omit rooted debt after a compaction.
- shell classifications: MOVED — `carried-freeze-cleared`, `freeze-clear-armed-at-seat-open` and `split-handoff` bind the combined pre-serve and pre-adoption arming call and retain its original freeze clear. LOST — none.

## Custody tenancy ordered predecessor judgement

- status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/typed/src/tenancy.rs`, `spec/shard.allium`.
- obligation: Preserve disjoint spans under exact compare-and-replace, check all selected writes under an exact live claim, and require the database incarnation and ordered R84 P1 floor for seating.
- maps-to: NOTE-rev3 SP1′–SP3, SP5′, SP6′ and SP9″, with review-rev2 §Rev 3 rn1.
- mutation-controls: choose tenure independently of the commit version, omit the namespace or predecessor floor, judge a span only by its marker, or use only the first claim for coverage.

## R87 C.11 D2 re-arm on durable settlement (SJ5)

- status: todo
- files: `rust/crates/cell/src/due_runner/{scope_ground.rs,node_executor.rs}`, `rust/crates/cell/src/due_queue.rs`, `rust/crates/erasure/src/passes/{erasure.rs,erasure/repurge.rs,collection/erase_retirement.rs}`, `verification/tla/ScopeSettlementInput.tla`.
- obligation: After the last independent durable input makes a purge receipt true, write-then-recheck advances the existing compaction keys and the freshly placed owners, or an owner discovers the receipt after arming. Check late discharge of an earlier erase and handoff between the original erase and the last input.
- maps-to: R87 C.3 and C.11 D2 SJ5; `ScopeDueAdvance`, `scope-rearm-on-settlement-input`, `spec/shard.allium`.
- mutation-controls: recheck only in the purge pass, check before publishing the keys, omit the indexed predecessor keys, or re-arm only the erase-time owners.
- shell classifications: MOVED — none. LOST — none.
- D2 shell rebind classifications: MOVED — `owner-mask-fence` retains durable claim and swept records before a rewrite and audit, `terminal-disposal` retains the qualified ledger deadline, and `erase-retirement` retains archive and frontier ordering. All three follow the post-publication callback. LOST — none.

## R87 X1-D participant batch settlement

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/own/own_log.rs`, `verification/tla/OwnerCopyReseal.tla`
- obligation: If an owner append containing a terminal and a Held returns Unknown, settle the same seat from the batch's original first address. Keep its durable prefix and send only its suffix from the original first unsettled address. Preserve same-seat settlement of single copies and the owner segment registration that precedes both append branches.
- maps-to: R87 §2.4-X X.2 step 3 and X1-D, `spec/shard.allium` OwnerCopySettlement, and `owner-copy-reseal` and `owner-segments`.
- mutation-controls: Retry the entire group after a prefix landed, start the suffix at a shifted address, recover from the advanced head, bypass settlement for a Held or Copy, skip segment registration, or allow later frames to pass the unknown append.
- shell classifications: MOVED — owner-copy-reseal and owner-segments follow the participant batch append with prefix settlement. LOST — none.

## Placed birth root coordinates (§5.0)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/history/fork_child.rs`, `rust/crates/shard/src/multi/{fork.rs,sharded.rs,loss/home_loss/successor.rs}`, `verification/tla/DPrimeCutT.tla`.
- obligation: A placed birth may inherit its cut only if the home image and cut version are bounded by the root version and the cut time is bounded by the full line time at that root.
  The line time includes the heads used to resolve the cut, even if a survivor contributes no row listing at C.
  Preserve the edge's physical position, the D′ succession cut and first version, and the aligned single-shard encoding.
- maps-to: §5.0, SHARD-v2 R60 P1 §4 and RV2, R87 X0 CUT-T, `spec/shard.allium` and `spec/history.allium`.
- mutation-controls: `birth-root-coordinates` rejects both log-position bounds, home's head time, a listings-only maximum and a misaligned single-root delegation.

## Placed birth cap under a greater physical checkpoint

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{fork.rs,loss/home_loss.rs,loss/home_loss/successor.rs}`, `verification/tla/DPrimeCutT.tla`.
- obligation: If the parent's checkpoint LSN exceeds its inherited version frontier, the inherited cap uses the frontier, the fork edge authenticates the checkpoint LSN, and F′ still exceeds the child's checkpoint coordinate.
- maps-to: SHARD-v2 R60 P1 §4 and RV2.
- mutation-controls: `birth-root-coordinates` rejects anchoring the cap at the checkpoint LSN and `r60-dprime` rejects counting the checkpoint among inherited versions or omitting its bound on F′.

## Placed child time at birth (§5.0a)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/history/fork_child.rs`, `rust/crates/shard/src/multi/{fork.rs,loss/home_loss/successor.rs}`, `verification/tla/DPrimeCutT.tla`.
- obligation: A placed fork or D′ has the source root's line time in its head, live index and catalog publication, at or above the inherited cut's time.
  The physical birth position, D′ succession coordinates and aligned single-shard encoding remain as in §5.0.
  Definitions above the selected cut are excluded when that cut lies below the root.
- maps-to: §5.0a, SHARD-v2 §6 V11 and R60 P1 §4, `spec/history.allium`, `spec/shard.allium`, T6, T12 and T13.
- mutation-controls: `birth-root-coordinates` rejects using home's head time for the child head or its catalog publication.

## Custody tenancy SL3 ordered identity lookup

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/fold-persisted/src/persisted/read_set.rs`, `rust/crates/shard/src/owner/writer/cross.rs`, `spec/shard.allium`.
- obligation: Route the check to the IID owner at the predecessor and compare the retained digest independently of the visible row operation.
- maps-to: NOTE-rev3 §A.1 and §R4.2, SL3.
- mutation-controls: check puts only, or accept a digest different from the one at the retained IID.

## Custody tenancy SL3 through ordered writes and replay

- status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/tx/src/transact/{candidate,db_writer}.rs`, `rust/crates/tx/src/transact.rs`, `spec/shard.allium`.
- obligation: Preserve retained sliced IID identity across each selected arm, persisted event replay and shard filtering.
- maps-to: custody tenancy §R4.2 (SL3), SHARD-v2 R57 and X4.
- mutation-controls: skip the retained check, treat the arm's own earlier write as vacant, write an unchecked tombstone, and accept a sliced put on a shard that does not own its cell.

## Custody tenancy step 3′ proof construction

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/fold-persisted/src/history/tenancy.rs`, `rust/crates/shard/src/multi/reads/certificate.rs`, `spec/shard.allium`.
- obligation: The home register at a retained cut opens exactly under that cut's trail root and the proof run contains both vacancy witnesses where they exist.
- maps-to: custody tenancy §A.7 step 3′, SP7′ and R79 CR6.
- mutation-controls: open the current edition for a retained cut, omit a neighbour of the selection, or accept a run under the wrong root.

## Custody tenancy SP8′ authenticated owner progress

- status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/adapter-api/src/evidence/certificate.rs`, `rust/crates/history/src/certificate.rs`, `spec/shard.allium`.
- obligation: An owner page proves one seated span covers every requested cell of its clipped window at the expected owner and epoch. The minimum over all clipped owner windows establishes the complete cut.
- maps-to: custody tenancy §A.8 (SP8′), R87 §2.13.1 and R79 steps 3′ and 4.
- mutation-controls: accept the echo alone, omit the tenure certificate, accept a partially covered window, allow another owner epoch or accept an inherited unseated span.

## Custody tenancy SP1′ and SP9″ ordered seat authoring

- status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/fold-persisted/src/history/tenancy.rs`, `rust/crates/typed/src/tenancy.rs`, `spec/shard.allium`.
- obligation: Preserve the declared namespace and incarnation preconditions, use only the folded R84 P1 stamp, and prove that the authored edit repeats the decided CAS on replay.
- maps-to: custody tenancy §A.3, P1-only review minor rn1, SP1′ and SP9″.
- mutation-controls: bind authority from the principal on first seat, skip the local floor, or author a seat without checking its predecessor.

## Custody tenancy lazy sections and retained editions

- status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/fold-persisted/src/history/{tenancy,fork_child,restore}.rs`, `rust/crates/fold-persisted/src/history.rs`, `rust/crates/tx/src/transact/entry.rs`, `spec/shard.allium`.
- obligation: Preserve ordered tenancy at a retained cut and carry the selected edition into a new incarnation with its original seating identity. Preserve the legacy transaction record while owner shares and birth admission carry the lazy families.
- maps-to: NOTE-rev3 §R4.1, §R4.3(c), SP6′, PO-1–PO-3.
- mutation-controls: encode the edit in the transaction payload, omit the edit family's admission at birth, and inherit the parent's latest edition above the cut.

### R87 step 1 placement admission

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/drains.rs`, `rust/crates/shard/src/multi/home.rs`, `rust/crates/shard/src/multi/xacts.rs`, `verification/tla/ShardPlacementDrain.tla`
- obligation: Prove that Place and Stream take a version only after intersecting decisions and Home copies, exclude every intersecting new Xact from drain through settlement, and advance independently of unrelated open Xacts.
  Preserve the broader A20 wait for other gating globals, the loss exemptions, and V6′ settlement across an unknown append.
- maps-to: R87 §2.10.1–§2.10-E, A20-P, V1-H, SPAN, R60 M2 and `spec/shard.allium` `PlacementVersionsFollowTheirDrains`
- mutation-controls: skip drain, allow an intersecting grant, omit Home, and keep whole-database A20.

## Binding Part B create-only copy

- status: todo
- files: `rust/crates/tx/src/transact/{adapter_resolve,state}.rs`, `spec/erasure.allium`.
- obligation: A binding owner's Xact copy only folds a create over ordered vacancy, including on X6 resend and when the anchor is at Home.
- maps-to: NOTE-rev3 B.1 and UB5, `binding-copy-vacancy`.
- mutation-controls: skip the copy recheck, overwrite a live row, or ignore a committed mask.

## R87 X1-S holder slot layout

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/xacts/take.rs`, `verification/tla/XactTakeLayout.tla`.
- obligation: For every set of holders and joined count, the consecutive take contains Held slots in ascending shard order, followed by the joined range, v, v+1, and the same holders' terminal slots in ascending order. The coordinator and guards have no slots. The highest terminal and all intervening positions exist or the layout refuses before producing a take.
- maps-to: R87 §2.4-X X.1, X1-S, X.17, X.19, `spec/shard.allium` HolderSlotLayout and `xact-take-layout`. The locked sequencer take and the release boundary still need to bind this layout when activated.
- mutation-controls: Include the coordinator, reverse holder order, move the decision off v+1, leave a gap before terminals, or omit the terminal overflow check.
- shell classifications: MOVED — none. LOST — none.

## R87 C.11 D3 scope root settlement (SJ6)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{writer/scope_jobs.rs,sharded.rs,remote/seated.rs}`, `rust/crates/cell/src/due_runner/node_executor.rs`, `verification/tla/ScopeRootSettlement.tla`.
- obligation: Settle only from a durable clean head and a clean current root confirmed by the durable Home listing. A reroot caused by this job has an older anchor row of its own erase under that listing, and Home's listing confirms the clean reroot before it answers done.
- maps-to: R87 C.11 D3 SJ6, C.3 M8 and SJ3, `scope-root-settlement`, `ScopeDueAdvance`, `spec/shard.allium`.
- mutation-controls: settle on head alone, settle from an unlisted root, or reroot a clean listed catalog.
- shell classifications: MOVED — `anchor-table-compaction` binds the preserved anchor-table root obligation at the durable Home listing and binds the same pre-answer flush at the reroot branch. LOST — none.

## R87 C.11 D4 scope-mail cutover

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/{cell/src/{due_queue,due_runner,shard_node}.rs,shard/src/multi/{remote/seated,writer/scope_jobs,sharded}.rs}`, `verification/tla/ScopeMailCutover.tla`.
- obligation: Across interrupted cutover and simultaneous startup, no retired job key reaches a running due queue. A live remote owner retries from its durable state under its current seat. A fire settles only after passive settlement, and absent writers wake through Home.
- maps-to: R87 C.3 SJ2–SJ4, C.11 D3–D4, `scope-mail-deleted`, `scope-remote`, `scope-root-settlement`.
- mutation-controls: start with legacy invitations, skip a malformed key, retain a mail fallback, settle with a stale stream, wake an owner without Home.
- shell classifications: MOVED — current-seat authority, keyed idempotence, retry, receipt-before-compaction, arming and proof of settlement. LOST per D4 — mail-specific wire authorization, report caching, acknowledgement and decoding.

## R87 C.1 passive owner archive serving

- status: todo
- files: `rust/crates/{cell/src/head_access.rs,shard/src/multi/reads/certificate.rs,database/src/feeds/adapter_changes.rs,history/src/certificate.rs,adapter-server/src/cell/heads/route/sealed_changes.rs}`, `verification/tla/OwnerArchiveSources.tla`.
- obligation: Relative to the admitted cell window, archived delivery uses only available sealed owner history, authenticates the same roster under one retained Mark, and never discloses a row or signed erase marker outside the window. An owner boundary opens exactly the next scope-affecting leaf.
- maps-to: R87 C.1 P1–P5, OP1–OP6 and C.11 D1, `owner-archive-passive`, `owner-page-routing`, `owner-page-ct`.
- mutation-controls: read the writer's unsealed head, admit a writer epoch, take the idle cut for an owed copy, admit a foreign cell, or omit the leaf check on a boundary.
- shell classifications: MOVED — none. LOST — none.
- regression: `rust/crates/host/tests/sealed_changes.rs` parks both writers, then uses a passive node to request the retired giver's last page, the merge boundary, and a stale-hint refusal. The sealed Home head is unchanged by the requests.

## S3E P5 aligned owner archive opening

- status: todo
- files: `rust/crates/cell/src/head_access/owner_archive.rs`, `rust/crates/writer/src/pipeline/cut_evidence/home_archive.rs`, `verification/tla/OwnerArchiveSources.tla`.
- obligation: Extend the passive archive binding to the aligned Home stream and show that the same retained Exact frame, checkpointed idle-time witness and scope are admitted within the collected and restored bounds of the retained history.
- maps-to: SHARD-v2 §9, S3-R9 R2, `owner-archive-passive`, `owner-single-log`, `n1-idle-floor`.
- mutation-controls: select the placed archive at one log, use a physical collection floor, accept an unchecked Beacon, or omit the Home keeper verifier.

## R87 C.3 live closure arming (SJ2)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/writer/{scope_jobs.rs,adoption.rs}`, `rust/crates/shard/src/owner/writer{.rs,/cross.rs}`, `verification/tla/ScopeDueReseat.tla`.
- obligation: Arm from the durable terminal fold of every newly closed owned anchor, including when a landed copy is recovered. A non-owner or an older already-closed erase cannot substitute its due.
- maps-to: R87 C.3 J1 SJ2; `scope-due-reseat`, `spec/shard.allium`.
- mutation-controls: skip arming on the participant fold, arm an anchor no longer owned, or substitute a different erase's due.
- shell classifications: MOVED — `refused-holes` and `shard-sweep` bind the same post-fold call, which still arms local freezes and retains the expiry-delta ordering. LOST — none.

### R87 scoped erase Home tickets

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/drains/tickets.rs`, `rust/crates/shard/src/multi/home/drains.rs`, `rust/crates/shard/src/multi/remote/home_side.rs`, `verification/tla/ShardEraseTurnFIFO.tla`
- obligation: Prove Home's ticket uniqueness, the AC and TC predicates across growth and parking, and the bound of three turns per sequence through parks and non-commit outcomes.
  Extend the binding to the coordinator and allocation when their integration lands.
- maps-to: NOTE-final §2.10-E E1, E5, E9, E10, E11, E.12, E.13 and the K5 narrowing under §11 step 1.
- mutation-controls: start over after a park, ignore a draining party, ignore a Granted ticket, omit the receiver, skip the turn cap, expire Parked on time, and allocate a second ticket for a plan.

## R87 C.11 D1 retired giver witness

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/history/src/certificate.rs`, `rust/crates/shard/src/multi/{reads/certificate.rs,own/own_db.rs}`, `verification/tla/OwnerPageHandoff.tla`.
- obligation: A retired giver has no current stream row. Authenticate its retained time frame through the historical owner row, segment and tenure and bound it by the durable terminal fence.
- maps-to: R87 C.11 D1, OP4 and OP6, R79 CR3/CR4, `owner-page-handoff`.
- mutation-controls: accept a time frame past the terminal fence or open an unauthenticated terminal.
- shell classifications: MOVED — `cut-verifier` still binds the same identity, segment and tenure on a current owner or a proven historical owner. LOST — none.

## R87 X.11 placed Void decision reader

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/format/src/log_record/{shard.rs,wire/shard.rs}`, `rust/crates/tx/src/log_entry.rs`, `rust/crates/shard/src/multi/{xacts,trim}.rs`, `verification/tla/XactVoidReader.tla`.
- obligation: Every opened Void decision is placed, holds no transaction or scope payload, and is sealed on its coordinator's data stream at a version strictly above v+1.
  It folds no share, recovers the Void ledger outcome, and keeps the listed participant trim obligations.
  Successor-write authority and the terminal-at-slot trim bound belong to X.19 activation.
- maps-to: R87 §2.4-X X.3, X.11, X.19, `spec/shard.allium` XactVoidOpening, `xact-void-reader`.
- mutation-controls: map Void to Refuse, accept payload or scope, accept Control or another writer's stream, open at v+1, or fold a Void share.
- shell classifications: MOVED — `xact-ledger` binds the distinct Void outcome alongside Commit and Refuse, and `coordinator-trim-x9` counts all listed non-coordinators for both refusals and voids. LOST — none.

## R87 C.1 passive archive certificate planning

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{reads/certificate.rs,own/own_db.rs}`, `verification/tla/OwnerPageHandoff.tla`.
- obligation: An archive certifier reaches only retained seals and a durable Home fold, caps the cut by owed owner coverage and the next trail leaf, and independently verifies its three-valued time bound.
- maps-to: R87 C.1 OP2–OP6 and C.11 D1; `owner-page-handoff`, `owner-page-time-three-valued`.
- mutation-controls: certify at the handoff under the giver, regress a cursor, or use Mark time without sealed coverage of the owner's last grant.
- shell classifications: MOVED — the authenticated terminal archive bound is shared by the forward certificate read and the newest owner witness read. LOST — none.

## Binding Part B ordered attach

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/owner/writer/{cross.rs,../writer.rs}`, `rust/crates/shard/src/multi/writer/fold_set.rs`, `rust/crates/tx/src/transact/{adapter_resolve,candidate}.rs`, `rust/crates/fold-persisted/src/persisted/read_set.rs`.
- obligation: A selected binding either uses the carrier's positive premise and marker or takes the X2 predecessor from the granted binding and anchor owners, holding all effects until the Xact decides.
  Match live, vacant, conflict, and closed against the same minter proposal across X6 resend and Publish, with an internal bounded park during a freeze and one public Busy on outage.
- maps-to: NOTE-rev3 B.1–B.9, UB1′–UB12, RM2, PO-1, `binding-cross-owner`, `erased-units`, and `spec/erasure.allium`.
- mutation-controls: read a newer or wrong-tenure prefix, trust absence as a carrier premise, omit Home for the reserved anchor prefix, let an unselected binding demand a role, bypass the closure replan cap, and return a participant-specific outage.

## Binding Part B owner tenure and replan

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/owner/{reads/peers.rs,writer/cross.rs}`.
- obligation: A binding prefix and its reader's tenure are taken together.
  At the deciding predecessor its owner and tenure match the coordinator's map, or verified placement progress permits a replan within the request cap.
  The closure replan keeps its granted participants while placement stays unchanged.
- maps-to: NOTE-rev3 B.1, B.2, B.8, UB1′, UB7″, RM2 and `spec/shard.allium`.
- mutation-controls: read on a different reader from the tenure witness, accept a raced reader or unknown cut, replan without placement progress, discard the closure retry's roles, or route a Home anchor as the numeric cell.

## Binding Part B selected-arm append closure

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/writer/{cross_attempt,fold_set}.rs`.
- obligation: Append closure classification uses the applied arm on both the carrier-local and Xact routes.
  An unselected binding that happens to name the same unit as an ordinary attachment cannot turn that attachment's closure into a binding replan.
- maps-to: NOTE-rev3 B.5, UB8, RM2 and `spec/erasure.allium`.
- mutation-controls: classify by the primary arm regardless of the receipt, or omit the applied receipt from either append path.

## R87 X.11 scan-only Xact classification

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/format/src/log_record{.rs,/wire.rs,/wire/shard.rs}`, `verification/tla/XactCutoverScan.tla`.
- obligation: The cutover scan reports KindAbsent only for an otherwise valid placed Xact with a missing share kind.
  A malformed section or unreadable schema preserves its typed error, even when a share kind is missing.
  Writer activation, log coverage, orphan Mark debt and durable CutoverChecked remain X.19 obligations.
- maps-to: R87 §2.4-X X.11 N5/R3-3 and X.16, `spec/shard.allium` XactCutoverClassification, `cutover-scan-classifies-kind-absent`.
- mutation-controls: treat corruption as absent, stop validating at the first kindless share, or scan an unreadable schema.
- shell classifications: MOVED — none. LOST — none.

## R87 X.4 recovered holder obligation

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/xacts/held.rs`, `spec/shard.allium`, `verification/tla/XactHeldRecovery.tla`.
- obligation: Preserve the original slots of the single unresolved Held in a retained owner prefix. Only the matching terminal or a durable Restored interval covering its transaction version resolves it.
  The seat scan, reporting after batch settlement, read gate and retention caller bindings remain part of X.19.
- maps-to: R87 §2.4-X X.2 step 9, X.4, X1-D and X6″, `recovered-xact-hold`.
- mutation-controls: treat another terminal or a later frontier as settlement, test undo at h instead of v, or substitute the physical position for the held version.
- shell classifications: MOVED — none. LOST — none.

### R87 scoped erase turn at the coordinator and allocation

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/writer/scoped.rs`, `rust/crates/shard/src/multi/home/{drains.rs,scoped.rs}`, `rust/crates/shard/src/multi/home.rs`, `verification/tla/{ShardScopedEraseGrant,ShardEraseTurnFIFO}.tla`
- obligation: Prove turn-before-freeze, complete-through-freeze reads and attempt equality, TC re-evaluation at allocation, the freeze age margin, and durable Control before holds.
  Check the stale-request and failover cases against joined plain grants and X7 endings, including release on registration.
- maps-to: NOTE-final §2.10-E E2–E8 and E10, SHARD-v2 §5.1 K4–K8, `spec/shard.allium`.
- mutation-controls: freeze without a turn, skip complete-through, use only a plan, omit age margin, grant the framed request on a park, advertise a hold before Control, and refuse an unknown ticket.

## R87 X.11 placed cutover checkpoint marker

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/history/shard_placement.rs`, `spec/shard.allium`, `verification/tla/XactCutoverSnapshot.tla`.
- obligation: A checked placement checkpoint round-trips the marker and the exact prior Mark fold in the placed-only snapshot.
  Unchecked checkpoints remain readable under the same schema and never-prepared checkpoints cannot carry the marker.
  The first-open scan and its durable publication boundary remain part of activation.
- maps-to: R87 §2.4-X X.11 and PO-1, `cutover-checked-snapshot`.
- mutation-controls: mark a never-prepared placement, treat an unchecked snapshot as checked, or change the embedded Mark bytes.
- shell classifications: MOVED — `first-split-cell-coverage` and `mark-time-floor` retain the same Mark-state encode/decode checks within the new snapshot envelope. LOST — none.

## Binding Part B candidate liveness

- status: todo
- files: `rust/crates/tx/src/transact/{adapter_resolve,candidate}.rs`.
- obligation: The placed candidate uses a selected binding verdict in place of the Home marker read and still checks family, placement and same-arm closure.
  Tagged units outside that set and units in a never-placed candidate still consult the Home marker.
- maps-to: NOTE-rev3 B.1 and B.8, UB2″, UB12, and `spec/erasure.allium`.
- mutation-controls: omit passing the selected verdicts, infer liveness for every unit, or reuse the verdict to skip the marker in a never-placed database.

## R87 C.1 archive scope admission (OP1)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/reads/certificate.rs`, `verification/tla/OwnerPageHandoff.tla`
- obligation: An archive scope tiles to one owner at its cursor and its optional hint names that owner before either ordinary or boundary evidence can be served.
- maps-to: R87 C.1 P1 OP1 and C.11 D1, `owner-page-handoff`, `spec/shard.allium`.
- mutation-controls: bypass admission on the boundary path, admit a straddling range, or ignore a stale owner hint.
- shell classifications: MOVED — none. LOST — none.

## Binding Part B park deadline

- status: todo
- files: `rust/crates/writer/src/multi/writer{.rs,/ports.rs}`, `rust/crates/tx/src/transact/candidate.rs`.
- obligation: Submit and Publish rejudge the same proposal, stop parking at the earlier of the caller's deadline and X8 plus one failover, and expose only ordinary incomplete on timeout.
  A clock adjustment can only shorten an established monotonic deadline.
- maps-to: NOTE-rev3 B.2, B.3, UB7″, UB11, RM2 and `spec/erasure.allium`.
- mutation-controls: ignore the typed window or grant expiry, extend a running park after the wall clock changes, or let a frozen bound attach proceed.

## R87 X7′ passive coordinator evidence

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/xacts/evidence.rs`, `spec/shard.allium`, `verification/tla/XactCoordinatorEvidence.tla`.
- obligation: Given a read bound to the lineage owning v+1, an explicit fenced-epoch Void or an untrimmed settled absence within an own log proves Void.
  Control, merged absence, succession, read errors and trim alone cannot prove it. A committed empty share still yields an Xact terminal.
  Bind the read source at activation, including the loss cut, exact epoch boundary and successor Void lookup.
- maps-to: R87 §2.4-X X.2 step 9 and X7′, `void-never-from-trimmed-read`.
- mutation-controls: treat truncation as absence, accept a Control frontier, read past succession, swallow a decode error or skip the empty commit.
- shell classifications: MOVED — none. LOST — none.

## Read-lease floor admission (SHARD-v2 R1, A13)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home.rs`, `rust/crates/shard/src/multi/home/{read_leases,resume}.rs`, `spec/shard.allium`.
- obligation: A lease for a nonempty selection covers a cut at or above the committed history floor shared by its owners when Home admits it. A cut below that floor receives CutRetired and installs no lease. Committed raises govern live and resumed admission alike.
- maps-to: `RTDB.Shard` ReadLeaseHoldsRetainedHistory and `read-lease`.
- mutation-controls: Grant below the floor, omit the floor at admission, or leave committed raises out of the live or resumed fold.

### R87 E1 live coordinator retry join and attempt binding

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/erase_runs.rs`, `rust/crates/shard/src/multi/writer/cross_attempt.rs`, `rust/crates/shard/src/multi/lane.rs`, `rust/crates/shard/src/multi/remote/seated.rs`, `verification/tla/ShardEraseRunJoin.tla`
- obligation: Equivalent authenticated retries at either ingress share one active run and receive its receipt after the durable result. A different authority or body continues through ordered admission.
- maps-to: NOTE-final §2.10-E E1 and E.9, `erase-run-joins`.
- mutation-controls: launch a second request, ignore body equality, ignore write or read authority, or bypass the join at either ingress.

### R87 E6 snapshot reuse

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/writer/scoped.rs`, `rust/crates/shard/src/multi/home/scoped.rs`, `verification/tla/ShardScopedEraseGrant.tla`
- obligation: Preserve the exact completed freeze across a stale allocation and a same-Home void until a renewed allocation rules it too old or the turn parks. A changed coordinator epoch, Refreeze, or a decision refusal must start another attempt.
- maps-to: NOTE-final §2.10-E E4, E5, E6, E7, E10, m13 and m14.
- mutation-controls: always discard the snapshot on stale admission, reuse a snapshot after Refreeze, reuse a snapshot across a park, or bypass the age check for a reused snapshot.

### R87 X.21 successor Void run

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/multi/xacts/evidence.rs, verification/tla/XactVoidRun.tla, verification/tla/XactCoordinatorEvidence.tla
- obligation: Prove that the installed end binds the run to the original database and that only a matching Void or an ended, untrimmed own-log run settles absence.
- maps-to: R87 §2.4-X X.21, XV-chain, X7′, and void-run-across-successor-chain.
- mutation-controls: FirstEpochOnly, ScanAfterRun and UnfinishedIsAbsent. Activation still owes the writer-side first-frame and no-trim premises.

### Shard owner checkpoint provenance

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/owner/writer.rs` (`note_listed_root`), `rust/crates/shard/src/multi/{sharded.rs,remote/seated.rs}`.
- obligation: restarting an owner resumes its physical replay checkpoint only from a listed root covering the current stream.
- maps-to: SHARD-v2 §2, R60 L4 and R63.
- mutation-controls: `own-wake` rejects treating a predecessor root as a checkpoint of the current incarnation.

## Custody tenancy trail publication

- status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/fold-persisted/src/history/{tenancy.rs,restore.rs,shard_placement/mark_fold.rs}`, `rust/crates/tx/src/transact/entry.rs`, `spec/shard.allium`.
- obligation: The first Place commits the previously folded tenancy, each placed home copy commits the new edition at its commit version, and a restore commits the edition at the restored cut.
  A subsequent roster entry carries the root even when the edition is vacant.
- maps-to: NOTE-rev3 §A.4, SP7′, and R79 CR6.
- mutation-controls: Omit the home copy leaf, let an owner copy publish, discard an empty root, forget the pre-split edition, or use the restore marker's version instead of the cap.

## Custody tenancy owner-page certificates

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/{history,adapter-api}/src`, `rust/crates/shard/src/multi/reads/certificate.rs`, `spec/shard.allium`.
- obligation: Each certified page covers exactly the clipped owner window of the requested seated tenancy.
  The page opens a consecutive trail run and stops before any intersecting edit or ownership change.
- maps-to: NOTE-rev3 §A.7 step 5′, §A.8 SP8′, R87 §2.13.1 OP5 and OP6.
- mutation-controls: Omit the tenancy proof, accept a different tenure or epoch, waive a relevant trail boundary, or accept a clipped owner proof leaving part of the window uncovered.

## Custody tenancy in Home recovery

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/shard/src/multi/home/{appender.rs,resume.rs}`, `rust/crates/fold-persisted/src/history/tenancy.rs`, `spec/shard.allium`.
- obligation: Home applies its own admitted tenancy edit at the transaction version in both live appends and recovery.
  An uncertain copy cannot open a Mark until Home resolves the append.
- maps-to: NOTE-rev3 §A.4, SHARD-v2 X4 and R79 CR6.
- mutation-controls: stamp the terminal position, omit the edit in resume, or treat a possibly-landed tenancy frame as settled.

## Custody tenancy placement boundaries

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/shard/src/multi/home/drains.rs`, `spec/shard.allium`.
- obligation: A placement change passes the drain and leaves no changed owner boundary inside the current incarnation's seated spans.
  Vacant ranges can move and co-location can close a pre-existing boundary.
- maps-to: NOTE-rev3 §A.3 SP4′, R87 A20-P.
- mutation-controls: Check before draining, accept a new interior cut, judge inherited spans as seated, or reject a co-location.

## Custody tenancy owner-archive wire

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/{adapter-api,adapter-server,history}/src`, `rust/crates/shard/src/multi/reads/certificate.rs`, `spec/shard.allium`.
- obligation: A tenancy boundary authenticates the intersecting tenure edit at its version without certifying owner progress.
  An ordinary page's tenure matches the request and its proof.
- maps-to: NOTE-rev3 §A.7 step 5′ and §A.8 SP8′.
- mutation-controls: Use placement evidence for a tenancy boundary, omit the nested proof, or echo a different seat.

## Custody tenancy CR6′ Mark admission

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/shard/src/multi/home/{control.rs,resume.rs}`, `spec/shard.allium`.
- obligation: Once Home can grant a tenancy Xact, every Mark at or above its version waits for Home's durable copy.
  Lease and other Control entries remain admissible during that wait.
- maps-to: NOTE-rev3 §A.3 CR6′, R79 CR6, R87 §2.10.7 HC2.
- Surviving Mark caps follow R87 X.36 for every holder, including Home.
- mutation-controls: Admit the Mark on the open copy, forget a sliced declaration on resume, or block the whole Control slot.

### R105 incremental Mark commitments

- status: todo
- files: rust/crates/history/src/merkle.rs, rust/crates/fold-persisted/src/history/shard_placement/mark_fold.rs, spec/shard.allium
- obligation: Show that the cached RFC 6962 owner tree has the same root and range proofs as the ordered rebuild after a grant delta, a full listing and every topology edit.
  Show that a retained judge witnesses the earlier tree when a later Mark updates it, and that decoding preserves the original Mark fold bytes.
- maps-to: NOTE-rev2 §8, SHARD-v2 §3, R79 §3.1 CR6 and §3.3, mark-compose-incremental-same-root.
- mutation-controls: skip replacing the leaf hash, return a constant owner root, or reuse the superseded path on an edit.

## Custody tenancy Xact copies

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/shard/src/owner/writer/cross.rs`, `rust/crates/fold-persisted/src/history/tenancy.rs`, `spec/shard.allium`.
- obligation: The scoped decision closes with Home and every owner of its affected cells at the deciding predecessor.
  Each non-home copy yields exactly the seats meeting its cells, including removing the entirety of a replaced straddling seat.
- maps-to: NOTE-rev3 §A.3 SP1′ and SP2′, SHARD-v2 X2 and X3.
- mutation-controls: Copy solely to row owners, use the planning head, or omit a straddling replacement.

### R103 placed erasure dependencies

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/fold-persisted/src/history/custody_edep.rs, rust/crates/shard/src/multi/writer/adoption.rs, rust/crates/shard/src/owner/reads/pinned.rs, rust/crates/shard/src/multi/sharded/publication.rs, rust/crates/database/src/serving.rs, spec/history.allium and spec/shard.allium
- obligation: Prove that the receiver's maximum over an owner trail dominates each inherited cell's dependency at a cut and rewinds with the retained cut.
  A composed birth joins its selected owner registers, and a read considers selected owners rather than all streams pinned as time sources.
  A placed publication retains its stamp through settlement routing, a merged page uses its delivered cut, and a witness invalidation uses its judging owners.
- maps-to: NOTE §6 R103, CO-EDEP and CO-CARRY, edep-cross-owner-max and edep-carried-on-place.
- mutation-controls: choose only the coordinator, choose speculative head instead of cut, omit the receiver's carry, drop the publication stamp before shaping, or return the invalidation from Home alone.

### R123 witnessed owner dependency cover

- status: GONE BY DESIGN (2026-12-12 S2/D5, audit-16 stage 2 owner approval).
- Disposition covers capped prefix canonicality, ancestor absorption and tie break, witnessed floor and pruning, custody domain and SPKI replay verification, the typed floor refusal, the cap-specific counterexample and binary-order caveat, and the structured cover wire and register.
- Retired shells and mutants are `edep-cover-floor` and `edep-join-canonical`.

### D5 scalar custody dependency

- status: todo
- files: `rust/crates/fold-persisted/src/history/custody_edep.rs`, `rust/crates/fold-core/src/erasure/mask.rs`, `rust/crates/adapter-api/src/evidence/edep.rs`, `spec/history.allium`, `spec/read.allium`.
- obligation: Max over optional unsigned versions is associative, commutative, idempotent and monotone.
  Verify first enrollment including zero, strictly increasing retained values, authenticated admission on reopen, and selection and trim at their respective boundaries.
  Reject retired evidence before decoding and require the observation and cut opening to agree before consuming the reply.
- maps-to: `edep-upper-bound`, `owner-edep`, `edep-wire-cutover`, `read-reply-edep`, `edep-mask-hit`, PO-1.
- mutation-controls: map zero to absence, retain a dominated value, drop the trim predecessor, or admit a mismatched opening.

### R105 scan continuity and reused page evidence

- status: todo
- files: rust/crates/history/src/certificate.rs, rust/crates/adapter-api/src/evidence/certificate.rs, spec/shard.allium
- obligation: Show that the verified scan windows tile the request without gaps and that reused evidence has the same verification verdict as an independent proof at the page's cut.
  A different database, stale cursor, unverified digest or intervening trail leaf must refuse reuse.
- maps-to: NOTE §8.2 R105, R79 §3.3, scan-page-window-proof and certificate-reuse-across-leaf.
- mutation-controls: skip the page start comparison, allow different trail leaves, or return the decoded certificate without verifying its new scope.

## Custody tenancy identity under a physical prefix collision

- status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/fold-persisted/src/history/tenancy.rs`, `rust/crates/history/src/{certificate.rs,mark_fold.rs}`, `rust/crates/typed/src/tenancy.rs`.
- obligation: Two distinct sliced families that map to the same physical cell prefix cannot observe or replace one another's tenancy.
  Their authenticated span evidence must admit the same retile operations as distinct families whose prefixes differ.
- maps-to: NOTE-rev3 §R5.2 and §R5.4 (SL2′, SP2″, SP7″ and SP9‴).
- mutation-controls: Key tenancy by prefix only, omit the namespace from either derivation, CAS a family outside the authorized namespace, order the proof cell-major, return a neighbour as tenancy, or reject overlap across keys.
- activation dependency: Check the family-keyed CAS and authenticated proof before activating sliced declarations or ordered tenancy writes.


### R87 X.21 fenced Xact digest recovery

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/multi/xacts/resume_void.rs, verification/tla/XactFencedDigest.tla, spec/shard.allium
- obligation: After the complete V9′ round, show that the recovered Void has exactly the reported holder slots and a digest shared by all reports. With authoritative absence and no reports, prove that discharging the Mark leaves no unsettled holder.
- maps-to: R87 §2.4-X X.5 and X.21 XD, and mark-only-xact-discharged-never-held.
- mutation-controls: DigestFromMark, PlaceholderDigest, LeaveNeverHeldUndecided and IgnoreDigestMismatch. Activation still owes complete reports after settlement and the lineage-bound read.

### R87 X.20 cutover debt

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/multi/xacts/cutover.rs, rust/crates/format/src/log_record.rs, verification/tla/XactCutoverDebt.tla, spec/shard.allium
- obligation: Show that the first-open scan sees the union of Home's Mark and ledger debt and retained decisions from their owning data streams. A missing decision refuses the cutover without inferring an outcome.
- maps-to: R87 §2.4-X X.11, X.16, X.20, cutover-refuses-orphan-mark-debt.
- mutation-controls: InferFromTrim, UseAnotherOwner and IgnoreLedger. Activation still owes the raw retained stream binding and durable marker after success.

### R87 E10 and T1 owner registration releases unreceived ranges

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{home/failover.rs,home/resume.rs,own/own_log.rs,xacts.rs}`, `verification/tla/EraseRegistrationRelease.tla`.
- obligation: Fencing receipt delivery and reporting the watermark share the port's Home identity.
  Before removing the registry gate, restore the durable scoped allocation even without a listing Mark, read the coordinator stream, and void only the absent suffix the owner released.
- maps-to: NOTE-final §2.10-E E.4, E10 and R87 T1, X7 and K8, `erase-home-failover-matrix`.
- mutation-controls: leave the unreceived scoped allocation open, or accept an old reply after releasing its range.
- shell classifications: MOVED — V9′ local and remote registration, lease completeness, and K7/X7 resumed-ledger construction rebound to the owner report and durable scoped grant. LOST — none.

### R87 X9-E and P-TRIM holder evidence

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/multi/trim/holders.rs, spec/shard.allium, verification/tla/XactHolderSettlement.tla
- obligation: Prove each allowed settlement witness rules out an unsettled Held and that participant trim cannot discard an unresolved Held. Bind the same judgement to coordinator trim, disposal and CUT-C at activation.
- maps-to: R87 §2.4-X X.2 steps 10–11, X9-E and P-TRIM, xact-holder-settlement.
- mutation-controls: HeadAtV, VacancyBeforeCompleteness, TrimHeldFrontier, accept unavailable Held-slot evidence, and merge at the terminal slot.

### R87 CUT-C and CUT-L below unsettled Xacts

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/multi/loss/xacts.rs, spec/shard.allium, verification/tla/XactLossCut.tla
- obligation: Prove each qualifying evidence source bounds the placed loss strictly below the transaction, including an in-flight Hold known to the ledger. Verify that snapping never raises the bound and that refusal precedes the declaration if the required history retired.
- maps-to: R87 §2.4-X X.6 and X.9, CUT-C, CUT-L, and holder-lost-mid-hold.
- mutation-controls: IgnoreLostHolder, IgnoreLostCoordinator and IgnoreFloor. Activation still owes the evidence joins and the hold-send fence.

### R87 E4 and R56 scoped-erase neighbour writes

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/{multi/writer/{scoped,cross_attempt}.rs,owner/writer.rs}`, `verification/tla/ScopedEraseJoinedWrites.tla`.
- obligation: Send an eligible prefix with the erase's scoped allocation and place its decided frames and the Xact in the same append.
  A non-grant settles the plain prefix independently, including K9/K10 and receipt recovery, and the next erase attempt carries no part of the settled prefix again.
- maps-to: NOTE-final §2.10-E E4 M3, SHARD-v2 §4 and §5.1 K9/K10, R56, `erase-joined-writes`.
- mutation-controls: preflush eligible writes, drop the plain reply, re-admit settled neighbours, or append the prefix and Xact separately.
- shell classifications: MOVED — E2, E3, E.9 and R97 K12 now bind the neighbour argument; K1 and K4 bind the scoped batch dispatcher and the separate freeze; K9/K10 bind the shared plain settlement; GroupCommitQueuedWrites binds the current dispatcher. LOST — none.

### R87 X.11/X.20 adopted cutover traversal

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/format/src/log_record.rs, rust/crates/tx/src/log_entry.rs, rust/crates/shard/src/multi/xacts/cutover.rs, verification/tla/XactCutoverDebt.tla
- obligation: An authenticated adopted tail carries its original giver into each copied operation, including nested adoptions. A retained kindless decision still refuses first open, and debt is discharged only against the named coordinator.
- maps-to: X.11, X.20, XactCutoverAdoptedTail, NoAdoptedLegacyCutover, cutover-refuses-orphan-mark-debt, copied-tail
- mutation-controls: SkipAdopted, UseAnotherOwner, skip the scan-only decoder, use the adopter as the copied decision's owner

### R107 lease and own-log trim ordering

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{home.rs,home/read_leases.rs,remote/seated.rs,sharded/roots.rs,own/own_db.rs}`, `rust/crates/shard/src/owner/reads/fresh.rs`, `spec/shard.allium`.
- obligation: Prove that lease-first blocks a greater trim frontier for the selected owner until release or lapse, and trim-first refuses every later lease below that frontier before the physical trim.
  Show that admission also rejects cuts below any selected owner's existing trim checkpoint, and that recovery bounds an old tenure's outstanding trim by the durable root of roots.
  Show that a local pin and a local trim cannot pass their respective checks concurrently.
- maps-to: R87 rev 2 §10 R107 and RL1, SHARD-v2 R1 and A13, `lease-vs-trim-race`, RTDB.Shard ReadLeaseHoldsRetainedHistory, OnlyRegisteredTrimsDropHistory and OwnerTrimPreservesLiveReadLease.
- mutation-controls: trim without registering, admit against Home floor only, ignore the lease-first ordering, omit the durable checkpoint floor, or release the local trim lock before the physical operation.

### R87 X.2 step 9.2 coordinator lineage

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/multi/xacts/lineage.rs, rust/crates/shard/src/multi/xacts/evidence.rs, verification/tla/XactCoordinatorEvidence.tla
- obligation: Start from the authenticated placement row at v+1. Follow later seat epochs inside that database and classify only its first physical database transition. A later merger cannot turn a lost coordinator into an adopted one.
- maps-to: X7′, X.2 step 9.2, XactCoordinatorLineage, FirstHopOwnsEvidence, xact-coordinator-lineage
- mutation-controls: UseLastHop, consult only the current roster, accept a different coordinator epoch, use the merge receiver instead of the giver, assume continuity across a missing trail step

### R87 E5/E9 parked writers and withdrawal

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{lane.rs,remote/seated.rs,writer/scoped.rs,home/drains.rs,home/drains/tickets.rs,erase_runs.rs,sharded.rs}`, `verification/tla/ScopedEraseWriterYield.tla`.
- obligation: A parked run owns no speculative pipeline state, and the next writer batch can settle before it resumes.
  Both writer loops withdraw an abandoned run, a joined caller keeps its run alive, and the withdrawn sequence belongs to the same coordinator, Home and ticket lifetime.
  A K12 resolution is driven on the live lane.
- maps-to: NOTE-final §2.10-E E1, E5, E9, K12 and E.13, `erase-writer-yield`.
- mutation-controls: occupy the writer while parked, wait on a parked status RPC, keep a cancelled ticket, forget a joined caller, or withdraw from an unrelated ticket lifetime.
- shell classifications: MOVED — lane routing, ordering, stop, peer and push bindings moved to multi/lane; E1/E2/E3/E4/E5/E6/R56/K1/K4/K12/R97, SPAN custody, restore and flush-wake bindings follow the coordinator and reply changes. LOST — none.

### R112 authenticated stream markers

- status: todo
- files: `rust/crates/history/src/certificate.rs`, `rust/crates/adapter-api/src/changes.rs`.
- obligation: Each reported feed boundary opens an authenticated leaf at its own version; consecutive cuts report births and completions only for their authenticated owner identities, including when a newer judge fences the giver.
- maps-to: R112 SF1–SF2, SHARD-v2 §3 V5′, R87 C.11 D1, `feed-stream-markers`.
- mutation-controls: Boundary kind omitted; marker sourced from a later judge row; owner row authentication bypassed; marker inferred across a skipped boundary.

### R112 hash-range owner scopes

- status: todo
- files: `rust/crates/history/src/certificate.rs`, `rust/crates/adapter-api/src/changes.rs`.
- obligation: Every returned scope is a run of the authenticated selection at its cut, and the scopes tile the requested hash interval through the top cell when applicable.
- maps-to: R112 SR1, R79 §3.3 CR1, `hash-range-owner-split`, `sub-reader-common-to`.
- mutation-controls: Return unclipped proof leaves, give each owner the entire requested window, or accept an absent historical upper cut.

### R87 E9 cancellation wake and E.12 void control

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/{owner/reply.rs,multi/{erase_runs,lane,remote/seated}.rs}`, `verification/tla/{ScopedEraseWriterYield,ShardEraseTurnFIFO}.tla`.
- obligation: Dropping the last waiting receiver wakes the parked writer and seals that run against racing joins before the ticket is withdrawn.
  Voiding any framed attempt consumes its turn from the same sequence even when an earlier turn parked.
- maps-to: NOTE-final §2.10-E E1, E5, E9, E.12 and E.13, `erase-writer-yield`, `e11-budget-counts-voids`.
- mutation-controls: wait only for the turn timer, skip one joined receiver, accept joins into a sealed run or leave the budget unchanged on Void.
- shell classifications: MOVED — E1 run joining binds the acceptance seal and the cancellation branch binds the parked event. LOST — none.

### R87 X.11 cutover through installed ends

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/tx/src/log_entry.rs, rust/crates/shard/src/multi/xacts/cutover.rs, verification/tla/XactCutoverDebt.tla
- obligation: An authenticated retained read opens each physical log through its selected installed end and classifies kind absence before replay. The first-open caller must fence and cover the prepared database's roster before publishing the marker.
- maps-to: X.11, X.16, X.20, CutoverRequiresInstalledPrefix, cutover-refuses-orphan-mark-debt
- mutation-controls: IgnoreIncompletePrefix, skip the installed prefix, run ordinary replay before the scan-only classification

### R87 E10/T1 owner append boundary on Home switch

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/own/own_log.rs`, `verification/tla/EraseRegistrationRelease.tla`.
- obligation: The replacement Home receives the owner's reader only after the port has passed its active append boundary.
  The port then releases its unreceived suffix and neither continuing granted writes nor a decision in the installed stream can be mistaken for an unreceived one.
- maps-to: NOTE-final §2.10-E E.4 and E10, SHARD-v2 §7 V9′ and X7, `erase-home-failover-matrix`.
- mutation-controls: attach the live reader before acquiring the append lock on either registration path.
- shell classifications: MOVED — none. LOST — none.

## SHARD birth checkpoint and selected version types

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/history/fork_child.rs`, `rust/crates/shard/src/multi/{fork.rs,loss/home_loss.rs,loss/home_loss/successor.rs}`, `rust/crates/tx/src/replay.rs`, `verification/tla/DPrimeCutT.tla`.
- obligation: Preserve the birth image's selected version, retained frontier and independently checked physical predecessor through fork and D′ composition and replay.
  Keep the persisted fork edge's scalar encoding and let D′ use one selected cut for carries and ownership.
- maps-to: SHARD-v2 R60 P1 §4 and RV2, R87 X0 CUT-T, and the placed birth root coordinates obligation.
- mutation-controls: `birth-root-coordinates` rejects swapping the checkpoint into the version bounds, substituting the logical frontier for the fork edge and composing D′ at the checkpoint LSN.

### R87 X1-S timed sequencer proposal

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/multi/xacts/take.rs, rust/crates/writer/src/multi/sequencer.rs, verification/tla/XactTakeLayout.tla
- obligation: One sequencer proposal orders the two banks of holder positions and assigns their line times against the same predecessor. Both positions remain bound to the corresponding holder's original seat epoch. A gate failure leaves the proposal untaken.
- maps-to: X1-S, X.17, XT-TIME, OneContiguousTake, HolderSlotsBelongToTheirSeats, xact-take-layout
- mutation-controls: CoordinatorHasSlots, GapBeforeTerminal, CoordinatorEpochForHolder, untimed terminal, reverse holder order
- shell classifications: MOVED — xact-take-layout follows the original rules from the arithmetic layout to the actual sequencer proposal. LOST — none.

### R87 X.22 durable Home settlement

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/multi/trim/holders.rs, rust/crates/shard/src/multi/xacts/cutover.rs, verification/tla/XactHolderSettlement.tla
- obligation: Terminal visibility alone never permits coordinator trim or disposal. The durable Home report boundary must cover the decision and rule out both owed Mark debt and unfinished ledger work. A legacy checkpoint vector alone cannot supply this evidence because an ordinary grant and an owed Mark grant have the same projection.
- maps-to: X.20, X.22, X9-E, CoordinatorTrimHomeReports, TrimRequiresDurableHomeSettlement, trim-waits-home-settled
- mutation-controls: TrimOnTerminalsAlone, use a report at the transaction version, ignore pending debt, skip an unsettled holder
### R114 mixed-global Xact

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/multi/home/global.rs, rust/crates/shard/src/multi/xacts.rs, rust/crates/shard/src/multi/writer/cross_attempt.rs, rust/crates/shard/src/owner/{writer/cross.rs,reads/exact.rs}, spec/{shard,transaction}.allium
- obligation: A Home Xact commits the global, receipt and every placed effect at the same logical version or none. Prove a later owner grant follows the fold, including after Home failover or copy recovery, and a restore or birth at a smaller cut cannot acquire the activation.
- maps-to: NOTE-rev3 §4.2, GX1, GX2-A, SHARD-v2 §1 A20 and §4 X1–X10, global-xact-atomic and global-xact-gate.
- mutation-controls: allow a global without the Home plan, omit an idle owner's share, treat a durable but unfolded copy as applied, order the share by its physical frame, and commit before a lower decision.

## Placed Stage binding park and custodian install

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/tx/src/transact/decide/anchors.rs` (`require_stage_bindings_open`), `rust/crates/shard/src/owner/writer/cross.rs` (`check_stage_custodian`, `decide_router_cross`), `rust/crates/shard/src/multi/writer/cross_attempt.rs`, `verification/rtdb/RTDB/Multi/CrossSettle.lean`, `verification/rtdb/RTDB/Writer/Window.lean`
- obligation: attachment and directory install judge the same sealed proposals using authenticated anchor prefixes at their respective predecessors. Freeze settles the attempt without a directory edit and the caller can retry from a new predecessor. Only the custodian's copy installs the edit, over the ordered predecessor root and within its lease. X8 and one failover bound the internal park without deciding a closure.
- maps-to: `spec/shard.allium` placed Stage and X8, `spec/erasure.allium` staged ordered bindings, SHARD-v2 §4 X2–X8 and §5.1 K2, K3 and K9.
- mutation-controls: skip install's anchor judgment, filter away the old-root compare, install on every participant, report BindingClosed from a frozen path, omit the X8 deadline.

## R87 X.23 legacy checkpoint debt opening

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/format/src/log_record.rs, rust/crates/shard/src/multi/xacts/cutover.rs, spec/shard.allium, verification/tla/XactCutoverDebt.tla
- obligation: Prove that a successful preflight over a legacy checkpoint with a Mark starts with an actual retained full Home Mark and covers the checkpoint through the installed end. Refuse an ambiguous projected vector, and keep independently recovered ledger debt even when a full Mark supersedes earlier Mark debt.
- maps-to: R87 X.20 and X.23, LegacyXactCheckpointDebt, CutoverRequiresCheckpointDebtOpening, cutover-refuses-orphan-mark-debt
- mutation-controls: TrustLegacyProjection, omit the full Mark requirement, drop the covering suffix, ignore Control Marks, drop recovered Mark debt, retain stale debt after a full Mark.
- shell classifications: MOVED — cutover-refuses-orphan-mark-debt now opens actual retained Home Marks before ruling on prior debt. LOST — none.

## R87 X1-D holder append admission

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/multi/xacts/held.rs, spec/shard.allium, verification/tla/XactHoldAdmission.tla
- obligation: Prove that only the exact durable Held acknowledges a hold and that it can acknowledge across holder epochs under current Home. A decided offer releases slots only when its matching Held never began. Original-epoch Held and terminal append plans use their granted versions and timestamps. Bind the plan to settled appends and coalescing during activation.
- maps-to: R87 X.2 steps 3 and 7, X1-D, XT-TIME, HolderAppendAdmission, xact-holder-append-plan
- mutation-controls: OldHomeAccepts, AckBeforeHeld, OldSeatAppends, ReleaseStarted, move the Held or terminal to another version or time, allow terminal planning under a different holder epoch or matching an unrelated Held.
- shell classifications: MOVED — none. LOST — none.

## R106 bulk ledger admission

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/ledger/{bulk,erase_ledger,retirement}.rs`, `rust/crates/fold-core/src/erasure/mask.rs`, `rust/crates/shard/src/multi/writer/fold_set.rs`
- obligation: a marked bulk entry masks all of its digest pages including held exclusions across log rewinds, refuses later attachments, and remains live under ordinary retirement.
- maps-to: `spec/erasure.allium` family read, BK1 and BK2, SHARD-v2 R52 and K2/K3.
- mutation-controls: advance before publishing page keys, omit the bulk set at the marker check, skip held units in admission, and retire against the empty ordinary unit list.

## R74 signed receipt carriage at merge

- status: todo
- files: rust/crates/fold-persisted/src/{head.rs,history/address_history.rs,sections/addresses.rs}, spec/shard.allium
- obligation: Extend masked readmission with the signed receipt stock. Composition preserves the receiver's receipts and exactly the retained giver receipts for moved cells, joins identical copies, and refuses conflicting copies. Reopen preserves the original decision and receipt order even above the receiver's last transaction.
- maps-to: SHARD-v2 R60 P1 §3, R61, R74, RTDB.Repr.Catalog.Readmit.Masked, keyed-merge-carriage.
- mutation-controls: skip readmission, take another cell or a receipt at or above Place or below the floor, overwrite a share, silently accept conflicting copies, reopen a receipt beyond the placement line.

## R74 fixed fan-out and Program publication

- status: implementation mounts written, owner verification owed
- files: `spec/{read,transaction,writer,history,control-plane,shard}.allium`, `verification/rtdb/shells/{keyed-changes,placed-reaction-lane,fired-row-dues}.json`, `verification/rtdb/SHELL-LAWS.md`
- obligation: A selected Publish opens and compares its layout witness against the authenticated ordered predecessor, then commits the Program and any layout edit at one version.
  The layout tiles the entire hash domain, and every count change preserves the exclusive frontier pointwise.
  Immutable declared keys preserve receipt routing through every predecessor slice.
  A guarded settlement checks the current generation, revision and pending UUID in the reservation that makes its effects visible.
  Each superseded wake conserves unconsumed per-window debt under the winning head CAS, including when a timer, reporter or append reply is lost.
  Restore reopens the selected progress at the marker generation, and a fork begins at its own boundary and inherits the selected count.
- maps-to: `RTDB.Read.Changes`, R74 `keyed-changes`, `placed-reaction-lane`, `fired-row-dues`, and the Bijection repin's `ConcurrentServing` and exact delivery laws.
- mutation-controls: trust an unauthenticated or stale layout, move one frontier during a count change, accept placement with inherited count above one, compare an incomplete valid-time image, consume on CheckFiring, settle a superseded UUID, seek only the globally newest receipt, lose the fired-index continuation, forget to pre-arm a successor, or reuse the parent's generation at child birth.

## R74 certified historical routing

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/multi/reads/{keyed,certificate}.rs, spec/shard.allium
- obligation: The R62 enrollment covers the oldest constituent and no source can retire this cut during projection. The R79 Mark authenticates a complete placement run at the lower cut and through the common frontier. A receipt is delivered once under its original marker authorization and from its origin or the adopted carrier.
- maps-to: R62, R74, R79 §3.3, R87 §2.5 and R90, keyed-certified-history.
- mutation-controls: cover only the newer cursor, certify the page instead of the pin, omit a placement opening, ignore the signed original owner, allow an unadopted carrier.

### R87 E.14 placement arm before lane rest

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{sharded.rs,sharded/topology_control.rs,home/drains.rs,home/drains/tickets.rs}`, `verification/tla/ShardEraseTurnFIFO.tla`.
- obligation: Extend the FIFO model with the local lane boundary and a versionless topology admission that persists across handoff records.
  Requested local moves leave lanes available, including for a parked predecessor.
  Only admission permits rest, and dropping the admitted request releases its position once any armed version has settled.
- maps-to: NOTE-final §2.10-E E5, E11 and E.14, `split-arms-before-rest`, and `spec/shard.allium`.
- mutation-controls: rest before asking, rest while waiting, grant over an older parked ticket, or lose the position between stream preparation and Place.

### R87 X.24 unmarked open admission

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/xacts/cutover.rs`, `verification/tla/XactCutoverOpen.tla`
- obligation: Every unmarked placed opener checks its retained Home and owner prefixes before exposure. A sealed or read-only opener proceeds on a clean result alone. A first writable opener publishes the marker before its first other frame. Bind the admission result to the production opener and marker append when X.19 activates.
- maps-to: R87 X.11 and X.24, `XactCutoverOpen`, `cutover-scan-gates-every-unmarked-open`
- mutation-controls: SkipReadScan, RequireReaderMarker, WriteFromReader, ignore a rejected retained scan.
- shell classifications: MOVED — none. LOST — none.

## R100 scoped erase publisher ownership

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/history/shard_placement.rs`, `rust/crates/fold-persisted/src/ledger/{bulk,erase_ledger}.rs`, `rust/crates/shard/src/multi/sharded.rs`, `rust/crates/writer/src/multi/erasure/scoped.rs`
- obligation: the common mark reaches a scoped erase after the complete set has been published for each historical anchor owner, independent of later placement changes; a lookup using a held anchor row opens only its publisher's page and uses its captured mark.
- maps-to: `spec/erasure.allium` R100, K7/K8 and the partition lookup subset of PL1/LF1.
- mutation-controls: use today's anchor owner, publish one partition, rename the old address, ignore the captured mark, or fold the whole partition during a per-unit lookup.

### R87 X.20 scoped ledger debt at cutover

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/{format/src/log_record.rs,shard/src/multi/xacts/cutover.rs}`, `verification/tla/ScopedXactCutoverDebt.tla`
- obligation: The first-open scan joins independent scoped ledger debt with Mark debt. It seeds the scoped set at the exact Home checkpoint, folds the retained physical suffix, and discharges only the scoped grants a durable masking boundary passed. Unknown suffix coverage or a missing coordinator decision for surviving debt prevents admission.
- maps-to: R87 X.20, X.23, `LegacyScopedXactDebt`, `cutover-refuses-orphan-mark-debt`, `cutover-scoped-ledger-debt`
- mutation-controls: IgnoreCheckpoint, IgnoreSuffix, ReplayCovered, SkipMissingSuffix, ignore the durable masking boundary.
- shell classifications: MOVED — cutover-refuses-orphan-mark-debt extends its physical preflight to reconstruct the scoped ledger source. LOST — none.

### R112 RX1 routed owner feeds

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/adapter-server/src/cell/heads/route/owner_feed.rs`, `rust/crates/adapter-server/src/data/service.rs`, `rust/crates/cell/src/head_access.rs`, `rust/crates/shard/src/multi/reads/certificate.rs`, `rust/crates/history/src/certificate.rs`.
- obligation: Every released owner page is scoped by the caller's proved key, the logical database's route and birth grant, the local installed owner head, and the same locally witnessed named hold when requested.
  A same-version continuation can finish only the remainder of an admitted positioned commit and cannot skip a placement or tenancy boundary.
- maps-to: R112 RX1 and SR1, R87 C.1 OP1–OP6 and R76.
- mutation-controls: `owner-feed-routed` rejects omitted route checks, forwarded pin state, skipped pins on owner stream ids, owner-id coverage and unkeyed interest admission.

### R87 X.11 physical owner roster at cutover

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/xacts/cutover.rs`, `verification/tla/XactCutoverRoster.tla`
- obligation: Open the Home placement at the selected authenticated prefix and read the matching physical database for every installed owner, including a Place without its Stream. Retired and merged logs are read until their disposal has settled. The caller must certify disposal after all copies settle, and only the writable path fences the roster before publishing its checked marker.
- maps-to: R87 X.11, X.24, `XactCutoverRoster`, `cutover-owner-roster`
- mutation-controls: AllowWrongDatabase, SkipPlacedBeforeStream, SkipRetired, SkipDisposedCurrent, bypass the roster check.
- shell classifications: MOVED — none. LOST — none.

### R87 X7′ authenticated decision slot

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/xacts/evidence.rs`, `verification/tla/XactAuthenticatedDecisionSlot.tla`
- obligation: Data frames on a remote owner's line open the placement epoch from the signed coordinates. Home data opens its writer epoch. An observed trim through v+1 classifies the slot as trimmed. Only the exact coordinator decision frame supplies a present decision.
- maps-to: X7′, X.17, X.25, AuthenticatedDecisionSlot, xact-authenticated-decision-slot
- mutation-controls: IgnoreTrim, UseOtherStream, UseOtherEpoch, substitute LSN for version.
- shell classifications: MOVED — none. LOST — none.

### R87 X.19 Home as a holder during coordinator failover

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{home.rs,home/appender.rs,remote/topology.rs,remote/seated.rs,xacts/evidence.rs}`
- obligation: Resolve the dependency cycle before activating Held. A remote coordinator dies after Home has appended Held. The existing logical epoch fence is a Home data Place. It waits behind Home's reserved terminal under V1-H, but the coordinator successor needs the logical fence to register and write its initial Void run. The physical takeover alone leaves an unended run, which X.21 requires the holder to keep waiting on. Prove progress without allowing the Place to overtake the held terminal or classifying the physical fence or an empty run as Void.
- maps-to: R87 X.2 steps 6 and 9, X.3, X.17, X.19, X.21, V1-H, V9, CR9 and `EveryHeldResolves`
- mutation-controls: publish the data Place over Home's terminal, accept an unregistered epoch, or decide from an unended Void run.
- X.25 activation needs durable exclusion of CR9 for the fenced placement epoch before Home resolves absence. The production failover takes a Keeper seat before the Place, while seated startup and unknown-append recovery can still take a fresh Keeper seat and register it in the old placement epoch. Model a coordinator decision retry through that race and Home failure after its terminal but before the Place.

### R87 XT-TIME on a Keeper takeover under the same placement epoch

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{xacts/held.rs,own/own_db.rs,remote/seated.rs,sharded.rs}`
- obligation: Bind grant identity across the distinction between Keeper append authority and placed-owner epoch. The production reopen paths can take a new Keeper seat under the same placement epoch. A process restart there loses its old offer, and the recovered Held supplies a terminal version but no terminal timestamp. The original slot may be used only with its original granted time and valid authority. A successor slot requires proof the old slot cannot still be written. The same check must preserve an in-place SL′ reseal's original slot.
- maps-to: R87 X.2 steps 3 and 7, X.4, X.5, X.17, X.19 and XT-TIME
- mutation-controls: use a new timestamp at the original version, allocate a new version while the old slot is owned, or treat an in-place reseal as a lost slot.

### R87 XT-TIME placed data headers

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/tx/src/log_entry.rs`, `verification/tla/XactTerminalHeader.tla`
- obligation: Encode an explicit reserved time only for a Held or its terminal on placed data. The terminal must be above the coordinator decision. The replay opener keeps existing untimed copies readable and authenticates a timed copy above v+1.
- maps-to: XT-TIME, X4″, PO-1, TimedHolderDataFrame, timed-holder-data-frames
- mutation-controls: AllowControl, AllowEarly, ForgetTime.
- shell classifications: MOVED — control-header-time-cross-stream now binds the ordinary encoding branch. LOST — none.

### R87 X.25 durable terminal coordinates

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/format/src/log_record/{shard.rs,wire/shard.rs}`, `rust/crates/shard/src/multi/xacts/held.rs`, `verification/tla/XactTerminalReopen.tla`
- obligation: Preserve the original reserved terminal version and signed time through Held encoding and owner recovery. In the authenticated placement epoch of Held the original slot stays live across Keeper takeover and in-place reseal. An absent time refuses the opening.
- maps-to: X.25, X4″, XT-TIME, HolderTerminalAfterReopen, terminal-at-slot-after-same-epoch-takeover
- mutation-controls: FreshSlot, ForgetTime, AcceptMissingTime.
- shell classifications: MOVED — xact-holder-append-plan and recovered-xact-hold now bind the reserved coordinates through the durable Held. LOST — none.

## R104 placed retained-root admission

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/{catalog_flush.rs,multi/{registered_roots.rs,fork.rs,loss/home_loss/successor.rs,own/own_db.rs,sharded/restore.rs,sharded/loss.rs}}`, `rust/crates/fold-persisted/src/durable_roots/retained.rs`, `rust/crates/tx/src/replay.rs`, `spec/shard.allium`.
- obligation: Every installable placed predecessor is the registered Home catalog or one of its exact owner listings. Prove that a publication or keeper-checkpoint retry preserves the prior recovery basis until the replacement exists, that a pin keeps every selected listing in K11's walk, and that recovery uses the committed checkpoint position while the catalog address remains the beacon. D′ must cover the survivor's registered trim frontier before replay and use the exact restored or replayed owner state for its birth.
- maps-to: scale limits rev 3 §7.1 R104 RC-K11 G1/G2, SHARD-v2 §1 and R60 §2 H1–H5, §4 A2, P1 §4, R87 X0 CUT-T, `placed-registered-roots`.
- mutation-controls: select a root from a storage listing; skip matching the owner database or catalog digest; publish a Home root or trim an owner before registering; admit a restore whose physical predecessor differs; reopen an unregistered replacement during successor deadline composition.

## Custody tenancy owner routing

- status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/fold-persisted/src/snapshot/snapshot.rs`, `rust/crates/tx/src/typed/{placer,spread}.rs`, `rust/crates/tx/src/publication.rs`, `spec/shard.allium`.
- obligation: Submit reach, Stage scope and protected attachments agree with the qualified Place cell at the deciding cut, and explicit guard places use the same family prefix.
- maps-to: custody tenancy §A.1 SL1, §R5.2 SL2′, SHARD-v2 §4 X1–X2.
- mutation-controls: Omit the namespace from Submit reach, attach a staged unit at an ordinary row coordinate, or ignore the exact part scope.

## Custody tenancy claim and lineage judgement

- status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/typed/src/{fence/authority,tenancy}.rs`, `rust/crates/fold-persisted/src/history/tenancy.rs`, `spec/shard.allium`.
- obligation: The exact issued lineage must satisfy both current-cell equality and the ordered stamp floor before CAS, and an owner's claim and write judgement can use only its exact family and predecessor edition.
- maps-to: custody tenancy §A.3 SP9″, §A.5 SP5′–SP6′, §R5.2 SL2′, R84 D1 and P1.
- mutation-controls: Omit D1, compare only its generation, ignore a writing table's namespace, or omit the supplied claims.

### Custody tenancy drain-time flushing

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: rust/crates/shard/src/multi/home/drains.rs, rust/crates/shard/src/multi/sharded/colocation.rs, rust/crates/shard/src/multi/writer/adoption.rs, rust/crates/shard/src/multi/remote/seated.rs, spec/shard.allium
- obligation: The A20-P drain stabilizes every giver prefix before Home selects its durable roots. Exactly one receiver append commits the matched manifest, and restart or re-seat composes it without replaying transactions or changing the receiver's unrelated cells. Prove the by-reference objects remain reachable between flushing, adoption and receiver checkpointing. The receiving register must take every moved family seat and vacancy at the Place without changing its tenure or affecting other families. Show that a checkpoint with the pending Place cannot release fresh reads or deadline holders before its durable adoption.
- maps-to: custody tenancy §R5.3 SP4″ and §R5.5, SHARD-v2 §1 A20 and §4 X2.
- R60 P1 and R63 still require ordinary adoption, including the Home-inclusive deadline-holder rule.
- mutation-controls: authorize a Place before a giver's root covers the drain, emit one Adopted per giver, grant a receiver write before its adoption, or trim the only root protecting a pending handoff, or omit a moved tenancy share.

## Custody tenancy co-location

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: `rust/crates/shard/src/multi/home/{colocation,drains}.rs`, `rust/crates/shard/src/multi/topology/handoff.rs`, `rust/crates/fold-persisted/src/history/{shard_placement,tenancy}.rs`, `spec/shard.allium`.
- obligation: Maximal strict-overlap components contain every seated span whose interior their hull touches, and their closing Place cannot cut one.
  Under fair drain service, close each straddle within TENANCY_COLOCATE_ROUNDS completed passes while its component and available target remain stable.
  A retiling, restore, owner change or fence invalidates a stale plan before grant.
  The predecessor givers partition the exact moved mask, including cells Home gives, and a single-giver copy cannot acknowledge another giver's cells.
- maps-to: NOTE-rev3 §R5.3 and §R5.4, SP4″.
- mutation-controls: Omit the Place, select the owner holding the fewest cells, plan one span instead of its component, include an unseated span, ignore changed giver partitions, adopt multiple givers through a single-giver copy, omit the post-drain recheck, or persist the intent.

### R106 fenced append point admission

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/ledger/{bulk,erase_ledger}.rs`, `rust/crates/shard/src/owner/home/log.rs`
- obligation: The fenced append's digest-batch decision agrees with the full family closure at the same captured publication boundary. A candidate page is opened at most once per batch, and an exclusion affects resolution only.
- maps-to: R106 BK1, SHARD-v2 §5.1 K3 and K9, `bulk-mask-refuses-write`.
- mutation-controls: skip the point check or treat a filter hit as exact membership.

### R106 placed restore mask fold

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/writer/adoption.rs`, `rust/crates/shard/src/owner/writer.rs`
- obligation: An owner acknowledges a Restored global only after refreshing its decision mask at a fresh checked ledger boundary. A log rewind does not change the durable ledger entry.
- maps-to: R106 BK1, SHARD-v2 §5.1 K3 and R60 §4, `bulk-mask-before-unfence`.
- mutation-controls: skip the refresh when applying Restored.

### R106 bulk purge selector separation

- status: todo
- files: `rust/crates/fold-persisted/src/ledger/erase_ledger.rs`, `rust/crates/erasure/src/passes/erasure{.rs,/audit.rs}`, `rust/crates/database/src/adapter.rs`
- obligation: Ordinary purge progress, archival and retirement cannot derive empty-selector evidence from a bulk entry, and the pass still handles later per-unit erases.
- maps-to: R106 BK2, SHARD-v2 §5.1 K11, `bulk-retire-after-resolution`.
- mutation-controls: treat the bulk entry as an ordinary empty unit selector or issue a receipt without page evidence.

### SHARD Part B coordinated binding refusal evidence

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/typed/src/judge.rs`, `rust/crates/shard/src/multi/{writer/cross_attempt.rs,sharded/publication.rs}`
- obligation: Preserve the selected carrier's index and exact submitted reference from ordered conflict or closure through the coordinated refusal and its reply. The refusal returns before staged retirement, leaving the parts and their payloads held.
- maps-to: SHARD-v2 §4 X3, Part B UB8, `binding-cross-owner`.
- mutation-controls: replace the index or echoed reference, erase the typed refusal at the coordinator, omit either refusal from the early return, or run staged retirement before returning the refusal.

### Home masking mark and closure admission

- Status: verification owed after K11 E3's removal of the per-publisher mark.
- Files: `rust/crates/fold-persisted/src/ledger/{erase_ledger,masking_mark}.rs`.
- Obligation: Acknowledgement follows exact key publication and readback of the monotone Home mark. A fresh closure query visits only the committed prefix and checks exact ordinary unit digests or authenticated candidate bulk pages. A retired or malformed format cannot supply a mark or a negative answer.
- Source laws: `placed-erase-receipt`, `ledger-partition-follows-place` and `lazy-mask-per-unit`.
- Mutation controls: Skip key publication, replace the observed mark with the supplied mark, or ignore a matching bulk page.

### R100 scoped publisher point admission

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/ledger/erase_ledger.rs`, `rust/crates/shard/src/owner/home/log.rs`
- obligation: A fenced append's point query is equivalent to membership in the captured scoped closure. The selected publisher contains the full unit set and a missing candidate page fails closed.
- maps-to: R100 LF1 and X18′, SHARD-v2 §5.1 K7–K9, `lazy-mask-per-unit`.
- mutation-controls: use the ordinary unit list instead of the selected publisher's verified digest page.

### R112 owner relay target capability

- status: todo
- files: `rust/crates/adapter-server/src/{data/service.rs,cell/heads/route/owner_feed.rs}`
- obligation: Extend RX1 with agreement between advertisement and feature admission at a Data target, and prove that both routed feed verbs perform the owner checks before delivery.
- maps-to: SHARD-v2 §3, R112 RX1, `owner-feed-routed`.
- mutation-controls: advertise on an unassembled target, ignore the missing archive reader, or bypass the target's feature check.

### R100 moving anchor point lookup

- status: todo
- files: `rust/crates/fold-persisted/src/ledger/erase_ledger.rs`
- obligation: Look up a closed anchor solely at the owner of its cell at the issuer's placement read mark, then open a marked publisher of the historical closure. A split or merge can change the lookup owner without changing the publisher.
- maps-to: R100 PL1/LF1, SHARD-v2 §5.1 K7 and K13, `lazy-mask-per-unit`.
- mutation-controls: route the anchor lookup before the placement read mark or use its current owner as the historical publisher.

### R103 delivered window and invalidation evidence

- status: todo
- files: `rust/crates/database/src/{serving.rs,read_capture.rs,feeds/adapter_changes.rs}`, `rust/crates/adapter-server/src/protocol/pages.rs`
- obligation: The delivered page includes the maximum of the qualifying owner registers at that cut, including an admitted carrier of retired history from the covered tenure. An invalidation joins the registers and admitted masks from its judging pin.
- maps-to: SHARD-v2 §3 and §4 X10, R103 CO-EDEP and CO-CARRY, `owner-edep` and `placed-feed-edep`.
- mutation-controls: include a future tenure, keep only the first owner, drop the carried tenure, or omit a selected owner's admitted mask.

### R103 registry discovery refusal evidence

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/owner/reads/pinned.rs`, `rust/crates/typed/src/read/work.rs`, `rust/crates/adapter-server/src/protocol/{status,verbs}.rs`, `spec/{read,shard}.allium`.
- obligation: Each registry section open is preceded by an observation of that owner's retained register at the pinned cut joined with its admitted mask.
  Every refusal propagates the examined registry owner identities and dependencies and their join into the read's maximum, including a refusal that stops the section open itself.
- maps-to: SHARD-v2 §3, ix-placeset, R103 CO-EDEP, `registry-discovery-edep`.
- mutation-controls: refuse without edep, supply a different owner identity, or drop the admitted mask.

### R87 X.26 replay of a pending fence

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/format/src/log_record/{shard.rs,wire.rs,wire/shard.rs}`, `rust/crates/fold-persisted/src/history/shard_placement.rs`, `rust/crates/tx/src/{log_entry,replay}.rs`, `verification/tla/XactFenceIntentReplay.tla`.
- obligation: Preserve an intent from the sealed Control header through replay and a Home checkpoint. A later registration from the barred epoch cannot introduce segment evidence. A subsequent epoch can register.
- maps-to: R87 X.26, `FenceIntentReplay`, `fence-intent-replayed-before-registration`.
- mutation-controls: Accept the intent on the data stream, drop it while projecting or reloading a checkpoint, or register a segment under the barred epoch.
- shell classifications: MOVED — owner-segments binds the additional X.26 predicate, and cutover-checked-snapshot, first-split-cell-coverage and mark-time-floor bind all branches of the placed snapshot wrapper. LOST — none.

### R87 X.26 physical fence ordering

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/{control,grants}.rs`, `verification/tla/XactFenceSealOrder.tla`.
- obligation: Start the Keeper takeover only after the control slot has durably folded the barrier for its exact owner database and epoch. Such a fold prevents old-epoch admissions to new segments and new grants. Bind the readback to the end of that takeover before allowing the placement fence.
- maps-to: R87 X.25 and X.26, `fence-intent-before-keeper-seal`.
- mutation-controls: SealFirst, AllowOldGrant, AllowOldRegistration, or read a different recovered end.
- shell classifications: MOVED — none. LOST — none.

### R87 X.6 and V1-H with a lost coordinator and Home as holder

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{sharded/loss.rs,sharded/restore.rs,home/commit.rs,home/restoring.rs,xacts/evidence.rs}`.
- obligation: Give a declared loss a progress path when the missing quorum belongs to a coordinator and Home holds an unresolved terminal for it. The versioned loss declaration and the restore checkpoint cannot pass the terminal under V1-H. X7′ has no sealed end for this loss and the hold is discharged by Restored, which is later than that checkpoint.
- maps-to: R87 CUT-C, CUT-L, X7′, X.19, V1-H, R60 L1/L6 and A2.
- mutation-controls: let a versioned declaration overtake the held slot, infer Void from absent keepers, or clear a Held before durable undo.

- R87 X.26 shell classification: MOVED — owner-page-mark now binds park admission before the fence-intent refusal and sequencer proposal. LOST — none.

### Sliced definition lowering

- status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: rust/crates/tx/src/transact/entry.rs, rust/crates/tx/src/transact/adapter_resolve.rs, rust/crates/tx/src/typed/sliced.rs
- obligation: Durable lowering binds each qualified backing definition to the selected declaration's namespace, with the same ordinal upon replay.
- maps-to: custody tenancy §R4.1 PO-1 and PO-2, §A.1 SL1
- mutation-controls: drop the namespace, bind every section qualifier to ordinal zero, or apply ordinary placement to an index of a sliced table.

### R87 X.25 exact Keeper end for Home as holder

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/control.rs`, `rust/crates/shard/src/multi/xacts/evidence.rs`, `verification/tla/XactHomeTerminalBeforeFence.tla`.
- obligation: Preserve Commit, Refuse and durable undo from the matched prefix. An absent decision supplies Void for Home only after the epoch barrier and Keeper seal. Truncation fails closed. Bind the placement fence to the terminal landing when activation calls this path.
- maps-to: R87 X.25, X.26, X7′, V1-H, `home-terminal-from-keeper-end`.
- mutation-controls: VoidBeforeSeal, VoidFromTrim, IgnoreDecision, FenceBeforeHomeTerminal, or read a mismatched physical database, epoch or end.
- shell classifications: MOVED — fence-intent-before-keeper-seal binds the extracted durable barrier and its call before takeover. LOST — none.

### Sliced posting location

- status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: rust/crates/keys/src/lineage.rs, rust/crates/typed/src/seek.rs, rust/crates/tx/src/typed/placer.rs
- obligation: Every posting of a sliced row takes the row's member cell and derives its own checked identity from its posting key.
- maps-to: custody tenancy §A.1 SL1 and SL3
- mutation-controls: use the member name as the posting key's digest input or open an ordered posting as a row key.

### SHARD-v2 §9 single-log owner cut

- status: todo
- files: `rust/crates/history/src/certificate.rs`, `rust/crates/shard/src/multi/reads/certificate.rs`, `rust/crates/adapter-api/src/evidence/certificate.rs`.
- obligation: Specialize the owner-page and pass cut judgments to one Home stream, with its Exact frame furnishing completeness at the cut and authenticating the implicit whole-keyspace tile. The resulting time witness is the signed time of that frame or an earlier timed frame of that Home. This specialization requires an unplaced frame and the Home owner.
- maps-to: SHARD-v2 §3 and §9, R79 CR5, R87 C.1 OP1–OP6, `owner-single-log`.
- mutation-controls: Refuse never-placed, advance beyond the captured Home head, accept a foreign tile, use an unsigned time or omit the pass's Exact opening.

### R87 X.27 loss floor before Keeper End

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/loss/xacts.rs`, `rust/crates/shard/src/multi/sharded/loss.rs`, `verification/tla/XactLossFloorBeforeSeal.tla`.
- obligation: Run the CUT-C and CUT-L preflight after the durable epoch barrier and before Keeper installs End Lost. Include the joined cut and verify the worst-case snap against the raised floor from known version-line time. Missing evidence leaves the head unsealed. The caller must establish the preflight barrier and obtain complete inputs before invoking storage.
- maps-to: R87 X.27, V11, CUT-C, CUT-L, RC5 and RC6.
- mutation-controls: ReadBeforeBarrier, TrustMissingTime, SkipTie, SealBeforePreflight, ignore a joined cut, ignore an unsettled Xact of a lost coordinator.
- shell classifications: MOVED — holder-lost-mid-hold binds the same lower cut and post-snap floor check through the extracted unsettled bound. LOST — none.

### R87 X.27 condemned holder slot settlement

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/xacts/held.rs`, `verification/tla/XactCondemnedSlots.tla`.
- obligation: Give the holder only its own slot release after a durable declaration condemns its Xact. A possibly landed Held settles before release. A durable Held remains read-blocking until undo even though its terminal grant no longer blocks later frames. No participant terminal or coordinator Void is emitted.
- maps-to: R87 X.27, V1-H, X4″, X6″, T1, CUT-C, L3.
- mutation-controls: ReleaseKept, ReleaseInFlight, VoidCondemned, ReadBeforeUndo or release the durable Held slot instead of the terminal.
- shell classifications: MOVED — none. LOST — none.

### Stage and Publish tenancy premises

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/tx/src/publication.rs, rust/crates/tx/src/typed/tenancy.rs, rust/crates/tx/src/transact/adapter_resolve.rs, rust/crates/shard/src/owner/writer/cross.rs
- obligation: Stage judges every possible written member at the custodian's ordered cut and commits claims in the part digest. Publish checks the retained exact claims and coverage of the selected writes at its install predecessor.
- maps-to: custody tenancy §A.5 SP5′, SHARD-v2 §4 X2
- mutation-controls: omit retained claims, judge Stage at the preparation or latest head, judge Publish against the Stage tenure, or omit coverage for a selected write.

### Ordered hosted seat mutation

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/adapter-server/src/protocol/native.rs, rust/crates/tx/src/transact/adapter_resolve.rs, rust/crates/shard/src/owner/writer/cross.rs
- obligation: Every admitted selected seat is judged against Home's predecessor and the linearizable issuer observation, travels with its selected arm, and becomes effective only when its Home decision and all affected copies are ordered.
- maps-to: custody tenancy §A.3 SP1′ and SP9″, SHARD-v2 §4 and §5 A20-P
- mutation-controls: treat the edit as validation, omit its Home or giver leg, accept a different issuer, or admit the scoped edit without its selected arm.

### R105 strict Data scan produces a verified window

- status: todo
- files: rust/crates/database/src/feeds/adapter_read/strict_scan.rs, rust/crates/database/src/serving.rs, rust/crates/fold-persisted/src/persisted/read_set.rs, rust/crates/adapter-api/src/evidence/certificate.rs, spec/read.allium and spec/shard.allium
- obligation: Show that the IID frontier fence completes every cell in its page, including empty cells, and that crossing an owner boundary preserves the committed row order.
  Prove the pool-signed query bindings cover the exact window returned with those rows, including Home alone before placement, and that a sealed continuation remembers the digest of the signed certificate under the same retained cut.
- maps-to: NOTE §8.2 R105, SHARD-v2 §9, strict-scan-producer.
- mutation-controls: Omit the window, use the requested window without completing it, split an IID cell, or remember the unsigned digest.

### A sole coordinator's tenancy frame

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/multi/xacts.rs, rust/crates/shard/src/multi/home/grants.rs, rust/crates/shard/src/owner/writer/cross.rs.
- obligation: A sole coordinator's durable terminal closes its framed grant and creates no copy obligation. A never-placed seat does not use framed grants.
- maps-to: custody tenancy §A.3, SHARD-v2 §4 X3–X5, §9.
- mutation-controls: require two owners for every grant, or leave the coordinator's own copy outstanding.

### Custody tenancy by-reference composition

- status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: rust/crates/fold-persisted/src/catalog/pages/compose.rs, rust/crates/fold-persisted/src/head.rs, spec/shard.allium
- obligation: Installing a complete disjoint partition of giver shares produces the same files, visible rows, and retained address evidence as reading the corresponding predecessor cells, and a repeated Adopted leaves the result unchanged.
- maps-to: custody tenancy §R5.5 and R60 P1 §3.
- mutation-controls: skip a giver, compose it outside its partition, settle the Place after the first giver, or admit the live giver's escrow blocks.

### R87 X.28 Z3 fixed-point floor calculation

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded/floor_cut.rs`, `rust/crates/fold-persisted/src/persisted/batch_times.rs`, `rust/crates/fold-persisted/src/persisted/read_set.rs`, `verification/tla/XactFloorFixedPoint.tla`.
- obligation: Prepare a floor at or below the requested version and below the oldest unsettled Xact, iterating the persisted time snap and undo projection to a fixed point. The batch evidence must represent actual positions, including ties on two owners and sparse owner streams. Before wiring the calculation, establish coverage of installed owners and retained merged givers and the old floor's fixed point.
- maps-to: R87 X.28 Z3, RC5-B, V11, `floor-raise-normalised-over-batch-times`, `FloorFixedPoint`, `FloorBelowOpenXact`.
- mutation-controls: IgnoreTie, IgnoreUndo, IgnoreOpenXact, IgnoreMergedGiver, use the upper bound of a gap as a recorded batch position, or stop after one normalisation pass.
- shell classifications: MOVED — none. LOST — none. The legacy preflight and its shell remain in force until the fixed-point floor is installed.

### CU0-S placed family member windows

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/multi/reads/family_member.rs, rust/crates/shard/src/multi/reads/certificate.rs, spec/shard.allium.
- obligation: Given a settled Home head and an admitted logical selection, the complete disjoint R79 tiling contributes only pages at the fixed member ceiling and only after the receiving owner admits the delegation.
  Establish failure without release when any owner or its evidence is unavailable, including across a handoff.
- maps-to: Child-only units rev 2 §1.4, R79 §3.3, SHARD-v2 §3.
- mutation-controls: Take only the first tile, use Home's newer cut, ignore an owner's refusal, or project before checking its delegation.

### R87 X.28 Z8 checked cutover floor

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/xacts/cutover/floor.rs`, `rust/crates/shard/src/multi/sharded/floor_cut.rs`, `verification/tla/XactCutoverFloor.tla`.
- obligation: After the checked marker, require durable listed roots of every named owner through the marker before raising to the least fixed point at or above the marker. Writable opens finish both before admitting a client write, read-only opens enforce the effective floor, and births require the marker roots. Prove the concrete open and D′ paths supply authenticated roots and the marker's time group before using these judgments.
- maps-to: R87 X.28 Z8, `cutover-is-a-floor`, `cutover-open-finishes-after-crash`, `reader-refuses-below-cutover-floor`, `dprime-after-cutover-reads-kinded-only`.
- mutation-controls: IgnoreRoots, IgnoreFloor, ReadBelowMinimum, DPrimeBeforeRoots, RaiseBeforeRoots, IgnorePin or treat a logically covering idle owner root as listed at the marker.
- shell classifications: MOVED — floor-raise-normalised-over-batch-times still checks the exact recorded coordinate through its extracted selector. LOST — none.

### Custody tenancy by-reference adoption records

- status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: rust/crates/format/src/log_record/wire/shard.rs, rust/crates/fold-persisted/src/history/shard_placement.rs, rust/crates/tx/src/replay.rs
- obligation: A closing Place binds exactly its predecessor owner partitions. A checkpoint keeps the whole manifest pending and replay accepts a by-reference Adopted only for that manifest on its receiver.
- maps-to: custody tenancy §R5.5; PO-1 and PO-2.
- mutation-controls: omit a giver, accept the latest instead of the bound root, remove the checkpoint evidence, or replay a giver's transactions.

### R87 X.28 Z8 cutover marker coordinate

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/format/src/log_record/`, `rust/crates/tx/src/log_entry.rs`, `rust/crates/tx/src/replay.rs`, `rust/crates/fold-persisted/src/history/shard_placement.rs`, `verification/tla/XactCutoverMarker.tla`.
- obligation: The checked marker folds after Prepare only from an authenticated Home data frame carrying the same committed time. The checkpoint preserves the immutable positive marker version and time with or without a fence intent, using the existing placed-only family identities. A prepared Home before its first Place is still logically eligible even if its own frame header has no placed flag. No writer emits the marker in this commit.
- maps-to: R87 X.11, X.24, X.28 Z8, PO-1, `cutover-marker-home-data`, `cutover-checked-snapshot`, `cutover-scan-gates-every-unmarked-open`.
- mutation-controls: BeforePrepare, FromControl, IgnoreTime, MoveMarker, strip the time from the checkpoint, or let a reader propose the marker.
- shell classifications: MOVED — cutover-checked-snapshot and cutover-scan-gates-every-unmarked-open bind the marker's authenticated coordinate instead of a Boolean. The adoption, first-split coverage and Mark time floor shells follow the same checkpoint encoding. LOST — none.

### R96 idle owner time floor

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/mark.rs`, `rust/crates/shard/src/multi/home/control.rs`, `rust/crates/shard/src/multi/own/own_db.rs`, `rust/crates/shard/src/multi/reads/certificate.rs`, `rust/crates/adapter-api/src/evidence/certificate.rs`, `spec/shard.allium`, `verification/tla/ControlMarkHeader.tla`.
- obligation: Extend HC3′ with a live registration and a quiet, idle owner.
  Under advancing keeper lower bounds and fair Control appends, a versionless Mark must eventually raise time at the same certified cut.
  Its time must be the maximum of the existing line floor and the witnessed lower bound and constrain every subsequent grant, including across Home failover.
  An empty page may use the higher Mark time only for the Mark's own cut and a sealed owner with no uncovered grant.
  A never-placed database emits no periodic Mark.
- maps-to: R87 §2.3 R96, C.1 HC3′ and OP4, SHARD-v2 §3, §6 and §9, `owner-idle-time-floor`.
- mutation-controls: No Mark while idle, use the keeper upper bound, take the earliest matching seal, or raise time at an uncovered owner.

### R87 X.28 Z3 fixed-floor loss preflight

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/loss/xacts.rs`, `verification/tla/XactLossFloorBeforeSeal.tla`.
- obligation: Given a fixed retained floor established at Z8 or Z3 and complete CUT-L/CUT-C inputs, the preflight permits equality with the floor and refuses an earlier candidate or joined time before the seal. Show normalisation cannot take an allowed bound below the fixed floor even when the resumed Home cannot read a lost owner's tied batch times. The loss writer still has to establish the ordered premises before calling this calculation.
- maps-to: R87 X.28 Z3, X.27, RC5-B, `loss-preflight-after-home-failover`.
- mutation-controls: ReadBeforeBarrier, SealBeforePreflight, SkipFixedPoint, IgnoreOpenXact, SkipFloor, SkipJoinedTime or use a strict comparison at the fixed point.
- shell classifications: MOVED — loss-floor-tie-preflight becomes loss-preflight-after-home-failover. Its missing-time and tie checks move to the fixed-point premise per Z3. LOST — none.

### R87 X.28 Z3 merged-giver batch times

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded/retention.rs`, `rust/crates/shard/src/multi/sharded/custody.rs`, `verification/tla/XactFloorFixedPoint.tla`.
- obligation: Preserve access to each giver's batch times in the floor search interval by keeping its retained database after its post-cutover merge until the floor reaches the merge. The existing P2′ requirements still apply. The gatherer must load the retained prefix from each such database.
- maps-to: R87 X.28 Z3-m1, SHARD-v2 R60 P1 P2′, `retain-giver-batch-times-before-floor`.
- mutation-controls: DisposeBeforeFloor, gate at the listed root frontier, or drop the P2′ checks.
- shell classifications: MOVED — r60-dprime still requires P2′ before disposal alongside the floor gate. LOST — none.

### Recovery boundary R57 point footprint

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/typed/src/read.rs, rust/crates/database/src/feeds/adapter_read.rs, rust/crates/shard/src/owner/reads/{fresh,pinned}.rs, rust/crates/shard/src/multi/reads/certificate.rs, rust/crates/history/src/certificate.rs
- obligation: Extend R79 completeness to selections of R57 single cells, with exactly Home and the point owners and without dependence on a sibling's sealed frames or seat.
- maps-to: recovery boundary §1 RF1–RF5, SHARD-v2 §3, R57, R79, and the N = 1 bytes oracle.
- mutation-controls: whole-place binding, whole-place pin, Exact anchor dependency, altered cell windows or row keys, cell-scoped Count, acceptance of an anchor, and acceptance of a mismatched fired owner.

### R87 X.28 Z7 placement waits

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/drains.rs`, `rust/crates/shard/src/multi/home/drains/tickets.rs`, `rust/crates/shard/src/multi/xacts.rs`, `verification/tla/XactPlacementDrain.tla`.
- obligation: Bound FIFO admission and each versionless placement drain by the detection interval while the operation owns the mutable runtime. Timeout reports the blocking party and drops the ticket without taking a version. An allocated Place retains its ordinary durably settled arm. Extend the binding to the bounded fork and park settles in Z1.
- maps-to: R87 X.28 Z7, A20-P, R60 M2, E.13, `merge-drain-yields-to-fence`.
- mutation-controls: WaitWithoutBound, KeepTicket, AllocateBeforeDrain, skip the co-location deadline or let an earlier unrelated erase ticket block.
- shell classifications: MOVED — E.13's preceding-ticket predicate now identifies the first intersecting coordinator for the refusal. LOST — none.

### R87 X.28 Z8 D′ replay roots

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/loss/home_loss/successor.rs`, `rust/crates/shard/src/multi/xacts/cutover/floor.rs`, `verification/tla/XactCutoverFloor.tla`.
- obligation: A checked placement at the lost head cannot reuse a root from a different owner database with the same shard number or a root below the marker. Check the lost Home frontier and checkpoint's exact roster before taking the survivors over, and check each selected replay base before reading its records, including givers merged after the cut.
- maps-to: R87 X.28 Z8, SHARD-v2 R60 H2, `dprime-after-cutover-reads-kinded-only`.
- mutation-controls: DPrimeBeforeRoots, DPrimeForeignRoot, skip the selected base or move either check after replay.
- shell classifications: MOVED — the existing D′ root prerequisite also checks the production call sites. LOST — none.

### R87 X.28 Z1 settle restore and rewind before rest

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded/restore.rs`, `rust/crates/shard/src/multi/home/restoring.rs`, `verification/tla/XactLossOrder.tla`.
- obligation: Grant intake pauses and waiting askers wake before keyed settlement. Home and the independent owners can discharge granted work while their lanes run. Rest only follows settlement; a refused settle leaves the pause without halting the lane that could make progress. Add loss, fork and park schedules when their runtime order is wired.
- maps-to: R87 X.28 Z1, Z7, SHARD-v2 R60 A1, A2, M1, `restore-settles-holders-before-rest`.
- mutation-controls: RestBeforeSettle, forget Home's grants, leave the lanes at rest during settlement, or leave blocked grants asleep.
- shell classifications: MOVED — shard-restore-in-place binds the existing keyed answer and pause on both sides of the lane transition. LOST — none.

### Recovery boundary first placement junction

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/history/src/certificate.rs, rust/crates/adapter-api/src/evidence/certificate.rs, rust/crates/shard/src/multi/reads/certificate.rs
- obligation: Show that the Home single-log prefix and the adjacent first Place certificate refine one authenticated reader line, also across an earlier in-place restore.
  Prove the single-log watermark prevents crossing the first Place with the unplaced frame at that version.
- maps-to: recovery boundary §2 MB1–MB7, SHARD-v2 §2 and §9, R79, R112 SF1, and the N = 1 bytes oracle.
- mutation-controls: late single-log admission, omitted watermark, advisory placement hint, a later handoff, an undone predecessor, blanket historical refusal, ALL-only scope, an early Stream boundary, and a single-log page crossing the first Place.

### R87 X.28 Z4 survivor registration before loss preflight

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/failover.rs`, `verification/tla/XactLossFloorBeforeSeal.tla`.
- obligation: The loss-specific round requires every survivor's registration. Only an owner named for loss with a durable intent against its current epoch is exempt. The general grant barrier still waits for every owner. Connect the wait to CUT-C and check that registration exposes the settled holder report before removing a survivor.
- maps-to: R87 X.28 Z4, X.26, X.5, V9′, `loss-preflight-waits-survivor-registration`.
- mutation-controls: ReadBeforeSurvivor, excuse an owner outside this loss, excuse a lost owner before its barrier or relax the full grant barrier.
- shell classifications: MOVED — none. LOST — none.

### R87 X.28 Z5 serialize the dead-holder mark with the acknowledgement

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/control.rs`, `rust/crates/shard/src/multi/home.rs`, `rust/crates/shard/src/multi/xacts.rs`, `verification/tla/XactHoldDead.tla`.
- obligation: If the acknowledgement lands before FenceIntent, the holder is still acknowledged. If FenceIntent folds first, a late acknowledgement fails and both readiness and admission deny the coordinator commit authority. Show the decision wakes even during the peer read when the exact holder protocol is enabled.
- maps-to: R87 X.28 Z5, X.26, X1-D, `lost-holder-unacked-coordinator-refuses`.
- mutation-controls: AcceptLate, KillAcknowledged, GrantDeadCommit, mark before durability or wait on the dead holder.
- shell classifications: MOVED — xact-ledger binds acknowledgement of live participants to the typed result. LOST — none.

### Single-log tenancy root

- status: GONE BY DESIGN (Bijection audit-16 stage 2 / C9, RTDB owner delegation 2026-12-12)
- files: rust/crates/history/src/frame_header.rs, rust/crates/history/src/certificate.rs, rust/crates/fold-persisted/src/history/tenancy.rs, rust/crates/tx/src/log_entry.rs, rust/crates/writer/src/record_protection.rs, rust/crates/writer/src/multi/writer/append.rs, rust/crates/writer/src/multi/restore.rs, rust/crates/shard/src/multi/home/appender.rs, rust/crates/shard/src/multi/reads/certificate.rs, rust/crates/database/src/serving/tenancy_read.rs, rust/crates/adapter-api/src/evidence/tenancy.rs.
- obligation: The unplaced Home frame at every version commits exactly the nonempty family-major tree and marker after its own effect, including on restores and births.
  The cached root equals the latest register edition across edits, rewinds, checkpoint opens and inherited births.
  An append retry preserves the commitment sampled for each frame, and the first Place switches emission to the trail.
  Step 3′ accepts the same leaves and owner epochs as the placed verifier over the trivial tiling and refuses single-log evidence at or above the known first Place.
  Concatenating ReadTenancy pages at one cut covers the requested coordinate window without skipped or repeated spans, including the proved empty regions.
- maps-to: Custody tenancy §R6.2 SP7-N1, SP7′, and R79 CR5.
- R79 CR5 still requires a single-log opening below the authenticated first Place.
- mutation-controls: Omit a later nonempty commitment, use the predecessor tree on an edit, carry the old marker across restore, carry the field on a placed frame, bypass the first Place bound, set the bit for an empty tree, or bump header version.

### R87 X.28 Z11 gate covers every slot of a take

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/xacts/take.rs`, `verification/tla/XactTakeGate.tla`.
- obligation: If a global gates the coordinator or any holder, the proposal parks before asking the sequencer for any slot. A global concerning only another owner does not gate the take. Connect the proposed park to the live writer outcome and wake it after the armed global settles.
- maps-to: R87 X.28 Z11, V6′, X1-S, `xact-take-respects-global-gate`.
- mutation-controls: IgnoreHolder, ignore coordinator or allocate while returning a parked proposal.
- shell classifications: MOVED — none. LOST — none.

### R87 X.28 Z1 settle Home before park

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded.rs`, `rust/crates/shard/src/multi/home/mark.rs`, `verification/tla/XactLossOrder.tla`.
- obligation: After the merges, the Home lane keeps running until grants and Xact obligations relevant to the park Mark settle. Timeout leaves the lane running and names a blocking party. The control slot still confirms settlement after the lane halts.
- maps-to: R87 X.28 Z1 and Z7, HC2, `park-settles-home-holds`.
- mutation-controls: MarkBeforeRest, omit the running settlement round or leave its wait unbounded.
- shell classifications: MOVED — pool-due-move binds the same merge and one-stream check across the preceding settlement round. LOST — none.

### R87 X.30 Z3 report the binding floor clamp

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded/floor_cut.rs`, `rust/crates/tx/src/floor.rs`, `rust/crates/adapter-server/src/data/adapter.rs`, `verification/tla/XactFloorFixedPoint.tla`.
- obligation: Preserve the original ask. The ordinary holders, the earliest unsettled Xact and the fixed-point normaliser apply in that order. The selected clamp names the effective cut. A cap at or below the current floor succeeds without an advance. Link selection to the live floor record and the receipt seal during runtime wiring.
- maps-to: R87 X.28 Z3 RC5-B, X.30(1), `floor-receipt-names-xact-and-tie-clamps`.
- mutation-controls: ReportRequested, RefuseClamp, ignore the open cap, report the coordinator for a tie group or discard the final fixed point.
- shell classifications: MOVED — `floor-raise-normalised-over-batch-times` binds the same cap to receipt selection. LOST — none.

### R87 X.30 Z9 a transient D′ seat writes only birth copies

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/loss/home_loss/successor.rs`, `verification/tla/DPrimeCutT.tla`.
- obligation: A survivor lacking its Home-coordinated committed share can append at the fold version below its reserved terminal slot. D′ replays the birth copy and neither reports a terminal nor runs continuing Held recovery. A retry sees the birth copy in its retiring stream and does not append twice. Cover the same distinction for a survivor-coordinated commit.
- maps-to: R87 X.28 Z9, X.30(3), CUT-T, V1 and `dprime-birth-copy-is-not-a-terminal`.
- mutation-controls: UseTerminalSlot, ReportBirthCopy, recover continuing holds on a retiring stream or permit a continuing submit through TransientPort.
- shell classifications: MOVED — `dprime-cut-keeps-copy-above-cut` and `dprime-cut-at-v-keeps-coordinator-share` bind the same V1 guard and CUT-T replay through the transient seat. LOST — none.

### R87 CUT-L retain the holder in preflight debt

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/xacts.rs`, `rust/crates/shard/src/multi/loss/xacts.rs`, `verification/tla/XactLossFloorBeforeSeal.tla`.
- obligation: Preserve both endpoint identities in unsettled debt rebuilt from an owed Mark. An unavailable holder's unverified terminal bounds preflight even when its coordinator lives. A coordinator loss with any unsettled holder still gives the same CUT-C bound.
- maps-to: R87 X.6 CUT-C and CUT-L, X.27, X.28 Z3 and Z4, `holder-lost-mid-hold` and `loss-preflight-after-home-failover`.
- mutation-controls: IgnoreLostHolderDebt, use the coordinator alone, use the holder alone or omit the recovered owed entries.
- shell classifications: MOVED — `holder-lost-mid-hold` and `loss-preflight-after-home-failover` retain the former coordinator check over the richer debt. `home-mark` retains both the participant filter and the delta and full selection over the same ledger. LOST — none.

### R87 Z6 settle a loss seal from the named Keeper End

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/own/own_db.rs`, `verification/tla/XactOwnerLossSeal.tla`.
- obligation: Reconcile a lost seal reply, a moved head and an ended head only from a checked keeper loss naming the requested successor. The live fence and a different successor cannot witness this declaration. Link the checked seal to the per-owner Home declaration in X.29.
- maps-to: R87 X.28 Z6, X.29, Logkeeper API-v1 §3.2 and §5.3, `loss-seal-requires-checked-head`.
- mutation-controls: AcceptOtherSuccessor, InferFromFence, skip verification of the read head or reuse the pre-seal head for an unknown reply.
- shell classifications: MOVED — none. LOST — none.

### R87 X.30 Z2 prepare the barrier for an owner hosted on Home

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/control.rs`, `rust/crates/fold-persisted/src/history/shard_placement.rs`, `rust/crates/fold-persisted/src/history/shard_placement/mark_fold.rs`, `verification/tla/XactFenceIntentReplay.tla`.
- obligation: A placed owner hosted on Home retains its exact epoch barrier through checkpoint and resume. A retired owner no longer has a barrier. A request aimed at one physical location cannot bar an owner that moved to another. Connect the prepared call to the no-seal reopen path with X.30 Z2.
- maps-to: R87 X.26, X.30(2), Z2, `home-log-owner-fence-intent`.
- mutation-controls: LoseHomeLogIntent, omit the physical stream check, refuse every owner hosted on Home or retain the barrier after its merge.
- shell classifications: MOVED — `fence-intent-before-keeper-seal` binds the same independent target and durable write after the control target gained a Home-hosted case. LOST — none.

### R87 X.16 cutover scans independently of normal Xact conversion

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/format/src/log_record.rs`, `rust/crates/format/src/log_record/wire.rs`, `rust/crates/format/src/log_record/wire/shard.rs`, `verification/tla/XactCutoverScan.tla`.
- obligation: Preserve malformed body, kind and schema errors in the scan. Show that a well-formed legacy operation still classifies as KindAbsent when normal conversion starts requiring a kind, without creating a replayable decision.
- maps-to: R87 X.11 R3-3, X.16 and `cutover-scan-classifies-kind-absent`.
- mutation-controls: ReplayBeforeClassification, ErrorsCountAsInFlight, MissingHidesCorruption, bypass body validation or accept a foreign schema.
- shell classifications: MOVED — `cutover-scan-classifies-kind-absent` follows the same validation through the dedicated wire scan. LOST — none.

### R87 X.30 Z2 bar the old owner before quiescing or sealing

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{home.rs,home/control.rs,sharded.rs,own/own_log.rs,remote/topology.rs}`, `verification/tla/XactFenceOrder.tla`.
- obligation: Local failover persists the old epoch barrier before quiescing. An independent failover takes over the same physical database after the intent is durable. A Home-hosted reopen uses an intent before its replacement Place. An erasure witness creates no placement fence. Compose with X.26 replay and the X.25 held-end obligation once activation is live.
- maps-to: R87 X.26, X.28 Z2, X.30(2), `fail-over-writes-fence-intent-before-rest`.
- mutation-controls: RestFirst, SealFirst, ReopenWithoutIntent, BarWitness, use another epoch or install a Place without its intent.
- shell classifications: MOVED — `copied-tail`, `lost-own`, `lost-resolution`, `shard-seat` `shard-remote-run`, `home-failover`, `reader-epoch` and `x6-coordinator-read` preserve takeover, lost resolution and durable seating along the exact epoch path. LOST — none.

### R87 X.29 recover the original sealed successor

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/own/{own_log,own_db}.rs`, `verification/tla/XactOwnerLossSeal.tla`.
- obligation: Preserve the successor named by a checked physical End. A quorum takeover and ordinary terminal disposal do not witness lost data. Read failure provides no absence evidence. Bind this result to Home's per-owner recovery before seating or issuing grants.
- maps-to: R87 X.29, `loss-seal-requires-checked-head`, `ReadOnlySealedSuccessor`.
- mutation-controls: ReadFenceAsLoss, fabricate a successor or return absence instead of checking the head.
- shell classifications: MOVED — none. LOST — none.

## R74 placed firing lookup at one R79 cut

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/reads/reaction_lane.rs`, `rust/crates/shard/src/multi/reads/keyed.rs`, `rust/crates/shard/src/multi/writer/adoption.rs`, `rust/crates/shard/src/owner/home/log.rs`, `rust/crates/fold-persisted/src/row_deadlines/lanes.rs`.
- obligation: show that unchanged settled deadline heads bracketing the Mark fix the unique pending UUID, the whole returned lane and its neighbors at one certified cut, including an annex-only firing.
  Show that routing uses every active custodian, the oldest returned constituent is still held over the R74 trail, and carried partitions reach the receiver before adoption or resume after restore.
- maps-to: `spec/shard.allium` R74 receipt custody and firing lookup, `spec/control-plane.allium` LookupReactionLane, SHARD-v2 §3 V5′, R73 and R79 §3.5.
- mutation-controls: omit a certified owner, use another owner's deadline root, accept a changed head, accept a duplicated firing, discard a neighbor's work, pin at the ceiling, or leave the partition behind during handoff.

### R87 X.27 check retained history before the first irreversible loss seal

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded/loss.rs`, `verification/tla/XactLossFloorBeforeSeal.tla`.
- obligation: If the proposed bound or joined time precedes retained history, no new owner head ends and no successor is created. Carry the currently checked premises across the move to version-only preflight with survivor registration and the unsettled Xact cap.
- maps-to: R87 X.27, X.28 Z3 and Z4, R60 RC5, `SealRequiresPreflight`, `SealRespectsJoinedTime` and `shard-owner-loss`.
- mutation-controls: SealBeforePreflight, SkipFloor, SkipJoinedTime.
- shell classifications: MOVED — none. LOST — none.

### R87 X.11 construct the cutover roster before strict replay

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/format/src/log_record{.rs,/wire.rs}`, `rust/crates/tx/src/log_entry.rs`, `rust/crates/shard/src/multi/xacts/cutover.rs`, `verification/tla/XactCutoverProjection.tla`.
- obligation: Preserve the physical roster over checkpoint and suffix, including an independently placed owner whose Stream has not landed and a retired giver. The projection uses Home data and each record's authenticated version. KindAbsent still refuses open after classification and never reaches normal Xact conversion. Integrate the projected roster into read and write open paths.
- maps-to: R87 X.11, X.24, X.28 Z8, `cutover-owner-roster`, `ScansInstalledOwners` and `OnlyInstalledRoster`.
- mutation-controls: SkipSuffix, AcceptForeign, ReplayCovered, or use LSN instead of the authenticated version.
- shell classifications: MOVED — `cutover-owner-roster`, `cutover-refuses-orphan-mark-debt` and `cutover-scoped-ledger-debt` retain the physical suffix, debt and installed-end checks. LOST — none.

### CU1 placed family member POINT dispatch

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/multi/reads/family_member.rs, rust/crates/shard/src/multi/reads/certificate.rs, spec/shard.allium.
- obligation: Prove each authorized key uses the certified owner of its singleton cell at the member ceiling, including when a place is split, and that absent coverage or denied admission cannot produce a released batch.
  The reply has exactly one admitted result per original ordinal, including distinct keys sharing a cell.
- maps-to: Child-only units rev 2 §§1.4 and 2.3, CU1 AD2, R79 §3.3, SHARD-v2 §3, placed-family-member-point.
- mutation-controls: Certify a newer cut, drop one required owner, skip delegation re-admission, or return NotLive without an admitted read.

### R87 X.31 release condemned survivor batches before taking back writers

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{home/restoring.rs,sharded/loss.rs}`, `verification/tla/XactLossQuiesce.tla`.
- obligation: The declared bound still includes equality in keyed settlement. A survivor above c0 can block on the cut, so quiescence over the prefix cannot depend on it. Setting c0 answers those admissions before the final rest. Compose with the pre-declaration running pause and Z2 obligation arm.
- maps-to: R87 X.31, R60 L1 M1, `loss-quiesce-excludes-condemned`, `CutWaitDoesNotBlockQuiescence` and `RestHasNoCutWait`.
- mutation-controls: WaitAbove, RestBeforeFix, omit the boundary or cap the ordinary restore round.
- shell classifications: MOVED — `shard-owner-loss` and `shard-restore-in-place` bind keyed settlement against their respective protocol ranges. LOST — none.

### CU1 placed family member POINT receiver

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/database/src/serving/family_member.rs, rust/crates/adapter-server/src/data/service/family_subjects/descendant.rs, rust/crates/shard/src/multi/reads/family_member.rs, rust/crates/shard/src/multi/own/own_db.rs, rust/crates/tx/src/transact/adapter_resolve/binding.rs, spec/erasure.allium.
- obligation: Show that the exact admitted member key and its co-located anchor are judged on one settled ceiling even across a handoff, under the same retained owner and family mask.
  Prove that a retained prefix gap, post-ceiling anchor edit, unavailable owner or failed delegated authority cannot produce NotLive or a released batch.
  Prove that Live names the requested unit, its post-birth issuance and only lineage marks applied by the held read.
- maps-to: Child-only units rev 2 §§1.1 and 2.3, CU1 AD1 and AD2, R79 §3.3, SHARD-v2 §3, placed-family-member-point.
- mutation-controls: Skip signed Write delegation re-admission, skip the member audience or label, return NotLive before any exact read, or replay an anchor change above the ceiling.
  Omit the retained anchor, report a member ledger mark above its ceiling, or release the batch without checking retained owners.

### CU1 lineage attachment and embedded member adoption

- Bind the LW verdict to the exact selected carrier, descendant route, projected ledger marks and parent closure at the ordered predecessor.
- Show create-only attachment, K3 registration and atomic cleanup by Adopt across both single-owner and placed shares.
- Show the fixed-ceiling family scan finds the surviving parent's subject record after descendant restore, loss or disposal, and that erasing the unit masks both the journal and its attachment.
- Bind the embedded linked member cut and its exact post-birth point proof to the shared Adopt and LW judgments.

### CU1 descendant probe refusals

- status: todo
- files: rust/crates/writer/src/multi/erasure/adoption.rs, rust/crates/writer/src/multi/writer.rs, rust/crates/writer/src/multi/writer/ports.rs, rust/crates/adapter-server/src/data/service/family_subjects/descendant.rs, spec/erasure.allium.
- obligation: Show that the remote probe makes one attempt and that Submit and Publish re-enter the decision only after a complete batch of Live or NotLive proofs.
  An incomplete, unavailable or freezing batch leaves adoption evidence untouched and returns a typed refusal.
- maps-to: CU1 AD2 and unit-binding-retirement.
- mutation-controls: Synthesize NotLive after a transport error, retry the member call or ordered decision, bypass the missing receiver or count check, or skip the Freezing refusal.

### R87 X.31 and Z4 pre-declaration owner loss

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{sharded/loss.rs,home/failover.rs}`, `verification/tla/XactLossQuiesce.tla`.
- obligation: Preserve survivor registration evidence and the ability to settle obligations across a barrier, preflight, Keeper seal and Home declaration. A rejected preflight drops only the pause it acquired. An already sealed owner's lane cannot reach the surviving rest.
- maps-to: R87 X.28 Z1 and Z4, X.31, R60 L1, `loss-settles-before-rest`, `SealRequiresPreflight`, `RestHasNoCutWait`.
- mutation-controls: RestBeforeDeclaration, SealBeforePreflight, skip the surviving registration round, or keep the lost lane.
- shell classifications: MOVED — `shard-owner-loss` binds the preflight through the extracted planning call and the seal before its owner's declaration. LOST — none.

### N = 1 idle owner time floor

- status: todo
- files: `rust/crates/writer/src/multi/writer.rs`, `rust/crates/writer/src/speculation.rs`, `rust/crates/tx/src/replay.rs`, `rust/crates/history/src/certificate.rs`, `rust/crates/shard/src/multi/reads/certificate.rs`, `rust/crates/fold-persisted/src/history/fork_child.rs`.
- obligation: If an owner witness W came from a checkpoint-covered Beacon in the captured committed prefix, each subsequent grant is strictly above W, including when a successor's keeper interval lies below W.
  The fork child opens the registered predecessor root in `fold-persisted/src/catalog/roots.rs:202` and copies HeadWitness through `fold-persisted/src/history/fork_child.rs:89`, independently of its data cap.
  D′ composes its birth through the same fold at `shard/src/multi/fork.rs:222` and publishes that image in `writer/src/multi/fork.rs:863`.
  Declared loss selects the checkpoint or birth basis in `cell/src/lifecycle/seats.rs:1336`; a checkpointed loss forks from that checkpoint in `writer/src/multi/fork.rs:807`, and an unflushed fork successor inherits its registered birth in `fold-persisted/src/placed_roots.rs:929`.
  The restore marker folds against the existing head through `fold-persisted/src/history.rs:642`, preserving HeadWitness while rewinding the data cap.
- maps-to: SHARD-v2 §§3, 6, 9 (idle-n1b owner ruling), `spec/writer.allium`, `spec/history.allium`, `spec/shard.allium`, `n1-idle-floor`.
- mutation-controls: report an uncommitted keeper sample, omit HeadWitness from the grant, drop the source witness at birth, or write a Beacon from a timer with no read.

### R87 Z1 an awake fork settles its fixed prefix

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{sharded.rs,sharded/restore.rs,home/restoring.rs,xacts.rs}`, `verification/tla/XactForkOrder.tla`.
- obligation: The sampled cut stays fixed until its required holders report terminal durability and the covered roots are published. A Held at the cut need not be resolved. A later grant cannot extend the wait and a dead holder cannot block it indefinitely.
- maps-to: R87 X.28 Z1 and Z7, R60 S1/P1 §4, `ForkRestNeverAwaitsSettlement`, `ForkAtHeldDoesNotWait`, `fork-settles-holders-before-rest`.
- mutation-controls: RestWithoutSettlement, DecisionAsBoundary, wait on equality, wait on an undone hold, remove the timeout.
- shell classifications: MOVED — `r60-fork-paths` and `birth-root-coordinates` bind the fixed live cut, flushed root time and root-of-roots publication through the split phases. LOST — none.

### R87 Z2 service obligations during local quiescence

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{lane.rs,remote/seated.rs,sharded.rs}`, `verification/tla/XactRest.tla`.
- obligation: An owner can acknowledge the intake boundary with unopened client work queued and still answer the coordinator's obligation until the writer is taken. Active coordinator batches are governed by ordinary X8. Compose with grant deferral for new takes and holder-writer parking.
- maps-to: R87 X.28 Z2, X8, `rest-quiesce-completes-acked-xact`, `rest-quiesce-bounded`, `RestTerminates`, `NoRefusalWithLiveParties`.
- mutation-controls: StopObligations, RefuseAtHalt, take the first writer before the other lanes reach their intake boundaries, or require a client wake at a seated owner.
- shell classifications: MOVED — `shard-lanes`, `scoped-erase`, `shard-sweep`, `volatile-escrow-restatement`, `shard-calibration`, and `shard-quota` rebind to the intake guard and reordered push and command arms. LOST — none.

### R87 Z3 publish the selected placed floor

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/{plane.rs,multi/sharded/floor_cut.rs,multi/home/loss.rs}`, `verification/tla/XactFloorFixedPoint.tla`.
- obligation: A checked placed floor raise uses the retained batch views of every installed owner and retained post-marker giver, preserves the first holder debt's cap, and logs only the resulting fixed point and its time.
- maps-to: R87 X.28 Z3 and X.30, `floor-raise-normalised-over-batch-times`, `LiveRaiseUsesSelection`.
- mutation-controls: BypassLiveSelection, IgnoreMergedGiver, IgnoreOpenXact, ReportRequested, RefuseClamp.
- shell classifications: MOVED — the checked `floor-raise` shared-line time obligation also binds the persisted owner views. LOST — none.

### R87 Z8 finish a checked writable open

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{sharded.rs,sharded/floor_cut.rs,home/control.rs,home/own.rs}`, `verification/tla/XactCutoverFloor.tla`.
- obligation: The writable opener keeps new grants paused while closing an interrupted cutover, forces a real frontier on idle owners, and checks pins before publishing the chosen history floor.
- maps-to: R87 X.28 Z8, `cutover-open-finishes-after-crash`, `WriteRequiresCompletedCutover`, `RootPublication`.
- mutation-controls: IgnoreRoots, IgnoreFloor, IgnorePin, SkipIdleOwner, release the pause before completion.
- shell classifications: MOVED — the checked-open completion law also binds the writer boot path. LOST — none.

### R87 Z8 peer front precedes runtime installation

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded.rs`, `verification/rtdb/shells/shard-remote-run.json`.
- obligation: A resumed peer can send its root before the client runtime allows its first write.
- maps-to: R87 X.28 Z8, SHARD-v2 R4, `shard-remote-run`.
- mutation-controls: skip the eager front, install the runtime before finishing the checked cutover.
- shell classifications: MOVED — `shard-remote-run` follows checked cutover completion between front startup and runtime installation. LOST — none.

### R87 X.29 per-owner Keeper loss results

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded/loss.rs`, `rust/crates/shard/src/multi/plane.rs`, `verification/tla/OwnerLossBatch.tla`.
- obligation: Every keeper seal produces its Home declaration even when another owner refutes loss. Only sealed owners contribute bounds, and an interrupted restore cannot hide a known seal from the batch caller.
- maps-to: R87 X.29, R60 L1 and L7, `loss-batch-per-owner`, `SealsAreDeclared`, `BatchAnswersEveryOwner`.
- mutation-controls: AbortAfterRefusal, return early after a single owner fails, hide a sealed owner because Home's restore is pending.
- shell classifications: MOVED — `shard-owner-loss` and `loss-settles-before-rest` bind the per-owner preflight and the minimum over durable declarations. `owner-loss-l8` follows each owner’s recovery bound, and `shard-lifecycle-guard` follows the single owner through the batch receipt. LOST — none.

### R87 X.29 finish checked loss seals on wake and retry

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{home/loss.rs,home/own.rs,sharded.rs,sharded/loss.rs,sharded/roots.rs}`, `verification/tla/OwnerLossBatch.tla`.
- obligation: Home keeps the declaration sources to reconstruct the pending cut, checks each barred physical head, and completes every checked loss before starting the client runtime or attempting another seal.
- maps-to: R87 X.29 and X.28 Z6, `loss-batch-per-owner`, `ResumeFinishesSeals`.
- mutation-controls: SkipResume, take over the checked lost database, skip checking or completing sealed owners on retry, trim the pending declaration.
- shell classifications: MOVED — `loss-settles-before-rest`, `owner-loss-l8`, `shard-owner-loss`, `shard-remote-run`, and `own-wake` follow the shared preflight and recovery-aware boot path. LOST — none.

### R87 X.31 start loss quiescence without waiting on the lane

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{sharded.rs,sharded/loss.rs}`, `verification/tla/XactLossQuiesce.tla`.
- obligation: After the declaration, close local intake before the bounded wait while preserving the obligation arm and fixing the cut before taking any lane back.
- maps-to: R87 X.31 and Z2, `QuiesceRequiresHalt`, `CutWaitDoesNotBlockQuiescence`.
- mutation-controls: SkipHalt, WaitAbove, RestBeforeFix.
- shell classifications: MOVED — `rest-quiesce-completes-acked-xact`, `shard-owner-loss`, and `loss-quiesce-excludes-condemned` bind the shared intake halt and the loss-only bound. LOST — none.

### R87 X.29 preserve the requested successor on a single-owner loss retry

- status: todo
- files: `rust/crates/{cell/src/lifecycle/seats.rs,shard/src/multi/sharded/loss.rs}`, `verification/tla/XactOwnerLossSeal.tla`.
- obligation: A single-owner retry can return a successful restoration only when the checked outcome for that owner names the requested successor.
- maps-to: R87 X.29, R60 L1, `loss-batch-per-owner`, `AnswerOnlyNamedLoss`.
- mutation-controls: ProjectOtherSuccessor, project the first outcome instead of the selected owner, discard the requested successor during projection.
- shell classifications: MOVED — `shard-lifecycle-guard` takes the same sharded procedure and projects only the selected owner and successor. LOST — none.

### R87 Z3 compare the checked history floor during the loss preflight

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{sharded/loss.rs,loss/xacts.rs}`, `verification/tla/XactLossFloorBeforeSeal.tla`.
- obligation: A completed cutover makes the fixed floor sufficient to check a candidate owner-loss version without candidate time evidence, including equality at the floor. A joined restore is checked against the fixed floor's time before sealing.
- maps-to: R87 X.28 Z3 and Z8, `loss-preflight-after-home-failover`, `PreflightAcceptsTheExactFloor`, `SealRespectsHistoryFloor`, `SealRespectsJoinedTime`.
- mutation-controls: RequireAboveFloor, compare the ledger's snapped version, accept a floor below the marker, ignore the joined restore time.
- shell classifications: MOVED — `shard-owner-loss`, `loss-settles-before-rest`, and `loss-preflight-after-home-failover` bind floor dispatch and continue to protect the old preseal check. LOST — none.

### R87 Z8 propagate the folded cutover floor to read admission

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{sharded.rs,sharded/floor_cut.rs}`, `verification/tla/XactCutoverFloor.tla`.
- obligation: A checked writable open repairs a missing Keeper history floor even when the global record and listed roots already landed, and keeps admission paused until the repair settles.
- maps-to: R87 X.28 Z8, `cutover-open-finishes-after-crash`, `WriteRequiresAdmissionFloor`.
- mutation-controls: IgnoreAnnex, skip acknowledgement, skip Home head publication, skip local owner floor publication.
- shell classifications: MOVED — `cutover-open-finishes-after-crash` and `shard-remote-run` bind the same front and completion order through head publication. LOST — none.

### R87 Z8 retire exact cuts below the folded cutover marker

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/history/retention.rs`, `verification/tla/XactCutoverFloor.tla`.
- obligation: A retained-version check refuses a cut below the folded marker even before its fixed floor is published, and independently enforces the raised floor.
- maps-to: R87 X.28 Z8, `reader-refuses-below-cutover-floor`, `FoldedCutRespectsMarker`, `FoldedCutKeepsMarkerEquality`.
- mutation-controls: RejectMarker, ignore the folded marker.
- shell classifications: MOVED — none. LOST — none.

### §2.10-H H-b exempt obligations, fixed capture cut and retained placement

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/unit-store/src/crypt/lineage/hold_fence.rs`, `rust/crates/shard/src/multi/family_hold.rs`, `rust/crates/fold-persisted/src/history/shard_placement.rs`
- obligation: Preserve every owed holder terminal under a descendant's family fence, and allow a gated coordinator to refuse at the original decision slot.
  The initial prefix determines the wait set, and a retained checkpoint can name every owner over the retained window.
- maps-to: §2.10-H HG1, HX, HT and H.10, `HoldGateXact`, `hold-gate-exempt-frames`, `hold-capture-awaits-descendant-terminals`, `hold-trail-floor`.
- mutation-controls: Gate Control, idle Beacon, Held or Copy, append a held-unit Commit, wait above the initial cut, restore an empty trail, or trim the placement trail above the raised floor.

### R87 Z2 exclude locally resting writers from Xact stall detection

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{home.rs,home/failover.rs,sharded.rs}`, `verification/tla/XactRest.tla`.
- obligation: An owner at rest never becomes a stalled Xact party by resting, and a detection interval crossing any rest of that owner must begin again.
- maps-to: R87 X.28 Z2, `rest-quiesce-completes-acked-xact`, `ProbeDoesNotCrossRest`.
- mutation-controls: CountRestAsSilence, suppress the rest transition, retain the earlier detection round after resume.
- shell classifications: MOVED — none. LOST — none.

### §2.10-H H-c per-unit descendant mask check

- status: todo
- files: `rust/crates/writer/src/multi/writer/append.rs`, `rust/crates/unit-store/src/crypt/lineage/hold_fence.rs`
- obligation: Apply the root's refreshed closures to each pending decision whose mark is older.
  A different unit's closure leaves the pending write admissible.
- maps-to: §2.10-H HG2, SHARD-v2 §5.1 K9, `hold-gate-per-unit`.
- mutation-controls: Refuse every changed mark, check the newest decision's mark for the whole group, include already-resolved family masks as row writes, or admit a write of the newly closed unit.

### R87 Z2 and Z11 park writes without taking versions

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{home/grants.rs,lane.rs,remote/seated.rs,writer/scoped.rs}`, `verification/tla/XactTakeParking.tla`.
- obligation: A held coordinator or holder can serve existing obligations while a new client grant is parked. A framed take names no quiescing, resting or globally gated holder, and no global gate is bypassed by its coordinator.
- maps-to: R87 X.28 Z2 and Z11, `xact-take-parks-during-rest`, `GrantRequiresReadiness`, `EventuallyGranted`.
- mutation-controls: IgnoreHold, IgnoreIntake, IgnoreGate, answer a versionless deferral, or drop its parked continuation.
- shell classifications: MOVED — `global-gate`, `home-failover`, `lost-copy`, `placed-row-keys`, `shard-lanes`, `shard-runtime`, `staged-sharded`, `xact-hold` and `xact-ledger` follow versionless deferral and its custody transitions. LOST — none.

### R87 Z8 compute the exact checked floor on read-only opens

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{sharded/floor_cut.rs,own/own_db.rs}`, `rust/crates/writer/src/multi/{seat.rs,writer/ports.rs}`, `rust/crates/cell/src/head_access.rs`, `verification/tla/XactCutoverFloor.tla`.
- obligation: An interrupted cutover derives the exact minimum from the retained Home and owner batch times, refuses lower cuts in read admission and in a sealed read, and performs no floor write.
- maps-to: R87 X.28 Z8, `reader-refuses-below-cutover-floor`, `ReadsRespectCutover`.
- mutation-controls: ReadAtMarker, omit an owner, trust a root with missing suffix, bypass the read-only floor, or take the lesser admission floor.
- shell classifications: MOVED — none. LOST — none.

### R87 X.33 roots below open owner folds

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/catalog_flush.rs`, `rust/crates/shard/src/multi/{home/flush_mail.rs,home/own.rs,own/own_db.rs,xacts.rs,xacts/held.rs}`, `verification/tla/XactLossFloorBeforeSeal.tla`.
- obligation: Every published frontier stays below the first fold whose record the root cannot include, even after Home resumes without a Mark for the hold.
  Both lost owners restore at one cut selected with their durable issued bounds.
- maps-to: R87 X.33 P-ROOT and F1, `both-parties-lost-unmarked`, `RootBelowOpenFold`.
- mutation-controls: FrontierPastOpenFold, ignore applied-through when clamping, omit an undecided coordinator, or forget issued bounds on Home resume.

### R87 X.32 complete evidence for a loss batch

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `verification/tla/XactLossFloorBeforeSeal.tla`, `rust/crates/shard/src/multi/{home/control.rs,sharded/loss.rs}`.
- obligation: A sealed owner's declaration remains below each open Held of an actual survivor, including after Home resumes.
  The outcome model is written.
  The runtime correspondence needs a durable source of the batch roster, proposed successors and authenticated loss evidence to retry the still-barred owners.
- maps-to: R87 X.32 LP-2 and X.29 resume, `DeclaredBoundCoversSurvivorHelds`.
- mutation-controls: PresumeBarredLost.

### H.10.1 placed-only checkpoint trail

- status: todo
- files: `rust/crates/fold-persisted/{build.rs,src/history.rs,src/history/shard_placement.rs,proto/placement.proto,proto/placement_trail.proto}`
- obligation: Encode every retained placement step needed across the history floor and authenticate it as a separate checkpoint section exactly for placed maps.
  Opening a placed root with no trail refuses, and a never-placed reservation checkpoint retains its pre-H.10 schema and root identities.
- maps-to: §2.10-H HT, H.10.1, PO-1, `hold-trail-floor`, and `spec/erasure.allium`.
- mutation-controls: Put the trail field back inside placement.proto, publish the trail family for unplaced maps, accept an absent placed trail, or bypass the restored history floor check.

### R87 X.11 and X.24 open the projected physical roster for the first-open scan

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{xacts/cutover.rs,own/own_db.rs}`, `verification/tla/XactCutoverProjection.tla`.
- obligation: Use the authenticated Home projection to select current, retired and merged physical prefixes before accepting a clean cutover. A retired database may be omitted only after disposal settles.
- maps-to: R87 X.11, X.20, X.23 and X.24, `cutover-owner-roster`, `OpensProjectedRoster`.
- mutation-controls: OpenCheckpointRoster, discard a merged database, treat every retired database as disposed.
- shell classifications: MOVED — `cutover-owner-roster` and `cutover-scoped-ledger-debt` use the selected prefix and deferred physical owner opening. LOST — none.

### R87 X22 separate guard coverage from fold obligations

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/{owner/writer/cross.rs,multi/writer/cross_attempt.rs}`, `verification/tla/XactAtomic.tla`.
- obligation: Preserve the full coverage set while distinguishing owners that only guard from the coordinator and owners that may write or fold. The role model requires settled earlier asks and a current owner before its guard read, and a pulled terminal agrees with the durable decision. Activation must connect the roles to grants and the strict record.
- maps-to: R87 X22, ADM and X.13, `xact-guard-parties`, `GuardHasNoReservation`, `GuardReadsDurableOwner`, `TerminalMatchesDecision`.
- mutation-controls: ReserveGuard, IgnoreEarlierGrant, IgnoreOldAsk, IgnoreMoved, classify a writer as guard, omit guard coverage.
- shell classifications: MOVED — `placed-row-keys`, `reaction-custody`, `slice-handoff`, `span-admission` and `xact-hold` follow the complete named set. LOST — none.

### R87 X.34.1 owner loss evidence admission

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo.
- files: `rust/crates/shard/src/multi/sharded/loss.rs`, `verification/tla/XactLossFloorBeforeSeal.tla`.
- obligation: If any proposed owner lacks a distinct Keeper quorum-loss claim or exceeds 4096 statement bytes, no member of that proposed batch is barred.
- maps-to: R87 X.34.1 and `owner-loss-evidence-admission`.
- mutation-controls: count duplicate keeper identities, admit a statement beyond 4096 bytes, or discard the validation refusal before barring.

### R87 §2.5 seat read-lease state

- status: retired under the shard-seam S0 amendment for the dormant per-owner lease correspondence.
- REDESIGNED: owner-read-lease-pins checks the live Home lease and local pin path; see R107 lease and own-log trim ordering and the S0 registration task.
- LOST: the independent owner-key renew and release operations and the OwnerReadLease model's correspondence to those operations.

### R87 R90 provisional retention on a covered holder

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/xacts/history_hold.rs`, `verification/tla/OwnerHistoryHold.tla`.
- obligation: Show that the covered owner pins before acknowledgement and maintains retention until its terminal folds. A successor must re-pin an open hold or fold its installed terminal before admitting retention work. The runtime correspondence needs the X.19 owner admission and replay gate.
- maps-to: R87 §4 H-scope and X6′, `scoped-history-hold-pin`, `HScope`, `PinBeforeTrim`, `NoGapAtLiveSeat`, `HandoffKeepsGiver`.
- mutation-controls: PinOutsideSelection, DropOnCommit, RaiseWhileRecovering, MoveAtPlace, accept a terminal before its slot, drop before folding, ignore missing durable hold or wrong cursor cut.
- shell classifications: MOVED — none. LOST — none.

### R87 X.34 and X.34.2 loss Control formats

- status: todo
- files: `rust/crates/format/src/log_record/wire/shard.rs`, `rust/crates/tx/src/log_entry.rs`, `rust/crates/tx/src/replay.rs`
- obligation: The placed Home Control projection preserves roster evidence bytes and the observed per-owner outcome, cannot admit the records on a data stream, and has no N = 1 production path.
- maps-to: R87 X.34, X.34.1, X.34.2.
- mutation-controls: Accept a roster or decision on a placed data frame.

### R87 X.29 and X.32 typed Keeper refutation

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded/loss.rs`, `verification/tla/XactLossFloorBeforeSeal.tla`
- obligation: A definitive Keeper NotLost outcome remains a refuted owner in the batch result. An UnprovenLoss refusal does not establish a refuting fence.
- maps-to: R87 X.29, X.32 LP-2 and `loss-refutation-receipt`.
- mutation-controls: Treat Keeper NotLost as an unavailable owner.

### R87 X.32 and X.34 retained roster and loss evidence

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{home/loss_batch.rs,home/failover.rs,sharded/loss.rs}`, `rust/crates/shard/src/owner/home/log.rs`, `verification/tla/XactLossFloorBeforeSeal.tla`
- obligation: Start from each retained prefix of the roster, including a refutation with no new placement and a placement after a refutation. Only undecided owners can be asked again. A resumed declaration requires every roster outcome and each survivor's settled evidence, from the report or the exact fenced end.
- maps-to: R87 X.32 LP-2 and X.34 through X.34.3, `DeclaredBoundCoversSurvivorHelds`.
- mutation-controls: PresumeBarredLost and the `loss-refuted-owner-held-evidence` and `loss-batch-roster` shell controls.

## R104 G1 provisional fork pin

- status: todo
- files: `rust/crates/fold-persisted/src/durable_roots/retained.rs`, `rust/crates/unit-store/src/crypt/lineage.rs`, `rust/crates/writer/src/multi/fork.rs`, `spec/shard.allium`.
- obligation: If selection races deregistration, K11 either walks the pinned root before it can be installed or the cold fork refuses it. An unvalidated provisional edge cannot serve as coverage for itself or a concurrent fork.
- maps-to: scale limits rev 3 §7.1 RC-K11 G1 and `retained-root-after-purge`.
- mutation-controls: check before pin, accept a provisional edge as source evidence, install without the checked pin.

## R104 BF0 placed births

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/{history/fork_child.rs,durable_roots/retained.rs}`, `rust/crates/shard/src/multi/{sharded.rs,sharded/restore.rs,loss/home_loss/successor.rs}`, `rust/crates/cell/src/lifecycle/seats/fork.rs`, `spec/shard.allium`.
- obligation: A placed member never restores or forks below its selected birth version. A fork cut covers both floors at registration; the Keeper observation after registration upper-bounds a parent floor raised concurrently.
- maps-to: scale limits rev 3 §7.2 BF0, R60, `child-floor-is-birth`.
- mutation-controls: admit a child restore below birth; ignore the parent floor; omit the check at child adoption.

## R104 durable family placement flag

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/unit-store/src/crypt/lineage.rs`, `rust/crates/shard/src/owner/home/log.rs`, `spec/shard.allium`.
- obligation: Every durable Prepare has a preceding durable founder flag, including after a lost CAS response or concurrent first Prepare on siblings.
  The flag survives disposal, and an unflagged member's manifest encodes as before.
- maps-to: scale limits rev 3 §11 E-104, `PrepareRequiresDurableFamilyPlacement`, `placed-ever`.
- mutation-controls: ignore a failed flag write; flag the preparing child instead of its founder; serialize false; clear the flag during disposal.

## R127 exact append window and X.19 marker time

- status: todo
- files: `rust/crates/{writer/src/multi/sequencer.rs,writer/src/multi.rs,shard/src/multi/home/grants.rs,shard/src/multi/home/control.rs,shard/src/multi/writer/cross_attempt.rs,tx/src/transact/decide.rs}`, `spec/{writer,shard}.allium`.
- obligation: Aligned and placed grants share the same strict assignment and half-open fit, and each placed grant covers its ask, both witnessed bounds and the census timestamp even when a joined erase batch is deferred.
  Prove the expiry verdict is equivalent to the assigned instant reaching before, while retaining SHARD-v2 §6 Keeper admission on the physical Xact append.
  A checked cutover marker takes a version and a time at least the preceding line time under one Home lock, and recovery resumes at least at the marker time.
- maps-to: SHARD-v2 §6 V11, R55, R127 item 5, R87 X.19 and `exact-before-fence`.
- mutation-controls: refuse on a higher witnessed lower bound without flooring the grant, omit an ask or census floor, check the census timestamp as an independent deadline, append a cutover below the predecessor, or omit its recovered floor.

### §2.10-H H-d family slot, stream lease and publication instances

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/unit-store/src/crypt/lineage/hold_fence.rs`, `rust/crates/unit-store/src/crypt/lineage/hold_fence/gate.rs`, `rust/crates/writer/src/multi/erasure/hold.rs`, `rust/crates/writer/src/multi/erasure.rs`, `rust/crates/shard/src/owner/home/log.rs`
- obligation: Once every stream of a member is settled for an instance I (no lease; `Ended` through its last; `Open` having read a generation at or after I's add, through its sent extent; or a newer tenure, a `Cold`/`End` head or a fenced private segment), no version of held(I) lands above the settled cut (HG3′).
  The writer announces `Opening` before it reads the slot and then each strict ancestor's mark; the eraser writes I before it reads any lease.
  A ticket raises the sent extent before its guard is released. An issuer is never gated by, nor settled for, its own instances (HG5).
  Every mask publication is a `Publishing` instance removed only after its mark is visible, and a removed publication gates every unit until the issuer's refreshed mark reaches it (HG6, U5).
- maps-to: §2.10-H.19.3 HG3′, HG5, HG6; H.8; `HoldGateXact`; `hold-lease-settle`, `hold-lease-before-fence`, `root-publication-exclusive`.
- mutation-controls: read the slot before announcing, settle an `Opening` lease, compare `fence_seen` with the current generation or with another instance's add, bump the generation on a phase move, drop a publication before its mark, raise the sent extent after the guard is released, gate a member by its own instances.

### §2.10-H H-e certified capture readers

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/family_hold.rs`, `rust/crates/writer/src/multi/erasure/hold.rs`, `rust/crates/fold-persisted/src/history/shard_placement.rs`
- obligation: The held copies include every retained version of a held unit at every member, at its historical owners and givers, and in every member's undone intervals (HC5′).
  A placed member's capture cut is read after every stream of the member is settled and lies at or above every version a settled stream landed; the certified read returns only once a durable Mark at or above the cut judges every grant at or below it landed or a hole.
  A giver is read at the end of its tenure, or through the receiver of its finished merge in a read at or above the merge's end; otherwise the capture cannot complete and nothing is masked.
  A member under a pending private rewind is captured from its base's registered retained root, a superset of both outcomes of the rewind.
- maps-to: §2.10-H.19.3 HC5′; H.13.2; H.14; H.19 U11, G10, G11; `HoldGateXact`; `hold-capture-settled-owner`, `hold-capture-givers`, `hold-undone-everywhere`, `hold-private-rewind`.
- mutation-controls: capture at the applied cut, skip the completeness wait, read a descendant at its current owners only, skip a disposed giver, read the receiver below the merge's end, capture undone intervals at the issuer only, settle at the base's head cut, wait for exposure.

### §2.10-H H-f3 issuer-restore party, End hold-draining, gate-refused grants

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/unit-store/src/crypt/lineage/hold_fence.rs`, `rust/crates/writer/src/multi/erasure/hold.rs`, `rust/crates/writer/src/multi/restore.rs`, `rust/crates/shard/src/multi/sharded.rs`, `rust/crates/cell/src/lifecycle/node_heads.rs`, `rust/crates/shard/src/owner/writer.rs`
- obligation: No restore or rewind of an issuer lands between a hold instance's snapshot and its decision: a restore heads the family's hold queue by the slot CAS while no hold instance stands and keeps it until it ends, and a hold create is admitted only while the queue is empty or headed by itself (HC5′, G10, U13).
  No instance outlives its issuer's End: an End other than a declared loss is refused while the slot holds an instance the database issued (HC7, U7).
  A gate-refused batch's versions are released at once and the batch never lands at them (U9).
- maps-to: §2.10-H.19.3 HC5′, HC7; H.19 G10, U7, U9, U13; `HoldGateXact`; `hold-undone-everywhere`, `hold-issuer-handoff`, `hold-capture-settled-owner`.
- mutation-controls: restore bypasses HOLD(lineage), restore admitted beside a standing hold, restore party dropped by age, End with a live instance, retry at the same version.

### §2.10-H H-g exact P and historical capture

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/writer/scoped.rs`, `rust/crates/shard/src/multi/writer/hold.rs`, `rust/crates/shard/src/owner/writer/cross.rs`, `rust/crates/shard/src/multi/family_hold.rs`, `rust/crates/tx/src/typed/hold_places.rs`, `rust/crates/writer/src/multi/erasure/hold.rs`
- obligation: A hold's Xact holds exactly X11's P of the whole transaction, held copies included: no owner joins for being a hold, and every owner of a cell a held copy is written at is a participant or the decision replans (H.15.0).
  The copies at v include every retained version of a held unit at every live owner of Fam over the issuer's retained window at v-1 and at every owner that left it (HC5′, H.2.4, H.14), excluding exactly the versions closed by an erase ordered before v (G9).
- maps-to: §2.10-H.19.3 HC5′; H.2.4; H.14; H.15.0; H.15.7; H.19 G9; `HoldGateXact`; `hold-p-exact`, `hold-copy-owner-in-p`, `hold-capture-givers`, `hold-capture-large`, `hold-after-older-erase`.
- mutation-controls: custody owners in P, drop the copy share, write the copy at C, refuse the client on Missed, live owners only, skip merged-away givers, inline everything, non-deterministic copy key, filter by published masks only.

### §2.10-H H-g2 pre-copies, the inline delta, U10 and G9 on pre-copies

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/tx/src/hold_copies.rs`, `rust/crates/tx/src/transact/decide/hold_copies.rs`, `rust/crates/tx/src/transact/candidate.rs`, `rust/crates/tx/src/transact/adapter_resolve/predecessor.rs`, `rust/crates/typed/src/judge.rs`, `rust/crates/shard/src/multi/writer/hold.rs`, `rust/crates/shard/src/multi/writer/scoped.rs`, `rust/crates/shard/src/owner/writer/cross.rs`
- obligation: Every held version a hold erase knows before its allocation is copied exactly once, by a pre-copy Xact committed in the erase's turn below its allocation or by the erase's own Xact, never by both; the erase's Xact carries only versions whose copy is not present at v-1 (HC5′, H.15.7).
  A pre-copy at p excludes exactly the versions closed by an erase ordered before p (G9), and a copy committed at p survives every erase ordered after p (FINAL RULE).
  The run's own freeze admits its pre-copy and no other write; no other freeze admits it (U10, K2).
  No record carries more than HOLD_INLINE_BYTES of copies, and an oversized capture terminates within three rounds or raises CaptureTooLarge (CaptureTerminates).
- maps-to: §2.10-H.19.3 HC5′; H.15.7; H.19 U10, G9; `HoldGateXact`; `hold-capture-large`, `hold-after-older-erase`, `scoped-erase`.
- mutation-controls: inline everything, non-deterministic copy key, pre-copy a live issuer version, no filter on pre-copies, own freeze refuses its pre-copy, any freeze admits a pre-copy, copy a pre-copied version again inline.

### §2.10-H H-h `HoldGateXact`: HG3′ settle

- status: todo
- files: `verification/tla/HoldGateXact.tla` (new), `rust/crates/unit-store/src/crypt/lineage/hold_fence.rs`, `rust/crates/unit-store/src/crypt/lineage/hold_fence/gate.rs`, `rust/crates/writer/src/multi/erasure/hold.rs`
- obligation: A stream of member D is settled for instance I iff, under the H.8 order (Opening before the slot read; the eraser's instance before its lease read, the lease read before its fresh keeper cut) and the G5 order (the slot before every ancestor mark), (a) there is no lease, (b) the lease is Ended with through >= last, (c) fence_seen >= I.added_at with through >= sent_through, or (d) a newer tenure, a Cold or End head, or a fenced private segment fixes its appends.
  Once every stream of D is settled, no version of held(I) lands above the settled cut (HG3′), under slot churn (instances added and removed; gating_gen monotonic, removal permanent), unknown tails recovered by SL′ (U1, U3, U8) and the G6 takeover; nothing settles by age.
- maps-to: §2.10-H.19.3 HG3′; H.8; H.15.1; H.19 G1, G5, G6, G11, U1, U2, U3, U8; `hold-lease-settle`, `hold-lease-before-fence`, `hold-lease-unknown-tail`, `hold-stream-takeover`, `hold-private-rewind`.
- mutation-controls: case (c) requires the current generation (liveness: starves under churn), fence_seen compared with another instance's added_at, phase move bumps gating_gen, marks read before the slot, update sent_through after the guard drop, recovery re-sends outside the gate, settle a stale Open lease by age, settle at the base's head cut.

### §2.10-H H-h `HoldGateXact`: HG5, HG6 and HC7

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `verification/tla/HoldGateXact.tla` (new), `rust/crates/unit-store/src/crypt/lineage/hold_fence.rs`, `rust/crates/unit-store/src/crypt/lineage/hold_fence/gate.rs`, `rust/crates/writer/src/multi/erasure.rs`, `rust/crates/shard/src/multi/writer/hold.rs`, `rust/crates/shard/src/multi/home.rs`, `rust/crates/cell/src/lifecycle/node_heads.rs`
- obligation: An issuer is never gated by, nor settled for, its own instances; its own streams are covered at v-1 by the Xact's X1 holds and K9 at decision (HG5).
  Every mask publication is the publication of a Publishing instance gating every unit; a committed hold's Granted{v} becomes Publishing{v} by one CAS, and a Publishing instance is removed only after its mark is visible; a reader that sees it removed reads a mark at or above the published one (HG6, U5, G4, G5).
  A Home's due acts only on instances its own database issued, and no instance outlives its issuer's End (HC7, G3, U7).
- maps-to: §2.10-H.19.3 HG5, HG6, HC7; H.19 G2, G3, G4, G5, U5, U7; `hold-fork-issuer-commits`, `root-publication-exclusive`, `hold-sibling-issuers`, `hold-issuer-handoff`.
- mutation-controls: self in the gating set, due publishes under the hold instance, front publishes a hold receipt, N = 1 removes the hold instance after publishing, Publishing removed on timeout, drop a Publishing instance before its mark, due judges every instance, Granted matched by v alone, End with a live instance.

### §2.10-H H-h `HoldGateXact`: liveness under fairness (CaptureTerminates, HeldUnitNeverAboveCapturedCut, NoGateBlockedObligation)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `verification/tla/HoldGateXact.tla` (new), `rust/crates/shard/src/multi/writer/hold.rs`, `rust/crates/shard/src/multi/writer/scoped.rs`, `rust/crates/unit-store/src/crypt/lineage/hold_fence.rs`, `rust/crates/writer/src/multi/erasure/hold.rs`
- obligation: Under weak fairness of renewals, recoveries, takeovers (seat available), Home's dues and turns, every hold capture ends: it commits, refuses retryably, or raises hold-capture-blocked within three rounds (CaptureTerminates; H.2.6, H.15.7); the slot's hold queue is FIFO with stale heads expiring, the re-scan runs once and births are never refused, so no cycle exists between publications and holds, restorers and instances, or a coordinator and its own freeze (U10) or its own instances (G2).
  No held unit's version lands above a member's captured cut while the instance stands (HeldUnitNeverAboveCapturedCut, H.4).
  No exempt obligation (Held, Copy, Refuse, Void, Control, idle Beacon, root publication, rewind exposure) is ever blocked by a gate (NoGateBlockedObligation, H.4, H.15.10).
  HC3′ bounds every instance's lifetime by TURN_CAP + X8 + one failover + one mask publication + rho + HOLD_ARM_WAIT + X8 + one seat failover.
- maps-to: §2.10-H.4; H.19.3 HC3′; H.19.5 liveness; H.15.7; H.19 G6, G7, U6, U8, U10; `hold-stream-takeover`, `hold-issuer-handoff`, `hold-sibling-issuers`, `hold-capture-large`, `hold-gate-exempt-frames`, `hold-gate-store-down`.
- mutation-controls: wait for (d) without a takeover, re-scan until quiet, no queue, own freeze refuses its pre-copy, inline everything, recovery only after renew, a failed renew admits gated sends on a stale view, renew waits for settlement under the lock.

### X.11/X.24 selected read-only scan prefix

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/xacts/cutover.rs`, `verification/tla/XactCutoverReadPrefix.tla`
- obligation: The scan classifies the exact selected Home prefix, including a sealed prefix opened without a live seat. It admits a clean selected prefix even if a later commit uses the old format, and refuses a kindless share inside the selected prefix.
- maps-to: R87 X.11, X.20, X.23, X.24, `cutover-reader-selected-prefix`
- mutation-controls: Scan through the moving latest head, skip a selected sealed prefix, or classify a shorter prefix than replay.

### X1-S and R60 F1 bounds of the one framed take

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/{grants,own}.rs`, `verification/tla/XactTakeTerminalBounds.tla`
- obligation: If any independently stored owner receives a slot, the take respects the Home lease and issued bounds through the greatest terminal version and the final assigned time. The refused proposal advances neither the sequencer nor its outstanding grants.
- maps-to: R87 X.2 X1-S, X.28 Z2/Z11, SHARD-v2 R60 F1, `xact-take-terminal-bounds`
- mutation-controls: Check only the coordinator's lease or issued bound, drop the time bound, or grant through closed holder intake.
- shell classifications: MOVED — version-lease and version-ceiling retain the shared bound check now called by the plain and reserved take. LOST — none.

### R90 H-scope exact hold identity

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/xacts/history_hold.rs`, `verification/tla/OwnerHistoryHoldIdentity.tla`
- obligation: A provisional cursor pin covers the same cut as its durable terminal. A committed terminal discharges that pin after the owner has folded the logical transaction version, or the original enrollment version preserved by a renewal.
- maps-to: R87 §4 R90 H-scope, X.17, `scoped-history-hold-pin`
- mutation-controls: Accept a different provisional cursor or confirm the physical terminal slot as the enrollment version.
- shell classifications: MOVED — scoped-history-hold-pin follows the folded enrollment version. LOST — none.

### X22 key-only guard revalidates a point's predecessor owner

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/{multi/writer/cross_attempt.rs,owner/writer/cross.rs}`, `verification/tla/XactAtomic.tla`
- obligation: A remote point served by a read-only owner reports a proven move at or before the predecessor. It accepts a later move only by reading the predecessor on its historical owner. An inconsistent older view cannot claim the new owner's point or its absence.
- maps-to: R87 §2.11 X22, `xact-guard-point-predecessor`, `XactAtomic`
- mutation-controls: Skip the check before prefetch, use the current placement in place of its predecessor, or use an older view that does not place the key on the responding owner.

### X22 guard coverage without holder obligations

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{home/grants.rs,writer/cross_attempt.rs,writer/scoped.rs}`, `rust/crates/shard/src/owner/{writer/cross.rs,reads/peers.rs}`, `spec/shard.allium`.
- obligation: Home checks placement and SPAN coverage of all named owners, but takes only for participants. A guard observes the complete durable predecessor; subsequent guard-owner grants do not delay the decision or enter its Mark.
- maps-to: R87 §2.11 X22, X.13, `xact-guard-parties`, `xact-guard-point-predecessor`, `XactAtomic`.
- mutation-controls: reserve a guard, record a guard in the Mark, bypass a prior ask or grant, ignore a predecessor Place, and follow a later Place.

### R87 X.13 principal-wide SPAN admission

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{home/span.rs,home/grants.rs,lane.rs,gate.rs}`, `verification/tla/SpanAdmission.tla`.
- obligation: Different principals can take at different coordinators concurrently. One database-wide turn per principal stays bound until its durable decision or established Void, with full current owner coverage after registration.
- maps-to: R79 S4, R87 X.13, `span-guard-no-global-cap`, `OneTurnPerPrincipal`, `IndependentPrincipals`, `RequiresCoverage`.
- mutation-controls: serialize principals with one shared slot; admit a second turn for one principal; bypass the coverage check.

### R87 X.35.1 expiry across seat epochs

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/reads/owner_leases.rs`, `spec/shard.allium`.
- obligation: If a reader last renewed at the predecessor, the successor cannot begin retention work until the predecessor's TTL plus the skew bound has expired. Local reads may take new leases during this interval.
- maps-to: R87 §2.5, X.35.1, `reseat-lease-wait`.
- mutation-controls: trim immediately at reseat; wait the TTL without skew; allow predecessor renewal at the successor.

### R90 X.35.2 recovery independently of the coordinator

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/format/src/log_record/{shard.rs,wire/shard.rs}`, `rust/crates/shard/src/multi/xacts/held.rs`.
- obligation: Preserve the exact R90 hold selection and cut in the owner's durable Held as well as in the coordinator's decision. A successor can recover the unsettled hold input from its own authenticated data stream before a coordinator decision.
- maps-to: R87 §4 H-scope, X6′, X.35.2, `placed-hold-spec`, `HeldHasSpec`, `CanRecoverBeforeDecision`.
- mutation-controls: omit either copy of the specification, decode without the position, recover only from the coordinator.

### R87 X.35.3 monotonic owner lease timing

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/owner/monitor/retention.rs`, `rust/crates/shard/src/multi/reads/read_lease.rs`, `verification/tla/OwnerReadLeaseReseat.tla`.
- obligation: The successor retention guard waits for the full predecessor TTL with monotonic clock-rate drift and the scheduling margin. The reader bounds the lease by request-send time even if a reply is delayed.
- maps-to: R87 §2.5 and X.35.3, `reseat-lease-wait`, `NoRetentionWhilePredecessorMayRead`, `ReaderMeasuresFromSend`.
- mutation-controls: trim at install, omit the rate factor or scheduling margin, count validity from receipt.

### R90 X6′ restore the provisional pin from the owner's authenticated data

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/xacts/{held,history_hold}.rs`, `verification/tla/OwnerHoldSpec.tla`, `spec/shard.allium`.
- obligation: Before admitting retention, recover the original time and cut from the Held kept on the owner's installed prefix. Release only after the authenticated terminal folds and a committed terminal installs the matching pin.
- maps-to: R87 §4 H-scope, X6′ and X.35.2, `successor-repins-hold`, `RecoveryPreservesCut`.
- mutation-controls: trim before re-pinning, recover only from the coordinator, re-pin at the decision slot, accept a different cursor or an ambiguous terminal, omit the held specification.

### R87 Z2/X22 take parking includes named guards

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/{grants,failover}.rs`, `verification/tla/XactTakeParking.tla`, `spec/shard.allium`.
- obligation: A take naming a quiescing or resting guard defers before allocating versions and becomes retryable when that guard resumes. The guard remains outside the hold set and is unblocked by a grant gate that applies only to holders and the coordinator.
- maps-to: R87 X.28 Z2, X22, `xact-take-parks-during-rest`, `GrantRequiresReadiness`.
- mutation-controls: skip guard intake, treat a guard as subject to a holder's global gate.

### R87 X.11 legacy kind absence is a single-error classification

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/{format/src/log_record/wire/shard.rs,tx/src/log_entry.rs,shard/src/multi/xacts/cutover.rs}`, `verification/tla/XactCutoverClassification.tla`.
- obligation: Preserve malformed-frame errors when the share kind is absent. Check the original decision slot in both physical and copied frames and authenticate the owner from the stream or giver.
- maps-to: R87 X.11 R3-3, `cutover-scan-classifies-kind-absent`, `cutover-refuses-orphan-mark-debt`, `MalformedIsNotLegacy`.
- mutation-controls: accept the wrong owner, accept the wrong version, classify a kindless Void as legacy.

### R87 X.36/X.36.1 a Mark certifies below every pending terminal

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{xacts.rs,home/mark.rs,home/control.rs,reads/certificate.rs}`, `rust/crates/history/src/certificate.rs`, `rust/crates/fold-persisted/src/history/shard_placement.rs`, `spec/shard.allium`.
- obligation: A Control Mark at position t certifies w ≤ t, never below an earlier Mark's w, and w lies below every holder's unfilled reserved terminal slot (home's own debt and a holder of unknown slots below v). The verifier authenticates fold.w ≤ judge.version (strictly below only for an untimed Control Mark), asserts v ≤ fold.w, and accepts Fenced evidence only for fenced_through ≤ fold.w. Together: no certified cut ≥ v judges a holder of Xact(v) complete before its terminal is durable, live or fenced.
- maps-to: R87 X.36, X.36.1, CR6′ (rebound), L-V5, `mark-below-pending-terminal`, `cut-verifier`, `tenancy`.
- mutation-controls: compose at the top, drop the durable-w floor, ignore live holders, cap at the terminal slot itself, accept v > w, accept a fence above w, stamp the Mark at w, authenticate only w == version, locate the judge frame at w only.

### R87 X.19 activation: durable Held, holder terminals and trim protection together

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/{xacts.rs,xacts/take.rs,home.rs,home/grants.rs,home/own.rs,trim.rs}`, `spec/shard.allium`.
- obligation: Every placed Xact take reserves each holder's (h_p, t_p) in the same round as (v, v+1); a holder acknowledges only by its durable Held at h_p; its terminal (an empty share included) lands exactly once at t_p while the seat keeps the take's epoch, else first at the successor epoch; a refused or lost reserved frame keeps its slot; an unheld holder of a refused or voided Xact is discharged; the coordinator's decision outlives every holder terminal. No receipt-only commit is trimmed while a holder is unresolved.
- maps-to: R87 X.19, X1-S, X1-D, X4″, XT-TIME, X.25.2, X9-E, X.36, `held-terminal-trim-same-commit`, `reserved-holder-protocol`.
- mutation-controls: skip reserve, ack blindly, terminal at a fresh version under the same epoch, drop empty-share terminals, release a refused reserved slot, trim on writers only.

### R87 X.37.1 strict share kinds on every Xact

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/format/src/log_record/{shard.rs,wire/shard.rs}`, `rust/crates/shard/src/multi/xacts.rs` (`XactLedger::admit`), `rust/crates/shard/src/share_roles.rs` (`ShareRoles`), `rust/crates/shard/src/owner/writer/cross.rs` (`xact_record`), `rust/crates/shard/src/multi/writer/cross_attempt.rs`, `verification/tla/XactCutoverClassification.tla`, `spec/shard.allium`.
- obligation: Every encoded and every decoded Xact (Commit, Refuse, Void) has exactly one kind per share, exactly one Coordinator share naming its coordinator, each participant once; a Holder's slots satisfy 0 < held_at < v < v + 1 < terminal_at and equal the take's at admission; a Guard carries no content. Outside the cutover scan an absent kind is format-unsupported (absent), an unknown role format-unsupported (unknown), a broken role LOG_CORRUPTED; the scan alone maps absence to KindAbsent. SlotLedger's `admit` gains the role check; CrossCoordinator's decision writes each share under its grant role.
- maps-to: R87 X.37.1, ADM m2, X.16, X.17, `share-kind-strict`, `MalformedIsNotLegacy`.
- mutation-controls: encode kind None, accept an absent kind outside the scan, read an unknown role as Guard, a Guard with a payload, mismatched slots admitted, a metadata-only holder skips its terminal.

### R87 X.37.2 / X.37.5 V9′ slot learning on a home failover

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/xacts.rs` (`XactLedger::{resumed, relearn_held, fold_round, decide}`), `rust/crates/shard/src/multi/home/failover.rs` (`Registry::holds`, `register_owner_ranges`, `fold_round_if_complete`, `undecided_grants`), `rust/crates/shard/src/multi/own/own_log.rs` (`OwnLogPort::{undecided, follow, follow_remote}`).
- obligation: A resumed home grants nothing until every owner answered and the round folded. A holder re-enters held and acknowledged only by its own durable unresolved Held (slots, held_time from the frame header), outstanding at its terminal slot only while its seat keeps the Held's epoch; home's own Held is relearned from its data stream with its slots released (X.4). A coordinator-listed holder without a Held is released (owes nothing, coordinator answered hold-dead, no commit admitted); disagreeing slots are LOG_CORRUPTED, another digest xact-digest-mismatch; a Mark-only Xact its answering coordinator does not list and nobody held is discharged Void. A Mark alone acknowledges nobody.
- maps-to: R87 X.37.2, X.37.5, X.5 M4a–M4c, T1, XD, X.21.2, `resumed-home-relearns-slots`.
- mutation-controls: admit a grant before the round folds, round never folded, Mark acknowledges holders, slots kept across a fence, coordinator/holder slot disagreement accepted, unheld listed holder not dead or still owing, Mark-only never-held kept open, coordinator answer skipped.

### R87 X.37.2 / X.37.5 home's own V9′ answer (home and home-log owners)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/failover.rs` (`Registry::{seeded, home_log}`, `Home::relearn_home_log_helds`, `home_epoch_at`, `fold_round_if_complete`), `rust/crates/shard/src/multi/home/own.rs` (`Home::beacon`).
- obligation: The round folds only once home's own answer is in. Home and every placed owner whose stream lies in home's log relearn their one unresolved durable Held from home's data stream at its slots and its frame header's time, under its seat epoch (a home-log owner's frame epoch; home's, the newest Lease below the Held on its stream). The terminal slot stays outstanding iff the seat still holds that epoch; otherwise the slots are released (X.4). A Held with no lease below it on home's stream is released.
- maps-to: R87 X.37.2 source 1, X.37.5, T1, `resumed-home-relearns-slots`, `version-lease`.
- mutation-controls: fold ignores home's answer, home's epoch read from a header that carries none, home-log owners skipped, beacon never answers.

### R87 X.37.3 no slotless holder (stage-1 acknowledgement and fresh-version copy deleted)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/xacts.rs` (`XactLedger::{open, open_predicted, open_scoped, fold_round}`), `rust/crates/shard/src/multi/home/grants.rs` (the reserved take's opening), `rust/crates/shard/src/multi/home.rs` (`Home::behalf_batch`).
- obligation: Only the coordinator is acknowledged at the opening; every other participant acknowledges by its durable Held. After the V9' round every non-coordinator participant of an open Xact is held, reserved, or released (owes nothing; undecided -> coordinator hold-dead). A terminal is written at its reserved slot under the live epoch, or at a fresh version only for a held holder whose slots a fence released (X.4); any other owed terminal is LOG_CORRUPTED, and none is owed before the round folds.
- maps-to: R87 X.37.3, X.4, T1, X1-D, `no-slotless-holder`, `xact-ledger`, `xact-guard-parties`.
- mutation-controls: fresh-version terminal under the same epoch, terminal owed before the round folds, round leaves an unheld holder owing or alive, home-log owner acknowledged without a Held.

### R87 X.37.3 an unknown on-behalf append is settled by the seat's own SL′ recovery (copy read-back deleted)

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/appender.rs` (`Home::{lead, append_group}`'s unknown-outcome arm), `rust/crates/shard/src/multi/home.rs` (`Home::{settle_unknown, recover_lost}`, `HomeState::settle_unknown_behalf`), `rust/crates/shard/src/multi/xacts.rs` (`XactLedger::refused`, `lost`/`not_landed` deleted), `rust/crates/shard/src/multi/lost_xact.rs` (home's own stream only).
- obligation: A Held or terminal home appended on a holder's behalf whose append's outcome is unknown keeps its slot outstanding and its holder held, and is owed nothing again, until the appending seat's own `recover_append` answers the installed end E (or a successor home relearns it, X.37.2). The appender appends nothing until then, so E is that append's own: each such frame landed iff its log position <= E; one that landed is folded once, one above E is owed again as a refused one (at its reserved slot under the reserving epoch, else released and owed fresh, X.4). No holder's stream is read back on its behalf. Re-proves `RTDB.Multi.LostEnding`'s one-ending and lost-holds laws over this settlement in place of the `not_landed` read-back.
- maps-to: R87 X.37.3 (third bullet), SL′, X.4, X1-D, `lost-copy`, `global-gate`, `shard-tenure-fences`.
- mutation-controls: the unknown frame owed again at once, not recorded unknown, appender appends before settling, settlement from the highest unknown position, an unanswered recovery treated as an end, `lsn >= end`, unlanded frames dropped, landed frame not folded.

### X.19 first-open replay integration

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/writer/src/multi/{plane,seat}.rs`, `rust/crates/shard/src/multi/xacts/cutover.rs`, `verification/tla/XactCutoverReadOpen.tla`
- obligation: Every first-open seat scans its selected retained Home prefix before normal replay. The scan chooses the installed roster and propagates a typed refusal before any replay. The first writable open still needs the old owner seals and marker, and their ordering with the strict decoder.
- maps-to: R87 X.11, X.19, X.20 and X.24, `cutover-before-open-replay`
- mutation-controls: Sealed root or ended suffix skips the scan, replay extends beyond the scanned prefix, or a clean unmarked reader is made to wait for the marker.

### R87 X.37.4 checked-marker publication at the first writable open

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/control.rs` (`Home::append_checked_cutover`), `rust/crates/shard/src/multi/sharded/floor_cut.rs` (`Sharded::publish_checked_cutover`), `rust/crates/shard/src/multi/sharded.rs` (`start_shards`), `rust/crates/shard/src/multi/xacts/cutover.rs` (`owner_databases`, `scan_first_open`).
- obligation: A placed database's first writable open publishes CutoverChecked exactly once, on Home's data stream, at Home's timed grant of its own version (time = the version line's time at it), after the first-open scan passed over Home's prefix, every independent, retired and still-listed merged-giver database, and while the open's pause holds every owner grant; Z8's floor raise follows before the pause lifts. A placement carrying the marker is never re-scanned, so a successor (L4, D′) inherits it through the snapshot. Extends `XactCutoverReadOpen` with the writable publication step.
- maps-to: R87 X.24, X.37.4 points 1-4, Z3, Z8, `cutover-scan-covers-retained-givers`, `cutover-before-open-replay`.
- mutation-controls: a giver database skipped by the scan, a successor re-scans its lost predecessor, an untimed marker, a marker time not Home's grant, a second marker, publication outside the pause, a publication skipped, a marker on an owner stream.

### R123 X.19 owner scalar sections

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/tx/src/transact/entry.rs`, `rust/crates/shard/src/owner/writer/cross.rs`, `rust/crates/fold-persisted/src/history/custody_edep.rs`
- obligation: The committing coordinator and holder folds join the authenticated share's custody dependency into their registers at the Xact's logical version.
  Held, guard, refusal and void carry no custody dependency.
  Unstamped frames and checkpoints preserve PO-1.
- maps-to: R123 §10.x X.19, X.4, X.37.1, PO-1, `edep-xact-share`
- mutation-controls: Omit the share section or its fold, use the physical terminal version, omit its round-trip to the holder terminal, or eagerly admit the owner families.

### R123 flushed Place cover

- status: GONE BY DESIGN (2026-12-12 S2/C9, audit-16 stage 2 owner approval).
- CO-CARRY remains in the ordinary split and merge laws.

### R123 ordinary merge final custody dependency

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/remote/topology.rs`, `rust/crates/shard/src/multi/writer/adoption.rs`, `rust/crates/tx/src/replay.rs`, `rust/crates/fold-persisted/src/history/custody_edep.rs`
- obligation: An ordinary split copies the giver's as-of-Place dependency. An ordinary merge's Adopted joins the giver's final custody dependency over the retained root and every dependency through the installed end. Checkpoint and replay preserve the same contribution and omit its section for an unenrolled owner.
- maps-to: R123 §10.x.1, CO-CARRY, RG-merge, PO-1, `edep-merge-final-register`
- mutation-controls: Use the giver's Place or root cut as the final end, skip the suffix, reapply copied write stamps to the receiver, or eagerly write the section in an unenrolled root.

### R123 pinned custody dependency and masks

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/owner/reads/pinned.rs`, `rust/crates/fold-core/src/erasure/mask.rs`, `rust/crates/typed/src/read/work.rs`
- obligation: A pinned answer or registry refusal joins its selected owners at the cut and each admitted mask with scalar max, even when the owner history is capped before a mask entry.
- maps-to: R123 §10.x, CO-EDEP, mask non-rewind, `edep-pinned-cover`
- mutation-controls: Use the latest owner head, omit admitted masks, or open a refusing registry section before recording its owner.

### R123 Publish and scoped erase dependency routing

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/tx/src/transact/entry.rs`, `rust/crates/shard/src/multi/sharded/publication.rs`, `rust/crates/shard/src/multi/sharded.rs`, `rust/crates/writer/src/multi/erasure/scoped.rs`, `rust/crates/fold-persisted/src/ledger/erase_ledger.rs`
- obligation: Preserve the admitted dependency through Publish and the Xact commit and terminal. A durable scoped erase publishes the join of every admitted report, even one containing no rows, before the masking mark.
- maps-to: R123 §10.x, SHARD-v2 R56 K7–K8, `edep-publish-scoped-cover`
- mutation-controls: Omit the Publish stamp, drop an empty owner's stamp, take only one report, or accept a share stamp that differs from its ordered request.

### R123 birth, restore and succession dependency

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/fold-persisted/src/history/custody_edep.rs`, `rust/crates/fold-persisted/src/durable_roots.rs`, `rust/crates/shard/src/multi/fork.rs`, `rust/crates/shard/src/multi/loss/home_loss/successor.rs`, `rust/crates/shard/src/multi/writer/adoption.rs`, `rust/crates/tx/src/replay.rs`
- obligation: A composed birth or loss successor inherits the certified cut's dependency and joins the admitted client stamp at its first new version. A restore rewinds only the owner register and joins its client stamp at the marker.
- maps-to: R123b §10.x, mask non-rewind, `edep-birth-stamp`
- mutation-controls: Ignore the birth stamp, use a later owner dependency, stamp the old line, or add an empty envelope to an unstamped root.

### R123 stamped restore at head and wire cutover

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/writer/src/multi/restore.rs`, `rust/crates/log/src/scoped_head.rs`, `rust/crates/shard/src/multi/sharded/restore.rs`, `rust/crates/tx/src/replay.rs`, `rust/crates/tx/src/log_entry.rs`, `rust/proto/rtdb.data.v1.proto`, `rust/proto/rtdb.cell.v1.proto`
- obligation: A restore to head with a client stamp binds the request to one authenticated Beacon and joins it at its version across the owners.
  Omitting the stamp skips the append, and an admitted Beacon changes neither the incarnation nor the admitted masks.
  Reopening a parked or placed head preserves the dependency and recognizes the same retry without a duplicate append.
- maps-to: R123b §10.x.2, CO-EDEP, PO-1, `edep-restore-head-stamp`, `edep-wire-cutover`
- mutation-controls: Omit the stamped Beacon, append a Beacon without a stamp, rewind the register on the Beacon, reappend after a retry, or reuse a retired scalar tag.

### R120.1 owner lease continuation

- status: retired under the shard-seam S0 amendment to SHARD-v2 §12.3.
- LOST: the same-owner predecessor-key continuation and its separate continuation admission floor on the dormant acquisition path.
- REDESIGNED: live selected-owner retention goes through Home lease admission and installed-source pins.

### R120 seat lease tenure

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/owner/monitor/retention.rs`, `rust/crates/shard/src/multi/remote/seated.rs`, `verification/tla/OwnerReadLeaseReseat.tla`
- obligation: Preserve the physical frontier and start successor grace on each installed seat, including same-placement reinstallation.
- maps-to: audit 15 R120.1 and RL2, R87 X.35.1/X.35.3, `owner-lease-install`.
- mutation-controls: key by placement alone, ignore a physical installation, seed the successor from an unverified frontier.

### R120 client continuity over all selected owners

- status: retired under the shard-seam S0 amendment to SHARD-v2 §12.3.
- LOST: client-side owner reroute and retake with the earlier key and original maximum on the dormant acquisition path.
- REDESIGNED: live selected-owner retention goes through Home lease admission and installed-source pins.

### R120 lease admission at the installed writer

- status: retired under the shard-seam S0 amendment to SHARD-v2 §12.3.
- LOST: per-operation confirmation of the physical seat and admission of owner-issued keys on the dormant acquisition path.
- REDESIGNED: live selected-owner retention goes through Home lease admission and installed-source pins.

### R120 grace at the live trim boundaries

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/remote/seated.rs`, `rust/crates/shard/src/multi/sharded/roots.rs`, `verification/tla/OwnerReadLeaseReseat.tla`
- obligation: Preserve predecessor leases across the grace interval on each trim path, including the placed Home owner's covered segment drop.
- maps-to: audit 15 R120 §3.3, RL2, R87 X.35.1/X.35.3, `reseat-lease-wait`.
- mutation-controls: drop before grace ends, skip the local trim gate after a listed root, bypass Home's grace.

### R90 owner's durable cursor floor

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/floors/named_floor.rs`, `rust/crates/shard/src/owner/writer.rs`, `rust/crates/shard/src/multi/sharded.rs`
- obligation: Preserve retained history for every live cursor copy at its owner until its local keeper-witnessed deadline, including after a cursor advance.
- maps-to: audit 15 R120 §3.3 item 5, R87 R90, `scoped-cursor-floor`.
- mutation-controls: exclude cursor copies from retention, ignore the owner's keeper witness, read a different scope's clock.

### R120 grace at owner scoped anchor compaction

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/writer/scope_jobs.rs`, `verification/tla/OwnerReadLeaseReseat.tla`
- obligation: Preserve predecessor lease retention through owner scoped anchor compaction.
- maps-to: audit 15 R120 §3.3, RL2, R87 X.35.1/X.35.3, `reseat-lease-wait`.
- mutation-controls: compact immediately on a new installation.

### S0 local retention precedes Home trim registration

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/owner/monitor/retention.rs`, `rust/crates/shard/src/owner/reads/fresh.rs`, `rust/crates/shard/src/multi/{home/read_leases.rs,remote/seated.rs,sharded/roots.rs}`, `spec/shard.allium`.
- obligation: Prove that both own-log trim paths hold the local pin lock from the owner check through the drop, that owner deferral leaves Home free to grant an otherwise admissible lease below the proposed frontier, and that a live Home lease prevents both the owner's trim and advancement of the local frontier.
  Prove that successful registration precedes local frontier advancement and physical drop, without weakening the X.35.1/X.35.3 grace and clock bounds.
- maps-to: shard-seam S0, R107, X.35.1/X.35.3, `OwnerChecksRetentionBeforeRegisteringTrim`, `lease-vs-trim-race`, `reseat-lease-wait`, `owner-read-lease-pins`.
- mutation-controls: register at Home before the owner check, bypass Home, drop the local lock early, advance the local frontier after a Home refusal, omit local frontier advancement or skip the reseat grace.

## SHARD decision 10: capacity survives a prepared Home reopen

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/format/src/log_record/wire/shard.rs` (`prepare`), `rust/crates/fold-persisted/src/history/shard_placement.rs` (`fold_frame`, `placement_snapshot`, `from_snapshot`), `rust/crates/writer/src/pipeline.rs` (`placed_shards`), `rust/crates/shard/src/multi/plane.rs` (`start`).
- obligation: Preserve the chosen width on the logical database's own line from the durable first Prepare through a crash before Stream and through later checkpoints. The width includes the receiver. A Prepare without it refuses before registration can be folded, and neither a later Prepare nor an over-capacity Split can increase it.
- maps-to: SHARD decision 10, SHARD-v2 §2 and §5.1 K3 and X12, `spec/shard.allium`, `FirstSplitLiveScan`.
- mutation-controls: accept a missing field, discard the field at checkpoint, infer the width from the receiver, or admit a later Prepare at a larger width.

### Signed position and key-home cutover

- Prove that a fresh grant round's maximum signed time bounds its own `not_durable_before(p)` and that the grant's predecessor and admitted floors can only increase the assigned instant.
- Prove that a later append acknowledgement cannot participate in any before-fence decision.
- Prove that each conservative stamp minimum is joined by maximum at the fold, including an idle Beacon, and becomes a committed floor inherited by successors.
- Bind the segment identifier to the frame commitment and check it again against the actual segment when opening the frame.
- Preserve the key-home settlement law when a delayed create follows a lineage retirement or a regional write returns ambiguously.

### R87 step 0a Home resume after checkpointing tenure

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/home/resume.rs`, `verification/rtdb/RTDB/Multi/HomeResume.lean`, `spec/shard.allium`.
- obligation: Show that the epoch used for Home resume includes the last tenure row of the opening placement fold even if the replay suffix carries no Lease or Mark.
- maps-to: R87 step 0a, SHARD-v2 §7 V9′, `home-resume`.
- mutation-controls: tenure rows lose the home_epoch seed.

### Base reservation record and register

- status: todo
- files: `rust/crates/{format/src/log_record/wire/reservation.rs,fold-persisted/src/history/reservation.rs,shard/src/lifecycle.rs}`, `spec/{history,shard,writer}.allium`.
- obligation: Preserve durable turn, stock and replay laws after the journal leaves placement.
  Show that the same record and reservation checkpoint bytes reconstruct the original grant and that a restore dominates every pre-restore issued sequence.
  Establish that a reservation record or admission of either of its base families cannot select the placed path.
- maps-to: SHARD-v2 §9, R40, R60 §3, seam decisions 4, 16 Q2, 17 Q1–Q3, `reservation-order`, `shard-lifecycle-guard`, `ReservationBookR40`.
- mutation-controls: treat the shared operation family or reservation snapshot as placed, omit the placed issued floor, accept a legacy placed field as a base snapshot, or skip folding an acknowledged reservation.

## Critical record extension and installed Home replay

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/format/src/log_record.rs`, `rust/crates/shard-proof/src/record.rs`, `rust/crates/log/src/segment_log.rs`, `rust/crates/tx/src/replay.rs`, `rust/crates/shard/src/multi/replay.rs`
- obligation: a seal-valid critical operation of an uninstalled interpreter halts at its physical position with the exact applied prefix and typed refusal, without equivocation, successful-verdict caching, withdrawal, plaintext or puncture.
  An installed interpreter still verifies the full canonical payload.
- maps-to: `spec/history.allium` critical operation contract, `spec/shard.allium` authenticated catalog selector, and seam decisions 15, 16 and 16.1.
- mutation-controls: treat ShardOperation admission as placed, retain a second digest, admit tag 59, skip the installed canonicality check, or turn the uninstalled refusal into either a successful opening or a commitment fault.

- status: todo
- files: `rust/crates/tx/src/log_entry.rs`, `rust/crates/format/src/log_record.rs`, `rust/crates/shard-proof/src/record.rs`, `rust/crates/shard/src/multi/sharded/scoped_erasure.rs`, `rust/crates/writer/src/pipeline/writer/row_deadlines.rs`
- obligation: installed record facts preserve exact masking, suspension classification, hold admission, share deadlines and copied reaction custody; the scoped ledger still publishes the granted prefix under its own mark.
- maps-to: SHARD decision 16, R12, R56 K7–K8, R73; Writer.Suspension and Multi.CrossFold.
- mutation-controls: uninstalled placed projection, omit the local share or a writing participant, copy treated as a coordinator decision, void exposes writes, omit the scoped ledger's inherited origin.

- status: todo
- files: `rust/crates/shard/src/placement/apply.rs`, `rust/crates/fold-persisted/src/head.rs`
- obligation: the shard runtime applies Place at the admitted version without advancing the transaction cut, preserves the first trail leaf's placed table set and retains the giver's root until adoption.
- maps-to: SHARD-v2 R60 P1 §3 and R79 §3.1.
- mutation-controls: skip the first placement's table seed, recount the retiring giver, or apply Place at the transaction cut rather than its frame version.

- status: todo
- files: `rust/crates/shard/src/write/agreement.rs`, `rust/crates/tx/src/log_entry.rs`
- obligation: the protected and positioned readers open an operation with the same signed controls and return the admitted opaque bytes across the base boundary.
- maps-to: SHARD decision 16, R87 X.11 and XT-TIME, R79 §3.1.
- mutation-controls: return synthesized extension bytes, skip the positioned check or admit an uninstalled record.

## Head register H4 checkpoint codec

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/shard/src/head_extension.rs, rust/crates/fold-persisted/src/catalog/pages/root.rs, rust/crates/fold-persisted/src/history/shard_placement.rs
- obligation: installed placed checkpoints record and restore the same trail, anchor page and merge retirement projection at one cut, and never-placed checkpoint bytes are independent of whether the shard codec is installed.
- maps-to: SHARD-v2 §5.1 §2, R60 P1 §3, HT, and seam decision 17 Q1/G6
- mutation-controls: skip the anchor page, skip the trail floor at open, and allow the base codec to open the placed section

## Head register H3 replay dispatch

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/tx/src/replay.rs, rust/crates/shard/src/multi/replay.rs, rust/crates/shard/src/head_extension.rs
- obligation: an installed placed runtime derives stream admission from the opening checkpoint and refuses an early Control or Held before the witness and applied position advance.
- maps-to: SHARD-v2 §2 and §4 X11, R87 HC2, and seam decisions 5 and 10
- mutation-controls: treat an admitted family as a Prepare and omit the Control predecessor check

## Head register H5 restore and floor

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/fold-persisted/src/history.rs, rust/crates/shard/src/head_extension.rs
- obligation: restoring a carried row address or custody dependency uses the epoch of the placed fold at the open cut, and a durable floor raise prunes the Mark and hold trails together.
- maps-to: SHARD-v2 A13, HT, R61, R79 §3.1 CR6 and seam decision 17 G3 and G8
- mutation-controls: skip pruning after scalar floor fold and validate carried addresses at an aligned epoch

## Record-family interpretation boundary and binding replay

- status: todo
- files: `format/src/log_record.rs`, `shard-proof/src/record.rs`, `shard/src/write/placement.rs`, `shard/src/write/receipt.rs`, `tx/src/log_entry.rs`, `tx/src/transact/state.rs`.
- obligation: Preserve the authenticated operation bytes through base custody, and move only the typed projection and dispatch to the installed runtime.
  The interpreted transaction payload, physical Control position, and predecessor checks remain those of the original committed frame.
- maps-to: SHARD-v2 §4, R63, R79 §3.1, and record-family decisions 16 and 16.1.
- mutation-controls: Give the base a typed operation, ignore a critical extension, re-encode a different copied entry, replace the coordinator's transaction with a participant's, or skip the copied binding check.

## K11 family-head witness model

- status: written (this commit), execution owed to the owner phase.
- `verification/tla/FamilyHead.tla` models independent regional preparations and one witness-selected journal.
  Recover the exact candidate from its original revision after later commits, and require quorum-backed selection for reads.
- The purge and shipping scenarios keep a pre-close seal, forced tenure fence, attached-version hold, exact output reopen, catalogue coverage, dirty restore, and exact bucket settlement on that same journal.
  Each case abstracts page and bucket evidence to finite facts.
- The #15 publication scenario adds the catalog diff, root and inventory visibility, intervening reach additions, allocation closure and exact segment/seal effect controls to the same journal.
  The #10 binding scenario adds source-proof scope, keeper witness freshness, the retired-through floor and carried historical issuance proof.
- Use the baseline, mutation and progress witness cases in `verification/cases/tla-FamilyHead.json`.

## Head register H10 owner segment leaf relocation

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/history/src/mark_fold.rs, rust/crates/shard-proof/src/segment.rs, rust/crates/fold-persisted/src/history/shard_placement/mark_fold.rs
- obligation: the raw checkpoint leaf opens to the same placed evidence, Merkle domain and byte encoding, and epoch ordering survives reopen.
- maps-to: R79 §3.2 S1 and S2
- mutation-controls: index a barred epoch, retain an entry superseded at its base and alter the segment-domain digest


## Head register H10 restore hook

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/fold-persisted/src/history/restore.rs, rust/crates/shard/src/head_extension.rs, rust/crates/tx/src/replay.rs
- obligation: compose the base lineage rewind and reservation fence with the shard incarnation under the same authenticated marker on live and replay paths.
- maps-to: SHARD-v2 R60 §3, R79 §6 and seam decision 17 Q2
- mutation-controls: omit either shard or journal effect, replace the lease bound with zero, or use the logical version for the Home log position


## Head register H10 collection and erasure inventory

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: rust/crates/erasure/src/passes/collection/history_floor.rs, rust/crates/erasure/src/passes/erasure/plan.rs, rust/crates/shard/src/head_extension.rs
- obligation: require collection evidence from all known and root-listed owner epochs, and carry the authenticated stream identity into the erase family membership.
- maps-to: SHARD-v2 R1, R5c and R53
- mutation-controls: skip a listed owner, certify an earlier epoch, or strip an independent owner stream

### S2 selected birth deadline composition and typed owner wake

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/cell/src/lifecycle/seats/fork.rs`, `rust/crates/shard/src/database_runtime/birth_deadlines.rs`, `rust/crates/writer/src/runtime.rs`, `rust/crates/shard/src/multi/sharded.rs`
- obligation: Preserve the registered cut and every holder's deadline source through lifecycle selection and child adoption, including re-purge before adoption and independent owner replay before Home accepts work after wake.
- maps-to: SHARD-v2 R60 P1 §4 seam D, RE5(b), R73, R61.
- mutation-controls: Bypass the selected lifecycle, omit the loss composition's owner listings, omit inherited re-purge, or skip waking the independently logged owners.

### S2 fork parent certificate issuance

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/cell/src/lifecycle/seats/fork.rs`, `rust/crates/shard/src/database_runtime/fork_certificate.rs`
- obligation: Preserve the Place boundary and bind the carried birth certificate to the parent's cut and incarnation when issuer selection uses the authenticated runtime.
- maps-to: SHARD-v2 R79 §3.3 and §6, SHARD decisions 3 and 12.
- mutation-controls: Bypass the selected lifecycle, reuse a roster taken before Mark, or take an independently supplied retained roster.

## pc-d2 F1 placed write admission

- status: retired (S3E, GONE-WITH-MECHANISM)
- former status: todo
- files: `rust/crates/shard/src/multi/sharded/submission.rs`, `rust/crates/shard/src/owner/{port.rs,writer/entry.rs}`, `rust/crates/cell/src/shard_node/forwarded.rs`, `rust/crates/host/src/database_runtime/seat_requests.rs`, `verification/rtdb/RTDB/Multi/WriteKinds.lean`.
- obligation: Replay a matching retained placed Submit before Home epoch or grant admission, and preserve uncertainty about prior use when an admission or seat check turns a keyed write away before the owner's decision.
- maps-to: `spec/shard.allium`, pc-d2 F1 and SHARD-v2 §1 and §7.
- mutation-controls: Move epoch admission before receipt lookup or remove the prior-use marker from the stale epoch, expired grant or moved-seat refusal.

## Head register H10 shard-owned fold

- status: todo
- files: `fold-persisted/src/history/head_arm.rs`, `shard/src/shard_placement.rs`, `shard/src/shard_placement/mark_fold.rs`, `shard/src/head_extension.rs`, `fold-persisted/src/catalog/pages/root.rs`
- obligation: Preserve common checkpoint bytes for an absent arm and the placed trail and canonical equality across a checkpoint round trip.
  The same admission selects the codec for opening, checkpointing and replay.
  Keep SegmentEntry byte layout, hash domain and epoch supersession through the typed fold.
- maps-to: seam decisions 16.1 and 17, SHARD-v2 R57 §7, R79 §3.1–3.2 and CR6.
- mutation-controls: Select placed for the reservation family, decode the retired mixed family, omit the trail from equality or the budget, or index a zombie owner's segment.

## S3E P1 aligned loss succession

- status: todo
- files: `rust/crates/history/src/frame_facts.rs`, `rust/crates/cell/src/seal_history.rs`, `rust/crates/adapter-server/src/protocol/seal_evidence.rs`.
- obligation: An aligned succession end matches the expected link and authenticates a singleton birth of the chain's database whose `SucceedsLoss` origin has a surviving cut and whose signed aligned version lies strictly above its physical position.
- maps-to: `spec/history.allium` `RecordInPlaceRestore`, SHARD-v2 R60 RV2, S3E R3 and D3.
- mutation-controls: `verification/rtdb/shell_gate.py::test_a_loss_successor_restore_chain_ends_at_its_signed_birth_at_f_prime`.

## S3E P2 first-open schema admission

- status: todo
- files: `writer/src/pipeline/{replay,seat}.rs`, `shard/src/multi/xacts/cutover.rs`, `tx/src/replay.rs`.
- obligation: Replay checks the base inventory before interpreting a tail admission. A placed opening checks the selected committed prefix before replaying placed history, including when ordinary replay first established placement above the opening checkpoint.
- maps-to: S3-R9 R18, R87 X.24, `spec/catalog.allium` and `spec/shard.allium`.
- mutation-controls: Scan before authenticated placement, skip tail schema admission, scan a shorter prefix at handoff, or bypass the writable opening check.
