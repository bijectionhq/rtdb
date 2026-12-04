# Proof tasks

Codex agents implement the proofs; Claude lanes write source, specs and tests only (owner, 2026-12-04, PROOFS-v1).
A source lane that changes code a proof mounts appends a task here instead of editing Verus, Lean or TLA, and keeps only the mechanical `area.json` path re-points the pre-push binding check needs.
No prover runs until the final pass: a written task names its checker command in the commit's `Verify:` trailer and in `VERIFY-DEBT.md`.
`status:` is `todo`, `claimed`, or `written <sha>`.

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
- status: todo
- question: `db/src/domain/collection.rs:183` skips an uncovered destroy, and `:648` proceeds with disposal after that successful scan.
  For a childless founder with no other pending work, `:765-769` includes the erase-progress prefixes in the sweep, and `:843-844` removes the manifest and birth before the remaining-due check at `:848`.
  The check protects the lineage key but runs after the birth deletion that `OwedDestroysOutliveNoLineage` also forbids while a destroy is owed.
  Which guard should prevent that deletion and preserve the revocation evidence until discharge?
- files: `collection/custody-due` record writer and executor, `erase_ledger::MaskedThrough`, the key-home destroy (`538d2899b2`, `adee66a136`, `2dab06fb12`)
- obligation: no disposal removes a lineage's domain while an unexecuted custody-due record remains; a destroy executes only once its revocation is durable and the origin's masking mark covers it; hence no reader meets a destroyed key before a revocation explains it, and a missing key with no revocation or erase still Faults.
- maps-to: `dev/doc/gc.allium` `OwedDestroysOutliveNoLineage`; the missing-key law (`explain_missing_key`, 161289a7b1)
- mutation-controls: destroy before the mark advances; disposal ignoring a due record; revocation acked before the due record is written.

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
- status: todo (ongoing)
- question: the writer and erasure code still resides in `rtdb-db`.
  The static scan finds the existing log mounts and their mutation sites.
  Which landed sub-fold interfaces and predecessor lifecycle areas should the new bindings preserve when the rest of the split lands?
- FoldMeta sub-folds (landed `8daa5f988a`, `821e6a9609`, `bb1bc5bade`, `23e01417eb`, `f15a034fb2`, `495763d88e`, `1c1f83c00c`, then `25f0c548d6`, `eacaca1e30`, `1fd26185fb`): `FoldMeta`'s state is now `Head`, `Lineage`, `StoreFence`, `Custody`, `Retention`, `Erasure`, `Definitions` (`fold_meta/definitions.rs`), `Attachments` (`fold_meta/attachments.rs`), `FormatFloor` (`fold_meta/format_floor.rs`) and `Source` (`fold_meta/source.rs`); nothing is held flat.
  The root encoding goes through `FoldMetaWire` (`fold_meta.rs`), a field-for-field copy of the old layout, so the CBOR bytes are unchanged; `the_root_encoding_keeps_the_field_order` pins the key order.
  No Verus area mounts `fold_meta` today (`check_verus_bindings.py` is clean), so nothing needed re-pointing.
  `FoldMeta::apply_effect` is now a dispatcher: each effect goes to a method on the sub-fold it changes, passed the head `Cut` (or its database id and position) rather than reading it: `Custody::{create_group, revoke_group, reserve, activate, apply_release}`, `Retention::{apply_scoped, set_window, pin_fork, release_fork, apply_pin, release_pin, expire_pins}`, `StoreFence::{apply_writer_fence, apply_writer_handoff, apply_writer_claim, raise_history_floor, retain_hold, release_hold, expire_holds}` (the writer transitions in `store/writer.rs`), `Lineage::materialize`, `Head::witness`, `Definitions::define`, `Attachments::{attach, detach}`, `FormatFloor::raise` (through `FoldMeta::raise_format_floor`) and `Source::{bind, advance, unbind}`.
  `Witnessed` is the one effect that changes two sub-folds, `Head::witness` then `Retention::expire_pins` over the new bound, inside the same clone, so the swap stays atomic.
  The fold area's obligations should split along the sub-folds: each sub-fold's step preserves its own invariants (custody group lifecycle, erase deadline monotonicity, Store-fence epochs, pin and hold expiry, fork caps and restores, the format floor's monotonicity, the source cursor's owner and `bound_at` checks), the dispatcher routes every `FoldMetaEffect` variant to exactly the sub-folds named here and leaves the others unchanged, a refusal leaves the whole value unchanged, and `fork_child` and `restored` carry each sub-fold as their `(1)`/`(2)`/`(3)` annotations state.
- files: every `verification/rtdb/*/area.json` whose mounts the wave-1 and wave-2 moves touched beyond a path re-point: the `fold` area against the FoldMeta sub-folds; the lifecycle areas against `CellLifecycle`'s pure decisions; areas mounting `rtdb-db` modules now in the writer, erasure and log crates.
- obligation: each area's obligations hold over the moved code, split along the new boundaries where the code split.
- maps-to: `dev/doc/crate-graph-target.md`
- mutation-controls: each area keeps its existing controls, re-pointed.

## P8 Later, when their source lands
- status: todo (blocked on source)
- Predicate erase with forks and ERASE-INFLIGHT (w5-perase): now its own task, P15.
- External sources exactly-once (SOURCES-v1): now its own task, P9.
- Per-page erase patch (`59a5cb1a52`, `7c53d66c1f`, wiring pending): reads unchanged at every cut; no erased value in data, stats, blooms or bounds.
- Areas retired by the non-Multi deletion: delete or re-point every area mounting replication intake, the classic logs or native v1.

## P9 External sources ingest exactly once
- status: todo (the PostgreSQL and Kafka Connect drivers now use `IngestPort`)
- question: The replay law says no row that the erase matched commits, while `db/src/multi/ingest.rs` applies the replay filter to `SourceWrite::Put` and emits `SourceWrite::Delete` without it.
  An upstream deletion of a matching ID can therefore commit on replay below the erase's cursor.
  Does this part of the law cover puts, as "Replay over an erase" in `dev/doc/multi-external-sources.md` does?
- files: `rust/crates/index/src/fold_meta/source.rs` (`SourceCursor::admits`, `advanced_by`, `Source::bind`, `Source::advance`), `rust/crates/tx/src/transact/source.rs` (`ingest_key`, `check_source_command`), the `AdvanceSource` and `BindSource` arms of `check_publication` in `rust/crates/tx/src/transact/state.rs`, `MultiDatabase::ingest` in `rust/crates/db/src/multi/ingest.rs`, and `rust/crates/node/src/multi_serving/source_ingest.rs`; `ReplayErase` and `replay_erases` in the same file, and `Entry::source_cursor` in `rust/crates/db/src/domain/erase_ledger.rs`.
- obligation: for any upstream sequence and any interleaving of crash, park, roll, move, failover, fork and restore, every upstream row at or above a binding's start cursor commits at most once, and every row an upstream acknowledgement covered commits exactly once; a record commits a batch's rows and its `AdvanceSource` together or neither; the folded cursor never moves backwards except by a rebind; a batch read under a replaced binding commits nothing; only the binding's owner advances its cursor, so a fork child ingests nothing until bound; a restore stops ingest until a rebind; and a replay below any erase's recorded cursor, whether after a restore or a rebind at an explicit cursor, commits no row that erase matched and drops no row it did not.
- maps-to: `dev/doc/multi-external-sources.md` "Exactly-once argument" and "Replay over an erase"; `allium/rtdb-multi.allium` `IngestCommitsRowsAndCursorTogether`, `SourceRunsOnlyOnItsOwnersWriter`
- mutation-controls: `admits` with `>` in place of `>=`; `advanced_by` that takes `end` instead of the maximum; an ingest key without `bound_at`; `Source::advance` without the `bound_at` check; acknowledging upstream before the append returns; a replay filter skipped when the rebind names an explicit cursor — each must fail.

## P10 Read admission shell after the native transfer deletion
- status: written 4f16eacb51
- files: `verification/rtdb/shells/view-cache.json` ("read admission selects the cut and checks erasure on the same head"), `MultiServing::admit_read` in `rust/crates/node/src/multi_serving.rs` (w5-custody D5)
- obligation: read admission resolves the cut and checks erasure masking on the same head it returns; the shell regex was re-pointed only to drop the deleted `require_local_custody` gate, and it still names `require_erasures_rewritten` where the code calls `require_erasures_masked`, so re-bind it to the code.
- maps-to: `dev/doc/db.allium` read admission
- mutation-controls: resolve the cut on one head and check erasure on another; skip the erasure check.

## P11 A later erase masks; it no longer refuses
- status: todo
- question: The law says `Ref` omits every entity erased at or before `seen`, while `index/src/lineage_erasures.rs` `ErasedIids::erases` and `dev/doc/db.allium` mask versions through that erase's admission time.
  For a put at 10, an erase at 20, and a put of the same entity at 30, the read at `cut = seen = 30` retains the last put.
  Should the `Ref` law state omission of the versions covered by an admitted erase, preserving later puts?
- files: `rust/crates/temporal/src/event_step.rs` (`admit`, `admit_genesis`; `Admission` is now `Skip | Apply`), `rust/crates/query/src/read_capture.rs` (`ReadAdmission::admitted_erasures`, `AdmittedDatabase::from_capture`, `DatabaseCapture::set_reads`); the Verus areas `verification/verus/temporal` (`laws.rs` `later_erasure_is_a_refusal_only_through_the_admission_head`, `link_projection.rs` `admit`, `admission` and `admission_projects_to_the_link`) and `verification/verus/temporal_admission`; the Lean link `verification/rtdb/link/areas/temporal` (`link_admit`, `link_admission`, `link_answer`, their `specs.json` rows and controls); the Lean core `RTDB.Core.Temporal` (`Fold.lean` `Admission.refuse`, `admissionRefuses`, `admit_refuses`, `answer`'s `.erasedUnderView`; `Refusal.lean`, `Ref.lean`, `OrderedRead.lean`, `FoldRows.lean`, `Controls.lean`) and its users (`Query/ReadAdmission.lean`, `Read/Changes.lean`, `Erase/Views.lean`, `Erase/Temporal.lean`, `System/Execution/ErasureRead.lean`, `System/Assumptions/ErasureHeldView.lean`, `System/Default/ReadRepresentation.lean`, `Repr/Range.lean`, `Repr/Catalog/RangeRefinement.lean`); the trace generator `RTDB/Trace/Temporal.lean` and `verification/traces/temporal.tsv`, which still emit `expect-refuse`.
- obligation: masking, not refusal (E3, owner-approved; ERASE-INFLIGHT bounds it).
  Drift MUST be resolved by re-proving masking; restoring refusal semantics in any artefact is a regression, not a fix.
  Drifted artefacts, each to be re-proved or deleted: the Verus `temporal` area (`laws.rs` `later_erasure_is_a_refusal_only_through_the_admission_head`, `link_projection.rs` `admit`, `admission`, `admission_projects_to_the_link`) and its `area.json` mutation controls, any of which still targeting `refuse_if_erased`, `crossing_erasures` or `scan/admission.rs` (deleted in 98c2183b02) must be re-targeted or removed; the Verus `temporal_admission` area; the Lean link lemmas `link_admit`, `link_admission`, `link_answer` with their `specs.json` rows and controls; the Lean core lemmas `Admission.refuse`, `admissionRefuses`, `admit_refuses` and `answer`'s `.erasedUnderView` branch, and every user listed under files; `RTDB/Trace/Temporal.lean` and `verification/traces/temporal.tsv` (`expect-refuse` rows).
  Law: `admit` applies an event iff `time <= seen && !already_erased && (erase || (time <= cut && time < cap))`, so an erase in `(cut, seen]` applies and masks its entity's prior versions rather than refusing; `admit_genesis` applies only an erase at or before the head; a read admitted at `(cut, seen)` answers `Ref` over the history at `cut` with every entity erased at or before `seen` omitted, never `rtdb/erased-under-view`; the trace's refused rows become empty answers.
- maps-to: `verification/kernel/6-erasure.md` ER-2; `dev/doc/fts.allium` `CapturedReadAdmission`; `dev/doc/tx.allium` read-basis note; `verification/kernel/3-temporal.md` OD-T1, T4 and G11.2 (still state the refusal; rewrite them with the proof); `dev/doc/rtdb-engine-proof-properties.md` TD5.
- mutation-controls: the re-pointed `area.json` controls `ignore_later_erase` (erase Skips), `admit_erase_past_the_head` (erase past `seen` applies) and `erase_obeys_cap` (erase gated by the cap) must each fail; add one that drops `already_erased` and one where an erase past the cut Skips instead of masking.

## P12 Serving shells over the ServingDriver role split
- status: written c58e6f54e3
- files: `verification/rtdb/shells/view-cache.json` and `verification/rtdb/shells/change-feed.json` against `rust/crates/node/src/multi_serving.rs`, `rust/crates/node/src/serving.rs`, `rust/crates/node/src/serving/default.rs` and `rust/crates/flight-sql/src/v1/query.rs` (w5-iface: `6763f7aa1a`, `d5d7eb24f3`, `bcd6c68c4b` and the custody, store surface and lifecycle slices before them); `verification/rtdb/shells/default-writer.json` against `rust/crates/storage/src/log/mod.rs`, whose three dropped `Log` flags it never named.
- obligation: no file moved, so no path was re-pointed; the methods those shells' regexes bind (`admit_read`, `open_query_head`, `open_query_view`, `confirmed_head`, `open_first_batch`) kept their bodies, but `transact`, `tx_status`, `changes`, `watch_applied`, the custody verbs and the store verbs now sit on role impls (`Writer`, `Feed`, `Workload`, `Custody`, `StoreSurface`, `Lifecycle`) that a driver hands out as `Option<&dyn _>`. Re-check that each shell still binds the code path a request takes through the role it now goes through, and that an absent role refuses with the code the shell's obligation assumes.
- maps-to: `dev/doc/crate-graph-target.md` "`node::ServingDriver` (65 methods) splits by role"; `dev/doc/db.allium` read admission
- mutation-controls: a `Feed` that serves `changes` from a head other than the admitted one; a `Writer` accessor returning `None` on a writable attachment; a driver whose absent `Custody` reads as admitted rather than refused — each must fail the bound shell or its law.
- Flight now selects `Lifecycle` directly for adapter erase. Update the view-cache shell rule for that call site and mutate capability admission to confirm the rule catches a bypass.
- Bind the change-feed shell to `Changes::poll_workload` and its Flight caller. The poll must mark applied progress before re-admitting the exact read root on every attempt and call the workload capability at that admitted cut.
- Bind the unscoped Flight change-feed rule to `Feed::changes_with_delivery`, where the read must run inside the same plaintext context returned for delivery.

## P13 A seal re-checks its keyring per object
- status: todo
- question: `storage/src/sealing/keyrings.rs:372` checks the lease at assignment and discards its expiry.
  `storage/src/sealing/unit_store.rs:150-160` then queues a blocking job, opens the file and parses its layout before encryption.
  A job delayed past the lease can therefore start sealing with the expired keyring.
  What enforces the lease at encryption time for that path?
- files: `rust/crates/storage/src/sealing/keyrings.rs` (`PublicationKeys::assign`, `UnitKeyrings::lease`) (w5-custody S3)
- obligation: every object a publication seals after its first is sealed only under a keyring leased within `L_KEY`, so no object is sealed under a keyring retired, or a lineage destroyed, more than `L_KEY` before the seal.
- maps-to: `allium/rtdb-multi.allium` the publication keyring lease sentence; `verification/kernel/6-erasure.md` keyring row
- mutation-controls: reuse the keyring cached at creation; lease only new ordinals, not a retried object; skip the lease once the publication is past its second object.

## P14 Shell-gate rules already failing on main
- status: written d48ae83b5e
- files: `verification/rtdb/shells/multi-replay.json`, `verification/rtdb/shells/view-cache.json`; the code each rule binds is listed below at the line it sits on at `527864e579`.
- obligation: re-point each rule to the code that now carries its claim, or record why the claim no longer holds; `python3 verification/rtdb/shell_gate.py` then passes. The code moved under them by rename or added guard, not by dropping the claimed step:
  - multi-replay "open bounds each retained frame by the selected end before decoding it": the rule expects `async fn open(stream:`; `rust/crates/db/src/replay.rs:419` is `async fn open(db_log: &DbLog, catalogs: &Catalogs, end: Lsn)` since `084e1097f0` renamed the stream to the log. The bound, the expected-position check and `decode_charged` are still there at `replay.rs:444-449`.
  - view-cache "a mirrored head takes the confirmed path if the journal cannot agree through it": the rule expects `if !live.agrees_through(mirrored.committed_head)? {`; `rust/crates/node/src/multi_serving.rs:548` is `if !live.agrees_through(mirrored.committed_head)? || !mirrored.ledgers_unchanged().await? {` since `01d391d657` added the ledger check, so the claim now has a second disjunct the rule should name.
  - view-cache "read admission selects the cut and checks erasure on the same head": the rule expects `cut::require_erasures_rewritten(…)` and `CustodyScan::at(&head.meta,`; `multi_serving.rs:555-559` calls `cut::require_erasures_masked(head, selected, &source.reads)` and `CustodyScan::at(&head, …)`. P10 owns the obligation; this is only the binding.
  - view-cache "the domain opens a residence under its discovered fork family": the rule expects `MultiDatabase::open(options, stream,`; `rust/crates/db/src/domain.rs:281` is `MultiDatabase::open(options, db_log, Arc::clone(&self.options.clock))` (`084e1097f0`). The lineage lookup and `confined_to` at `domain.rs:256-269` are unchanged.
  - view-cache "the residence makes its buffer pool from its confined unit store": the rule expects `Ok(Self { stream, options, store, buffers,`; `rust/crates/db/src/multi.rs:457-461` is `Ok(Self { db_log, options, store, buffers,` (`084e1097f0`). The store and pool at `multi.rs:438-439` are unchanged.
- maps-to: `dev/doc/db.allium` read admission and replay; `allium/rtdb-multi.allium` residence
- mutation-controls: each re-pointed rule must still fail on the mutation its claim forbids: replay decoding a frame past `end`; a mirrored head returned when the journal disagrees or a ledger moved; erasure checked on another head than the cut's; a residence opened outside its founder's family; a buffer pool over a store other than the confined unit store.

## P15 A predicate erase reaches fork descendants, and work in flight from before an erase is bounded
- status: todo (source landed in `a0b06b37bb` and `cc3cc38fbd`; the per-erase recorded bound and the scope-only entry in `481d96173d`, and the key gate over unrooted members in the commit that extends this task)
- answered: `index/src/lineage_erasures.rs` `add` keeps only the latest `t_e` per IID, but `inflight_until` keeps every erase's recorded deadline by its `t_e`, so no earlier deadline is lost.
  `earliest_unheld_deadline` now takes, for each missed IID, the minimum recorded deadline over every `t_e` above what the basis masks it through, up to the retained one, falling back to `unrecorded` for the retained `t_e`.
  That covers the earlier missed erase's deadline; another erase admitted in that range may make it earlier still, which only re-bases the read sooner.
- question: The range scan addresses (7b) and (8), but (7) also says a read is served while the witness has not passed the deadline of a missed erase.
  If the basis holds A's erase at 100 and B's at 200, and misses only A's new erase at 300, `earliest_unheld_deadline` includes B's already-held deadline in `(100, 300]`.
  With B's deadline earlier than A's new one, the read re-bases before any missed erase's deadline.
  Should (7)'s serving guarantee use the conservative aggregate deadline instead?
- files: the pure decisions in `rust/crates/db/src/domain/erase_predicate.rs` (`Resolver::complete`, `Resolutions::{complete, all}`, `PredicateErase::{read_resolve, job_resolves, key_spent}`, `key_id`); `rtdb_types::ErasePredicate::{matches, matches_handle, over_keys}` and `TypedRange::{between, contains_handle}`; the resolution and key-spend steps `resolve_predicate_roots` and `spend_predicate_key` and `resolve_before_disposal` of `ErasePlan` in `rust/crates/db/src/domain/erasure/plan.rs`, and `Entry::{scope, predicate, inflight}` with `subjects` in `rust/crates/db/src/domain/erase_ledger.rs`; the scope-only erase (`Op::EraseScope`, `Effect::EraseScope`, `OwedNotice::with_scoped`) and its use in `MultiDatabase::erase_rows`; and the in-flight bound in `rust/crates/index/src/erase_inflight.rs` (`EraseInflight::{new, recorded, deadline}`, `require_within`, `InflightBasis::missed`, `Missed::deadline`), `LineageErasures::{record_inflight_until, earliest_unheld_deadline}`, `Erasure::erases_above`, `MultiDatabase::recorded_inflight` and `MultiServing::check_erased_since`. Extend the ER-n laws of `verification/kernel/6-erasure.md` §4.7 with them.
- obligation: (1) the union an entry masks names only entities the predicate holds, and every version at or below t_e of such an entity that any database of the scope, or a fork of it taken later, will ever hold; (2) what the union masks of a database's versions at or below t_e is independent of the order in which resolvers ran; (3) a resolution counts as complete only when a writer made it or the job made it from a root cut at or after t_e; (4) every scope member, rooted, rootless or disposed, has a complete resolution before the predicate key is destroyed, every rooted one is covered, and no record outside the sealed predicate holds a value it names; (4c) disposal never outruns resolution: a database of the scope is tombstoned only after its complete resolution of every predicate erase naming it is recorded, and a deferred disposal within `DEADLINE_MARGIN` of the erase's deadline raises an incident; (4d) a read that must resolve a predicate whose key is destroyed is refused and raises an incident, never answered unmasked; (4a) no root or checkpoint a fork can still be cut from, of the issuer or any descendant, within W_max, needs the predicate after the key is destroyed: every version it holds at or below t_e that the predicate matches is named by the entry or a recorded resolution; (4b) a predicate that names no row of an issuer with a fork child records an entry naming the predicate, the scope and t_e with no issuer iids, which is resolved, masked and spent by exactly the rules of a non-empty one; (5) a retry seals under the same key; (6) a typed range between ids of two variants, and a predicate of no ranges, are refused; (7) work whose masks miss an erase is never served once the lower bound of a fresh keeper witness passes that erase's t_e plus the `T_INFLIGHT` its entry recorded, and is served while the witness has not passed it; (7a) for each erase the bound enforced equals the bound its receipt stated, whatever the cell's bound is later; (7b) where a read misses several erases of one IID, the deadline it is held to is no later than the minimum of their recorded deadlines, though the masks keep only the IID's latest `t_e`; (8) `Missed::deadline` is no later than the recorded deadline of every erase the current head holds that the basis does not, own folded erases and ledger erases alike, with a closed erase counted as past every deadline; (9) every `T_INFLIGHT` a cell accepts lies in one minute to one day, and with `ERASE_REWRITE_BOUND` stays within `LEGAL_ERASURE_BOUND`.
- maps-to: `allium/rtdb-multi.allium` `PredicateEraseReachesDescendants`, `ErasedWorkInFlightIsBounded`, `EraseCoversTheIssuerAndItsDescendants`; `dev/doc/db.allium` read law; `dev/doc/tx.allium` erase reply; `dev/doc/fts.allium` paged search
- mutation-controls: `Resolver::Root` complete for a cut below t_e; `read_resolve` answering `Recorded` for a scope member with only an incomplete resolution; `key_spent` that skips the issuer's coverage; `key_spent` that exempts an unrooted, undisposed member from complete resolution; `key_spent` that counts a disposed member without a recorded resolution; `dispose` that tombstones before `resolve_before_disposal` succeeds; `resolve_predicate` that answers no iids when the key is gone; `erase_rows` that answers a predicate naming no row of an issuer with a fork child without transacting; `all` that drops a database's root resolution; `between` without the variant check; `require_within` with `<` in place of `<=`, or judged on the witness's upper bound; `earliest_unheld_deadline` that skips iids the held masks erase through an earlier t_e; `erases_above` that ignores `erasures_closed_through`; `check_erased_since` or `erased` that reads the cell's bound now in place of the entry's recorded one; `record_inflight_until` that keeps the later deadline; `earliest_unheld_deadline` that reads only the retained `t_e`'s deadline; `EraseInflight::new` without the legal-bound check — each must fail.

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
- files: `rust/crates/db/src/multi/adapter_erase.rs` (`erase_rows` is a free function over an `AdapterErase` holding the writer and its `EraseSite`; `never_committed`), `rust/crates/db/src/multi/erase_port.rs` (`MultiDatabase::committed_since` and `ATTEMPT_SCAN_RECORDS`, moved from `adapter_erase.rs` unchanged); `verification/rtdb/TRACE.md` P6 row.
- obligation: the P6 trace still holds over the split: a retry erases only where `committed_since` answers `Some(false)` for the attempt it recorded, and that scan reads the same log, coordinates and floor as before.
- maps-to: `RTDB.Erase.AdapterRetry` `at_most_one_erase_per_key`, `committed_without_receipt_expires`
- mutation-controls: `committed_since` answering `Some(false)` past `ATTEMPT_SCAN_RECORDS`; `never_committed` ignoring a recorded frame — each must fail.

## P19 The fold area splits along the FoldMeta sub-folds
- status: todo (split out of P7)
- question: `index/src/fold_meta/fork_child.rs` annotation (3) says the parent cursor starts at the selected cut position.
  For root position 3 and selected cut position 1, `with_ancestors(parent_id, at, parent)` stores `Ancestor::forked_at = 3`; position 1 is stored separately in the new `ForkCap`.
  Which position should the lineage cursor obligation name?
- files: `rust/crates/index/src/fold_meta.rs` and `fold_meta/{custody,retention,lineage,definitions,attachments,format_floor,source,erasure}.rs`, `rust/crates/index/src/store/writer.rs` (`StoreFence` writer transitions), landed `25f0c548d6`, `eacaca1e30`, `1fd26185fb`; `verification/rtdb/fold/area.json`.
- obligation: each sub-fold's step preserves its own invariants — custody group lifecycle, erase deadline monotonicity, Store-fence epochs, pin and hold expiry, fork caps and restores, the format floor's monotonicity, the source cursor's owner and `bound_at` checks — and `fork_child` and `restored` carry each sub-fold as their `(1)`/`(2)`/`(3)` annotations state.
- maps-to: `dev/doc/db.allium` FoldMeta effects; `dev/doc/crate-graph-target.md` sub-fold list
- mutation-controls: `FormatFloor::raise` accepting a lower floor; `Source::advance` skipping the owner check; `Retention::expire_pins` keeping an expired pin — each must fail.

## P20 FoldMeta effect routing, and a refused effect changes nothing
- status: written e9678a7997
- files: `rust/crates/index/src/fold_meta.rs` (`FoldMeta::apply_effect`, the dispatcher), landed `25f0c548d6`.
- obligation: every `FoldMetaEffect` variant reaches exactly the sub-folds P7 names and leaves every other sub-fold equal; `Witnessed` alone changes two (`Head::witness` then `Retention::expire_pins` over the new bound) within one clone; a refused effect leaves the whole `FoldMeta` value unchanged, including any sub-fold a two-sub-fold effect had already stepped.
- maps-to: `dev/doc/db.allium` FoldMeta apply; P7 dispatcher list
- mutation-controls: `Witnessed` stepping Retention against the old bound; a refusal after `Head::witness` that keeps the witnessed head; an effect routed to an extra sub-fold — each must fail.

## Held row admission correspondence
- status: written 83f6bd0395
- files: `verification/verus/system_time/proof.rs`, `rust/crates/node/src/node/owned_rows.rs`
- obligation: Check the mounted node correspondence against the relocated point admission, expiry nomination and valid-history routines.
- maps-to: `dev/doc/tx.allium` read basis and `dev/doc/fts.allium` `CapturedReadAdmission`

## P21 Per-page erase successors, punctures and the audit's coverage
- status: todo
- question: `db/src/domain/erasure/audit.rs` `audit_erased_content` skips the raw-original check for an object in `outside`, and `erase` in `db/src/domain/erasure/swap.rs` keeps a shared original's leaf open while adding a successor scoped to the subtree.
  The subtree's overlay reads the patched leaf, while the shared original can still open directly.
  Does (7)'s original-object audit apply only to objects with no outside reach, with the separate overlaid-view audit covering shared files?
- files: `rust/crates/db/src/domain/erasure.rs` (`LineageSuccessors::{follow, overlay, resolved}`, `Collector::run_erasures`, `within_margin`, `with_successors`, `successor_objects`), `rust/crates/db/src/domain/erasure/patch.rs` (`Patcher::patch_file`, `Replacement::{decode, encode}`), `rust/crates/db/src/domain/erasure/swap.rs` (`EraseSwap::{erase, rebuild}`, `successors_over`, `add_edit`), `rust/crates/db/src/domain/erasure/audit.rs` (`ErasureAudit::replaced_by`), `rust/crates/storage/src/sealing/keyrings.rs` (`erase`, `page_successors`, `lost_pages`), `rust/crates/storage/src/sealing/unit_store.rs` and `view.rs` (`PageView`, `view_range`), `rust/crates/format/src/page_patch.rs` (`patch_block`, `patch_metadata`); `verification/kernel/6-erasure.md` §4.7.
- obligation: (1) a reader's view of page `p` of object `O` is the end of the successor chain from `(O, p)` through the nearest scope of its lineage at each link, and every other page reads `O` as stored; (2) the pass records at most one successor per leaf it reads, and the leaf it records on is the one the reader's view of that page ends at, so each scope's chain stays a path; (3) a leaf is punctured only in the swap that records its successor, and only where no root outside the issuer's subtree reaches its object, so no reader outside the scope loses a page and no reader inside meets a punctured page without a successor; (4) a page patch keeps its page's plaintext length, so every offset into the view is an offset into the object; (5) the metadata a view reads is rebuilt over exactly the patched blocks the view reads, with their digests in its page directory and no column sketches, and the original metadata and derived files are punctured whole where only the subtree reads them; (6) a page the erase reached and the view does not overlay that is punctured with no successor is lost, and the file is refused rather than patched; (7) the audit fails while an original's patched page, or the metadata or a derived file of an original whose metadata the issuer's erase replaced, still opens to the subtree, and counts an erase slot as no erased version; (8) collection keeps every patch, patch page's successor and rebuilt metadata while the original is reachable, and lets them go with it; (9) `UnitKeyrings::erase` adds a `PageSuccessor` only where the leaf's successors, less that successor, equal its `over`, and otherwise leaves the keyring unchanged and refuses `SuccessorMoved`, and the job's `over` is read fresh after the view and holds no successor scoped to the reader's lineage, so under any interleaving of two passes on one leaf every reader's chain ends at a page built from the page its predecessor link ends at; (10) every `Publish` of a derived file a Multi writer appends went through `MultiDatabase::publish_derived` with a `LedgerMark` taken no later than the root its builder read, and `ledger_overtaken` over the whole lineage chain read after the writer's refresh found no newer entry, so no artefact built over a page an ancestor's erase has since condemned is appended; (11) a metadata patch's `dropped` is the artefact list of the descriptor its pass patched, every one of them with an object is punctured in the same swap unless outside reaches it, `follow` removes exactly the dropped artefacts at each link, and `replaced_by` returns, over the metadata successor tree read fresh, the metadata and dropped objects of each link condemned by the issuer, so the objects the audit requires closed are those its patches punctured and no artefact published after a patch leaves a reader's view; (12) a pass that exhausts its `MOVED_REBUILDS` rebuilds on `successor-moved` raises `PassContended` exactly where a fresh keeper witness's upper bound is within `DEADLINE_MARGIN` of the erase's `erase_by`, or no witness can judge it, and still fails.
- maps-to: `allium/rtdb-multi.allium` `EraseCoversTheIssuerAndItsDescendants`; `dev/doc/db.allium` erased-page read; `dev/doc/gc.allium` erase punctures and patch reachability; `dev/doc/trie-cat.allium` page patch changes no trie state
- mutation-controls: `overlay` that stops at the first link; `page_successors` that ignores scope order; `erase` that records on `(O, p)` where the view reads `(P, q)`; `add_edit` that lets `Keep` override `Pages`; a `Puncture::Pages` of an object `outside` reaches; `patch_metadata` that keeps the sketches or the original digest; `lost_pages` filtered to unreached pages; `replaced_by` that answers for any issuer; `with_successors` that skips a page patch's own successors; `erase` that ignores `over`, or compares it including the successor being added; `successors_over` that accepts a successor scoped to the reader's lineage; `LineageSuccessors::resolved` reading through the lease; `ledger_overtaken` reading only the publisher's own ledger; an artefact request whose mark is taken after its build; `follow` that clears every artefact on a metadata successor; `patch_file` recording `dropped` from the unfollowed descriptor; `replaced_by` reading the original's artefacts rather than a patch's `dropped`, or stopping at the first link ; a contended pass that raises `PassContended` clear of the margin, or never raises it — each must fail.

## P22 The terminal register and the disposal witness of a sealed database
- status: written 4ae8daa1a4
- files: `rust/crates/directory/src/registers/terminal.rs` (`TerminalRecord::{begin, replay, sealed, refused, dropping, dropped}`), `rust/crates/db/src/log_ended.rs` (`LogEnded::checked`, `EndWitness`), `rust/crates/log/src/terminal.rs` (`TerminalMemo::{encode, decode}`, `recorded`); callers for context: `rust/crates/db/src/terminal.rs` (`seal_terminal`), `rust/crates/directory/src/registers/terminal.rs` (`TerminalRegisters::drop_terminal`).
- obligation: the register's transitions form `Deciding → {Refused, Sealed}`, `Refused → Deciding`, `Sealed → Dropped`, `Dropped → Dropped` and nothing else; `replay` is `Some` exactly on `Sealed` and `Dropped` and names the same decision on both; `TerminalMemo::encode` is never empty and `decode ∘ encode = id`; `LogEnded::checked` succeeds exactly on a `Terminal` end with an empty memo, or on a `Terminal` end whose memo decodes to the decision a `TerminalDropped` names at its expected position.
- maps-to: `allium/rtdb-multi.allium` disposal witness and terminal register sentences; `rust/proto/rtdb.adapter.v1.proto` `SealTerminalRequest` comment.
- mutation-controls: let `Sealed → Refused` (must fail); let `replay` answer `Deciding` (must fail); let the memo encoder omit its version byte for a nil successor and zero digest (must fail); let `checked` accept a `Terminal` with a memo and no `TerminalDropped` (must fail).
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
