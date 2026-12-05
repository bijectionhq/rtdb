# RTDB kernel: the unified design

> **Historical names.** This document predates the EG-W3 cutover.
> `format/src/certified_checkpoint.rs`, `replay_order::admits_checkpoint` and `collect_recovery_file` no longer exist: the block catalog and its checkpoints went in d90bf7cfbc and 8075cc1083, and storage collection is now reachability through `DomainStorage::collect`.
> Passages that name them describe the design as it was planned, not current code; the Verus area `certified_checkpoint` survives over `replication/src/catalog_cut.rs`.
>
> **Erasure.** `6-erasure.md` now describes the erasure that ships: segment keys, lineage keys, publication keyrings, erase ledgers with masking marks, and the erase job's successors, punctures and audit, with lateness judged by a keeper witness.
> Its laws ER-1 to ER-16 (§6) replace the arm, withhold, rotation and clip design, whose laws were also numbered ER-1 to ER-22 with ER-L1 to ER-L5.
> Sections A.1, A.2, B.6 and C.3 cite the current laws.
> Elsewhere (section 0's resolutions, D, E, G and H), an ER number, an `OD-ER*` decision, an implementation stage E-S0 to E-S13, or `withheld`, `arm`, `δ` and `clip_plan` name the retired design; `6-erasure.md` §8 lists what retired with it.

2026-12-02, **revision 2**. This file merges the guarantee list and the six converged boundary designs into one design. Where they disagree, it decides, and section 0 records each decision. Revision 2 answers the three critiques in `drafts/critique-{soundness,minimality,executability}.md` (cited **CS**, **CM**, **CE**). Section H lists every finding and what was done. Rows X25–X44 in section 0, owner decisions U15–U23 in section F, workstream W0 and sections G.0, G.2b, G.2c are new in this revision. Where a revision-1 text was wrong, it was corrected in place, and H names the place.

| Short | File | Boundary |
| --- | --- | --- |
| **CG** | `00-guarantees.md` | Product guarantees G1–G22, assumptions, verification target |
| **LF** | `1-logfold.md` | Log and fold: history, recovery, install, readiness, acknowledgement |
| **RK** | `2-reclamation.md` | Reclamation: reachability, ledger, grants |
| **B3** | `3-temporal.md` | System time, bases, the bitemporal reference, refusal |
| **B4** | `4-compaction.md` | Representation, merge, catalog publication |
| **B5** | `5-fencing.md` | Fencing, tenure, takeover policy, activation, permit |
| **ER** | `6-erasure.md` | Logical and physical erasure, keys, disposal, receipts |
| **LK** | `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/README.md` | Logkeeper unified design (revision 2) |
| **LK-T** | `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/2-takeover.md` | Logkeeper takeover boundary |
| **LK-D** | `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/DECISIONS.md` | Logkeeper applied owner decisions and launch overrides (2026-12-02) |

**RTDB snapshot.**
- The designs were written against `79843c049f`. RTDB `origin/main` is now **`3cca8b9d65`**: 10 commits and 48 files later (`git rev-list --count 79843c049f..origin/main`, `git diff --stat`). Revision 1 said `5864491a16`; that was one commit stale (CS S18, CM drift, CE 17).
- The drift is **not** irrelevant (CE 13). Commit by commit:
  - `8db5bf9f38`, `79cf0b7105`: ordered writer grants (`db/src/multi/ordered_writer.rs`, `db/src/{journal,replay}.rs`, `journal-logkeeper`). U3 deletes them by a forward commit (E2, U23).
  - `4c85434948`: a Logkeeper pin bump only (`Cargo.toml`, `Cargo.lock`). It is **kept**; revision 1 wrongly listed it for revert.
  - `edd8b6ceb2` "integrate historical recovery": `db/src/replay.rs` +125, `journal-logkeeper/src/lib.rs`, `flight-sql/src/dst.rs`. This is LF step 12's file, so W8 re-reads it at its launch census (G.1).
  - `8cfea72136`: `storage/src/object_store.rs` (W3's file, RK S8) and `s3/src/versions.rs` (E-S12).
  - `c195f7ae08`, `5864491a16`: Store address-close tests and three `.lean.in` projections (`FactClosePolicyJson`, `MixedJournalRoundtrip`, `MixedOriginalReceipt`). They go with the Store adapter (CG row 16, OD-18). Both carry `[skip ci]`.
  - `3cca8b9d65`: `node/src/multi_serving/view_cache.rs` (+319): a `FreshViewCoalescer` and a plaintext `SnapshotCache` keyed by `(branch, cut, layer, generation, erased)` that is invalidated by key and by `clear()` only (l.140–192). Two design rows answer it: X35 (caches are root clients) and X31 (`fresh_read_covers`).
- Logkeeper `main` is `51735949` (docs only: the unified design, the five-voter profile and the coordinator rulings). **No LK Phase 2 Rust type has landed yet.** This fixes the deadline for the joint decisions U3 and U15.

**How this file was made.** The Logkeeper design was read from files, and RTDB only through `git show origin/main:`/`79843c049f:` and `git grep`. Nothing was built or run. No repository was changed.

**Conventions.**
- "Kernel" means pure, sans-IO code: no `async`, I/O, clock reads, locks or randomness.
- A "shell" is the trusted I/O residue around a kernel function.
- **Owner decisions** are marked **U*n*** and listed in section F. Each source owner decision (`OD-*`) maps to exactly one U.

---

## 0. Cross-boundary resolutions

Each row records a conflict between boundary designs, the decision, and the reason for it. Rows that change a product guarantee or an owner decision are also listed in F.

| # | Conflict | Decision | Reason |
| --- | --- | --- | --- |
| **X1** | **Where the Lean package is.** LF, B4 and B5: `verification/rtdb/`. RK (§3.1) and ER (§3.1): `verification/lean/RTDB/`. B3: the root is `verification/rtdb/`, but the links are in `verification/link/`. Toolchain: LF, B4 and B5 pin `leanprover/lean4:v4.35.0`, while VR line 99 says 4.36.0 (LF F-14). | **One Lake package at `verification/rtdb/`, namespace `RTDB`, toolchain `leanprover/lean4:v4.35.0`** (the same as Logkeeper, `lk-kernel-design/verification/lean/lean-toolchain`). There is one link tool, at `verification/rtdb/link/`, ported from Logkeeper's `verification/link/`. RK's `reclaim_projection.py`, ER's `erase_projection.py` and B3's `verification/link/` become areas of that tool and are not built separately. | `RTDB.Log.Logkeeper` does `require logkeeper` (LF §3.3), so the two packages must share a toolchain. One generator means one first-order subset, one mapping file and one CI check. |
| **X2** | **Three definitions of the history.** LF `Core/History.lean` defines `Pos`, `Entry`, `Announce`, `chain` and `seg`. B3 adds `Batch`, events, `WF` and `coord`, plus `Time.lean`. B4 `Repr/Events.lean` defines `Prec`, `Ev`, `Piece`, `answers` and `≈[F]`. | **One `RTDB.Core.History`.** `Entry := Batch b \| Announce a \| Publish p \| Claim c \| Release r \| Hold h \| Lineage l` (revision 2: the erasure receipt is an `Op` inside a `Batch`, X33). Each kind has exactly one owning fold. The logical `Fold` reads only `Batch` (LF L2 `control_invariance`). The catalog (B4), tenancy (B5), ledger roots (RK) and receipts (ER) are machines composed by the product fold (LF L2b). An event coordinate is `(t, ord)` (B3 OD-T3). B4's `Prec` *is* that coordinate, and TH1 `cut_is_time` connects position order to time order. B4's `answers` is B3's `answer` with a refusal-free basis (CL-2 states this as a theorem, not as a second definition). | The three files describe the same object. With one `Entry` sum, a new record kind has to name its fold, and L2 proves it cannot change answers unless it is a `Batch`. |
| **X3** | **What ERASE removes in the fold.** B3 TR9 masks `pre x` (every older event of the entity). LF L7e states that a checkpoint never mentions an erased payload. B4 CL-6 drops masked pieces. | **`Apply` on ERASE removes `pre x` from the logical state.** TR9 holds for every cap, and L7e follows because a checkpoint encodes the state. CL-6 is the representation's copy of TR9. The marker is kept while an admissible cut lies below it (CL-7, OD-T9). | One erasure semantics. The checkpoint then needs no special rewrite after an erasure (OD-LF-10: "fresh checkpoint, then destroy"). |
| **X4** | **Which reachability relation, and who supplies edges.** RK has `Name = Obj \| Pos \| Cut \| Key` with edges carrying digests. LF has `may_trim`/`may_destroy` with its own cover rule (L19). B4 has life intervals (CL-18). ER has key edges and taint (DEC-E2). | **One relation, `rtdb_reclaim::reach`, over one `Name` type.** Every other boundary *supplies edges* and owns no retention rule. LF: `Recovery` roots cover an announce's image closure, `Pos(through+1..head)` and the image's `Key` generations. B4: `Cut c → Obj n` iff `a_n ≤ c < r_n` (CL-18 = RL-10's premise). ER: `Obj u → Key g` for every `g ∈ wraps u`, plus `Pos p → Key g_seal(p)` for sealed log frames. B5: none (tenure roots nothing). **LF's `may_trim`/`may_destroy` become derived lemmas:** `may_trim(t) ↔ t ≤ trim_bound` and `may_destroy(k) ↔ grantable(Key k)`, and L19 is RL-9(c) plus ER-9. | RK RL-6 proves that reachability is the weakest safe rule, so a second rule can only be weaker (unsafe) or equal (redundant). With one `reach`, `why(x)` (OD-RK12) explains every retention, whatever its cause. |
| **X5** | **Two floors.** RK's `trim_bound` (how far the journal may trim) and CG G6.2's retention floor (history leaving the readable range) both use the word "floor". B4 `TableCat.floor` is the second. | **Two names.** `trimFloor` belongs to the journal (LK G6, RK RL-9b). `historyFloor` is a recorded `Batch` operation (G6.2). Its catalog view is B4's `NoteFloor`. `historyFloor` bounds cuts and, under U11(a) (recommended), system-time caps as well (revision 1 said U11(b), which bounds cuts only; CS S17). `trimFloor ≤ historyFloor` is not required: a trim needs only a covering announce (G6.3). | Without the split, "basis below floor" (`rtdb/basis-retired`) and "journal trimmed" (a recovery fact) get confused. G5.4 refuses on `historyFloor` only. |
| **X6** | **ERASE re-admission (B4 K15).** B3 OD-T1(a): a read admitted at head `a ≥ e` with cut `c < e` refuses if it touches the erased scope. ER OD-ER3(a): re-admissions below `e` answer until `δ`, and refuse afterwards only if they touch. RK DEC-R10: the ERASE batch writes a `Hold{Point(e−1), until t_e + D}` that gives token re-admissions below `e` their answers until `D`. | **The B3 rule, with ER's deadline mechanics** (U6). Admission fixes `seen := head`. An answer refuses `rtdb/erased-under-view` iff the read's IID domain meets an entity erased in `(c, seen]` (B3 `Erased`, TD1–TD4). A view admitted before `e` committed has `seen < e`, so it answers until `δ_e`. Its own session root retains its representation (RL-1); no special hold is needed. From `δ_e` on, `withheld` refuses that view's touching reads; at `max(δ_e, r_x)` the clip ends its root (X7), and the view re-admits at the same logical cut with `seen := local applied head`, so it refuses iff it touches. **Revision 2 (X27): this is two decisions, not one.** `answer` decides clock-free over `(H, c, seen)`; `withheld` adds the timed gate and also refuses for servers that have not applied `e` and for pending inherited erasures. **RK DEC-R10's ERASE `Hold` is deleted**, because nothing reads it any more. | Under ER (a), whether a new admission answers depends on wall-clock `δ`. Under B3, a *new admission's* answer depends only on `(H, c, seen, domain)` (TD4). The timed dependence of views admitted before `e` remains, confined to `withheld` (CS S3). B3 OD-T1's argument applies: an answer that depends on timing breaks G4's "in every representation". ER's own option (b) is this rule, and ER calls it "a defensible privacy tightening". This changes CG G11.2's reading, so it is U6. |
| **X7** | **The erasure deadline, and where the clip happens.** RK: `until: t_e + D`, and `clip(e)` at `e`. ER: `δ = w + D`, where `w` is sampled after the commit is read back and written once (ER-20), and the clip happens at the rotation cut `r ≥ e`, with `Fork` roots re-targeted (ER-11). | **ER.** `δ = w + D` and `clip_plan` at `r_x` are kept. RK's `clip` becomes the derived step that `clip_plan` emits, and `Erased(e)` remains the classification cause. RK RL-14 is restated over `r_x` (`r_x ≥ e`, so the restatement is stronger). | `t_e` may be client-supplied and may lead (G1.4, TS7), so a deadline anchored on it could pass before the commit. A clip at `e` leaves roots in `[e, r)` that still reach a key wrapping tainted units. |
| **X8** | **Three freshness mechanisms.** ER's serving lease `Λ` (`fresh_enough`, ER-8) is renewed by a linearizable ledger read. B5's permit window `W` (`permit_valid`, P1) is renewed by a control-stream read. RK's session renewal (ledger clock, `SessionExpired`) is the third. | **One serving lease in `rtdb-tenure::lease`.** A process serves database `d` only while `now − requested_at < Λ` on its own monotonic clock (`Λ` is a per-deployment parameter, default 30 s since revision 2, U2). One lazy renewal reads the ledger version (both modes) and, in Multi, the activation binding. `requested_at` is taken before both reads. ER-8 and B5 P1 become instances of one lemma, `stale_service_bounded`. RK session expiry stays a separate *liveness* parameter (it ends roots, U5). The default `Λ` is U2. | Two leases on one process can expire in either order, which doubles the states to reason about and the idle reads. One lease means one clock-dependent premise (A-rate) in one Lean module (`RTDB.Serve.Lease`). |
| **X9** | **Name collisions.** `δ` means LF's fold digest and ER's deadline. `D` means CG/ER's erasure deadline and B5's drain. `W` means G10's retry window and B5's permit window. `n` means B3's lead bound and LK's ensemble size. `Producer` (RK) overlaps `Incarnation` (LF, ER). B4's heap key is also called `key`. | Renamed: fold digest **`σ`** (`Announce.fold = σ(Fold H[..through])`); erasure deadline **`D`**, deadline **`δ`**; drain **`D_drain`**; permit window becomes the serving lease **`Λ`** (X8); retry window **`W`**; lead bound **`lead`** (B3 OD-T4); B4 heap key **`SortKey`**. RK's `Producer` becomes `Incarnation` (the physical-name prefix is `(incarnation, seq)`). | Lean and Rust must use one spelling. The renames change no law. |
| **X10** | **Two summaries.** B4's `summarize` (CL-11, Verus `page_summary`, `trie/src/metadata.rs`) over-approximates temporal bounds, IID ranges and recency. ER's `Summary`/`tainted` (ER-3, SUMMARY-SOUND) needs a cover of `(t, iid, pos)`. | **One `summarize` in `trie/src/metadata.rs`**, which emits B4's fields plus a position range. ER's `tainted` reads it. One Verus area, `page_summary`, carries `SUMMARY-CONSERVATIVE` and `SUMMARY-SOUND`. `summarize_derived` (ER) is `page_summary`'s join law. | Both are the same over-approximation. Two producers could disagree, and ER-3's soundness would then depend on which one the eraser read. |
| **X11** | **`TablesRetired` (LF OD-LF-14, F-12) and table retirement (B4 DEC-C10, RK OD-RK15).** LF leaves the classification open. B4 drives `RetireTable` from a logical record in `H`. RK deletes the time-based trigger. | **The logical drop is a `Batch` operation, with time from `t_i`. The catalog's `RetireTable` is the catalog fold's view of it,** like `NoteErase`. The wire record `TablesRetired` and its `as_of_micros` are deleted. OD-LF-14 resolves to (b) under X2, so it is no longer an owner decision. | Dropping a table changes answers, so G6.2 requires it in `H`. One record, interpreted by two folds, is L2b. |
| **X12** | **Default-mode block order.** LF: `BlockUploaded → announce`, `TriesAdded → foreign`. B4: `Publish` records. | **A default-mode block appends its `Publish` records, then one `Announce`** whose `through` covers them. An announce never certifies an image whose catalog records follow it. | `admit` checks `fold` and `root` (LF K-clauses). Under this order, the image's catalog equals `catalog_through` (CL-19), with no forward reference. |
| **X13** | **Tokens and retention.** CG G5.6 says a token is a coordinate, not a hold. RK OD-RK5 says tokens retain nothing physical. B4 CL-17 is catalog substitution. B3 says re-admission is a new admission. | **Agreed. Recorded once:** re-admitting a token is `admit(c, seen := head)` over the current representation. CL-17 makes the answer equal, X6 decides refusals, and `historyFloor` decides `basis-retired`. | — |
| **X14** | **The writer's own superseded files** (RK OD-RK14), and who collects them. B4 makes publication outputs fresh names (RK OD-RK4). | **The collector is the writer tenure in both modes** (RK). In Multi, cell compactors only *propose* (B4 OD-CK7). Their outputs are roots of their job until `publish` (B4 `merge_step` → `publish`; RK `Session` owner). | One collector per incarnation, fenced by the same epoch as the ledger CAS (RL-13). |
| **X15** | **Takeover trigger and Logkeeper guard.** B5 OD-WF-1(b)/OD-WF-3 needs `seal(stream, epoch, Guard::Quiet{q_W})` on **Writer** seals. In LK-T and LK U14, the guard applies to **Custody** only, and Writer seals are unguarded (`guard_admits = identical ∨ tenure = Writer ∨ idle ≥ quiet`). | **A joint decision (U3).** RTDB recommends LK adopt `guard: None \| Quiet{ms}` on Writer seals, with the keeper rule `identical ∨ promised = none ∨ (tenure = Writer ∧ guard = None) ∨ idle_ms ≥ guard_ms`. A custody seal forces `guard_ms = params.quiet_ms`. The `promised = none` term keeps LK's CS-S6 exemption (LK README KK12). | It is the only design in which RTDB inherits LK-T K1/K2 for its own takeovers instead of re-deriving them under synchronized clocks (B5 S0, L2, L4). The guard only refuses, so LK K0/KK13 (guard erasure) is unchanged. |
| **X16** | **What counts as holder activity.** LK X24: `Observe{b}` is activity only if `b.identity = ctx.identity`. B5 D5: the plan has no periodic action, so an idle holder sends nothing. | **An idle RTDB holder may be fenced by a guarded claim after `q_W`.** This is intended: the holder had nothing in flight (S9 covers the in-flight case). B5 L2 needs activity at gaps `g` only while the holder is *serving writes*. A read-only holder confirms through `confirm` (LK `head(Linearizable)` with its own ballot), which is an identity-bound `Observe`, so it counts. | It keeps G20.3 (no idle traffic) and G14.2 (bounded takeover) together. |
| **X17** | **Holds.** CG row 12 makes explicit holds G6 roots. RK says `Hold` is an owner kind, judged in history time. LK E42 deletes managed writer grants. | **A hold is an RTDB `Hold` record in `H`, owned by RK's ledger fold.** It is never a Logkeeper object. Legal-hold *policy* is Bijection's (G22, OD-14). | One root kind, one fold. |
| **X18** | **Verus area ownership** across LF (`fold`), RK (`reclaim_kernel`), B3 (`temporal`, `system_time`), B4 (`compaction_step`, `catalog_publish`, `page_summary`, kept `compaction_heap`, `iid_partition`, `trie_leaf_*`), B5 (`writer_session`, `takeover_policy`, `activation`), ER (`erase_kernel`, `key_state`, `envelope`). | **There are 27 kernel areas (revision 2; D.3), and each has one owning workstream** (G.2). The existing 76 areas each get one verdict in D.3, settled by their `#[path]` includes, not their names (CM 3, CE 8). **An area is owned by the owner of the files it includes** (G.1). | Disjoint ownership. |
| **X19** | **The default-mode term fence.** CG §7 lists `FencedTermAdmission.lean` as "LK owns the law". LF F-13 and B5 say it is RTDB's Kafka fence. B5 OD-WF-7 deletes `Unsequenced`. | **`RTDB.Log.Kafka` owns it, as LF corrected.** `TermFence::admit` moves to `rtdb-fold::kafka` (LF step 4). Deleting `Unsequenced` is part of the same move (T3). | Logkeeper has no Kafka. |
| **X20** | **Promotion grant.** LF F-10: `may_promote` requires `holds_grant`, a lease used as a safety conjunct. B5 S0: policy is irrelevant to safety. | **`readiness` has no grant input** (LF L16, Verus `readiness_has_no_grant`). Promotion is `plan` (liveness) followed by `claim` (fence). | CG OD-2. |
| **X21** | **Receipts.** G10 says receipts are part of `Fold`. ER OD-ER11 redacts erased receipts. ER OD-ER18 makes the erasure receipt a system batch in `H`. | **Retry receipts are `Fold` state (`RTDB.Core.Resolve`).** `apply_erase_to_receipts` is part of `Apply` on ERASE (X3). **Revision 2 (X33):** the erasure receipt is an `Op.Receipt` inside a system `Batch` appended by the eraser under the writer tenure, not a separate `Entry` kind; the disposal receipt is a *plan* receipt appended before `End`/`Detach`. | Receipts survive G8 because they are state. An erasure receipt is verifiable in Multi (G18) because it is in `H`. |
| **X22** | **The chain digest and the Logkeeper leaf.** LF OD-LF-4: every record carries `prev = chain(H[..at−1])`. LK X20: kernel entries are abstract payloads, and leaves are their digests. | **Compatible.** `prev` is inside the RTDB record bytes, and Logkeeper sees opaque bytes. Under ER OD-ER10 the bytes are sealed, so an LK leaf digests ciphertext (ER-22). | `prev` detects rewrite in *both* modes (LF L6). In Multi, LK G1 already prevents rewrite, and `prev` is defence in depth plus the default-mode mechanism. |
| **X23** | **Who answers "is the predecessor finished".** B5 `may_publish(Ended{z})` reads LK `End`. ER OD-ER7 disposal starts at `End`, then waits `δ_z`. LK X10: `end(stream, epoch, size) -> ()`, conditional on `size = head`, and `seal` afterwards returns `Ok(size)` with `View.ended`. | **One terminal predicate in `rtdb-tenure`, `ended(view) = view.ended`**, used by activation, disposal and the cold reader. `TerminalLog::end(e, z)` (Multi; X31) maps to LK `end(stream, e, z)`; in default mode the terminal is `Op.Detach` (X32). | LK revision 2 changed `end`'s signature. RTDB must use the new one. |
| **X24** | **What `D` means after the deadline** (B3 OD-T11, ER OD-ER19, CG G12.1). | **G11.2:** a view admitted before `e` answers until `δ_e`, then refuses iff it touches. **G12.1:** physical unrecoverability holds by `δ + P`, where `P` is the published physical bound (ER OD-ER4). Both texts are in A.2. | Same quantities, now named once. |
| **X25** | **The default-mode source log (intake) is missing** (CM 1). Default mode has two streams: client writes enter a source log and the leader resolves them into the replica log (`dev/doc/db.allium` header). Every replica record carries its source watermark (`replica-log.proto` l.57 `external_source_token`, l.61 `ResolvedTx.src_msg_id`, l.95 `NoOp.src_msg_id`); replay refuses `source <= progress.source_position` (`replication/src/blocks.rs` l.77–92); a strict transaction's id is its source position (`format/src/envelope.rs` l.255); `BlockBoundary` carries `latest_processed_msg_id` and `external_source_token` (l.86–90), which `pg-source` resumes from (`pg-source/src/integration.rs` l.114). Revision 1's `Batch` had no intake field, and E8 deleted the only durable resume point. | **One narrow primitive.** `Batch.intake : Option (Src × Coord)`, with `Src := Source \| External id`. `Fold` keeps `intake_hw : Src → Coord`. `Apply` turns a batch whose `intake ≤ intake_hw src` into `Skip`. Laws `intake_monotone`, `source_resolved_at_most_once` and `resume_exact` (a new leader resumes at `intake_hw Source + 1` of the installed `Fold`). `Announce` certifies `Fold` (through `σ`, X34), so the watermark survives recovery and `BlockBoundary` can go, **but only after this lands** (E8). RK gains `Name.Src p` and an edge supplier `trim_bound_src = intake_hw(Fold H[..trimFloor])` owned by LF, so the source log has a trim rule and ER's sealing of source frames has a reclamation rule. Multi has no source log (`intake = none`). The guarantee is G3.5 (U16). | Without a law relating source to replica, a leader that resumes at the wrong offset resolves a submitted transaction twice, and `submitTx` has no retry key to catch it. The cost is one field and one fold law, and it also covers external CDC sources. |
| **X26** | **The ledger-epoch install is in no session law** (CS S2). RK DEC-R13 and RK l.289 require "a new tenure CAS-installs its epoch into the ledger object before its first append or grant". Revision 1's I10 cited only the collector side, and B.7's session had no install step. | **A session phase `Install` between `Claimed` and `Writable`.** `session::step` emits `LedgerInstall{epoch}`; `Serve` and `Append` are unreachable until `Installed`. New law **S12 `append_after_install`**: every append and every durable-root admission of tenure `e` follows a committed ledger CAS with `epoch = e`. I10 becomes two-way (B.8). Control NC31 `append-before-install` must refute S12 and RL-13 jointly; RK's `no_epoch_fence` becomes NC44. Both modes: the Kafka writer shell (W2) and the Multi shell (W8) call the same step. | The schedule in CS S2 (new tenure appends `Hold{Cut c}` while the old collector's CAS at the same ledger version grants `n`) violates G6.1 under the revision-1 text. |
| **X27** | **`withheld` lost its non-local branches** (CS S3). ER l.199: `Some(x.at) iff ∃ x: touched meets x.scope ∧ now ≥ δ ∧ (cut < x.at ∨ x pending-inherited ∨ applied < x.at)`. Revision 1 said `answer` is "the one refusal decision" and restated ER-7 as "iff `c < e ≤ seen`", which is false for a lagging follower (`seen < e`) and for a child with a pending inherited erasure. | **Two decisions, each with one job.** `temporal::answer` (TD1–TD5) is clock-free over `(H, c, seen)` and decides for every admission. `erase::withheld` is ER's full predicate over the ledger's `armed`/`inherited` sets and the process's `applied` head, and lives with the clock in `RTDB.Erase.Timed`. Re-admission sets `seen := local applied head` (not a ledger-informed `seen`, see H). **ER-7 restated:** after `δ`, a read refuses iff it touches and (`c < e ≤ seen`, or `applied < e`, or `x` is pending-inherited). Control `gate_ignores_unapplied` (ER l.486) is NC33. | ER-8's own proof uses the `applied < x.at` branch. A ledger-informed `seen` would make `answer` depend on ledger state not in `H[..seen]` and break TD4. |
| **X28** | **The erasure deadline is anchored before the CAS that publishes it** (CS S1, S12). `w` is sampled before the `arm` CAS, and nothing bounds the CAS latency, so a 118 s CAS with `D = 120 s` lets a lagging server disclose after `δ`. ER-8 (v) `D > Λ + 2ε` also ignores the lease's drift `ρ`. | **Timeliness check with a monotone re-arm.** The writer takes a monotonic stamp `m₀` with `w`. On CAS success at `m₁` it checks `m₁ − m₀ ≤ μ`, where `μ := D − Λ/(1−ρ) − 2ε` must be positive (`arm` refuses `DeadlineTooShort` otherwise). If the check fails, it CASes `δ' = w' + D` from a fresh sample **before acknowledging the arm**. ER-20 restated: "`δ` is set only by the writer tenure, only increases, only under the timeliness rule, and never depends on client input". ER-8 gains hypothesis (vi): the CAS that fixed the final `δ` linearized within `μ` of its sample; and (v) becomes `D > Λ/(1−ρ) + 2ε`. A server that saw an earlier, smaller `δ` refuses earlier, which is safe. New controls NC32 `arm_untimed` and the timed counterexample "slow arm CAS" in `RTDB/Erase/Timed.lean` and `RTDBErase.tla`. U7 sub-item (a). | B5 P1 shows the right shape: its drain starts at an observation taken *after* the closure is committed and seen. A timing assumption on the object store (option (c)) is what RL-15 rejects for retention. |
| **X29** | **The change feed has no guarantee and no erasure rule** (CM 6, CS S7). `rtdb.v1` `rpc Changes` (`rust/proto/rtdb.v1.proto` l.19) with normative `ChangesCoverage`/`ChangesProgress` (`dev/doc/rtdb-v1.allium` l.484–494, "an expired starting cut returns the cursor-expired code"); Multi `fresh_history_since` (`db/src/multi.rs` l.1086) served by `changes_page` (`node/src/multi_serving.rs` l.1677). Revision 1 moved Store Watch out and kept `retained_change_history` with no guarantee. | **G5.8 and one pure primitive `fold::changes(after, through)`** over `H`: it returns exactly the batches in `seg(H_d, after, through]`, projected per G4/G11/G19.4, in whole batches, or refuses `cursor-expired` when `after < max(trimFloor, historyFloor)`. **Erasure rule:** a page is a read at cut `through` admitted with `seen = head`, so the basis rule decides it: once `e ≤ seen` the erased entity's groups below `e` are elided (as if never, TR9), whether or not `through` reaches `e` (E3: masking, not refusal); `withheld` applies as for any read. A cursor that must outlive `L` uses a `Hold` root. Verus `retained_change_history` is re-pointed to `session/src/feeds/retained_changes.rs`. The Store adapter consumes `changes` plus `Hold` and owns no retention rule. U18. | Moving the feed with the Store adapter would make the adapter rebuild a feed and a retention rule over internal APIs: a relocation, not a removal. |
| **X30** | **Label-scoped row visibility was deleted implicitly** (CM 7). Both modes project the index by the credential's `LabelScope` before evaluation (`node/src/serving/visibility.rs` l.33, l.67 calling `index/src/branches/visibility.rs` l.118 `project_main_visibility`); `rtdb-v1.allium` `ScopedVisibilityCapability` says both modes use one projection for Query, Changes and receipts. CG G19's "checks one opaque capability … and nothing else" deletes it. | **The label scope is part of `ctx`: `Ref(q, π_L(Fold H[..c]), ctx)`.** `π_L` is a pure kernel function in `index/src/branches/visibility.rs` (which stays in the engine; E26 moves only `index/src/branches/store/**`), with a new Verus area `label_projection` and Lean `RTDB/Read/Visibility.lean`. New clause **G19.4**: noninterference per label scope for rows, scores, errors and change pages, proved like G15. The `CustodyVault` coupling in `visibility.rs` moves with E14; the projection stays. U19. | A projection that changes answers belongs inside G4's `Ref`; it cannot move to Bijection without breaking G4. |
| **X31** | **Kafka implements only half of `FencedLog`** (CM 4). B5 l.259–267: the Kafka `confirm` is "owned by the read boundary", `end` is "Multi only", and the guard is ignored. So G5.3 fresh reads have no default-mode law, G14.2's `q_W` bound is false in default mode, and `ended(view)` has no Kafka meaning. | **Split the port.** `FencedLog` (both modes) = `claim(e)`, `append(e, at, batch)`, `head_lin(e)`. `TerminalLog : FencedLog` (Multi) adds `end(e, z)` and `claim_guarded(e, guard)`. **Kafka `head_lin`** appends a `Barrier{term = seen}` record and reads back its offset `p`; the barrier is a `Discarded`/no-op record to `TermFence`, so any role may append it, and `p` exceeds every offset acknowledged before the call. New law **LOG5-K `kafka_head_covers_acks`** beside LOG5. S11 becomes **`fresh_read_covers(invoked, head)`** over any role, which covers followers (MW §4.5) and the lane's `FreshViewCoalescer` (X35). **G14.2 is stated by mode** (A.2). The default-mode terminal is `Detach` (X32). | Reading the high-water mark from the partition leader is rejected: a zombie leader can answer with a stale high-water mark unless the client already knows the newer leader epoch. The barrier is a linearizable write. The `FreshViewCoalescer` amortizes it. |
| **X32** | **Default-mode ATTACH/DETACH DATABASE is unmodelled** (CM 5). `replica-log.proto` l.52–54 `db_op { AttachDatabase, DetachDatabase }`; `replication/src/driver.rs` l.2419 (attach), l.3148–3149 (`xtdb/db-exists`, `xtdb/db-being-detached`). | **`Op.Attach{name, incarnation, log}` / `Op.Detach{name}` in the primary's `H`.** The primary's `Fold` keeps `catalog : Name ⇀ Incarnation`. G16.1–G16.2 hold in **both** modes, with the primary's history as the default-mode control stream and the Multi activation stream as the Multi one: one law, two instances. `Detach` is the default-mode terminal for `ended(view)` and for disposal (X33). U17. | Default mode keeps a shipped feature, and G16 becomes one law instead of a Multi-only one. |
| **X33** | **Receipts and the disposal receipt** (CM 2, CM 12). After LK `End` only `Seal`/`Reconfigure` links commit (LK X10), so a disposal receipt "in `H_d`" (ER l.58) cannot be appended after `End` and `δ_z`. Default mode has no `End`. Two receipt notions and two homes for `Hold` remained (B5 OD-WF-5(b) "ledger `Hold`" vs X17). | **The erasure receipt is `Op.Receipt` in a system `Batch`** (L2 needs no exception). **Disposal appends a plan receipt before the terminal record** (`End` in Multi, `Detach` in default mode): a pure function of `H_d[..z]` and the key manifest naming the generations to destroy, the fork-retained generations and `δ_z`. Completion is a `KeyService` status fact, and `receipt(H_d[..z], terminal)` is a derived value anyone can recompute (G18). B5 OD-WF-5 is corrected to X17: a hold is a `Hold` record in `H`. U21. | The terminal record stays terminal; the plan stays third-party verifiable. |
| **X34** | **`σ` is a whole-state digest at O(state) cost** (CM 10). LF l.83, l.101–104, l.261–270: `Announce.fold = σ(Fold H[..through])`, checked at every `admit`, to catch a codec bug or a nondeterministic `Apply`. That re-checks proved laws (L7, A-det, L8) with a second canonical encoding of the whole bitemporal state at every capture and install. | **`σ` covers the catalog and the `Fold` metadata only:** table → object digests (which already bind every object through RK's digest-bearing edges), receipts, `intake_hw`, `historyFloor` and the `armed` references. The codec gets its own Verus area `codec` (`Codec::{checkpoint, restore}`, L7) and a qualification differential. LF step 11 is rewritten accordingly. U20. | Same G13 protection for codec and metadata faults at O(catalog) cost. |
| **X35** | **Process-local caches outlive their roots** (CS S11, CM 15). `SnapshotCache` (`node/src/multi_serving/view_cache.rs` l.140–192) keeps a decrypted snapshot until a later `get_or_build` replaces it or a `clear()` site runs (`multi_serving.rs` l.751, 826, 844, 862, 871); an idle database keeps pre-erasure plaintext past `δ + P`, contrary to ER's A-node premise (ER l.77). | **Every cache that holds plaintext or a representation is a `RootTable` client.** Each slot holds a session root; `drop_local` or `classify = Erased` evicts it; the key is `(cut, seen-erasure-set)` under U6, replacing today's `erased` key. ER gains shell obligation (g) "no process-local cache outlives its root", and D.2 gains a row with a trace check of `fresh_read_covers` and of eviction (NC40). W8 (lane). | Physical erasure (G12.1) needs every plaintext holder in the inventory. |
| **X36** | **The chain digests plaintext** (CS S16) and **skips `at < cut`** (CS S9). LF K4 links `digest e` over the logical entry, so retained chain values can confirm guesses about a low-entropy erased batch. LF K3 skips records below the cursor unchecked. | **`digest e` is over the stored frame bytes** (ciphertext wherever U7 seals). It reveals nothing after key destruction and stays checkable for continuity. **K3 chain-checks `at < cut` against a retained digest window** (the last `K_chain` digests, default 4,096) instead of skipping, so an unclean rewrite below the cursor is detected on the next overlap. Law L6 becomes `rewrite_detected_window`; control NC42. | The same oracle OD-ER11 removes from receipts; and detection on overlap is cheap. |
| **X37** | **Inherited erasure across sharing forks** (CS S4, S5). ER shell step 1 has the parent writer "CAS `inherited` into the child's ledger": one database's writer writes another's ledger, outside RL-13's single-writer premise. G15/`noninterference` as stated is false for sharing forks, and a held fork can lose data through the parent's ERASE without Bijection ever approving an erasure for the fork. | **Pull, not push.** A child's ledger is written only by the child's writer tenure. The child's lease renewal also reads the `armed` set of every ancestor in its sharing domain (bounded by fork depth); a pending inherited `x'` is refused by `withheld` from the parent's `δ`; the child's writer appends the inherited ERASE itself (`admit_append`) under its own installed epoch (X26). `noninterference` is restated **modulo the fork relation**, importing ER-13c `erase_frame`. The fork domain `members(k)` is exposed by a port query `fork_domain(d)` so the platform can check G19 grants over the whole domain. Owner sub-decisions (U8): sharing forks stay within one tenant; an ERASE capability must cover every member database. Control NC41 `inherit_by_push`. | No cross-database write remains, so RL-13 applies unchanged, and the hold check becomes possible in the policy layer without an engine hold concept (OD-14). |
| **X38** | **"A loss outside `F(mode)` is never silent" cannot be proved in default mode** (CS S9). Kafka `acks=all` does not fsync; the open-time checks only warn (`kafka/src/lib.rs` l.176–184, l.269–272). After a correlated ISR power loss a new term rewrites `101'..104'` and nothing observes it. | **Detection is stated as a rule over surviving evidence:** a loss is detected whenever any surviving server cursor, `Announce` or client token lies above the surviving head. Token re-admission with `c > head` after the catch-up wait is a G9 detection (`rtdb/journal-regressed`), not a wait. Together with X36's window check. A-log is restated with power-loss correlation. Open-time checks **refuse** instead of warn, and add rack-diverse ISR or a `flush.messages`/`flush.ms` bound. U10 sub-item. | A claim that cannot be proved is replaced by one that can; the settings shrink the undetectable window. |
| **X39** | **A redacted receipt acknowledges a different body** (CS S8). OD-ER11 returns the original outcome without the body comparison, so `B₂` with key `k` is told "success at `p`". | **A distinct definite outcome `rtdb/retry-unverifiable{position: p}`**: "a batch with this key committed at `p`; its body can no longer be compared". No digest oracle, no false claim. `retry_one_effect` and ER-17 restated; control NC34 `redacted_retry_claims_success`. U9. | G13 forbids a positive outcome for a request with no effect. |
| **X40** | **The serving lease is real; revision 1 said none remained** (CM 8). A.3 said the kernel owns "leases (none remain)" and CG l.67 forbids A-clock in G1–G9/G13–G18 safety, but G16.5 and G11.2's deadline clause rest on `stale_service_bounded` under A-rate. | **Stated honestly.** The engine kernel owns exactly one lease, `tenure::lease::valid`. The proof rule becomes: "beyond-model or deadline safety clauses (G11.2's deadline clause, G16.5) may use A-rate and A-clock; no in-model safety law may" (U2). `RTDB/Multi/Permit.lean` is folded into `RTDB/Serve/Lease.lean` (P1–P3 become corollaries). | The lease is forced by G11.2 and G16.5; the fix is the text, not the mechanism. |
| **X41** | **`L` shortened default-mode reads from 24 h to 1 h** (CM 11). Default mode has no read lease today: `GarbageConfig::default` sets `garbage_lifetime = 24 h` and "readers register nothing" (`maintenance/src/gc.rs` l.20–35). | **`L` bounds only silent sessions.** A session that renews keeps its roots; `L` (default 1 h) ends a session that has not renewed for `L`. G20.3 is unaffected because renewal happens only while roots are held (RK l.441). U5 restated. | No live reader is refused because of its duration; the status quo is described correctly. |
| **X42** | **The clock-type import fence is undefined and unsatisfiable** (CS S13, CE 21). Revision 1 allowed three modules, but `clip_plan(now)`, `arm(observed)`, `withheld(now)`, `policy::plan` (idle times), `Liveness/Takeover.lean` (`q_W`, GST) and `assign`'s observation all take clock values. | **Defined.** Clock types are `Micros` (a local clock reading), `Instant`, `Rate` and `RealTime`. History time `Time` (a value recorded in `H`) is not a clock type. Allowed modules: `RTDB/Serve/Lease.lean`, `RTDB/Erase/Timed.lean`, `RTDB/Writer/Policy.lean`, `RTDB/Liveness/**`. `assign` takes its observation as a `Time` value. ER's timed predicates (`due`, the `now ≥ δ` gate of `withheld`, `clip_plan`'s `now`) become wrappers in `Erase/Timed.lean` over clock-free kernels in `Erase/{Ledger,Views}.lean`. | An objective, checkable fence. |
| **X43** | **Positions and times are conflated** (CS S14). TH1 uses `H[c].t` where `H[c]` may be a non-`Batch`; TB1, TD2 and B3 `Erased` compare `Pos` with `Time`; TS1 reuses `Λ` for `lead`. | **`t_c` := the time of the last `Batch` at or below `c`.** TH1: `e.pos ≤ c ↔ e.t ≤ t_c`. TB1: `cap ≤ t_c + 1` (in `Time`). TD2 and `Erased`: an erasing event with position in `(cut, seen]`. TS1's parameter is `lead`. | One spelling per quantity (as X9). |
| **X44** | **G4 has no refusal disjunct** (CS S15). Under X3, U11(a) and CL-6 the representation cannot produce `Ref` at `c < e` for touching reads, or below `historyFloor`. | **G4: "… or a typed refusal (`erased-under-view`, `basis-retired{cause}`), never another answer".** TD5 and RL-12 are the lemmas; CL-16/CL-17 take the premise. | The guarantee states what the kernel delivers. |

---

## A. Guarantees

### A.1 Assumptions

These are CG §1, unchanged, with B5 and LK-T refinements marked.

| Id | Statement | Used by |
| --- | --- | --- |
| A-node | Compute nodes crash-stop, and restart with durable state only | all safety |
| A-log | The substrate log meets its contract. Multi: LK G1–G8 within LK's fault model. Default: Kafka with `acks=all`, `min.insync.replicas ≥ 2`, unclean election off, infinite retention, and rack-diverse ISR or a `flush.messages`/`flush.ms` bound, **refused at open if absent** (LF OD-LF-3, RK OD-RK9, X38). **Revision 2:** Kafka acks do not imply fsync, so a correlated power loss of the whole ISR is outside `F(default)`; G9 then detects by the X38 rule, not always | G1, G3, G8, G9 |
| A-obj | The object store is linearizable per key, with conditional writes (CAS) for the ledger | G6, G8, RK RL-13 |
| A-keys | A deleted key (`K_S`, a lineage key) or a punctured keyring leaf is unrecoverable, and a live one is readable | G12, LF L11 |
| A-crypto | Digests are collision-resistant (LF `DigestInjective`, ER-9 `leaf_digest_of_ciphertext`, G18) | L6, L8, G18 |
| A-auth | Principals are authenticated, and capabilities are unforgeable | G10, G19 |
| A-det | `Resolve`, `Apply`, `Ref` and `Codec` are deterministic | G2, G4, G8 |
| A-rate(ρ) | **(B5, LK-T OD-T6)** Each local monotonic clock drifts at most `ρ` from real-time rate | the serving lease (X8), B5 P1, the `L_KEY` leases of ER-4, ER-8 and ER-14, LK-T K1/K2 |
| A-clock(ε) | Clocks are within `ε` of true time | G1.4 accuracy; erasure uses none, since ER-11 judges lateness by a keeper witness |
| A-sync(Δ, ρ) | Eventually, messages arrive within `Δ` | G7, G14, G17 liveness |

**Clock confinement (revised, X40, X42).**
- **Proof rule (U2 amends CG l.67):** beyond-model or deadline safety clauses (G11.2's deadline clause, G16.5) may use A-rate and A-clock; no in-model safety law may.
- The clause-level theorems that use a clock are B5 P1 and the `L_KEY` bounds of ER-4, ER-8 and ER-14, all on a monotonic boot-time clock (A-rate); ER-11 judges an erase's deadline by a keeper witness, never by a node's clock.
- The syntactic fence (C.2) names the clock types (`Micros`, `Instant`, `Rate`, `RealTime`) and the four modules that may mention them (`Serve/Lease`, `Erase/Timed`, `Writer/Policy`, `Liveness/**`). History time `Time` is a recorded value, not a clock type.

### A.2 The guarantees and their owning layer

"Layer" is the product layer that owns the promise. "Kernel" names the module whose primitives deliver it. Bold text is an amendment proposed by a boundary design, and each amendment is an owner decision.

| G | Statement (short; full text CG §3) | Layer | Kernel modules | Main theorems |
| --- | --- | --- | --- | --- |
| **G1** One serial history with recorded system time | One `H_d` per incarnation. Nodes apply prefixes, whole batches, never rewritten. `t_i` is recorded once and strictly increases (OD-4). **Every record carries `prev` (OD-LF-4)** | Engine | `rtdb-fold` (cursor, chain), `tx::system_time`, `rtdb-tenure` (tenancy), `fold::kafka` | LF L1–L6, LOG1–4; B3 TS1–TS10, TH1; B5 T1–T7 |
| **G2** Serializable decisions | Each batch is `Resolve(Fold(H[..p−1]), req)` | Engine | `tx` resolver; B5 S4 gives the basis | `RTDB.Core.Resolve` (Maude port); B5 S4 `resolve_basis` |
| **G3** Acknowledged means durable | An ack implies `H[p]` in every later history within `F(mode)`. Async receipts are not acks. **G3.5 (default mode, U16): a source-acknowledged submission is resolved exactly once, in source order, and its await coordinate maps to the replica position that resolved it** | Engine over the log port | `fold::ack::may_acknowledge`, `fold::intake`, `tenure::session` | LF L17, L18; B5 S2, S3, PO1; `intake_monotone`, `source_resolved_at_most_once`, `resume_exact` (X25) |
| **G4** Reference answers in every representation | An answer at `(d, c)` is `Ref(q, π_L(Fold(H[..c])), ctx)` for every node, tier, codec, accelerator, cache and mode, **or a typed refusal (`erased-under-view`, `basis-retired{cause}`), never another answer (X44)** | Engine | `temporal` (ceiling fold), `maintenance::compact` (`merge_step`), `index::catalog::publish`, `trie::metadata::summarize`, `query::scan` | B3 TR1–TR18, TF1–TF7; B4 CL-1–CL-17, CL-19, CL-20 |
| **G5** Read bases | One cut per read; causal tokens; fresh reads **in both modes, through `head_lin` (X31)**; logical exact tokens; caps filter within the cut; `historyFloor` monotone. **Every reply carries `(d, c, t_c)` (OD-T10).** **G5.8 change feed (U18, X29): `changes(d, after, through)` returns exactly `seg(H_d, after, through]` in whole batches, projected per G4/G11/G19.4, or refuses `cursor-expired` below `max(trimFloor, historyFloor)`** | Engine | `temporal::basis`, `fold::{readiness, changes}`, `tenure::FencedLog::head_lin` | B3 TB1–TB7, TD1–TD4, TR13, TR17; `fresh_read_covers` (S11 generalized); LOG5, LOG5-K; LF L16; `changes_exact`, `changes_erasure_basis` |
| **G6** Nothing needed is deleted | Physical: nothing reachable from a live root is destroyed. Logical: history leaves only by ERASE or a recorded `historyFloor`. A trim never passes the last covering announce | Engine | `rtdb-reclaim` (`reach`, `grant`, `settle`, `trim_bound`) | RK RL-1–RL-14, RL-17; LF L19 (derived, X4); B4 CL-18; ER-6, ER-9 |
| **G7** Eventual reclamation | Unreachable names are deleted within `R` once their last root ends. **Compaction progress clause (OD-CK8)** | Engine | collector shell over `rtdb-reclaim` | RK RL-16 (enabledness/variant); B4 CL-21; TLC on `RTDB.tla` |
| **G8** Exact recovery, honest readiness | Restart reaches `Fold(H[..h])` with `h ≥` every ack, from any retained base and codec. **G8.5 backups (OD-LF-9), with the erasure exception (U8 × U10)** | Engine | `rtdb-fold` (`admit`, `install`, `bases`, `rank`, `readiness`) | LF L7–L16, L20; B4 CL-19 |
| **G9** Declared loss | Beyond `F(mode)`: writes stop, a successor incarnation starts at verified `s`, the declaration is client-visible, and tokens above `s` refuse. **Detection (X38): a loss is detected whenever a surviving cursor, `Announce` or client token lies above the surviving head; a token with `c > head` after catch-up is `rtdb/journal-regressed`** | Engine (fail-closed, `VerifiedCut`); Multi (successor identity) | `fold::install` (`ofSurvivor`, `ofArchive`), `tenure::activation` | LF L9–L11, L20; B5 A3–A5 |
| **G10** Keyed retry has one effect | Scoped key, body digest, window `W` in history time; expired keys refused; **erased receipts keep `(key, principal, position, outcome)` (OD-ER11); a retry against a redacted receipt gets `rtdb/retry-unverifiable{p}`, never success (X39)** | Engine | `tx` receipts (Fold state) | `RTDB.Core.Resolve` receipt laws; `retry_unverifiable_definite` |
| **G11** Logical erasure | An acknowledged erase hides its entities at every cut of the issuer, older cuts included, before any rewrite; descendants mask it within `L_KEY`; between commit and ledger entry a read that could see the rows refuses `rtdb/erasure-pending` (`6-erasure.md` §2) | Engine | `index/src/read.rs` (`LineageErasures`), `db/src/domain/erase_ledger.rs` (masking marks), `session/src/cut.rs` (`require_erasures_masked`) | B3 TR9, TR10, TD1–TD5; ER-2–ER-5, ER-13–ER-15 |
| **G12** Physical erasure and disposal | By `erase_by`, judged by a keeper witness, every copy of an erased entity is unreadable: its pages are punctured behind their successors, log copies die with `K_S`, and copies elsewhere stop opening once the keyring lease ends; **independent exports are outside it, like plaintext already returned to a client (U8)**. The receipt is `Erasure::Armed { unreadable_by }`; disposal deletes the lineage key with the family's last member (`6-erasure.md` §1, §4) | Engine (key *supply* is the platform's) | `db/src/domain/erasure.rs` (the erase job), `storage/src/sealing/keyrings.rs`, `keyhome` | ER-1, ER-6–ER-12, ER-16 |
| **G13** Definite outcomes; fail closed | One of success, a definite refusal, or `unknown`; typed errors; no early ack; **never a positive outcome for a request with no effect (X39)** | Engine | every kernel's `Refusal` enum; `tenure::session::after_unavailable` | B5 S7, S8; LF L5, L10; B3 TF7; RK RL-12; ER-3, ER-5, ER-11 |
| **G14** Progress | Reads, commits and lookups complete; followers keep serving. **G14.2 by mode (X31): Multi, a lost writer is replaced within `q_W` plus seal plus catch-up (OD-WF-1, needs U3(a)); default mode, eventually under A-sync (L6), with the bound measured in qualification** | Engine (requests); Multi (takeover) | `tenure::policy::plan` | B5 L1–L6; LF L11; TLC |
| **G15** Multi noninterference | `d` is invariant under all of `d'`'s activity, **except an erase by an ancestor of `d`, which `d` reads from the ancestor's ledger in place (`6-erasure.md` §2)** | Multi | per-database ledger, stream, key domain | `RTDB.Multi.Noninterference` (`noninterference_mod_forks`); ER-12 scopes an erase to its issuer and descendants |
| **G16** One incarnation per name; exact lineage | Conditional control append; superseded incarnations silent; successor and fork start exact; lineage before serving. **G16.1–G16.2 hold in both modes: the default-mode control stream is the primary's `H` with `Op.Attach`/`Op.Detach` (X32, U17).** **G16.5: after a declared-loss successor is published, no predecessor ack or by-name read admission (OD-WF-2)** | Multi (default-mode instance: engine) | `tenure::activation` (`change_step`, `may_publish`), `tenure::lease` | B5 A1–A5, P1–P3 |
| **G17** Location transparency | G1–G14 across every placement change; safety only from the journal fence plus G8 | Multi | `tenure` | B5 S0, S9, S10; LK-T C1–C3 |
| **G18** Third-party verifiable history | Bytes at position, prefix consistency, lineage; **"which transaction it encodes" holds while the body is retained and its key lives (OD-ER15)** | Multi over LK G10/G11 | `journal-logkeeper` adapter, lineage | LK G10 (imported); ER-9 |
| **G19** Tenant isolation | Capability-scoped; routing never crosses tenants; noninterference of rows, scores and errors (OD-22). **Revision 2: sharing forks stay within one tenant, and an ERASE capability covers every member of the fork domain (U8, X37). G19.4: noninterference per label scope, for rows, scores, errors and change pages (U19, X30)** | Hosted (G19.4: engine) | admission check and `π_L` in the engine | `RTDB.Multi.Noninterference` (rows/scores/errors instance) |
| **G20** Budgets, fair share, idle cost | Typed budget refusals; **idle cost is zero periodic writes (B5 D5, RK "renews nothing", X8 lazy lease)** | Hosted | engine budget hooks | B5 D5 |
| **G21** Funded call at most once | Bijection preserves the recorded funded verdict and applies the funded effect at most once | **Bijection** (OD-11, J27) | — | [`Scope.g21`](https://github.com/bijectionhq/bijection/blob/dc45124b3c67ae09d16f3888eab850621af59c70/verification/lean/Bijection/System/Scope.lean#L70) |
| **G22** Legal holds and custody policy | Engine contribution: G6.2, feed-cursor `Hold` roots, key domains and G19 grants | **Bijection** legal-hold and custody policy (J27) | Feed-cursor `Hold` (X17) | [`Scope.g22`](https://github.com/bijectionhq/bijection/blob/dc45124b3c67ae09d16f3888eab850621af59c70/verification/lean/Bijection/System/Scope.lean#L78) |

**Proposed additions** (each is an owner decision):
- **G8.5 Backups** (OD-LF-9; U10; restated for U8 × U10, CS S6). An exported in-domain backup at cut `c` restores exactly `Fold(H_d[..c])` into a fresh incarnation, offline, **unless an ERASE committed after `c` has reached `δ + P`, in which case the restore refuses `rtdb/backup-erased{e}`**. Independent exports re-encrypt under their own keys and are outside G12 (they are plaintext already handed to a client, as far as the erasure contract goes).
- **G3.5 Default-mode intake** (U16, X25), as stated in the G3 row.
- **G5.8 Change feed** (U18, X29), as stated in the G5 row.
- **G19.4 Label noninterference** (U19, X30), as stated in the G19 row.
- **G16.5 Declared-loss silence** (OD-WF-2; U2), as stated in the G16 row.
- **G7 compaction clause** (OD-CK8; U11). Under A-sync, every table with eligible inputs is eventually compacted within its policy bound.

### A.3 Which layer owns what

| Layer | Owns | Does not own |
| --- | --- | --- |
| Engine kernel (pure crates `rtdb-fold`, `rtdb-reclaim`, `rtdb-tenure`, plus the pure modules of `tx`, `temporal`, `trie`, `index`, `maintenance`) | G1–G14 statements and proofs; G16.1–G16.2's default-mode instance; G19.4; **exactly one lease, `tenure::lease::valid` (X40)** | placement, policy leases, key supply |
| Engine shells (`replication`, `db`, `storage`, `node`, `server`) | I/O, retries, scheduling, caches as `RootTable` clients (X35) | any decision a kernel makes |
| Multi (`db/src/multi`, `server/src/multi`, `multi`, `lineage`) | G15–G18: incarnation naming, activation, lineage, the LK adapter | fencing logic (LK), the history definition (engine) |
| Logkeeper | per-stream fence, durability, proofs, salvage, keeper repair (LK G1–G14) | who should write (B5 §1.4) |
| Hosted platform | G19, G20; capability issuance | engine safety |
| Bijection | G21, G22, custody placement and release, funding, Timed Store | engine behaviour |

---

## B. The kernel

### B.0 Shape

```text
              ┌──────────────── RTDB.Core.History  (Entry, Pos, Coord, chain, seg, Fold) ─────────────┐
              │                                                                                      │
   rtdb-fold  ── decide/step, admit/install, bases/rank, readiness, may_acknowledge, kafka::TermFence │
   tx         ── assign (system time), Resolve, receipts                                             │
   temporal   ── Basis/window, admit/step over Ceiling, answer/Erased                                │
   trie/index/maintenance ── summarize, merge_step, publish over TableCat                            │
   rtdb-reclaim ── create/retain/release/end/grant/settle (+clip), reach/plan/trim_bound/classify/why │
   rtdb-reclaim::erase ── tainted/arm/plan_rotation/admit_publish/clip_plan/withheld/dispose/receipt │
   rtdb-tenure ── tenancy::admit_committed, session::step, policy::plan, activation, lease           │
              └──────────── ports: FencedLog (LK | Kafka), ObjectStore+CAS, KeyService ───────────────┘
```

Every kernel crate or module is sans-IO. The rule comes from LF §4.1: `#![forbid(unsafe_code)]`, a dependency test with `cargo tree` (no `tokio`, `arrow`, `object_store` or `rtdb-storage`), and a `clippy.toml` `disallowed-methods` list (`SystemTime::now`, `Instant::now`, `Timestamp::now`, `rand::*`). The only clock values are function *inputs*: `now` for `lease_valid`, the timed wrappers of `withheld`/`clip_plan` and `drain_elapsed`, and a monotonic stamp for `arm`'s timeliness check (X28). `assign` takes its observation as a history `Time` value (X42).

**Crate dependency graph (revision 2, CE 12).** Arrows point from a crate to what it depends on; it must stay acyclic, and a `cargo metadata` test in `rtdb-reclaim` and `rtdb-fold` (W0) fails on any edge outside it:

```text
rtdb-types (incl. types/src/kernel.rs, the Rust mirror of RTDB.Core.History)
  ← rtdb-temporal, rtdb-reclaim            (reclaim depends on types only)
  ← rtdb-fold (implements reclaim's edge-supplier trait), rtdb-crypt (Condemned<Key> from reclaim),
    rtdb-storage (deletes only with a reclaim Grant), rtdb-index (life_edges, π_L)
  ← rtdb-tenure (calls fold::readiness), rtdb-maintenance
  ← rtdb-query (calls tenure::lease::valid, reclaim::erase::withheld) ← shells (replication, db, node, server)
```

### B.1 Shared values (`RTDB.Core.History`; Rust `rtdb-types` plus `rtdb-fold::history`)

```text
Pos        := ℕ                                     -- 1-based position in H_d
Coord      := (t : Time, ord : ℕ)                   -- B3 OD-T3; = B4 Prec; TH1 relates it to Pos
Entry      := Batch b | Announce a | Publish p | Claim c | Release r
            | Hold h | Lineage l                     -- X2; one owning fold each; Receipt is an Op (X33)
Batch      := { t, ops : List Op, key? : RetryKey, prev : Digest,         -- prev over stored frame bytes (X36)
                intake? : (Src × Coord), replay_from : Option Pos }      -- X25; LK U7(c), = newest Announce < at (U15)
Src        := Source | External id                                        -- X25; Multi: intake = none
Op         := Put | Delete | Erase{scope, bound} | Floor{F} | DropTable | Assert
            | Attach{name, inc, log} | Detach{name} | Receipt ρ | ...     -- X32, X33
Announce   := { through, root, codec, keys, chain, fold := σ_cat(Fold H[..through]) }  -- σ over catalog + metadata (X34)
Cut        := (d : Incarnation, c : Pos)
Token      := (d, c, selectors, query_clock, zone)  -- logical (OD-6)
Basis      := { cut : Pos, seen : Pos, cap : Time, valid : Sel }       -- B3; seen = local applied head at admission (X6, X27)
t_c        := time of the last Batch at or below c                    -- X43
Ctx        := { zone, labels : LabelScope, ... }                       -- π_L (X30)
Name       := Obj (inc, seq) | Pos p | Cut c | Key (domain, gen) | Src p  -- RK; inc = Incarnation (X9); Src (X25)
Owner      := Session p | Hold h | Fork f | Recovery a | Head          -- RK
Epoch      := ℕ ; TenureKind := Writer | Custody                        -- B5, LK
```

### B.2 Log and fold (`rtdb-fold`, `rust/crates/fold`; LF §2)

**State.** `Cursor { cut, chain, folded }`. The only durable state is `H` and the images that announces certify.

**Primitives** (LF §2.2; the signatures are LF's):
- `decide(cursor, record) → Apply | Skip | Gap | Regressed`, checked against the chained `prev` (OD-LF-4). `step(cursor, record, &mut M: Machine)` applies `Machine::apply` exactly once per position (L3–L6).
- `Machine { prepare, apply }` and `kind(entry)`. Each `Entry` kind is routed to its owning machine (X2).
- `Codec::{checkpoint, restore}` contains no clock (L7). `capture` produces an image at a cursor.
- `admit(CandidateSummary) → Result<VerifiedCut, Refusal>`. The constructors are `ofRestart`, `ofSurvivor`, `ofArchive`, `ofFork` and `ofLossless`. The admit clauses bind the announce, the exact suffix, `fold = σ(...)` (OD-LF-5) and a supported codec (OD-LF-7).
- `install(VerifiedCut) → Folded` (L9–L12). It is the only recovery path (OD-LF-12).
- `bases`, `base_for`, `rank` (L13–L15).
- `readiness(…) → Writable c | Fresh c | Readable c | Regressed`, with no grant input (L16, X20).
- `may_acknowledge(at, durable, applied, mine)` (L17).
- `genesis(ann, img)` creates a successor or fork (L20).
- `kafka::TermFence::admit` with the verdicts `Apply | Fenced | Discarded | Voided`, and no `Unsequenced` (X19). A `Barrier{term}` record is `Discarded` and serves `head_lin` (X31).
- **`intake::{admit, hw}`** (X25): `Skip` when `intake ≤ intake_hw src`; `resume_point(Fold) = intake_hw Source + 1`.
- **`changes(after, through) → Result<Pages, CursorExpired>`** (X29), pure over `H` and the basis rule.
- **`digest::sigma_cat`** (X34), over the catalog digests that W5's `catalog::digest` supplies plus the `Fold` metadata.
- `decide` also checks `replay_from` equals the newest `Announce` below `at` (U15), and chain-checks `at < cut` against the retained window (X36).
- `may_trim`/`may_destroy` are kept as **queries that delegate to `rtdb-reclaim`** (X4). They are not independent rules.

### B.3 Temporal (`tx::system_time`, `temporal`; B3 §2)

**Primitives** (B3):
- `assign(lead, prev, TimeReq) → Result<Time>`, where `TimeReq = Observed o | Explicit r o | Hint h o`. It is strict and never returns an open time (TS1–TS5), and it is bounded by `lead` (TS7, OD-T4).
- `window(sel, cut, query_clock) → Basis`, with `query_clock = max(x ?? o, t_c)` (TB5, OD-T5). A cap is a sub-cut (TR5).
- `admit(e_t, erase, Basis{cut, seen, cap}, entity_erased) → Skip | Apply | Refuse`, followed by `step` over a normal-form `Ceiling` (TF1–TF4). The representations `PointCell`, `Coverage`, `Rectangles` and `Recency` are simulations (TF5, TF6).
- `answer(E, b, meets, w) → Result<Rows, ErasedUnderView>` (TD1–TD5). It is the clock-free refusal decision for every admission. **ER's `withheld` is the second decision (X27):** the deadline gate for views admitted before `e`, plus refusal for unapplied and pending-inherited erasures.
- **`π_L(scope, state)`** (X30), applied before evaluation, in `index/src/branches/visibility.rs`.

### B.4 Representation and compaction (`maintenance::compact`, `index::catalog`, `trie::metadata`; B4 §2)

**State.** `TableCat { live, life, flushed, erased, floor, retired }`. Catalog records are `Publish` and `RetireTable`, plus the folded views `NoteErase` and `NoteFloor`, which are not log records (B4 l.218; X11).

**Primitives.**
- `merge_step(inputs, params) → Result<Outputs>`. The stages are: the mask from `Fold` (every ERASE at or below the base), drop invisible pieces, drop markers only below `historyFloor` (CL-7), then route (CL-8).
- `publish(TableCat, Pub, at) → Applied | AlreadyApplied | Refused(cause)`. A publication names its inputs. A plan made before an ERASE on its table is refused with `ErasedSincePlan` (CL-14, OD-CK1, OD-CK5). Retirement refuses with `TableRetired` (CL-20).
- `summarize(page) → Summary`, the one producer (X10).

### B.5 Reclamation: the one reachability relation (`rtdb-reclaim`; RK §2)

**State** (RK): `born`, `ended`, `dropped`, `granted`, `dead`, `edges : Name → Option (Set Name)` (with digests on edges, OD-RK4), roots per owner, `floor`, `epoch`. There is one CAS ledger object per incarnation (OD-RK2), and durable roots are `Hold` and `Recovery` entries in `H`.

**Steps:** `create`, `retain`, `release`, `end(owner, cause)`, `grant`, `settle`, plus the derived `clip` (emitted by ER's `clip_plan`, X7).

**Queries:** `reach`, `plan`, `trim_bound`, `classify(root, cut) → Ok | Refusal(cause) | Fault`, and `why(name)`.

**Process side:** `RootTable::{admit, drop_local, propose, adopt}` (RL-11).

**Edge suppliers** (X4). Each is a pure function owned by the named boundary and called by the collector shell:

| Supplier | Edges | Owner | Law it must satisfy |
| --- | --- | --- | --- |
| `fold::cover_edges(ann)` | `Recovery a → {image closure, Pos(a.through+1..head), Key g for g ∈ a.keys}` | LF | RL-9(c); L19 derived |
| `catalog::life_edges(TableCat)` | `Cut c → Obj n` iff `a_n ≤ c < r_n` | B4 | CL-18 = RL-10 premise |
| `erase::key_edges(manifest)` | `Obj u → Key g` for `g ∈ wraps u`; `Pos p → Key g_seal(p)` | ER | ER-1, ER-9 |
| `compact::job_edges(job)` | `Session(job) → outputs` until `publish` | B4 | RL-1 via RL-7 |

**Policy instances** (RL-7): `historyFloor`, session `Range lo`, epoch marks and generation marks. Each is safe because it over-approximates `reach`.

### B.6 Erasure (`db/src/domain/erasure.rs`, `db/src/domain/erase_ledger.rs`, `storage/src/sealing/keyrings.rs`; ER §1–§4)

**Keys** (ER §1): a segment key `K_S` per log segment, a lineage key per fork family, a publication keyring per publication whose leaves derive page and chunk keys, and custody group keys; `L_KEY` (30 s, boot-time clock) bounds every cached key.

**Read law** (ER §2): a read masks the erases of its lineage chain through one `LineageErasures`; a missing key reads as absent only where the masks explain it; `rtdb/erasure-pending` covers the interval between an erase's commit and its ledger entry.

**Erase job** (ER §4): arming records `Erasure::Armed { unreadable_by }` and the ledger entry; the job writes each touched page's successor under a patch, punctures the old leaf in the same keyring swap, audits the subtree without trusting summaries, and judges each landing by a fresh keeper witness, raising an incident past `erase_by`.

### B.7 Fencing and tenure (`rtdb-tenure`, `rust/crates/tenure`; B5 §2)

- **Ports (X31).** `FencedLog { claim(e), append(e, at, batch), head_lin(e) }` in both modes: in Multi backed by LK `seal`/`append`/`head(Linearizable)`; in Kafka by a term claim with `NoOp{term, seq: 0}` read back, and `head_lin` by a `Barrier` append read back. `TerminalLog : FencedLog { claim_guarded(e, guard), end(e, z) }` in Multi only, with `Guard = None | Quiet{q_W}` (U3).
- **Session phases (X26):** `Claimed → Installed → Writable`. `session::step` emits `LedgerInstall{epoch}` after the claim; `Serve` and `Append` are unreachable before `Installed`.
- `tenancy::admit_committed(t, epoch, kind)`: the Multi fold. Every `Err` is `rtdb/journal-regressed`.
- `session::{step, next_epoch, handoff_ok, after_unavailable}` (S0–S12).
- `policy::plan(Observation) → Stay | Claim{e, guard, expect} | Release{to}` (D1–D6). It is liveness only, and `Safety.lean` does not import it.
- `activation::{change_step, may_publish}` (A1–A5).
- **`lease::{valid, renew_plan}`**: the merged serving lease (X8), the engine's only lease (X40). It replaces `permit::permit_valid` and `erase::fresh_enough`. A renewal reads the ledger version, the `armed` sets of the sharing-domain ancestors (X37) and, in Multi, the activation binding. `drain_elapsed(closure_seen, now, Λ, ρ)` is kept for the declarer (P1).
- **`ended(view)`** is `View.ended` in Multi and `catalog[name] = Detached` in default mode (X32).

### B.8 Interfaces between boundaries

| ID | From → To | Content | Lean | Rust |
| --- | --- | --- | --- | --- |
| I1 | History → all | `Entry`, `Coord`, `seg`, `Fold`, TH1 | `RTDB/Core/History.lean`, `Core/Fold.lean` | `rtdb-fold::history`, `rtdb-types` |
| I2 | Log port → Fold, Tenure | committed histories growing within `F`; `FencedLog` obligations PO1–PO5 | `RTDB/Log/Port.lean`, `RTDB/Writer/Port.lean` | `tenure::FencedLog` |
| I3 | Temporal → Repr | `answer`, `Erased`, `Ceiling` normal form, batch normal form (TR12) | `Core/Temporal/*` → `Repr/*` | `temporal` → `maintenance::compact` |
| I4 | Repr → Reclaim | `life_edges` (CL-18), `job_edges` | `Reclaim/Compaction.lean` | `index::catalog` → `reclaim` |
| I5 | Fold → Reclaim | `cover_edges`; `ClosureComplete` hypothesis | `Recovery/Cover.lean` ← `Reclaim/Log.lean` | `fold::cover` → `reclaim` |
| I6 | Reclaim → Fold, Temporal, Erase | `classify` causes (`Erased(e)`, `SessionExpired`, `Disposed`, `Floor`) | `Reclaim/Classify.lean` | `reclaim::classify` |
| I7 | Erase → Reclaim | `key_edges`; `clip_plan` emits RK `clip`/`end` steps; `Condemned<Key>` | `Erase/Ledger.lean` | `reclaim::erase` |
| I8 | Temporal → Erase | `answer`'s refusal; the generalization `erase_as_if_never_bounded` (ER X1) | `Core/Temporal/Refusal.lean` → `Erase/Views.lean` | `temporal` → `reclaim::erase::withheld` |
| I9 | Tenure → Fold | `Serve{cover}` only after `readiness = Writable` (S3, L16) | `Writer/Session.lean` imports `Recovery/Readiness.lean` | `tenure::session` calls `fold::readiness` |
| I10 | Tenure ⇄ Reclaim | **two-way (X26):** Tenure supplies `LedgerInstall{epoch}` before `Writable`; Reclaim requires `Installed` before any RL-4 admission and fences every grant CAS by the installed epoch (RL-13, S12) | `Writer/Session.lean` ⇄ `Reclaim/Concurrency.lean` | `tenure::session` → `reclaim::install`; collector shell |
| I11 | Lease → Erase, Activation | `lease::valid` gates answers (ER-8) and acks (P1) | `RTDB/Serve/Lease.lean` | `tenure::lease` |
| I12 | Repr → Fold | catalog `checkpoint`/`restore` is the `α` obligation of `Codec` (CL-19); `catalog::digest` feeds `σ_cat` (X34) | `Repr/Catalog.lean` → `Recovery/Image.lean` | `index::catalog` |
| I13 | Fold → Reclaim | `trim_bound_src` edge supplier for the source log (X25) | `Core/Fold.lean` → `Reclaim/Log.lean` | `fold::intake` → `reclaim` |
| I14 | Fold → Read, Erase | `changes` pages and their basis (X29) | `Read/Changes.lean` | `fold::changes` |
| I15 | Repr → Read | `π_L` before evaluation (X30); G19.4 | `Read/Visibility.lean` | `index::branches::visibility` |
| I16 | Erase ⇄ Erase (fork) | pull of ancestors' `armed` at lease renewal; `admit_append` by the child writer; `fork_domain` port query (X37) | `Erase/Forks.lean` | `reclaim::erase::{inherited_for, fork_domain}` |

### B.9 Interface with Logkeeper: every point where the two designs must agree

The fencing boundary (B5) was checked against LK-T (`2-takeover.md`) and the LK unified README (revision 2). **Revision 2 re-checks every row against LK-D (`DECISIONS.md`, 2026-12-02), which applied every LK recommendation and launched the LK wave** (CS S10, CE 3). Each row is a contract term. **Status** says whether the current LK text already agrees. Rows that need the LK owner are collected in U3 and U15 and must be settled **before LK Phase 2 Rust types merge** (none had at LK `main` `51735949`).

| # | Term | RTDB use | LK source | Status |
| --- | --- | --- | --- | --- |
| LA-1 | One history per stream: records contiguous from 1, never rewritten | `H_d` in Multi (G1) | LK G1 | agrees |
| LA-2 | `seal` covers every prior ack; nothing commits under a lower ballot afterwards; same-epoch restart fenced; `Fenced` definite | PO1, PO2, PO3; S1, S2 | LK G2.1, G2.2, G2.4, G2.5 | agrees |
| LA-3 | A mutation commits only under the caller's full sealed ballot, checked against the transport identity | B5 S6 epoch freshness; X16 | LK G2.3, X24 | agrees |
| LA-4 | `Fenced{current, tenure}`, where `current ≥ e` is a witnessed promise, not a free epoch | S6 (`seen` absorbs `current`); D6, S9 (`tenure = Custody`) | LK G2.7, X12, LK-T OD-T4 | agrees |
| LA-5 | No invention: a quiet hand-off returns exactly the committed head | PO4 `seal_exact`, S10 `handoff_exact` | LK G2.8, LK-T K4 | agrees |
| LA-6 | `append(s, e, at, rs)` with the refusal set, identical-retry semantics, and `Unavailable` meaning "some prefix" | S7 `definite_or_unknown`, `after_unavailable` | LK G3, X25 | agrees |
| LA-7 | `head(Linearizable)` is monotone and confirms `mine`. `head(Acknowledged)` covers prior acks without the writer. `View{head, floor, epoch, tenure, mine, ended, retained_bytes}` | `FencedLog::head_lin` in Multi (X31); `fresh_read_covers`; LF `readiness` (`.regressed ↔ head < cut`); cold reader | LK G5, U6(d) | agrees. RTDB reads `tenure`, `mine` and `ended`, and must not use `quota` (dropped) |
| LA-8 | The floor is monotone and moves only under the newest **Writer** ballot. Links are never discarded | RK RL-9 (`trimFloor`); only the RTDB writer trims | LK G6, X24 (`Trim` needs Writer) | agrees |
| LA-9 | `end(stream, epoch, size) -> ()` is conditional on `size = head`. Afterwards only `Seal`/`Reconfigure` links commit, `seal` returns `Ok(size)` with `View.ended`, and `trim` is allowed | `TerminalLog::end` (X31); A3; ER disposal (OD-ER7); X23 | LK G8, X10, U5(c) | **RTDB must adopt the revision-2 signature** (`multi/src/application/disposal.rs` checks `View.ended`, LK G.5) |
| LA-10 | Prefix-consistent verified cuts; inclusion proofs; survivor certificates `S_k` after majority loss | G9 `ofSurvivor`; G18 | LK G10, G11 | agrees |
| LA-11 | `stamp(challenge)` gives `f+1` attested bounds | **No RTDB safety use.** It serves only clock-accuracy checks (B5 §1.4 last row) and Bijection G21 | LK G12, U2b | agrees. RTDB drops the clock-agreement gate on `seal` (OD-WF-6) |
| LA-12 | The journal has no writer timeout. A Custody tenure commits only `Seal`/`Reconfigure` links (K4), and its epoch changed no record | D6 `custody_retake_immediate`, L5, S9 | LK-T §2.1, K4, C2; LK G9 | agrees |
| LA-13 | **The keeper quiet guard on Writer seals:** `guard: None \| Quiet{ms}` | B5 OD-WF-1(b), L1, L2, L4; G14.2's Multi bound | LK-T OD-T1 (Custody only); LK U14 **applied as (d)** in LK-D: the keeper rule is `promised = none ∨ promised = b ∨ b.tenure = Writer ∨ idle_ms ≥ quiet_ms` (LK README l.283), so Writer seals are unguarded | **disagrees. Joint decision U3:** (a) LK reopens U14 and adds the guard to `seal` before its Phase 2 types; (b) RTDB falls back and states G14.2 in Multi as eventual (L6-style) with the bound measured. Safety is unaffected either way (S0) |
| LA-14 | Parameter relation `QUIET ≥ 4·q_W`, checked when RTDB builds a genesis and at start, so that a live RTDB holder moves members before custody could open | B5 OD-WF-9; LK-T O-R3 | LK-T OD-T12 (`lane_timeout < quiet_ms/4`), X14 `Params.quiet_ms ≥ QUIET_MIN_MS` | agrees once the RTDB genesis builder sets `quiet_ms` |
| LA-15 | Holder confirmation: an identity-bound `Observe{b}` is activity | X16 (read-only holder) | LK-T OD-T5, LK X6, X24 | agrees. LK-T OD-T5's original premise (staged restore at `Lsn(1)`) is moot for RTDB (B5 §7.1) |
| LA-16 | **No managed writer grants, and no wall-clock values in the chain** | B5 OD-WF-4 | LK U0(b), E42–E44 | agrees in the designs. **Both `main`s still carry the grants** (drift above) |
| LA-17 | `Lease`/`WriterRelease` | **RTDB deletes its in-stream `Lease`** (OD-WF-1). The single release record is `Release{to?, retire}` (OD-WF-5), and retirement is LK `End` | LK G.5: "Managed grants (U0(b)) → `Lease`/`WriterRelease` records" | **disagrees. U15:** LK G.5 must say "`Release` records; no `Lease`". LK W9 is already building against `Lease` records |
| LA-18 | The replay bookmark is deleted, and RTDB carries a pointer | **Revision 2 adopts LK U7(c):** every RTDB record envelope carries `replay_from : Option Pos` = the newest `Announce` position below it (B.1). `decide` checks it, so a lying pointer is `Regressed`, and a cold reader jumps from the head record to the announce | LK U7 **applied as (c)**; LK E5 ("every RTDB record envelope … carries `replay_from`") | **agrees after revision 2** (U15). Revision 1 called it "compatible" while offering no envelope field (CS S10) |
| LA-19 | Timed originals | **Revision 2:** they are ordinary `Batch` writes into a Bijection-owned table, authored by Bijection's adapter (authorization, effect at `c+1`, `Evidence`/`Refuse` at `c+2`). The engine folds them as data and gives them no special law; the Timed Store logic stays out (OD-11, E24) | LK U2a **applied as (d)** ("Timed originals become RTDB records") | **compatible once written down (U15):** "RTDB records" means rows in RTDB's stream authored by Bijection, not an engine record kind. Bijection's acceptance of the `f+1` clock premise is LK-D's open follow-up |
| LA-20 | Crypto-erasure of history: an LK leaf digests sealed bytes. LK destroys its own history keys (U18) | ER-22; OD-ER10 | LK U18(b); "OD-D3(b)" in CG | agrees |
| LA-21 | Holds are RTDB records, not LK objects | X17 | LK E42 | agrees |
| LA-22 | `create` is idempotent, an ended genesis returns `Ended`, IDs are never reused | G16.2 (ids never reused) | LK G7, X23 | agrees |
| LA-23 | The tenure fold is consumed as `RTDB.Log.Logkeeper` → LK `Takeover.Tenure` and `Liveness.{PartialSync,Progress,Consumer}` | `RTDB/Writer/Port.lean`, `RTDB/Liveness/Takeover.lean` | LK C.1 module names | **Pin a pushed LK `main` SHA** (memory: pin only `main` commits). RTDB imports module names, so an LK rename breaks the build, which is intended |
| LA-24 | LK-T OD-T11 items 1–4 (skip the competing-seal wait on Custody; seed `writer_attempt` from `View.epoch`; genesis `quiet_ms`; restate RD text) | 1 is moot (no wait remains); 2 is S6; 3 is LA-14; 4 is W9 docs | LK-T OD-T11 | agrees |
| LA-25 | Toolchain `leanprover/lean4:v4.35.0` | X1 | LK C.1 | agrees |
| LA-26 | **Who owns RTDB's Logkeeper adapter** | RTDB W8 (lane) owns the `db`/`server`/`multi` call sites | LK U24 **applied as (c)**: LK W9 "Owns: RTDB `rust/crates/journal-logkeeper/**` and the call sites listed in G.5" (LK README l.1228); those call sites (`db/src/journal.rs:226-234`, `server/src/multi/activation/recovery.rs:1271-1283`, `multi/src/application/disposal.rs:428-440`, `server/src/multi/portable_backup/recovery_lag.rs:52`, `crates/multi/src/main.rs:251`) are Codex-lane files | **disagrees. U15:** LK W9 owns `journal-logkeeper/**` only and exposes the adapter API; RTDB W8 owns every call site. Three owners for one file is not allowed (CE 3) |
| LA-27 | Logkeeper's own G.5 list (`close_at` → `seal + end + verify_cut`; `ended` mapped fail-closed; `verify_authority`; keyed genesis U8(d); `stamp` U2b) | W8's wiring deliverables (G.2) | LK G.5 | agrees, except the `Lease` row (LA-17) |
| LA-28 | LK Phase 2 types are the deadline for any `seal` signature change | U3 | LK README l.898 (Phase 2 checkpoint), LK-D ("every checkpoint … is cleared") | LK `main` `51735949` has no Rust kernel type yet; the window is open but closing |

---

## C. Lean

### C.1 Module hierarchy (`verification/rtdb/`, namespace `RTDB`, Lean 4.35.0)

Each level imports only levels above it. Bracketed tags name the owning workstream (G.2).

```text
RTDB/Core/History.lean          Entry, Pos, Coord, Batch, Announce, chain, seg, WF          [W1]
RTDB/Core/History/Time.lean     TimeReq, assign; TS1–TS10; TH1                              [W4]
RTDB/Core/Fold.lean             Machine, applyEntry, fold; L1, L2, L2b; intake laws (X25)   [W1]
RTDB/Core/Control.lean          Attach/Detach catalog fold; G16.1–2 default instance (X32)  [W1]
RTDB/Core/Resolve.lean          Resolve, receipts, retry window; G2, G10 (Maude port)       [W1]
RTDB/Core/Values.lean           type join, ordering, IidByteOrder                           [W1]
RTDB/Core/Temporal/{Span,Basis,Ref,Laws,Refusal,Ceiling,Fold,Controls}.lean   B3           [W4]
RTDB/Log/{Port,Kafka,Logkeeper}.lean     LOG1–LOG5                                         [W1]
RTDB/Repr/{Events,Den,Heap,Floor,Layout,Recency,Summary,Merge,Catalog,Refinement,Exec,Controls}.lean  B4  [W5]
RTDB/Repr/Temporal/{PointCell,Coverage,Rectangles,Recency,Normalize}.lean     TF5, TF6     [W4]
RTDB/Read/Ack.lean              mayAcknowledge; L17                                         [W2]
RTDB/Read/Changes.lean          changes; G5.8 (X29)                                         [W2]
RTDB/Read/Fresh.lean            fresh_read_covers (S11 generalized; X31)                    [W2]
RTDB/Read/Visibility.lean       π_L; G19.4 label noninterference (X30)                      [W4]
RTDB/Recovery/{Cursor,Image,Install,Select,Readiness,Cover,Successor,Trace,Oracle,Controls}.lean  LF  [W2]
RTDB/Reclaim/{Name,Graph,State,Step,Safety,Log,Interval,Process,Classify,Concurrency,
              Policy,Minimality,Liveness,Exec,Controls}.lean, Refines/{Default,Multi}.lean  [W3]
RTDB/Reclaim/Compaction.lean    CL-18, CL-21                                                [W5]
RTDB/Erase/{Scope,Keys,Ledger,Views,Timed,Physical,Receipts,Forks,Meta,Live,Exec,Controls}.lean  [W7]
RTDB/Writer/{Tenure,Port,Session,Safety,Policy}.lean                                        [W6]
RTDB/Serve/Lease.lean           merged serving lease (X8): stale_service_bounded; P1–P3     [W6]
RTDB/Multi/{Activation,Noninterference,Lineage}.lean    (Permit folded into Serve/Lease, X40) [W6 for Activation; W8 for the rest]
RTDB/Liveness/Takeover.lean     L1–L5                                                       [W6]
RTDB/Trace/Temporal.lean, RTDB/Recovery/Trace.lean   executable trace checkers              [W4, W2]
RTDB/Link/<Area>.lean           generated equivalences, one per Verus area                  [area owner]
```

### C.2 Rules (audit owned by W1; run by W0's `gate.py` and CI job)

- There is no `sorry`. `#print axioms` for every theorem shows only `propext`, `Classical.choice` and `Quot.sound` (`verification/rtdb/audit_axioms.py`, ported from LK).
- **Import fences.** These are checked by an import-graph script:
  - `RTDB/Writer/Safety.lean` and `RTDB/Multi/Activation.lean` do not import `RTDB/Writer/Policy.lean` (S0).
  - Nothing under `RTDB/Core/Temporal` mentions owned writes, archives, clock slots or funding (B3).
  - `RTDB.Erase` imports no `RTDB.Multi` (ER §3.1).
  - **Clock fence (X42):** the clock types are `Micros`, `Instant`, `Rate` and `RealTime`. Only `RTDB/Serve/Lease.lean`, `RTDB/Erase/Timed.lean`, `RTDB/Writer/Policy.lean` and `RTDB/Liveness/**` may mention them (ER-21, extended in A.1). History `Time` is not a clock type.
  - `RTDB/Writer/Session.lean` imports `RTDB/Reclaim/Concurrency.lean`'s install interface only (I10), never the collector.
- `RTDB/Log/Logkeeper.lean` does `require logkeeper` at a pushed LK `main` SHA (LA-23).
- Every executable `def` has a `step_fn_sound` theorem linking it to its relation (RK, ER, B4 `publish_fn_sound`).

### C.3 Theorems

Each line is one Lean theorem, given as name and statement. "⇐" names what it ports.

**`RTDB.Core.Fold` / `RTDB.Log` (W1).**
- L1 `fold_append`: `fold (p ++ q) = q.foldl applyEntry (fold p)`, with `fold_congr`.
- L2 `control_invariance`: `fold h = fold (h.filter Entry.isBatch)`.
- L2b `product_fold`: `fold_{M₁×M₂} h = (fold_{M₁} h, fold_{M₂} h)`.
- LOG1 `committed_prefix_mono`: `raw₁ <+: raw₂ → committed raw₁ <+: committed raw₂`.
- LOG2 `stale_never_committed`: a record below the high term is never a batch. ⇐ `FencedTermAdmission`.
- LOG3 `void_after_gap`, `claim_opens_term`, `ack_survives_claim`.
- LOG4 `kafka_history_is_function`.
- LOG5 `logkeeper_view_sound`: LK G1 + G5 + G6 imply that every page is a segment of `H` and every linearizable head covers every acked append.
- **LOG5-K `kafka_head_covers_acks`** (X31): under A-log, the read-back offset of a `Barrier` appended after invocation exceeds every offset acknowledged before invocation.
- **Intake (X25):** `intake_monotone`; `source_resolved_at_most_once` (each `(src, coord)` appears in at most one effective batch); `resume_exact` (a leader resumes at `intake_hw Source + 1` of the installed `Fold`).
- **Control (X32):** `attach_unique` (one incarnation per name in the catalog fold), `detach_terminal`.
- **`replay_from_exact`** (U15): a record's `replay_from` is the newest `Announce` below it.
- `RTDB.Core.Resolve`:
  - `resolve_serializable`: every batch equals `Resolve(Fold(H[..p−1]), req)`. ⇐ Maude `Resolution`.
  - `retry_one_effect`: within `W`, the same key and body give the original outcome and position.
  - `retry_expired_refused`.

**`RTDB.Core.History.Time` and `RTDB.Core.Temporal` (W4; B3 §3.2).**
- System time:
  - TS1 `assign_strict`: `assign lead (some p) r = .ok t → p < t`.
  - TS2 `observed_minimal`.
  - TS3 `explicit_iff`: `= .ok r ↔ p < r ∧ r ≤ bound lead o ∧ r < tMax`.
  - TS4 `hint_stepped`.
  - TS5 `never_open`.
  - TS6 `trace_strict`.
  - TS7 `bounded_lead`.
  - TS8 `abort_fallback`.
  - TS9 `recorded_once`.
  - TS10 `interactive_open_is_commit`.
- TH1 `cut_is_time`: `e.pos ≤ c ↔ e.t ≤ t_c` (X43: `t_c` is the time of the last `Batch` at or below `c`), and coordinate order equals `(pos, ord)` order.
- Basis:
  - TB1: `cap ≤ t_cut + 1` (in `Time`, X43).
  - TB2: defaults.
  - TB3: clamp to `[cut, cut+1)`.
  - TB4: `BETWEEN`/`FROM` spans.
  - TB5: `query_clock ≥ t_c`.
  - TB6: chronon flooring.
  - TB7 `two_coordinates_needed`.
- Reference semantics:
  - TR1: half-open spans.
  - TR2: `Span.all.mem t ↔ Addressable t`.
  - TR3: at most one row per `(k, v, s)`.
  - TR4 `gate_free_winner`.
  - TR5 `cap_is_subcut`.
  - TR6 `no_leak`.
  - TR7 `correction_scope`.
  - TR8 `delete_wins`.
  - TR9 `erase_as_if_never`, for every cap.
  - TR10 `no_resurrection`.
  - TR11 `per_entity`.
  - TR12 `same_batch` and `batch_normal_form`.
  - TR13 `suffix_invariance`.
  - TR14 `perm_invariance`.
  - TR15 `constant_between_breakpoints`.
  - TR16 `settled_past`.
  - TR17 `read_your_writes`.
  - TR18 `canonical_rows`.
  - ER's requested **X1 `erase_as_if_never_bounded`** (ERASE with `bound ≤ at`).
  - **`restrict_le`** cap stability.
- Refusal:
  - TD1 `sound`.
  - TD2 `justified`: a refusal implies an erasing event with position in `(cut, seen]`.
  - TD3 `fresh_never_refuses`: `seen = cut → ok`.
  - TD4 `deterministic`: depends only on `E.filter (t ≤ seen)`, `m` and `w`.
  - TD5 `withheld_never_substitutes`.
- Fold and representations:
  - TF1 `overwrite_spec`.
  - TF2 `window_exact`, `clip_exact`.
  - TF3 `fold_eq_rows` (main theorem).
  - TF4 `unsorted_refused`.
  - TF5a–c `PointCell`, `Coverage`, `Rectangles` simulations.
  - TF6 `recency_bound`.
  - TF7 `shell_only_refuses`.

**`RTDB.Repr` (W5; B4 §3.2).**
- CL-1 `den_add`.
- CL-2 `answers_factor`: `answers R b = obs b (norm (den R))`. This is the link to B3's `answer` (X2).
- CL-3 `ctx_congr`.
- CL-4 `drain_sorted_unique`, `fail_closed`.
- CL-5 `drop_invisible`.
- CL-6 `masked_drop`.
- CL-7 `marker_drop_above_floor`: needs `β ≤ F ∧ CompleteBelow C β`.
- CL-8 `route_partition`, `layout_roundtrip`.
- CL-9 `merge_refines_in_context`.
- CL-10 recency.
- CL-11 `summary_conservative`, with ER's `summarize_sound` merged into it (X10).
- CL-12 `publish_spec`.
- CL-13 `inv_preserved`.
- CL-14 `erasure_fresh`.
- CL-15 `retry_idempotent`, `commute_if_disjoint`, `stale_has_witness`.
- CL-16 `compaction_refines_history` (main theorem).
- CL-17 `catalog_substitution`.
- CL-18 `life_interval`, `no_granted_output` (in `Reclaim/Compaction.lean`).
- CL-19 `catalog_fold_det`, `checkpoint_roundtrip`.
- CL-20 `retire_table`.
- CL-21 `job_enabled` and progress.

**`RTDB.Recovery` / `RTDB.Read` (W2; LF §3.2).**
- L3 `step_exact`.
- L4 `replay_exact`.
- L5 `gap_refused` and `no_progress_on_error`.
- L6 `rewrite_detected`, strengthened to **`rewrite_detected_window`** (X36): a rewrite overlapping the retained digest window is detected, including below the cursor.
- **`token_above_head_detected`** (X38): a token re-admission with `c > head` after the catch-up wait yields `journal-regressed`.
- L7 `codec_roundtrip` and `codec_window`.
- L7e `erased_absent`.
- L8 `certified_restore`, which uses `ann.fold = σ_cat(...)` (X9, X34); the codec half is L7 plus the Verus area `codec`.
- L9 `install_exact`.
- L10 `install_refuses_cleanly`.
- L11 `install_complete`.
- L12 `any_base_same_state`.
- L13 `rank_sound_greatest`, `first_installed_is_greatest`, `rank_conflict_iff`.
- L14 `bases_admissible`, `base_for_total`.
- L15 `selection_is_function`, which replaces HyperLTL.
- L16 `readiness_honest`.
- L17 `ack_gate`.
- L18 `ack_in_every_recovery`.
- **L19 `always_recoverable`, now derived:** a corollary of RK RL-9(c) and ER-9 through `cover_edges` (X4). It stays as a theorem name in `Recovery/Cover.lean`.
- L20 `successor_exact`.
- **`RTDB.Read` additions (X29, X31):** `changes_exact` (a page equals `seg(H, after, through]` in whole batches, projected); `changes_erasure_basis` (a page is a read at cut `through` with `seen = head`); `cursor_expired_definite`; **`fresh_read_covers`** (any role: a fresh read requested after admission covers every ack before admission; S11 is its writer instance).

**`RTDB.Reclaim` (W3; RK §3).**
- RL-1 `reach_disjoint_granted`.
- RL-2 `granted_never_rereferenced`.
- RL-3 `live_roots_present`.
- RL-4 `held_targets_admit`.
- RL-5 `settle_exact`, `grant_frame`.
- RL-6 `grant_iff_unreachable`.
- RL-7 `overapprox_safe`.
- RL-8 `reach_union`, `release_frees_exactly`.
- RL-9 positions and recovery roots.
- RL-10 interval reach.
- RL-11 process cover.
- RL-12 exact clock-free classification.
- RL-13 linearization under the epoch fence.
- **RL-14 `clip_unreach`, restated at `r_x ≥ e`** (X7).
- RL-15 `timing_only_cannot_guarantee_safety_and_progress`.
- RL-16 enabledness and variant.
- RL-17 Multi refinement.

**`RTDB.Erase` (ER §6).** The laws are `6-erasure.md`'s, with their evidence there; only these have an abstract model.
- ER-1 sealing: every durable object of a domain is a sealed unit or of a family that carries none.
- ER-2 logical erasure at acknowledgement: `RTDB/Erase/Meta.lean` `visible_without_erased_prefix`, `meta_noninterference`.
- ER-3 pending refuses, never answers.
- ER-4 descendants within `L_KEY`.
- ER-5 a missing key needs an explanation.
- ER-6 puncture only within scope.
- ER-7 no successor without its patch, no puncture without its successor.
- ER-8 every copy dies with its leaf: `RTDB/Erase/Physical.lean` `erasure_complete_unrecoverable`.
- ER-9 log copies die with `K_S`: `Physical.lean` `leaf_digest_of_ciphertext`.
- ER-10 completion needs the audit.
- ER-11 deadline by witness, incidents by name.
- ER-12 scope and boundary.
- ER-13 compaction never resurrects.
- ER-14 caches answer only below the last masking record.
- ER-15 revocation.
- ER-16 a deleted lineage key never returns: `RTDB/Erase/Keys.lean` `key_never_recreated`, `destroyed_mirrors_reject_delayed_creation`.

**`RTDB.Writer`, `RTDB.Multi`, `RTDB.Serve`, `RTDB.Liveness` (W6; B5 §3).**
- Tenure fold:
  - T1 `eff_prefix_mono`.
  - T2 `eff_epochs_sorted`.
  - T3 `tenure_contiguous_gapfree`.
  - T4 `displaced_never_effective`.
  - T5 `claim_confers_iff`, `claim_fresh`.
  - T6 `committed_all_apply`.
  - T7 `release_closes`.
- Port obligations:
  - PO1 `cover_bounds_earlier`.
  - PO2 `definite_fence`.
  - PO3 `epochs_unique`.
  - PO4 `seal_exact`.
  - PO5 `end_terminal`.
- Session safety:
  - S0 `policy_irrelevance`.
  - S1 `one_effective_tenure`.
  - S2 `acks_survive_takeover`.
  - S3 `serve_after_catch_up`.
  - S4 `resolve_basis`.
  - S5 `stamp_across_takeover`.
  - S6 `epoch_fresh`.
  - S7 `definite_or_unknown`.
  - S8 `regression_stops`.
  - S9 `custody_transparent`.
  - S10 `handoff_exact`.
  - S11 `fresh_read_confirms` (now the writer instance of `fresh_read_covers`).
  - **S12 `append_after_install`** (X26).
- Activation:
  - A1 `change_linearizes`.
  - A2 `one_active_incarnation`.
  - A3 `lossless_superseded_silent`.
  - A4 `ack_after_binding`.
  - A5 `successor_starts_exact`.
- Permit, now corollaries in `Serve/Lease.lean` (X40):
  - P1 `declared_successor_closes_acks`.
  - P2 `restart_never_extends`.
  - P3 `permit_unneeded_within_model`.
- **`stale_service_bounded`** (new, X8). If a process's last lease request was at real time `r`, it answers nothing after `r + Λ/(1−ρ)`. P1 and ER-8 instantiate it.
- Policy:
  - D1 `claims_only_when_preferred_and_active`.
  - D2 `unguarded_only_with_cause`.
  - D3 `expect_iff_released`.
  - D4 `release_when_displaced`.
  - D5 `no_periodic_action`.
  - D6 `custody_retake_immediate`.
- Liveness:
  - L1 `preferred_takes_over`.
  - L2 `live_holder_not_displaced`.
  - L3 `planned_handoff_bound`.
  - L4 `bounded_fences_under_disagreement`.
  - L5 `custody_retake_bound`.
  - L6 is TLC only.

**`RTDB.Multi` (W8).**
- **`noninterference_mod_forks`** (X37): `d`'s observable trace is invariant under the actions of `d'`, except inherited erasure records of `d'` in `H_d` when `d` is a sharing-fork member of a key domain of `d'`. This is G15, and G19 instantiates it for rows, scores and errors. G19.4's label instance is in `Read/Visibility.lean`.
- `lineage_exact`: G16.4, ⇐ `dev/tla/RTDBRecoveryIdentity.tla` via LF DEC-LF-20.
- The audit half of `RetainedAudit` (G18).

**Negative controls (Lean).** Each `Controls.lean` holds one `theorem … : ¬ law` per mutated definition. The lists are LF §5.3, RK §5.3, B3 Controls, B4 §3.2, B5 §3.8 (`unsequenced-allowed`, `serve-before-catchup`, `ack-before-apply`, `claim-at-seen`, `reappend-after-writer-fence`, `publish-without-end`, `drain-no-rate-margin`) and ER §5.3. Two controls are added:
- `lease-two-windows`: separate permit and erasure leases, with the erasure lease renewed but the permit expired. It must refute `stale_service_bounded`'s single-window form.
- `erase-readmit-until-deadline`: ER OD-ER3(a) admission. It must refute TD4 `deterministic`.
- Revision 2 adds the controls NC31–NC44 of D.5, each with its Lean or TLC home named there.

### C.4 Existing models: retire, keep or port (nine tools plus Apalache and AutoHyper)

**Revision 2 (CE 8): this table is a summary, and the authority is a generated inventory.** W0 generates `verification/rtdb/inventory.tsv` from the tree, one row per file under `verification/{lean,multi,ordered-index,tla,alloy,maude,mcrl2,hyperltl,smt}`, `dev/{lean,tla}` and `verification/verus/*` (with each Verus area's `#[path]` closure), and `check_inventory.py` fails if any model file has no verdict, owner and target. The rows below seed it; rows marked *inferred* are classified from the file's header and name and are confirmed by the owner when the inventory lands.

The counts (`git ls-tree` at `origin/main` `3cca8b9d65`):
- Lean: 71 `.lean` files in `verification/lean` plus 14 `.lean.in` projections (11 at `79843c049f`; revision 1 said 10 and 13); 32 `.lean` in `verification/multi`; 8 `.lean` in `verification/ordered-index`; **9** in `dev/lean` (revision 1 said 2).
- TLA: 97 modules in `verification/tla`, 15 in `verification/multi`, and more in `ordered-index` and `dev/tla`.
- Other tools: Alloy 1, Maude 1, mCRL2 1, HyperLTL 3, SMT 4. **Apalache** checks several TLA modules (`run.py` l.3651–3750: `ExactMarkerSettlement`, `SystemClock`, `PublicationVersion`, `ResidenceRetirement`, `SourceRetirementSettlement`, …), and **AutoHyper** the HyperLTL files; both are tools to retire.
- Verus: 76 areas.
- Kani: harnesses in `columnar/tests/proofs.rs`, `temporal/src/proofs.rs`, `temporal/tests/proofs.rs`, `trie/tests/proofs.rs`, `types/src/position.rs` and `types/tests/proofs.rs`. These are the ninth tool, which CG §7 does not list (B3, B4 K9).

| Tool | Model | Verdict | Target / owner |
| --- | --- | --- | --- |
| **Lean** | `verification/lean/History.lean` | **Port** temporal → `Core/Temporal/{Ref,Laws}`; recency → `Repr/Recency` (one copy, B3 + B4); **move** rank/BM25/top-k lemmas → `Repr` search | W4, W5 |
| Lean | `SystemTime.lean`, `Ceiling.lean`, `ExactTemporalCut.lean`, `Minimality.lean` | **Port** → `Core/History/Time`, `Core/Temporal/{Ceiling,Fold,Refusal,Basis}` | W4 |
| Lean | `ordered-index/Temporal.lean`; `multi/lean/{TemporalHistory,Temporal*,Recency,TemporalCeiling}.lean` | **Merge** into `Core/Temporal` and `Repr/Recency`, then delete (three temporal references become one) | W4 (multi files: lane coordination, W8 deletes) |
| Lean | `CompactionMerge`, `CompactionIntervals`, `Compaction`, `CompactionPlanner`, `MemoryTrie`, `TrieSiblingOrder`, `IidByteOrder`, `LeafRuns`, `TrieWirePaths` | **Port** → `Repr/{Heap,Den,Layout}`; `IidByteOrder` → `Core/Values` | W5 (W1 for `Core/Values`) |
| Lean | `CatalogRecovery`, `CheckpointTableManifest` | **Port** → `Repr/Catalog` (CL-19) | W5 |
| Lean | `GroupPublication` | **Retire** (OD-CK2) | W9 |
| Lean | `JvmTriePendingLogs` | **Discard** (CG row 25) | W9 |
| Lean | `multi/lean/CheckpointReplay`, `CheckpointTrim`; `multi/compose/NativeAcknowledgement` | **Port** → `Recovery/{Cursor,Readiness,Cover}`, `Read/Ack` | W2 (file deletion in lane: W8) |
| Lean | `multi/lean/FencedTermAdmission`, `lean/MessagePosition`, `lean/ReplicaPrefix` | **Port** → `Log/Kafka` (X19) | W1 |
| Lean | `PublishedCheckpoint`, `ReceiptedCheckpointStartup`, `CheckpointDiscovery` | **Retire** (OD-LF-1; L14, L15) | W9 |
| Lean | `CheckpointReplayClosure`, `multi/lean/ReplayClosure`, `CheckpointSourceHandoff`, `CheckpointMetadataRetention`, `ReplicaTrimAdmission` | **Port** → `Reclaim/Log` (`ClosureComplete`) | W3 |
| Lean | `ReaderReclamationMinimality`, `ExactRetirementRetry`, `RetirementIdentity` | **Port** → `Reclaim/{Minimality,Safety}` (RL-5, RL-15) | W3 |
| Lean | `RepairAnchorRetention`, `RepairArchiveCustody`, `RecoveryCustodyHandoff` | `RecoveryCustodyHandoff` → **port** as ER-9; the others **retire** (OD-LF-12, OD-ER9) | W7, W9 |
| Lean | `ReferenceDisposalPublication`, `ReferenceReadDisposal` | **Restate** as ER-15/ER-19, then retire | W7 |
| Lean | `multi/compose/ForkCustody` | **Port** → `Erase/Forks` | W7 (deletion: W8) |
| Lean | `multi/compose/SurvivorCheckpoint` | **Retire** (L9 covers it) | W8 |
| Lean | `multi/lean/{Quorum,OrderedQuorum,OrderedJournal,RepairBoundary,TerminalJournal,RetainedJournal,ReplicaPromise,RecoveryWinner,RepairPrefix}` | **Discard**: LK owns the law; consumer-side lemmas → `Log/Logkeeper` facts | W1 (lemmas), W8 (deletion) |
| Lean | `multi/lean/{HeldWorldsOrder,OrderedCapacity,TimedEvidenceAudit,InstalledJournalGuards,ReplayPermit,ServingFailure}` | **Discard** with CG rows 2–5, 10; B5 | W8 |
| Lean | `RetainedAudit` (audit half) | **Port** → `Multi/Lineage` (G18) | W8 |
| Lean | `StagedPrefix`, `QueuedReadBack`, `ReadBackInterleaving` | **Port** → `Core/Resolve` (G2, G3 basis); re-examine `a_visible_frame_can_apply_before_its_receipt` under OD-LF-2 | W1 |
| Lean | `PrivateReplay`, `CheckpointCopyEvidence` | **Retire after porting**. Bijection restates funded replay and custody obligations in `Laws/*` (J27, J32) | W9 |
| Lean | `HostedTrieRelease` | **Port** to `Reclaim/Refines/Multi` or retire with hosted rows | W3 |
| Lean | `.lean.in` Store/effect projections (`OrderedEffect*`, `OrdinaryStore*`, `BranchIndex*`, and on `origin/main` `FactClosePolicyJson`, `MixedJournalRoundtrip`, `MixedOriginalReceipt`) with their `.py` generators | **Move** with the Store adapter (OD-18), restated against `Core/Resolve` | W9 (move), Store owner |
| Lean | `dev/lean/{CheckpointReplay,CheckpointTrim,IdempotencyWindow,Quorum,Recency,RepairBoundary,TemporalCeiling,TemporalHistory,TemporalProjection}` (all nine) | **Delete** (stale copies of `verification/multi/lean` files, LF F-16); the live copies carry the verdicts | W9 |
| Lean | `verification/lean/{BasisTokens,ReadIndexFrontiers}` (*inferred*: token coverage, read-index cuts) | **Port** → `Core/Temporal/Basis` (G5) | W4 |
| Lean | `verification/lean/{ObservedClockAndRetry,ReadBackIdentity}` (*inferred*) | **Port** → `Core/History/Time` (observation) and `Core/Resolve` (retry, read-back; Verus `readback_identity`) | W4, W1 |
| Lean | `verification/lean/{GenerationRetention,ResidenceReaderRetention,MonotoneReferenceManifest,ReplicaHoldClose,RetirementCertificate,SharedReferenceRevision,SnapshotOwnership}` (*inferred*: retention, roots, receipts) | **Port** → `Reclaim/{Graph,Safety,Interval,Process}` (RK S1 already lists the first two) | W3 |
| Lean | `verification/lean/ReaderRetention` (`leaseAdmits readerClock skewBound ioBound expiry`) | **Retire** (clocked reader lease; RL-15, U5) | W9 |
| Lean | `verification/lean/PackPublicationObservation` (*inferred*) | **Port** → `Repr/Catalog` (publication observation) | W5 |
| Lean | `verification/lean/{DelegatedScan,ExplicitSession,LimitOpen,LiveRowAddress,MemoryAdmission,OuterJoin,PartitionedTopK,ProgressWait,RunEncoding,SearchMemberBounds,SearchWindows,SharedPlans,TableSlugs,TypeJoin}` (*inferred*: query, SQL, search and storage-format functions) | **Port** to Lean 4.35.0 as peripheral modules in the maintained package and **keep** the proofs while their production code exists (DECISIONS, metric-free revision 4) | W4 (W5 for `RunEncoding`, `LiveRowAddress`) |
| Lean | `verification/multi/lean/IdempotencyWindow` | **Port** → `Core/Resolve` | W1 (deletion: W8) |
| Lean | `verification/multi/lean/TemporalProjection` | **Merge** → `Core/Temporal` | W4 (deletion: W8) |
| Lean | `verification/multi/lean/{GatewayReplay,WorkerRoster}` | **Retire** with hosted gateway replay and roster (E25, `ReplayPermit`) | W8 |
| Lean | `verification/lean/*.py` projections (`reclaim_projection.py` and `erase_projection.py` were planned) | **Not built**: replaced by `verification/rtdb/link/` (X1) | W1 |
| Lean | `ordered-index/{Axioms,Buckets,DistinctPage,OrderedRead,Reachability,Recovery,SeekRange}.lean` | `Reachability` → **port** to `Reclaim/Graph`; `OrderedRead`, `SeekRange`, `Buckets`, `DistinctPage` → **port** to `Repr/Layout` (ordered index is a representation, G4); `Recovery` → `Recovery/Select`; `Axioms` → delete | W3, W5, W2, W9 |
| **TLA+** | `tla/Kernel.tla` | **Rewrite** as `verification/tla/RTDB.tla`, with fragments `RTDBReclaim.tla` (W3), `RTDBCompaction.tla` (W5), `RTDBErase.tla` (W7), `RTDBTakeover.tla` (W6). Liveness with explicit fairness (G7, G14, G17, L6, ER-L5, CL-21) | W1 (composition) |
| TLA | `RecoveryReplay` | **Keep** as a bounded refinement of `RTDB.tla` | W2 |
| TLA | `Checkpoint`, `InstalledCheckpoint`, `PublishedCheckpoint`, `ReceiptedCheckpointStartup`, `RecoveryDiscovery`, `PositionNamedRecovery`, `PreparedReplay`, `ReplayedReset`, `ReplaySourceHandoff`, `ReplicaTrimAdmission` | **Retire**: invariants → `RTDB.tla` | W9 after W2 |
| TLA | `RecoveryCollection`, `CheckpointSourceHandoff`, `CheckpointPhysicalOwners`, `CheckpointReplayClosure`, `CheckpointMetadataRetention`, `*ReplayPackRetirement`, `CollectorTurnover`, `ReclamationAuthority`, `ResidenceComposition`, `ReaderIO`, `TrieGcRetry`, `CatalogCutPublication`, `CatalogAdmissionFloor` | **Revision 2 (CM 14):** `CollectorTurnover`, `ReaderIO`, `ReclamationAuthority` and `ResidenceComposition` become **configurations** of `RTDBReclaim.tla` (turnover is the `append-before-install` config, NC31); all thirteen modules **retire** after porting | W3 |
| TLA | *inferred* reclamation family: `MonotoneReferenceManifest`, `OffloadedReplicaReclamation`, `OrderedReaderRelease`, `ReplicaHoldLifecycle`, `ReplicaTrimArchive`, `ResetRetirement`, `ResidenceCompositionReplay`, `ResidenceReaderRetention`, `ResidenceRetirement`, `RetainedReleaseReceipt`, `SharedReferenceRevision`, `UnversionedRetirement`, `FragmentResidence`, `CacheGeneration` | **Retire** after porting their invariants to `RTDBReclaim.tla` configs or `RTDB.Reclaim` theorems | W3 |
| TLA | *inferred* publication family: `CheckpointPackEvidence`, `PackPublicationObservation`, `PublicationTagIdentity`, `PublicationVersion` | **Retire** after porting to `RTDBCompaction.tla` / `Repr.Catalog` | W5 |
| TLA | `ForkPublication`, `LineageRetirementAdmission`, `JournalProvenance` (*inferred*: forks, lineage, provenance) | **Port** to `RTDBErase.tla` forks (ER-14) and `Multi/Lineage` (G16.4, G18), then retire | W7, W8 |
| TLA | `FrozenReceiptCut` (*inferred*) | **Port** → `Core/Resolve` receipt laws, then retire | W1 |
| TLA | `SystemClock` (Apalache) | **Port** → `Core/History/Time` (TS*), then retire | W4 |
| TLA | `ExactMarkerSettlement`, `SourceRetirementSettlement` (*inferred*: funded settlement) | **Retire after porting**. Bijection restates settlement obligations in `Laws/*` (E24, J27, J32) | W9 |
| TLA | `DelegatedScan` | **Retire after porting**. Map `ExactAnswer`, `InFlightReadable`, `NoFallbackAfterErase` and `NoCollectionAfterDrain` to the checked reader-root, erasure and native replacements. Keep the model until every invariant has a target (DECISIONS, metric-free revision 3). | W9 |
| TLA | `dev/tla/RTDBDeletion` (`LeaseTtl`, `UploadLag` constants) | **Retire** (clocked deletion; ER-15 and RL-15 cover disposal) | W9 |
| **Apalache** | every module `run.py` checks with Apalache | **Port** each invariant to a TLC configuration of its fragment or to Lean, then remove the Apalache arguments | owner of the module's fragment |
| TLA | `CompactionGroup`, `CompactionOverlap` | **Retire** (DEC-C14) → `RTDBCompaction.tla` | W5 |
| TLA | `ShardedOrder` | **Park** under `verification/future/` and drop from the release gate (CM 14): it models `k` resolver shards, which no kernel primitive has (OD-5 is one order per database; `dev/doc/ordered-bytes-store.adoc` l.217 calls it a future target) | W9 |
| TLA | `ExactTemporalCut*` | **Retire** (B3); its erasure-reach case → trace rows | W4 |
| TLA | `ErasureCustody` | **Port** then retire (ER §3.2) | W7 |
| TLA | `CaptureKeyRevocation`, `CaptureScheduledExpiry`, `KeyLineageEnrollment` | **Retire** (ER-2, ER-18 keep the properties) | W7 |
| TLA | `S3KeyCustody` | **Keep**, moved to `keystore-file` qualification (DEC-E20) | W7 |
| TLA | `ordered-index/{ErasureCleanup,ErasureRelease,CatalogRetirement,Checkpoint,ScopeRetirement}` | Erasure → **retire after porting** (ER-18, ER-4); catalog/scope retirement → `RTDBCompaction.tla`; `Checkpoint` → retire | W7, W5, W9 |
| TLA | `LeaseAdmission`, `WriterClockLease`, `PlacedServingAuthority`, `ReadCurrencyAnchor`, `RenewedResidenceHold`, `ActiveLogletReadIndex`, `PhysicalJournalQuorum`, broker, `Hosted*`, `Owned*`, `Terminal*`, `Archive*`, `RecoveryCustodyHandoff`, `ReferenceReadDisposal`, `ReferenceDisposalPublication`, `TombstoneDisposal`, `ArchiveCustodyTransitions`, `RepairArchiveCustody` | **Retire** with their mechanisms | W9 |
| TLA | `PlacedReceiverSlots*`, `PlacedAttemptOutcome`, `FundedRecoveryEndgame`, `AudienceWriterHandoff`, `OwnedRetirementAuthorization`, `ExternalConfirmation` | **Retire after porting**. Bijection restates the obligations in `Laws/*` (J27, J32) | W9 |
| TLA | `multi/tla/*` (`RTDBRecovery*`, `RTDBSetupReplay*`, `RTDBReplayResolver*`, `RTDBCellTransfer*`, `RTDBReplayPermit`, `RTDBServing*`); `dev/tla/RTDBRecovery*` | **Retire after porting** (LF §3.4): `EarlyTrim` → a `may_trim` control, `LostQuorum` → the G9 witness; `dev/tla/RTDBRecoveryIdentity` → `Multi/Lineage` | W8 (lane), W9 (`dev/tla`) |
| **Alloy** | `Reclamation.als` | **Port** → `Reclaim/{Graph,Safety}`, then retire Alloy | W3 |
| **Maude** | `Resolution.maude` | **Port** → `Core/Resolve`, then retire Maude | W1 |
| **mCRL2** | `CheckpointDiscovery.mcrl2` | **Retire** (L15) | W9 |
| **HyperLTL** | `CheckpointRecovery{,Reachable}.hltl`, `CheckpointRecovery.smv` | **Retire** (L15 + `fold_congr`; ER-13 is a two-history Lean relation) | W9 |
| **SMT** | `rank-bound`, `rank-cutoff-order`, `rank-witness` | **Keep** as Z3 lemmas inside Verus `rank_cutoff` (DEC-16) | W5 |
| SMT | `residence-clock-margin` | **Delete** (OD-2) | W9 |
| **Kani** | `trie/tests/proofs.rs` | **Port** to Verus `iid_partition`, then delete | W5 |
| Kani | `temporal/src/proofs.rs`, `temporal/tests/proofs.rs` | **Port** to Verus `temporal` (recency formula → TF6 link), then delete | W4 |
| Kani | `types/src/position.rs`, `types/tests/proofs.rs`, `columnar/tests/proofs.rs` | `types` position → Verus `fold` (Pos arithmetic) or keep as a unit test; `columnar` → keep as a unit-level harness outside the kernel (not G-bearing) | W2, W5 |
| **Verus** | see D.3 for all 76 areas | | |
| Scripts | `recovery_trace.py`, `residence_trace.py` | **Port** to `RTDB/Recovery/Trace.lean` and `RTDB/Reclaim/Exec.lean` traces, then delete | W2, W3 |
| Runner | `verification/run.py` (5,154 lines; Lean and TLA cases are hard-coded `verify_*` functions) | **Convert first (CE 9):** W0 moves every case into `verification/cases/<model>.json` (tool, files, theorems, controls), discovered by glob like Verus areas. Deleting a model is then one commit by the model's owner: its files plus its case file. `run.py` stays the release gate and drops the Alloy, Maude, mCRL2, AutoHyper and Apalache arguments as their cases disappear. `run.py --only` (B3 S5, B4 S0) is **not** built; `run_area.py` serves | W0 |

---

## D. Rust + Verus

### D.1 Verified kernel functions

| Function(s) | File | Verus area | Lean link target |
| --- | --- | --- | --- |
| `decide`, `step`, `Cursor` | `fold/src/cursor.rs` | `fold` | `Recovery.Cursor` |
| `capture`, `Announce`, `CandidateSummary`, `admit`, `install` | `fold/src/install.rs` | `fold` | `Recovery.Install` |
| `bases`, `base_for`, `rank` | `fold/src/select.rs` | `fold` | `Recovery.Select` |
| `readiness` | `fold/src/ready.rs` | `fold` | `Recovery.Readiness` |
| `may_acknowledge` | `fold/src/ack.rs` | `fold` | `Read.Ack` |
| `cover_edges` (replaces stand-alone `may_trim`/`may_destroy` rules; X4) | `fold/src/cover.rs` | `fold` | `Recovery.Cover` |
| `supported_codec` | `fold/src/codec.rs` | `fold` | `Recovery.Image` |
| `Codec::{checkpoint, restore}` (X34) | `tx/src/transact/codec.rs` (carved, G.2c) | `codec` (new) | `Recovery.Image` (L7) |
| `intake::{admit, hw, resume_point}` (X25) | `fold/src/intake.rs` | `fold` | `Core.Fold` intake laws |
| `changes` (X29) | `session/src/feeds/retained_changes.rs` | `retained_change_history` (re-pointed) | `Read.Changes` |
| `sigma_cat` (X34) | `fold/src/digest.rs` | `fold` | `Recovery.Image` |
| `may_acknowledge`'s staged-append half (CM 3: today's `retained_watch_ack`) | `fold/src/ack.rs` | `fold` | `Read.Ack` |
| `head_lin` barrier classification (X31) | `fold/src/kafka.rs` | `replica_admission` | `Log.Kafka` LOG5-K |
| `TermFence::admit`, `classify_sequence` | `fold/src/kafka.rs` | `replica_admission` (re-pointed) | `Log.Kafka` |
| `assign` | `tx/src/system_time.rs` | `system_time` | `Core.History.Time` |
| `window`, `query_clock`, `admit`, `step`, `answer` | `temporal/src/{basis,ceiling_step,event_step}.rs` | `temporal` (merges `ceiling`, `temporal_admission`) | `Core.Temporal.*` |
| `merge_step`, heap | `maintenance/src/compact/step.rs`, `maintenance/src/merge/row_heap.rs` | `compaction_step`, `compaction_heap` | `Repr.Merge`, `Repr.Heap` |
| `publish` | `index/src/catalog/publish.rs` | `catalog_publish` | `Repr.Catalog` |
| `summarize` (X10) | `trie/src/metadata.rs` | `page_summary` | `Repr.Summary` |
| IID partition, leaf merge/load | `trie/src/{partition_step,leaf_split_step}.rs` (revision 1 said `index/src/partition.rs`; CE 18), `trie/src/…` | `iid_partition`, `trie_leaf_merge`, `trie_leaf_load` | `Repr.Layout` |
| `create`/`retain`/`release`/`end`/`grant`/`settle`/`clip`, `reach`, `plan`, `trim_bound`, `classify`, `why`, `RootTable` | `reclaim/src/{state,step,graph,classify,process}.rs` | `reclaim_kernel` | `Reclaim.*` |
| `tainted`, `arm`, `plan_rotation`, `admit_publish`, `clip_plan`, `withheld`, `inherited_for`, `admit_append`, `dispose_plan`, `receipt`, `verify_receipt`, `apply_erase_to_receipts` | `reclaim/src/erase.rs` | `erase_kernel` | `Erase.*` |
| `key_state` | `crypt/src/key_state.rs` | `key_state` | `Erase.Keys` |
| `aad` | `crypt/src/aad.rs` | `envelope` | `Erase.Keys` (ER-1) |
| `admit_committed` | `tenure/src/tenancy.rs` | `writer_session` | `Writer.Tenure` |
| `session::step`, `next_epoch`, `handoff_ok`, `after_unavailable` | `tenure/src/session.rs` | `writer_session` | `Writer.Session` |
| `plan` | `tenure/src/policy.rs` | `takeover_policy` | `Writer.Policy` |
| `change_step`, `may_publish` | `tenure/src/activation.rs` | `activation` | `Multi.Activation` |
| `lease::valid`, `renew_plan`, `drain_elapsed` (X8) | `tenure/src/lease.rs` | `activation` | `Serve.Lease` (Permit folded in, X40) |
| `Resolve`, retry receipts, `retry-unverifiable` (X39) | `tx/src/resolver.rs`, `tx/src/{idempotency_window,guard_attribution}.rs`, new `tx/src/transact/receipts.rs` (carved; revision 1 named a nonexistent `tx/src/receipts.rs`, CE 18) | `idempotency_window` (kept) | `Core.Resolve` |
| receiver clock accuracy check | `directory/src/receiver_clock_step.rs` (revision 1 cited `multi/src/receiver_clock.rs`, a different file; CE 18) | merged into `takeover_policy` as an accuracy-only check; the file is deleted with E19 | `Writer.Policy` |
| framing decoders, native append projection (CM 3) | `format/src/envelope/{decoder,log_headers,wire}.rs` (revision 1 said `format/src/journal.rs`; CE 18) | `framing_decoders` (absorbs `native_append_projection`) | — (fail-closed decoders, G13) |
| apply-before-observe (CM 3: today's `retained_watch_publication`, minus the timed half) | `tx/src/transact/publication.rs` | `apply_before_observe` (renamed) | `Core.Resolve` |
| resolution candidate (CM 3) | `tx/src/resolver/resolution_candidate.rs` | `sql_resolution_candidate` | `Core.Resolve` (G2: an aborted batch changes only its own outcome) |
| `π_L` (X30) | `index/src/branches/visibility.rs` | `label_projection` (new) | `Read.Visibility` |
| rank cutoff | `query/src/…` | `rank_cutoff` (+ SMT lemmas) | `Repr` search |
| search membership and visibility | `search/src/…` | `search_member`, `search_visibility`, `search_windows` | `Repr.Temporal.Rectangles` (TF5c) |

### D.2 Thin shells (trusted residue; each has a CI grep gate forbidding decisions in the shell)

| Shell | File(s) | Calls | Gate |
| --- | --- | --- | --- |
| Default consumer and recovery | `replication/src/driver.rs` (`consume_record`), new `replication/src/recovery.rs` (carved from `blocks.rs`, `repair.rs`, `checkpoint_admin.rs`; under 600 lines of recovery logic, LF §4.1) | `fold::{step, admit, install, readiness}` | no `if` on cut/epoch arithmetic outside `fold` (grep for `through +`, `cut +`) |
| Default-mode intake | `replication/src/driver/intake.rs` (carved), `pg-source/src/integration.rs` | `fold::intake` | no comparison of source offsets outside `fold::intake` |
| Multi replay (lane) | `db/src/replay.rs`, `db/src/journal/**`, `db/src/acknowledged.rs` | `fold`, `tenure::tenancy` | as above |
| Writer session driver, default mode | `replication/src/{driver,appender,promotion,recovery_promotion}.rs` (revision 1 wrongly named `db/src/journal.rs`, which is the Multi Logkeeper stream wrapper; CM 9, CE 1) | `tenure::session::step` (incl. `LedgerInstall`), `FencedLog` | no `Instant::now` outside `tenure::lease` callers |
| Writer session driver, Multi (lane) | `db/src/{journal,multi}.rs` | `tenure::session::step`, `TerminalLog` | as above |
| Change feed (lane serving) | `node/src/multi_serving.rs` (`changes_page`), `db/src/multi.rs` (`fresh_history_since`), `flight-sql` `Changes` | `fold::changes`, `erase::withheld` | no cursor arithmetic outside `fold::changes` |
| Fresh-read coalescer and snapshot cache (lane, X35) | `node/src/multi_serving/view_cache.rs` | `FencedLog::head_lin`, `RootTable` | trace check of `fresh_read_covers`; NC40 eviction |
| Collector | `storage/src/reclaim/**` (new; replaces `remote_read_drain`, `read_lease`, `lease_decision`, `classic_retirement`) | `reclaim::{plan, grant, settle}`, edge suppliers | every delete goes through a `Grant` value |
| Eraser | `maintenance/src/eraser.rs` | `reclaim::erase::*`, `KeyService` | key destruction only with a `Condemned<Key>` |
| Compactor | `maintenance/src/compact/**` | `merge_step`, `publish` | outputs are fresh names (RK OD-RK4) |
| Scan | `query/src/scan.rs` and its carves `scan/{basis,heap_key,erase_gate,visibility}.rs` | `temporal::{window, admit, step, answer}`, `π_L`, `erase::withheld`, `lease::valid` | TF7 `shell_only_refuses` |
| Activation | `server/src/multi/activation*.rs` (lane) | `tenure::activation` | — |
| Node lifecycle | `node/src/**` (lane) | `RootTable`, `lease::renew_plan` | no periodic write when idle (D5) |
| Default-mode database catalog | `replication/src/driver/db_op.rs` (carved), `sql/src/control.rs`, `node/src/{control,catalog}.rs` (lane) | `Op.Attach`/`Op.Detach` fold (X32) | no attach decision outside the fold |

### D.3 Verus areas (27 kernel areas, plus kept peripheral areas)

**Kernel areas, each with one owner** (X18). Revision 2 adds the seven G-bearing areas revision 1 kept but did not count (CM 16) or wrongly moved out (CM 3): `certified_checkpoint`, `framing_decoders`, `readback_identity`, `idempotency_window`, `sql_resolution_candidate`, `apply_before_observe`, `retained_change_history`; plus the new `codec` and `label_projection`. That is 18 + 7 + 2 = 27 after merges (`retained_watch_ack` into `fold`, `native_append_projection` into `framing_decoders`):
- `fold` (W2), `replica_admission` (W2), `certified_checkpoint` (W2), `framing_decoders` (W2), `readback_identity` (W2), `retained_change_history` (W2), `codec` (W2)
- `system_time` (W4), `temporal` (W4), `idempotency_window` (W4), `sql_resolution_candidate` (W4), `apply_before_observe` (W4), `label_projection` (W4)
- `compaction_step` (W5)
- `compaction_heap` (W5)
- `catalog_publish` (W5)
- `page_summary` (W5)
- `iid_partition` (W5)
- `trie_leaf_merge` (W5)
- `trie_leaf_load` (W5)
- `reclaim_kernel` (W3)
- `erase_kernel` (W7)
- `key_state` (W7)
- `envelope` (W7)
- `writer_session` (W6)
- `takeover_policy` (W6)
- `activation` (W6)

**Verdicts for all 76 existing areas** (revision 2: settled by each area's `#[path]` includes and `area.json` summary, not by name; CM 3, CE 8).

| Verdict | Areas |
| --- | --- |
| **Merged into `fold`, files deleted** (LF §4.2) | `catalog_cut`, `replay_floor`, `replay_progress`, `recovered_writer_activation`, `native_acknowledgement`, `hosted_checkpoint_replay`, `hosted_replay_driver` |
| **Merged into `temporal`** (B3) | `ceiling`, `temporal_admission` (delete law `exact_cut_excludes_a_later_position_and_applies_erasure`, OD-T1) |
| **Merged into `reclaim_kernel`** (RK) | `catalog_reclamation`, `trie_retirement_intent`, `trie_removal_receipt`, `reset_retirement`, `footprint_grant_order` (law restated as RL-13 in `reclaim_kernel`; its file `tx/src/resolver/footprint_grant.rs` is W4's, deleted by W4 after the restatement lands), `s3_object_version` (A-obj adapter control), `replay_closure` (closure edges) |
| **Merged into `fold`** (revision 2, CM 3) | `retained_watch_ack` (`db/src/acknowledged.rs`: the staged-append ack owns the exact batch at its epoch and position; a G3 law, `may_acknowledge`) |
| **Merged into `framing_decoders`** (CM 3) | `native_append_projection` (`format/src/envelope/decoder.rs`: the Kafka `TermFence` input) |
| **Re-pointed kernel areas** (CM 3) | `retained_watch_journal` → its AAD half into `envelope` (`crypt/src/aad.rs`, ER-1), its framing half into `framing_decoders`; `retained_watch_publication` → renamed `apply_before_observe`, the timed-decision half dropped (E24); `sql_resolution_candidate` → `Core.Resolve` (G2); `retained_change_history` → `session/src/feeds/retained_changes.rs` (G5.8) |
| **Merged into `erase_kernel`** (ER) | `replay_deadline` (ER-20), `replicated_terminal_disposal` (rewritten: keep `confirms_terminal`, invert `reader_holds_clear` into `dispose_skips_fork`) |
| **Merged into `writer_session`/`takeover_policy`** (B5) | `member_probe`, `receiver_clock` (accuracy-only check), `holder_handoff` (as S10) |
| **Classic sample retired** | `guarded_append_sample`; the placed writer's cutoff and replay bind to `RTDB.Writer.AppendWitness` |
| **Retired into `catalog_publish`** | `tiered_publication` (its controls become N2, N3) |
| **Kept and re-linked** | `system_time`, `replica_admission`, `certified_checkpoint`, `framing_decoders`, `readback_identity`, `idempotency_window`, `interval_intersection`, `compaction_heap`, `iid_partition`, `trie_leaf_load`, `trie_leaf_merge`, `rank_cutoff`, `search_member`, `search_visibility`, `search_windows`, `live_iid_contents` (live-index flush; links to `Repr.Catalog` `flushed`), `ordered_replay` (**owner W8**: it includes `node/src/ordered_index/replay_coverage.rs`, a lane file; CE 5) |
| **Kept, peripheral (not kernel)** | `limit_bounds` (`query/src/limit_bounds.rs`), `shared_plans` (`plan/src/lookup_replay.rs`, `session/src/shared_plan_entries.rs`), `live_row_address` (`index/src/row_address.rs`, shared with `live_iid_contents`: co-owned controls, W5) |
| **Rewritten** | `maintenance_class` (`replication/src/maintenance_class.rs`): drop the funded receiver settlement budget (E24) and keep the checkpoint bound, or retire it if nothing remains (W2) |
| **Retired with B4 S10** | `replayed_reset` (its only include, `fold/src/replayed_reset_epochs.rs`, is deleted by B4 S10; revision 1 kept it, CE 8) |
| **Retired with their mechanism** | `checkpoint_discovery` (OD-LF-1), `local_repair` (OD-LF-12), `read_lease` (RK DEC-R16; its law re-links as `lease::valid`), `direct_archive_plan`, `prepared_landing_basis`, `sealed_stage_audit`, `hosted_replay_custody`, `hosted_store_read_clock`, `hosted_transaction_evidence`, `owned_change_group`, `owned_flight_decision` |
| **Moved with the Store adapter** (OD-18) | `store_append_application`, `store_append_judge`, `replayed_store_row`, `retained_store_delivery`, `retained_store_watch`, `retained_watch_effects`, `retained_watch_enumeration`, `retained_watch_keys`, `retained_watch_positions`, **`retired_store_range`, `root_store_tombstone`** (they include `index/src/branches/store/**` and `tx/src/transact/{store_writer/close_cut,publication}.rs`; revision 1 merged them into `reclaim_kernel`, CE 8) |
| **Moved with the hosted platform** (E25) | `retained_control_position` (`query/src/settings/retained_position.rs`: "retained hosted control queries admit exactly the original transaction position") |
| **Kept as infrastructure** | `foreign_contracts` (leaf registry used by `run.py`) |
| **Lane areas** (files under lane paths, owner W8) | `replay_admission` (`multi/src/replay_admission.rs`, "gateway replay uses finite permit cutoffs"): **retire** with `multi/lean/ReplayPermit` and TLA `RTDBGatewayReplay` (revision 1 merged it into `fold`, CM 3); `member_probe`, `holder_handoff`, `replay_deadline` (law to `erase_kernel` ER-20, file deleted by W8), `replicated_terminal_disposal` (law to `erase_kernel`; it includes `db/src/multi/retirement/decision.rs`, `multi/src/application/disposal/decision.rs`, `server/src/multi/activation/retirement/decision.rs`), `ordered_replay` (CE 5) |

Revision 1 listed ten areas as inferences from their names. Revision 2 settles each from its `#[path]` includes (CE 8): `limit_bounds`, `shared_plans`, `sql_resolution_candidate`, `maintenance_class`, `live_row_address`, `retained_control_position`, `native_append_projection`, `hosted_store_read_clock` (`flight-sql/src/v1/store/read_reply.rs`, retired), `hosted_transaction_evidence` (`node/src/node/transaction_evidence.rs`, retired) and `replay_admission`. **Area ownership rule (G.1):** an area belongs to the owner of its included files; if several owners include files, the area's controls are co-owned and every commit that touches an included file re-runs the area (`run_area.py --affected`).

### D.4 Verus-to-Lean link equivalences (`verification/rtdb/link/areas/<area>/`)

The mechanism is Logkeeper's, ported once by W1:
- `specs.json`, the generator, `Bridge.lean` and `mappings.py` are shared.
- Each area has `Equivalences.lean`.
- Every linked function is first-order. Enum results (`Decision`, `Readiness`, `Refusal`, `Plan`, `ChangeStep`, `Classify`) need `mappings.py` projections.
- **Differential `#eval`.** Lean `Exec` is run against Rust on 4,096 seeded traces per area, the PRG W4 template. Traces: LF fold/install, RK grant/settle, ER arm/rotate/clip/fork/dispose, B4 merge/publish, B3 temporal rows. These are the `cargo test` differential gates in G.2.
- **Differential fixtures are regenerated, never trusted** (CE 16): every differential gate runs `lake exe rtdb-oracle --emit <area>` and fails on `git diff --exit-code` of the fixtures.
- **The names below are provisional until W1.5's link inventory** (CE 15). A spec function outside the emitter subset (`translate.py` raises `Unsupported`), or one over a type with no foreign contract (`imbl::OrdMap` in `fold/src/trie_catalog.rs`, `BTreeMap<Shard, ShardValue>`, transitive closure in `reach`, the heap in `merge_step`), either moves to a Verus-friendly representation in its tidy commit or is linked only through its `Exec` twin by differential.
- Per area, the `link_*` names come from the boundary docs:
  - `fold`: `link_decide`, `link_step`, `link_admit`, `link_rank`, `link_bases`, `link_readiness`, `link_may_acknowledge`, `link_cover_edges`, and (revision 2) `link_intake_admit`, `link_resume_point`, `link_changes`, `link_sigma_cat`.
  - `label_projection`: `link_project`. `codec`: by differential only (round trip over generated states).
  - `temporal`: `link_assign`, `link_window`, `link_admit`, `link_step`, `link_answer`.
  - `compaction_step`/`catalog_publish`/`page_summary`: `link_merge_step`, `link_publish`, `link_summarize`.
  - `reclaim_kernel`: one per step and query.
  - `erase_kernel`: one per §4.3 law row.
  - `writer_session`: `link_admit_committed`, `link_session_step`, `link_next_epoch`.
  - `takeover_policy`: `link_plan`.
  - `activation`: `link_change_step`, `link_may_publish`, `link_lease_valid`, `link_drain_elapsed`.

### D.5 Negative controls (each must fail at the named place)

These are the union of the boundary lists (LF §5.3, RK §5.3, B3 N1–N25, B4 N1–N19, B5 §5.3, ER §5.3), deduplicated where two boundaries named one mutation.

| # | Mutation | Must fail |
| --- | --- | --- |
| NC1 | `apply_duplicate`, `skip_gap`, `ignore_prev_chain` | Verus `fold`; Lean L3–L6 controls |
| NC2 | `skip_fold_check` (accept an image whose `σ` differs) | Verus `fold` `admit_requires_fold`; L8 |
| NC3 | `promote_without_grant` **inverted**: readiness reads a grant | Verus `readiness_has_no_grant` |
| NC4 | `unsequenced-allowed` | T3; Verus `replica_admission` |
| NC5 | grant a name in `reach` | RL-1; Verus `reclaim_kernel` |
| NC6 | `cover_edges` omits `Pos(through+1..)` | RL-9(c), L19 (derived) |
| NC7 | `life_edges` uses `≤ r_n` | CL-18 / RL-10 |
| NC8 | merge without the ERASE mask | CL-14; Verus `compaction_step` |
| NC9 | `publish` ignores `ErasedSincePlan` | CL-14; Verus `catalog_publish` |
| NC10 | `summarize` takes `min_valid_from` from the first row only (B4 N15) | CL-11 and ER-3; Verus `page_summary` |
| NC11 | `assign` returns `max(o, p)` (ties) | TS1 |
| NC12 | `query_clock` without `max(·, t_c)` | TB5, TR17 |
| NC13 | `answer` ignores `seen` (applies later erasures silently) | TD1, TD2; the old Verus law's deletion |
| NC14 | `erase-readmit-until-deadline` (ER OD-ER3(a) admission) | TD4 |
| NC15 | `arm` with `δ = t_e + D` | ER-20 |
| NC16 | `clip_plan` at `e` instead of `r_x` | ER-11 |
| NC17 | `clip_plan` ends `Fork` roots | ER-14, ER-15 |
| NC18 | destroy a key without `Condemned` | ER-9 (type error; compile-fail test) |
| NC19 | `lease-two-windows` | `stale_service_bounded` |
| NC20 | `persist-permit` (lease survives restart) | P2 |
| NC21 | `drain-no-rate-margin` | P1 |
| NC22 | `plan` imported by `Safety.lean` | import-fence CI (S0) |
| NC23 | `serve-before-catchup`, `ack-before-apply` | S3, S4 |
| NC24 | `claim-at-seen` | S6 |
| NC25 | `reappend-after-writer-fence` | S9 |
| NC26 | `publish-without-end` | A3 |
| NC27 | keeper guard dropped on a Writer seal (LK side, if U3(b)) | LK NK5 analogue; B5 L2 scenario |
| NC28 | collector runs under an old epoch | RL-13 |
| NC29 | `may_acknowledge` ignores `applied` | L17 |
| NC30 | a codec outside `{current, previous}` accepted | L7 `codec_window` |
| NC31 | `append-before-install` (X26) | S12 and RL-13 jointly; `RTDB.tla` config |
| NC32 | `arm_untimed` and "slow arm CAS" (X28) | ER-8; `Erase/Timed.lean`; `RTDBErase.tla` |
| NC33 | `gate_ignores_unapplied` (ER l.486; X27) | ER-7, ER-8 |
| NC34 | `redacted_retry_claims_success` (X39) | `retry_unverifiable_definite`; Verus `idempotency_window` |
| NC35 | `Apply` ignores `intake_hw` (X25) | `source_resolved_at_most_once`; Verus `fold` |
| NC36 | resume from `intake_hw` instead of `intake_hw + 1` | `resume_exact` |
| NC37 | `changes` ignores erasure (X29) | `changes_erasure_basis`; Verus `retained_change_history` |
| NC38 | `π_L` applied after evaluation (X30) | G19.4 `label_noninterference`; Verus `label_projection` |
| NC39 | Kafka `head_lin` from the high-water mark without a barrier (X31) | LOG5-K |
| NC40 | a cache slot outlives its root (X35) | lane trace check (D.2); ER shell obligation (g) |
| NC41 | `inherit_by_push`: a parent writer CASes the child's ledger (X37) | RL-13 single-writer premise; `inherit_by_pull` |
| NC42 | K3 skips `at < cut` (X36) | `rewrite_detected_window` |
| NC43 | disposal receipt appended after `End` (X33) | PO5 `end_terminal`; `disposal_plan_before_terminal` |
| NC44 | `no_epoch_fence` (RK's control): grant CAS without the installed-epoch check | RL-13(b) |

---

## E. Deletions and move-outs

This consolidates CG §6 (rows 1–31), LF §2.4/D1–D5, RK §2.4, B3 conflicts, B4 K1–K15, B5 §2.7 and ER §2.4 rows 1–25. **Del** = delete. **Mv** = move out of the RTDB engine to the named destination. Each row names the deciding U.

| # | Item | Where | Verdict | Destination / replacement | U |
| --- | --- | --- | --- | --- | --- |
| E1 | In-stream `Lease` records, lease renewal, competing-seal wait, `note_competing_seal` | `db/src/multi.rs` (`renew`, l.803 at `3cca8b9d65`; l.714 at `79843c049f`; lease check l.460 at the pin), `server/src/multi.rs:64`, `server/src/multi/activation.rs` | Del | Guarded Writer claim (LK, U3); `plan` | U3 |
| E2 | Ordered writer grants (post-pin) | RTDB `8db5bf9f38`, `79cf0b7105`; `db/src/multi/ordered_writer.rs`; LK `history/src/grant.rs`, `writer/grants.rs` (LK deletes them at its R, LK U0(b)) | **Del by a forward deletion commit, not `git revert`** (CE 13): `3cca8b9d65` builds on the grant commits, and `4c85434948` is only a Logkeeper pin bump that is **kept** | LK-T tenures | U3, U23 |
| E3 | Clock-agreement gate on `seal`, `GrantExpiry::elapsed` as safety | `db/src/multi.rs`, `clock.rs` (`MAX_GRANT_MICROS`) | Del | `stamp` only for accuracy (LA-11) | U1 |
| E4 | `TermPosition::Unsequenced` | `replication/src/admission_step.rs:41` | Del | sequenced terms (T3) | U12 |
| E5 | `holds_grant` in `may_promote` | `replication/src/recovery_promotion.rs:9-13` | Del | `readiness` (X20) | U1 |
| E6 | Default-mode repair, primary reset, historical upload repair commands | `replication/src/repair.rs`, `checkpoint_admin.rs` | Del | one `install` path | U10 |
| E7 | Directory-listing checkpoint discovery as authority | `replication/src/blocks.rs`; Verus `checkpoint_discovery` | Del | `Announce` in `H` (OD-LF-1) | U10 |
| E8 | `BlockBoundary` record; `TablesRetired` wire record | `format/src/journal.rs`, the Rust-owned copy of `replica-log.proto` (U22) | Del, **only after `Batch.intake` and `σ_cat` land** (the watermark and the external-source token move into `Fold`, X25) | `Publish`+`Announce` (X12); `DropTable` op (X11); `Fold.intake_hw` | U10, U11, U16 |
| E9 | Prepared-successor projection, held projections, portable receipt normalization | `server/src/multi/portable_backup/**` | Del | successors inherit `S` whole (OD-LF-11) | U8 |
| E10 | Provider read census, drain-before-delete for reads, garbage window, reader leases as retention | `storage/src/{remote_read_drain,read_drain_decision,read_lease,lease_decision,classic_retirement}.rs`; `maintenance/src/gc.rs:23` | Del | reachability roots (OD-RK1, OD-RK10, RL-15) | U5 |
| E11 | Maintenance-initiated owned-relation retirement; time-based table retirement | `maintenance/src/retirement_intent.rs`, `maintenance/src/publication.rs` `TableRetirements::due`, `node/src/table_retirement.rs` | Del | `DropTable` op (X11) | U13 |
| E12 | RK DEC-R10 ERASE `Hold` | (RK design only) | Del | X6 | U6 |
| E13 | `Erasure::{Pending, Armed}` blocking contract, `rtdb/erasure-pending` | `store/src/erasure.rs`, `tx` | Del | ack like any batch; `status` (OD-ER5) | U7 |
| E14 | Custody groups, Original-family custody, custody release, placement, transfer, provider signatures | `crypt/src/custody.rs`, `tx/src/transact/custody_*`, `index/src/branches/custody*`, `node/src/serving/custody*`, `server/src/custody_provider.rs` | Mv | Bijection (OD-13, OD-ER9) | U8 |
| E15 | `FileKms` with replicas and vault identity | `crypt/src/file.rs`, `crypt/src/file/replicas.rs` | Mv | new crate `rust/crates/keystore-file` (DEC-E16) | U8 |
| E16 | S3 Object Lock holds placed by the engine; provider ordering as erasure evidence | `storage/src/sealing/delivery.rs`, `s3` | Del | receipts in `H` (OD-ER17, OD-ER18) | U8 |
| E17 | `EventOp::Redacted`, `rtdb.temporal/erased-assertion` | `temporal/src/lib.rs:507` | Del | `rtdb/erased-under-view` (OD-T6) | U11 |
| E18 | `EventPosition.transaction`, `commit_position`, the `Option` | `temporal`, `query/src/scan.rs` | Del | `Coord = (t, ord)` (OD-T3) | U4 |
| E19 | Installed decision clock, idle clock frontier, receiver clock as time source, clock slots, acceptance-relative periods | `node/src/node/funded_mutation_clock.rs`, `tx`, `multi/src/receiver_clock.rs` | Del / Mv | one history clock (CG row 10) | U13 |
| E20 | `opt_in_221`, recency carry rules, `XTDB_COMPACTOR_221_OPT_IN` | `maintenance/src/merge{,/layout}.rs`, `format/src/data.rs`, `server/src/config/mod.rs:456-458` | Del | one layout (OD-CK5, B4 K15) | U11 |
| E21 | Nascent tiered publication state, group binding | `fold/src/tiered_publication.rs`; Verus `tiered_publication`; Lean `GroupPublication` | Del | one job, one record (OD-CK2) | U11 |
| E22 | Byte-identical output as a requirement (CAT COMP01, CA coordination-free) | docs | Del | answer determinism (OD-CK3) | U11 |
| E23 | Directory-managed installed-journal mode | `db`, `server` | Del | — (OD-10) | U13 |
| E24 | Funding, settlement, Timed Store, legacy funded appointments | `server/src/multi/activation/operator/settlement.rs`, funded `tx` paths, `PrivateReplay` | Mv | Bijection (OD-11, OD-12) | U13 |
| E25 | Hosted operation index and route queue in the activation stream | `server/src/multi/activation*` | Mv | hosted platform store (OD-19) | U13 |
| E26 | `rtdb.store.v1` as an engine protocol | `store`, `index/src/branches/store/**`, Store `.lean.in` and Verus areas. Label projection stays in `index/src/branches/visibility.rs` (X30). | Mv | W11's `rtdb-adapter` crate implements `rtdb.adapter.v1` over Arrow Flight with `submit`, `read`, `changes`, `hold` and `handoff` (J1/J34). The schema is `rust/proto/rtdb.adapter.v1.proto`. The adapter uses `fold::changes` and feed-cursor `Hold`. The Multi owners wire the server. Store retirement follows Bijection W7 S10 at a pushed Bijection revision (J33). | U13 |
| E27 | XTDB/JVM parity guarantees; `JvmTriePendingLogs` | docs, Lean | Del | — (OD-20) | U13 |
| E28 | Separate permit and erasure leases | `clock.rs`, ER `fresh_enough` design | Del (merge) | `tenure::lease` (X8) | U2 |
| E29 | `dev/lean/*`, `dev/tla/RTDBRecovery*` stale copies | `dev/` | Del | `verification/rtdb` | — |
| E30 | VR references to nonexistent areas (`survivor_checkpoint`, `journal_custody`, `installed_custodian_retention`, `ordered_recovery_cursor`, `fork_custody`, `installed_adapter`, `lean/JournalCustody.lean`) | `verification/README.adoc` l.147, l.154 | Del (text) | — (LF F-16, ER F11) | — |
| E31 | Multi collects only its own files vs the writer collecting superseded files | `db/src/multi/**` | Change | the writer tenure is the collector (X14, OD-RK14) | U5 |
| E32 | Engine legal-hold concept | `db/src/multi/hold.rs:57-63` (hold semantics beyond `Hold` roots) | Mv | Bijection policy (OD-14), with `fork_domain` exposed so a hold can cover inherited erasure (X37); RTDB keeps `Hold` roots | U8 |
| E33 | JVM-owned protos as the Rust wire source | `core/src/main/proto/xtdb/log/proto/{log,replica-log}.proto` read by `rust/crates/format/build.rs` l.21–26; used by `core/src/main/kotlin/xtdb/**` and `log_tables.clj` | **Fork** into `rust/crates/format/proto/` in a tidy commit; point `build.rs` there; the Rust copy then diverges | E8, B4 S6 edit only the Rust copy; the JVM build is untouched | U22 |
| E34 | Production code verified only by retired areas (CE 8) | `tx/src/hosted_control/direct_plan.rs`; `tx/src/resolver/{prepared_landing_basis,owned_flight_decision}.rs`; `tx/src/control_order.rs`; `index/src/prepared_order.rs`; `format/src/stage_journal.rs`; `types/src/journal_evidence.rs`; `node/src/node/{transaction_evidence.rs,owned_changes/group.rs}` (lane); `flight-sql/src/v1/store/read_reply.rs`; `db/src/multi/replay_protection/decision.rs` (lane); `storage/src/read_drain_decision.rs` | Del, each in the retiring area's commit by the file's owner (G.2c) | — | U13, U5 |
| E35 | Kafka open-time *warnings* for durability settings | `kafka/src/lib.rs` l.176–184, l.269–272 | Change to refusals, plus rack diversity or flush bound | A-log (X38) | U10 |
| E36 | The plaintext `SnapshotCache` keyed by `erased` | `node/src/multi_serving/view_cache.rs` l.140–192 (lane) | Change | `RootTable` client, key `(cut, seen-erasure-set)` (X35) | U6 |
| E37 | Parent writer CAS into a child's ledger (ER shell step 1) | ER design; `db/src/multi/**`, `server/src/multi/**` lineage (lane) | Del | pull by the child's writer (X37) | U8 |
| E38 | `ShardedOrder.tla` in the release gate | `verification/tla/ShardedOrder.tla` | Park | `verification/future/` (CM 14) | — |

---

## F. Owner decisions

Each U consolidates source decisions. **Recommend** is this design's choice. **Blocks** lists the work that cannot land until the decision is made. **Proceeds** lists work that can start on the recommended option. Every change to an existing product guarantee or owner decision is one of these rows; revision 2 adds U15–U23 and amends U2, U3, U5–U10 and U12 (marked "rev. 2").

The landing rule from memory (`pin-only-main-commits.md`) applies: new modules land additively on `main` and stay unused until a switch commit, so additive work can be reverted.

**Logkeeper has already decided** (LK-D, 2026-12-02): it applied U14(d) (Custody-only guard), U2a(d) (timed originals as RTDB records), U7(c) (`replay_from` in RTDB's envelope) and U24(c) (LK W9 owns RTDB's adapter), and launched its wave. Revision 1's B.9 predated this. U3 and U15 are the RTDB rows that need the LK owner.

**Launch checkpoints (rev. 2).**
- **Before LK Phase 2 Rust types merge** (external deadline; none at LK `main` `51735949`): **U3** and **U15**, jointly with the LK owner.
- **Before W1 step 1.1 freezes `Entry` and `types/src/kernel.rs`:** U4, U16, U17, U20, U21. W1 freezes the recommended shapes; a different choice removes a field or an `Op` before phase 2, which is cheap.
- **Before any Rust kernel type lands (phase 2):** U1, U3, U4, U6, U15, U16, U17, U20, U21.
- **Before W8 starts (its launch census):** U23.
- **Before the switch commit per workstream:** the U named in that workstream's row (G.2).

| U | Decision (source IDs) | Options | Recommend | Proceeds regardless | Blocks |
| --- | --- | --- | --- | --- | --- |
| **U1** | **Safety rests only on the journal fence; clocks are liveness or accuracy** (OD-1, OD-2, OD-WF-6, OD-WF-10, OD-RK3, OD-21) | (a) status quo: leases, grants, permits and clock agreement in safety arguments; (b) fence-only safety. Leases are deleted, and the permit is a beyond-model mechanism (U2). Bounds become parameters | **(b)** | All Lean `Core`/`Log`/`Writer.Safety`; `rtdb-fold`; `rtdb-reclaim` | W8 deleting E1/E3/E5 |
| **U2** (rev. 2) | **Beyond-model serving lease** (OD-WF-2 G16.5, OD-ER4, X8 merge, OD-WF-9, `ρ`; **amends CG's proof rule l.67, X40**) | (a) no defence for mistaken loss declarations; (b) the B5 permit only; (c) the B5 permit plus a separate ER lease; (d) **one lazily renewed lease `Λ`**, renewal reads the ledger version, the sharing-domain ancestors' `armed` sets (X37) and (Multi) the binding. Proof rule: deadline and beyond-model clauses may use A-rate/A-clock, in-model laws may not. Value of `Λ`: (i) 5 s; (ii) **30 s, per-deployment parameter** (CM 13) | **(d)(ii)**: `Λ = 30 s` default, `ρ = 1,000 ppm`, `D = 120 s`, `D > Λ/(1−ρ) + 2ε` checked at `arm` (X28), `D_drain = Λ(1+ρ)/(1−ρ)`, and G16.5 added. A small `Λ` only shortens the drain after a declared loss, a beyond-model event, while every serving process pays one ledger read per active database per `Λ` | `rtdb-tenure` kernel and Lean `Serve.Lease` with `Λ` as a parameter | Node lease wiring (W8); `arm`'s `DeadlineTooShort` constant (W7) |
| **U3** (rev. 2) | **Takeover trigger: the keeper quiet guard on Writer seals** (OD-WF-1, OD-WF-3, OD-WF-8; LK-T OD-T1/T3/T11; LK U14) **— joint with the Logkeeper owner.** LK applied U14(d), under which `b.tenure = Writer` bypasses the guard (LK README l.283) | (a) **LK reopens U14 before its Phase 2 types:** `seal(stream, epoch, guard)` with `guard: None \| Quiet{ms}`; keeper rule `promised = none ∨ promised = b ∨ (b.tenure = Writer ∧ guard = None) ∨ idle_ms ≥ guard_ms`, custody forcing `guard_ms = params.quiet_ms`. RTDB's `policy::plan` claims guarded; G14.2's Multi bound and L1/L2/L4 hold (LK-T K1/K2 inherited). (b) Keep LK U14(d). RTDB's `plan` claims only after its own `Observe` sees the holder quiet for `q_W`, a racy client-side check; L1/L2/L4 are restated under A-sync with randomized backoff and G14.2 in Multi becomes eventual, bound measured. (c) Defer RTDB's Multi takeover switch until after LK R and add the guard in a second LK change. In all three, no in-stream `Lease` record exists, and safety is unchanged (S0; the guard only refuses) | **(a)**. It is the only option that keeps the strongest takeover guarantee, and its cost is lowest now: LK `main` `51735949` has no Phase 2 type yet. If the LK owner declines, **(b)**, with G14.2 restated by mode | `FencedLog`/`TerminalLog` with `Guard` as a parameter; session and policy kernels; Lean `Writer.*` | LK kernel rule (LK W2) and Phase 2 `seal` type; W6 `Liveness/Takeover.lean` (L1, L2, L4); W8 takeover wiring |
| **U4** | **Order, time and coordinates** (OD-3 strict serializability, OD-4 strict time, OD-5 one order, OD-6 logical tokens, OD-T3 `Coord`, OD-T4 `lead`, OD-T5 query clock ≥ `t_c`, OD-T10 replies carry `(d, c, t_c)`, OD-LF-4 chain digest) | (a) status quo: nondecreasing time, physical tokens, no chain; (b) all as listed. (Rev. 2: OD-LF-5's fold digest moved to U20.) | **(b)**. `lead` default: owner chooses (B3 suggests a bounded lead of seconds); it is a published parameter | Lean `Core.History`, `Core.Temporal`; `assign` | Wire formats: `prev` in record bytes (W2, W4), token encoding (W4) |
| **U5** (rev. 2) | **Read lifetime and retention by reachability** (OD-7 holds plus `L`, OD-RK1, OD-RK2, OD-RK4, OD-RK5, OD-RK7 default `L`, OD-RK8 `K` recovery roots, OD-RK10, OD-RK11, OD-RK12, OD-RK13, OD-RK14) | (a) status quo: leases and windows (default mode: `garbage_lifetime` 24 h, readers register nothing; `maintenance/src/gc.rs` l.20–35); (b) reachability roots in both modes, one CAS ledger per incarnation, fresh names, digests on edges, tokens retain nothing, typed refusals, `why(x)`. For `L`: (i) `L` bounds every session (revision 1: 1 h, which shortens default-mode reads from 24 h); (ii) `L` per mode (24 h default, 1 h Multi); (iii) **`L` bounds only silent sessions: a session that renews keeps its roots** (X41) | **(b)(iii)**, `L` = 1 h, `K = 2`. Revision 1 called 1 h "today's bounded lease"; for default mode that was wrong (CM 11) | `rtdb-reclaim` kernel and Lean | Deleting E10 (W3); ledger object format (W3); node session wiring (W8) |
| **U6** (rev. 2) | **ERASE admission rule** (OD-T1, OD-ER3, RK DEC-R10, OD-T11, G11.2 wording, X6, X27; G4's refusal disjunct X44 is its text consequence) | (a) **B3**: a new admission with `c < e ≤ seen` refuses iff it touches; views admitted before `e` answer until `δ`, then refuse iff they touch; after `δ`, an unapplied or pending-inherited erasure also refuses touching reads (`withheld`); (b) ER (a): new admissions below `e` answer until `δ`; (c) refuse every old view at `δ` | **(a)**. It is the strongest privacy guarantee and the only one deterministic for new admissions (TD4). Clients that paginate through a token across an ERASE get a definite refusal instead of pre-erasure rows | Everything except the refusal wiring | `temporal::answer` callers in `query` (W4), `node` re-admission and caches (W8), ER-7 statement (W7) |
| **U7** (rev. 2) | **Physical erasure mechanism** (OD-15, OD-16, OD-ER1, OD-ER2, OD-ER5, OD-ER10, OD-ER13, OD-ER16, OD-ER19, OD-RK6, OD-T9, OD-CK4, OD-CK5) **plus the `arm` timeliness sub-decision (X28, CS S1)** | Main: (a) status quo; (b) all as listed. Timeliness: (a) **monotone re-arm when the CAS is late**; (b) two-phase arm (strictly more mechanism, needs the same check); (c) keep write-once `δ` and assume the ledger CAS completes within `D − Λ' − 2ε` (a latency assumption on the object store, which RL-15 rejects for retention) | **(b), with timeliness (a)** | `erase_kernel`, `reclaim_kernel`, compaction mask | Kafka frame sealing (W2 `kafka`, W7 `crypt`), and the default-mode G12 claim until then; ER-20's wording |
| **U8** (rev. 2) | **Scope of erasure, forks, disposal and custody** (OD-ER6, OD-ER7, OD-ER8, OD-ER9, OD-ER14, OD-ER17, OD-ER18, OD-LF-11, OD-13, OD-14) **plus three sub-decisions** | Main: (a) keep custody in the engine; (b) as listed. **Forks across tenants (CS S4):** (a) sharing forks stay within one tenant; (b) they may cross, and G19 is weakened. **Holds over inherited erasure (CS S5):** (a) the platform's ERASE capability check covers every member of `fork_domain(d)`; (b) a platform gate on inherited appends (`rtdb/inherited-erase-held`); (c) sharing forks forbidden under legal hold. **Backups and exports (CS S6, with U10):** (a) G8.5 holds unless an ERASE after `c` reached `δ + P`; independent exports are outside G12; (b) independent exports forbidden; (c) exports subscribe to inherited erasures like forks | **(b); forks (a); holds (a), which keeps the engine free of a hold concept; backups (a) now, with (c) as the path to the strongest form** | All kernels | E14–E16, E32, E37 (W7, W8); Bijection coordination |
| **U9** (rev. 2) | **Retry receipts and erased metadata** (OD-8, OD-ER11, OD-ER12, OD-ER15) **plus the redacted-retry outcome (X39, CS S8)** | (a) status quo; (b) as listed, a redacted retry returns the original outcome without comparison (OD-ER11 as written); (c) as (b), but a redacted retry returns **`rtdb/retry-unverifiable{p}`** | **(c)**. (b) tells a different body "success at `p`", which G13 forbids | `Core.Resolve` laws | Statistics/schema inference changes (W4); the retry outcome (W4, W7) |
| **U10** (rev. 2) | **Recovery protocol** (OD-LF-1, -2, -3, -6, -7, -8, -9 **G8.5**, -10, -12, -13, OD-RK9, OD-9) **plus loss detection (X38, CS S9)** | Main: (a) status quo; (b) as listed; (b′) without G8.5. Detection: (a) restate "never silent" as the X38 detection rule; (b) require fsync-equivalent Kafka settings (rack-diverse ISR or flush bound) refused at open; (c) keep the revision-1 claim | **(b); detection (a)+(b)**. (c) cannot be proved | `rtdb-fold` and Lean `Recovery` | E6–E8 deletions (W2); open-time refusals E35 (W2); readiness surface in `node` (W8) |
| **U11** | **Representation and compaction** (OD-CK1, OD-CK2, OD-CK3, **OD-CK6 floor semantics**, OD-CK7, **OD-CK8 G7 compaction clause**, OD-CK9, OD-T2, OD-T6, OD-T7, OD-T8, OD-T12) | OD-CK6: (a) `historyFloor` bounds cuts **and** caps, compaction prunes below it; (b) cuts only; (c) defer. Others: adopt/reject | **Adopt all; OD-CK6 (a).** It changes `FOR SYSTEM_TIME AS OF` below the floor and needs explicit sign-off | Merge/publish kernels; Lean `Repr` | Pruning stage of `merge_step` (W5); E20–E22 (W5) |
| **U12** (rev. 2) | **Default mode: every term sequenced; typed takeover outcomes; parameters; G14.2 by mode** (OD-WF-7, OD-WF-8, OD-WF-9 `q_W` 3 s hosted / 5 s server, `QUIET ≥ 4·q_W`; X31) | (a) keep `Unsequenced`; (b) as listed, with G14.2 in default mode stated as "eventually (L6), bound measured" since Kafka has no guard | **(b)** | `fold::kafka` | E4 (W2); client error mapping (W8) |
| **U13** | **Scope: what leaves RTDB** (OD-10, OD-11, OD-12, OD-17, OD-18 Store adapter, OD-19, OD-20, OD-22, OD-RK15, OD-LF-14 → X11) | (a) keep; (b) move/delete as listed | **(b)** | All kernel work | E11, E19, E23–E27, E34 (W8, W9); Bijection and hosted owners |
| **U14** | **The RTDB Lean pin of Logkeeper and the cut-over order** | (a) RTDB pins a pushed LK `main` SHA after LK's retirement commit R; (b) RTDB pins before R | **(a)**, consistent with LK U23(b) and the memory rule | W1–W7 against `RTDB.Log.Port` | `RTDB/Log/Logkeeper.lean`, `Liveness/Takeover.lean`, and W8's LK adapter |
| **U15** (new) | **Logkeeper contract alignment — joint with the Logkeeper owner** (LA-17, LA-18, LA-19, LA-26; CS S10, CE 3) | (a) all four: LK G.5 says "`Release` records; no `Lease`"; RTDB adopts LK U7(c) with `replay_from` as a checked envelope field; timed originals are Bijection-authored ordinary batches (with Bijection); **LK W9 owns `journal-logkeeper/**` only and exposes the adapter API, and RTDB W8 owns every call site**; (b) as (a), but LK W9 also owns the call sites and the Codex lane freezes them; (c) RTDB owns `journal-logkeeper` and LK W9 is dropped | **(a)**. One owner per file, and the call sites are lane files | Every kernel; the `replay_from` field (W1, W2) | LK W9 scope; W8's adapter wiring; Bijection's timed adapter |
| **U16** (new) | **Default-mode intake: G3.5** (CM 1; **amends CG G3.3**) | (a) **a source-acknowledged submission is resolved exactly once, in source order; its await coordinate maps to the replica position that resolved it**; (b) keep G3.3 as written: default-mode `submitTx` gives no guarantee beyond G10 | **(a)**: today's behaviour (`blocks.rs` l.77–92), what "Kafka/XTDB-style default" means, at the cost of one field and one fold law | Lean intake laws (W1); `fold::intake` (W2) | E8 (`BlockBoundary` deletion); W2's switch |
| **U17** (new) | **Default-mode ATTACH/DETACH DATABASE** (CM 5) | (a) keep: `Op.Attach`/`Op.Detach`, G16.1–G16.2 in both modes, `Detach` is the default-mode terminal; (b) delete default-mode multi-database and record it in E | **(a)** | `Core.Control` (W1) | W2's `driver/db_op.rs`; W8's `node` control wiring |
| **U18** (new) | **Change feed: G5.8** (CM 6, CS S7) | (a) G5.8 with the kernel primitive `fold::changes` and the basis rule for erasure; (b) delete the engine feed, and the Store adapter builds its own; (c) status quo: a feed with no guarantee | **(a)** | `fold::changes` (W2) | W8's re-pointing of `changes_page`/`fresh_history_since`; the Store adapter move (W9) |
| **U19** (new) | **Label-scoped row visibility: G19.4** (CM 7; **amends G19's "nothing else"**) | (a) keep: label scope in `ctx`, `π_L` in the kernel, G19.4 noninterference per label; (b) delete row visibility and list it in E | **(a)** | `π_L` and `Read/Visibility.lean` (W4) | W8's `node` visibility wiring; E14's `CustodyVault` split |
| **U20** (new; split from U4) | **What `σ` covers** (OD-LF-5; CM 10) | (a) full-state `σ`, O(state) at every capture and install; (b) catalog + `Fold` metadata (`σ_cat`); (c) no `σ`, plus a Verus `codec` area and a qualification differential | **(b)+(c)** | `fold` kernel except `admit`'s `σ` clause | LF step 11; the `Announce` wire format |
| **U21** (new) | **Disposal receipt** (CM 2; **amends G12.3**) | (a) a plan receipt in `H_d` before the terminal record; completion from `KeyService` status; (b) completion recorded in the Multi control stream (default mode has none); (c) a derived value `receipt(H_d[..z], terminal)` with no append | **(a)+(c)** | ER kernel except `dispose_plan` | W8's disposal wiring (`multi/src/application/disposal.rs`) |
| **U22** (new) | **The protos belong to the JVM core** (CE 10). `format/build.rs` l.21–26 reads `core/src/main/proto/**`; the JVM core uses the same messages, and `build.yml` runs `./gradlew test` | (a) fork `log.proto` and `replica-log.proto` into `rust/crates/format/proto/` in a tidy commit and let the Rust copy diverge (XTDB wire compatibility is not a constraint); (b) retire the JVM core from CI; (c) keep the messages as deprecated, unused fields | **(a)**, owned by W2 | Everything but E8 and B4 S6 | E8; B4 S6 (`Publication` record) |
| **U23** (new) | **Moratorium on the Codex lane** (CE 13). B5 §6 asked the lane to add no writer-opening path, lease constant, permit use or grant type; `8db5bf9f38` added a grant type after the pin | (a) freeze the lane on the E-table targets (grants, `Lease`/`renew`, `portable_backup` held projections, permit and custody paths, the plaintext snapshot cache) until W8 starts, with a launch census that reassigns files changed after `3cca8b9d65`; (b) no freeze, W8 re-censuses at launch | **(a)**, and E2 is a forward deletion, not a revert | Everything outside the lane | W8's start |

**Not owner decisions** (design, recorded here): X1–X5, X7, X9–X14, X16–X24, X26, X27 (its G11 wording is U6's), X29's erasure rule (U18 decides the guarantee), X31's port split (U12 decides G14.2's text), X33's receipt form (U21 decides G12.3's text), X35, X36, X37's pull mechanism (U8 decides tenancy and holds), X42, X43.

---

## G. Implementation wave (parallel Codex agents)

Revision 2 rewrites this section (CE 1–23). An agent is briefed with its workstream from G.2, its steps from G.2b, and the rules of G.0–G.1. **G.2, G.2b, G.2c and section 0 override every boundary §6 file list, path, owner column and toolchain. The boundary §6 tables are work lists, not ownership** (the same rule Logkeeper adopted, LK README G.2b).

### G.0 Toolchain and host

- **Host.** LK-D moved every Logkeeper lane to the design host `sachas-mini-2`; RTDB's wave runs there too. The M1 qualification host (memory `m1-qualification-host.md`) runs qualification only. `gate.py --probe` records free disk before every gate; nothing runs Gradle or a workspace build.
- **`verification/rtdb/tools.env`** (W0) defines `RTDB_TOOLS` and the pinned versions:
  - Verus `0.2026.11.20.9da409b` with Rust 1.100.0 and Z3 4.16.0 (`verification/README.adoc` l.99). On this host the binary is `/Users/sachaichbiah/code/codesign-agents/tools/verus`; the `PROGRAMME.md` l.15 path `/private/tmp/rtdb-formal.QMjPSJsX` no longer exists.
  - Lean `leanprover/lean4:v4.35.0` for `verification/rtdb` (installed in `~/.elan/toolchains`).
  - Lean `v4.36.0` only for the not-yet-ported `verification/lean` cases. It is **not installed** on this host, so the release gate `run.py` cannot run here until it is installed or those cases are ported; workstream gates do not need it.
  - `tla2tools.jar` (version pinned by W0) and Java 21.
- **Probe:** `python3 verification/rtdb/gate.py --probe` prints every version and the free disk, and fails on any mismatch with `tools.env`.

### G.1 Ground rules

- **RTDB `AGENTS.md` fast-iteration mode applies.** Never run Gradle. Only crate-scoped commands. No workspace builds. Regression tests go in the same commit. Anything not run is reported as unverified. `cargo fmt` formats only changed files (memory: no workspace `cargo fmt`).
- **Every agent starts from freshly fetched `origin/main`** (RTDB `AGENTS.md` first line).
- **Strangler on `main`.** New crates and modules land additively and unused; each workstream lands **switch** commits that route callers, then **retirement** commits that delete the replaced code. Branches are short-lived and deleted after merge (memory: merge then delete branches).
- **One owner per path.** `verification/rtdb/OWNERS.tsv` (W0) is generated as the union of G.2's lists, G.2c's carves and defaults, and every boundary §6 file list mapped through G.2b; `check_owners.py` fails on any path with zero or two owners. A path not listed belongs to its crate's default owner (G.2c). Another workstream that needs a change asks the owner, through an API the owner exposes, **except for registration lines**.
- **Registration lines.** The owner of a new child adds its own registration line to the parent file and rebases to resolve conflicts: `mod x;`/`pub mod x;`, an aggregator `import` in `RTDB.lean`, a `lean_lib` root, a `link/specs.json` entry, an `INSTANCE` in `RTDB.tla`, a `[workspace.dependencies]` line, a config key line in `rust/crates/server/src/config/**`, a new message in `format/proto/*.proto`, and a `verification/cases/*.json` file.
  Every other cross-owner edit is a request.
- **Verus areas are owned by the owner of their included files.** `run.py`'s `verify_verus` copies each `#[path]` file and applies its controls with `replace_once`, so any edit to an included file can break another owner's area. Where several owners include files in one area, its `area.json` controls are co-owned, and the gate of every Rust commit runs `run_area.py --affected <range>`, which computes the areas from the `#[path]` closure.
- **Allium specs.** `AGENTS.md` requires the spec update in the behaviour commit, so a spec is co-edited by the workstream whose behaviour commit changes it ("same commit, rebase to resolve"). Each spec has one consistency owner, who reviews it with `allium:weed` at each switch: W2 `dev/doc/db.allium`; W3 `dev/doc/{gc,block-gc}.allium`; W4 `dev/doc/{tx,rtdb-v1}.allium`, `allium/live-index.allium`; W5 `dev/doc/{compaction,trie-cat}.allium`; W8 `allium/{rtdb-multi,log-processor-lifecycle}.allium`.
- **Gates run only through `python3 verification/rtdb/gate.py <W> <step>`** (W0), which:
  - prefixes every command with `BIJECTION_LOCAL_EXECUTION=owner-authorized` as its first token, with no leading `cd` (`verification/PROGRAMME.md` l.14);
  - fails any `cargo test` whose summary reports zero tests run (a filter that matches nothing exits 0 otherwise);
  - requires an explicit `--features` list per gate (Multi code is behind `multi` in `node` and `server`, and `rtdb-db` tests behind `dst`);
  - runs `cargo check --locked -p <dep>` for every reverse dependency of each changed crate, from `cargo metadata` (crate-scoped, so allowed by `AGENTS.md`; "it compiles in the module I changed" is not verification);
  - runs `run_area.py --affected` and, for kernel crates, `cargo clippy --locked -p <crate> -- -D clippy::disallowed_methods` (the sans-IO rule, B.0);
  - regenerates differential fixtures with `lake exe rtdb-oracle --emit <area>` and fails on `git diff --exit-code` of the fixtures (a Rust test cannot notice a changed Lean oracle);
  - writes `verification/rtdb/evidence/<W>-<step>.md` with the SHA, host, commands, versions and exit codes.
- **Commits.** No wave commit carries `[skip ci]` (62 of the last 200 `origin/main` commits do, and on 2026-11-25 main did not compile). W0's CI job `.github/workflows/rtdb-kernel.yml` builds the new crates, `rtdb-db --features dst` and `rtdb-server --features multi`, and runs `lake build RTDB` with the axiom audit. CI is a backstop; the local gate evidence is the authority.
- **`Cargo.lock`.** `rust/Cargo.toml` has `members = ["crates/*"]`, so there are no member lines. W0's single skeleton commit creates all four new crates with their final dependency lists and regenerates the lock once. Afterwards a commit that adds a dependency regenerates the lock in the same commit and rebases on conflict.
- **Codex Multi lane.** The lane `codex/funded-recovery-hosted-integration` owns `rust/crates/db/**` (the whole crate: it is reachable only through Multi features, `node/Cargo.toml` `multi = ["dep:rtdb-db"]`), `server/src/multi/**`, `server/src/multi.rs`, `server/src/custody_provider.rs`, `rust/crates/{multi,node,lineage}/**`, settlement, and recovery under those paths. Only **W8** touches them, inside the lane, under U23's freeze. `verification/multi/**` is coordinated: W8 deletes files after their ports land. W8 starts with a **launch census** that reassigns every file changed on `origin/main` after `3cca8b9d65`.

### G.2 Workstreams

There are ten workstreams. "Lane overlap" says which steps touch Codex lane territory. "Decision-free" means the additive phase can start and finish whatever F decides; switches wait for the named U.

#### W0: wave infrastructure

- **Lane overlap:** none (its CI job compiles lane crates but edits none). **Decision-free:** yes.
- **Owns:** `verification/rtdb/{gate.py,run_area.py,tools.env,OWNERS.tsv,check_owners.py,inventory.tsv,check_inventory.py,check_retired_names.py,evidence/**}`; `verification/cases/**` (schema and initial conversion; afterwards each case file belongs to its model's owner); `verification/run.py`; `.github/workflows/rtdb-kernel.yml`; the skeleton commit of `rust/crates/{fold,reclaim,tenure,keystore-file}` and its `Cargo.lock` (each crate then passes to W2, W3, W6, W7).
- **Deliverables, in order:**
  - 0.1 `tools.env` and `gate.py --probe` (G.0).
  - 0.2 `gate.py` (G.1), with a self-test proving the zero-test failure, the guard prefix and the feature requirement.
  - 0.3 the case registry: every hard-coded `verify_*` Lean and TLA case of `run.py` (l.176–1764 and the Apalache block l.3651ff) becomes `verification/cases/<model>.json`, discovered by glob (CE 9).
  - 0.4 `inventory.tsv` and `check_inventory.py`, seeded from C.4 and D.3 (CE 8).
  - 0.5 `OWNERS.tsv` and `check_owners.py` (CE 4).
  - 0.6 crate skeletons, with a `cargo metadata` test in `rtdb-reclaim` and `rtdb-fold` that fails on any edge outside B.0's DAG (CE 12, 19).
  - 0.7 the CI job; 0.8 `check_retired_names.py`, which reads the inventory (CE 20).
- **Gates:** `gate.py --selftest`; `check_owners.py`; `check_inventory.py`; `cargo check --locked -p rtdb-fold -p rtdb-reclaim -p rtdb-tenure -p rtdb-keystore-file`; `cargo test --locked -p rtdb-reclaim deps` (at least one test); `run.py --list` equals the case list recorded before conversion.
- **Order:** first. 0.1–0.6 land before any other workstream's code.

#### W1: Lean core, Log, link tool, composed TLA, Rust kernel mirror

- **Lane overlap:** none. **Decision-free:** additive yes; 1.1 freezes the recommended shapes of U4/U16/U17/U20/U21; `Log/Logkeeper.lean` waits for U14.
- **Owns:** `verification/rtdb/{lakefile.lean,lean-toolchain,RTDB.lean,audit_axioms.py}` (others add registration lines); `RTDB/Core/{History,Fold,Control,Resolve,Values}.lean`, `RTDB/Log/**`; `verification/rtdb/link/` (tool, `Bridge.lean`, `mappings.py`, `inventory.md`); `verification/rtdb/oracle/**` (`lake exe rtdb-oracle`); `verification/tla/RTDB.tla` (composition only); `verification/maude/**`; `verification/lean/{MessagePosition,ReplicaPrefix,StagedPrefix,QueuedReadBack,ReadBackInterleaving,IidByteOrder}.lean`; `types/src/{kernel.rs,lib.rs}`.
- **Deliverables:**
  - 1.1 the package (Lean 4.35.0), `Core.History` with the `Entry`/`Batch`/`Op` shapes of B.1, and `types/src/kernel.rs`, the Rust mirror, **in one commit**; this is the unblocker.
  - 1.2 `Core.Fold` L1/L2/L2b and the intake laws (X25); `Core.Control` (X32).
  - 1.3 `Core.Resolve` (Maude port, receipts, `retry_unverifiable_definite`).
  - 1.4 `Log.Port`, `Log.Kafka` LOG1–LOG4 and LOG5-K.
  - 1.5 the link tool, ported from LK, and **a link inventory** per kernel area before D.4's link names are fixed: whether each spec function is in the emitter subset (`translate.py` raises `Unsupported` otherwise), which `mappings.py` projections and which foreign contracts (`imbl::OrdMap`, `BTreeMap`) it needs. Areas that fail move to a Verus-friendly representation in their tidy commit, or link only their `Exec` twin by differential (CE 15).
  - 1.6 the oracle executable; 1.7 the axiom audit and import fences, including the clock fence (X42); 1.8 the `RTDB.tla` skeleton; 1.9 `Log.Logkeeper` LOG5 after U14.
- **Gates:** `lake build RTDB.Core RTDB.Log.Port RTDB.Log.Kafka` plus `audit_axioms.py`; `python3 verification/rtdb/link/run.py --selftest`; `cargo test --locked -p rtdb-types kernel`; TLC on `RTDB.tla` with fragments stubbed; `lake exe rtdb-oracle --emit selftest`.
- **Order:** after W0.1–0.6. 1.1 within days; W2–W7 stub against it.

#### W2: `rtdb-fold`, default-mode log, intake, recovery and the Kafka writer shell

- **Lane overlap:** none in its files. Its LF steps 12, 13 and the `db/src/multi/pipeline.rs` part of 16 are W8's (G.2b). **Decision-free:** the kernel yes; switches wait for U10, U4, U16, U20 and (for E8) U22.
- **Owns:** `rust/crates/fold/**`; `rust/crates/replication/**` except the carves `driver/catalog_apply.rs` (W5) and `driver/erasure.rs` (W7); `rust/crates/{kafka,pg-source,conformance,simulation}/**` except `conformance/src/controls.rs` (W4); `rust/crates/format/**` except `format/src/{data.rs,keys.rs,cow_tree.rs}` (W5, W3, W3), including the forked `format/proto/**` and `format/build.rs` (U22); `storage/src/log/**`; `tx/src/replica.rs`, `tx/src/replica/**`, `tx/src/transact/codec.rs` (carve); `types/src/position.rs`, `types/tests/proofs.rs`; Verus `{fold,replica_admission,certified_checkpoint,framing_decoders,readback_identity,retained_change_history,codec,maintenance_class,native_append_projection}` (the last merged and deleted); `verification/rtdb/RTDB/{Recovery,Read}/**` except `Read/Visibility.lean`; their link areas; `verification/tla/RecoveryReplay.tla`; `verification/recovery_trace.py`.
- **Deliverables:** LF 4–11, 14, 15 (its part), 16 (its part), with LF 8 rewritten by X36 (`prev` over stored frame bytes) and U15 (`replay_from`), the new **LF 8b** intake (X25), LF 11 rewritten by X34 (`σ_cat`; no `tx/src/digest.rs`); `fold::changes` (X29); the Kafka `Barrier`/`head_lin` and LOG5-K's Rust side (X31); the X38 open-time refusals and token detection; **WF4 and WF5** (the Kafka writer shell, calling W6's `tenure::session` including `LedgerInstall`, X26); RK S9; the Kafka and source-log sealing of E-S6, calling W7's `crypt` API; the proto fork (U22); the `driver.rs` tidy carve (G.2c); `driver/db_op.rs` for `Op.Attach`/`Op.Detach` (X32); the rewrite of `maintenance_class`.
- **Gates** (all through `gate.py W2 <step>`): `cargo test --locked -p rtdb-fold`; `-p rtdb-replication fold_` (LF 5 baseline); `-p rtdb-replication recovery`; `-p rtdb-replication admission`; `-p rtdb-replication intake`; `-p rtdb-replication db_op`; `-p rtdb-kafka topic_config`; `-p rtdb-kafka seal` (after U7); `-p rtdb-pg-source resume`; `lake build RTDB.Recovery RTDB.Read.Ack RTDB.Read.Changes RTDB.Read.Fresh` plus the audit; `run_area.py fold replica_admission framing_decoders certified_checkpoint readback_identity retained_change_history codec`; differential `-p rtdb-fold differential` against freshly emitted fixtures.
- **Order:** after W1.1. W3 needs `cover_edges` and `trim_bound_src`, W6 needs `readiness`, W8 needs `install`.

#### W3: `rtdb-reclaim` (reachability, ledger, install, collector)

- **Lane overlap:** none in its files; RK S11–S13 are W8's. **Decision-free:** the kernel yes; the switch (deleting E10) waits for U5.
- **Owns:** `rust/crates/reclaim/**` except `src/erase.rs`; `rust/crates/storage/**` except `log/**` (W2), `sealing/delivery.rs` and `reclaim/erase.rs` (W7); `rust/crates/{s3,config}/**`; `format/src/{keys,cow_tree}.rs` (fresh names); `maintenance/src/{gc,edges,retention,artefact,allocation}.rs` (`allocation.rs` carved from `publication.rs`/`merge.rs`); `index/src/trie_catalog/{edges,naming}.rs` (carved); `store/src/gc.rs`; Verus `reclaim_kernel` and the areas merged into it, `s3_object_version`; `verification/rtdb/RTDB/Reclaim/**` except `Compaction.lean`; `link/areas/reclaim_kernel/**`; the reclamation TLA family of C.4; `verification/alloy/**`; `verification/residence_trace.py`.
- **Deliverables:** RK S0–S8, S10, S14 (its part); `reclaim::install` and the `Installed` precondition of I10 (X26, NC31, NC44); the edge-supplier traits including `Name.Src` and `trim_bound_src` (X25); the `RootTable` cache-client API that W8 uses for X35; `RootTable::drop_local` dropping plaintext (E-S8's storage half); `RTDBReclaim.tla` with the four former models as configurations; deleting `storage/src/classic_retirement.rs` (E-S7's storage half).
- **Gates:** `cargo test --locked -p rtdb-reclaim`; `-p rtdb-storage ledger`; `-p rtdb-storage io_region`; `-p rtdb-maintenance gc`; `-p rtdb-maintenance edges`; `-p rtdb-store gc`; `lake build RTDB.Reclaim` plus the audit; `run_area.py reclaim_kernel`; differential `-p rtdb-reclaim differential`; TLC `RTDBReclaim.tla` (each negative config fails).
- **Order:** after W1.1. Edge suppliers come later; stubs return `scope x` (an RL-7 over-approximation), which is safe.

#### W4: system time, temporal reference, query refusal, label projection, resolver

- **Lane overlap:** B3 S13 and the lane hunks of S14 and S17 are W8's. **Decision-free:** the kernel yes; refusal wiring waits for U6, tokens and replies for U4, metadata forgetting and the retry outcome for U9, `π_L` for U19.
- **Owns:** `rust/crates/temporal/**`; `types/src/{time,interval_step}.rs`; `rust/crates/tx/**` except `replica*` and `transact/codec.rs` (W2), `transact/{erase_apply,custody_*}.rs` (W7); `rust/crates/query/**` except the carves `scan/heap_key.rs` (W5) and `scan/erase_gate.rs` (W7); `rust/crates/{search,plan,sql,expr,xtql,vector,spatial,text}/**`; `index/src/live.rs`; `index/src/branches/visibility.rs` (`π_L`); `conformance/src/controls.rs`; Verus `{system_time,temporal,ceiling,temporal_admission,interval_intersection,search_member,search_visibility,search_windows,rank_cutoff,idempotency_window,sql_resolution_candidate,apply_before_observe,label_projection,limit_bounds,shared_plans}`; `verification/smt/rank-*.smt2`; `verification/rtdb/RTDB/{Core/History/Time.lean,Core/Temporal/**,Repr/Temporal/**,Trace/Temporal.lean,Read/Visibility.lean,Query/**}`; their link areas; `verification/lean/{History,SystemTime,Ceiling,ExactTemporalCut,Minimality,Trace,BasisTokens,ReadIndexFrontiers,ObservedClockAndRetry}.lean` and the peripheral query models of C.4; `verification/ordered-index/Temporal.lean`; `verification/tla/{ExactTemporalCut*,SystemClock}.tla`; `verification/traces/temporal.tsv`.
- **Deliverables:** B3 S1 (modules), S2–S8, S9 (area entries), S10–S12, S14–S18 (non-lane parts); the tidy carves of `tx/src/transact.rs` and `query/src/scan.rs` (G.2c); `π_L` and G19.4 (X30); `retry-unverifiable` in the resolver (X39); the X43 renames; the clamp test of B4 S12 at W5's request; the `recency_at_cut` test (before B4 S12).
- **Gates:** `cargo test --locked -p rtdb-temporal`; `-p rtdb-tx system_time`; `-p rtdb-tx supplied_time`; `-p rtdb-tx receipts`; `-p rtdb-query scan`; `-p rtdb-query erased_under_view`; `-p rtdb-query recency_at_cut`; `-p rtdb-index visibility`; `-p rtdb-search visibility`; `lake build RTDB.Core.History.Time RTDB.Core.Temporal RTDB.Repr.Temporal RTDB.Read.Visibility` plus the audit; `run_area.py system_time temporal idempotency_window sql_resolution_candidate apply_before_observe label_projection`; the 4,096-trace differential `Trace/Temporal` against `temporal`.
- **Order:** after W1.1, in parallel with W2/W3. W5 and W7 import `Core.Temporal`.

#### W5: representation, compaction, catalog publication

- **Lane overlap:** B4 S9 is W8's. **Decision-free:** the merge/publish kernels yes; pruning below `historyFloor` and E20–E22 wait for U11; the `Publication` record for U22.
- **Owns:** `rust/crates/maintenance/**` except W3's (`gc,edges,retention,artefact,allocation`) and W7's (`eraser.rs`, `key_tables.rs`); `rust/crates/index/**` except `live.rs` and `branches/visibility.rs` (W4), `branches/custody*` (W7), the rest of `branches/**` (W9, Store), `trie_catalog/{edges,naming}.rs` (W3) and `trie_catalog/restore.rs` (W2); `rust/crates/{trie,columnar}/**`; `format/src/data.rs`; `replication/src/driver/catalog_apply.rs` (carve); `server/src/config/**`, `server/tests/{config,edn}.rs`; Verus `{compaction_step,compaction_heap,catalog_publish,page_summary,iid_partition,trie_leaf_merge,trie_leaf_load,tiered_publication,live_iid_contents,live_row_address,replayed_reset}` (the last retired with S10); `verification/rtdb/RTDB/{Repr/** except Repr/Temporal,Reclaim/Compaction.lean}`; their link areas; the compaction Lean, ordered-index and TLA models of C.4.
- **Deliverables:** B4 S1–S8, S10–S18 (S0 is dropped; S9 is W8's), the one `summarize` with ER's position range (X10, replacing E-S4's `format/src/summary.rs`), `catalog::digest` for `σ_cat` (X34), `life_edges` and `job_edges`, the `trie_catalog.rs` and `publication.rs`/`merge.rs` carves (G.2c), the `partition.rs:727` inversion and the reset part of `retirement_intent.rs` at RK S7's request, `DropTable → RetireTable` (W4 owns the op).
- **Gates:** `cargo test --locked -p rtdb-maintenance compact`; `layout`; `refinement`; `-p rtdb-index publish`; `partition`; `retire`; `-p rtdb-trie metadata`; `-p rtdb-query recency_at_cut` (W4's test, run by W5); `-p rtdb-server config`; `lake build RTDB.Repr RTDB.Reclaim.Compaction` plus the audit; `run_area.py` for each owned area; the `lake env lean --run` differential with freshly emitted fixtures.
- **Order:** after W4's `Core.Temporal.Ref` and W3's edge traits.

#### W6: `rtdb-tenure` (fencing, session, install phase, policy, activation kernel, serving lease)

- **Lane overlap:** none. Revision 1 gave W6 `db/src/{journal,serving_authority,placement}.rs`; they are lane files and move to W8 (CM 9, CE 1). **Decision-free:** the kernel and Lean, yes, with `Guard` as a port parameter. `Liveness/Takeover.lean` waits for U3 and U14.
- **Owns:** `rust/crates/tenure/**` (`tenancy`, `session`, `policy`, `activation`, `lease`, `FencedLog`, `TerminalLog`); Verus `{writer_session,takeover_policy,activation}` (the laws of the lane areas `member_probe` and `holder_handoff`, and of `receiver_clock`, are restated here; their files are deleted by W8 and W9); `verification/rtdb/RTDB/{Writer/**,Serve/**,Multi/Activation.lean,Liveness/**}`; their link areas; `verification/tla/{RTDBTakeover,LeaseAdmission,WriterClockLease,PlacedServingAuthority}.tla` (port, then the latter three retire).
- **Deliverables:** WF1, WF2 (with `Permit` folded into `Serve/Lease`, X40), WF3, WF6, WF13, WF14; the `Install` phase and S12 (X26); the port split (X31); `stale_service_bounded`; T/PO/S/A/P/D/L theorems.
- **Gates:** `cargo test --locked -p rtdb-tenure`; `lake build RTDB.Writer RTDB.Serve RTDB.Multi.Activation RTDB.Liveness` plus the audit (S0 import fence, clock fence); `run_area.py writer_session takeover_policy activation`; TLC `RTDBTakeover.tla`.
- **Order:** after W2's `readiness` (LF 4). W2's WF5 and W8's WF9–WF11 call its API.

#### W7: erasure kernel, keys, envelopes

- **Lane overlap:** E-S9, E-S10, E-S11 and the lane parts of E-S8 and E-S12 are W8's. **Decision-free:** the kernel yes; ER-7's form waits for U6, `arm`'s constant for U2 and U7, Kafka frame sealing for U7, `keystore-file` for U8, the receipt forms for U9 and U21.
- **Owns:** `rust/crates/reclaim/src/erase.rs`; `rust/crates/{crypt,keystore-file}/**`; `store/src/erasure.rs`; `maintenance/src/{eraser,key_tables}.rs`; `storage/src/sealing/delivery.rs` (delete), `storage/src/reclaim/erase.rs`; `replication/src/driver/erasure.rs` (carve); `tx/src/transact/{erase_apply,custody_*}.rs` (the latter deleted); `query/src/scan/erase_gate.rs` (carve); `index/src/branches/custody*` (delete); Verus `{erase_kernel,key_state,envelope}` (with `retained_watch_journal`'s AAD half); `verification/rtdb/RTDB/Erase/**`; their link areas; the erasure TLA, ordered-index and Lean models of C.4.
- **Deliverables:** E-S0–E-S7, E-S8 (non-lane part), E-S12 (crypt part), E-S13; the two decisions and ER-7 (X27); `arm` timeliness (X28); receipts as `Op.Receipt` and the disposal plan (X33); the pull kernel `inherited_for`/`fork_domain` (X37); the `crypt` API for Kafka, source-log and crash-log sealing used by W2; ER-1–ER-22, ER-L1–ER-L5. E-S0 lands under `verification/rtdb/RTDB/Erase` (X1); E-S1's `erase_projection.py` and E-S4's `format/src/summary.rs` are not built (X1, X10).
- **Gates:** `cargo test --locked -p rtdb-reclaim erase`; `-p rtdb-crypt`; `-p rtdb-keystore-file`; `-p rtdb-maintenance eraser`; `-p rtdb-store erasure`; `-p rtdb-replication erasure`; `lake build RTDB.Erase` plus the audit; `run_area.py erase_kernel key_state envelope`; differential `-p rtdb-reclaim erase_differential`; TLC `RTDBErase.tla` (NC32 config fails).
- **Order:** after W3's ledger state (RK S2) and W4's `answer` (B3 S10).

#### W8: Codex Multi lane integration (lane `codex/funded-recovery-hosted-integration`)

- **Lane overlap: all of it.** **Decision-free:** no. It depends on U1, U2, U3, U5, U6, U8, U10, U13, U14, U15, U18, U19, U21 and U23.
- **Owns:** `rust/crates/db/**`; `server/src/multi/**`, `server/src/multi.rs`, `server/src/custody_provider.rs`; `rust/crates/{multi,node,lineage}/**`; `rust/crates/flight-sql/**` except `src/v1/store/**`; every LK G.5 call site; `rust/crates/journal-logkeeper/**` **only if U15 is not (a)** (under U15(a) LK W9 owns it and W8 consumes its API); `verification/multi/**`; `verification/rtdb/RTDB/Multi/{Noninterference,Lineage}.lean`; `dev/tla/RTDBRecoveryIdentity*`; the lane Verus areas (`ordered_replay`, `member_probe`, `holder_handoff`, `replay_admission`, `replay_deadline`, `replicated_terminal_disposal`, and the deletion of `retained_watch_ack`).
- **Deliverables:**
  - W8.0 the launch census (files changed after `3cca8b9d65`, re-read of `edd8b6ceb2`).
  - E2 as a forward deletion (WF8), keeping `4c85434948`; E1.
  - LF 12, 13, 16 (lane part); WF9–WF12 over `TerminalLog`, the Install phase and the LK adapter (LA-4, LA-7, LA-9, U15).
  - RK S11 rewritten by X6, X7, X41 (no ERASE `Hold`, no clip at `t_e + D`, `L` for silent sessions); RK S12; RK S13 under X37.
  - B3 S13 and the lane hunks of S14 and S17; B4 S9.
  - E-S8 (node part: re-admission, `withheld` wiring), E-S9, E-S10 (pull, X37), E-S11 (plan receipt, X33), E-S12 (lane part).
  - Re-point `changes_page`/`fresh_history_since` to `fold::changes` (X29); `node` visibility on `π_L` (X30); followers and the `FreshViewCoalescer` on `head_lin` (X31); `node/src/{control,catalog}.rs` on `Op.Attach`/`Op.Detach` (X32); `SnapshotCache` as a `RootTable` client (X35, E36).
  - E9, E14 and E24 move-outs in lane files; deleting `NativeAcknowledgement`, `ForkCustody`, `SurvivorCheckpoint` after the W2/W7 ports; the G15/G16/G18 Lean.
- **Gates:** `cargo test --locked -p rtdb-db --features dst <filter>`; `-p rtdb-server --features multi multi::activation`; `-p rtdb-multi`; `-p rtdb-node --features multi <filter>`; `-p rtdb-flight-sql --features multi changes`; `-p rtdb-journal-logkeeper` (if owned); `lake build RTDB.Multi` plus the audit; `run_area.py` on the lane areas; the `view_cache` trace check (NC40).
- **Order:** last per kernel. Each kernel's switch into Multi is a W8 commit after that kernel's additive phase. The LK adapter wiring waits for LK Phase 2 types; the takeover switch waits for the LK R pin (U14).

#### W9: model retirement, move-outs and documentation

- **Lane overlap:** coordinates W8's deletions in `verification/multi/**`. **Decision-free:** retirement after ports, yes; text follows its U.
- **Owns:** every model marked W9 in the inventory; `verification/{mcrl2,hyperltl,future}/**`; `verification/smt/residence-clock-margin.smt2`; `verification/{README.adoc,PROGRAMME.md,redesign/**}`; `dev/lean/**`, `dev/tla/**` except `RTDBRecoveryIdentity*`; `dev/doc/*.adoc` and `dev/doc/rtdb-multi-writer-driven.md`; the Store adapter move with the Store owner (`rust/crates/store/**` except `src/{gc,erasure}.rs`, `index/src/branches/**` except `visibility.rs` and `custody*`, `flight-sql/src/v1/store/**`); `rust/crates/directory/**` (the `receiver_clock_step.rs` deletion with E19).
- **Deliverables:** delete or move every model whose port has landed, each deletion citing its port commit; park `ShardedOrder` (E38); the doc steps B3 S0, WF0 (docs part), WF15, and the doc halves of RK S14, B4 S18, E-S13; the guarantee texts of A.2 (G3.5, G5.8, G8.5, G9, G11.2, G12, G14.2, G15, G16, G18, G19.4).
- **Gates:** `python3 verification/rtdb/check_retired_names.py` (no deleted model name is referenced); `check_inventory.py`; `lake build RTDB` plus the audit. No Rust test (documentation-only changes are not built, per `AGENTS.md`).
- **Order:** continuous, trailing W2–W8.

### G.2b Boundary step map

Each boundary step, its workstream, and its rewrite. "→ Wk at Wj's request" means the hunk is in a file Wk owns.

| Boundary | Step → workstream (rewrite) |
| --- | --- |
| LF `1-logfold.md` §6 | 1 → W1 (skeleton, `Core`) and W2 (`Recovery`, `Read.Ack`, ports); 2 → W1; 3 → W1; 4 → W2; 5 → W2; 6 → W2 (after RK S7), `trie_catalog/restore.rs` carve; 7 → W2; 8 → W2 (X36, U15); **8b (new) → W2 (intake, X25)**; 9 → W2 (after B4 S6–S8, LF 8b, U22); 10 → W2; 11 → W2 (rewritten by X34: `σ_cat`, no `tx/src/digest.rs`); 12, 13 → **W8**; 14 → W2 (in `tx/src/transact/codec.rs`); 15 → W2 (actions, `Trace.lean`) and W9 (retirements); 16 → W2 (`tx`, `replication`) and **W8** (`db/src/multi/pipeline.rs`) |
| RK `2-reclamation.md` §6 | S0, S1 → W3 (under `verification/rtdb/RTDB/Reclaim`, X1); S2 → W3 (crate from W0's skeleton; `reclaim_projection.py` not built, X1); S3 → W3 (`format/src/{keys,cow_tree}.rs`, `maintenance/src/{allocation,artefact}.rs`, `storage/src/cow_pages.rs`); S4 → W3 (with the install CAS, X26); S5 → W3; S6 → W3, with `index/src/search_manifest.rs` → W5 at W3's request; S7 → W3, with `partition.rs:727` and `retirement_intent.rs` → W5 at W3's request; S8 → W3; S9 → **W2**; S10 → W3 (config key lines by registration); S11 → **W8**, rewritten by X6, X7, X41, X35; S12, S13 → **W8** (S13 under X37); S14 → W3 (fragment, four configurations) and W9 (docs) |
| B3 `3-temporal.md` §6 | S0 → W9; S1 → W1 (lakefile, toolchain **4.35.0**, root) and W4 (modules); S2 → W4; S3 → W4, with the `run.py` temporal block → a W0 case file (`run.py` is not edited); S4 → W4; S5 → W4 (no `run.py --only`); S6, S7 → W4 (S7 in `scan/basis.rs`); S8 → W4; S9 → W1 (tool at `verification/rtdb/link/`, not `verification/link/`) and W4 (entries); S10–S12 → W4; S13 → **W8**; S14 → W4 and **W8** (lane hunks); S15 → W4, with heap-key hunks → W5 and `index/src/branches/**` → W9 at W4's request; S16 → W4; S17 → W4 and **W8** (fork origin selection); S18 → W4 (ports), W9 and W8 (deletions) |
| B4 `4-compaction.md` §6 | S0 → dropped (`run_area.py`, W0); S1–S4 → W5; S5 → W5 (after B3 S15); S6 → W5 (the new `Publication` message is a registration line in W2's proto; deleting `TriesAdded`/`FlushBlock` → W2 at W5's request; after U22); S7 → W5; S8 → W5 (in `driver/catalog_apply.rs`); S9 → **W8**; S10 → W5 (after RK S3); S11 → W5; S12 → W5, with the clamp test → W4 at W5's request; S13–S17 → W5 (S15 after RK S7); S18 → W5 (fragment) and W9 (docs) |
| B5 `5-fencing.md` §6 | WF0 → W9 (MW, TOUR) and **W8** (`allium/{log-processor-lifecycle,rtdb-multi}.allium`); WF1, WF2 → W6; WF3 → W6 (no member line); **WF4, WF5 → W2** (calling W6's API); WF6 → W6; WF7 → Logkeeper repository under U3(a) (LK owner); WF8 → **W8** (forward deletion, U23); WF9–WF12 → **W8** (WF12's `directory` doc → W9); WF13, WF14 → W6; WF15 → W9 and **W8** (`verification/multi`) |
| ER, the retired design's stages | E-S0 → W7 (under `verification/rtdb/RTDB/Erase`; the B3 theorem → W4 at W7's request); E-S1 → W7 (after RK S2; no `erase_projection.py`); E-S2, E-S3 → W7; E-S4 → W7 (`maintenance/src/key_tables.rs`), with `summarize` → W5 (X10), `format/src/{lib,metadata,catalog}.rs` and `replication/src/blocks.rs` → W2 at W7's request; E-S5 → W7 (`tx/src/transact/erase_apply.rs`), with the retry outcome → W4 (X39) and `replication/src/serving*` → W2; E-S6 → **W2** (calling W7's `crypt` API); E-S7 → W7 (`eraser.rs`, `driver/erasure.rs`), with `classic_retirement.rs` → W3; E-S8 → W7 (`scan/erase_gate.rs`, delete `delivery.rs`), W3 (`io_region`, `cache`) and **W8** (`node`, X35); E-S9, E-S10, E-S11 → **W8** (rewritten by X37 and X33); E-S12 → W7 (`crypt`), **W8** (`node`, `server/src/multi`), W9 (`directory`, `receiver_clock`), W3 (`s3` Object Lock); E-S13 → W7 (fragment) and W9 (docs) |

### G.2c Carves and default owners

**Tidy-first carves (phase 1, no behaviour change, by the file's owner).** Each splits out the regions other workstreams edit, and the new files go to their users. They remove most of the cross-owner edits CE 4 counted.

| Hot file (owner) | Carved into → owner |
| --- | --- |
| `replication/src/driver.rs`, 3,208 lines (W2) | `driver/{intake,claim,ack,apply,db_op}.rs` → W2; `driver/catalog_apply.rs` → W5 (B4 S8, S11); `driver/erasure.rs` → W7 (E-S7) |
| `tx/src/transact.rs`, 2,629 lines (W4) | `transact/receipts.rs` → W4; `transact/codec.rs` → W2 (LF 14); `transact/erase_apply.rs` → W7 (E-S5) |
| `query/src/scan.rs`, 7,774 lines (W4) | `scan/{basis,visibility}.rs` → W4; `scan/heap_key.rs` → W5 (B4 S5); `scan/erase_gate.rs` → W7 (E-S8) |
| `fold/src/trie_catalog.rs` (W5) | `trie_catalog/{edges,naming}.rs` → W3 (RK S3, S6); `trie_catalog/restore.rs` → W2 (LF 6) |
| `maintenance/src/{publication,merge}.rs` (W5) | `maintenance/src/allocation.rs` → W3 (RK S3); `maintenance/src/key_tables.rs` → W7 (E-S4) |

**Default owners for paths no list names** (by crate; `OWNERS.tsv` makes them explicit): `affinity`, `auth`, `azure`, `gcs`, `filesystem-observer`, `metrics`, `tls`, `java-date`, `pgwire`, `pg-codec`, `ffi` → W2 (integration of the engine shells; mostly untouched by the wave); `types` other than the files above → W1; `format`, `replication`, `kafka`, `pg-source`, `conformance`, `simulation` → W2; `storage`, `s3`, `config` → W3; `tx`, `query`, `search`, `plan`, `sql`, `expr`, `xtql`, `vector`, `spatial`, `text`, `temporal` → W4; `maintenance`, `index`, `trie`, `columnar` → W5; `tenure` → W6; `crypt`, `keystore-file` → W7; `db`, `multi`, `node`, `lineage`, `flight-sql` → W8; `store`, `directory`, `journal-logkeeper` (unless W8 under U15) → W9 or LK W9; `verification/{results,traces}` other than `temporal.tsv` → W0; `verification/ordered-index/{domain,seek}.rs` → W5.

### G.3 Dependencies and order

**Step-level edges** (each must hold on `origin/main` before the later step's switch commit):

```text
W0.1–0.6 ─► W1.1 ─► every kernel step of W2–W7
carves (G.2c) ─► every step that edits a carved file
RK S2 ─► E-S1                 RK S3 ─► B4 S10            RK S7 ─► LF 6, B4 S15
RK S4 (ledger + install) ─► WF5 and W8's WF10 (X26)
B4 S6–S8 + LF 8b + U22 ─► LF 9 (BlockBoundary deletion)
LF 4 ─► WF3/WF4 ─► WF5        WF3 ─► WF5, WF9–WF11
LF 7 ─► B4 S8 ─► B4 S11 ─► E-S7 ─► WF5 ─► LF 16   (driver family, now in carved files)
B3 S10 ─► E-S8                B3 S11 ─► B4 S12           B3 S14 ─► B3 S15 ─► B4 S5
B4 S6 ─► LF 11 (σ_cat needs catalog::digest)
each kernel's additive phase ─► its W8 switch
U3 decision ─► LK Phase 2 types ─► WF9 adapter wiring;  LK R ─► U14 pin ─► W8 takeover switch, WF13
```

**Phases derived from the edges.**

```text
Phase 0  Joint with LK (before LK Phase 2 types): U3, U15.  Owner: U1, U4, U6, U16, U17, U20, U21; U23 before W8.
Phase 1  W0.1–0.6 │ W1.1 (Entry, kernel.rs) │ carves │ U22 proto fork (W2)
Phase 2  additive, in parallel: W2 (LF 4, 5, 8b kernel, changes, σ_cat kernel) │ W3 (RK S0–S2)
         │ W4 (B3 S1–S9) │ W6 (WF1–WF3)
Phase 3  additive: W5 (B4 S1–S4, S6, S7) │ W7 (E-S0–E-S3) │ W3 (RK S3–S6) │ edge suppliers plug in
Phase 4  default-mode switches in edge order: RK S7 → LF 6; B4 S6–S8 → LF 9; LF 7 → B4 S8 → B4 S11 → E-S7
         → WF5; B3 S10 → E-S8; RK S8–S10; E-S6 (after U7)
Phase 5  W8 Multi switches per kernel (lane); LK adapter after LK Phase 2 types; takeover after the LK R pin
Phase 6  retirements per workstream; W9 model deletions; release gate `verification/run.py`
```

**Critical path.** Two chains, and the second is probably longer:
- RTDB: W0.1–0.6 → W1.1 → RK S2 → RK S3 → RK S7 → LF 6 / LF 9 (after B4 S6–S8) → W2's switch → W8's Multi replay (LF 12).
- Logkeeper: U3 decided → LK Phase 2 types → LK switch S → LK R → U14 pin → W8's takeover switch.

### G.4 Gates summary

| Workstream | Crate tests (through `gate.py`, with features) | Lean | Verus areas | Lane overlap | Decision-free (additive) |
| --- | --- | --- | --- | --- | --- |
| W0 | `rtdb-reclaim deps`; `cargo check` of the skeletons | — | — | none | yes |
| W1 | `rtdb-types kernel` | `RTDB.Core.*`, `RTDB.Log` | — (tool, link inventory) | none | yes |
| W2 | `rtdb-fold`, `rtdb-replication`, `rtdb-kafka`, `rtdb-pg-source` | `RTDB.Recovery`, `RTDB.Read.{Ack,Changes,Fresh}` | `fold`, `replica_admission`, `certified_checkpoint`, `framing_decoders`, `readback_identity`, `retained_change_history`, `codec` | none (LF 12, 13, 16-lane → W8) | yes |
| W3 | `rtdb-reclaim`, `rtdb-storage`, `rtdb-maintenance gc/edges`, `rtdb-store gc` | `RTDB.Reclaim` | `reclaim_kernel` | none (RK S11–S13 → W8) | yes |
| W4 | `rtdb-temporal`, `rtdb-tx`, `rtdb-query`, `rtdb-index visibility`, `rtdb-search` | `RTDB.Core.Temporal`, `…History.Time`, `RTDB.Repr.Temporal`, `RTDB.Read.Visibility` | `system_time`, `temporal`, `idempotency_window`, `sql_resolution_candidate`, `apply_before_observe`, `label_projection`, peripheral | none (B3 S13 → W8) | yes |
| W5 | `rtdb-maintenance`, `rtdb-index`, `rtdb-trie`, `rtdb-query recency_at_cut`, `rtdb-server config` | `RTDB.Repr`, `RTDB.Reclaim.Compaction` | `compaction_step`, `compaction_heap`, `catalog_publish`, `page_summary`, `iid_partition`, `trie_leaf_*` | none (B4 S9 → W8) | yes |
| W6 | `rtdb-tenure` | `RTDB.Writer`, `RTDB.Serve`, `RTDB.Multi.Activation`, `RTDB.Liveness` | `writer_session`, `takeover_policy`, `activation` | none | yes (Liveness after U3, U14) |
| W7 | `rtdb-reclaim erase`, `rtdb-crypt`, `rtdb-keystore-file`, `rtdb-maintenance eraser`, `rtdb-store erasure`, `rtdb-replication erasure` | `RTDB.Erase` | `erase_kernel`, `key_state`, `envelope` | none (E-S9–E-S11 → W8) | yes |
| W8 | `rtdb-db --features dst`, `rtdb-server --features multi`, `rtdb-multi`, `rtdb-node --features multi`, `rtdb-flight-sql --features multi` | `RTDB.Multi.{Noninterference,Lineage}` | lane areas | **all** | **no** |
| W9 | — | `RTDB` (whole) | — | coordinates W8 deletions | yes |

---

## H. Critique resolutions

Every finding of the three critiques, with its resolution. **Fixed** means the design changed. **Owner** means the fix includes an owner decision (section F). **Partly rejected** and **Rejected** give the reason. IDs: **CS** soundness, **CM** minimality, **CE** executability.

### H.1 Soundness (`drafts/critique-soundness.md`)

| # | Sev | Finding | Resolution | Where |
| --- | --- | --- | --- | --- |
| CS S1 | blocking | `δ = w + D` is sampled before the `arm` CAS; a slow CAS lets a lagging server disclose after `δ` | **Fixed + Owner (U7 timeliness (a)).** Monotone re-arm when `m₁ − m₀ > μ`; ER-20 restated as `deadline_monotone_timely`; ER-8 hypothesis (vi); controls NC32 and "slow arm CAS". Option (b) two-phase arm rejected: strictly more mechanism, same check | X28; B.6; C.3; D.5; U7 |
| CS S2 | blocking | The ledger-epoch install of RL-13 is in no session law | **Fixed.** Session phase `Installed`; law S12 `append_after_install`; I10 two-way; NC31, NC44. W6 owns the phase, W3 the CAS, W2 the Kafka shell, W8 the Multi shell | X26; B.7; B.8; C.3; D.5; G.2 |
| CS S3 | important | The U6 restatement drops `withheld`'s `applied < at` and pending-inherited branches; restated ER-7 is false | **Fixed, partly rejected.** Two decisions (`answer` clock-free; `withheld` timed, full ER predicate); ER-7 restated; `gate_ignores_unapplied` is NC33. The ledger-informed `seen` is **rejected**: it would make `answer` depend on ledger state outside `H[..seen]` and break TD4; `withheld` already refuses those reads | X6, X27; B.3; C.3; D.5 |
| CS S4 | important | The G15 noninterference theorem is false for sharing forks; the cross-ledger CAS is undocumented | **Fixed + Owner (U8 forks (a)).** `noninterference_mod_forks` with ER-13c. The suggested explicit cross-ledger port operation is **replaced by a stronger fix**: pull, so no database's writer ever writes another's ledger (NC41) | X37; A.2 G15, G19; C.3; E37 |
| CS S5 | important | Legal holds bypassed through inherited erasure | **Fixed + Owner (U8 holds (a)).** `fork_domain(d)` exposed; the ERASE capability must cover every member | X37; A.2 G19; E32 |
| CS S6 | important | G8.5 backups contradict OD-ER14; independent exports escape G12 | **Fixed + Owner (U8 backups (a), (c) as path; U10).** G8.5 refuses `rtdb/backup-erased{e}` after `δ + P`; G12.1 scope excludes independent exports explicitly | A.2 G8.5, G12; U8, U10 |
| CS S7 | important | The change feed is an uncovered observation surface | **Fixed + Owner (U18).** G5.8 with the basis rule: a page is a read at cut `through` with `seen = head`; D.2 shell row | X29; A.2 G5, G11; D.2; D.5 NC37 |
| CS S8 | important | A different-body retry on a redacted receipt is told "success at `p`" | **Fixed + Owner (U9 (c)).** `rtdb/retry-unverifiable{p}`; NC34 | X39; A.2 G10, G13; C.3 |
| CS S9 | important | "Never silent" is unprovable in default mode; K3 skips `at < cut` | **Fixed + Owner (U10 detection (a)+(b)).** Detection rule over surviving evidence; token above head is `journal-regressed`; open-time refusals and rack diversity or flush bound; K3 window check (NC42) | X36, X38; A.1 A-log; A.2 G9; E35 |
| CS S10 | important | B.9 is stale against Logkeeper's applied decisions (U14(d), U2a(d), U7(c)) | **Fixed + Owner (U3, U15, joint with LK).** B.9 re-checked row by row against LK-D; `replay_from` adopted; timed originals defined as Bijection-authored batches; adapter ownership split; deadline = LK Phase 2 types | B.9 LA-13, LA-17–LA-19, LA-26–LA-28; F |
| CS S11 | important | `3cca8b9d65` adds a plaintext `SnapshotCache` outside every root | **Fixed.** Caches are `RootTable` clients; ER shell obligation (g); D.2 row; NC40; snapshot paragraph updated | X35; A.3; D.2; E36; header |
| CS S12 | minor | `D > Λ + 2ε` ignores drift | **Fixed.** `D > Λ/(1−ρ) + 2ε`, plus `μ > 0`; ER-8 lists A-rate and A-clock | X28; A.1; B.6; U2 |
| CS S13 | minor | The clock-confinement fence cannot be satisfied | **Fixed.** Clock types named; four allowed modules; timed predicates as wrappers in `Erase/Timed` | X42; A.1; C.2 |
| CS S14 | minor | `Pos` and `Time` conflated; `Λ` reused for `lead` | **Fixed.** `t_c`; TH1, TB1, TD2, TS1 restated | X43; B.1; C.3 |
| CS S15 | minor | G4 has no refusal disjunct | **Fixed.** G4 restated (its text is U6's and U11's consequence) | X44; A.2 G4 |
| CS S16 | minor | The RTDB chain digests plaintext | **Fixed.** `digest e` over stored frame bytes | X36; B.1 |
| CS S17 | minor | X5 cites U11(b); X6 says the clip ends at `δ` | **Fixed.** X5 says U11(a); X6 says `withheld` refuses from `δ` and the clip runs at `max(δ, r_x)` | X5, X6 |
| CS S18 | minor | Stale snapshot and model counts | **Fixed.** `3cca8b9d65`, 48 files; `.lean.in` 11/14; `dev/lean` 9 | header; C.4 |

### H.2 Minimality and fit (`drafts/critique-minimality.md`)

| # | Sev | Finding | Resolution | Where |
| --- | --- | --- | --- | --- |
| CM 1 | blocking | The default-mode source log (intake) is missing; E8 deletes its watermark | **Fixed + Owner (U16).** `Batch.intake`, `intake_hw`, three laws, `Name.Src`, `trim_bound_src`; E8 waits for it; G3.5 | X25; A.2 G3; B.1, B.2; C.3; E8; G.2b LF 8b |
| CM 2 | blocking | A disposal receipt cannot be appended after `End` | **Fixed + Owner (U21 (a)+(c)).** Plan receipt before the terminal record; completion from `KeyService`; derived receipt | X33; A.2 G12; C.3 ER-15/16; D.5 NC43 |
| CM 3 | important | D.3 removes kernel proofs on the evidence of area names | **Fixed.** Verdicts by `#[path]` includes: `retained_watch_ack` → `fold`; `native_append_projection` → `framing_decoders`; `retained_watch_journal` split; `retained_watch_publication` → `apply_before_observe`; `sql_resolution_candidate` kernel; `maintenance_class` rewritten; `replay_admission` retired; `retained_control_position` → hosted. W9's move rule: a moved area's included files lie outside every kernel path | X18; D.1; D.3 |
| CM 4 | important | Kafka implements half of `FencedLog`; G5.3, G12.2, G14.2 lack a default-mode primitive | **Fixed + Owner (U12 for G14.2's text), partly rejected.** `FencedLog`/`TerminalLog` split; Kafka `head_lin` by barrier; LOG5-K; `fresh_read_covers`; `Detach` as terminal. The high-water-mark variant is **rejected** (a zombie leader can return a stale mark) | X31, X32; A.2 G5, G14; B.7; C.3; D.5 NC39 |
| CM 5 | important | Default-mode ATTACH/DETACH is unmodelled | **Fixed + Owner (U17 (a)).** `Op.Attach`/`Op.Detach`; `Core.Control`; G16.1–2 in both modes | X32; A.2 G16; B.1; C.1; D.2 |
| CM 6 | important | The `Changes` feed and Store Watch lost their guarantee; the move-out relocates them | **Fixed + Owner (U18 (a)).** G5.8 and `fold::changes`; the Store adapter consumes it | X29; A.2 G5; D.1; E26 |
| CM 7 | important | Label-scoped row visibility deleted implicitly | **Fixed + Owner (U19 (a)).** `π_L` in `ctx`; G19.4; `label_projection` area; `branches/visibility.rs` stays in the engine | X30; A.2 G4, G19; B.3; D.1; E26 |
| CM 8 | important | The merged serving lease contradicts A.3 and CG's proof rule | **Fixed + Owner (U2 amends the proof rule).** A.3 says one lease; `Permit.lean` folded into `Serve/Lease.lean` | X40; A.1; A.3; C.1; U2 |
| CM 9 | important | `db/src/journal.rs` is the Multi journal; W6 edits W2/W3 files | **Fixed.** All of `rtdb-db` → W8; WF4/WF5 → W2; D.2 rows corrected | D.2; G.1; G.2; G.2b |
| CM 10 | important | `σ` costs O(state) and no guarantee forces it | **Fixed + Owner (U20 (b)+(c)).** `σ_cat` plus a Verus `codec` area | X34; B.1; D.1; U20 |
| CM 11 | important | U5's `L = 1 h` shortens default-mode reads from 24 h | **Fixed + Owner (U5 (b)(iii)).** `L` bounds only silent sessions; the status quo is stated correctly | X41; U5 |
| CM 12 | minor | Two receipt notions; two homes for `Hold` | **Fixed.** `Op.Receipt`; B5 OD-WF-5 corrected to X17 | X21, X33; B.1 |
| CM 13 | minor | `Λ = 5 s` has no cost argument | **Fixed + Owner (U2 (d)(ii)).** Per-deployment parameter, default 30 s | X8; U2 |
| CM 14 | minor | Too many TLA models kept; `ShardedOrder` has no kernel counterpart | **Fixed.** Four reclamation models become `RTDBReclaim.tla` configurations; `ShardedOrder` parked | C.4; E38 |
| CM 15 | minor | The fresh-view coalescer and snapshot cache need a D.2 gate | **Fixed.** D.2 row; `fresh_read_covers` trace check; re-key on `(cut, seen-erasure-set)` | X31, X35; D.2 |
| CM 16 | minor | The "18 kernel areas" list omits kept G-bearing areas | **Fixed.** 27 kernel areas, listed | X18; D.3 |

### H.3 Executability (`drafts/critique-executability.md`)

| # | Sev | Finding | Resolution | Where |
| --- | --- | --- | --- | --- |
| CE 1 | blocking | All of `rtdb-db` is Multi code, but W2 and W6 owned parts of it | **Fixed.** `rust/crates/db/**` → W8; D.2 split into default and Multi rows; W6's `rtdb-db` gate removed | D.2; G.1; G.2 W2, W6, W8 |
| CE 2 | blocking | Deliverables were whole boundary step ranges; nothing said G.2 overrides §6 | **Fixed.** G.2 overrides §6; G.2b maps every step and records rewrites (X1 paths, toolchain 4.35.0, dropped scripts) | G intro; G.2b |
| CE 3 | blocking | LK launched with Custody-only guards; LK W9 owns RTDB's `journal-logkeeper` | **Fixed + Owner (U3, U15, joint with LK).** U3 restated against LK-D with a fallback; one owner per file (LK W9 the crate, W8 the call sites); deadline "before LK Phase 2 types" | B.9 LA-13, LA-26, LA-28; F |
| CE 4 | blocking | File ownership is not disjoint; no default owner; no registration-line rule | **Fixed.** `OWNERS.tsv` generated and checked; registration lines; tidy-first carves of the four hot files plus `publication`/`merge`; default owners per crate | G.1; G.2c; W0 |
| CE 5 | important | Verus areas compile files owned by others; controls are find-and-replace strings | **Fixed.** Area owned by the owner of its includes; co-owned controls; `run_area.py --affected` in every Rust gate; lane areas → W8 | G.1; D.3 |
| CE 6 | important | Gates pass vacuously or are refused by the guard | **Fixed.** `gate.py` (guard prefix, zero-test failure, explicit features, reverse-dependency `cargo check`, evidence); no `[skip ci]`; CI job | G.1; W0 |
| CE 7 | important | The phase order contradicts the boundary dependencies | **Fixed.** Step-level edges, phases derived from them; the LK chain named on the critical path | G.3 |
| CE 8 | important | The model inventory is incomplete; deletions of retired code are missing | **Fixed.** Generated inventory with a check; verdicts for the 27 Lean, 4 multi, 9 `dev/lean`, `RTDBDeletion` and 26 TLA modules (inferred ones flagged); Apalache row; D.3 contradictions fixed; E34 code deletions | C.4; D.3; E34 |
| CE 9 | important | `run.py` is a monolith every retirement must edit | **Fixed.** W0 converts it to a case registry; `run.py --only` not built | C.4 Runner; W0 |
| CE 10 | important | The protos belong to the JVM core | **Fixed + Owner (U22 (a)).** Fork into `format/proto/`, W2 | E33; U22 |
| CE 11 | important | Allium specs have no owner | **Fixed.** Co-edit rule plus one consistency owner per spec | G.1 |
| CE 12 | important | Shared Rust kernel types and the crate graph have no owner | **Fixed.** `types/src/kernel.rs` → W1 (with the Lean signature, one commit); DAG in B.0; `cargo metadata` test | B.0; W0, W1 |
| CE 13 | important | No moratorium on the lane; "drift is irrelevant" is wrong; E2 reverts a pin bump | **Fixed + Owner (U23 (a)).** Freeze plus launch census; drift described per commit; E2 is a forward deletion keeping `4c85434948` | header; E2; G.1; U23 |
| CE 14 | important | Toolchains and host not pinned | **Fixed.** G.0 with `tools.env`, probe and host; the missing Lean 4.36.0 is stated | G.0 |
| CE 15 | important | Verus and link feasibility not inventoried | **Fixed.** W1.5 link inventory before D.4's names are fixed; fallback to `Exec` differential | W1 |
| CE 16 | important | Differential fixtures can go stale | **Fixed.** `lake exe rtdb-oracle --emit` plus `git diff --exit-code` in `gate.py` | G.1; W1.6 |
| CE 17 | minor | Stale snapshot and line citations | **Fixed.** `3cca8b9d65`; `renew` at l.803; `.lean.in` counts | header; E1; C.4 |
| CE 18 | minor | Wrong source paths in D.1 | **Fixed.** `framing_decoders`, IID partition, `idempotency_window`, `receiver_clock` paths | D.1 |
| CE 19 | minor | Workspace manifest and `Cargo.lock` handling | **Fixed.** No member lines; one W0 skeleton commit | G.1; W0.6 |
| CE 20 | minor | W9's gate names a nonexistent script; W5's gate run by W4 | **Fixed.** `check_retired_names.py` (W0.8); W5 runs `recency_at_cut` itself, W4 adds the test before B4 S12 | W0, W4, W5, W9 |
| CE 21 | minor | The clock-type fence is undefined | **Fixed** (same as CS S13) | X42; C.2 |
| CE 22 | minor | Model counts | **Fixed** | C.4 |
| CE 23 | minor | The sans-IO rule has no gate | **Fixed.** `cargo clippy … -D clippy::disallowed_methods` in `gate.py` for kernel crates | G.1 |

**Findings rejected outright:** none. **Fixes chosen differently from the critique:** CS S3 (no ledger-informed `seen`), CS S4 (pull instead of a fenced cross-ledger CAS), CM 4 (barrier instead of the high-water mark), CS S1 (option (a) over (b)). **Findings the critiques confirmed as sound and left unchanged:** P1 drain arithmetic, the X15 guard rule (it only refuses), Kafka `prev`/gap handling, RK fresh names, B3's conservative `meets`, the live index's append-only `Erase` events, X4's single reachability relation, deleting the ERASE `Hold`, fence-only safety, history-time hold expiry, the `prev` chain, and Kafka infinite retention with RTDB trimming.

---

## I. What this design does not settle

- **The `lead` default (U4)**, **`L` (U5)** and **`Λ` (U2)** are product parameters. The recommendations are starting values to be measured in qualification (OD-21).
- **G14.2's bound in default mode** (U12) and, if U3 falls back to (b), in Multi: measured, not proved.
- **Coverage of Logkeeper salvage** (G9.4) is measured, not proved (LK OD-8).
- **Models and Verus areas marked *inferred*** in C.4 are confirmed by their owner when W0's inventory lands, before any deletion.
- **Bijection's acceptance of the `f+1` clock premise** for timed originals (LA-19) is LK-D's open RTDB/Bijection follow-up.
- **The ordered index** (`verification/ordered-index`) is treated as a representation under G4. If the owner keeps it as a separate product surface, its Lean ports move from W5 to an eleventh owner. Disjointness is unaffected.
