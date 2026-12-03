# Boundary 1: the log-fold kernel (deterministic indexing, checkpoints, recovery), converged

> **Historical names.** This document predates the EG-W3 cutover.
> `format/src/certified_checkpoint.rs`, `replay_order::admits_checkpoint` and `collect_recovery_file` no longer exist: the block catalog and its checkpoints went in d90bf7cfbc and 8075cc1083, and storage collection is now reachability through `DomainStorage::collect`.
> Passages that name them describe the design as it was planned, not current code; the Verus area `certified_checkpoint` survives over `replication/src/catalog_cut.rs`.

2026-12-02. RTDB snapshot: `79843c049f`, read only through `git show`, `git ls-tree` and `git grep`.
Nothing was built or run.

This document converges three independent drafts of boundary 1:

| Key | Draft | Lens |
| --- | --- | --- |
| **M** | `drafts/1-logfold-minimal.md` (K1–K10, L1–L16, D1–D17, OD-LF1–LF9) | fewest primitives |
| **C** | `drafts/1-logfold-consumer.md` (K1–K11, L1–L13, D1–D21, LF-OD-1–11) | what each consumer observes |
| **P** | `drafts/1-logfold-proof.md` (decide/step/baseFor/rank/readiness/mayAcknowledge, L1–L13, K1–K5, OD-L1–L9) | one Lean theorem plus linked decision functions |

Draft items are cited with their key, for example **M·K6**, **C·LF-OD-3**, **P·OD-L5**.
Where all three agree, the text is adopted without comment. Section 0.4 decides each disagreement (**DEC-LF-n**).
New owner decisions are **OD-LF-n** (section 7). Repository findings are **F-n** (section 0.3).
Every repository claim the decisions rely on was re-checked at `79843c049f`; two draft claims were wrong (F-4, F-17).

Inputs:
- the converged guarantee list `00-guarantees.md` (**G1–G22**, **DEC-n**, **OD-n**, "row n" of its section 6, "GL §n");
- Logkeeper `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/00-guarantees.md` (**LK Gn**, **LK OD-n**), `2-takeover.md` (**LK-T**) and `5-contract.md` (**LK-C**). All three exist now.

Abbreviations follow GL: **SR** `dev/doc/structural-redesign.adoc`, **REC** `dev/doc/rtdb-recovery-properties.md`, **MW** `dev/doc/rtdb-multi-writer-driven.md`, **TOUR** `dev/doc/high-level-tour.adoc`, **DBA** `dev/doc/db.allium`, **VR** `verification/README.adoc`, **PRG** `verification/PROGRAMME.md`, plus **RRD** `rust/crates/replication/README.adoc` and **CR** `verification/multi/lean/CheckpointReplay.lean`.
Rust paths without a prefix are under `rust/crates/`.

---

## 0. Summary

### 0.1 The design in one paragraph

Every consumer of this boundary observes one fact: *the state a node serves at cut `c` of incarnation `d` is `Fold(H_d[..c])`*. Clients see it as answers and tokens (G4, G5), operators as honest readiness and exact restarts (G8), auditors as reproducible re-runs, Bijection as exact successors (G16.3).
Nobody observes images, blocks, packs, listings or the order in which a node rebuilt itself.
So the kernel is a **positioned fold** of the history plus a way to **skip a prefix with an in-band certificate**:
- a **cursor** `(cut, chain)` advanced by one decision function `decide`, which applies exactly the next position, ignores overlap, refuses a gap, and detects a rewritten history through a hash chain carried in every record;
- a **codec** `checkpoint`/`restore`, whose images are named into `H` by an ordinary **`Announce`** record appended after the image is durable;
- one **`install(VerifiedCut)`**, the only way to start from an image. Every recovery path in the repository becomes a constructor of `VerifiedCut` that differs only in its **prefix evidence**: restart, follower, cold reader, backup, salvage, fork, lossless successor.
- four pure gates: `readiness`, `may_acknowledge`, `may_trim` and `may_destroy`, plus `rank`/`bases` to choose among candidates.

The kernel is generic in the state machine (`Machine`): it knows no SQL, tries or receipts.
Kafka and Logkeeper differ only in how the log port produces `H` (section 2.5).
The first-order decision functions are proved in Lean, implemented once in a new sans-IO crate `rtdb-fold`, verified by Verus, and linked to Lean by Logkeeper's generator. `Fold` and the generic replay theorem live in Lean only.

### 0.2 The starting hypotheses, tested

| # | Hypothesis | Verdict (all three drafts agree unless noted) |
| --- | --- | --- |
| H1 | Primitives `apply(state, txn)`, `checkpoint(state) → image`, `restore(image) → state` | **Confirmed, insufficient.** `apply` must be *positioned*: a cursor steps on `(position, entry)`, otherwise neither overlap nor gaps can be handled. An image must be bound to a cut and a history (`Announce`), and a recovery must be bound to a suffix (`VerifiedCut`). `restore ∘ checkpoint` holds up to the representation abstraction `α`, not bytes (DEC-20). |
| H2 | Same log prefix, same state on every node | **Confirmed for logical state, and trivial in Lean** (`Fold` is a function). The real content is three obligations: (i) `Apply`, `decode` and the term filter have no hidden input (F-2 is a live violation); (ii) every physical step preserves `α` (representation boundary, GL P4); (iii) one `Apply` per mode is used (F-6). Byte identity is refuted: blocks cut "at 102,400 rows or 15 minutes" (RRD line 11). OD-LF-5 turns (ii) into a runtime check. |
| H3 | Idempotent replay | **Refuted as stated.** Two increments are two increments (REC line 78 asks for exactly this test). What holds is that *positioned* delivery applies each position once (L4). P's draft added that an overlap must be *checked*, not blindly skipped; this document adopts that through the chain digest (DEC-LF-1). |
| H4 | `restore(checkpoint(fold p))` folded over `s` equals `fold(p ++ s)` | **Confirmed** and already proved for an abstract `applyEvent` (CR `replay_suffix_from_checkpoint`, line 5). The port adds codecs, positions, overlap and the binding of an image to its cut (L3, L8, L9). |
| H5 | Every acknowledged transaction is in every recoverable prefix | **Refuted as stated.** An older retained checkpoint and a checkpoint-only reader at exact cut `c` legitimately serve below an acknowledged position (REC line 68: "A checkpoint-only snapshot serves supported reads at or below its checkpoint"). A G9 successor omits the tail by declaration. The true law is L18: within `F(mode)` and one incarnation, every recovery that reports `Writable` or `Fresh` covers every acknowledged position. G3.1 as converged already speaks of `H_d`, not of served prefixes, so no guarantee text changes (DEC-LF-9). |
| H6 | The journal is an abstract ordered log serving both modes | **Confirmed, with an asymmetry.** In Multi, `H` is Logkeeper's committed sequence (LK G1). In default mode, `H` is *derived*: the term filter `TermFence::admit` (`replication/src/admission_step.rs:113`) projects the raw topic. Fenced and voided raw records become non-batch entries at their offsets. The filter is a pure fold and belongs in the kernel (DEC-LF-12). |
| H7 | Salvage, portable cuts, greatest certified cut, authenticated omissions and DUR-2 reduce to "this image is a certified fold of a prefix of the history" | **Confirmed, with three conjuncts and three residues.** A recovery is valid iff (1) the image is a certified fold of `H[..c]`, (2) the suffix is exactly `H(c..s]` of the same history, (3) the image closure is complete under live keys. Residues: the prefix *evidence* differs by source; the *declaration* of a successor is Multi's (G9.3, G16.4); "greatest" is a loss bound, not safety (L13; LK G11.4). "Authenticated omissions" serve the owned/world surface that row 7 deletes; "shadows" are erased winners inside `Fold` (G11); "original slots" and "recorded readings" are suffix positions and `t_i` (G1.4). OD-LF-10. |

### 0.3 Repository findings (all at `79843c049f` unless stated)

| # | Finding | Evidence | Consequence |
| --- | --- | --- | --- |
| F-1 | **Default mode picks its recovery base by listing the object store.** Production starts with `BlockDiscovery::List`; seven discovery variants exist (`List`, `From`, `FromPublished`, `FromRestored`, `At`, `AtPublished`, `AtErasure`). TOUR line 92: nodes "check the latest transaction written as part of a block in the object store". MW §4.3 C2 states the opposite rule for Multi: "`B(F)` is a function of the committed history alone". | `node/src/resources.rs:504`; `replication/src/blocks.rs:248-292` (`BlockDiscovery`, `latest_stored_block`); MW line 679 | Listing is why `RecoveryDiscovery.tla`, `mcrl2/CheckpointDiscovery.mcrl2`, `lean/CheckpointDiscovery.lean` and Verus `checkpoint_discovery` exist. OD-LF-1. |
| F-2 | **Restore reads the wall clock.** `BlockStore::recover(…, now, …)` passes `now` to `TrieCatalog::load`, which uses it only to stamp `TrieState::Garbage { as_of }` on superseded tries. | `replication/src/blocks.rs:317, 383, 399`; `index/src/trie_catalog.rs:41, 71, 97-131` | `restore` is not a function of the image. The stamp feeds only the XTDB garbage window, which GL OD-7 deletes, so the parameter goes with it (step 6). |
| F-3 | **Default mode checkpoints boundary-first.** "A cut queues the boundary in append order and pauses further resolution until its matching upload is adopted"; records are held behind a pending block and applied out of log order; a restarted writer "walks backward across contiguous older catalogs" and re-appends missing uploads. Multi announces *after* a durable upload and read-back. | RRD lines 42-46, 125; `replication/src/applied_prefix.rs:1-11`; MW line 587 | Two checkpoint protocols for one law. OD-LF-2. |
| F-4 | **Four position guards, two of them with the same name.** `AppliedPrefix`, `replay_progress::applied_update`, `acknowledged::admits_entry` (`next + offset == at && writer_epoch == entry_epoch`) and `replay_order::admits_entry` (`position == next && current_epoch <= entry_epoch`). **Correction to M·F3:** the two epoch rules differ because the roles differ (a writer's own read-back versus a reader). The epoch half is the log port's fence, not the cursor's, so `decide` replaces only the position half. | `db/src/acknowledged.rs:47-49`; `db/src/journal/replay_order.rs:16-25`; `replication/src/applied_prefix.rs` | One `decide` (K3). |
| F-5 | **Default-mode durability is warned, not enforced.** An auto-created topic has replication factor 1. For fewer than 2 replicas the configuration check returns early. `min.insync.replicas < 2` and `unclean.leader.election.enable = true` only warn. `retention.ms = -1` is required only for erasure topics. The engine never trims the replica topic: no `DeleteRecords` anywhere in `rust/crates`. | `kafka/src/lib.rs:220-224` (`ERASURE_TOPIC_CONFIG`), `:237`, `:259`, `:270-272`; `git grep -i delete_records` empty | G3's fault model and G6.3 depend on unchecked broker configuration; an unclean election can rewrite acknowledged offsets undetected. OD-LF-3, OD-LF-4. |
| F-6 | **There is no single `Apply`.** Default mode applies `ResolvedTx` into the live index in the 3,208-line `replication/src/driver.rs`. Multi applies `TransactionRecord` through `TransactState::apply(position, record)` into a `BranchIndex` plus receipts. | `tx/src/transact.rs:2243`; `replication/src/driver.rs` | G4 "either mode" needs two refinement proofs today. OD-LF-6. |
| F-7 | **Portable checkpoints and held projections drop receipts.** `normalize_portable_receipts` drops booked receipts; `project_held_replica` and `decode_held_replica` rewrite replayed frames; MW §4.3 has the reader "project retained receipts and entity histories into the successor". | `tx/src/transact.rs:1128-1135`; `tx/src/replica.rs:36, 51`; MW line 579 | Contradicts G10.5 ("receipts are part of `Fold`, so they survive G8"). OD-LF-11. |
| F-8 | **MW and REC disagree on restore.** MW line 936: "Every recovery produces a **fresh successor stream**". REC "Archive restore and physical replay" (lines 252-265): restore re-uses the sealed journal with a compaction cutoff, and Lean proves the fold unaffected "assuming a compaction notice leaves logical history invariant". | MW line 936; REC lines 252-265; `blocks.rs` `FromRestored`; CR `replayRestored` (line 115) | OD-LF-8 aligns default mode with MW. |
| F-9 | **The Multi backup family has at least eight types and three formats.** `PortableBackup`, `VerifiedBackup`, `InstalledBackup`, `BackupObjectReadback`, `RecoveryBackup`, `SalvagedBackup`, `SalvageSource`, `SalvageEvidence`; `BackupFormat` has three formats. `select_backup` restores candidates inside its ranking loop. | `db/src/multi/backup.rs:38-334`; `db/src/multi/backup/salvage.rs:67-179, 317` | Folds into `VerifiedCut` plus `rank` (row 19). **[Codex]** |
| F-10 | **A lease grant is a safety conjunct of promotion.** `may_promote` requires `holds_grant`; Verus `replica_admission` has the control `promote_without_grant`. | `replication/src/recovery_promotion.rs:9-13`; `verification/verus/replica_admission/area.json:120` | Against GL OD-2. `readiness` has no grant input. |
| F-11 | **DUR-2 carries funding and hosted nouns.** "a contiguous suffix of receiver-resolved effects … Restore preserves original slots, selected effects and recorded readings, with authenticated omissions and shadows where authorized." | SR lines 65-68 | OD-LF-10. |
| F-12 | **`TablesRetired` is a leader-GC record with a wall-clock stamp.** "Published by the leader's trie GC once retired relations are past their retention: every node supersedes each named table's tries … at `as_of_micros`." | `core/src/main/proto/xtdb/log/proto/replica-log.proto:39-43`; `replication/src/driver.rs:2991` | Whether it changes answers decides its kind (OD-LF-14). |
| F-13 | **`FencedTermAdmission.lean` models RTDB's default-mode term fence, not a Logkeeper law.** **Correction to GL §7**, which lists it under "Discard where LK's Lean owns the law". | `verification/verus/replica_admission/README.md:6`; `verification/multi/lean/FencedTermAdmission.lean` | Port it to `RTDB.Log.Kafka` (M and P agree). |
| F-14 | **The Verus-to-Lean link in RTDB is prose; Logkeeper has a generator.** RTDB Lean is not one package: `verification/lean/*.lean` has no lakefile; `verification/multi` is a separate package pinned to `leanprover/lean4:v4.35.0`, while VR line 99 states "Lean 4.36.0" as the local toolchain. Logkeeper pins `v4.35.0`. | `verification/multi/lean-toolchain`; VR lines 99, 148; Logkeeper `verification/lean/lean-toolchain` | One package `RTDB`, same toolchain as the Logkeeper package it imports (DEC-LF-10). |
| F-15 | **Time ties survive in recovery models.** `lean/ReplicaPrefix.lean:29` uses `before.time ≤ after.time`; `tla/PositionNamedRecovery.tla` line 3: "The writer's clock may repeat micros (ties are admitted)". | as cited | Both contradict GL OD-4 (strict). Fixed in the port; the TLA model is retired. |
| F-16 | **Stale references.** VR links Verus areas `survivor_checkpoint`, `journal_custody`, `installed_custodian_retention`, `ordered_recovery_cursor`, `fork_custody`, `installed_adapter`; none exists. `dev/lean/{CheckpointReplay,CheckpointTrim}.lean` and `dev/tla/RTDBRecovery*.tla` duplicate `verification/multi/*`. | `git ls-tree` at the pin | Step 15. Correction to M·D16: only the two recovery files in `dev/lean` belong to this boundary. `dev/lean` also holds `IdempotencyWindow`, `Quorum`, `Recency`, `RepairBoundary` and `Temporal*`, which other boundaries own. |
| F-17 | **`origin/main` has moved seven commits** to `4c85434948` (37 files, +1,569/−144). `edd8b6ceb2` "integrate historical recovery with current RTDB" and `79cf0b7105` "open hosted managed streams through ordered recovery" change `db/src/replay.rs` (+180 lines), `db/src/journal.rs`, `db/src/multi/backup.rs`, `server/src/multi/portable_backup/**` and `journal-logkeeper`. **Correction to C and P**, which said the drift does not touch this boundary. | `git log 79843c049f..origin/main`; `git diff --stat` | The Codex lane is editing this boundary's Multi call sites right now. Every Multi step is a proposal to that lane and must re-read those files at landing time. |

### 0.4 Disagreements between the drafts, and the decisions

**DEC-LF-1. Overlap is ignored, but the tip and the next position are checked against a hash chain (P's goal, simpler mechanism).**
M and C skip any delivery at or below the cut. P skips only if the delivered digest matches a bounded window of applied digests, and treats a delivery below the window as `Regressed`.
A blind skip misses a rewritten offset (F-5: unclean election), so it cannot deliver G1.3 in default mode. MW §4.8 "Detection" already requires "a different record at an applied position raises `rtdb/journal-regressed`" (MW line 1024).
Decision: every record carries `prev = chain(H[..at−1])` in its envelope (OD-LF-4). The cursor keeps one digest `chain = chain(H[..cut])`.
- At `cut + 1`, the record is applied iff `prev = chain`.
- At `cut`, it is skipped iff `link(prev, digest(e)) = chain`.
- Below `cut`, it is ignored without effect.
- Above `cut + 1`, it is a gap.
This needs no window: any page from `from ≤ cut` to `head ≥ cut` contains position `cut` or `cut + 1`, and the chain commits to the whole prefix. So every rewrite of the applied prefix that a page shows is detected (L6). The chain seed is the incarnation identity, so a page from another incarnation is also refused, which replaces M's separate `WrongIncarnation` check.

**DEC-LF-2. Commit strictly in log order; prepare out of order (M, P) rather than keep out-of-order apply with a commutation lemma (C).**
C's `ctl_commutes` lemma justifies overtaking only for control records. `AppliedPrefix`'s own comment says it also exists for records "held behind … an in-flight resolution" (`applied_prefix.rs:5`), which are batches. Once announce-after-durable (OD-LF-2) removes the pending-block hold, nothing needs overtaking. Decode, upload and search deltas remain preparation, so pipelining keeps its benefit.

**DEC-LF-3. Any announced image in the view whose cut is at or above `floor − 1` is an admissible base (M). `base_for(floor)` is the existence witness and last fallback (C, P, MW C2).**
G8.2 promises recovery "from whichever retained checkpoint it starts". C and P narrowed admissibility to `through == floor − 1`.
No consumer observes *which* base a node used, because L12 (`any_base_same_state`) gives equal states. So MW C2 "every reader picks the same base" becomes a lemma, not a requirement.
Policy: `bases` lists admissible announcements, newest cut first, for the shortest replay. The shell tries them in order. A base whose closure was reclaimed refuses `Incomplete`, and the shell falls back. Under the trim rule, `base_for(floor)` is always in the list (L14). This matches LK OD-6, which deletes the replay bookmark: "RTDB reads forward from the floor" (LK `00-guarantees.md` line 729).

**DEC-LF-4. One certificate shape: `Announce { through, root, codec, keys, chain, fold }`.**
M carried the incarnation `d`, C a state digest `sd`, P a separate `closure` digest.
The incarnation is implied by `chain`, whose seed is the incarnation. The closure is implied by `root` if the image manifest names every object by content digest, which is a codec obligation (K5).
`keys` is the key generation already in MW's `Checkpoint` (`format/src/journal.rs:97-104`), needed for `may_destroy`. `fold` is OD-LF-5.

**DEC-LF-5. A logical-state digest in every announcement, checked at install and by followers (C, P), not "trust the producer" (M).**
M's certificate-soundness premise (CS) is the one premise nothing checks. A codec bug or a nondeterministic `Apply` would then install a wrong state silently, which G13 forbids. This is a new mechanism, so it is OD-LF-5.

**DEC-LF-6. The acknowledgement gate `may_acknowledge` is in this kernel (P), with its Lean module under `RTDB.Read` as GL §7 places acknowledgement.**
M and C handed it to "the resolve/ack boundary", which has no draft. L18 (acknowledged positions survive recovery) needs the gate's statement as a premise, and the gate is one comparison of positions. Ownership passes to the read boundary when it converges; the Verus function and its link do not move.

**DEC-LF-7. This boundary owns the coverage predicate, `may_trim`, `may_destroy` and the invariant L19 (M, C). The reclamation boundary composes holds and object reachability on top of it (P).**
The predicate "an admissible base survives" is recovery's definition. Holds are the ledger's.

**DEC-LF-8. Forks and successors inherit `S` whole (M). C's `π_fork`, which drops retry receipts in forks, is rejected.**
G16.3 says a fork "starts at exactly `Fold(H_src[..s])`". The fork's history contains the parent's batches, so a retry of the same key against the fork must return the original outcome. Otherwise the fork would apply the effect twice in its own history, against G10.2. Rejecting C·LF-OD-7 keeps G16.3 unchanged, so it is not an owner decision.

**DEC-LF-9. No change to G3's text (C·LF-OD-11 and P·OD-L9 withdrawn).**
G3.1 says `H_d[p]` exists "in every history any node serves or recovers for `d`". `d` is an incarnation (GL §2), and the clause is about the history, not about a served prefix. L18 is the precise recovery statement.

**DEC-LF-10. Names: crate `rtdb-fold` at `rust/crates/fold` (C, P); Lean package at `verification/rtdb/` (M) with root namespace `RTDB`, pinned to Logkeeper's toolchain `leanprover/lean4:v4.35.0`.**
`verification/lean` would collide with `run.py`'s per-file compilation of today's flat files (P·F7). `verification/RTDB` differs from `verification/rtdb` only by case, which aliases on the default macOS file system. The package must import Logkeeper's Lean, so the two packages must use one toolchain (F-14).

**DEC-LF-11. The recovery trace checker is an executable Lean module (M), and `verification/recovery_trace.py` is retired.**
C kept and extended the Python, and P restated it. The consolidation rule is one Lean hierarchy: a trace check that `#eval`s the kernel definitions cannot drift from them, while a Python re-implementation can. Its six checks (`recovery_trace.py` lines 27-61) become cases of `may_trim`, `bases` and the floor laws.

**DEC-LF-12. `TermFence::admit` and `classify_sequence` move into `rtdb-fold::kafka` (P), not stay in `replication` (C).**
They define `H` in default mode, so they are kernel. The Verus area `replica_admission` is re-pointed, not rewritten.

**DEC-LF-13. A weaker default-mode fault model is a client-visible declaration (P), not a developer flag (C).**
G9 makes loss beyond the fault model visible. A database that runs on a single broker has a smaller `F(default)`, and clients must be able to read it, as they can read a G9 declaration.

**DEC-LF-14. A restore into new storage or a new journal is a successor incarnation (M), not an install into the old stream with notices treated as control (C).**
C's reduction still needs the REC cutoff, because physical notices of the predecessor's log would be replayed against the archived catalog. A successor has no predecessor notices to replay. OD-LF-8.

**DEC-LF-15. `AtErasure` is deleted with GL OD-10, not reinterpreted as an announcement (M).**
Its doc comment names "the installed journal's erasure decision" (`blocks.rs:264-266`), and GL OD-10 deletes the installed-journal mode. After an ERASE, the clean image is an ordinary checkpoint at `c ≥ e`, so L7e applies. Rewriting an existing image (DBA lines 31-38) is replaced by a fresh checkpoint plus the key-destruction guard (OD-LF-10).

**DEC-LF-16. `Machine::apply` is total on a prepared batch and takes the state by value. Fallible, retryable work happens in `prepare` (M's two halt kinds, P's by-value signature).**
M's `Halt::Resource` needed `step` to be atomic, with an undo. P's by-value `apply` discards the state on any error, which is too costly for a retryable memory refusal.
Split: `prepare(&State, &Batch) -> Result<Prepared, Retry>` changes nothing, and `apply(State, Prepared) -> Result<State, Invalid>` fails only deterministically. On `Invalid` the database stops serving (G13.2); every node fails the same way. This is what DEC-LF-2's "prepare out of order, commit in order" needs.

**DEC-LF-17. Recovery sources are Lean constructors of `VerifiedCut` (P); Rust passes one `CandidateSummary` (C).**
Lean has `ofRestart`, `ofSurvivor`, `ofArchive`, `ofFork` and `ofLossless`, each proving the suffix hypothesis from its own evidence. Rust has one summary type checked by `admit`. Evidence acquisition (LK proofs, survivor reads) stays in the shell.

**DEC-LF-18. Target choice and base choice are two functions.**
`rank` chooses the target cut among sources: salvage and backups, greatest verified cut at or above the lineage floor, `Conflict` if a verified candidate disagrees with the highest (P, C).
`bases` chooses a base within one view for a fixed target (DEC-LF-3). M merged them in one `select`. They order by different keys, so one function would hide a bug class (C·C9 `select_first`).

**DEC-LF-19. `Regressed` is inferred only from a linearizable view or a chain mismatch, never from an `Acknowledged` head.**
LK G5: an `Acknowledged` view "is not monotone across observers", and LK-C §2.3(c) allows its head `h' ≤ head`. M's `Regressed ⇔ observed < f.c` would withdraw a healthy cold reader that read from a lagging keeper.

**DEC-LF-20. `RTDBRecoveryIdentity.tla` goes to the Multi boundary (G16), not to Logkeeper (M).**
GL G16 lists its siblings `RTDBRecoveryIdentity`, `RTDBJournalReplacement` and `RTDBPlacedOpen` as G16 properties; incarnation naming is RTDB Multi's.

---

## 1. Guarantees delivered, and assumptions

### 1.1 Consumers

| Consumer | Observes and relies on | G |
| --- | --- | --- |
| SQL / pgwire / Flight / ADBC client | the same answer at a cut on writer, follower, checkpoint-only reader and recovered node; a synchronous ack survives restarts; a token issued before a crash works after it or refuses definitely | G1.1, G3, G4, G5.4, G13 |
| Client with a lost reply | a retry after any lossless recovery returns the original outcome, so receipts are in every image | G10.5 |
| Recovery operator | "ready at `c`" is true; restart from *any* retained checkpoint gives the same state; an incomplete base refuses; a backup restores exactly; progress is visible | G8, G9, G14.2 |
| Platform operator | the replica log is never trimmed past every admissible base; a broker configuration that cannot meet the fault model is refused or declared | G3, G6.3, G7, G9 |
| Auditor | re-running is deterministic; two replicas at one cut agree, and divergence is *detected* | G4, G13 |
| Bijection | a successor or fork starts at exactly the predecessor's fold at a verified cut | G9.2, G16.3 |
| Hosted tenant | waking a parked database is install plus bounded replay | G14, G20.5 |

**Nobody relies on (deleted or demoted):** byte-identical images (row 22); the order in which a node applied control records; a base chosen by listing (F-1); re-uploading historical blocks (F-3); DUR-2's omissions, slots and readings (F-11); per-source restore formats (F-9); MW C2's "same base" (DEC-LF-3, now a lemma).

### 1.2 Delivered (owner: engine kernel unless marked)

| G | Clause this boundary proves | Laws |
| --- | --- | --- |
| **G1.1, G1.2** | a node reporting applied `p` holds `Fold(H[..p])`; refused, fenced, voided, duplicate and non-batch records never change logical state | L1–L4, LOG1–LOG3 |
| **G1.3** | a regression a node observes (a rewritten applied record, or a linearizable head below the cut) stops serving | L6, L16 |
| **G3.1, G3.2** (recovery half) | acknowledged only when durable and applied; every `Writable`/`Fresh` recovery within `F(mode)` covers every acknowledgement | L17, L18 |
| **G4** (replica and recovery half) | followers, cold readers, recovered nodes, successors and fork children hold `Fold(H[..c])`; with the representation boundary's `α` laws, they answer alike | L1, L9, L12, L15 (+ GL P4) |
| **G6.3** | a trim never removes the last admissible base | L14, L19 |
| **G8** (all four clauses) | exact recovery; from any retained checkpoint and supported codec; refuse an incomplete base; honest readiness | L7–L12, L16 |
| **G9.1, G9.2** (engine half) | fail closed; one `install(VerifiedCut)` for both modes; a successor folds nothing above `s` | L9, L13, L20 |
| **G10.5** | receipts are in `S`, so they survive checkpoint, restore and successor | L7 (codec law on `S`), L20 |
| **G12** (image half) | an image of a state after ERASE carries no erased payload; key destruction never strands recovery | L7e, L19 |
| **G13.2** | a failed decode, gap, regression or digest mismatch is a typed refusal that changes no served state | L5, L6, L10 |
| **G14** (enabledness) | `install` never refuses a valid path; a cold reader serves without the writer | L11 (+ TLC) |
| **G16.3** (state half; identity is Multi's) | successor and fork start states | L20 |
| **G17** (state half) | takeover recovery is G8 | L18 with LK G2.1 |

Not delivered here: G2 and `Machine.apply` itself (resolve boundary); `Ref` and `α` (temporal and representation boundaries); G5 admission (read boundary, which consumes `readiness`); holds and object reachability of G6.1 and G7 (reclamation boundary); key destruction timing (G11, G12); G18 and lineage (Multi).

### 1.3 Assumptions (GL §1; nothing new is added to the fault model)

- **A-det.** `apply`, `decode_v`, `restore_v` and the term filter take no clock, randomness, node identity or configuration that is not recorded in `H` or in the image. F-2 is a violation to remove; L11 is the check.
- **A-log(Multi).** LK G1 (one history), G2.1 (`seal` returns a head covering every acknowledged append), G3, G5 (linearizable `head`; `read` returns committed records only), G6 (monotone floor, trim drops records only), G10 (no fork) and G11 (survivor cuts are prefixes). These are imported as Lean facts from the Logkeeper package, not restated.
- **A-log(default).** Within `F(default)` the raw topic is append-only and offsets are never rewritten. OD-LF-3 makes the broker configuration that implies this a checked fact. The term filter then defines `H`.
- **A-obj.** Create-once puts; a completed object reads back whole; listings may be stale.
- **A-keys.** Decode needs the image's live key generation; a destroyed generation makes decode fail closed.
- **A-crypto, as a Lean premise.** The digest and the chain `link` are injective on the values actually produced (`DigestInjective`). It is a hypothesis of each theorem that needs it, never an axiom.
- **Producer honesty (WH).** An `Announce` is appended only from a `capture` of the writer's own cursor (`capture_at_cursor`, Verus). This is A-node (no Byzantine compute) applied to one action. OD-LF-5 turns its codec half into a check.
- **Codec premise (CP).** For each supported pair `v ≤ v'`: `restore_{v'}(checkpoint_v(f)) = ok f'` with `α f' = α f`. It is a structure field in Lean, Verus-proved for the framing decoders, and covered by differential tests for the rest.

No safety law here uses A-clock or A-sync.

---

## 2. The minimal kernel

### 2.1 Objects

```text
Pos      := ℕ                                  -- 0 = empty prefix; records at 1, 2, …
Inc      := opaque                             -- Multi: LK StreamId = H(genesis); default: (topic id, replica epoch)
Entry    := batch (b : Batch)                  -- anything that can change a Ref answer (incl. floor advances, G6.2)
          | announce (a : Announce)
          | foreign (k : ForeignKind)          -- lease, hold, key, representation notices: stepped by other folds
Framed   := { at : Pos, prev : Digest, entry : Entry }          -- envelope; prev = chain(H[..at-1])
chain    : Inc → List Entry → Digest           -- chain d [] = seed d; chain d (h ++ [e]) = link (chain d h) (digest e)
Cursor   := { cut : Pos, chain : Digest }
Folded S := { cur : Cursor, s : S }            -- S: logical state incl. receipts, erase effects, retention floor
Announce := { through : Pos, root : Digest, codec : Version, keys : KeyGen, chain : Digest, fold : Digest }
Image    := bytes with header { through, chain, codec, keys }; closure named by content digest under root
```

`S` is GL's logical state (`Fold = foldl Apply`). Non-batch entries never change `S` (L2). They are handed at their position to the fold that owns them: the ledger (reclamation), the writer (Multi takeover) or the representation catalog. All folds therefore step at the same cut (L2b).

Classification of today's records, a total function per mode (K2):
- **Default mode:** `ResolvedTx` → `batch`. `BlockUploaded` → `announce`. `TriesAdded`, `TriesDeleted`, `ArtefactsAdded`, `ArtefactsRemoved` and `NoOp` → `foreign` (representation). `BlockBoundary` is deleted by OD-LF-2. `OversizedMessage` is resolved by the port to the message it wraps. `TablesRetired` → OD-LF-14. Fenced and voided raw records → `foreign` (inert) at their offsets.
- **Multi** (`format/src/journal.rs`): `Tx` → `batch`. `Checkpoint` → `announce`. `Lease`, `WriterRelease` and `HoldingRelease` → `foreign` (writer). `Hold`, `Unhold`, `Pin`, `Unpin` and `StoreHold` → `foreign` (ledger). A retention-floor advance → `batch` (G6.2). Key records → `foreign` (keys). `Settle` and `Refuse` → batches of Bijection's schema once row 5 lands. `RankedCatalog` → `foreign` (representation). The record set is **[Codex]**.

### 2.2 Primitives (exact signatures)

Lean is the reference. Rust is `rtdb-fold` (section 4).

| # | Lean | Rust (`rtdb-fold`) | Meaning |
| --- | --- | --- | --- |
| K1 | `class Machine (S B) where init : S; apply : S → B → S` | `trait Machine { type Batch; type Prepared; fn prepare(&self, b: &Self::Batch) -> Result<Self::Prepared, Retry>; fn apply(self, at: Pos, p: Self::Prepared) -> Result<Self, Invalid>; }` | Total in Lean. In Rust, `prepare` is retryable and changes nothing; `apply` fails only deterministically, and the database then stops (DEC-LF-16). Implemented by `tx` and the indexer, not by this crate. |
| K2 | `kind : Entry → Kind` | `fn kind(e: &EntryHeader) -> Kind` | Total, per mode, as in 2.1. |
| K3 | `decide (k : Cursor) (at : Pos) (prev self : Digest) : Decision` | `fn decide(cut: Pos, chain: Digest, at: Pos, prev: Digest, this: Digest) -> Decision` | `at = cut+1`: `apply` iff `prev = chain`, else `regressed`. `at = cut`: `skip` iff `link prev self = chain`, else `regressed`. `at < cut`: `skip`. `at > cut+1`: `gap`. Requires `at ≥ 1`, which the port's type enforces. |
| K4 | `step (f : Folded S) (r : Framed) : Except Refusal (Folded S)` | `fn step<M: Machine>(f: Folded<M>, r: Framed<M::Prepared>) -> Result<(Folded<M>, Stepped), Refusal>` (by value) | `apply` ⇒ `cut+1`, `chain := link prev (digest e)`, and `S` changes only for `batch`. `skip` ⇒ unchanged. `gap`/`regressed` ⇒ refusal. Besides `restore`, this is the only constructor of a non-initial `Folded`. |
| K5 | `structure Codec where checkpoint : Version → Folded S → Image; restore : Image → Except Refusal (Folded S); root : Image → Digest; roundtrip; upgrade` | `trait Codec` (one impl per image family) | `restore` has **no clock parameter** (F-2). It refuses an unsupported version, a corrupt image, an incomplete closure or destroyed keys. |
| K6 | `capture (f : Folded S) : Capture` | `fn capture(c: &Cursor) -> Capture` | `{ through := cut, chain }`: the only way to name an image's cut (WH). |
| K7 | `admit (c : CandidateSummary) : Except Refusal CutPlan` | `fn admit(c: &CandidateSummary) -> Result<CutPlan, Refusal>` | the `VerifiedCut` guard (2.3). |
| K8 | `install (v : VerifiedCut) : Except Refusal (Folded S)` | shell loop: `restore`, then `step` over the suffix | `install v = foldM step (restore v.img) v.suffix`. |
| K9 | `bases (floor head : Pos) (anns : List (Pos × Announce)) : List (Pos × Announce)` and `baseFor floor anns` | `fn bases(floor, head, anns: &[(Pos, AnnounceHeader)]) -> Vec<usize>` | admissible = `ann.through + 1 ≥ floor ∧ ann.through < annPos ≤ head`; sorted by `through` descending (DEC-LF-3). `baseFor` = the first `annPos ≥ floor` with `through = floor − 1`. |
| K10 | `rank (lineageFloor : Pos) (cs : List Candidate) : Except Conflict (List Nat)` | `fn rank(lineage_floor: Pos, cs: &[Candidate]) -> Result<Vec<usize>, Conflict>` | candidates `verified ∧ cut ≥ lineageFloor`, by `cut` descending. `Conflict` iff some verified candidate has `¬agrees_with_highest`; the shell computes that bit with LK `HistoryArchive::agrees_with` (the kernel never sees signatures, MW §4.11). |
| K11 | `readiness (cut : Pos) (o : Observation) (role : Role) : Readiness` | `fn readiness(cut, head, linearizable: bool, sealed_mine: Option<Pos>, target: Pos, writer: bool) -> Readiness` | `regressed` iff `linearizable ∧ head < cut` (DEC-LF-19). `writable cut` iff `writer ∧ sealed_mine = some cut`: LK `seal` returned `cut` and `View.mine`, or in Kafka the node's own claim was read back at `cut`. `fresh cut` iff `linearizable ∧ cut = head`. `replaying cut target` iff `cut < target`. Otherwise `atCut cut`. **No grant input** (F-10, GL OD-2). |
| K12 | `mayAcknowledge (at durable applied : Pos) (readback : Bool) : Bool` | `fn may_acknowledge(at, durable_through, applied_through, readback_matches) -> bool` | `at ≤ durable ∧ at ≤ applied ∧ readback`. Port of `compose/NativeAcknowledgement.lean` (DEC-LF-6). |
| K13 | `mayTrim (d : Inc) (t floor head : Pos) (bases : List Base) : Bool` and `mayDestroy (g : KeyGen) (lastPos : Pos) (floor : Pos) (bases : List Base) : Bool` | `fn may_trim(..) -> bool`, `fn may_destroy(..) -> bool` | `mayTrim`: `t ≤ head`, and some base of incarnation `d` (chain seed `d`) has `through ≥ t` with its closure held (the ledger supplies "held"). A fork's inherited base has another seed and authorizes nothing (REC line 47). `mayDestroy`: `lastPos g < floor` (no retained frame under `g`), and some admissible base has `keys ≠ g`. The reclamation boundary adds holds on top. |
| K14 | `genesis (pred : Announce) (img : Image) (d' : Inc) : Folded S` | `fn genesis(..)` | A successor's or fork's first entry installs `restore img` under the new seed `d'`. Positions restart at 1; the predecessor cut is recorded in Multi's lineage (G16.4). |

Of these, K3, K6, K7, K9–K13 and the cut arithmetic of K4 are small total functions over integers and digests, the shape Verus and the link generator handle.
K1 and K5 are interfaces with one instance per mode and image family; they are verified elsewhere (GL P3/P4) and covered here by the codec law, the fold digest and the differential tests.

### 2.3 The verified cut

```text
CandidateSummary := { evidence_ok : Bool,                     -- the port verified the evidence (below)
                      evidence_lo evidence_hi : Pos,          -- positions the evidence vouches for
                      ann_pos : Pos, ann : Announce,
                      img_root : Digest, img_through : Pos, img_chain : Digest, img_codec : Version,
                      decoded_fold : Option Digest,           -- δ of the restored state (OD-LF-5)
                      target : Pos, suffix_first suffix_last : Pos }
```

`admit` succeeds iff all of the following hold; each failure is a distinct typed refusal:
1. `evidence_ok`, else `Unverified`.
2. `ann.through < ann_pos ≤ evidence_hi`, else `Unannounced`.
3. `img_root = ann.root`, else `RootMismatch`. `ann.codec ∈ Supported`, else `CodecUnsupported`.
4. `img_through = ann.through ∧ img_chain = ann.chain`, else `HeaderMismatch`.
5. `decoded_fold = some ann.fold`, else `FoldMismatch` (OD-LF-5).
6. `ann.through ≤ target ≤ evidence_hi`, else `Regressed`. The suffix is empty iff `target = ann.through`; otherwise `suffix_first = ann.through + 1 ≥ evidence_lo` (else `Trimmed`) and `suffix_last = target`.

The chain check of the first suffix record (`prev = ann.chain`, K3) then binds image, announcement and suffix to one history with no further rule.

**Evidence** by source. Each is a Lean constructor of `VerifiedCut` proving `suffix = H_src(through..target]` (DEC-LF-17):

| Constructor | Evidence | Today |
| --- | --- | --- |
| `ofRestart` | Multi: LK `head(Linearizable)` view plus `read` pages (LK G5). Default: the admitted replica log through the node's claim read-back or the high-water mark. | `db/src/replay.rs` `ReplayBase`; `BlockStore::recover` |
| `ofSurvivor` | LK G11 certificate `S_k` plus `salvage_read` | `SalvagedBackup::collect` (R1–R5) |
| `ofArchive` | Multi: LK G10 signed archive under the source anchor. Default: an exported `(announce, image, suffix)` whose chain matches the announcement. | `PortableBackup`, `checkpoint_admin.rs`, `node/src/node/default_restore.rs` |
| `ofFork (src, s)` | the source's verified view at `s` | fork creation |
| `ofLossless` | the predecessor's `seal` head (LK G2.1) | MW §4.8 step 6 |

### 2.4 Shell (I/O only; no branch on positions, epochs or digests except through a kernel call)

**Recover.** List candidates: journal floor and head, survivors, archives, plus a listing or directory hint. Fetch announcements and suffix pages. Call `rank` (multi-source) or `bases` (one view), and for each candidate in order: fetch the image and closure, `restore`, `admit`, then `step` through the suffix. Then `step` the live tail and report `readiness`.

**Checkpoint.** `capture` at the cursor; build from a persistent snapshot; upload; read back; append `Announce` through the normal append path; then, separately, `may_trim`.

**Grep gate** (step 7): `admits_entry`, `completes_snapshot_replay`, `completed_prefix`, `may_promote`, `publish_installed_prefix`, `missing_replay_offset` and `latest_stored_block` may appear only inside `rust/crates/fold`.

### 2.5 The log port and its two instances

| | Multi on Logkeeper (LK-C §2.2) | Default mode on Kafka |
| --- | --- | --- |
| `H` | LK committed records; every RTDB record is one LK record (links take no LSN) | `committed(raw)`: the `TermFence` fold over `(offset, raw)`; fenced and voided records become `foreign` at their offsets (LOG1–LOG3) |
| Position | LK `Lsn` | `ReplicaPosition::from_epoch_offset(epoch, offset)` (`verification/lean/MessagePosition.lean`) |
| View | `head(s, Linearizable \| Acknowledged) → View { head, floor, epoch, mine, … }` | high-water mark (linearizable) and log-start offset (floor) |
| Writable head | `seal(s, e) → h` covers every acknowledged append (LK G2.1) | position of the node's own claim record read back as `Apply` (`driver.rs:1464`) |
| Trim | `trim(s, e, through)` under `may_trim` (LK G6) | `DeleteRecords(t + 1)` under `may_trim` (OD-LF-3) |
| Regression | impossible under LK G1; the chain check is a fail-closed assertion (MW line 1024) | detected by the chain check (OD-LF-4) |

Writer fencing is the port's job (GL OD-1). The kernel sees committed entries only.

### 2.6 Delete, merge, move (this boundary)

**[Codex]** marks rows in the lane `codex/funded-recovery-hosted-integration` (`server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage, settlement). Because "recovery" is named, every row that changes a Multi recovery call path is **[Codex]** even outside those directories. Those rows are proposals to the lane.

| # | Mechanism (where) | Verdict | Destination / reason |
| --- | --- | --- | --- |
| R1 | Listing discovery: `BlockDiscovery::{List, From}`, `latest_stored_block`, `checkpoint_discovery::newer_checkpoint` (`blocks.rs:248-292`) | **Delete as evidence**; a listing is only a fetch hint (OD-LF-1) | K9 `bases` |
| R2 | `BlockDiscovery::{FromPublished, AtPublished}`, directory `PublishedCheckpoint` as an authority | **Fold**: a directory pointer is a cache of in-band evidence (OD-LF-1) | `ofRestart` |
| R3 | `BlockDiscovery::At(b)` | **Fold**: `install` with an empty suffix; readiness `atCut` | K8 |
| R4 | `BlockDiscovery::FromRestored { compaction_cutoff }`, CR `replayRestored`, REC "Archive restore and physical replay" | **Delete** (OD-LF-8) | successor `genesis` |
| R5 | `BlockDiscovery::AtErasure`; Default erasure rewrite of checkpoint files (DBA lines 31-38) | **Delete** with GL OD-10; replace the rewrite with a fresh checkpoint plus `may_destroy` (OD-LF-10) | L7e, L19 |
| R6 | Boundary-first block cut, `BlockBoundary`, held records, `PendingBlock` hand-over, deferred boundaries, `AppliedPrefix` (RRD line 125; `applied_prefix.rs`) | **Delete** (OD-LF-2) | announce-after-durable; in-order commit |
| R7 | Historical upload repair walk-back (RRD lines 41-46) | **Delete** (OD-LF-2) | nothing to repair: an image is durable before it is announced |
| R8 | Position guards (F-4): `replay_progress::applied_update`, `catalog_cut::{completed_prefix, completes_snapshot_replay}`, `acknowledged::admits_entry` (position half), `replay_order::{admits_entry, admits_checkpoint, after_page}`, `replay_floor::missing_replay_offset`, `recovery_promotion::{may_promote, publish_installed_prefix}` | **Merge** into K3, K4, K9, K11. The epoch halves stay in the port. | `rtdb-fold`. The `db/src/journal/*` and `db/src/acknowledged.rs` sites are **[Codex]**. |
| R9 | `holds_grant` in `may_promote` (F-10) | **Move** to lease policy (GL OD-2) | K11 has no grant input |
| R10 | `now` in `BlockStore::{recover, restore, empty_snapshot_base}` and `TrieCatalog::load` (F-2) | **Delete** with GL OD-7 | A-det |
| R11 | Default repair and reset: `replication/src/repair.rs` (897 lines), `repair_decision.rs`, `checkpoint_admin.rs` (769 lines), `sql_survivor*.rs`, `snapshot_replay.rs` erasure sources | **Fold** into `ofArchive`/`ofRestart` plus `install` (OD-LF-12); checkpoint pins become ledger holds | one path |
| R12 | `node/src/node/default_restore.rs` | **Fold** into `ofArchive` | **[Codex]** (`node`) |
| R13 | `replication/src/fact_history.rs`, `table_replay.rs` owned-relation replacement | **Delete** with row 7 | — |
| R14 | Held projections: `tx/src/replica.rs` `project_held_replica`, `decode_held_replica`; `tx/src/replica/worlds.rs`; `RecoveredPartition::apply_held_transaction`, `BlockStore::recover_held`; `normalize_portable_receipts`; MW line 579 projection | **Delete** (OD-LF-11, row 7) | receipts are in `S` |
| R15 | `TransactState` codec family (`encode_checkpoint*`, `encode_*portable*`, `decode_*`, `restore_*`, `tx/src/transact.rs` around 1080–1320) | **Merge** into one `Codec` instance | `tx`; callers are **[Codex]** |
| R16 | Multi backup family (F-9), three `BackupFormat`s, `SalvageEvidence`, `InstallationSource`, `select_backup` | **Merge** into `VerifiedCut` constructors, `rank` and one archive format (row 19). The keeper id becomes provenance in the G18 attestation. | **[Codex]** |
| R17 | `Checkpoint { restore, recovery_operation }` | **Fold**: `restore: true` becomes the successor's `genesis`; `recovery_operation` becomes a ledger hold (`format/src/journal.rs:102-108` already derives a `Hold`) | **[Codex]** for the record set |
| R18 | Recovery orchestration in `server/src/multi/activation/recovery.rs` (2,123 lines): grant windows, drains, residence, budgets | **Shrink** to the shell of 2.4 plus the G9 declaration; grant and residence policy moves to the hosted layer (G17, G20) | **[Codex]** |
| R19 | `LossPolicy::{Lossless, AcceptUnknownTail}` | **Keep** as the G9 declaration input; the kernel sees only the target cut | **[Codex]** |
| R20 | `GuardedAppend`, `AppendTimestampSource` in the log port (`storage/src/log/mod.rs`) | **Move** with the Timed Store (row 5) | Bijection |
| R21 | `replication/src/crash_log.rs` (XTDB `CrashLogger` parity) | **Move** to shell diagnostics | `replication` |
| R22 | Replay budgets (131,072 / 196,608 / 262,144 records; MW §4.3) | **Param** (GL OD-21) | when to checkpoint is liveness |
| R23 | Physical notices in the log (`TriesAdded`, `TriesDeleted`, `Artefacts*`, `NoOp`) | **Keep** as `foreign` entries of the representation fold | one ordered channel is simpler than a second ledger |

---

## 3. Core laws, Lean structure, and existing models

### 3.1 Notation

`h : List Entry` is `H_d`; position `p` is `h[p-1]`; `h.take c` is `H[..c]`; `seg h i j` is the framed list `[(p, chain d (h.take (p-1)), h[p-1]) | i ≤ p ≤ j]`.
`fold h := h.foldl applyEntry init`, where `applyEntry s (.batch b) = apply s b` and `applyEntry s _ = s`.
`Agrees h f :⇔ f.cur.cut ≤ h.length ∧ f.cur.chain = chain d (h.take f.cur.cut) ∧ f.s = fold (h.take f.cur.cut)`.
`Certified h ann img :⇔ ∃ a, ann.through < a ≤ h.length ∧ h[a-1] = .announce ann ∧ root img = ann.root`.

### 3.2 Laws (each is one Lean theorem; the name is the theorem name)

**Fold (`RTDB.Core.Fold`): A-det only.**
- **L1 `fold_append`**: `fold (p ++ q) = q.foldl applyEntry (fold p)`; and `fold_congr`, the link target of the cross-node differential test.
- **L2 `control_invariance`**: `fold h = fold (h.filter Entry.isBatch)`. Generalizes CR `restored_replay_preserves_transaction_history` (line 130) without a cutoff.
- **L2b `product_fold`**: for machines `M₁, M₂` stepping the same entries, `fold_{M₁×M₂} h = (fold_{M₁} h, fold_{M₂} h)`. The ledger, writer and representation folds compose here.

**Cursor (`RTDB.Recovery.Cursor`).**
- **L3 `step_exact`**: `Agrees h f → r ∈ seg h 1 h.length → step f r = .ok f' → Agrees h f'`.
- **L4 `replay_exact`**: for any finite delivery list `δ` of elements of `seg h 1 n`, in any order and with duplicates: if `foldM step f δ = .ok f'` and `Agrees h f`, then `Agrees h f'`. If `δ` contains the ascending run `seg h (f.cut+1) n`, then `f'.cut = n`. No position is applied twice. Generalizes CR `cursor_replay_covers_exact_segment` (line 25) and `certified_checkpoint_with_retried_delivery` (line 38).
- **L5 `gap_refused`**: `f.cut + 1 < r.at → step f r = .error (.gap f.cut r.at)`. Corollary `no_progress_on_error`: on any refusal the caller holds no new `Folded` (G13.2).
- **L6 `rewrite_detected`** (G1.3): with `DigestInjective`, if `h'.take f.cut ≠ h.take f.cut`, `Agrees h f`, and `r ∈ seg h' f.cut (f.cut+1)`, then `step f r = .error .regressed`. Corollary: every page of `h'` that spans `[from, head]` with `from ≤ f.cut ≤ head` is refused at its first element at or above `f.cut`.

**Images (`RTDB.Recovery.Image`).**
- **L7 `codec_roundtrip`** (a `Codec` field, premise CP): `∀ v ∈ Supported, restore (checkpoint v f) = .ok f`, up to `α` for representations. Equality is on `Folded`, so it includes cut, chain, receipts and erase effects (G10.5, G11). **`codec_window`**: `restore` of any version outside `Supported` is `.error .codecUnsupported`.
- **L7e `erased_absent`** (interface law; `Mentions` is the erasure boundary's byte relation): if an ERASE of scope `E` is in `h.take f.cut`, then `¬ Mentions (checkpoint v f) x` for every payload `x` of `E`.
- **L8 `certified_restore`**: `WH h → DigestInjective → Certified h ann img → restore img = .ok f → Agrees h f ∧ f.cut = ann.through`. With OD-LF-5, `WH` weakens to "`ann.fold = δ (fold (h.take ann.through))`" plus `δ` injective on reachable states, so a mis-decoding codec is refused (`FoldMismatch`) rather than trusted.

**Install (`RTDB.Recovery.Install`).**
- **Structure `VerifiedCut`** carries the ghost source history `src`, `hcert : Certified src ann img` and `hsuf : suffix = seg src (ann.through+1) target`, with `target ≤ src.length`.
- **L9 `install_exact`**: `install v = .ok f → Agrees v.src f ∧ f.cut = v.target`. The proof is L8 then L4.
- **L10 `install_refuses_cleanly`**: each failed `admit` clause gives its refusal; no `Folded` is produced.
- **L11 `install_complete`** (G14 enabledness): if `Certified src ann img`, the image and closure are readable under live keys, `ann.codec ∈ Supported` and the suffix is `seg src (ann.through+1) target`, then `∃ f, install v = .ok f`.
- **L12 `any_base_same_state`** (G8.2): two `VerifiedCut`s with the same `src` and `target` install equal `Folded`, whatever their announcement, source or codec version.

**Selection (`RTDB.Recovery.Select`).**
- **L13 `rank_sound_greatest`**: `rank lf cs = .ok o` lists exactly the candidates with `verified ∧ cut ≥ lf`, by `cut` descending. With the shell rule **`first_installed_is_greatest`**, the installed cut is the greatest installable verified cut at or above the floor. **`rank_conflict_iff`**: `.error` iff some verified candidate has `¬agrees_with_highest`. Under LK G10/G11.3, `rank_never_conflicts_without_fork`. Safety (L9) never uses maximality (LK G11.4).
- **L14 `bases_admissible` and `base_for_total`**: every element of `bases floor head anns` satisfies `admit`'s clauses 2 and 6 for `target = head`; and if `TrimRule h floor` holds (a base of this incarnation with `through ≥ floor − 1` is retained, MW C1), then `baseFor floor anns ∈ bases floor head anns`.
- **L15 `selection_is_function`**: `rank` and `bases` are functions of their inputs, so two nodes with the same inputs choose alike. This replaces the HyperLTL `CheckpointRecovery` hyperproperty.

**Gates (`RTDB.Recovery.Readiness`, `RTDB.Read.Ack`).**
- **L16 `readiness_honest`** (G8.4, G1.3): `readiness … = .writable c → c = sealed_mine ∧ writer`; `.fresh c → linearizable ∧ c = head`; `.regressed ↔ linearizable ∧ head < cut`. With `Agrees h f`, the served state at `c` is `fold (h.take c)`. Replaces `CR.activateFromImage` (line 74), Verus `recovered_writer_activation` and `catalog_cut`.
- **L17 `ack_gate`**: `mayAcknowledge at d a m ↔ at ≤ d ∧ at ≤ a ∧ m`. Port of `NativeAcknowledgement`.
- **L18 `ack_in_every_recovery`** (G3.1 composition; H5): let committed histories `C t` grow within `F` (`t ≤ t' → C t <+: C t'`). If `ack p` was sent at `t` under `mayAcknowledge`, and a recovery at `t' ≥ t` installs `ofRestart` or `ofLossless` through a head `h` from a linearizable view or a seal, then `p ≤ h`, and `readiness ∈ {writable, fresh}` implies the served state contains `H[p]`. A G9 successor is outside the premise: its declaration reports `unknown` (G9.3, Multi). The example `checkpoint_only_reader_may_lag` shows that `atCut c` with `c < p` is reachable and honest.

**Retention coupling (`RTDB.Recovery.Cover`).**
- **L19 `always_recoverable`** (G6.3, G8 × G12): over any interleaving of `append`, `announce`, `trim` (guarded by `mayTrim`), `destroy` (guarded by `mayDestroy`) and `fork`, the invariant "the floor is 1, or some retained base of this incarnation is admissible, readable and not under a destroyed key generation" holds. Ports `trimmed_prefix_has_durable_same_stream_checkpoint` (`multi/lean/CheckpointTrim.lean`) and adds keys and forks. The reclamation boundary extends the action set with holds and object reclamation.

**Successor (`RTDB.Recovery.Successor`).**
- **L20 `successor_exact`** (G9.2, G16.3 state half): if `Certified h_pred ann img` with `ann.through = s` and `h_succ = genesis(ann, img) :: rest`, then for every `k ≥ 1`, `fold_succ (h_succ.take k)` equals `fold (h_pred.take s ++ (rest.take (k−1)))` on `S`, receipts included. No predecessor entry above `s` is ever folded. Forks are the same with a fork id.

**Log instances (`RTDB.Log.*`).**
- **LOG1 `committed_prefix_mono`**: `raw₁ <+: raw₂ → committed raw₁ <+: committed raw₂`.
- **LOG2 `stale_never_committed`**: a record below the fence's high term is never a `batch`. Port of `FencedTermAdmission`.
- **LOG3 `void_after_gap`, `claim_opens_term`**, with corollary **`ack_survives_claim`**: a sequence gap voids the rest of the term; a sequence-0 record of a higher term opens it; an old leader's record landing after a newer claim is fenced, so its read-back never shows `Apply` and it never acknowledges. Today these rules are Verus-only (`classify_sequence`, `admission_step.rs:31`).
- **LOG4 `kafka_history_is_function`**: every node computing `committed` from the same raw prefix gets the same `H`, with non-batch entries at their own offsets.
- **LOG5 `logkeeper_view_sound`**: LK G1 + G5 `read` + G6 ⇒ every page is a segment of `H` and every linearizable head covers every acknowledged append. It is imported from Logkeeper's Lean package pinned to a pushed Logkeeper `main` SHA.

Every law is a statement over finite lists. Liveness ("recovery eventually completes") is not a Lean theorem: L11 is its enabledness lemma, and TLC checks fairness on `RTDB.tla` (GL §7).

### 3.3 Lean module structure (package `verification/rtdb`, namespace `RTDB`, toolchain `leanprover/lean4:v4.35.0`)

| Module | Contents | Laws |
| --- | --- | --- |
| `RTDB/Core/History.lean` | `Pos`, `Entry`, `Announce`, `Framed`, `chain`, `seg` (shared with every boundary; the resolve boundary adds `Batch` and `t_i`) | — |
| `RTDB/Core/Fold.lean` | `Machine`, `applyEntry`, `fold` | L1, L2, L2b |
| `RTDB/Log/Port.lean` | committed histories growing within `F`, views, floors | — |
| `RTDB/Log/Kafka.lean` | `TermFence.admit`, `classifySequence`, `committed`, `MessagePosition` lemmas | LOG1–LOG4 |
| `RTDB/Log/Logkeeper.lean` | `require logkeeper`; instance of `Port` | LOG5 |
| `RTDB/Recovery/Cursor.lean` | `Cursor`, `Decision`, `decide`, `step` | L3–L6 |
| `RTDB/Recovery/Image.lean` | `Codec`, `Supported`, `capture`, `Certified`, `WH`, `DigestInjective`, `δ` interface | L7, L7e, L8 |
| `RTDB/Recovery/Install.lean` | `CandidateSummary`, `admit`, `VerifiedCut` and its five constructors, `install` | L9–L12 |
| `RTDB/Recovery/Select.lean` | `bases`, `baseFor`, `rank` | L13–L15 |
| `RTDB/Read/Ack.lean` | `mayAcknowledge` (ownership passes to the read boundary, DEC-LF-6) | L17 |
| `RTDB/Recovery/Readiness.lean` | `readiness` | L16, L18 |
| `RTDB/Recovery/Cover.lean` | `mayTrim`, `mayDestroy`, abstract trim/destroy/fork trace | L19 |
| `RTDB/Recovery/Successor.lean` | `genesis` | L20 |
| `RTDB/Recovery/Trace.lean` | executable checker of native traces against K3, K9, K11, K13 (DEC-LF-11) | — |
| `RTDB/Recovery/Oracle.lean` | executable `fold`/`step`/`install` over JSON fixtures for the differential tests | — |
| `RTDB/Recovery/Controls.lean` | one `¬ law` theorem per mutated definition (section 5.3) | — |
| `RTDB/Link/Fold.lean` | `link_*` equivalences against the generated Verus specs (4.3) | — |

Every module ends with `#print axioms` for each theorem. The runner rejects anything beyond `propext`, `Classical.choice` and `Quot.sound`, which is Logkeeper's link-runner rule.

### 3.4 Existing models: keep, port, retire (this boundary's share)

| Model | Verdict | Target / reason |
| --- | --- | --- |
| `verification/multi/lean/CheckpointReplay.lean` | **Port**: L1, L4, L8, L16 (`snapshotAt`, `activateFromImage`). **Drop** `replayRestored` and the cutoff (R4). | `RTDB.Recovery.Cursor`, `Readiness` |
| `verification/multi/lean/CheckpointTrim.lean` | **Port** to L19 | `RTDB.Recovery.Cover` |
| `verification/multi/lean/FencedTermAdmission.lean` | **Port and extend** with the sequence and void rules (F-13; corrects GL §7) | `RTDB.Log.Kafka` |
| `verification/lean/MessagePosition.lean` | **Keep** as a lemma file | `RTDB.Log.Kafka` |
| `verification/lean/ReplicaPrefix.lean` | **Port** as a Kafka instance of L4 with strict time (F-15), then retire | `RTDB.Log.Kafka` |
| `verification/multi/compose/NativeAcknowledgement.lean` | **Port** | `RTDB.Read.Ack` |
| `verification/lean/PublishedCheckpoint.lean`, `ReceiptedCheckpointStartup.lean`, `CheckpointDiscovery.lean` | **Retire** after OD-LF-1. A published checkpoint becomes a cache, and listing retries disappear. | L14, L15 |
| `verification/lean/CatalogRecovery.lean`, `CheckpointTableManifest.lean` | **Hand to the representation boundary** (catalog restore is an `α` obligation of `restore`) | `RTDB.Repr` |
| `verification/lean/CheckpointReplayClosure.lean`, `multi/lean/ReplayClosure.lean`, `lean/CheckpointSourceHandoff.lean`, `CheckpointMetadataRetention.lean`, `ReplicaTrimAdmission.lean` | **Hand to reclamation**; this boundary imports `ClosureComplete` as the premise of L11 | `RTDB.Reclaim` |
| `verification/lean/RepairAnchorRetention.lean`, `RepairArchiveCustody.lean`, `RecoveryCustodyHandoff.lean` | **Retire** with R11 and row 8 | — |
| `verification/lean/CheckpointCopyEvidence.lean` | **Move** with hosted backup staging (R18) | hosted |
| `verification/lean/StagedPrefix.lean`, `QueuedReadBack.lean`, `ReadBackInterleaving.lean` | **Hand to the resolve/read boundaries** (G2, G3). `a_visible_frame_can_apply_before_its_receipt` must be re-examined under DEC-LF-2. | — |
| `verification/lean/PrivateReplay.lean` | **Move** with funding (row 5) | Bijection |
| `verification/multi/compose/SurvivorCheckpoint.lean` | **Retire**: origin and marker filters serve the owned surface (row 7); the rest is L9 | — |
| `verification/multi/lean/RecoveryWinner.lean`, `RepairPrefix.lean` (and `Quorum`, `OrderedJournal`, `RepairBoundary` per GL §7) | **Discard**: Logkeeper owns them | LK |
| `dev/lean/CheckpointReplay.lean`, `dev/lean/CheckpointTrim.lean` | **Delete** (older copies, F-16) | — |
| `verification/tla/Kernel.tla` (variables `log, applied, acked, term, pending, up, liveRoot, objects, checkpoints, readBasis, readRoot, readHistory`) | **Keep**, rewritten as `RTDB.tla` (GL DEC-15). This boundary supplies `Announce`, `Install`, `Trim`, `Destroy`, a `Mode` constant, invariants `AckHasDurableBatch` (kept), `RecoveredIsFold`, `ReadyIsExact`, `TrimCovered`, and `EventuallyReady` under fairness. Its mutations `duplicate_retry`, `stale_term`, `torn_batch`, `early_ack`, `undurable_publish`, `move_pin` and `collect_pinned` stay as configs. | `RTDB.tla` |
| `verification/tla/RecoveryReplay.tla` | **Keep** as a bounded refinement of `RTDB.tla` for trim races during replay | — |
| `verification/tla/{Checkpoint,InstalledCheckpoint,PublishedCheckpoint,ReceiptedCheckpointStartup,RecoveryDiscovery,PositionNamedRecovery,PreparedReplay,ReplayedReset,ReplaySourceHandoff,ReplicaTrimAdmission}.tla` | **Retire.** Their invariants become `RTDB.tla` invariants. Discovery, prepared restore and reset are deleted mechanisms. `PositionNamedRecovery`'s witness is a time tie, which GL OD-4 forbids. | `RTDB.tla` |
| `verification/tla/{RecoveryCollection,CheckpointSourceHandoff,CheckpointPhysicalOwners,CheckpointReplayClosure,CheckpointMetadataRetention}.tla`, `*ReplayPackRetirement` | **Hand to reclamation** | — |
| `verification/tla/FundedRecoveryEndgame.tla` | **Move** to Bijection (G21) | — |
| `verification/multi/tla/RTDBRecovery*.tla`, `RTDBSetupReplay*`, `RTDBReplayResolver*`; `dev/tla/RTDBRecovery*.tla` | **Retire after porting**: `EarlyTrim` becomes a `may_trim` control; `LostQuorum` becomes the G9 witness; `PartialSync` belongs to LK; `Witness` becomes a reachability config of `RTDB.tla` | — |
| `dev/tla/RTDBRecoveryIdentity.tla` and its configs | **Hand to the Multi boundary** (DEC-LF-20) | G16 |
| `verification/mcrl2/CheckpointDiscovery.mcrl2` | **Retire** (R1) | — |
| `verification/hyperltl/CheckpointRecovery{,Reachable}.hltl`, `CheckpointRecovery.smv` | **Retire**: the 2-safety property is L15 plus `fold_congr` | — |
| `verification/recovery_trace.py` | **Port** its checks to `RTDB/Recovery/Trace.lean`, then delete (DEC-LF-11) | — |

---

## 4. Rust shape, Verus laws, Verus-to-Lean link

### 4.1 Verified kernel versus shell

New crate **`rust/crates/fold`** (`rtdb-fold`): no `async`, no I/O, `#![forbid(unsafe_code)]`, dependencies limited to `rtdb-types` and a digest crate.
No clock type appears in any signature. A dependency test (`cargo tree -p rtdb-fold` shows no `tokio`, `arrow`, `object_store` or `rtdb-storage`) and a `clippy.toml` `disallowed-methods` list (`SystemTime::now`, `Instant::now`, `Timestamp::now`, `rand::*`) enforce L11's A-det for the crate and for the `Machine` impl modules.
It is outside the Codex lane. Both modes depend on it: `replication` (default) and `db` (Multi).

| Function | File | Replaces |
| --- | --- | --- |
| `decide`, `step`, `Cursor` | `fold/src/cursor.rs` | R8 guards |
| `capture`, `Announce`, `CandidateSummary`, `admit` | `fold/src/install.rs` | `certified_checkpoint::matches_catalog` (the root comparison stays in `format` as K5's `root`), `catalog_cut::matches_snapshot_root`, `repair_decision::matches_root`, salvage R1–R3 |
| `bases`, `base_for`, `rank` | `fold/src/select.rs` | `checkpoint_discovery::accepts_published_checkpoint`, `replay_order::admits_checkpoint`, `RecoveryBackup::select`, `select_backup` |
| `readiness` | `fold/src/ready.rs` | `recovery_promotion::{may_promote, publish_installed_prefix}`, `catalog_cut::completed_prefix` |
| `may_acknowledge` | `fold/src/ack.rs` | Verus `native_acknowledgement` |
| `may_trim`, `may_destroy` | `fold/src/cover.rs` | MW T1 `certify_checkpoint`; `replay_floor::missing_replay_offset` |
| `supported_codec` | `fold/src/codec.rs` | scattered version checks (`BackupFormat` parsing, catalog versions) |
| `TermFence::admit`, `classify_sequence` | `fold/src/kafka.rs` (moved; `replication/src/admission_step.rs` re-exports during migration) | — |
| `Machine` impls; `Codec` impls | `tx` (`TransactState`), `replication` (live index); `format`, `replication/src/blocks.rs`, `db/src/multi/{writer_checkpoint,sql_checkpoint}.rs` | **not** Verus-verified; covered by L7 as a premise, the fold digest (OD-LF-5) and the differential tests |

**Shells:** `replication/src/driver.rs` (`consume_record`, line 1409) and a new `replication/src/recovery.rs` carved from `blocks.rs`, `repair.rs` and `checkpoint_admin.rs`, together under 600 lines of recovery logic. Multi: `db/src/replay.rs`, `db/src/journal/**`, `db/src/multi/backup/**`, `server/src/multi/activation/recovery.rs`, all **[Codex]**, target under 1,000 lines together. Shells are checked by trace validation, the grep gate and the native replays, not by Verus.

### 4.2 Verus area `verification/verus/fold/` (`area.json`, `laws.rs`, `proof.rs`)

Laws:
- `decide_apply_iff_next_and_chained`, `decide_skip_iff_tip_matches_or_below`, `decide_regressed_on_mismatch`, `decide_gap_above`;
- `step_advances_exactly_on_apply` (`cut' == cut + 1`, `Machine::apply` called once with `at`), `step_skip_preserves`, `step_non_batch_preserves_state`, `step_errors_consume`;
- `capture_at_cursor`;
- `admit_binds_announcement`, `admit_requires_exact_suffix`, `admit_requires_fold`, `admit_requires_supported_codec`, `admit_refusal_is_specific`;
- `bases_admissible_sorted`, `base_for_exact`, `rank_sorted_desc`, `rank_filters_lineage_floor`, `rank_conflict_iff`;
- `readiness_writable_iff`, `readiness_fresh_iff`, `readiness_regressed_iff_linearizable_below`, `readiness_has_no_grant` (the signature has no grant input);
- `may_acknowledge_iff`, `may_trim_requires_own_cover`, `fork_base_never_trims`, `may_destroy_requires_clean_base`;
- Kafka: the existing `replica_admission` laws, re-pointed, plus `admit_sequence_gap_voids` and `admit_claim_opens_term`.

Controls (each must fail at its declared function): `apply_duplicate`; `skip_gap`; `skip_without_tip_check`; `ignore_prev_chain`; `unbound_image`; `header_through_ignored`; `skip_fold_check`; `accept_any_codec`; `suffix_off_by_one` (starts at `through` or `through + 2`); `bases_newest_unchecked` (ignores `through + 1 ≥ floor`); `rank_first_verified`; `rank_ignores_lineage_floor`; `ignore_conflict`; `writable_below_sealed`; `regressed_on_acknowledged_view`; `ack_before_apply`; `trim_uncovered`; `trim_with_fork_base`; `destroy_without_clean_base`; `root_compared_with_itself` (moved from `certified_checkpoint`'s `substitute_root_digest`).

**Existing areas.**
- **Merged into `fold`, with their files deleted:** `catalog_cut`, `replay_floor`, `replay_progress`, `recovered_writer_activation`, `native_acknowledgement`, `hosted_checkpoint_replay` and `hosted_replay_driver`. The last two are on `db/src/journal/replay_order.rs` and are **[Codex]**.
- **Retired with its mechanism:** `checkpoint_discovery`, after OD-LF-1.
- **Kept and re-linked:** `replica_admission` (Kafka port; its `promote_without_grant` control is deleted with R9), `certified_checkpoint` (root digest in `format`), `framing_decoders`.
- **Kept by other boundaries:** `readback_identity` (ack and read; with the chain it becomes a chain comparison), `replay_closure` (reclamation), and `ordered_replay` and `replayed_reset` (representation). `local_repair` is retired with R11.

### 4.3 Verus-to-Lean link

Port Logkeeper's `verification/link/` tooling (`specs.json`, generator, `Bridge.lean`, `mappings.py`, `Equivalences.lean`, runner) to RTDB as `verification/rtdb/link/`.
Every linked function is first-order, which is the subset Logkeeper's generator handles.
`Decision`, `Readiness` and `Refusal` are enum-valued and need `mappings.py` projections, as LK-T notes for `Tenure`.
`Machine`, `fold` and L9 stay in Lean only. Verus proves that `step` follows `decide` and calls `apply` exactly on `apply`, and that is the whole bridge.

| Rust spec | Lean definition | Link theorem |
| --- | --- | --- |
| `fold::cursor::decide` | `RTDB.Recovery.Cursor.decide` | `link_decide` |
| `fold::cursor::step` (projection `(cut, chain, at, prev, this, kind) ↦ (cut', chain', outcome)`) | `RTDB.Recovery.Cursor.stepCut` | `link_step_cut` |
| `fold::install::admit` | `RTDB.Recovery.Install.admit` | `link_admit` |
| `fold::select::bases`, `base_for` | `RTDB.Recovery.Select.bases`, `baseFor` | `link_bases`, `link_base_for` |
| `fold::select::rank` | `RTDB.Recovery.Select.rank` | `link_rank` (if the generator cannot emit a list-valued result, split into `rank_member` and `rank_order`) |
| `fold::ready::readiness` | `RTDB.Recovery.Readiness.readiness` | `link_readiness` |
| `fold::ack::may_acknowledge` | `RTDB.Read.Ack.mayAcknowledge` | `link_may_acknowledge` |
| `fold::cover::may_trim`, `may_destroy` | `RTDB.Recovery.Cover.mayTrim`, `mayDestroy` | `link_may_trim`, `link_may_destroy` |
| `fold::codec::supported_codec` | `RTDB.Recovery.Image.Supported` | `link_supported` |
| `fold::kafka::TermFence::admit`, `classify_sequence` | `RTDB.Log.Kafka.admit`, `classifySequence` | `link_term_admit`, `link_classify_sequence` (replaces the prose table in `verus/replica_admission/README.md`) |

Each link has one control per side: a one-token Lean mutation and a one-token Rust mutation, each of which must break its `link_*` theorem.

---

## 5. Evidence besides proofs

### 5.1 Native replays (crate-scoped `cargo test --locked -p <crate> <filter>`)

One deterministic harness per mode drives the real shell over a simulated log. Default mode uses the `storage` in-memory log with a Kafka mock that interleaves stale-term records. Multi uses `MemoryJournal` and `db/src/multi/tests/dst` **[Codex]**. Every recovery starts from an empty cache.
The oracle is a client ledger of acknowledgements plus `RTDB.Recovery.Oracle`. The workload mixes increments (to expose double application, REC line 78), conditional puts, keyed retries and ERASE.

1. **Crash at every checkpoint step:** after append before read-back; after read-back before apply; after apply before acknowledgement; during capture or build; after upload before `Announce`; after `Announce` before trim; after trim; during restore; mid-suffix; during `rank` with one candidate unreadable. Pass: recovered state equals `fold(H[..h])`, every acknowledged position is `≤ h`, and no readiness is reported before the exact cut.
2. **Restore anywhere:** for each announced cut, and from genesis, install and replay to the head. All give the same `δ` and the same receipt lookups (L12, G10.5).
3. **Redelivery storm:** every page duplicated and reordered within the at-least-once window gives the same state.
4. **Rewrite:** rewrite an applied offset in the Kafka mock, or splice a page from another incarnation. Expect `rtdb/journal-regressed` and no state change (L6, OD-LF-4).
5. **Clock independence:** restore one image at `now = 0`, `10^15` and `i64::MAX`. `δ` and the derived tries must match. This is expected to **fail today** (F-2) and pass after step 6.
6. **Codec window:** images written by `prev` restore under `cur`; an image of version `prev − 1` refuses `rtdb/codec-unsupported`.
7. **Erasure then checkpoint:** commit, ERASE, checkpoint, and scan every image byte for the erased payload (L7e).
8. **DUR-2 acceptance observations** (PRG W2): a lost announcement reply followed by an identical retry; an omitted listing entry (the fallback still installs exactly); a pending copy (`Incomplete`).
9. **Kafka substrate:** an admin mock reporting RF = 1, `min.insync.replicas = 1`, unclean election or finite retention refuses to open unless a weaker `F(default)` is declared, and the declaration is visible in the handshake and health (OD-LF-3).
10. **Multi [Codex]:** salvage DST with survivors at different cuts, a truncated suffix, a substituted image and a conflicting survivor; expect `Conflict` for the last.

### 5.2 Differential and trace tests

- **D1 Lean versus Rust kernel:** 4,096 seeded delivery traces (overlaps, gaps, rewrites, announcements, foreign entries) through `rtdb-fold::step` and `RTDB.Recovery.Oracle`; outcomes and cuts must match. The template is PRG W4's 4,096-observation comparison over `verification/traces/`.
- **D2 Cross-node:** leader, follower, cold reader, and a node recovered from each retained image, over one `H`. Their `δ` must be equal at every announced cut.
- **D3 Cross-codec:** every supported codec version restores to the same `δ`.
- **D4 Receipts survive:** a keyed retry after recovery from each image returns the original outcome.
- **D5 Cross-mode:** the same batch sequence through default mode and Multi gives equal `δ` at equal cuts. This is the interim evidence for OD-LF-6.
- **Trace validation:** both modes emit `(event, at, cut, floor, head, base, readiness)` JSON lines behind a test feature. `lake exe rtdb-tracecheck` checks them against K3, K9, K11 and K13: every install names a cut at or above every acknowledged position in the trace; `ready c` follows an install or step reaching `c`; the base was in `bases`; no position is applied twice; and floors are monotone and covered. These are the six old Python checks plus four new ones.
- **JVM oracle** (GL OD-20, optional): an XTDB replay of the same source log as a differential answer oracle at block boundaries, not a guarantee.

### 5.3 Negative controls

Each mutation is a Lean `¬ law` theorem in `Controls.lean`, a Verus `area.json` control on the shipped function and, where one exists, a native test or a TLC config of `RTDB.tla`.

| Mutation | Breaks | Ancestor |
| --- | --- | --- |
| apply a delivery at `at ≤ cut` | L4 (increment doubled), native 1 | `Kernel.tla` `duplicate_retry` |
| apply at `at > cut + 1` | L5 | `replay_floor` tests |
| skip the tip or ignore `prev` | L6, native 4 | MW line 1024 |
| treat a stale-term record as `batch` | LOG2 | `Kernel.tla` `stale_term`; `replica_admission` controls |
| partial effect of `apply` on error | L3, L9 | `Kernel.tla` `torn_batch` |
| an `Announce` changes `S` (for example clears receipts) | L2, D4 | — |
| checkpoint drops receipts | L7, D4, native 2 | F-7 |
| checkpoint keeps an erased payload | L7e, native 7 | — |
| `restore` accepts `prev − 1` | `codec_window`, native 6 | — |
| `admit` skips the root or header comparison | L8, L9 | `certified_checkpoint` `substitute_root_digest` |
| `admit` skips the fold digest | L8 (weakened premise), D2 | — |
| suffix starts at `through` or `through + 2` | L9 | MW "through == F − 1" |
| `bases` drops `through + 1 ≥ floor` | L14, native 1 (suffix gap) | — |
| `rank` sorts ascending, ignores the lineage floor or ignores conflicts | L13 | MW R4/R5; `below_lineage_floor` |
| report `writable` before `sealed_mine = cut` | L16 | `Kernel.tla` `early_ack`; `promote_with_unapplied_prefix` |
| infer `regressed` from an `Acknowledged` head | L16 | DEC-LF-19 |
| acknowledge on enqueue or before apply | L17, L18 | `Kernel.tla` `early_ack` |
| announce before the durable upload | `RTDB.tla` `RecoveredIsFold` | `Kernel.tla` `undurable_publish` |
| trim with no covering base, or with a fork's base | L19 | `recovery_trace.py` line 50; `CheckpointTrim.lean` inherited case; `RTDBRecoveryEarlyTrim.cfg` |
| destroy a key generation before a clean base exists | L19 | — |
| fold a predecessor entry above `s` into a successor | L20 | `a_survivor_installs_through_its_certified_cut_and_excludes_the_uncertified_tail` (`salvage.rs`) |
| pass a clock into `restore` | native 5, D2 | F-2 |
| classify `ResolvedTx` as non-batch (or `TablesRetired` as non-batch if it changes answers) | L2 | CR line 130 inverse; OD-LF-14 |

---

## 6. Implementation steps

> **RTDB README revision 2 (2026-12-02).** This table is a **work list, not ownership**. `README.md` sections G.2, G.2b and G.2c, and section 0, override every file list, path, owner column, Codex-lane mark and toolchain below. G.2b maps each step here to its workstream and records any rewrite.

Rules from `AGENTS.md`: no Gradle; Rust verification is `cargo test --locked -p <crate> <filter>` only, never `--workspace`; tidy commits separate from behavior commits; regression tests land in the same commit; anything not run is reported as unverified.
Lean, Verus and TLC run per package and per area with the pinned toolchain.
Each step names one owner for its file set. **[Codex]** steps are proposals to the lane `codex/funded-recovery-hosted-integration`, to be scheduled after its current work (F-17).

| # | Step | Files (owner) | Gate (objective) | Codex lane? |
| --- | --- | --- | --- | --- |
| 1 | **Lean core and recovery**: package skeleton (coordinated with the other step-1 boundaries) and `Core`, `Recovery.{Cursor,Image,Install,Select,Readiness,Cover,Successor,Controls}`, `Read.Ack`; ports of CR, `CheckpointTrim`, `NativeAcknowledgement` | `verification/rtdb/**` | `lake build` green; L1–L20 proved; `#print axioms` shows only `propext`, `Classical.choice`, `Quot.sound`; every `Controls.lean` theorem builds | No |
| 2 | **Lean logs**: `Log.{Port,Kafka,Logkeeper}`; port and extend `FencedTermAdmission`, `ReplicaPrefix` (strict time), `MessagePosition`; `require logkeeper` pinned to a pushed Logkeeper `main` SHA | `verification/rtdb/RTDB/Log/**` | `lake build`; axiom audit; LOG2/LOG3 controls | No |
| 3 | **Link tool**: port Logkeeper's `verification/link`. First link the *existing* scalar specs (`replay_order::admits_entry`, `classify_sequence`, `accepts_published_checkpoint`, `may_promote`, `publish_installed_prefix`) to the step 1–2 definitions to record today's behaviour. | `verification/rtdb/link/**` | link run green; one control per side fails | No (reads `db/src/journal/replay_order.rs`, no edit) |
| 4 | **Kernel crate and Verus**: `rtdb-fold` with section 2.2 signatures; move `TermFence` into `fold::kafka` with a re-export; Verus area `fold`; links of 4.3 | `rust/crates/fold/**`, `verification/verus/fold/**`, `verification/rtdb/link/specs.json`, workspace `Cargo.toml` member line, `replication/src/admission_step.rs` (re-export) | `cargo test --locked -p rtdb-fold`; `-p rtdb-replication admission`; Verus meets `min_verified_functions` and every control fails at its function; dependency test; D1 | No |
| 5 | **Baseline native tests** 5.1.1–5.1.3, 5.1.5, 5.1.8 against today's default driver, before any refactor | `replication/tests/fold_*.rs` | `cargo test --locked -p rtdb-replication fold_` passes except `fold_clock_independence`, whose result is recorded as evidence | No (coordinate: recovery) |
| 6 | **Restore purity**: drop `now` from `BlockStore::{recover, restore, empty_snapshot_base, recover_held}` and `TrieCatalog::load`, after the reclamation boundary deletes the garbage window (GL OD-7) | `replication/src/blocks.rs`, `index/src/trie_catalog.rs`, call sites (`node/src/node.rs` is **node**) | `-p rtdb-replication fold_clock_independence`; `-p rtdb-index trie_catalog` | **Yes** (the `node` call site only) |
| 7 | **Default cursor**: `consume_record` calls `fold::step`; readiness and acknowledgement use `fold::{readiness, may_acknowledge}`; the grep gate script `verification/rtdb/shell_gate.sh` | `replication/src/{driver,recovery_promotion,catalog_cut,replay_progress,readback_identity}.rs` | `-p rtdb-replication driver_trace fold_`; `fold` and `replica_admission` areas verify; deleted areas removed from `run.py` | No |
| 8 | **Envelope fields**: `prev` chain digest in every record (OD-LF-4) and `fold`/`chain`/`keys` in `Announce` (OD-LF-5); default replica envelope first | `rust/crates/format` (replica envelope; `format/src/journal.rs` `Checkpoint`), `replication/src/driver.rs` | `-p rtdb-format envelope`; native 4 raises `rtdb/journal-regressed` | Partly: the Multi `Record` envelope is emitted by `db/src/multi` **[Codex]**; land the format change with the lane's agreement |
| 9 | **Default checkpoint protocol, base and trim** (OD-LF-1, -2, -3): announce-after-durable; `bases` from the log; delete `BlockBoundary`, held records, `PendingBlock` hand-over, `AppliedPrefix`, historical upload repair, `latest_stored_block`; engine-owned trim through `SharedLog::trim(through)` (Kafka `DeleteRecords`, local truncate); Kafka configuration refusal or declared weaker `F` | `replication/src/{blocks,state,driver,repair,checkpoint_discovery,applied_prefix,replay_floor}.rs`, `storage/src/log/{mod,local,memory}.rs`, `kafka/src/lib.rs`, `dev/doc/db.allium` (same commit); `node/src/resources.rs:504` (`BlockDiscovery::List`) | `-p rtdb-replication checkpoint recover driver_trace`; `-p rtdb-storage log`; `-p rtdb-kafka topic_config`; native 1 crash points "after upload before Announce" and "after Announce before trim" recover exactly; native 9 | **Yes** for `node/src/resources.rs` only |
| 10 | **Default repair, export and restore fold** (OD-LF-8, -12): one `install` path; `FromRestored` deleted; restore creates a successor replica epoch | `replication/src/{repair,repair_decision,checkpoint_admin,sql_survivor*,snapshot_replay,fact_history,table_replay}.rs`; `node/src/node/default_restore.rs`, `node/src/database.rs` | `-p rtdb-replication install repair`; `-p rtdb-node default_restore`; native 1–8 for default mode; deleted line counts recorded | **Yes** (`node`); the `replication` files are not |
| 11 | **Fold digest `δ`** (OD-LF-5): an incremental multiset hash of logical state maintained by `apply` (removal on ERASE); compared at `admit` and by followers on a bounded ring of recent cuts | `tx/src/digest.rs` (new), `tx/src/transact.rs`, `index` (live index), `fold` (comparison), `replication` follower | `-p rtdb-tx digest` (equal states, equal digests across representations); a `HashMap`-order nondeterministic `apply` makes the follower withdraw with `rtdb/state-divergence` | Partly: the Multi call site is `db/src/replay.rs` **[Codex]** |
| 12 | **[Codex] Multi replay onto the kernel**: split `db::replay` into `fold::step` (guards), `TransactState` (`Machine`) and product folds for hold, lease and keys; `replay_order.rs` and `acknowledged.rs` position guards deleted | `db/src/replay.rs`, `db/src/journal/**`, `db/src/acknowledged.rs` | `-p rtdb-db` filters `replay`, `checkpoint_handoff`, `protected_replay`; Multi native 1–4; `hosted_checkpoint_replay`, `hosted_replay_driver` retired | **Yes** (re-read `edd8b6ceb2`, F-17) |
| 13 | **[Codex] Multi recovery paths** (R14–R19; OD-LF-11): backup family → `VerifiedCut` constructors + `rank` + one archive format; `genesis`; delete held projections and `normalize_portable_receipts`; orchestration shrinks to the shell | `db/src/multi/backup/**`, `db/src/multi/backup.rs`, `db/src/multi/{checkpoint_view,writer_checkpoint,sql_checkpoint}.rs`, `server/src/multi/activation/recovery.rs`, `server/src/multi/portable_backup/**`, `tx/src/replica.rs`, `tx/src/replica/worlds.rs` | `-p rtdb-db backup salvage`; `-p rtdb-server multi::activation::recovery`; `a_survivor_installs_through_its_certified_cut_and_excludes_the_uncertified_tail` rewritten against `rank`/`install`; native 10; grep gate: no `Lsn` comparison outside `fold`; `git grep 'held_replica\|load_held\|omitted_shadows\|normalize_portable_receipts'` empty | **Yes** |
| 14 | **One `TransactState` codec** (R15) | `tx/src/transact.rs`, `tx/src/transact/{checkpoint_input,checkpoint_pages,encoding}.rs` | `-p rtdb-tx checkpoint`; property test of L7 over generated states with receipts and erasures | No, but every caller is **[Codex]**: land after step 13 agrees the signature |
| 15 | **`RTDB.tla` actions, trace checker, model retirement**: this boundary's actions in the composed model; `Trace.lean` replaces `recovery_trace.py`; retire section 3.4's models; fix VR (F-16), TOUR line 92, RRD, REC "Archive restore" | `verification/tla/RTDB.tla` (composed-model owner), `verification/rtdb/RTDB/Recovery/Trace.lean`, deletions under `verification/{lean,multi,tla,hyperltl,mcrl2}`, `dev/lean/Checkpoint{Replay,Trim}.lean`, `dev/tla/RTDBRecovery*`, `run.py` registry, docs | TLC baseline green; each mutation config fails its invariant; `Witness` reaches a post-crash read and write; `lake exe rtdb-tracecheck` accepts step 5/7/9 traces and rejects ten mutated traces; `run.py` and VR cite only existing files | Partly: deleting `verification/multi/**` files the lane cites needs its agreement |
| 16 | **One `Apply`** (OD-LF-6) | `tx`, `replication/src/driver.rs`, `db/src/multi/pipeline.rs` | D5 passes, then the second path is deleted | Partly (`db/src/multi`) |

Order: 1 → 2 → 3 → 4 can land first, with no product change. Step 5 records today's behaviour. Steps 6–11 are the default-mode cutover, of which 9 needs 7 and 8. Steps 12–14 belong to the Codex lane after 4 and 8. Step 15 starts after 1 and finishes last. Step 16 comes after 11 makes divergence observable.

**Map to the Codex lane.**
- **No:** steps 1, 2, 3 (read only), 4, 5, 7.
- **Only a `node` call site:** steps 6, 9, 10.
- **Partly:** step 8 (Multi envelope), step 11 (`db/src/replay.rs`), step 15 (`verification/multi` deletions), step 16 (`db/src/multi/pipeline.rs`).
- **Entirely:** steps 12, 13, and 14's callers.

---

## 7. Owner decisions

Each item changes an existing product guarantee, owner decision, documented contract or recovery behaviour. Recommendations argue from the ideal design and the strongest guarantee, not from effort.

**OD-LF-1. Recovery starts only from an image certified in `H`; listings and directory pointers are hints and caches** (changes default-mode startup by listing, TOUR line 92, `BlockDiscovery::List`, and SR's directory-published checkpoint as an authority; extends MW C1 to default mode). Merges M·OD-LF1, M·OD-LF8, C·LF-OD-1.
- (a) Keep listing as evidence.
- (b) Listing and the directory only propose candidates; a candidate is admitted only with an in-band `Announce`.
- (c) Also require a directory-published pointer.

**Recommend (b).** It makes G8 a theorem under A-obj's stale listings without a second authority. (c) duplicates what `H` already is.

**OD-LF-2. Announce-after-durable is the only checkpoint protocol, and the fold commits strictly in log order** (changes DBA's block-boundary/upload flow, TOUR "Leader election and handover" pending-block hand-over, RRD lines 41-46 and 125). Merges P·OD-L2, M·OD-LF3; C·D17 is decided against (DEC-LF-2).
- (a) Keep boundary-first with out-of-order apply.
- (b) Capture at the cursor, build off a persistent snapshot, upload, read back, then append `Announce`. Followers adopt by an `α`-preserving swap. Commit in order and prepare out of order.
- (c) Keep out-of-order apply and prove commutation per record kind.

**Recommend (b).** It deletes the pending-block hand-over, the historical upload repair and `AppliedPrefix`, and makes G8.3 a property of the protocol. `through` fixes the covered rows on every node, so determinism is kept. Replica format compatibility is not a constraint (SR).

**OD-LF-3. The default-mode fault model is enforced at open, and the engine alone trims the replica topic** (changes `kafka/src/lib.rs` warnings and auto-creation with RF 1, and the replica topic contract, CAT LOG03; serves G3, G6.3, G9). Merges C·LF-OD-2, P·OD-L3, P·OD-L4, M·OD-LF4.
- (a) Today: warnings and broker-owned retention.
- (b) Refuse to open unless `min.insync.replicas ≥ 2`, the replication factor meets the declared bound (default 3), unclean leader election is disabled, and `retention.ms = retention.bytes = -1` with `cleanup.policy = delete`. RTDB trims with `DeleteRecords` only under `may_trim`. A database may **declare** a weaker `F(default)` (for example single-broker development), and the declaration is readable by clients, like G9's (DEC-LF-13).
- (c) As (b) with no weaker declaration.

**Recommend (b).** With unclean election Kafka can rewrite acknowledged offsets: silent loss beyond the fault model, which G9 forbids. Time-based retention can silently drop a replay suffix. (c) makes local development impossible without making production safer.

**OD-LF-4. Every record carries a chain digest `prev = chain(H[..at−1])`, checked by `decide`, in both modes** (adds an envelope field; serves G1.3; is the default-mode counterpart of MW §4.8 "Detection"). Extends P·OD-L5.
- (a) None; trust the term fence and LK G1.
- (b) Default mode only.
- (c) Both modes.

**Recommend (c).** One kernel rule instead of two. In Multi it is a fail-closed assertion that also refuses pages spliced from another incarnation, a bug class LK G1 cannot see because it is on the RTDB side. Cost: one digest per record. It is not third-party verifiability: GL OD-17 keeps G18 Multi-only.

**OD-LF-5. Every `Announce` carries a canonical logical-state digest `fold = δ(Fold(H[..through]))`, checked at install and by followers** (new mechanism; makes G4 determinism and G13 observable). Merges C·LF-OD-3 and P·OD-L6.
- (a) No digest; trust the producer.
- (b) Check at install only.
- (c) Check at install and by followers. Followers keep `δ` for a bounded ring of recent cuts; a mismatch withdraws the node with `rtdb/state-divergence`, and an announcement older than the ring is checked at the next install.
- (d) As (c), sampled.

**Recommend (c).** `Apply` over the full indexer and the codecs are the only components neither Verus nor Lean covers end to end. (c) turns any divergence into a typed refusal instead of a wrong answer. Measure the cost in qualification; if it is unacceptable fall back to (d), never to (a).

**OD-LF-6. One logical `Apply` and one image codec family for both modes** (changes MW §0's "default Kafka/XTDB mode … untouched" in scope; F-6; G4 "one implementation"). Merges C·LF-OD-4, P·OD-L1, M·OD-LF5.
- (a) Two engines, each refining the Lean `apply` and checked by D5.
- (b) One `Machine` whose state is logical bitemporal state plus receipts. `BranchIndex`, the ordered index and search runs become derived representations under `α` (with GL OD-18).

**Recommend (b) as the target and (a) as the interim** (steps 11, 16). Two folds double G4's and G8's refinement obligations forever. **[Codex]** for the Multi call sites.

**OD-LF-7. The supported codec window is `{current, previous}`, with an offline re-checkpoint** (makes G8.2's "every supported codec version" finite; replaces CAT COMPAT02's open wording). Merges C·LF-OD-6 and P·OD-L7.
- (a) Every codec ever written.
- (b) `{current, previous}`. An upgrade re-announces a fresh image before the window moves; `re-checkpoint` restores under the old codec, writes the new one, and is verified by `δ`.

**Recommend (b).** It is finite and testable (native 6, D3). Hard cutover (MW §0) means no older production images exist.

**OD-LF-8. A restore into new storage or a new journal is always a successor incarnation** (changes REC "Archive restore and physical replay" lines 252-265; deletes `FromRestored`, the compaction cutoff and CR `replayRestored`; DEC-LF-14).
- (a) Keep same-stream restore with the cutoff.
- (b) A successor with `genesis`, a new incarnation (a new replica epoch in default mode) and a lineage link to the predecessor cut.

**Recommend (b).** It deletes a mechanism and a theorem whose only job is to neutralize stale physical notices, and aligns default mode with MW line 936. Clients see a new history id; tokens of the predecessor refuse or map through lineage as G5.4 and G16 already define.

**OD-LF-9. Backups become a product guarantee, G8.5: "an exported backup at cut `c` restores exactly `Fold(H_d[..c])` into a fresh incarnation, offline, and its cut is verifiable without the source cluster"** (new clause; C·LF-OD-5).
- (a) Backups stay only a recovery input.
- (b) Adopt G8.5 in both modes. Multi verifies the backup against the journal anchor (G18); default mode verifies it against the announcement chain and `δ`.

**Recommend (b).** Operators depend on backups more than on any other recovery path, and with one `ofArchive` format the guarantee costs nothing beyond L9.

**OD-LF-10. Replace DUR-2's text with this boundary's laws, and replace image rewriting after erasure with "fresh checkpoint, then destroy"** (changes SR DUR-2, lines 65-68, and FV DUR-2's "authenticated omission" and "custody-certified shadow" clauses; changes DBA's Default erasure rewrite, lines 31-38). Merges M·OD-LF6, C·LF-OD-8, P·OD-L8.
- (a) Keep DUR-2 and the rewrite.
- (b) DUR-2 := "every selectable recovery path is a `VerifiedCut`: a certified image of `H[..c]`, the contiguous suffix of the same history, and a complete closure under live keys. It is accepted iff valid" (L9–L11, L19).
  - Deleted from DUR-2: "receiver-resolved effects", "original slots", "recorded readings" (rows 5, 10); "authenticated omissions", "selected effects" (row 7); "a pointer … confers no access" (a G19 check).
  - Folded: "shadows" are erased winners inside `Fold` (G11).
  - "Predecessor exclusion and continuity through the certified terminal" becomes L20 plus LK G2.
  - An erasure never rewrites an image. A fresh checkpoint at `c ≥ e` is announced, and `may_destroy` permits destroying the old key generation only once the floor is above every frame sealed under it and a clean base exists.

**Recommend (b).** It removes the only recovery path that needs erasure-specific reasoning, and G12 still holds, because old images and frames become unreadable exactly when their keys are destroyed. The erasure boundary owns the timing (`D`). **[Codex]** for the Multi wording.

**OD-LF-11. Successors and forks inherit `S` whole; the prepared-successor projection, held projections and portable receipt normalization are deleted** (changes MW §4.3 line 579 and the held-replica decoders; F-7; DEC-LF-8). Merges M·OD-LF7; C·LF-OD-7 is rejected.

**Recommend: adopt**, with GL row 7 and GL OD-8. A retry with an old key against the successor returns the original outcome while within `W` (G10.2, G17), with no projection code. **[Codex]**

**OD-LF-12. Delete the default-mode repair, primary-reset and historical-upload-repair commands; recovery has one `install` path** (changes the operator CLI and RRD; C·LF-OD-9).

**Recommend: delete.** Each is replaced by "restore from a backup, a retained image or genesis" through `install`. No guarantee needs a second path, and each extra path has needed its own model (`RepairAnchorRetention`, `ReplayedReset`, Verus `local_repair`).

**OD-LF-13. Readiness surface** (G8.4, G14; C·LF-OD-10).

**Recommend:** health reports `{ role, applied cut, target cut, remaining positions, last refusal, declared F(mode) }`. `ready` is reported only per L16, and a writer's readiness has no grant input (with GL OD-2).

**OD-LF-14. Classify `TablesRetired`** (F-12; M·OD-LF9).
- (a) It is representation-only (`foreign`): it must not change any `Ref` answer, and a test proves that.
- (b) It changes answers: it becomes a named retention-floor `batch` (G6.2), resolved by the writer with a history-time stamp instead of the GC's wall clock.

**Recommend:** decide by the L2 control (section 5.3). If (b), the change is visible to clients as a floor in `H`, as G6.2 requires, and its `as_of_micros` must come from `t_i` (G1.4), not from the collector's clock.
