# Critique of the unified RTDB kernel design: minimality and fit

> **Historical names.** This document predates the EG-W3 cutover.
> `format/src/certified_checkpoint.rs`, `replay_order::admits_checkpoint` and `collect_recovery_file` no longer exist: the block catalog and its checkpoints went in d90bf7cfbc and 8075cc1083, and storage collection is now reachability through `DomainStorage::collect`.
> Passages that name them describe the design as it was planned, not current code; the Verus area `certified_checkpoint` survives over `replication/src/catalog_cut.rs`.

2026-12-02. Reviews `/Users/sachaichbiah/code/rtdb-kernel-design/README.md` (cited **RM**) and its boundary files `00-guarantees.md` (**CG**), `1-logfold.md` (**LF**), `2-reclamation.md` (**RK**), `5-fencing.md` (**B5**) and `6-erasure.md` (**ER**). `3-temporal.md` and `4-compaction.md` were read only where RM depends on them.

**Lens.** Minimality and fit. I looked for four things:
- mechanisms in the kernel that no guarantee forces;
- client, operator or platform needs that were dropped or weakened (checked against call sites and the Multi spec);
- move-outs that only relocate complexity;
- whether the Kafka default mode really runs on the same kernel.

**How the repository was read.** Every RTDB claim was checked through `git show` / `git grep` / `git ls-tree` at `79843c049f`, the pin the designs use. Paths below are at that commit unless marked `origin/main`. Nothing was built or run, and no repository was modified. Logkeeper (LK) facts come from `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/README.md`.

**Drift.** RM says RTDB `origin/main` is `5864491a16`. It is now `3cca8b9d65`, which adds `node/src/multi_serving/view_cache.rs`. That change bears on findings 6 and 15.

Severity:
- **Blocking**: a guarantee the kernel cannot meet as written, or a kernel that does not serve the default mode.
- **Important**: a dropped need, a wrong verdict, or an owner-decision gap that will cause rework.
- **Minor**: hygiene.

**Lane.** "Lane" means the Codex lane `codex/funded-recovery-hosted-integration`, which owns `server/src/multi/**`, `db/src/multi/**`, `rust/crates/multi/**`, `node`, recovery, lineage and settlement.

| # | Severity | Finding |
| --- | --- | --- |
| 1 | Blocking | The default-mode source log (intake) is missing from the kernel: no source coordinate, no exactly-once law, and its recovery watermark is deleted |
| 2 | Blocking | G12.3's disposal receipt "in `H_d`" cannot be appended after LK `End` |
| 3 | Important | D.3 sends kernel proofs (AEAD, ack, decoder, resolver) out with the Store adapter or "not kernel" |
| 4 | Important | `FencedLog` is only half implemented by Kafka. G5.3, G12.2 and the G14.2 amendment have no default-mode primitive |
| 5 | Important | Default-mode ATTACH/DETACH DATABASE has no guarantee, `Op` or owner |
| 6 | Important | The `rtdb.v1 Changes` feed and Store Watch have no guarantee. The Store move-out relocates the feed primitive instead of providing it |
| 7 | Important | Label-scoped row visibility (both modes) is deleted implicitly by G19's "nothing else" and cannot move to Bijection |
| 8 | Important | The merged serving lease contradicts A.3 and CG's proof rule. U2 must say so |
| 9 | Important | Ownership and lane errors: `db/src/journal.rs` is the Multi journal, not the default driver. W6 edits W2/W3 files |
| 10 | Important | `σ` (the whole-state fold digest) is a runtime re-check of a proved law, at O(state) cost, and no guarantee forces it |
| 11 | Important | U5's `L = 1 h` "today's bounded lease" misstates the default-mode status quo (24 h) |
| 12 | Minor | Two receipt notions and two homes for `Hold` remain |
| 13 | Minor | The serving-lease value `Λ = 5 s` is chosen without a cost argument |
| 14 | Minor | Too many TLA models kept. `ShardedOrder.tla` models a mechanism no kernel primitive has |
| 15 | Minor | Drift since RM: the fresh-view coalescer and snapshot cache need a D.2 gate |
| 16 | Minor | The "18 kernel areas" list omits kept G-bearing areas |

---

## 1. Blocking: the default-mode source log is absent from the kernel

**Claim.** RM's kernel models only the replica history `H`. In the Kafka/XTDB-style default mode, client writes enter through a separate **source** log, and the leader resolves them into the replica log. Four things are unmodelled:
- the source log itself;
- the mapping from source records to replica records;
- the at-most-once, in-order resolution of each source record across leader change;
- the recovery watermark that makes resumption exact.

RM also deletes the record that carries that watermark today.

**Evidence.**
- **Source and replica are two streams.**
  - `dev/doc/db.allium` header: "Source and replica are separate ordered streams. Classic uses two durable logs."
  - CG §2 calls the source log "intake only", and CG §6 row 23 says "Keep as intake; no guarantee mentions the source log".
- **Every replica record carries its source watermark.**
  - `core/src/main/proto/xtdb/log/proto/replica-log.proto:61`, `ResolvedTx.src_msg_id` ("The source-log watermark recorded at resolution. External transactions carry the current watermark and assign their own transaction ID").
  - `NoOp.src_msg_id` (`:95`).
- **Replay enforces strict source order.**
  - `rust/crates/replication/src/blocks.rs:77-92`: `source <= self.progress.source_position` is refused, and progress advances to `source`.
  - For strict transactions, the transaction ID is the source position: `format/src/envelope.rs:255`, `self.tx_id != Some(source)`.
- **The checkpoint boundary carries the source watermark and the external-source resume token.**
  - `replica-log.proto:86-90`: `BlockBoundary { latest_processed_msg_id, external_source_token }`.
  - The external-source resume token is used by `pg-source` (`rust/crates/pg-source/src/integration.rs:114`, resume LSN from `adopted_block.external_source_token()`; `blocks.rs:139-191`).
- **RM's types cannot carry it.**
  - RM B.1: `Batch := { t, ops, key?, prev }` and `Announce := { through, root, codec, keys, chain, fold }`. Neither carries an intake coordinate.
  - RM E8 deletes `BlockBoundary` in favour of `Publish`+`Announce` (X12), so the watermark disappears from the recovery certificate.
  - `grep -i "source"` over RM finds no reference to the source log. LF mentions it only as a JVM oracle (LF:546).
- **RM weakens the async-submit promise for default mode.**
  - G3.3 (CG:125): an asynchronous receipt (`submitTx`) "may be lost with its holder, and is resolved by status lookup (G10)".
  - In default mode that receipt is a durable Kafka source offset ("Each writer acknowledges its batch after its own durability fence succeeds", `db.allium` header). It is not lost with its holder.
  - G10 status lookup needs a retry key, and `submitTx` has none. So RM weakens the XTDB-style submit-then-await contract that the owner kept as the default mode, and does not mark it as an owner decision.
- **G12 depends on the source log, but reclamation does not see it.** ER G12.1 (ER:56) and OD-ER10 put the source log in the erasure inventory. RK's `Name := Obj | Pos | Cut | Key` has no source name, so no edge, trim rule or G7 bound covers it.

**Why it blocks.** G1.2 ("duplicate records never change a served prefix") and G3 cannot be proved for default mode without a law relating source to replica. A new leader that resumes from the wrong source offset resolves a submitted transaction twice: two effects, with no retry key to catch it. The proposed E8 deletion removes the only durable statement of where to resume.

**Fix: one narrow primitive, which also covers external CDC sources.**
1. Add `intake : Option (Src × Coord)` to `Batch`, where `Src = Source | External(id)`. `Fold` state keeps `intake_hw : Src → Coord`. `Apply` refuses a batch whose `intake ≤ intake_hw src` (`Skip`).
2. Add the Lean laws `intake_monotone`, `source_resolved_at_most_once` (each source coordinate appears in at most one effective batch) and `resume_exact` (a leader resumes at `intake_hw Source + 1` of the installed `Fold`), in `RTDB.Core.Fold` (W1) and `RTDB.Log.Kafka` (W1/W2). Verus: extend `replica_admission`.
3. `Announce` certifies `Fold`, so the watermark survives recovery without `BlockBoundary`. Delete `BlockBoundary` only after this lands.
4. Add `Name.Src p` to RK, and `trim_bound_src = intake_hw(Fold H[..trimFloor])` as an edge supplier owned by LF. ER's sealing of source frames then has a reclamation rule.
5. **OWNER DECISION (amends CG G3.3).**
   - (a) **Default mode: a source-acknowledged submission is resolved exactly once, in source order. Its await coordinate maps to the replica position that resolved it** (a new clause, G3.5).
   - (b) Keep G3.3 as written: default-mode `submitTx` gives no guarantee beyond G10.
   - **Recommend (a).** It is today's behaviour, it is what "Kafka/XTDB-style default" means, and the kernel cost is one field and one fold law.

**Touches the lane?** No. The work is in `format`, `replication`, `tx`, `kafka` and `pg-source` (W1, W2).

---

## 2. Blocking: a disposal receipt cannot be "in `H_d`" after `End`

**Claim.** G12.3 says each erasure **and disposal** yields a receipt in `H_d`. X21 makes that receipt an `Entry.Receipt` appended under the writer tenure. But disposal starts at LK `End`, waits `δ_z`, and only then destroys keys (ER-15, OD-ER7). After `End`, Logkeeper commits only `Seal` and `Reconfigure` links, so no RTDB record can be appended.

**Evidence.**
- ER:58: "G12.3: Each erasure and disposal yields a deterministic receipt in `H_d`".
- ER:325 (ER-15): "After `End` at `z` and `δ_z`, every owner of `d` … ended … the receipt names the retained keys".
- ER:590 (OD-ER7): "`End`, then `δ_z`, then …".
- RM X21, RM LA-9: "Afterwards only `Seal`/`Reconfigure` links commit".
- LK README X10 (line 61): the same rule.
- Default mode has no `End` at all: B5:264, `end` is "Multi only".

**Fix.**
- **OWNER DECISION (amends G12.3).**
  - (a) Append a **disposal plan receipt** to `H_d` *before* `End`. It is a pure function of `H_d[..z]` and the key manifest: the generations to destroy, the fork-retained generations, and `δ_z`. Completion is observable from `KeyService` status, not recorded in `H_d`.
  - (b) Record completion in the Multi control stream. Default mode has none.
  - (c) Make the receipt a derived value `receipt(H_d[..z], End)` with no append.
  - **Recommend (a)+(c).** The plan is in `H_d`, so it stays third-party verifiable (G18). Completion is a key-service fact. `End` stays terminal.
- Restate ER-15/ER-16 and RM X21 to match.
- For default-mode disposal, see finding 5 (DETACH is the terminal).

**Touches the lane?** Yes for wiring: `multi/src/application/disposal.rs` (W8). The kernel `receipt` (W7) is outside the lane.

---

## 3. Important: D.3 removes kernel proofs on the evidence of area names

**Claim.** RM D.3 assigns verdicts to existing Verus areas. Several are stated as fact rather than flagged as inferences (RM:714 flags others), and they contradict the areas' own `area.json`. Each wrong verdict below either takes a kernel proof out of the kernel or keeps a mechanism that RM deletes elsewhere.

**Evidence.** For each area: the `summary` and the files its controls mutate (`verification/verus/<area>/area.json`), RM's verdict, and the correct verdict.

| Area | What it verifies | RM verdict | Correct verdict |
| --- | --- | --- | --- |
| `retained_watch_journal` | "The journal AEAD data binds the database, generation and position…" (`crypt/src/aad.rs`, `db/src/journal/record_frame.rs`, `db/src/commissioning/entry.rs`) | Moved with the Store adapter | Re-point to the new `envelope` area (ER-1). RM D.1 already lists `crypt/src/aad.rs` under `envelope`. The framing half goes to `framing_decoders` |
| `retained_watch_ack` | "The staged append acknowledgement owns the exact batch … at its stream, writer epoch and acknowledged position" (`db/src/acknowledged.rs`) | Moved with the Store adapter | A G3 law. Merge into `fold` (`may_acknowledge`, L17). W2 already owns the file (RM W2) |
| `native_append_projection` | "…through the shipped replica decoder, preserving native term, sequence, and the complete decoded body" (`format/src/envelope/decoder.rs`) | Moved with the Store adapter | The Kafka `TermFence` input. Merge into `replica_admission` or `framing_decoders` |
| `retained_watch_publication` | "returns an observed effect group only after successful application of its exact receipt and effects…" (`tx/src/transact/publication.rs`) | Moved with the Store adapter | The G3/G10 apply-before-observe law. Link to `Core.Resolve`. Drop only the "timed decisions" half (E24) |
| `sql_resolution_candidate` | "Resolver finalization transfers … writes only on successful evaluation. A SQL assertion error returns the original refusal…" (`tx/src/resolver/resolution_candidate.rs`) | "query and SQL pure functions; not kernel" | G2: "An aborted batch changes no state except its own recorded outcome" (CG:114). Link to `Core.Resolve` (W4 owns the resolver) |
| `maintenance_class` | "…preserves the Study 111 checkpoint bound plus the funded receiver settlement budget" (`replication/src/maintenance_class.rs`) | Kept as it is | It encodes a funded-settlement budget that E24 moves out. Rewrite without the funded term, or retire |
| `replay_admission` | "Gateway replay uses finite permit cutoffs or non-executing setup frames" (`multi/src/replay_admission.rs`) | Merge into `fold` ("admission is `decide`") | This is hosted gateway replay permits. Retire with `multi/lean/ReplayPermit` (RM C.4 discards it) and TLA `RTDBGatewayReplay` |
| `retained_control_position` | "Retained hosted control queries admit exactly the original transaction position…" (`query/src/settings/retained_position.rs`) | Moved with the Store adapter | Hosted control: E25 (hosted platform). Or, if it is ordinary exact-token re-admission, `temporal` (G5.4) |
| `retained_change_history` | "Multi change history exposes only the intersection of retained and indexed history" (`db/src/replay/change_history.rs`) | Kept, linked to `Core.Fold` | No guarantee owns it (finding 6) |

**Fix.**
- Replace D.3's name-based rows with the table above. W2, W4 and W7 must absorb the four kernel laws before W9 moves any Store area.
- Add a rule to W9's gate: a move-out or deletion of a Verus area requires `area.json`'s mutated files to lie outside every kernel crate path in D.1.

**Touches the lane?** `replay_admission` and `db/src/acknowledged.rs` sit in or next to the lane (finding 9). The rest are outside it.

---

## 4. Important: Kafka implements only half of `FencedLog`, so three engine guarantees have no default-mode primitive

**Claim.** RM X15/X23/B.7 present one port, `FencedLog { claim(e, guard), append, confirm, end }`, "backed by LK in Multi; in Kafka, by a term claim". But B5's own port text leaves Kafka without three of those behaviours:
- `confirm` is "Kafka: owned by the read boundary (CG OD-3); the port only names the obligation" (B5:265). No boundary owns it.
- `end` is "Multi only" (B5:267).
- The guard is "ignored: the empty poll is Kafka's guard" (B5:259).

**Consequences.**
- **G5.3 fresh reads (CG:155: "available in both modes") have no default-mode law.** LOG5 (`logkeeper_view_sound`, RM C.3) is the only theorem that says "a linearizable head covers every acked append", and it is Logkeeper-only. S11 (B5:429) covers only a writer answering a fresh read. MW §4.5 (`dev/doc/rtdb-multi-writer-driven.md:782`, "A follower obtains an observer head and applies through it before serving a linearizable read") is a follower path that no theorem names in either mode.
- **RM amends G14.2 to "within `q_W` plus seal plus catch-up (OD-WF-1)"** (RM A.2 G14 row). L1–L5 need the guard, and default mode has only L6 `default_converges`, which is "probabilistic … checked by TLC … not proved" (B5:465). The amendment is false in default mode.
- **X23's single terminal predicate `ended(view)`** "used by activation, disposal and the cold reader" has no Kafka meaning. So G12.2 disposal has no default-mode terminal (see finding 5).

**Fix.**
- Split the port:
  - `FencedLog` (both modes): `claim`, `append`, `head_lin`.
  - `TerminalLog: FencedLog` (Multi): `end`, plus guard semantics.
- Define Kafka `head_lin` in `RTDB.Log.Kafka`: append `NoOp{term, seq}` and read it back, or read the high-water mark from the partition leader with the term check. Prove **LOG5-K `kafka_head_covers_acks`** alongside LOG5.
- Generalise S11 into `fresh_read_covers(invoked, confirm_requested, head)` over any role. That covers followers and the lane's new coalescer (finding 15).
- Qualify G14.2 by mode: Multi gets the bound; default gets "eventually (L6), bound measured".

**Touches the lane?** The kernel and the Kafka shell do not (W1/W2/W6). Follower wiring in `node` does (W8).

---

## 5. Important: default-mode multi-database (ATTACH/DETACH DATABASE) is unmodelled

**Claim.** Default mode already serves several databases per node. A database is attached or detached by a `db_op` in the primary's replica history. RM's guarantees make naming and noninterference Multi-only (G15, G16), and RM's `Op` list has no attach or detach. So a default-mode feature with client-visible errors has no guarantee, no `Op`, no fold and no owner.

**Evidence.**
- `replica-log.proto:45-55`: `ResolvedTx.db_op { AttachDatabase, DetachDatabase }`.
- `replication/src/driver.rs:2419-2421`: the attach path. `:3146-3150` gives `xtdb/db-exists` and `xtdb/db-being-detached` refusals.
- `blocks.rs:78`: archives refuse `db_op`.
- SQL control in `sql/src/control.rs`; `node/src/control.rs`, `node/src/catalog.rs`.
- `dev/doc/high-level-tour.adoc:38`: "`DatabaseCatalog` … managing database attach/detach and lifecycle".
- RM B.1 `Op := Put | Delete | Erase | Floor | DropTable | Assert | ...`.
- `grep -i attach` over the design files finds only the unrelated "fences routes and attachments".

**Fix.**
- **OWNER DECISION.**
  - (a) Keep default-mode attach: add `Op.Attach{name, incarnation, log}` / `Op.Detach{name}` to `Core.History`. The primary's `Fold` gets a `catalog : Name ⇀ Incarnation`. State G16.1–G16.2 for **both** modes, with the primary's history as the default-mode "control stream". DETACH is the default-mode terminal for X23 and for disposal (finding 2).
  - (b) Delete default-mode attach. Multi becomes the only multi-database mode, and the change is recorded in E.
  - **Recommend (a).** G16 then becomes one law with two control-stream instances, and the default mode keeps a shipped feature.

**Touches the lane?** No (`replication`, `sql`, `node/src/control.rs`). `node` is lane territory, so its control wiring goes through W8.

---

## 6. Important: the change feed and Store Watch lost their guarantee, and the Store move-out only relocates them

**Claim.** RTDB ships a client-facing change feed in both modes:
- `rtdb.v1` `rpc Changes`, with normative guarantees `ChangesCoverage` and `ChangesProgress`;
- Multi `fresh_history_since`;
- the relation watcher.

None of G1–G22 covers it. CG row 24 moves *inbound* CDC adapters, not the outbound feed. RM moves Store Watch areas to the Store adapter (E26) and keeps `retained_change_history` with no guarantee. The adapter would then have to rebuild a feed over internal APIs, plus a hold that retains "change history". That relocates the mechanism instead of exposing a kernel primitive.

**Evidence.**
- `rust/proto/rtdb.v1.proto:19` (`rpc Changes`).
- `dev/doc/rtdb-v1.allium:484-505`: covered interval, "An expired starting cut returns the cursor-expired code", whole system-time groups, and "Default mode and Multi use the same scoped projection for Query, Changes…".
- `dev/doc/db.allium:3045` (relation watcher).
- `node/src/multi_serving.rs:366, 390, 1357` (`fresh_history_since` for Store changes, Store watch, workload `Changes`).
- `flight-sql/src/v1/store/hold_version.rs:71` (`RetainVersion.change_history`).
- RM D.3: `retained_change_history` "CDC over `H`; links to `Core.Fold`", with no guarantee.

**Fix.**
- Add **G5.8 Change feed**: `changes(d, after, through)` returns exactly `seg(H_d, after, through]`, projected per G4/G11, in whole batches. It either covers its stated interval or refuses definitely with `cursor-expired` when `after < max(trimFloor, historyFloor)`. A feed cursor that must outlive `L` uses a `Hold` root.
- The kernel primitive is a pure `rtdb-fold::changes(cursor, page)` over `H`, with Verus `retained_change_history` re-pointed to it.
- The Store adapter then consumes `changes` and `Hold` and owns no retention rule.

**Touches the lane?** The kernel part (W2) does not. Re-pointing `node/src/multi_serving.rs` does (W8).

---

## 7. Important: label-scoped row visibility is deleted implicitly, and it cannot move to Bijection

**Claim.** Both modes serve label-scoped row visibility: a `LabelScope` in the credential projects the index before evaluation. G19 says the engine "checks one opaque capability … at admission **and nothing else**" (CG:343), and nothing in the design mentions labels or row visibility. That is a product-feature deletion, and it is not marked. It also cannot be a move-out: the projection changes answers, so it belongs inside G4's `Ref`.

**Evidence.**
- `node/src/serving/visibility.rs:33, 67`: `index.project_main_visibility(&self.labels)`.
- `node/src/serving/default.rs` and `replication/src/serving.rs` reference row visibility.
- `rtdb-v1.allium:499-505` (`ScopedVisibilityCapability`): "Default mode and Multi use the same scoped projection for Query, Changes, and transaction receipts".
- `grep -i "row.visibility\|label scope"` over the design files returns nothing.

**Fix.**
- **OWNER DECISION.**
  - (a) Keep row visibility: make the label scope part of `ctx`, so that `Ref(q, π_L(Fold H[..c]), ctx)`. Add G19.4, noninterference per label (rows, scores, errors), proved like G15. The projection `π_L` is a pure kernel function in `temporal` or `index`, with a Verus area.
  - (b) Delete row visibility and list it in E.
  - **Recommend (a).** Its custody-vault coupling (`CustodyVault` in `visibility.rs`) moves with E14, but the projection stays.

**Touches the lane?** The `node` serving wiring does (W8). `π_L` and the Lean work do not (W4).

---

## 8. Important: the merged serving lease contradicts A.3 and CG's proof rule

**Claim.** X8 puts a clock-based serving lease into the kernel (`rtdb-tenure::lease`, `RTDB.Serve.Lease`). Two other texts say no such thing exists:
- RM A.3 says the engine kernel does not own "leases (none remain)" (RM:126).
- CG's assumption table says "No safety theorem of G1–G9 or G13–G18 may use [A-clock]" (CG:67).

Yet G16.5 (a G16 safety clause, U2) rests on `stale_service_bounded` under A-rate(ρ). The lease is genuinely forced, by G11.2's deadline (ER-8) and by G16.5, so the fix is to state it honestly, not to delete it.

**Evidence.**
- RM X8, A.1 "Clock confinement" ("every safety theorem except three is clock-free"), A.3, C.2 import fence.
- B5:440-447 (P1, P3 `permit_unneeded_within_model`).
- ER:318 (ER-8 hypotheses (i)–(v)).
- RM C.1 still has both `RTDB/Serve/Lease.lean` and `RTDB/Multi/Permit.lean`.

**Fix.**
- Correct A.3: the engine kernel owns exactly one lease, `lease::valid`.
- U2 must say it amends CG's proof rule to "beyond-model or deadline safety clauses (G11.2, G16.5) may use A-rate. No in-model safety law may".
- Fold `Multi/Permit.lean` into `Serve/Lease.lean` (P1–P3 become corollaries), so that only one module mentions a clock besides `Erase/Timed`.

**Touches the lane?** No for the Lean and kernel work (W6). Node wiring is already W8.

---

## 9. Important: file ownership contradicts the lane and the disjointness rule

**Claim.**
- **RM D.2 labels the wrong file as the default-mode driver.** It labels `db/src/journal.rs` as the "(default)" writer session driver, and W6 owns it on the basis that "the default-mode driver is outside the lane". In fact `db/src/journal.rs` is the Multi Logkeeper stream journal. The default-mode writer is `replication/src/{driver,appender,promotion}.rs` (B5:525).
- **W2 owns Multi replay and recovery files that the lane is editing now.** W2 owns `db/src/replay.rs`, `db/src/journal/**` and `db/src/acknowledged.rs`. These are Multi replay and recovery code, and recovery is lane territory per the coordination fact.
- **W6 edits files owned by W2 and W3.** RM gives W6 "B5 steps WF0–WF15". B5's WF4/WF5 edit `replication/src/{driver,appender,promotion,recovery_promotion,logs}.rs` (owned by W2) and `storage/src/log/mod.rs` (owned by W3).

**Evidence.**
- `db/src/journal.rs:6, 12`: `use rtdb_stream_journal::{…StreamJournal…}`; `use crate::{ActivationScope, ServingPermit, commissioning}`.
- The lane commits `8db5bf9f38 feat(multi): use ordered writer grants…`, `4c85434948 fix(multi)…` and `edd8b6ceb2 feat(replay)…` touch `db/src/replay.rs` and `db/src/journal.rs` (`git log 79843c049f..origin/main -- …`).
- B5:652-653 (WF4, WF5 file lists).
- RM G.1, "A file has exactly one owner".

**Fix.**
- Reassign `db/src/{journal.rs, journal/**, replay.rs, acknowledged.rs}` to **W8 (lane)**. W2 and W6 then deliver kernel APIs (`fold::step/admit/install`, `tenure::tenancy`), and W8 calls them.
- Give the Kafka writer shell (WF4/WF5) to **W2** as a deliverable that calls W6's `tenure::session` API.
- Correct the D.2 row: default = `replication/src/{driver,appender,promotion}.rs`.
- Update the critical path: Multi replay now waits on W8.

**Touches the lane?** Yes. That is the point of this finding.

---

## 10. Important: `σ` (the fold digest) is not forced by any guarantee and costs O(state)

**Claim.** OD-LF-5 (inside U4) adds `Announce.fold = σ(Fold H[..through])`, checked at every `admit` (`decoded_fold = some ann.fold`, LF:270). Its justification is that "a codec bug or a nondeterministic `Apply` would then install a wrong state silently" (LF:104). That is a runtime re-check of laws the design already proves (L7 `codec_roundtrip`, A-det, L8). It needs a second, representation-independent canonical encoding of the whole bitemporal state, computed at every capture and every install. That cost grows with database size, not with the change, and U4 does not mention it.

**Evidence.**
- LF:83, 101-104, 261-270.
- RM B.1 `Announce`; RM U4 lists OD-LF-5 among "order, time and coordinates" with no cost line.
- RM D.1 verifies only `supported_codec`. The codec itself has no Verus area, and that gap is what σ papers over.

**Fix.**
- **OWNER DECISION (split out of U4).**
  - (a) Full-state σ, as proposed.
  - (b) σ over the **catalog**: table to object digests, plus the `Fold` metadata (receipts, intake watermark, `historyFloor`). It is cheap, and it already binds every object by digest through RK's edges.
  - (c) No σ. Add a Verus area for `Codec::{checkpoint, restore}` and a qualification differential.
  - **Recommend (b)+(c).** They give the same G13 protection for codec and metadata faults, with O(catalog) cost.

**Touches the lane?** No (W2).

---

## 11. Important: U5's default `L` silently shortens default-mode reads from 24 h to 1 h

**Claim.**
- **RM's description of today is wrong for default mode.** U5 sets "`L` = 1 h default (today's bounded lease)". In default mode, today has no read lease. It has `garbage_lifetime` = 24 h, with "readers register nothing".
- **Long default-mode reads change behaviour.** Under G6.1 a read past `L` fails definitely with `rtdb/basis-retired`. So a default-mode read lasting between 1 h and 24 h changes from "works in practice" to "definitely refused".
- **The status quo is stated wrongly.** That observable change is presented as the status quo.

**Evidence.**
- `rust/crates/maintenance/src/gc.rs:22-23, 35`: `garbage_lifetime: chrono::TimeDelta::hours(24)`.
- CG:169-174 (G6.1); RM U5.

**Fix.**
- **OWNER DECISION, inside U5.** Set `L` per mode (default 24 h, Multi 1 h), or make `L` bound only *unrenewed* sessions (silent holders) rather than live ones.
- **Recommend the second.** A session that renews keeps its roots, and G20.3 is unaffected because renewal happens only while roots are held (RK:441).

**Touches the lane?** The `node` session cadence does (W8).

---

## 12. Minor: two receipt notions and two homes for `Hold`

**Receipts.**
- CG §6 row 13 folds every receipt family into one `(d, p, outcome digest)`.
- RM X21 nevertheless keeps two: retry receipts as `Fold` state, and a separate `Entry.Receipt` kind.
- ER OD-ER18 (ER:625) calls the erasure receipt "a system batch". If it is a `Batch` with `Op.Receipt`, the `Entry` sum loses a kind and L2 needs no exception.

**Holds.** B5 OD-WF-5(b) says "the hold as a **ledger** `Hold`" (B5:735), while RM X17 makes `Hold` a record in `H`.

**Fix.** Make the erasure receipt an `Op` inside a `Batch`, and correct B5 OD-WF-5 to X17.

---

## 13. Minor: `Λ = 5 s` is chosen without a cost argument

- **Two candidate values.** U2 takes B5's 5 s permit window over ER's 30 s (ER:117, "today's `GRANT_WINDOW`").
- **Cost.** Every serving process renews per database with a linearizable ledger read (ER-8 (ii)). For a Multi process with thousands of active databases, that is a sixfold rise in object-store reads.
- **Benefit.** The only beneficiary of a small `Λ` is the drain before a declared-loss successor is published (P1), which is a rare event outside the fault model.

**Fix.** Make `Λ` a per-deployment parameter, defaulting to 30 s. Keep `D > Λ + 2ε` checked at `arm`.

---

## 14. Minor: the TLA keep-list exceeds "TLC for bounded exploration"

- **RM C.4 keeps redundant models.** It keeps `CollectorTurnover`, `ReaderIO`, `ReclamationAuthority`, `ResidenceComposition`, `RecoveryReplay`, `S3KeyCustody` and `ShardedOrder` as separate modules beside the composed `RTDB.tla`. The first four should become configurations of `RTDBReclaim.tla`.
- **`ShardedOrder.tla` has no kernel counterpart.** It models "k resolver shards, generic Bound … epoch-fenced place handoff" (header), which `dev/doc/ordered-bytes-store.adoc:217` describes as a future target. The kernel has one `Resolve`, and OD-5 is one order per database.

**Fix.** Retire `ShardedOrder` from the release gate, or park it under `verification/future/`. Fold the four reclamation models into `RTDBReclaim.tla` configurations.

---

## 15. Minor: drift since RM adds a fresh-read shell and a cache that D.2 does not gate

`origin/main` `3cca8b9d65` ("coalesce concurrent fresh_view refreshes and cache plain snapshots") adds three things in `node`:
- `FreshViewCoalescer`, whose comment reads "every caller receives a fresh_view started strictly after it arrived";
- a `SnapshotCache` keyed by `(branch, cut, layer, generation, erased)`;
- a `GenerationChecker`.

**What these touch in the design.**
- The coalescer is exactly the S11/G5.3 premise "requested after the read was admitted", but it is an unverified shell.
- The cache is a G4 representation, and its `erased` key encodes today's erasure fence, which U6 replaces with `seen`.

**Fix.**
- Add a D.2 row, "Fresh-read coalescer and snapshot cache (`node/src/multi_serving/view_cache.rs`, lane)", gated by a trace check of `fresh_read_covers` (finding 4).
- Re-key the cache on `(cut, seen-erasure-set)` under U6.
- Update the snapshot paragraph to `3cca8b9d65`.

**Touches the lane?** Yes (W8).

---

## 16. Minor: the "18 kernel areas" list omits kept areas that carry guarantees

RM D.3 lists 18 kernel areas. It omits `certified_checkpoint`, `framing_decoders`, `readback_identity` and `idempotency_window`, which RM itself keeps, assigns to W2 and W4, and links to `Recovery.Image`, G13 and `Core.Resolve`. Either count them as kernel areas, which makes 22 after finding 3 adds none, or say why they are peripheral.

---

## What is minimal and fits

These parts were challenged and survive:
- **One reachability relation with edge suppliers (X4).** RK RL-6 shows any second retention rule is weaker or redundant.
- **The deletion of the ERASE `Hold` (X6/E12).** Nothing reads it.
- **Fence-only safety (U1).**
- **History-time hold expiry**, with an empty liveness tick on idle databases (RK:108).
- **The `prev` chain.** In default mode it is the only detector of an unclean-election rewrite (LF F-5). In Multi it is cheap defence in depth.
- **The Kafka replica topic with broker retention infinite and RTDB trimming it itself (OD-RK9).** This gives G7 for the replica log. Finding 1 extends the same rule to the source log.
