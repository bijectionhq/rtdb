# Critique: executability of the RTDB kernel design (README section G and the boundary section 6 tables)

> **Historical names.** This document predates the EG-W3 cutover.
> `format/src/certified_checkpoint.rs`, `replay_order::admits_checkpoint` and `collect_recovery_file` no longer exist: the block catalog and its checkpoints went in d90bf7cfbc and 8075cc1083, and storage collection is now reachability through `DomainStorage::collect`.
> Passages that name them describe the design as it was planned, not current code; the Verus area `certified_checkpoint` survives over `replication/src/catalog_cut.rs`.

2026-12-02. Lens: can the wave in `README.md` section G be launched as written, and can every gate be run and decided without Gradle or workspace builds?

**What was read.**
- This directory: `README.md` (all of it), the section 6 implementation tables and Codex-lane maps of `1-logfold.md`, `2-reclamation.md`, `3-temporal.md`, `4-compaction.md`, `5-fencing.md`, `6-erasure.md`, and parts of `00-guarantees.md`.
- Logkeeper: `/Users/sachaichbiah/code/lk-kernel-design/verification/kernel/{README.md (C.1, F, G, G.5), DECISIONS.md}`, `verification/link/{README.md,translate.py}`, `verification/lean/{lakefile.toml,lean-toolchain,lake-manifest.json}`.
- RTDB, only through git at `origin/main`. **`origin/main` is now `3cca8b9d65`**, not `5864491a16` as `README.md` line 18 says. One more lane commit landed (`3cca8b9d65 perf(node): coalesce concurrent fresh_view refreshes`), so the drift from `79843c049f` is 48 files.
- Nothing was built or run. No repository was changed.

**Severity.** *Blocking*: the wave cannot start, or two agents will edit the same file, until this is fixed. *Important*: a gate or step will pass vacuously, fail for reasons unrelated to the change, or run in the wrong order. *Minor*: a wrong citation or a small gap.

| # | Severity | Title |
| --- | --- | --- |
| 1 | blocking | The whole `rtdb-db` crate is Multi code, but W2 and W6 own parts of it as "Lane: no" |
| 2 | blocking | Workstream deliverables include lane steps, Logkeeper steps and W1 steps; nothing says G.2 overrides boundary section 6 |
| 3 | blocking | Logkeeper launched its wave with Custody-only guards, and its W9 lane owns RTDB's `journal-logkeeper` (OWNER DECISION) |
| 4 | blocking | File ownership is not disjoint: about 40 cross-owner edits, no default owner, no registration-line rule |
| 5 | important | Verus areas compile production files owned by other workstreams, and their controls are find-and-replace strings |
| 6 | important | Several gates pass vacuously or are refused by the local guard |
| 7 | important | The phase order contradicts the boundary dependencies |
| 8 | important | The model inventory is incomplete, and deletions of retired code are missing |
| 9 | important | `verification/run.py` is a 5,154-line monolith that every retirement must edit |
| 10 | important | The proto files belong to the JVM core, so deleting messages breaks the Gradle build (OWNER DECISION) |
| 11 | important | Allium specs have no owner, although `AGENTS.md` requires them in the behaviour commit |
| 12 | important | The shared Rust kernel types and the crate dependency graph have no owner |
| 13 | important | No moratorium on the Codex lane, and the "drift is irrelevant" claim is wrong (OWNER DECISION) |
| 14 | important | Toolchains and the build host are not pinned |
| 15 | important | Verus and link feasibility is not inventoried before link names are promised |
| 16 | important | Differential fixtures can go stale without any gate noticing |
| 17 | minor | Stale snapshot and line citations |
| 18 | minor | Wrong source paths in D.1 |
| 19 | minor | Workspace manifest and `Cargo.lock` handling |
| 20 | minor | The W9 gate names a script that does not exist; the W5 gate is run by W4 |
| 21 | minor | The clock-type import fence is undefined and contradicts the module plan |
| 22 | minor | Model counts |
| 23 | minor | The sans-IO rule has no gate |

---

## Blocking

### 1. The whole `rtdb-db` crate is Multi code, but W2 and W6 own parts of it as "Lane: no"

**Claim.**
- `README.md` G.2 W2 owns `db/src/replay.rs`, `db/src/journal/**` and `db/src/acknowledged.rs` with "Lane: no".
- W6 owns `db/src/{journal.rs,serving_authority.rs,placement.rs}` with "Lane: no".
- D.2 lists the writer session driver as "`db/src/journal.rs` (default), `db/src/multi.rs` (Multi)".

**Evidence.**
- `rtdb-db` is reachable only through Multi features. `node/Cargo.toml`: `multi = ["dep:rtdb-db"]`. `server/Cargo.toml`: `multi = [... "dep:rtdb-db", "dep:rtdb-stream-journal" ...]`. The other dependents are `multi` and `flight-sql` (`dst` feature).
- `db/src/journal.rs` is the Logkeeper stream wrapper. It imports `rtdb_stream_journal::{Epoch, Genesis, ..., OrderedWriterCut, ..., GrantChange, GrantOutcome}` and defines `Stream { journal: Arc<dyn Journal>, ..., ordered_writer_grants }`. It is not a default-mode driver. The default-mode leader path is `replication/src/{driver,appender,promotion,recovery_promotion,admission_step}.rs`.
- The lane is editing these files now. Since `79843c049f`: `db/src/journal.rs` (`8db5bf9f38`), `db/src/replay.rs` (`8db5bf9f38`, `edd8b6ceb2`), `db/src/lib.rs` (`3cca8b9d65`).
- The boundary designs already say so:
  - `1-logfold.md` step 12 marks `db/src/replay.rs`, `db/src/journal/**` and `db/src/acknowledged.rs` as **[Codex]**, "Yes (re-read `edd8b6ceb2`)".
  - `5-fencing.md` WF9 marks `db/src/journal.rs` as "coordinate", WF10 marks `db/src/replay.rs` as **[Codex]**, and WF11 marks `db/src/serving_authority.rs` as **[Codex]**.
- `db/src/journal.rs` declares `mod record_frame; pub(crate) mod replay_order;`. W6 would own the parent module and W2 its children.

**Fix.**
- Assign all of `rust/crates/db/**` to W8 (the lane).
- Move the W2 items "Multi replay onto the kernel" (LF steps 12–13) and the W6 items WF9–WF11 into W8's deliverables, each after the matching kernel's additive phase.
- Replace the D.2 "Writer session driver" row with two rows:
  - default mode: `replication/src/{driver,appender,promotion}.rs`, owned by W2, which calls `tenure::session::step` on W6's request (finding 7);
  - Multi: `db/src/{journal,multi}.rs`, owned by W8.
- Change W6's gate `cargo test --locked -p rtdb-db journal` to a W8 gate.

### 2. Workstream deliverables include lane steps, Logkeeper steps and W1 steps; nothing says G.2 overrides boundary section 6

**Claim.** The G.2 deliverables are whole boundary step ranges: W2 "LF steps 1–16", W4 "B3 steps S0–S18", W5 "B4 steps S0–S18", W6 "B5 steps WF0–WF15", W7 "ER steps E-S0–E-S13", and W3 "RK primitives". All of them are "Lane: no".

**Evidence.** The ranges contain steps that the boundary files mark as lane work, or that belong to another workstream:

| Deliverable | Steps the boundary marks **[Codex]** or "Yes" | Steps that belong to another workstream |
| --- | --- | --- |
| W2 = LF 1–16 | 12, 13, 14 (callers), 16 (`db/src/multi/pipeline.rs`); the `node` parts of 6, 9 and 10 | LF 1 (package skeleton) and LF 3 (link tool) are W1's under X1 |
| W3 = RK | S11 (`node`), S12, S13; S8 call sites | S3 edits `maintenance/src/{publication,merge}.rs` and `index/src/trie_catalog.rs` (W5) |
| W4 = B3 S0–S18 | S13, S14, S15, S16, S17 | S1 creates the lakefile with toolchain **v4.36.0** and S9 creates `verification/link/**` (both W1's under X1) |
| W5 = B4 S0–S18 | S9 ("entirely") | S0 adds `run.py --only`, which collides with W1's `run_area.py` |
| W6 = WF0–WF15 | WF8–WF12 (README already moves WF8 to W8) | WF7 is in the Logkeeper repository |
| W7 = E-S0–E-S13 | the `node` part of E-S8; E-S9, E-S10, E-S11; the `node` and `server/src/multi` parts of E-S12 | E-S1 creates `verification/lean/erase_projection.py`, which X1 says is never built |

- `2-reclamation.md` S0–S1 and `6-erasure.md` E-S0 still put Lean under `verification/lean/RTDB/`. X1 corrects this only in the README.
- `2-reclamation.md` S11 still says "erasure `Hold` + `clip` at `t_e + D`". X6 and X7 delete both.
- An agent briefed with "LF steps 1–16" will read section 6 of `1-logfold.md` and take its "Files (owner)" column as its authority.
- Logkeeper solved the same problem explicitly (`lk-kernel-design/verification/kernel/README.md` G.1 and G.2b): "G.2 supersedes every boundary §6 ownership column", "The boundary §6 tables are work lists, not ownership", and it gives a step→workstream map.

**Fix.**
- Add a section G.2b with one row per boundary step: the step, its workstream, and whether it is dropped or rewritten by an X-row. For example, "RK S11 → W8, rewritten by X6/X7", "B3 S1 → W1 (toolchain 4.35.0 per X1)", "B3 S9 → W1".
- State in G.1: "G.2 and section 0 override every section 6 file list, path and toolchain. Section 6 tables are work lists."
- Remove lane steps from W2–W7, and list them in W8 with their kernel prerequisite.

### 3. Logkeeper launched its wave with Custody-only guards, and its W9 lane owns RTDB's `journal-logkeeper` — OWNER DECISION

**Claim.**
- G.3 Phase 0 says "LK owner agrees U3 (LA-13, LA-17)".
- W8 owns `rust/crates/journal-logkeeper/**` and must "wire `tenure::session` and `FencedLog` over the LK adapter with `Guard`".
- LA-13 says the Writer-seal guard "disagrees. Joint decision U3".

**Evidence.**
- `lk-kernel-design/verification/kernel/DECISIONS.md` (2026-12-02) applies every LK recommendation and launches the wave: "every checkpoint listed there is cleared".
  - U14 is applied as "(d) Custody tenure plus the keeper-enforced quiet guard". LK README G14: "A Custody grant fences only a writer quiet for `quiet_ms`".
  - Writer seals stay unguarded. U14 is one of LK's Phase 2 launch decisions ("Before Phase 2 (any Rust type lands): U0, U1, U5, U10, U13 and U14").
- U24 is applied as "(c) A W9 RTDB adapter that starts against the Phase 2 types". LK README G.2 W9: "Owns: RTDB `rust/crates/journal-logkeeper/**` and the call sites listed in G.5".
- LK G.5 lists those call sites: `db/src/journal.rs:226-234`, `server/src/multi/activation/recovery.rs:1271-1283`, `multi/src/application/disposal.rs:428-440`, `server/src/multi/portable_backup/recovery_lag.rs:52`, `crates/multi/src/main.rs:251`.
- LK G.5 also says "Managed grants (U0(b)) → `Lease`/`WriterRelease` records". That is the opposite of RTDB U3(b), which deletes the in-stream `Lease` (E1, LA-17).

**Consequence.** Three agents own the same files: RTDB W8, the Codex lane, and LK W9. The LK lane is already building an adapter around `Lease` records and unguarded Writer seals, which RTDB U3(b) deletes. LK's Phase 2 types (the `seal` signature) will freeze without `guard` unless the LK owner reopens U14 now.

**OWNER DECISION (joint with the Logkeeper owner).**
- (a) Reopen LK U14 before LK Phase 2 types merge: add `guard: None | Quiet{ms}` to `seal` (RTDB X15). Re-scope LK W9 to the RTDB design: `Release{to?, retire}`, no `Lease`. Make LK W9 the single owner of `journal-logkeeper/**`, while the RTDB lane owns the `db`/`server`/`multi` call sites.
- (b) Keep LK U14(d). RTDB takes B5's option (a): `Lease` records stay as a *liveness* input only, never as a safety premise, and RTDB re-derives L1/L2 under A-sync. LK W9 proceeds as written.
- (c) Defer the Multi takeover switch until after LK R, and add the guard in a second LK change.
- **Recommend (a)**, because it is the only option that keeps the README's strongest takeover guarantee (G14 bounded by `q_W`, inherited from LK-T K1/K2), and its cost is lowest before LK Phase 2 lands.
- Whatever is chosen, G.2 must name **one** owner for `journal-logkeeper/**` and for each LK G.5 call site, and G.3 Phase 0 must say "before LK Phase 2", not "Phase 0".

### 4. File ownership is not disjoint: about 40 cross-owner edits, no default owner, no registration-line rule

**Claim.** G.1: "Disjoint file ownership. A file has exactly one owner. Another workstream that needs a change asks the owner, through an API the owner exposes."

**Evidence.** The section 6 tables that the deliverables point to edit files G.2 gives to another workstream. These edits are not API calls: they are deletions and rewiring inside the file.

| File (`rust/crates/` omitted) | G.2 owner | Also edited by (boundary step) |
| --- | --- | --- |
| `replication/src/driver.rs` (3,208 lines) | W2 | W5 (B4 S8, S11), W6 (WF4, WF5), W7 (E-S7 `driver/default_erasure_runtime.rs`) |
| `tx/src/transact.rs` (2,629 lines) | W4 | W2 (LF 11, 14), W7 (E-S5) |
| `query/src/scan.rs` (7,774 lines) | W4 | W5 (B4 S5 heap key, S12 test), W7 (E-S8) |
| `index/src/trie_catalog.rs` | W5 | W2 (LF 6), W3 (RK S3, S6) |
| `index/src/partition.rs` | W5 | W3 (RK S7 "invert `partition.rs:727`") |
| `maintenance/src/{publication,merge}.rs` | W5 | W3 (RK S3 allocation sites), W7 (E-S4) |
| `maintenance/src/retirement_intent.rs` | W5 | W3 (RK S7) |
| `storage/src/log/**` | W3 | W2 (LF 9), W6 (WF4), W7 (E-S6 `log/local/erasure.rs`) |
| `storage/src/{io_region,cache}.rs` | W3 | W7 (E-S8) |
| `kafka/src/**` | W2 | W3 (RK S9), W7 (E-S6) |
| `server/src/config/{mod,node}.rs` | W5 | W3 (RK S10: `garbageLifetime`, `readLifetime`) |
| `tx/src/resolver/**` | W4 | W3 (the `footprint_grant_order` area includes `tx/src/resolver/footprint_grant.rs`; D.3 merges it into `reclaim_kernel`) |
| `verification/verus/idempotency_window/**` | W4 | W7 (E-S5), W1 (link target `Core.Resolve`) |
| `index/src/branches/**` | none (E26: W9 "with the Store owner") | W4 (B3 S15), and the lane (`3cca8b9d65` edited `index/src/branches.rs`) |

**Paths no workstream owns,** although boundary steps edit them:
- `format/src/{keys,cow_tree,envelope*,log*,metadata,catalog,lib,entity_directory,entity_history,publication_identity,certified_checkpoint}.rs`;
- most of `replication/src` (`state`, `promotion`, `logs`, `appender`, `serving*`, `default_erasure*`, `table_replay`, `snapshot_replay`, `fact_history`, `catalog_cut`, `replay_progress`, `readback_identity`, `replay_floor`, `checkpoint_discovery`, `applied_prefix`, `repair_decision`, `sql_survivor*`, `replay_closure*`, `retirement_receipt`, `maintenance_class`);
- `maintenance/src/{retention,job,driver,artefact,edges}.rs`, `maintenance/src/lib.rs`;
- `tx/src/lib.rs`, `tx/src/transact/**` other than `custody_*`;
- `types/src/lib.rs`, `types/src/term.rs`;
- the `directory`, `flight-sql`, `s3`, `config`, `vector`, `plan` and `conformance/src/simulation` crates;
- `verification/{results,traces (other than temporal.tsv),ordered-index/{domain,seek}.rs}`.

**Shared registration files** with one owner and many writers:
- `verification/rtdb/RTDB.lean` and `lakefile.lean`: every workstream adds modules.
- `verification/rtdb/link/{specs.json,mappings.py}`: D.4 calls them "shared"; LF 4 and B4 S4 edit `specs.json`.
- `verification/tla/RTDB.tla`: every fragment step (LF 15, RK S14, B4 S18, WF14, E-S13) instantiates its fragment there.
- `rust/Cargo.toml` `[workspace.dependencies]` and `rust/Cargo.lock`.
- The parent `mod` lines in `replication/src/lib.rs`, `maintenance/src/lib.rs`, `tx/src/lib.rs`, `storage/src/lib.rs`, `db/src/journal.rs`.

**Fix.**
- Copy Logkeeper's G.1 rules (LK README G.1 plus DECISIONS "Registration lines"):
  - "A path not listed belongs to W*k*." Pick W9 for docs and models, and an integration owner for Rust.
  - "The owner of a new child adds its own registration line (`mod x;`, an aggregator `import`, a `specs.json` entry, an `RTDB.tla` `INSTANCE`, a `[workspace.dependencies]` line) and rebases to resolve conflicts".
- For the four hot files (`replication/src/driver.rs`, `tx/src/transact.rs`, `query/src/scan.rs`, `index/src/trie_catalog.rs`):
  - add a **tidy-first carve** in phase 1, by its owner, that splits out the regions other workstreams need into separate files (for example `driver/{claim,ack,erasure,catalog_apply}.rs`, `scan/{basis,heap_key,erase_gate}.rs`);
  - then assign each new file to its user.
- Generate the ownership table mechanically, as the union of every section 6 file list. Make it a G.2 appendix, and check it with a script that fails on any path with zero or two owners.

---

## Important

### 5. Verus areas compile production files owned by other workstreams, and their controls are find-and-replace strings

**Evidence.**
- `verification/run.py` `verify_verus` (l.110–173) copies every `#[path = "..."]` file of an area into a scratch directory. Each control then calls `replace_once(file, find, replace)`, and the run fails if `find` is absent.
- Any edit to an included file can therefore break another owner's area. The includes (from `git show origin/main:verification/verus/<area>/*.rs`) give these cross-owner pairs:
  - `retained_watch_journal` (a Store area, moving out under E26) includes `crypt/src/aad.rs` (W7's `envelope` work) and `db/src/journal/record_frame.rs`.
  - `retained_watch_ack` includes `db/src/acknowledged.rs`, whose position guards LF step 12 deletes.
  - `native_append_projection` (Store, moves) and `framing_decoders` (kept, W2) both include `format/src/envelope/{decoder,log_headers,wire}.rs`. LF step 8 (the `prev` field) and B3 S15 edit the envelope.
  - `hosted_checkpoint_replay` includes `tx/src/transact/checkpoint_input.rs` (LF step 14).
  - `replica_admission` (W2) includes `replication/src/promotion.rs` and `types/src/term.rs`, which W6 edits in WF4.
  - `member_probe`, `holder_handoff`, `replay_admission` and `replay_deadline` include `multi/src/**`. `replicated_terminal_disposal` includes `db/src/multi/retirement/decision.rs`, `multi/src/application/disposal/decision.rs` and `server/src/multi/activation/retirement/decision.rs`. These are all lane files, but G.2 gives the areas to W6 and W7.
  - `ordered_replay` includes `node/src/ordered_index/replay_coverage.rs` (lane), but W5 owns the area.
  - `live_row_address` (unowned, "kept") and `live_iid_contents` (W5) both include `index/src/row_address.rs`.

**Fix.**
- Rule: **an area is owned by the owner of its included files.** If they have several owners, the area's `area.json` controls are co-owned, and every commit that touches an included file must update the controls and re-run the area.
- Add to W1's `run_area.py` a mode `--affected <commit-range>` that computes affected areas from the `#[path]` closure. Make that the Verus gate of *every* Rust commit, not only of the owner's areas.
- Reassign `ordered_replay`, `member_probe`, `holder_handoff`, `replay_admission`, `replay_deadline` and `replicated_terminal_disposal` to W8.

### 6. Several gates pass vacuously or are refused by the local guard

**Evidence.**
1. **Zero-test filters.** Many gates name tests that do not exist yet: `-p rtdb-query erased_under_view`, `-p rtdb-index publish`, `-p rtdb-maintenance eraser`, `-p rtdb-replication recovery`, `-p rtdb-fold differential`. `cargo test` with a filter that matches nothing exits 0. Logkeeper's `gate.py` "fails any `cargo test` whose summary reports zero tests run" (LK README G.0). RTDB's README has no such check.
2. **Feature-gated code.**
   - `server/src/lib.rs:13` has `#[cfg(feature = "multi")] pub mod multi;`.
   - `node` gates Multi on `multi = ["dep:rtdb-db"]`.
   - `db/src/multi.rs` puts tests behind `#[cfg(feature = "dst")]` (l.224, l.238, …).
   - So the W8 gates `cargo test --locked -p rtdb-server multi::activation` and `-p rtdb-node <filter>`, and W6's `-p rtdb-db journal`, compile none of the Multi code without `--features multi` or `dst`. `5-fencing.md` WF10 gets this right (`-p rtdb-db --features dst multi::tests`); the README dropped it.
3. **The local guard.** `verification/PROGRAMME.md` l.14: "Start every such command with `BIJECTION_LOCAL_EXECUTION=owner-authorized` as its first token; a leading `cd` makes the guard hook refuse". The README requires this only for `run.py` (G.1). Gates (i)–(iii) omit it.
4. **No consumer compile.** Gate (i) is "crate-scoped". A change to `types`, `format`, `tx` or `temporal` (B3 S15 changes `EventHeader`; LF 8 changes the envelope) is not compiled in any dependent crate. `AGENTS.md` "Stakes": "'It compiles in the module I changed' is not verification". `2-reclamation.md` S8 had "`cargo check --locked -p` for each consumer crate found by `git grep`"; the README dropped it.
5. **CI does not catch it either.**
   - `.github/workflows/build.yml` `native-rust-test` tests only `rtdb-tx rtdb-query rtdb-node`, `rtdb-pgwire rtdb-flight-sql rtdb-ffi rtdb-format`, and `rtdb-conformance rtdb-simulation`, all with default features. No workflow runs Lean, Verus or TLC.
   - 62 of the last 200 `origin/main` commits carry `[skip ci]`, including `5864491a16` and `c195f7ae08`.
   - Memory `m1-qualification-host.md`: on 2026-11-25, RTDB main did not compile because every commit carried `[skip ci]`.
   - C.2 calls its rules "CI, owned by W1", but no CI runs them.

**Fix.**
- Add `verification/rtdb/gate.py <W> <step>` (owned by W1, modelled on LK `verification/wave/gate.py`). It should:
  - prefix every command with `BIJECTION_LOCAL_EXECUTION=owner-authorized`;
  - fail any `cargo test` that runs zero tests;
  - require an explicit `--features` list per gate;
  - run `cargo check --locked -p <dep>` for every reverse dependency from `cargo metadata` (crate-scoped, so allowed by `AGENTS.md`);
  - run `run_area.py --affected` (finding 5);
  - write `verification/rtdb/evidence/<W>-<step>.md` with the SHA, host, commands and exit codes.
- Forbid `[skip ci]` on wave commits.
- Add a CI job that builds the new crates (`rtdb-fold`, `rtdb-reclaim`, `rtdb-tenure`, `rtdb-keystore-file`), `rtdb-db --features dst`, and `rtdb-server --features multi`, plus `lake build RTDB` with the axiom audit.

### 7. The phase order contradicts the boundary dependencies

**Evidence.**
- G.3 Phase 4 is "W2 (replication) → W3 (collector) → W5 (compactor) → W7 (eraser) → W6 (default driver)". But:
  - LF step 6 (restore purity) runs "after the reclamation boundary deletes the garbage window", which is RK S7, W3's switch. So W2's switch needs W3's switch first.
  - LF step 9 (delete `BlockBoundary`, announce-after-durable) needs X12 ("a default-mode block appends its `Publish` records, then one `Announce`"). `Publish` is B4 S6–S8, W5's catalog record replacing `TriesAdded`/`FlushBlock`. So W2's switch needs W5's record first.
  - B4 S15 follows RK S7; B4 S10 follows RK S3; ER E-S1 follows RK S2. These agree with the README.
- G.2 W6: "Order: after W2's readiness". G.3 Phase 2 runs W6 in parallel with W2.
- `replication/src/driver.rs` is edited in sequence by LF 7/8/9/16 (W2), B4 S8/S11 (W5), E-S7 (W7) and WF4/WF5 (W6). The phase order does not serialize these edits.
- The critical path "W1 step 1 → W2 → W6 → W8" omits the real long pole: LK's whole wave up to R (U14 pin), plus finding 3.

**Fix.**
- Replace G.3 with a step-level DAG over the G.2b rows from finding 2. The minimum edges are:
  - RK S7 → LF 6;
  - B4 S6–S8 → LF 9;
  - LF 4 → WF4;
  - LF 7 → B4 S8 → B4 S11 → E-S7 → WF5 (`driver.rs`);
  - RK S2 → E-S1;
  - LK Phase 2 types → W8 adapter;
  - LK R → W8 pin.
- Derive the phases from that DAG.

### 8. The model inventory is incomplete, and deletions of retired code are missing

**Claim.** C.4 is titled "Existing models: retire, keep or port (all nine tools)". D.3 gives "Verdicts for all 76 existing areas".

**Evidence.**
- **Lean, `verification/lean`.** 27 of the 71 `.lean` files appear nowhere in the README: `BasisTokens`, `DelegatedScan`, `ExplicitSession`, `GenerationRetention`, `LimitOpen`, `LiveRowAddress`, `MemoryAdmission`, `MonotoneReferenceManifest`, `ObservedClockAndRetry`, `OuterJoin`, `PackPublicationObservation`, `PartitionedTopK`, `ProgressWait`, `ReadBackIdentity`, `ReadIndexFrontiers`, `ReaderRetention`, `ReplicaHoldClose`, `ResidenceReaderRetention`, `RetirementCertificate`, `RunEncoding`, `SearchMemberBounds`, `SearchWindows`, `SharedPlans`, `SharedReferenceRevision`, `SnapshotOwnership`, `TableSlugs`, `TypeJoin`. Each has a `verify_*` case in `run.py` (for example l.893 `verify_basis_tokens`, l.1088 `verify_snapshot_ownership`).
- **Lean, `verification/multi`.** `GatewayReplay`, `IdempotencyWindow`, `TemporalProjection` and `WorkerRoster` have no verdict.
- **Lean, `dev/lean`.** It holds 9 files, not 2: `CheckpointReplay`, `CheckpointTrim`, `IdempotencyWindow`, `Quorum`, `Recency`, `RepairBoundary`, `TemporalCeiling`, `TemporalHistory`, `TemporalProjection`.
- **TLA, `dev/tla`.** `RTDBDeletion.tla` has no verdict.
- **TLA, `verification/tla`.** 26 of the 97 modules match neither a name nor a glob in C.4: `CacheGeneration`, `CheckpointPackEvidence`, `DelegatedScan`, `ExactMarkerSettlement`, `ForkPublication`, `FragmentResidence`, `FrozenReceiptCut`, `JournalProvenance`, `LineageRetirementAdmission`, `MonotoneReferenceManifest`, `OffloadedReplicaReclamation`, `OrderedReaderRelease`, `PackPublicationObservation`, `PublicationTagIdentity`, `PublicationVersion`, `ReplicaHoldLifecycle`, `ReplicaTrimArchive`, `ResetRetirement`, `ResidenceCompositionReplay`, `ResidenceReaderRetention`, `ResidenceRetirement`, `RetainedReleaseReceipt`, `SharedReferenceRevision`, `SourceRetirementSettlement`, `SystemClock`, `UnversionedRetirement`.
- **Tools.** Many TLA modules are checked by **Apalache** (`run.py` l.3651–3750: `ExactMarkerSettlement`, `SystemClock`, `PublicationVersion`, `ResidenceRetirement`, `SourceRetirementSettlement`, …), not TLC. Apalache and AutoHyper are tools in their own right. "Nine tools" undercounts them, and the consolidation target ("TLC allowed for bounded exploration") needs an explicit Apalache verdict.
- **D.3 contradictions.**
  - `replayed_reset` is "Kept and re-linked", but its only included file `index/src/replayed_reset_epochs.rs` is deleted by B4 S10.
  - `retired_store_range` and `root_store_tombstone` are "Merged into `reclaim_kernel`", but they include `index/src/branches/store/{page,range,effect_key,replayed_row}.rs` and `tx/src/transact/{store_writer/close_cut,publication}.rs`. That is Store code, which E26 moves out.
- **D.3 inferences are resolvable.** The README says ten areas are "inferences from area names". The `#[path]` includes settle them:
  - `limit_bounds` → `query/src/limit_bounds.rs`;
  - `shared_plans` → `plan/src/lookup_replay.rs`, `query/src/shared_plan_entries.rs`;
  - `sql_resolution_candidate` → `tx/src/resolver/resolution_candidate.rs`;
  - `maintenance_class` → `replication/src/maintenance_class.rs`;
  - `live_row_address` → `index/src/row_address.rs`;
  - `retained_control_position` → `query/src/settings/retained_position.rs`;
  - `native_append_projection` → `format/src/envelope/*`;
  - `hosted_store_read_clock` → `flight-sql/src/v1/store/read_reply.rs`;
  - `hosted_transaction_evidence` → `node/src/node/transaction_evidence.rs`;
  - `replay_admission` → `multi/src/replay_admission.rs`.
- **Missing code deletions.** Areas "retired with their mechanism" leave their production code with no deletion row in section E and no owner:
  - `tx/src/hosted_control/direct_plan.rs` (`direct_archive_plan`);
  - `tx/src/resolver/{prepared_landing_basis,owned_flight_decision}.rs`, `tx/src/control_order.rs` and `index/src/prepared_order.rs`;
  - `format/src/stage_journal.rs` and `types/src/journal_evidence.rs` (`sealed_stage_audit`);
  - `node/src/node/{transaction_evidence.rs,owned_changes/group.rs}`;
  - `flight-sql/src/v1/store/read_reply.rs`;
  - `db/src/multi/replay_protection/decision.rs` and `storage/src/read_drain_decision.rs` (`hosted_replay_custody`).

**Fix.**
- Generate C.4 and D.3 from the tree: one row per file under `verification/{lean,multi,ordered-index,tla,alloy,maude,mcrl2,hyperltl,smt}`, `dev/{lean,tla}` and `verification/verus/*`, with the `#[path]` closure for each Verus area. Add a W9 check that fails if any model file lacks a row.
- Add section E rows, each with an owner, for every production file that only a retired area verifies.
- Add an Apalache row: port each Apalache invariant to TLC configurations of the fragment, or to Lean, then remove the Apalache arguments from `run.py`.

### 9. `verification/run.py` is a 5,154-line monolith that every retirement must edit

**Evidence.**
- Lean and TLA models are hard-coded `verify_*` functions (`run.py` l.176–1764 and the Apalache block l.3651ff). Only Verus areas are discovered by glob (`verification/verus/*/area.json`, l.111).
- G.2 gives `run.py` to W9 ("argument slimming only"). But:
  - W1 "adds per-area entry points" (C.4 Runner row);
  - B3 S3 and S5 edit it (the temporal block l.2172–2246 and `--only`);
  - B4 S0 adds `--only`;
  - LF 7 and 15 remove deleted areas from its "registry";
  - every port-then-retire in C.4 must remove a `verify_*` case.

**Fix.** Make W1's first deliverable a registry conversion: one `verification/cases/<model>.json` per model (tool, files, theorems, controls), discovered by glob like Verus areas. Deleting a model then means deleting its files and its case file in one commit by the model's owner, with no cross-owner edit. Give `run.py` to W1. Drop `run.py --only` (B3 S5, B4 S0) in favour of `run_area.py`.

### 10. The proto files belong to the JVM core, so deleting messages breaks the Gradle build — OWNER DECISION

**Claim.**
- E8 deletes `BlockBoundary` and the `TablesRetired` wire record in "`format/src/journal.rs`, `replica-log.proto`".
- B4 S6 replaces `TriesAdded` and `FlushBlock` in `log.proto`, saying "no Gradle task is run".

**Evidence.**
- The protos are `core/src/main/proto/xtdb/log/proto/{log,replica-log}.proto`, a JVM module. `rust/crates/format/build.rs` l.25–26 reads them from there.
- The JVM core uses the messages: `core/src/main/kotlin/xtdb/{api/log/ReplicaMessage.kt, api/log/SourceMessage.kt, compactor/Compactor.kt, indexer/BlockCutter.kt, indexer/FollowerLogProcessor.kt, indexer/LeaderLogProcessor.kt, indexer/PendingBlock.kt}` and `core/src/main/clojure/xtdb/log_tables.clj`.
- `build.yml` runs `./gradlew test` on every push without `[skip ci]`.
- So the deletion either breaks CI or is never checked, since `AGENTS.md` forbids running Gradle. No workstream owns the protos.

**OWNER DECISION.**
- (a) Fork the two protos into `rust/crates/format/proto/` in a tidy commit, point `build.rs` there, and let the Rust copy diverge. XTDB wire compatibility is not a constraint.
- (b) Retire the JVM core from CI for this repository.
- (c) Keep the messages as deprecated, unused fields.
- **Recommend (a).** Assign the fork commit and both protos to W2, and route B4 S6's record change through W2's registration rule.

### 11. Allium specs have no owner, although `AGENTS.md` requires them in the behaviour commit

**Evidence.**
- `AGENTS.md` "Definition of Done": "You MUST update the Allium specs if you've made changes in the areas they cover". Its table lists `dev/doc/{db,tx,trie-cat,compaction,gc,block-gc}.allium` and `allium/{live-index,log-processor-lifecycle,rtdb-multi,…}.allium`.
- G.2 gives W9 only "`dev/doc/*.adoc` mentions".
- Boundary steps edit the specs:
  - `dev/doc/db.allium`: LF 9, B3 S0, B4 S18, E-S7;
  - `dev/doc/{gc,block-gc}.allium`: RK S7;
  - `allium/{log-processor-lifecycle,rtdb-multi}.allium`: WF0.
- The lane edited `allium/rtdb-multi.allium` in `8db5bf9f38` and `edd8b6ceb2`.

**Fix.** Each `.allium` file is co-edited by the workstream whose behaviour commit changes it, under a "same commit, rebase to resolve" rule. Name one *consistency owner* per spec (W2 `db.allium`, W3 `gc`/`block-gc`, W5 `compaction`/`trie-cat`, W8 `rtdb-multi` and `log-processor-lifecycle`), who reviews it with `allium:weed` at each switch.

### 12. The shared Rust kernel types and the crate dependency graph have no owner

**Evidence.**
- B.1 says the shared values (`Pos`, `Coord`, `Entry`, `Name`, `Owner`, `Epoch`) live in "Rust `rtdb-types` plus `rtdb-fold::history`".
- W1 owns only Lean. "They may stub against a frozen `Entry` signature published in the first commit" refers to a Lean signature.
- No workstream owns `types/src/lib.rs` or a new `types/src/kernel.rs`.
- The crate graph is implied but never stated:
  - `fold` implements `reclaim`'s edge-supplier trait (fold → reclaim);
  - `tenure` calls `fold::readiness` (tenure → fold);
  - `query` calls `lease::valid` and `erase::withheld` (query → tenure, reclaim);
  - `crypt`'s `KeyService::destroy` takes `Condemned<Key>`, whose "private constructor [is] in `reclaim`" (`6-erasure.md` l.215; crypt → reclaim);
  - `storage` deletes only with a `Grant` (storage → reclaim);
  - `index` implements `life_edges` (index → reclaim).
- This graph is acyclic only if `rtdb-reclaim` depends on nothing but `rtdb-types`. Today `crypt` depends only on `rtdb-types`, and `index` and `maintenance` already depend on `temporal`.

**Fix.**
- W1 also owns `types/src/kernel.rs` (the Rust mirror of `RTDB.Core.History`'s shared values) and lands it in phase 1 next to the Lean signature.
- Publish the crate DAG in B.0: `types ← {temporal, reclaim} ← {fold, crypt, storage, index} ← {tenure, maintenance} ← query ← …`.
- Add a `cargo metadata` test in `rtdb-reclaim` and `rtdb-fold` that fails on any forbidden edge.

### 13. No moratorium on the Codex lane, and the "drift is irrelevant" claim is wrong — OWNER DECISION

**Claim.** `README.md` l.19–21: most of the drift is the ordered writer grants, which U3 reverts; the rest is Store address-close work; "No other conclusion in this file depends on the drift".

**Evidence.**
- Since `79843c049f` the lane has also landed:
  - `edd8b6ceb2` "integrate historical recovery": `db/src/replay.rs` +125, `journal-logkeeper/src/lib.rs`, `flight-sql/src/dst.rs` +131. This is LF step 12's file, and LF says to "re-read `edd8b6ceb2`".
  - `8cfea72136`: `storage/src/object_store.rs` (a W3 file, RK S8) and `s3/src/versions.rs` (E-S12).
  - `3cca8b9d65`: `node/src/multi_serving/view_cache.rs` (+319) and `db/src/multi.rs`.
  - Extensions of E9's deletion targets: `server/src/multi/portable_backup/held_objects/**` and `staged.rs`.
- `5-fencing.md` §6 asked that "the Codex lane should add no new writer-opening path, lease constant, permit use or grant type" until OD-WF-1, -2 and -4 are decided. `8db5bf9f38` added a grant type after the designs' pin.
- E2 "revert" lists `4c85434948`, which is only a Logkeeper pin bump (`Cargo.toml`, `Cargo.lock`). Reverting it would roll back Logkeeper fixes. Later commits (`3cca8b9d65` on `db/src/multi.rs`) build on the grant commits, so a plain `git revert` will not apply.

**OWNER DECISION.**
- (a) Freeze the lane on the E-table targets (grants, `Lease`/`renew`, `portable_backup` held projections, permit and custody paths) until W8 starts.
- (b) No freeze; W8 re-censuses at launch.
- **Recommend (a)**, with a launch census like LK W8.0 ("re-base census assigns the files that changed after the snapshot").
- Replace E2's "revert" with a forward deletion commit, and keep the Logkeeper pin bump.

### 14. Toolchains and the build host are not pinned

**Evidence.**
- Gate (iii) runs `verus` with no version or location.
- `verification/README.adoc` l.99 pins "Verus 0.2026.11.20.9da409b with Rust 1.100.0 and Z3 4.16.0". `PROGRAMME.md` l.15 puts the toolchain in `/private/tmp/rtdb-formal.QMjPSJsX`, which no longer exists on this host.
- A matching Verus is at `/Users/sachaichbiah/code/codesign-agents/tools/verus` (`--version`: 0.2026.11.20.9da409b).
- `~/.elan/toolchains` holds only `leanprover--lean4---v4.35.0`. The existing `verification/lean` models run under 4.36.0 (`PROGRAMME.md` l.15, VR l.99). So the release gate `run.py` needs both toolchains during the transition, and one of them is missing.
- There is no host sheet. Logkeeper's G.0 names hosts, a probe script (`df`, tool versions) and an `LK_TOOLS` variable, and memory `m1-qualification-host.md` records the guarded-cargo setup on the M1.

**Fix.**
- Add a G.0 "Toolchain and host" section:
  - `RTDB_TOOLS` (Verus `0.2026.11.20.9da409b`, Z3 4.16.0, `tla2tools.jar` version, Java 21);
  - Lean 4.35.0 for `verification/rtdb`, and 4.36.0 kept only for not-yet-retired `verification/lean` models;
  - a probe command;
  - the build host.
- Make `gate.py` (finding 6) read `RTDB_TOOLS`.

### 15. Verus and link feasibility is not inventoried before link names are promised

**Evidence.**
- The ported link translator accepts a fixed subset. `lk-kernel-design/verification/link/translate.py` raises `Unsupported` on anything else; its types are `Seq`→`List`, `Map`→`PartialMap`, and `Set`/`ISet`→predicates (README "Representations").
- D.4 promises links for:
  - `publish` over `TableCat` (today `index/src/trie_catalog.rs` uses `imbl::OrdMap` and `BTreeMap<Shard, ShardValue>`);
  - `reach` (a transitive closure);
  - `merge_step` over a heap of pieces;
  - `summarize` over `PageSummary`.
- `imbl` has no Verus specifications. `run.py` handles foreign types through `verification/verus/foreign_contracts/leaves.json`.
- Logkeeper keeps a per-declaration `inventory.md` recording "unsupported syntax and projection gaps".

**Fix.** Before the link names in D.4 are fixed, add a W1 step: a link inventory per kernel area that records, for each spec function, whether it is in the emitter subset, which `mappings.py` projections it needs, and which foreign contracts it needs (`imbl::OrdMap`, `BTreeMap`). Areas that fail move to a Verus-friendly representation in their tidy commit, or link only their executable `Exec` twin, by differential test.

### 16. Differential fixtures can go stale without any gate noticing

**Evidence.**
- W2's gate is "`cargo test --locked -p rtdb-fold differential` against Lean `Recovery/Oracle.lean` JSON fixtures".
- W3 and W7 have the same pattern, and B4 S17 uses "`lake env lean --run` differential equal on the recorded corpus".
- A `cargo test` cannot run Lean. If a Lean definition changes and the committed fixtures are not regenerated, the Rust test still passes against the old oracle.

**Fix.** Add a W1 command, `lake exe rtdb-oracle --emit <area> > fixtures/<area>.json`, and make every differential gate run it and then `git diff --exit-code fixtures/`.

---

## Minor

### 17. Stale snapshot and line citations

- `README.md` l.18–19: `origin/main` is `3cca8b9d65`, and the drift is 48 files.
- E1: `fn renew` is at `db/src/multi.rs:803` on `origin/main`, not l.714 (l.714 is its position at `79843c049f`).
- C.4 says "10 `.lean.in` projections (13 at `origin/main`)". There are 11 at `79843c049f` and 14 at `origin/main`.

### 18. Wrong source paths in D.1

- `framing_decoders` verifies `format/src/envelope/{decoder,log_headers,wire}.rs`, not `format/src/journal.rs`.
- The IID partition area verifies `trie/src/{partition_step,leaf_split_step}.rs`, not `index/src/partition.rs`.
- `idempotency_window` verifies `tx/src/{idempotency_window,guard_attribution}.rs`. `tx/src/receipts.rs` does not exist, and D.1 does not mark it as new.
- `receiver_clock` (merged into W6's areas) verifies `directory/src/receiver_clock_step.rs`, in a crate nobody owns. E19 cites `multi/src/receiver_clock.rs`, which is a different file.

### 19. Workspace manifest and `Cargo.lock` handling

- `rust/Cargo.toml` has `members = ["crates/*"]`, so G.1's "W2 adds `fold` … one line each" member lines do not exist. The shared edit is `[workspace.dependencies]`.
- Every gate uses `--locked`. The first gate after adding a crate fails until `Cargo.lock` is regenerated, so the four parallel crate additions (W2, W3, W6, W7) conflict on `Cargo.lock`.
- Serialize the four crate-creation commits as phase 1 skeletons owned by W1: empty crates with their final dependency lists.

### 20. The W9 gate names a script that does not exist; the W5 gate is run by W4

- W9's gate is "`python3 verification/check_consumer_names.sh`-style script". The existing `verification/check_consumer_names.sh` is a bash check for the `bj_` identifier prefix (`.github/workflows/rtdb-consumer-boundary.yml`), and it is not run with `python3`. Name the real script, for example `verification/rtdb/check_retired_names.py` reading the C.4 registry.
- W5's gate includes `-p rtdb-query recency_at_cut`, which "W4 runs". A gate must be runnable by its own workstream. Either W5 adds the test under the registration rule, or the gate moves to W4.

### 21. The clock-type import fence is undefined and contradicts the module plan

- C.2: "Only `RTDB/Serve/Lease.lean`, `RTDB/Multi/Permit.lean` and `RTDB/Erase/Timed.lean` may mention a clock type".
- But `RTDB/Liveness/Takeover.lean` states bounds in `q_W/(1−ρ)` and GST, `RTDB/Writer/Policy.lean` plans on `q_W` quiet, and `Core/History/Time.lean` takes observation times.
- "Clock type" is not defined, so the check is not objective. List the forbidden type names (for example `Micros`, `Instant`, `Rate`) and the allowed modules, including `Liveness/**` and `Writer/Policy.lean`.

### 22. Model counts

- "2 in `dev/lean`" is 9 (finding 8).
- Kani harness files are correctly listed: `columnar/tests/proofs.rs`, `temporal/src/proofs.rs`, `temporal/tests/proofs.rs`, `trie/tests/proofs.rs`, `types/src/position.rs`, `types/tests/proofs.rs`.

### 23. The sans-IO rule has no gate

- B.0 relies on a `clippy.toml` `disallowed-methods` list, but no gate runs `cargo clippy`.
- Add `cargo clippy --locked -p rtdb-fold -p rtdb-reclaim -p rtdb-tenure -- -D clippy::disallowed_methods` to those workstreams' gates (crate-scoped, allowed by `AGENTS.md`).

---

## What would make section G launchable

1. **Decide finding 3 with the Logkeeper owner now.** LK Phase 2 types are the deadline.
2. **Re-draw the lane boundary.** All of `rtdb-db`, plus `journal-logkeeper` as decided in finding 3, goes to W8 or LK W9, and lane steps are removed from W2–W7.
3. **Add G.2b and a generated ownership appendix**, with a default owner, registration lines and the hot-file carves (findings 2 and 4).
4. **Make W1's first commits infrastructure:**
   - `gate.py` with the zero-test check, features, the guard prefix, reverse-dependency `cargo check` and `run_area.py --affected`;
   - the model-case registry replacing `run.py`'s hard-coded cases;
   - the toolchain sheet;
   - crate skeletons;
   - `types/src/kernel.rs`;
   - the link inventory.
   (Findings 5, 6, 9, 12, 14, 15 and 19.)
5. **Replace G.3 with the step DAG** (finding 7).
6. **Regenerate C.4, D.3 and section E from the tree** (finding 8).
7. **Get the owner rulings** on the protos (finding 10) and the lane freeze (finding 13).
