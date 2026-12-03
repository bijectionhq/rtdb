# Applied owner decisions and launch overrides

2026-12-02.
The owner asked the coordinator to apply its recommendation on every open decision and to launch the implementation wave without waiting for approval.
This file records what was applied.
It supersedes the "Owner decisions" and phase-checkpoint wording in `README.md` sections F and G: every checkpoint listed there is cleared.

## Decisions (all as recommended in README.md section F)

| ID | Applied |
| --- | --- |
| U1 | (b) The journal epoch is the only safety fence. Leases, grants, permits, directory epochs and clock agreement are liveness only. |
| U2 | (d)(ii) One lazily renewed serving lease: Λ = 30 s per-deployment default, ρ = 1,000 ppm, D = 120 s, D > Λ/(1−ρ)+2ε, G16.5 added, with the amended CG proof rule. |
| U3 | (a), joint with Logkeeper: Logkeeper added `guard: None \| Quiet{ms}` to `seal` before its Phase 2 types (Logkeeper `main` `c27cc702`, `verification/kernel/DECISIONS.md`). G14.2 in Multi is a theorem. |
| U4 | (b) Order, time and coordinates: strictly increasing system time per database, one total order per database, logical tokens. |
| U5 | (b)(iii) Retention by reachability; L = 1 h bounds only silent sessions; K = 2. `garbage_lifetime` and read leases are deleted. |
| U6 | (a) ERASE admission with the withheld branches and the G4 refusal disjunct. |
| U7 | (b) Physical erasure plus arm timeliness, with a monotone re-arm on a late CAS. Default mode seals log frames. |
| U8 | (b) Scope, forks, disposal and custody as recommended: sharing forks stay within one tenant, ERASE covers the fork domain, backups follow G8.5 with the erasure exception, and independent exports are outside G12. |
| U9 | (c) Retry receipts; a redacted retry gets `rtdb/retry-unverifiable{p}`. |
| U10 | (b) Recovery protocol, with loss detection as a rule over surviving evidence; Kafka durability settings are refused at open unless they meet rack diversity or a flush bound. |
| U11 | Adopt all: representation and compaction, OD-CK6(a), `historyFloor` bounds cuts and caps. |
| U12 | (b) Default mode is sequenced; G14.2 is stated per mode. |
| U13 | (b) What leaves RTDB, as recommended. |
| U14 | (a) RTDB pins Logkeeper's Lean package at a pushed Logkeeper `main` SHA after Logkeeper's retirement step R. |
| U15 | (a), joint with Logkeeper (Logkeeper `c27cc702`): `Release` records and no `Lease`; RTDB adopts `replay_from` in its record envelope; timed originals are batches authored by Bijection's adapter; Logkeeper's W9 owns only `rust/crates/journal-logkeeper/**`, and RTDB W8 owns every call site. |
| U16 | (a) G3.5: default-mode intake happens exactly once. |
| U17 | (a) Default-mode ATTACH/DETACH as `Op.Attach`/`Op.Detach`; G16.1–2 in both modes. |
| U18 | (a) G5.8 change feed through `fold::changes`. |
| U19 | (a) G19.4 label-scoped visibility in the kernel. |
| U20 | (b)+(c) σ covers the catalog and Fold metadata, plus a Verus codec area. |
| U21 | (a)+(c) A disposal plan receipt before End/Detach, plus a derived receipt. |
| U22 | (a) Fork the JVM-owned protos into `rust/crates/format/proto` (W2). |
| U23 | (a) Moratorium: the Codex Multi lane stops adding new uses of the deletion-table targets (section E), starting with a launch census. E2 becomes a forward deletion that keeps `4c85434948`. Requested in `~/code/AGENTS-COORDINATION.md`. |

## Launch overrides of README.md section G

- **Host.** Every lane runs on `sachas-mini-2`, beside the Logkeeper wave.
  Heavy commands share a machine-wide semaphore with the Logkeeper lanes.
- **Lanes.** W1, W2 and W4 are split into two lanes each, with disjoint ownership (the lane briefs list them).
  W8 belongs to the Codex Multi lane (`codex/funded-recovery-hosted-integration`) and is routed to it through `~/code/AGENTS-COORDINATION.md`.
  It is not launched as a new lane while that lane is active.
- **Lean 4.36.0** for the not-yet-ported `verification/lean` cases is not installed on this host. Workstream gates do not need it; the release gate waits for the ports.

## Coordinator rulings (2026-12-02, from the completion-checklist audit)

**General rule: file ownership decides who implements a step.**
A lane brief's work list names steps.
When a step's files belong to another lane (README G.2, G.2c and the lane briefs' "You own" lists), that other lane implements it.
The lane that listed the step only requests it and checks it.
This settles the brief conflicts on B3 S14/S15/S17 (each hunk is implemented by the owner of its file: `tx`/`temporal` files go to r-w4-temporal, `query` files to r-w4-query), on RK S4/S5/S8 (the kernel parts in `rust/crates/reclaim` go to r-w3-reclaim, the `storage`/`maintenance` parts to r-w3-storage; RK S14 is split the same way), and on LF 7/LF 10/LF 14 (the `fold` crate parts go to r-w2-fold, the `replication`/`tx` parts to r-w2-replication).

Specific rulings, numbered as in the checklist's inconsistency list:
1. B.9 is superseded by this file: LA-13, LA-17 and LA-26 now agree (Logkeeper `c27cc702`). NC27 is the Logkeeper-side control under U3(a): a keeper that accepts a guarded Writer seal during activity must fail.
2. `retry_unverifiable_definite` lives in `Core.Resolve` (r-w1-core). ER-17 in `RTDB.Erase` cites it as a lemma (r-w7-erase).
3. TD4 compares time with the system time assigned at position `seen`, never with the position itself (X43). TB1 uses `cut`. r-w4-temporal fixes both statements.
4. `verification/smt/rank-*.smt2` belongs to r-w4-query.
5. Links follow D.1's area placement: `link_changes` goes under `retained_change_history` and `link_assign` under `system_time`. ERASE-FRESH has no link, SUMMARY-SOUND links under `page_summary` (r-w5-compaction), and ERASE-ARM is linked in its post-X28 form. Every one of the 27 areas gets at least one link per D.1 function. The area owner names them, and r-w1-log-link records them in the link inventory.
6. Each workstream adds `Controls.lean` under its own Lean tree; Core and Log controls go to r-w1-core and r-w1-log-link.
7. W1's gate builds `RTDB.Core.{History,Fold,Control,Resolve,Values}`, not the W4-owned `Core.Temporal` and `Core.History.Time`.
8. `maintenance_class` joins r-w2-fold's gate; `live_iid_contents` and `live_row_address` join r-w5-compaction's.
9. The G8.5 `rtdb/backup-erased{e}` refusal gets a theorem and a negative control in `RTDB.Erase` (r-w7-erase). Its wiring is W8's.
10. Every B-section primitive missing from D.1 is a pure function in its owner's kernel crate, with Verus where it belongs to an area: B.2 goes to r-w2-fold, B.3 to r-w4-temporal, B.4 to r-w5-compaction, B.5 to r-w3-reclaim, B.6 to r-w7-erase, B.7 to r-w6-tenure.
11. r-w0-infra owns the D.2 grep-gate runner, `verification/rtdb/shell_gate.py`, which reads one rules file per shell; the shell owners write the rules.
12. "No periodic write when idle" (D.2 Activation) is a Lean theorem plus a crate test in r-w6-tenure, not a grep.
13. NC44 is an alias of NC28; one control.
17. A port's source and target go to the lane that owns the target module. `ReadBackIdentity.lean` and `FrozenReceiptCut.tla` go to r-w2-fold.
18. The 14 peripheral Lean 4.36.0 models are ported into the 4.35.0 package by their area owners, or retired by r-w9-retire-docs if no guarantee needs them. r-w0-infra may install Lean 4.36.0 with elan, for the release gate only.
19. and 20. `rust/crates/journal-logkeeper/**`, including E2's hunk, belongs to Logkeeper's RTDB-adapter lane (Logkeeper W9, launched with the Logkeeper switch). `rust/crates/flight-sql/**` except `src/v1/store/**` is Codex Multi lane territory (W8). `crypt/src/receiver_clock.rs` belongs to r-w7-erase, which deletes it with E19.
21. The keeper-rule text in Logkeeper `verification/kernel/DECISIONS.md` (U3) is authoritative.
22. r-w1-log-link's final gate runs TLC on `RTDB.tla` with every fragment instantiated. G16's `attach_unique` and `detach_terminal` are Lean theorems in `Core.Control` (r-w1-core), with tests in r-w2-replication's `db_op`.
23. The crate-graph test runs in both `rtdb-fold` and `rtdb-reclaim` (r-w0-infra).
24. The RK S9 and LF 9 trim tests join r-w2-replication's gate.
25. r-w9-retire-docs runs `cargo check --locked -p <crate>` for every crate whose Rust it deletes.

The completion checklist lives in the coordinator's wave directory. A lane reporting DONE ticks nothing by itself: the coordinator ticks items only against evidence on `origin/main`.

## Joint decisions with Bijection (2026-12-02, Bijection `verification/kernel/README.md` B.8 at Bijection `main` `614d257d302`, applied as recommended)

Bijection's kernel design moves its persistence from `rtdb.store.v1` to a new adapter protocol. These Bijection joint items are accepted on the RTDB side, each with its owning lane. File ownership still decides who implements each item.

| J | RTDB commitment | Lane |
| --- | --- | --- |
| J1, J34 | RTDB owns the proto `rtdb.adapter.v1` (`rust/proto/rtdb.adapter.v1.proto`) with verbs `submit`, `read`, `changes`, `hold`, `handoff`. It is served by a new crate, `rust/crates/adapter/**`, which carries opaque `BYTEA` over Arrow Flight with guards inside the commit and adds no round trip over `store.v1`. Server wiring into `server` is requested from W8. E26's destination is this crate. | new lane `r-w11-adapter` |
| J2 | `TimeReq::Explicit r` is honoured in both modes (TS3) | r-w4-temporal |
| J3 | Receipt lookup happens before time assignment | r-w4-temporal |
| J36 | `NotAfterPredecessor` carries the predecessor's time | r-w4-temporal |
| J4 | Refusal codes are typed payload data | r-w11-adapter (wire), with each kernel's `Refusal` owner |
| J5, J8 | `fold::changes` gains key-range selection, keys-only first touch, long-poll, and the `Erase` scopes in its pages | r-w2-fold |
| J7, J40 | Per-guard basis and the `guard_exact` theorem over `RTDB.Core.Resolve`: the Lean side is r-w1-core's, the `tx` resolver r-w4-temporal's | r-w1-core, r-w4-temporal |
| J41, J42 | Bounded `add` on an RTDB-owned typed `i64` counter column, `Assert` with fallback ops, and a write-free batch (`Validated` at a position), in the `Op` set, the resolver and `Core.Resolve` | r-w4-temporal (tx), r-w1-core (Lean) |
| J9, J13 | `Hold.until` is history time (feed-cursor holds); `Floor` is per table; no engine-appended `ERASE` | r-w3-reclaim |
| J12, J14, J16, J39 | `fork_domain` and X37 inherited erase as a contract field; `KeyService` generations visible; `δ_e` status readable; the bound `δ_e ≤ t(commit) + D + μ` | r-w7-erase |
| J11 | Sharing forks within a tenant are supported in default mode | r-w2-replication (default-mode shell), with r-w7-erase (`fork_domain`) |
| J37 | One adapter session's submissions apply in submission order | r-w11-adapter |
| J23, J24 | `RTDB.System` exports `Multi.guarantees` and `Default.guarantees` and a trace hook | r-w10-system |
| J35 | A-LA1: Multi position `p` of `d` equals Logkeeper record `p` of `stream(d)`, as a theorem | r-w10-agreement |
| J27, J32 | W9 "Move to Bijection" rows become "retire; Bijection restates them in `Laws/*`"; G21/G22 point at Bijection `Scope.g21`, `Scope.g22` | r-w9-retire-docs |
| J33 | RTDB keeps the `rtdb.store.v1` server until Bijection W7 S10 lands at a pushed Bijection SHA. E26 deletion waits for it, and the U23 moratorium still forbids new `store.v1` features. | r-w9-retire-docs, W8 |
| J38 | A-grant: `ERASE`, `Floor`, `DropTable` and disposal grants on a Bijection database (and its `fork_domain`) are issuable only to the adapter principal | W8 (capability issuance), routed through `~/code/AGENTS-COORDINATION.md` |

## Metric-free revisions (owner, 2026-12-02)

The owner said: "dont make numbers as targets ... what we want is to have a system that make sense, we dont care about numbers", and asked to revise every choice made to chase a metric. Counts are never gates or reasons. Changes:

1. **Shell size targets withdrawn.** These are struck:
   - default recovery "under 600 lines" (`1-logfold.md` l.474, D.2);
   - Multi recovery "under 1,000 lines";
   - temporal `Resolver` "under 150 lines" (`3-temporal.md` l.464);
   - fencing "under 250 lines" (`5-fencing.md` l.532);
   - step 10 "deleted line counts recorded" (`1-logfold.md` l.599).

   The criteria are structural:
   - the recovery shell calls only `fold::{step, admit, install, readiness}` and passes the D.2 grep gate (no `through +`/`cut +` outside `fold`, no decision branches), plus trace validation and its crate tests;
   - the `Resolver` owns buffers and reservations and calls `required`, `admit` and `step` (the merge of the two polygon calculators stays: they are one fold, duplicated);
   - fencing passes the l.531 grep gate;
   - step 10 shows ABSENT for `FromRestored` and the repair and reset commands, plus the `install` tests.
2. **Verus `min_verified_functions` floor replaced** by a named list of required functions per area (the D.1 functions and their laws). The gate fails if any named function is unverified. Owners: r-w1-core for `verification/run.py`, each area's owner for its `area.json`.
3. **TLA retirements must carry their invariants.** The H.2 CM14 title is reworded to "redundant TLA models; a model of a non-kernel mechanism". The four reclaim models retire only once their invariants are named `RTDBReclaim.tla` configurations (W3-RK-S14). Before `DelegatedScan.tla` retires, its commit maps `ExactAnswer`, `InFlightReadable`, `NoFallbackAfterErase` and `NoCollectionAfterDrain` to their replacements (the `RTDB.Reclaim` reader-root theorems, ER-7/TD5). If any invariant has no target, the model stays. "Not kernel" is a scope remark, never a reason to delete.
4. **Ruling 18 revised.** The 14 peripheral Lean models that prove live query and storage code (`DelegatedScan`, `OuterJoin`, `TypeJoin`, `PartitionedTopK`, `SearchWindows`, …) are ported to Lean 4.35.0 and kept while the code they verify exists. They retire only when that code is deleted.
5. **Wording.**
   - "Minimal" and "fewest primitives" mean "each primitive is forced by a guarantee".
   - D.3's "18 + 7 + 2 = 27" arithmetic is dropped.
   - VD-count becomes VD-coverage, a completeness check over the inventory.
   - "System-time shrink" becomes "delete".
   - UL12's reason is that a second cross-repo model would restate the Lean composition and could drift.

## Joint decisions with Bijection design 3 (2026-12-02; Bijection `verification/kernel/design-3/`, main 620ecf505c2)

Applied as recommended:
- **D108 (handoff fields).** Bijection's `RtContract` names six handoff fields (design-3 README §A.1, `handoff_fences` and its companions). After a handoff reply `(e, c)`, no batch of a submit session opened before it applies above `c`. RTDB states these as theorems over its tenure model (r-w6-tenure, r-w10-agreement). Until RT names them, Bijection's B38 is `proved-modulo-upstream`.
- **D123 (ByteKeyRange).** Add `ByteKeyRange` (`{start : Bytes, end : Option Bytes}`, half-open, like `rule::KeyRange`) and `range_ordered` beside today's `Nat` range in the contract Bijection vendors. The migration takes three steps: add it, Bijection W4 migrates `Resolver.lean`, then delete the `Nat` range. RTDB's side is to state `range_ordered` for byte ranges (r-w4-query, r-w10-compose).
- **D115 (A-principal).** One RT principal per database.

## Endgame design: ownership transfer (owner, 2026-12-03)

The endgame design is Logkeeper `docs/endgame/` (`3968feca`). The owner approved OD-EG8: "yes for rtdb multi lane".
- **OD-EG8.** The inactive Codex Multi lane's whole OWNERS rows (`server/src/multi`, `node`, `db`, `crates/multi`, `lineage`, `settlement` and the related verification rows) and its §G.2 W8 work list move to four lanes: eg-multi-agent (the residual owner), eg-multi-route, eg-multi-holder and eg-multi-serve. The partition is README §H.2 of the endgame design.
- **OD-EG8b.** The `origin/codex/multi-*` branches ahead of `main` are censused first (W1-0a). Build and test fixes that touch only transferred paths are cherry-picked by their new owners. The grant-based EG2 and route-sharding commits are retired.
- **Applied with them, as recommended:** OD-LR6 (`directory/**` moves to eg-multi-route after W5-0a/W5-0b), OD-EG13 (DONE lanes are relaunched when an EG step needs them), and OD-RS1, OD-RS2 and OD-RS4 (a).
- **Unchanged:** the UL9 theorem names `noninterference_mod_forks` and `lineage_exact`.

## Adapter refusal vocabulary (owner, 2026-12-03)

- **OD-AR1 (Overloaded and Gone on `rtdb.adapter.v1`).** `Refusal.reason` gains `Overloaded{dimension} = 27`, `Gone = 28` and `NotHolder = 29`, and retires `Budget{kind} = 13` (reserved). The dimensions are Logkeeper endgame SPEC §11.1's (`docs/endgame/SPEC.md` at `8e183b6e`; revision 3 drops `issue rate`): awake state, wakes in flight, forks, connections, share streams, share bytes, unannounced bytes, compaction backlog and I/O lane. An overload is refused before any effect with no charge; its Flight detail code is `rtdb/overloaded-<dimension>` (`OverloadCause::code`, category Busy, gRPC `RESOURCE_EXHAUSTED`). `Gone` is §9.2's re-resolve verdict, Flight detail `rtdb/gone` (category NotFound, gRPC `NOT_FOUND`), raised when the adapter names a database that has no open entry here. `rtdb_adapter::anomaly_refusal` maps a route's anomaly onto these reasons; `Gone` and `NotHolder` end a Submit session. The former `Budget{Memory}`, `rtdb/overloaded-residency`, `rtdb.multi/no-open-slot` and the activation verdict's `holdings`/`memory` map to awake state, `wakes` to wakes in flight, and `rtdb.multi/ingress-connections` to connections. Requested by Bijection in `AGENTS-COORDINATION.md` "2026-12-03: Bijection kernel design aligned with the endgame SPEC" (item 5; item 3's `NotHolder`). `Fenced.epoch` stays until the Handoff verb it reports on is deleted (item 2).
