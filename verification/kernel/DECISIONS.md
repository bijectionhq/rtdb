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
