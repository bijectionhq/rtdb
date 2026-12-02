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
