# The unified Lean model of Logkeeper + RTDB

2026-12-02. The owner asked for one Lean model of the whole system, Logkeeper and RTDB together, consistent with every decision applied in both repos (RTDB `verification/kernel/DECISIONS.md`, Logkeeper `verification/kernel/DECISIONS.md` including the joint U3/U15).
This file is the inventory of what that needs. Open choices are decided below (UL1–UL12) as the coordinator recommends, per the owner's standing instruction.

## What "unified" means

Two top theorems, in `verification/rtdb/RTDB/System/`, over one composed transition system:

- **`RTDB.System.Multi.guarantees`**: an RTDB Multi deployment whose databases, control streams and roster run on Logkeeper keepers satisfies RTDB G1–G20 (Multi forms) and, per stream, Logkeeper G1–G14, under one assumption structure (UL4) and one parameter structure (UL6).
- **`RTDB.System.Default.guarantees`**: an RTDB default-mode deployment over Kafka satisfies RTDB G1–G14, G16.1–G16.2, G19.4 and G20, under the same assumptions with Kafka's A-log in place of Logkeeper.

G21 and G22 belong to Bijection and are out of scope (stated once in `System/Scope.lean`). Logkeeper G12 `stamp` has no RTDB safety use (LA-11) and appears only as Logkeeper's own per-stream guarantee.

The chain the Multi theorem composes, from shipped protocol to RTDB guarantee:

```text
LK concrete keeper (WAL, crashes)  --DUR-->  LK atomic System  --impl_refines-->  LK System
   --BR1/BR2 (CAP1)-->  LK Contract.Spec (7 verbs)  --LOG5, PO1–PO5-->  RTDB FencedLog/TerminalLog port
   --RTDB kernel theorems (C.3)-->  RTDB G1–G20
plus  LK Takeover/Liveness (guarded seal, U3(a))  --L1–L5-->  G14.2 (Multi)
plus  LK Attest (G10, G11)  -->  G18;   LK U18 key destruction  -->  G12 in Multi (LA-20)
```

## Decisions (applied)

| ID | Question | Applied | Why |
| --- | --- | --- | --- |
| UL1 | Where the model lives | Modules `RTDB/System/**` in the existing RTDB package, namespace `RTDB.System`. Only `RTDB.lean` imports them; no kernel module may (added to the import fences). | `RTDB.Log.Logkeeper` already does `require logkeeper` (X1, LA-23), so no third package is needed. |
| UL2 | Composition level | Through Logkeeper's **contract** (`Contract.Spec`, the single source of truth, LK U21), never through `Logkeeper.Kernel` internals. Code-level soundness comes from Logkeeper's own chain (DUR, `impl_refines`, BR1–BR2, CAP1). | Smallest interface; Logkeeper can change its kernel without breaking RTDB. |
| UL3 | Many streams on one keeper | Logkeeper proves a **stream projection theorem**: a multi-stream keeper execution (shared WAL, shared identity, the journal stream holding the roster, U17) projects to one single-stream `System` execution per stream, and actions on one stream never change another stream's projection. | Logkeeper's model is per stream; RTDB Multi runs a history stream, root and activation control streams (n = 5) and application streams (n = 3) on the same keepers (LK U3). G15 needs stream independence. This is the one missing Logkeeper theorem. |
| UL4 | Assumptions | One structure `System.Assumptions`. Shared: A-crash/A-node, A-store, A-identity, A-loss(f), A-domain, A-obj, A-keys, A-auth, A-det, one A-crypto (LK `HInj`, `TruncInj`, `EUF` and RTDB `DigestInjective` as one `CryptoModel`), one ρ (A-rate = LK A-sync's ρ), one ε, one Δ. **Discharged, no longer assumed in Multi:** RTDB A-log (from LK G1–G8 via CAP1) and LK A-writers' A-fresh and A-issue (from RTDB's tenure: S6 `epoch_fresh`, T5 `claim_fresh`). Kept in default mode: A-log(Kafka). | The point of composing is that one side's assumption becomes the other side's theorem. |
| UL5 | Time units | Keep each repo's native units (LK `Nat` ms and ρ in ppm; RTDB `Micros`); one bridge module `System/Units.lean` with the conversion lemmas. Both clock fences extend to it. | No rewrite of either package. |
| UL6 | Parameters | One `System.Params` carrying the cross-repo relations as hypotheses: QUIET ≥ 4·q_W (LA-14), D > Λ/(1−ρ) + 2ε (U2; Λ = 30 s, ρ = 1,000 ppm, D = 120 s), n = 2f+1 with 5 for control and journal streams and 3 for application streams (LK U3), no zone holding more than f members (LK U4). A control file shows each relation is needed. | These relations are where the two designs touch numerically. |
| UL7 | The B.9 agreement table | Becomes a module, `System/Agreement.lean`: one lemma per row that has semantic content (LA-1–LA-13, LA-15, LA-17–LA-23, LA-27), each deriving RTDB's port obligation from the named Logkeeper theorem. Rows that are code, ownership or toolchain facts (LA-14 code check, LA-16, LA-24–LA-26, LA-28) stay in the checklist. | Makes the cross-repo agreement machine-checked instead of a table. |
| UL8 | Default-mode liveness | L6 (today TLC only) gets a Lean statement and proof in `RTDB/Liveness/` (r-w6-tenure). | The default-mode top theorem needs G14 in Lean. |
| UL9 | Multi noninterference and lineage | Stay W8's (`RTDB/Multi/{Noninterference,Lineage}.lean`, the Codex Multi lane); the system theorem imports them. | File ownership. |
| UL10 | Link to code | A system-level differential: a deterministic simulation of RTDB Multi over in-process Logkeeper keepers emits traces that an executable checker `System/Trace.lean` replays, with seeds, like the per-repo trace checkers. The trace hook lives in Logkeeper's RTDB adapter (`journal-logkeeper`, Logkeeper W9) behind a test feature. | The per-area Verus links prove the pieces; this checks the composition on executions. |
| UL11 | Pinning | Build `RTDB.System` against the current pushed Logkeeper `main` SHA, recorded in `verification/rtdb/lake-manifest.json`, re-pinned as Logkeeper moves. The final pin is after Logkeeper's R (U14). | Pin only pushed `main` SHAs. |
| UL12 | Model checking | No composed TLA+ spec. TLC stays per repo (`RTDB.tla`, Logkeeper's specs); Lean is the unified model. | One unified artifact, not two. |

## Inventory

Status as of 2026-12-02: nothing below is on `main` yet except the two designs.

### Logkeeper side (Logkeeper repo, `verification/lean/`)

| # | Item | Module | Owner | Exists in design? |
| --- | --- | --- | --- | --- |
| K1 | Single-stream kernel, laws, `impl_refines`, DUR | `Kernel/**`, `Kernel/Durable/**` | w1-kernel, w3-durable-lean | yes (C.1) |
| K2 | Contract spec and BR1–BR2, CAP1 top theorem | `Contract/**`, `Kernel/ContractBridge.lean`, `Guarantees.lean` | w5-contract-lean, w1-kernel, w8-phase3 | yes |
| K3 | Guarded seal (U3 joint) in the keeper rule, KK rules, seal machine | `Kernel/Keeper.lean`, `Kernel/Seal.lean` | w1-kernel, w6-machines-lean | yes (joint decision) |
| K4 | Takeover and liveness with the guard: `Takeover.{Clock,Guard,Decide}`, `Liveness.{PartialSync,Progress,Restore,Consumer}` | `Takeover/**`, `Liveness/**` | w7-takeover-lean | yes |
| K5 | Attestation: G10 no fork, G11 salvage | `Attest/**` | w4-attest-lean | yes |
| K6 | Key destruction (U18) as a theorem RTDB's G12 can cite | `Attest/Keeper.lean` | w4-attest-lean | partly: needs a named export |
| **K7** | **Stream projection theorem (UL3)**: `Streams.project_run`, `Streams.independent`, including the shared WAL (`StreamWAL` per-stream projection) and the roster on the journal stream | new `Logkeeper/Streams.lean`, `Logkeeper/Streams/**` | **new lane w10-streams** | **no: new** |
| **K8** | **A-writers as an explicit hypothesis structure** (`WriterDiscipline` with A-fresh and A-issue) so RTDB can instantiate it instead of assuming it | `Kernel/System.lean` | w1-kernel | **no: new** |
| K9 | Logkeeper R, after which RTDB pins (U14) | — | w8-retire | yes |

### RTDB side (RTDB repo, `verification/rtdb/`)

| # | Item | Module | Owner | Exists in design? |
| --- | --- | --- | --- | --- |
| R1 | History, fold, resolve, control | `Core/**` | r-w1-core, r-w4-temporal | yes |
| R2 | The port and both instances: LOG1–LOG5, LOG5-K | `Log/{Port,Kafka,Logkeeper}.lean` | r-w1-log-link | yes |
| R3 | Recovery, reads, reclaim, compaction, erasure, tenure, serving lease, liveness L1–L5 | C.1 | W2–W7 lanes | yes |
| **R4** | **L6 default-mode liveness in Lean (UL8)** | `Liveness/Default.lean` | r-w6-tenure | **no: new** |
| R5 | Multi noninterference (G15) and lineage (G16.4) | `Multi/{Noninterference,Lineage}.lean` | W8, Codex Multi lane | yes |
| **R6** | **System modules**: `Scope`, `Units` (UL5), `Params` (UL6), `Assumptions` (UL4), `Agreement` (UL7), `Compose` (the composed transition system: RTDB nodes, object store, Kafka or Logkeeper streams via K7), `Discharge` (A-log from CAP1; LK A-fresh/A-issue from S6/T5 via K8), `Multi`, `Default`, `Trace` (UL10), `Controls` | `System/**` | **new lane r-w10-system** | **no: new** |
| **R7** | **Import fence and audit**: nothing but `RTDB.lean` imports `RTDB.System`; the clock fence covers `System/Units.lean`; the axiom audit covers `RTDB.System.*` | `audit_axioms.py` | r-w1-core (requested by r-w10-system) | **no: new** |
| **R8** | **System trace emitter** behind a test feature, and the seeded run (UL10) | `rust/crates/journal-logkeeper/**` | Logkeeper W9 adapter lane (launched with Logkeeper S) | **no: new** |

### Negative controls for the system theorem (`System/Controls.lean`)

- Drop QUIET ≥ 4·q_W: L1 `preferred_takes_over` fails (a live holder is displaced by custody).
- Use an unguarded Writer seal for takeover: the Multi G14.2 bound fails.
- Two RTDB sessions share `(identity, proposal)`: LK A-fresh fails, and G1 one history fails.
- Let one stream's action change another stream's projection: G15 fails.
- D ≤ Λ/(1−ρ) + 2ε: ER-8 timeliness fails.
- A Kafka topic without the X38 settings: default-mode G3 fails.

## Gate

`lake build RTDB.System` plus `audit_axioms.py` (standard axioms only, no `sorry`); `lake env lean System/Controls.lean` with each control failing; the system trace run with 500 seeds (10,000 at release); the manifest pins a pushed Logkeeper `main` SHA, after R for the final release.
