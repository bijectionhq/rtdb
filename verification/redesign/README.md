# Structural redesign: designs and handoff notes

The structural redesign separates transaction identity, serving authority, residence holds, key custody and the SQL scoring contract.
The first review established R1–R9.
The second review revised the custody and erasure contracts and added the placed serving and search work.
The [kernel design](../kernel/README.md) and its [applied decisions](../kernel/DECISIONS.md) govern the current rollout.

## Status

| Increment | Note | State on main |
| --- | --- | --- |
| R1 System time bounded by the source log | — | Landed `d85286ba2` |
| R2 Engine-owned retry receipts | — | Landed `85a868c07` (receipts are bitemporal rows in `xt.idempotency_receipts`; R8 removes them physically) |
| R3 Epoch-qualified physical names | — | Landed `ae7b66e10` (naming epoch only; an input digest proved unnecessary) |
| R4 Residence ledger, holds and collection floor | [R4-residence-ledger.md](R4-residence-ledger.md) | Native local storage enforces a catalog admission floor. Multi collects per database from retained roots and restarts reads that lose a file before output. Both need exact provider effect and restart evidence for their release gates. |
| R5 Recovery roots; collectable L0 | [R5-recovery-roots.md](R5-recovery-roots.md) | Multi commits its replay inventory and suffix together before trim and trie-file retirement, and archive copies protect their journal range through provider drain. Offline native repair rebuilds after source checkpoint and L0 loss, and a retained local export can protect its successor metadata and offloaded replay payloads across restarts. Online reset and automatic L0 collection still need held known-good cuts, and terminal pack coverage and provider qualification remain open. |
| R6 Sealing with destroyable data keys | [Earlier sealing design](R6-sealing.md) | G12 uses generation inventories in Default and publication keyrings and keeper epoch keys in Multi. |
| R7 History collection and privacy erasure | [Earlier erasure design](R7-eraser.md) | G11.2 and G12 govern timed refusal and physical completion. Default rotates generations. Multi installs scoped replacements and punctures retired pages. |
| R8 Retention of receipts and transaction metadata | [R8-metadata-retention.md](R8-metadata-retention.md) | Ordered expiry and receipt compaction land. New checkpoints omit covered receipt tries. Directory deployments retire exact loose receipt L0 after successor publication and replay exclusion. Classic local retirement uses a detached repair anchor. Closure over remaining copies stays open. |
| R9 Capabilities and composed model | [R9-capabilities-and-composition.md](R9-capabilities-and-composition.md) | Typed query holds, fresh-read and retirement authority, revocable-store cache exclusion, and hosted feedback recovery gates land. The bounded model represents R1–R8 and the T1/T2 prerequisites. Native captures join recovery owners. Full provider, cursor-local key and cross-owner replay coverage remains open. |

Dependency order: R4 and R6 can proceed in parallel; R5 needs R4; R7 needs R5 and R6; R8 needs R7; R9 grows with each.

## Contract choices

- A client-supplied system time must advance the previous batch's time, be addressable and respect the configured lead bound.
- A basis is a logical coordinate; an admitted handle is never resumed, and clients re-admit at the same basis.
- A view admitted before an erasure keeps its answers until the recorded erasure deadline.
  At and after that deadline a touching read at an earlier cut refuses with `rtdb/erased-under-view`.
  A new admission with the erasure in its applied prefix already refuses such a touching read.
- Privacy erasure reaches same-tenant forks sharing the key domain.
  Independent exports and archives use independent keys and obligations.
- Retry identities are scoped to (database, principal, key) with a body digest; transaction metadata is retained only for the receipt window.
- G12 includes every in-domain copy and cache, with a declared bound after the recorded deadline.
- The kernel rollout versions its own wire and storage formats.

## Kernel temporal coordinates

- **Journal position** orders batches and control records within an incarnation.
- **System time** strictly increases on batches and is recorded once.
- **Event order** is the pair of batch system time and operation ordinal.
- **Read basis** selects a positional prefix, with a separate system-time cap.
- **Receipt expiry** uses recorded history time in Default.
  Multi adapter receipts expire by folded keeper-witnessed time.

## Second review

| Change | Target | State |
| --- | --- | --- |
| Placed attempt receipts, fresh reads and loglet fences | [Authority boundaries](authority-boundaries.md) | Opt-in subscriber reads use durable loglet indexes. Placed submissions issue scoped receipts and redeem them against installed outcomes. Frozen readers confirm receipts against their admitted checkpoint. Retiring lease-based self-fencing remains open. |
| CDC recoverability and upstream acknowledgement | [Authority boundaries](authority-boundaries.md#recovery-roots-and-upstream-acknowledgement) | Native PostgreSQL can confirm early from retained, synced local journals and checkpoint storage. Hosted early confirmation needs provider recovery authority. |
| Argument-defined search ranking | [Full-text search](../../dev/doc/fts.allium) | Implemented in native SQL and the rank accelerator |
| Custody-scoped sealing, enrollment and erasure | [R6](R6-sealing.md) · [R7](R7-eraser.md) | Bounded custody protocol checked in TLA+; provider and runtime changes pending |

## Working rules for whoever picks one up

- Read `verification/PROGRAMME.md` (ground rules, toolchain, runner) and `AGENTS.md` first.
- Before starting, read the last day of `git log origin/main` for the crates the note names. Peer sessions land work on R4 and R5 hourly; extend their mechanisms instead of building a parallel one.
- Rebuild after every rebase before pushing; peers occasionally land commits that do not compile.
- Each increment lands with its tests, its spec changes (`dev/doc/*.allium`, `allium/*.allium`), a ledger entry in `verification/results/2026-11-21.adoc`, and a status update in `dev/doc/structural-redesign.adoc` and the table above.
- Every claim needs a passing baseline and a mutation that fails at the declared law or invariant.
