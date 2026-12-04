# Dissolve rtdb-db

The RTDB and Logkeeper owners decided that one database has one writer path and that the `rtdb-db` crate dissolves.
The placed writer uses the existing Logkeeper-backed `rtdb-log` capability.
Use the kernel names in [the target graph](crate-graph-target.md) and the ownership cut in [the mapping and simulation](crate-graph.md#7-target-mapping-for-the-13-regroup-phase-3).
The inventory below starts at `36ce84a7aa` on `origin/main`.

The concrete erasure passes landed in `rtdb-erasure` at `cf5e010ad6`.
The external source ports landed in `rtdb_tx::external_source` at `a4ab36f897`; the remaining ingest implementation follows the writer.
The differential tests now live with the concrete erasure passes.
The fresh projection after those moves has zero new cycles or upward edges for each remaining cut.
Its maximum depth is 14 and it has three existing band inversions.

## Kernel order

| Band | Cut for this lane |
|---|---|
| 1 · log | `rtdb-log` already owns the database log, record framing, writer seal and witnessed time. `log_entry` interprets database records and classifies masking, while `acknowledged` binds the writer's retained writes and byte charges. Both belong to the writer. |
| 2 · store | `rtdb-storage::versioned` owns the revisioned registers over immutable objects. |
| 3 · keys | Key material, keyrings and the KMS port already have owners. `lineage_secrets` records a database's lineage birth and gates custody destruction on the writer's ledger evidence. `source_credentials` implements the writer's source credential port. Keep these whole modules with the writer. |
| 4 · fold | Keep pure decisions in `rtdb-fold` and catalog state with its current owner. `head` opens roots and asks for successors; `replay` reads and applies typed log records and uses the writer's transaction state. The writer owns both and uses the existing fold. |
| 5 · writer | Create `rtdb-writer`. Start with whole modules whose consumers can switch independently, then move the connected writer and domain modules together. |
| 6 · erasure | The erasure lane owns extraction of the concrete erase and collection modules into `rtdb-erasure`. The writer owns the ledger it records and reads, its publication and successor ports, and the work it owes at its committed head. |
| 7 · cell | `rtdb-cell` already owns names, placement, membership and parked timers. It reads `Owing` and orders terminal acts through the writer. |

## Source inventory

The names in the third column describe the §12 concepts each module serves.
A passive value or service runs on its caller's task.
An Active Object selects among ready events or owns the task that does.
A Monitor Object holds progress that another task can wait on and re-read after a wake.

| Source under `rust/crates/writer/src` | Destination | §12 name and role |
|---|---|---|
| `lib.rs` | Delete when the writer moves | Crate façade. Define each surviving surface in its owning crate and switch callers at the same commit as the move. |
| `acknowledged.rs` | `rtdb-writer` | Passive acknowledged cut and its writes, retained charges and tail. |
| `domain.rs` | `rtdb-writer` | Passive domain storage, shared capabilities and Collection port. |
| `domain/collection.rs` | `rtdb-erasure` | Passive collection pass, reachability, collection audit and disposal. |
| `domain/collection/retirement_seals.rs` | `rtdb-erasure` | Passive kept retirement seals. |
| `domain/collection/root_objects.rs` | `rtdb-erasure` | Passive collection inventory of root objects and what they reach. |
| `domain/collector.rs` | `rtdb-erasure` | Passive collector over a domain and a checked log end. |
| `domain/custody_due.rs` | `rtdb-storage::custody_due` | Passive custody destroy records and their immutable object keys. |
| `domain/dispatch.rs` | `rtdb-writer` | Active job dispatcher choosing demand, backstop and cancellation. Passive job pacing and worker lookup port. |
| `domain/erase_ledger.rs` | `rtdb-index::erase_ledger` | Passive erase ledger, masking marks, revocations and ancestor remask. |
| `domain/erase_predicate.rs` | `rtdb-index-mask::erase_predicate` | Passive predicate resolution records and read decisions. |
| `domain/erase_progress.rs` | `rtdb-erasure` | Passive erase coverage, adapter attempts, selections, frames and seals. |
| `domain/erasure.rs` | `rtdb-erasure` | Passive erase job, lineage scope, successors and deadline incidents. |
| `domain/erasure/audit.rs` | `rtdb-erasure` | Passive audit of the files an erase reached. |
| `domain/erasure/patch.rs` | `rtdb-erasure` | Passive erase patches and their sealed objects. |
| `domain/erasure/plan.rs` | `rtdb-erasure` | Passive erase plan and disposal-time predicate resolution. |
| `domain/erasure/swap.rs` | `rtdb-erasure` | Passive successor records and publication swaps. |
| `domain/jobs.rs` | `rtdb-writer` | Passive job roots, compact and rewrite planning, and worker calls. |
| `domain/lineage.rs` | `rtdb-crypt::lineage` | Passive birth, fork edge, lineage manifest, fan-out and declared loss chain. |
| `domain/lineage_secrets.rs` | `rtdb-crypt::lineage_secrets`, `rtdb-writer` | Passive birth-record lookup and key-home access move into keys. The destruction guard checks the writer ledger evidence before asking the key home to revoke. |
| `domain/receipt_seals.rs` | `rtdb-storage::receipt_seals` | Passive kept seal objects and full-hour expiry. |
| `domain/retirements.rs` | `rtdb-storage::retirements` | Passive retirement records written by the writer and read by collection. |
| `domain/root_registry.rs` | `rtdb-index::root_registry` | Passive registered roots and pins. |
| `domain/source_credentials.rs` | `rtdb-crypt::source_credentials` | Passive source credential lookup and secret storage. |
| `domain/tags.rs` | `rtdb-storage::upload_tags` | Passive upload tags, writer epoch tagging and pending-to-named erase tags. |
| `domain/unrooted.rs` | `rtdb-storage::unrooted` | Passive record of a publication whose root has yet to reach it. |
| `domain/versioned.rs` | `rtdb-storage::versioned` | Passive versioned register, observed revision and leading-byte framing. |
| `flush_cut.rs` | `rtdb-writer` | Passive flush cut upload, publication policy and root write. |
| `head.rs` and `flush_cut::write_root` | `rtdb-index::catalog::roots` | Passive catalog roots, fork caps, batch times, format floor and successor port. |
| `log_ended.rs` | `rtdb-log`, `rtdb-directory::log_ended` | Passive loss witness from a log head and passive disposal witness combining a head with the terminal register. |
| `log_entry.rs` | `rtdb-log::db_log`, `rtdb-tx::log_entry` | Passive entry envelope and transaction-aware masking and codec. |
| `multi.rs` | `rtdb-writer` | Passive database aggregate, writer epoch state, exact head probe and mirror. Applied progress is a Monitor Object; `AppliedWatch` is its waiter handle. |
| `multi/adapter_erase.rs` | `rtdb-erasure` | Passive adapter erase admission, selection, receipt and seal over the writer's erase port. |
| `multi/adapter_submit.rs` | `rtdb-writer` | Passive adapter submit, handoff and writer port. |
| `multi/backup.rs` | `rtdb-writer` | Passive backup cut and root capture. |
| `multi/custody.rs` | `rtdb-writer` | Passive custody value and rights for a database. |
| `multi/erase_ledger.rs` | `rtdb-writer` | Passive writer-side ledger recording and masking mark publication. |
| `multi/erase_port.rs` | `rtdb-writer` | Passive erase site, publication and committed-record port. |
| `multi/erase_predicate.rs` | `rtdb-writer` | Passive predicate read at a writer head and its read bound. |
| `multi/erasure.rs` | `rtdb-writer` | Passive views of the writer's erase ledger, mask and owed work. |
| `multi/flush.rs` | `rtdb-writer` | Passive flush cuts, upload state, publication and sealed parked result. |
| `multi/fork.rs` | `rtdb-writer` | Passive fork origin, restorable range, fork history and root adoption. |
| `multi/format_gate.rs` | `rtdb-writer` | Passive writer format admission port. |
| `multi/fresh.rs` | `rtdb-log` and `rtdb-writer` | The passive cut and the shared fresh-round monitor live in the log. The writer confirms or withdraws its seat against the cut. |
| `multi/funded.rs` | `rtdb-writer` | Passive funded order, staged original and settlement. |
| `multi/ingest.rs` | `rtdb-writer` | Passive source ingest and its credential, driver and write ports. |
| `multi/obligation_sink.rs` | `rtdb-writer` | Passive port delivering obligations to the caller's cell. |
| `multi/obligations.rs` | `rtdb-writer` | Passive owed work and folded cut used by the cell's timers. |
| `multi/parent_roots.rs` | `rtdb-index::parent_roots` | Passive parent roots, fork fetch and cache. |
| `multi/park.rs` | `rtdb-writer` | Passive park protocol and cold parked value. |
| `multi/pipeline.rs` | `rtdb-writer` | Active write pipeline choosing write, control and upload events. Passive admission, views, publication capabilities and the state the loop advances. |
| `multi/quarantine.rs` | `rtdb-writer` | Passive quarantine record, writer withdrawal and verified recovery bound. |
| `multi/reclaim.rs` | `rtdb-writer` | Passive follow-through for a writer's committed erase-ledger entries, receipts and owed custody destroys. |
| `multi/restore.rs` | `rtdb-writer` | Passive restore and the retained cut it opens. |
| `multi/roots.rs` | `rtdb-index::placed_roots`, `rtdb-writer` | Passive root codec, checkpoint reads, birth-root persistence and retirement selection live in the fold band. The writer orders tagged publication. |
| `multi/seat.rs` | `rtdb-writer` | Passive writer seat, epoch, roll and withdrawal evidence. |
| `multi/store_floor.rs` | `rtdb-writer` | Passive Store history floor decision and publication. |
| `multi/store_hold.rs` | `rtdb-index::store::holds`, `rtdb-writer` | Passive hold quota, exact receipt checks and folded retention effects live in the fold. The writer reserves read turns and orders hold changes. In-flight read completion is a monitor. |
| `multi/store_hold/admission.rs` | `rtdb-writer` | Passive admission of a Store hold at the ordered cut. |
| `multi/suspension.rs` | `rtdb-writer` | Passive suspension fence, verified segment reading and its bounds. |
| `multi/test_support.rs` | `rtdb-writer` private tests / `rtdb-testkit` shared fixtures | Passive fixture entry points. Keep the private fixture with its tests and follow the testkit lane's shared-fixture migration. |
| `multi/test_support/cell.rs` | `rtdb-writer` private tests or `rtdb-erasure` tests using the extracted service | Passive in-memory database fixture and witness values. |
| `multi/test_support/log_cell.rs` | `rtdb-testkit` | Passive in-memory Logkeeper cell fixture. Preserve the existing `test-util` exposure on its actual owner until the testkit lane moves callers. |
| `multi/tests.rs` | `rtdb-writer` tests; concrete erasure cases with `rtdb-erasure` | Writer and collection scenarios. The erasure lane owns the split of shared fixtures and erasure cases. |
| `multi/tests/adapter.rs` | `rtdb-writer` tests; adapter erase cases with `rtdb-erasure` | Adapter receipts, seals and erase retries. |
| `multi/tests/erasure.rs` | `rtdb-erasure` tests for concrete erasure | Erase footprint, predicate resolution, patches and audit scenarios. |
| `multi/tests/reclamation.rs` | `rtdb-writer` tests | Versioned disposal and released-lineage reclamation scenarios. |
| `multi/tests/seated.rs` | `rtdb-writer` tests | Writer seat, roll, replay and parked history scenarios. |
| `multi/tests/source.rs` | `rtdb-writer` tests | Source ingest scenarios. |
| `multi/tests/suspension.rs` | `rtdb-writer` tests | Suspension fence, segment read and resume scenarios. |
| `multi/timed_store.rs` | `rtdb-writer` | Passive timed Store append, authorization, commitment and receipt. |
| `replay.rs` | `rtdb-writer` | Passive replay, committed generation, pending cut and root coverage. |
| `terminal.rs` | `rtdb-cell::lifecycle` | Passive terminal order, decision, reply and kept seal. |

`rust/crates/erasure/tests/differential.rs` exercises both writer cuts before and after reopening through the placed route.
The writer’s Multi white-box tests mount the erasure pass sources under `cfg(test)`, so the tests and the passes use the same writer types.
Inline tests and doctests follow their definitions.
The current crate graph still contains inversions through lower-band storage and crypt dependencies on `rtdb-reclaim`.
Those existing edges are separate from the requirement that the writer use the new erasure implementation through the writer's ports.

The final writer move carries log-ended witnesses, terminal ordering and head opening with the connected component.
The erasure pass sources share a writer mount in unit tests and in the erasure crate.
Moving the shared writer-facing surfaces together lets both mounts switch at once.
The existing erasure job implementations and test bodies keep their paths.

## Verification mounts for P7

Install the destination mount for each surviving registration in the commit that moves its source.
Keep each existing check and mutation control bound to the same decision in its new crate.
The paths below are relative to the named crate’s `src/` directory.
The erasure mounts are already in `rtdb-erasure` after `cf5e010ad6`.

| Thin shell | `rtdb-writer` destination | `rtdb-erasure` destination |
|---|---|---|
| `adapter-erase` | `multi/erase_port.rs` | `passes/adapter_erase.rs` |
| `append-witness` | `multi/pipeline.rs`, `multi/timed_store.rs`, `replay.rs` | — |
| `captured-erasure` | `domain/erase_ledger.rs` | `passes/erasure/patch.rs` |
| `custody-destroy` | `domain/erase_ledger.rs`, `domain/lineage_secrets.rs`, `multi/obligation_sink.rs`, `multi/pipeline.rs`, `multi/reclaim.rs` | `passes/collection.rs`, `passes/erasure.rs` |
| `disposal-tombstone` | `domain.rs` | `passes/collection.rs`, `passes/collector.rs`, `passes/erasure/plan.rs` |
| `drop-deadline` | — | `passes/collector.rs`, `passes/erasure.rs` |
| `lost-roots` | `domain/root_registry.rs`, `log_ended.rs` | `passes/collection.rs` |
| `multi-replay` | `head.rs`, `multi/flush.rs`, `multi/pipeline.rs`, `multi/seat.rs`, `replay.rs` | — |
| `page-successors` | `domain/jobs.rs`, `multi/flush.rs`, `multi/pipeline.rs` | `passes/erasure.rs`, `passes/erasure/audit.rs`, `passes/erasure/patch.rs`, `passes/erasure/plan.rs`, `passes/erasure/swap.rs` |
| `predicate-erasure` | `domain/erase_ledger.rs`, `domain/erase_predicate.rs`, `multi/erase_ledger.rs`, `multi/erase_predicate.rs`, `multi/erasure.rs` | `passes/adapter_erase.rs`, `passes/collector.rs`, `passes/erasure.rs`, `passes/erasure/plan.rs` |
| `seal-evidence` | `domain/receipt_seals.rs`, `multi/adapter_submit.rs`, `terminal.rs` | `passes/adapter_erase.rs`, `passes/collection.rs`, `passes/erase_progress.rs` |
| `seat-roll` | `multi/adapter_submit.rs`, `multi/fork.rs`, `multi/fresh.rs`, `multi/park.rs`, `multi/seat.rs` | — |
| `source-ingest` | `multi/ingest.rs`, `multi/pipeline.rs` | — |
| `suspension` | `multi/flush.rs`, `multi/pipeline.rs`, `multi/restore.rs`, `multi/seat.rs`, `multi/suspension.rs`, `terminal.rs` | `passes/erasure.rs` |
| `terminal-disposal` | `log_ended.rs` | — |
| `terminal-successor` | `domain/lineage.rs`, `head.rs`, `multi/roots.rs` | — |
| `view-cache` | `domain.rs`, `multi.rs`, `multi/pipeline.rs` | — |

- The live Verus areas `retained_watch_ack` and `retained_store_delivery` mount `rtdb-writer/src/acknowledged.rs` and `rtdb-writer/src/multi/store_hold/admission.rs`, respectively.
- The current Lean source drivers for ordered effect composition and mixed log replay mount `rtdb-writer/src/replay.rs`.
- The pinned `branch_index_store_put`, `ordered_effect_publication` and `ordered_effect_supplier` drivers bind the original paths inside their historical revisions.
- Writer and simulation tests run with default features in the readiness gate.
  See [test-only crate boundaries](testkit.md).
- Keep the pure lifecycle decisions in `rtdb-cell` and the existing Logkeeper replay-order registration in `rtdb-log`.

## Moves and consumers

1. Move `acknowledged` into `rtdb-writer`. Switch `db::multi::pipeline` to that owner. Carry the Verus cfg and test with the module. Re-point the `retained_watch_ack` mount and discover further mechanical proof path bindings by searching for the old file path.
2. Move `flush_cut` into `rtdb-writer`. Switch `db::multi::flush`, `head`'s root-opening tests, and `node::serving::batches` tests. Carry the flush publication tests and its private serialization bound. The producer ID conversion stays on the existing storage naming API which has no dependency on the new erasure crate.
3. Move `log_ended` when its erasure consumers can switch in the same cut. Switch `cell::{databases,seam,testing,timers}`, `multi::agent`, the e2e fixture, the remaining writer tests and log-cell fixture, and the extracted `collection`, `collector` and erase plan. Carry the compile-fail privacy examples and the disposal and declared-loss witness tests.
4. Move `terminal`. Switch `cell::lifecycle::terminal` and the Multi lifecycle API's path reference. Its order and replay tests use the already moved witness. Use `rtdb-log` directly for `WriterSeal` after the old forwarding path goes away.
5. Move `head` when the erasure successor implementation and root readers can switch in the same cut. Switch `db::{domain,replay,multi}`, the writer's domain jobs and root registry, the Multi backup, flush, fork, restore and store floor modules, `multi::{agent,worker}`, and the extracted erasure successor, collection and plan consumers. Carry the root-opening tests.
6. Move the connected writer component and delete `rtdb-db` when empty. Move the remaining domain and Multi writer modules with `log_entry` and `replay`. The graph finds a 27-module component that includes the domain and Multi parents, writer pipeline, seat, flush and replay; keeping it together preserves their crate-private access and closes no intermediate cycle. Switch the production, feature and test callers in `cell`, `e2e`, `kafka-connect`, `multi`, `node`, `pg-source`, `server` and the extracted erasure crate. Rewrite workspace members and dependencies, the lockfile, feature forwarding, integration tests, CI filters, live documentation and machine-readable bindings. Import `WriterSeal` from `rtdb-log`, fold metadata and history bounds from `rtdb-index`, and `KeptFork` from `rtdb-format` where callers used the old façade. Dst and test feature callers follow their implementations.

Check each consumer set against the current tree with `rg` before the move, including any lane that has landed since the inventory.
Use the single writer façade for items owned by the writer.
When a current cut would edit a module the erasure lane is moving, defer that cut and run the next independent move whose consumers can switch together.
If an erasure dependency still blocks the remainder, list the blocked modules and the dependency.
Keep `rust/crates/tx` and `rust/crates/session` outside the edits.

## What-if checks

The reference projection uses `modgraph.whatif` over offline Cargo metadata with the module prefixes above.
The Cargo projection preserves the measured normal edges, adds the direct dependencies of split modules and their consumers, and redirects the remaining `rtdb-db` edges to `rtdb-writer` in the final row.
For each cumulative projection, run `python3 -I tools/crate-graph/whatif.py OUT` over its projected `crates.json` and use the `today` depth, which includes optional normal edges.
Count strongly connected components with more than one crate and compare upward edges using the bands from `ideal.py`.
The original simulation leaves an isolated `rtdb-db` report row at the final cut because the report displayed that row unconditionally at the time.
The isolated row contributes no edges or depth.
The erasure projection assumes its concrete services consume writer ports and that test-only callers use dev dependencies.

| Cumulative step | New crate cycles (references / Cargo) | New band inversions | Total band inversions | Max Cargo depth |
|---|---:|---:|---:|---:|
| Fetched baseline and bands 1–4 review | 0 / 0 | 0 | 5 | 15 |
| 1 · acknowledged cut | 0 / 0 | 0 | 5 | 15 |
| 2 · flush cut | 0 / 0 | 0 | 5 | 15 |
| Model the erasure lane's extraction before moving its remaining writer dependencies | 0 / 0 | 0 | 5 | 15 |
| 3 · log-ended witnesses | 0 / 0 | 0 | 5 | 15 |
| 4 · terminal order | 0 / 0 | 0 | 5 | 15 |
| 5 · head opening | 0 / 0 | 0 | 5 | 15 |
| 6 · writer component and old crate deletion | 0 / 0 | 0 | 5 | 15 |

The measurements taken during the moves include any concurrent upstream changes in each move's base.

| Landed cut | Crate cycles | Band inversions | Max Cargo depth |
|---|---:|---:|---:|
| Acknowledged cut | 0 | 4 | 15 |
| Flush publication | 0 | 3 | 14 |
| Connected writer and old crate deletion | 0 | 2 | 13 |

The existing-band simulation still forms a cycle on the fetched tree.
The historical scenario in §9.2 reported 31 crates; the current simulation reports seven after intervening changes.
Use the new kernel crates.

Rebase onto freshly fetched `origin/main` before the first move and refresh the projection for any already moved modules.
After each move, run `PATH=/private/tmp/claude-501/w4/bin:$PATH bash tools/crate-graph/run.sh /private/tmp/codex-dbsplit-cg` and stop if band inversions or maximum depth increase.
Review every visibility, macro, cfg and path change before landing, including test targets.
Record the deferred Cargo filters in `VERIFY-DEBT.md` and any non-mechanical proof work in `PROOF-TASKS.md`.
Source, tests and proof bindings are unbuilt during this lane.
