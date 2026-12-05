# Database ownership after the writer split

`1d99fbb74e` removed the `rtdb-db` crate and put its connected modules in `rtdb-writer`.
The following map records where the subsequent cuts put those responsibilities, using the [target graph](crate-graph-target.md).
Each move switched callers to the owning crate in the same commit.
The writer dissolution used existing crates throughout.

## Moved responsibilities

| Kernel band | Former writer source or responsibility | Current owner |
|---|---|---|
| 1 · log | `log_entry.rs` envelope, witnessed time and retained byte charge | `rtdb-log::segment_log` |
| 1 · log | `log_ended.rs` checked loss evidence | `rtdb-types::lost_end::LostEnd` |
| 1 · log | `multi/fresh.rs` raw head verification and concurrent fresh probes | `rtdb-log::checked_head` and `rtdb-log::FreshProbe` |
| 1 · log | `replay.rs` bounded retained-prefix reads and `multi/suspension.rs` segment scans | `rtdb-log::segment_log::SegmentLog` |
| 1 · log | `multi/fork.rs` fork head adoption, recovered fence ends and local parked segment lookup | `rtdb-log::DatabaseLog` and `rtdb-log::fenced_end` |
| 2 · store | `domain/{versioned,unrooted,retirements,tags,custody_due,receipt_seals}.rs` object keys, codecs and I/O | `rtdb-storage::{versioned,unrooted,retirements,upload_tags,custody_due,receipt_seals}` |
| 3 · keys | `domain/lineage.rs` birth records, lineage manifests, fork edges and loss links | `rtdb-crypt::lineage` |
| 3 · keys | `domain/lineage_secrets.rs` birth lookup, key-home access and checked revocation | `rtdb-crypt::lineage_secrets` |
| 3 · keys | `domain/source_credentials.rs` credential storage and lookup | `rtdb-crypt::source_credentials`, with the passive reference in `rtdb-types` |
| 4 · fold | `head.rs` opening catalog roots, catalog events, and `flush_cut::write_root` persistence | `rtdb-fold-core::catalog::roots` |
| 4 · fold | `multi/roots.rs` root image codec, checkpoint reads, and birth, loss-successor and tagged root writes | `rtdb-fold-persisted::placed_roots` and its `publication` adapter |
| 4 · fold | `multi/seat.rs` won and withdrawn capabilities, root recovery, verified predecessor walk and reseal | `rtdb-fold-persisted::placed_roots::recovery` |
| 5 · writer | Parent-root fetching for fork and recovery checks | `rtdb-writer::parent_roots` |
| 3 · keys | Root registry, disposal tombstones and retained lineage pins | `rtdb-keys::storage` |
| 4 · fold | `domain/erase_ledger.rs` cached erase and revocation reads, masking leases and record I/O | `rtdb-index-ledger::erase_ledger` |
| 4 · fold | `domain/erase_predicate.rs`, erase ledger mark and source-read contracts | `rtdb-index-mask::erase_predicate` and `rtdb-index-mask` |
| 5 · writer | Store lease admission, expiry and recovery grace | `rtdb-writer::multi::store_hold` |
| 4 · fold | Restorable range and fork cap, and read mirrors of verified heads | `rtdb-fold-persisted::persisted::history` and `rtdb-fold-persisted::exact_mirror` |
| 5 · transaction policy | `log_entry.rs` typed codec, masking and suspension classification, committed record application, and Store delivery read checks | `rtdb-tx::{log_entry,replay,store_delivery}` |
| 6 · erasure | Concrete collection and erasure passes, adapter erasure, differential cases, and collection after a fork edge closes | `rtdb-erasure`, especially `passes::{collection,collector,adapter_erase,erase_progress,erasure}` |
| 7 · cell | `terminal.rs` terminal ordering, decision, reply and kept seal | `rtdb-cell::lifecycle::terminal` |
| 7 · directory | `log_ended.rs` disposal evidence and the passive timer contract from `multi/{obligations,obligation_sink}.rs` | `rtdb-directory::{log_ended,obligations}` |
| Test | Shared memory-backed Logkeeper cell and placed fixtures | `rtdb-testkit` |

## Remaining writer modules

Paths are relative to `rust/crates/writer/src/`.
A passive service runs on its caller's task.
An Active Object selects ready events and advances state.
A Monitor Object exposes progress that another task can wait for and read again.

| File | Role |
|---|---|
| `lib.rs` | Public writer façade and white-box test module declarations. |
| `acknowledged.rs` | Passive retained-write accounting, charges and acknowledgement at the applied cut. |
| `domain.rs` | Passive composition of writer options, storage and key handles, job entry points and the collection and adapter erasure ports. |
| `domain/dispatch.rs` | Active compact and rewrite dispatcher with passive pacing and worker lookup. |
| `domain/jobs.rs` | Passive compact, rewrite and derived-publication job planning against pinned roots. |
| `flush_cut.rs` | Passive frozen-live flush, publication preparation and bounded page encoding. |
| `multi.rs` | Writer aggregate and committed state, admission capabilities and read façade. `AppliedWatch` observes applied progress through a monitor. |
| `multi/adapter_submit.rs` | Passive adapter submit, exact receipt and handoff from the closing writer epoch. |
| `multi/backup.rs` | Passive ordered pin, release and held change-feed cursor operations, plus basis-time lookup. |
| `multi/custody.rs` | Passive writer custody bindings and cached revocation progress. |
| `multi/erase_ledger.rs` | Passive writer-side ledger recording and mask publication order. |
| `multi/erase_port.rs` | Passive erasure pass port over the writer's retained cut and publication operations. |
| `multi/erase_predicate.rs` | Passive predicate resolution at an exact writer cut with a read bound. |
| `multi/erasure.rs` | Passive views and work over the writer's committed erasure state. |
| `multi/flush.rs` | Passive flush cut ordering, root publication, retirement, and collection scheduling. |
| `multi/fork.rs` | Passive root selection, flush and append of fork pins, fork-cap settlement, and parked fork preparation. |
| `multi/format_gate.rs` | Passive format-admission port for the writer. |
| `multi/fresh.rs` | Passive comparison of a verified head with the writer's seat and applied cut. |
| `multi/funded.rs` | Passive append order, read-back and settlement of funded work. |
| `multi/ingest.rs` | Passive external-source ordering, replay eligibility and writer submissions. |
| `multi/obligation_sink.rs` | Passive delivery of newly committed obligations and identification of requests that can revoke custody. |
| `multi/obligations.rs` | Passive calculation of what the writer owes from its applied head and the park cut it is handing off. |
| `multi/park.rs` | Passive park cut, fence, root publication and final epoch release. |
| `multi/pipeline.rs` | Active owner of attached database state, choosing ordered commands, priority controls and completed flush uploads. |
| `multi/pipeline/ports.rs` | Passive request ports for the actor, returning values and capabilities to the cell. |
| `multi/pipeline/serial.rs` | Passive execution of a single transaction with local, scoped or epoch-bound admission. |
| `multi/quarantine.rs` | Passive writer withdrawal on equivocation and checked recovery-bound recording. |
| `multi/reclaim.rs` | Passive completion of committed erase receipts, key-destroy work and publication of successor views. |
| `multi/restore.rs` | Passive retained cut selection, restore append, and private successor publication. |
| `multi/seat.rs` | Passive seat with keeper time, lifecycle state and one health value for the applied prefix, log regression or equivocation quarantine. |
| `multi/store_floor.rs` | Passive ordered Store floor advance and reclamation. |
| `multi/store_hold.rs` | Passive Store lease admission and timed read turns. |
| `multi/store_hold/leases.rs` | Passive registry of Store receipt and turn leases for one writer epoch. |
| `multi/store_hold/admission.rs` | Passive admission law for a leased Store read at the writer cut. |
| `multi/suspension.rs` | Passive writer fence, scope admission, and interpretation of the log's verified read range. |
| `multi/timed_store.rs` | Passive timed Store admission, append, commitment and receipt. |
| `replay.rs` | Passive scheduling and installation of an applied prefix, foreground versus replay I/O selection, and withdrawal after regression. |
| `multi/test_support.rs` | White-box fixture entry points. |
| `multi/test_support/cell.rs` | White-box in-memory database fixture and witness values. |
| `multi/tests.rs` | Writer pipeline, Store, holds, custody and publication scenarios. |
| `multi/tests/adapter.rs` | Adapter receipts, seals and writer retries. |
| `multi/tests/erasure.rs` | Writer-local erasure admission, masking, rearming and replay scenarios. |
| `multi/tests/seated.rs` | Writer seat, roll, replay, fork and parked history scenarios. |
| `multi/tests/source.rs` | Writer source ingest scenarios. |
| `multi/tests/suspension.rs` | Suspension fence, bounded reads and resume scenarios. |

## Size and dependency checks

| `rtdb-writer` snapshot | Tracked Rust files | Tracked Rust lines | Production-region lines | Test-region lines |
|---|---:|---:|---:|---:|
| `1d99fbb74e` | 62 | 28,442 | — | — |
| Writer split | 43 | 20,886 | 9,691 | 15,868 |

The production and test region counts come from `tools/crate-graph`.
Its test count includes the erasure passes and Logkeeper fixture mounted by the writer under `cfg(test)`.
Tracked Rust lines count physical lines in the writer's own `.rs` files.

The landed cuts keep zero band inversions and a maximum Cargo depth of 11 at the final measurement.
The usage pass checks internal edges after each move and keeps test-only and feature-only uses in their corresponding manifest sections.
Azure, GCS, Kafka and Postgres retain their existing feature entry points.

## Remaining seams

`rtdb-tx::replay::Committed` applies decoded records and supplies the state that writer admission, read-back and flush publication use.
The ordered effect composition and mixed log replay drivers bind to that source, as recorded in [PROOF-TASKS.md](../../PROOF-TASKS.md#transaction-replay-source-after-the-writer-split).
The live Verus areas `retained_watch_ack` and `retained_store_delivery` still mount `writer/src/acknowledged.rs` and `writer/src/multi/store_hold/admission.rs`.
The checked-in [thin shells](../../verification/rtdb/shells/) bind each moved evidence check to its current owner.

`DomainStorage` and `MultiDatabase` supply data and effects through the cell's birth, seat, park, fork, restore, loss and disposal ports.
The cell installs the ports for a writer's seat together.
Each park attempt carries its prepared cut through timer arming and evidence retention to its cold seal.
Nodes supply pool lookup independently of their head feed and keeper watch.
The cell transfers each opened database to the pipeline and sends its lifecycle operations to the same queue as transaction admission.
The actor publishes settled status for synchronous scheduler and health reads.
Fresh keeper probes and captured flush uploads can run concurrently with the actor, which confirms the cut and installs the results.
The writer tests inspect writer-local state, and the erasure tests exercise their own passes over the shared placed fixture.
Compile and execution checks are deferred in [VERIFY-DEBT.md](../../VERIFY-DEBT.md).
