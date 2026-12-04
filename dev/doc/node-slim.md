# Make node a wiring crate

[Rule 4](crate-graph-target.md#rules) leaves configuration, startup and the binding of implementations to ports in the process.
At `854ce830e2` the node has 52 source files and 17,739 physical source lines, including embedded tests.
The inventory names paths relative to `rust/crates/node/src`.
A passive value or service does its work on the caller's task, an Active object owns a choice between events, and a Monitor owns state callers can wait on.

The earlier owned feed in `04c77cd559` targeted owned relations, worlds and hosted controls.
Main removed those surfaces in `6b28d62a2d`.
The surviving feeds are the row change feed, the ordered Store changes and watch, and adapter changes.

## Inventory

| Module | Classification and destination | Role and state |
| --- | --- | --- |
| `lib.rs` | Wiring stays | Passive wiring façade |
| `config.rs` | Wiring stays | Passive process options, defaults and environment inputs |
| `date_platform.rs` | Wiring stays | Passive process adapters for environment, timezone, locale and clock |
| `runtime_clock.rs` | Wiring moves to `rtdb-host::process_runtime` | Passive selection of the shared process clock and worker stack |
| `arrow_flow.rs` | Wiring stays | Passive stderr observer with a sampling counter and process environment configuration |
| `kafka_connect.rs` | Wiring stays for backend registration, logic moves to `rtdb-kafka-connect` | Passive source factory and credential translation, Active driver where it chooses between connection work and shutdown |
| `postgres.rs` | Wiring stays for backend registration, logic moves to `rtdb-pg-source` | Passive source factory and credential translation |
| `node.rs` | Wiring stays for services, factory assembly and installing ports, logic moves to `rtdb-cell` and `rtdb-session` | Active `NodeDriver` handles lifecycle commands, Monitor `NodeRun` publishes shutdown, passive `Node`, `PlacedOpenPermit` and `Reopen` hold run and placement capabilities, passive `NativeSession` and its service own commands and bound placement |
| `node/durable_range.rs` | Logic moves to `rtdb-session`, range decisions remain in `rtdb-fold` | Passive `DurableRange` and private evidence values bind a relation and range to a held cut |
| `node/funded_mutation_clock.rs` | Logic moves to `rtdb-session` | Passive `FundedMutationClock` binds ordered transaction evidence to a placement |
| `node/transaction_evidence.rs` | Logic moves to `rtdb-session` | Passive validation of an observed transaction result |
| `catalog.rs` | Logic moves to `rtdb-cell` | Monitor `DatabaseCatalog` owns attached and reopening members, passive placement token and command values describe membership transitions |
| `database.rs` | Wiring stays for `DatabaseFactory`, attachment logic moves to `rtdb-cell` | Passive `Database` owns one attachment, its resources and accounting, cancellation is a lifetime signal |
| `health.rs` | Logic moves to `rtdb-cell` for availability and `rtdb-host` for HTTP formatting | Passive checks read current attachments, passive response carries status and headers |
| `metrics.rs` | Wiring stays for observation registration, logic moves to `rtdb-cell` for attachment accounting | Passive observer reads weak catalog and plan handles and returns funded rows |
| `runtime.rs` | Wiring stays for catalog provider registration, logic moves to `rtdb-session` | Passive providers carry collaborators and the runtime resolves catalog rows for one read |
| `scan_dispatch.rs` | Logic moves to `rtdb-session`, process installs the chosen dispatcher | Active dispatch task runs delegated work, passive answer owns its join and cancellation on drop |
| `placed_receipts.rs` | Logic moves to `rtdb-session`, replica read port belongs with its evidence in `rtdb-log` or `rtdb-fold::persisted` | Passive receipt authority, epoch recovery, codec and protected read evidence |
| `session.rs` | Logic moves to `rtdb-session` | Passive log and transaction captures own read evidence for a session, residency materializes only requested tables |
| `signed_time.rs` | Logic moves to `rtdb-tx` | Passive `CertifiedDecisionClock` owns the database identity it can admit |
| `sql_snapshots.rs` | Logic test moves with capture and cut residency | Passive test fixture builds an exact sealed basis |
| `sql_write.rs` | Logic moves to `rtdb-session` for command lifetime and `rtdb-resolve` for resolution | Passive `OpenWrite` owns private staged writes and the read flag, passive attempt and retry values drive the caller's submission |
| `statement.rs` | Logic moves to `rtdb-session` | Passive `PreparedSql` holds parsed syntax and result policy, `CachedPlan` retains one replayable plan and its admission |
| `control.rs` | Logic moves to `rtdb-session` | Passive command options and result values, evaluation mutates the caller's session state |
| `multi_serving.rs` | Wiring stays for binding capabilities, logic moves to `rtdb-cell` for placed lifecycle, `rtdb-session` for delivery and feed admission, `rtdb-writer` for submissions and `rtdb-erasure` for custody | Passive driver delegates individual operations, passive delivery owns its read guard, Active source and workload tasks drive work, follower progress waits on applied state |
| `multi_serving/derived.rs` | Logic moves to `rtdb-fold::persisted` | Passive extraction of derived files from the captured read |
| `multi_serving/source_ingest.rs` | Logic moves to `rtdb-writer` | Active source loop chooses between driver completion, backoff and cancellation, passive ingest port records its last commit |
| `multi_serving/view_cache.rs` | Logic moves to `rtdb-cell` | Monitor coalesces waiters on one fresh view round and hands off a completed result |
| `multi_serving/work_gate.rs` | Logic moves to `rtdb-writer` | Monitor gates admission and waits for existing work to drain |
| `serving.rs` | Logic moves to `rtdb-session` for serving capabilities and read admission, `rtdb-index-store` for Store reads and `rtdb-fold::persisted` for row reconstruction | Passive capabilities and read, change and watch requests, pages and sources, watch waits on the writer's applied Monitor |
| `serving/adapter_changes.rs` | Logic moves to `rtdb-session`, frames remain in the adapter protocol crates | Passive adapter feed request, cursor data, change and expired restore results |
| `serving/adapter_read.rs` | Logic moves to `rtdb-session`, frames remain in the adapter protocol crates | Passive range, work allowance, row origin and result page |
| `serving/batches.rs` | Logic moves to `rtdb-fold::persisted` | Passive bounded window and applied batch projection |
| `serving/custody.rs` | Logic moves to `rtdb-erasure` | Passive custody scan, inventory, occurrence and vault opener hold evidence scoped to a cut |
| `serving/custody_release.rs` | Logic moves to `rtdb-erasure` for release decisions and `rtdb-session` for authenticated presentation | Passive carrier observation, release coordinator and carrier log port |
| `serving/custody_release/derivative_retirement.rs` | Logic moves to `rtdb-erasure` | Passive retirement scan, request, disposition, evidence and page |
| `serving/custody_release/epoch_retirement.rs` | Logic moves to `rtdb-erasure` | Passive epoch and route retirement state, evidence source, request and receipt |
| `serving/custody_release/epoch_retirement/page.rs` | Logic moves to `rtdb-erasure` | Passive retirement census and page predicates |
| `serving/custody_release/epoch_retirement/retired_cut.rs` | Logic moves to `rtdb-erasure` | Passive close and cut predicates |
| `serving/custody_release/mounted.rs` | Logic moves to `rtdb-session` for connection-owned custody and `rtdb-erasure` for release | Passive mount, provider slot, response owner and bound evidence, cell supplies attachment access |
| `serving/custody_release/mounted/inherited.rs` | Logic moves to `rtdb-erasure` | Passive projection of inherited response and contributor evidence |
| `serving/custody_release/original.rs` | Logic moves to `rtdb-erasure` | Passive original and inherited receipt and observation values, attached carrier log calls a narrow port |
| `serving/custody_release/survivor_readiness.rs` | Logic moves to `rtdb-erasure` | Passive enrollment seals, census, readiness request and attestation |
| `serving/custody_release/survivor_readiness/admission.rs` | Logic moves to `rtdb-erasure` | Passive readiness and census predicates |
| `serving/cut.rs` | Logic moves to `rtdb-fold::persisted` for read law and `rtdb-session` for query residency | Passive read demand, residency and lookup state |
| `serving/ranked_ivf.rs` | Logic moves to `rtdb-vector` | Passive ranked request, target, staged replacement and catalog |
| `serving/reads.rs` | Logic moves to `rtdb-fold::persisted` | Passive cut and batch-time lookup over a caller-supplied head and files |
| `serving/restart.rs` | Logic moves to `rtdb-session` | Passive retry state for the caller's read and delivery |
| `serving/sizes.rs` | Logic moves to `rtdb-index-store` for the size calculation and `rtdb-session` for read orchestration | Passive storage size calculation over a held read |
| `serving/store_changes.rs` | Logic moves to `rtdb-index-store` | Passive range-normalized request and changed-key page, including restore boundary |
| `serving/store_watch_window.rs` | Logic moves with the Store read predicates to `rtdb-index-store` | Passive watch window and cursor classification |
| `serving/visibility.rs` | Logic moves to `rtdb-session` for scoped calls and `rtdb-fold::persisted` for event visibility | Passive label scope, write and read admission and visibility projection |

Inline test modules follow their items, with tests that need a full process staying at the node entry point.
The `node.rs` test declaration for `quarantine_tests` points at a file upstream removed in `51d06f2e54`; it has no implementation to classify.

## Cut order and graph checks

The candidate graphs preserve acyclicity and add zero band or sub-band inversions after the prerequisite cuts.
The eight simulated stages include a separate final process cutover after the lifecycle changes.
Several candidates still raise the workspace's maximum depth, so they require further edge cuts before landing.
At the inventory revision the baseline depth is 11.
A direct session dependency on resolve puts preparation one level deeper; move the prepared DML contract into an existing lower owner or pass it through a lower port first.
A session dependency on the complete cell, writer, or erasure services also lengthens the path through the process; introduce only the lower-band ports those session calls need.
The Store size orchestration uses a session caller so the Store fold gains no dependency on the index reader.
Use existing owners for shared contracts and require the maximum depth to stay at or below the current baseline after every cut.

Run `graph.py` and `usage.py` on offline workspace metadata and run `python3 -I tools/crate-graph/whatif.py OUT` on each candidate manifest graph.
Compare normal-edge reachability and `ideal.py` band and sub-band inversions to the starting graph.
The current graph already has test-only dependencies from query and SQL back to session, so keep the distinction between production edges and dev edges when comparing.
Every landed cut refreshes `usage.txt`, removes unused edges it created, demotes test-only dependencies and makes feature-only dependencies optional.
Azure, GCS, Kafka and PostgreSQL stay available through process features.

| Cut | Normal edge shape and prerequisites |
| --- | --- |
| Statement preparation, read restarts and SQL control | Protocols and node call session, session calls query, SQL, query preparation, expression functions and resolution. A whole control move waits for the connection service port. |
| Connection, held SQL reads and transaction writes | Session calls query, resolve and attachment ports. Move capture and transaction data independently of concrete `Database` and `Node` by giving those collaborators ports. Cell owns membership and has no edge to session. |
| Store watch and changes, adapter feeds and row batches | Store change pagination uses index-store and index-meta within the fold band. Session depends on those passive reads and wraps cancellation, watch waiting and held delivery. Adapter wire translation calls the session from adapter-server. |
| Read selections and projections | Index-reader calls fold and the existing index adapters. Separate operations needing query interfaces or the combined index façade before moving them below query. Ranked vector uses its existing fold edges. |
| Custody release | Erasure uses narrow carrier, inventory and attachment ports. Mounted session delivery owns the authenticated handle. Move predicates with their static proof paths. |
| Writer tasks and clock admission | Writer takes its existing ingest collaborators and owns draining. The timed cutoff admission uses tx's existing types edge. |
| Lifecycle, observation and process cutover | Cell owns the attachment catalog once it has lower-band capability ports. Host plugs in the protocol, storage backends, observations and source factories. Remove protocol dependencies on node before putting node in the process band. |

Whole-file relocations that reference `Node`, `Database`, `ServingDriver` or an upper-band query interface would send the destination back through the node or an upper band.
Extract the lower capability with its inputs and outputs first, then move the caller.
In particular, moving a session implementation as-is would add `session → node → session`, moving a cell attachment as-is would add `cell → node`, and moving Store or custody code with its entire serving façade would add fold or erasure → node.
Track proof changes that require more than path updates in `PROOF-TASKS.md`.
