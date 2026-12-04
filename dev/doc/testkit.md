# Test-only crate boundaries

[Rule 6](crate-graph-target.md#rules) places reusable test helpers in test-only crates.
Production crates reach those helpers through `[dev-dependencies]`.
The simulation and conformance crates can link the helpers directly for their own test runners.

## Shared fixtures and private tests

The inventory starts from every `rust/crates/*/Cargo.toml` feature table and follows the Rust module declarations, helper symbols, and feature activations across the repository.
The paths below include the source of each moved fixture and its destination.

| Original surface | Destination |
| --- | --- |
| `rtdb-logkeeper/testing` and `dst`, `logkeeper/src/testing/dst.rs` | `rtdb-simulation::scheduler` owns the deterministic effect queue. |
| `rtdb-simulation/dst` | The existing `keepers`, `registers`, `sched`, and cell scenarios compile in the test-only simulation crate. |
| `rtdb-flight-sql/dst`, `flight-sql/src/dst.rs`, and `ServerDriver::{for_dst,run_dst}` | The scheduled Flight fixture and its callers remain under `#[cfg(all(test, feature = "multi"))]` because they exercise the server's private incoming path. |
| `rtdb-flight-sql/testing`, `StoreReplyPollGate`, and the corresponding `FlightConfig` field and Store poll | Flight's private response hook and its Monitor remain under `#[cfg(all(test, feature = "multi"))]`. |
| `rtdb-cell/test-util`, `cell/src/testing.rs` | `rtdb-testkit::cell` holds the passive memory-backed storage, writer and log doubles and their shared scenarios. |
| `rtdb-node/testing`, `node/src/multi_serving/cell.rs`, and `node::FixedWitnesses` | `rtdb-testkit::placed` holds the passive placed cell and fixed witnesses used by node, pgwire, Flight and conformance. |
| `rtdb-node/testing`, `node::serving::visible_rows` | `rtdb-testkit::visible_rows` reads the selected rows and total count through the index prefetch port at one cut. |
| `rtdb-index/test-support`, `read::over_bare_snapshot` | `rtdb-testkit::snapshot` builds the passive snapshot fixture from the existing catalog constructor and read entry point. |
| `rtdb-e2e/test-util`, `e2e/src/lib.rs` | The E2E scenario test owns its process fixture in `e2e/tests/support`. |
| `maintenance::rewrite` | The passive rewrite fixture and its job tests compile under `#[cfg(test)]` in maintenance, where the fixture can call the private error helpers. |
| `kafka-connect::avro::java_schema::test_support` | Already private and compiled under `#[cfg(test)]`. |
| `conformance::faults` | Already owned by the test-only conformance runner. |

The simulation scheduler is Active, the quiescence signal is a Monitor, and the I/O handle, effects, decisions and tape values are passive.
Logkeeper's own `logkeeper_testkit` remains in Logkeeper.
The ordinary-listener adapter erase cases remain Flight integration tests.
Cell tests that need private keeper wiring remain under `#[cfg(test)]` in `rtdb-cell`.
The E2E fixture handles and client are passive, the process drivers are Active, and lifecycle watches use Monitor state.
The `checkpoint-bench` features in format, metrics, storage, node, pgwire and server instrument running processes for the benchmark.

## Remaining cutovers

| Current surface | Destination and dependency |
| --- | --- |
| `rtdb-db/test-util` and `db::test_support::LogCell` | Move the passive log fixture to `rtdb-testkit` after the writer split provides its owning ports. |
| `db::test_support` private `Cell`, `Marks`, `Witnesses`, `collect_all`, and `DomainStorage::with_in_memory_masking_marks` | Keep private fixture code with the writer's unit tests and move the shared masking-mark helper with its fixture callers. |
| `rtdb-db/dst`, `rtdb-metrics/dst`, and the `rtdb-multi/dst` forward | Move Store reply and checkpoint-capture hooks with the writer's private test seams and the scheduler in `rtdb-simulation`. |
| `rtdb-types/test-key`, `TestLineageSecret` and `for_tests` on `LineageKeys`, `StatsSeed` and `ObjectNameKey` | Move the passive fixed secret and key fixtures to `rtdb-testkit` once the db and tx callers can switch to the new paths. |
| `rtdb-identity/test-util`, `identity::fake` | Move the passive `FakeAuthority` and scoped `FakePort` to `rtdb-testkit` once the db callers can switch. |
| `rtdb-index/test-support` | Delete the empty feature once the tx manifest stops requesting it. |
| `rtdb-tx/test-support`, `tx::replica`, and `tx::placed_attempt` | Move the passive replica decoder and its private terminal support to `rtdb-testkit` with the resolve integration callers. |
| `tx::inspection` | Keep the passive decoder and its test under `#[cfg(test)]` in tx when that lane moves the test. |
| `storage::MemoryStore`, `storage::sealing::keyrings::{ManualClock,UnitKeyrings::memory}`, and `crypt::LocalKeyService` | Move the test doubles to `rtdb-testkit` as the db and tx consumers and the storage-private implementation dependencies are resolved. |

The placed fixture uses `rtdb-db/test-util` for `LogCell` and the in-memory masking-mark helper.
Flight selects the writer's `dst` instrumentation through its dev-dependency.
The ungated native trace stream is consumed by trace tooling.
