# Test-only crate boundaries

[Rule 6](crate-graph-target.md#rules) places reusable test helpers in test-only crates.
Production crates reach those helpers through `[dev-dependencies]`.
The simulation and conformance crates can link the helpers directly for their own test runners.

Status: **Done**.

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

## Writer and shared dependency cutovers

| Original surface | Destination |
| --- | --- |
| `rtdb-writer/test-util` and `LogCell` | `rtdb-testkit::log_cell` holds the passive Logkeeper cell fixture. |
| Writer `Cell`, `Marks`, `Witnesses`, `collect_all` and `DomainStorage::with_in_memory_masking_marks` | The writer's private fixture compiles in its unit tests. The placed fixture installs its in-memory registers through `DomainStorage::with_masking_marks`. |
| `rtdb-writer/dst`, `rtdb-metrics/dst` and the `rtdb-multi/dst` forward | The unused Store reply hook and its feature forwards are gone. Scheduled Flight and cell scenarios use `rtdb-simulation::scheduler`. |
| `rtdb-types/test-key` | `rtdb-testkit::keys` owns the passive fixed lineage secret and the derived keys and statistics seed. |
| `rtdb-identity/test-util` | `rtdb-testkit::identity` owns the passive fake CA and its scoped identity port. |
| `rtdb-index/test-support` | The empty feature is gone. |
| `rtdb-tx/test-support`, `replica` and `placed_attempt` | `rtdb-testkit::replica` owns the passive replica decoder. Its terminal decoder stays private to testkit. |
| `tx::inspection` | The passive operation decoder and its test compile together under `#[cfg(test)]` in tx. |
| `storage::MemoryStore` | `rtdb-testkit::memory_store` owns the passive object store and its in-memory retirement ledger. |
| `storage::sealing::keyrings::{ManualClock, UnitKeyrings::memory, UnitKeyrings::in_memory}` | `rtdb-testkit::keyrings` owns the passive lease clock and in-memory key home setup. |
| `crypt::LocalKeyService` | `rtdb-testkit::local_key_service` owns the passive key service and opens its grant-checked retirement capability through the crypt provider port. |

Writer, storage and crypt unit tests compile the shared fixture sources against their local types when testing private APIs.
The ordinary integration consumers use `rtdb-testkit` through dev-dependencies.
The native trace stream remains available to trace tooling.
