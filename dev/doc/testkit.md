# Test-only crate boundaries

[Rule 6](crate-graph-target.md#rules) places reusable test helpers in test-only crates.
Production crates reach those helpers through `[dev-dependencies]`.
The simulation and conformance crates can link the helpers directly for their own test runners.

## Inventory and destinations

The inventory starts from every `rust/crates/*/Cargo.toml` feature table and follows the Rust module declarations, helper symbols, and feature activations across the repository.

| Current surface | Destination and cutover |
| --- | --- |
| `rtdb-logkeeper/testing` and `dst`, `logkeeper/src/testing/dst.rs` | `rtdb-simulation::scheduler` for the deterministic effect queue used by the cell simulation and Flight tests. The scheduler is Active, the quiescence signal is a Monitor, and the I/O handle, queued effects, decisions and tape values are passive. Logkeeper's `logkeeper_testkit` remains in Logkeeper. |
| `rtdb-simulation/dst` | Keep `keepers`, `registers`, `sched` and the cell test cases in `rtdb-simulation`. The crate itself is test-only, so these modules can compile there without a feature. |
| `rtdb-flight-sql/dst`, `flight-sql/src/dst.rs`, and `ServerDriver::{for_dst,run_dst}` | The scheduled Flight fixture owns a passive mount and witness/store wrappers and exercises Flight's private incoming transport and service. Keep that fixture and its callers in Flight under `#[cfg(all(test, feature = "multi"))]`, using the shared scheduler via a dev-dependency. Move the adapter erase cases which use the ordinary listener out of the DST gate. |
| `rtdb-flight-sql/testing`, `StoreReplyPollGate`, and the corresponding `FlightConfig` field and Store poll | Keep the Monitor and the private response hook under `#[cfg(all(test, feature = "multi"))]` in Flight. |
| `rtdb-cell/test-util`, `cell/src/testing.rs` | `rtdb-testkit` for the passive shared storage/log fakes and the cell fixture used by Multi. Keep the tests of private cell internals in `rtdb-cell` under `#[cfg(test)]`. |
| `rtdb-node/testing`, `node/src/multi_serving/cell.rs` | `rtdb-testkit` for the passive `TestCell` used by node, pgwire, Flight and conformance. Its current log fixture comes from `rtdb-db/test-util` until the db split provides its replacement. |
| `rtdb-node/testing`, `node::serving::visible_rows` | `rtdb-testkit` for the passive read fixture when it can run through the production read port. It currently calls the private read-set executor and image selector. The other test-feature forwards (`dep:rtdb-search` and `rtdb-types/test-key`) serve tests outside this helper. |
| `rtdb-index/test-support`, `read::over_bare_snapshot` | `rtdb-testkit` for the passive snapshot fixture. The catalog constructor and read state must be reachable through the normal index API. `rtdb-tx` still requests the feature in its manifest and is outside this lane. |
| `rtdb-types/test-key`, `TestLineageSecret` and `for_tests` on `LineageKeys`, `StatsSeed` and `ObjectNameKey` | `rtdb-testkit` for passive fixed lineage-secret and key fixtures using the existing derivation APIs. `rtdb-db` and `rtdb-tx` still call these helpers and are outside this lane. |
| `rtdb-identity/test-util`, `identity::fake` | `rtdb-testkit` for the passive `FakeAuthority` and scoped `FakePort`. `rtdb-db` still calls the authority and is outside this lane. |
| `rtdb-db/test-util`, `db::test_support` and the gated domain constructor | The passive `LogCell` belongs in `rtdb-testkit` after the writer split. Keep the private `Cell`, `Marks`, `Witnesses`, `collect_all` and their unit tests under `#[cfg(test)]` with the implementation that owns them. `DomainStorage`'s gated constructor follows the split with its fixture callers. |
| `rtdb-db/dst`, `rtdb-metrics/dst`, and the `rtdb-node/dst` and `rtdb-multi/dst` forwards | Scheduled Store reply decisions and checkpoint-capture hooks belong with the writer's private test seams and the scheduler in `rtdb-simulation`. The writer pipeline still names the hooks and its `dst` feature forwards to metrics. Remove the remaining forwards with that cutover. The ungated trace stream is also read by the native trace tooling. |
| `rtdb-e2e/test-util`, `e2e/src/lib.rs` | Keep the process scenarios in the existing E2E suite and make its scenario-only fixture reachable from `tests/`. `Cell` and `Node` own their fixture resources, the client and configuration values are passive, and lifecycle watches use Monitor state. Shared fakes come from `rtdb-testkit`. |
| `maintenance::rewrite` | Used only by the maintenance jobs test. It uses private error helpers, so keep the passive rewrite fixture and its caller under `#[cfg(test)]` in maintenance. |
| `tx::inspection` | Used by the tx inspection test and built unconditionally. Keep the passive decoder and its test under `#[cfg(test)]` in tx when that lane moves the test. |
| `kafka-connect::avro::java_schema::test_support` | Already private and compiled under `#[cfg(test)]`. |
| `conformance::faults` | Already owned by the test-only conformance runner. |
| `checkpoint-bench` in format, metrics, storage, node, pgwire and server | Instrumentation for the checkpoint benchmark on running processes. Its metrics and timing probes belong to that executable path. |

## Cutover order

Create the unpublished `rtdb-testkit` workspace crate and move one fixture family per commit.
Run the cutovers that can rewrite every caller in this lane first.
The db split and tx cleanup need to remove or migrate their callers before the corresponding `dst`, `test-util`, `test-support` and `test-key` features can be deleted.
Keep the cell and Flight tests that exercise private internals in their owning crates.
Update test invocations and the final verification ledger as test targets move.
