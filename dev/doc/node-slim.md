# Make node a wiring crate

[Rule 4](crate-graph-target.md#rules) reserves process configuration, startup and the binding of implementations to ports for the process boundary.
The first inventory counted 52 files and 17,739 physical source lines at `854ce830e2`.
There are now two files and 62 physical lines in `rust/crates/node/src`, including the assembly test.
The `rtdb-multi node` launcher and embedded region use the shared process assembly in `rtdb-host`.

The held-feed commit `04c77cd559` targeted owned relations, worlds and hosted controls.
Main removed those surfaces in `6b28d62a2d`.
The surviving row, Store and adapter feeds use the session's serving capabilities over a held cut.

## Current inventory

| Module | Classification | Role |
| --- | --- | --- |
| `lib.rs` | Wiring stays | Registers the node assembly test. |
| `held_query_delivery_tests.rs` | Wiring stays | Assembles a real node and exercises delivery across a same-placement reopen and a fresh placement. |

## Moved boundaries

| Responsibility | Owner |
| --- | --- |
| Attachment command port, open reservations, command loop, reopen guard, placement coordinates and membership | `rtdb-cell` |
| Connection state, auth, prepared statements, transaction capture, SQL write admission and retry | `rtdb-session`, with preparation in `rtdb-sql` and resolution in `rtdb-resolve` |
| Placed runtime, attachment capabilities, query admission and observer inputs | `rtdb-session`, with the cell catalog and the configured query runtime injected at startup |
| Placed serving and follower reads, row changes, Store watches and adapter changes | `rtdb-session`, with persisted inputs and Store rules in `rtdb-fold` and execution in `rtdb-query` |
| Mounted custody response, release coordination and held SQL delivery | `rtdb-session`, with retirement, census and carrier evidence in `rtdb-erasure` |
| Source ingestion task and writer work admission | `rtdb-writer` |
| Configuration, host clocks, platform adapters, controller and listener startup, and registration of observations and backends | `rtdb-host` and the process launchers |
| Wire adaptation | `rtdb-pgwire`, `rtdb-flight-sql`, `rtdb-native-api`, `rtdb-store-api` and `rtdb-adapter-server` |

## Dependency checks

The offline workspace graph has no incoming edges to `rtdb-node`, including dev-dependencies.
Flight and the C ABI consume the session runtime directly, and the protocol and conformance fixtures consume the shared process assembly.
Maximum depth is 11, with zero band inversions, sub-band inversions, unused normal edges, test-only normal edges and non-optional feature-only edges.

`whatif.py` found depth 12 when a direct session-to-resolver edge still lay under Flight's dependency on node.
The placed-write cut first used a resolver port, and the later runtime cut moved Flight to session as it added the session-to-resolver edge.
The resulting graph retains maximum depth 11.
