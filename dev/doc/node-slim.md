# Make node a wiring crate

[Rule 4](crate-graph-target.md#rules) leaves configuration, startup and the binding of implementations to ports in the process.
The first inventory counted 52 files and 17,739 physical source lines at `854ce830e2`.
The inventory below covers all nine files and 1,556 physical source lines in `rust/crates/node/src` at `42c1beee50`, including embedded tests.

The held-feed commit `04c77cd559` targeted owned relations, worlds and hosted controls.
Main removed those surfaces in `6b28d62a2d`.
The surviving row, Store and adapter feeds use the session's serving capabilities over a held cut.

## Current inventory

| Module | Wiring that stays | Logic and destination |
| --- | --- | --- |
| `lib.rs` | Process entry points and configuration exports. | Move exports with their owners and update the callers directly. |
| `arrow_flow.rs` | Install the process's stderr observer and read its sampling configuration. | The observer passively holds its sampling counter. |
| `config.rs` | Parse and default the process's capacities, time zone and feature choices. | Pass the resolved settings to the session and cell ports. |
| `date_platform.rs` | Plug the host's environment, zone files, locale and clock into the date platform. | The platform and clock act on the caller's task. |
| `database.rs` | Supply storage, a resolver, a query budget, observation and the serving driver to a new attachment. | `rtdb-cell` owns the passive attachment lifetime and placement identity. `rtdb-session` owns the adapter, custody and placed-write bindings, as well as read and write accounting tied to an attachment. Protocol crates own translation of the attachment identity to wire values. |
| `node.rs` | Construct the budgets and install observers, accelerators, the date platform, and the cell driver. | `rtdb-cell` owns the lifecycle driver, open slots and cancellation monitor. `rtdb-session` owns the passive native session service, admission, held read and write application, and receipt recovery. `rtdb-query` executes the captured plan and fragments, and `rtdb-fold` interprets the captured cut. Protocol listeners obtain these capabilities through ports. |
| `metrics.rs` | Register the process's observers and hook up their sources. | `rtdb-cell` supplies the attachment inventory. The owners of the session counters and query plan cache supply their rows through `rtdb-observe`. The current passive observer holds weak handles and funds each result. |
| `runtime.rs` | Provide the user, metric and catalog collaborators. | `rtdb-session` owns the passive query catalog provider that captures a cut for role memberships. |
| `held_query_delivery_tests.rs` | Exercise an assembled node across a continued and fresh placement. | The passive production delivery guard is in `rtdb-session`. |

## Moved boundaries

| Responsibility | Owner |
| --- | --- |
| Attachment command loop, reopen guard, placement coordinates and membership | `rtdb-cell` |
| Connection state, auth, prepared statements, transaction capture, SQL write submission and retry | `rtdb-session`, with preparation in `rtdb-sql` and an injected resolver from `rtdb-resolve` |
| Placed serving and follower reads, row changes, Store watches and adapter changes | `rtdb-session`, with persisted inputs and Store rules in `rtdb-fold` |
| Mounted custody response, release coordination and held SQL delivery | `rtdb-session`, with retirement, census and carrier evidence in `rtdb-erasure` |
| Source ingestion task and writer work admission | `rtdb-writer` |
| HTTP health rendering, launcher defaults and storage backend registration | `rtdb-host` |
| Wire adaptation | `rtdb-pgwire`, `rtdb-flight-sql`, `rtdb-native-api`, `rtdb-store-api` and `rtdb-adapter-server` |

## Dependency checks

The measured maximum depth is 11, with zero band inversions, sub-band inversions, unused normal edges, test-only normal edges and non-optional feature-only edges.
`whatif.py` found depth 12 for a direct session-to-resolver dependency.
The landed write move instead calls the resolver through a placed-write port.
The custody move's candidate added session edges to cell and erasure after the composed-index consolidation shortened those paths, keeping depth 11.

`rtdb-adapter-server` already uses the session attachment port.
The remaining normal dependents of node are `rtdb-flight-sql`, `rtdb-host`, `rtdb-ffi` and `rtdb-conformance`.
`rtdb-pgwire` and `rtdb-e2e` still use node fixtures through dev-dependencies.
The process cutover needs a session-facing Flight host port for the current attachment, native session, and captured follower routes, followed by the host and fixture cuts.
