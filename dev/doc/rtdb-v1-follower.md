# Native Multi follower integration

The opt-in listener serves one existing local replica of a ready plain Multi deployment.
The cell is responsible for selecting that replica, owning the current assignment lease, and delivering the per-assignment credentials and TLS trust to the worker.

## Host

The in-process Multi runtime that hosted this listener has been removed, together with `rtdb node --multi --native-follower` and `MultiRuntime::bind_native_follower`.
`rtdb_flight_sql::ServerDriver::bind_follower` and `rtdb_flight_sql::NativeFollowerAssignment` remain, but no in-tree process binds them.
The rest of this document describes the listener's contract for a host that does.

## Listener

Run `ServerDriver::run(self)` and publish `ServerHandle::address()` as `FollowerAssignment.endpoint` only for that assignment.
The bound address identifies the transport, while a successful authenticated progress probe establishes readiness.
The worker can pass that endpoint, the TLS trust and the Basic credential to `native_store_runtime::rtdb::FollowerRoute::plain_multi`.
Send exactly one `x-xtdb-database` header on each call with the value `NAME@INCARNATION`, where the incarnation is 32 lowercase hex digits without hyphens.
The listener admits authenticated Flight handshake, `rtdb.v1.Capabilities`, the exact scope actions and Query DoGet.
With a linked Store release, a verified handshake that agrees on that release also admits `rtdb.store.v1.Read`, `Watch`, `ChangedKeys` and `Rank` for the assigned database.
Capabilities advertises `query`, `query.track`, `query.page`, `query.applied-position`, `query.follower-progress` and `query.exact-scope`.
Transact, including effect-free validation, TxStatus, Changes, ordinary Flight SQL, administration, custody operations and other Flight actions are refused at dispatch.
Forwarded peer headers cannot admit a call on this listener, and the legacy fresh-replica proxy keeps its existing Query refusal.
Query uses one database snapshot and read-only SQL, so SQL mutations, DDL and session commands are also refused.

The cell stops renewing the assignment, drains the Bijection attachment, calls `ServerHandle::shutdown()` and joins the Flight driver.
Stopping this listener releases only its local replica reservation.
The cell owns retirement of the assigned member's local copy and must compare the full assignment before stopping or removing it.

## Query and progress

Use `Source { branch: "main", layer: MERGED, at: Latest | AtLeast(basis) | Exactly(basis) }`.
Latest and AtLeast capture the current locally applied cut.
An ahead request can be retried as apply progresses.
Exactly echoes the retained cut byte-for-byte, including on an empty or continued page.
Tracking and pagination use the existing native token authority for the same incarnation.
Receiver clock and protected release evidence require their owning routes.

Use `rtdb.v1.OpenExactRead` with the exact Basis, tracking mode and a TTL of at most 2,000 milliseconds.
The open captures the selected native view on the verified assignment and retains its storage before returning the opaque scope.
The response attests the selected basis, system time, applied position and assignment so a guest can be admitted before its first page.
The open and scoped pages use the locally retained cut and require neither a writer-head sample nor an available writer.
Send `QueryRequest.exact_read_scope` (tag 16) on every plain SQL page in the same Flight session.
Each request must use the same exact Basis and tracking mode, and a continuation belongs to that scope and query.
Delivery rechecks the attached follower and the captured key generation.
For scoped pages with `observe_applied_position`, the trailer reports the exact applied position and the assignment fields of `follower_progress`.
Use the unscoped readiness query below to obtain the writer head and retained floor.
Call `rtdb.v1.CloseExactRead` to release the scope early.
An expired scope fails with `rtdb/exact-scope-expired`.

For `FollowerPlacement::watermarks`, issue `SELECT 1 LIMIT 0` at `Exactly(actual_basis)` with `QueryRequest.observe_applied_position = true` (tag 9) over the same private TLS route.
Check that `QueryTrailer.basis` (tag 1) exactly equals `actual_basis` and `QueryTrailer.applied_position` (tag 8) is present.
Require `QueryTrailer.follower_progress` (tag 9) and compare the database, incarnation, positive placement epoch, assignment ID and endpoint to the installed assignment.
`FollowerProgress.writer_head` (tag 6) is the opaque Basis of the settled writer head and `FollowerProgress.writer_head_position` (tag 7) is its comparable position.
Return the selected Basis and position as `applied`, the two writer-head fields as `writer_head`, and the native oldest retained cut and position as `retained_from`.
The retained floor helps choose a worker and each native open verifies the actual cut.
Both positions come from the incarnation's recorded transaction cuts and may skip journal positions used for controls or unsettled transactions.
The writer head is sampled from the authenticated committed journal prefix after the replica takes its local selection, with a live writer lease in that prefix.
Subtract positions only within the verified assignment's incarnation and keep both Basis values opaque.
The progress reply is authenticated by the live TLS connection to that assignment's endpoint.

| Condition | Flight result |
| --- | --- |
| Exactly or AtLeast names a cut ahead of local apply | `rtdb/basis-ahead` |
| Exact cut no longer readable or no retained cut at that position | `rtdb/cursor-expired` or `rtdb/erased-under-view` |
| Basis belongs to another incarnation | `rtdb/foreign-basis` |
| Selector differs from the installed assignment | `rtdb/follower-assignment` |
| Exact local attachment has detached | `rtdb/follower-unavailable` |
| Writer head cannot cover the selected cut or its current lease is absent | `rtdb/follower-progress-unavailable` |
| Source or authority option is unavailable | `rtdb/unsupported` with feature `query.follower-source` or `query.follower-authority` |
| RPC outside the allowlist | gRPC `PERMISSION_DENIED` |

The cell maps absent or unavailable paired evidence to `rtdb.follower/progress-unavailable` and mismatched evidence to the corresponding Bijection assignment or invalid-progress error.
The additive trailer field requires the producer IDL when implementing that provider.
The existing Bijection facade can already attach, query and drain against the published route and delegates pairing the progress evidence to the provider.

## Qualification

The source fixtures cover local lag, settled writer progress across journal controls, election exclusion, exact retention and the Flight call allowlist.
Joint runtime qualification needs two Multi members and the cell adapter, including wrong assignment and credentials, proxy-only refusal, empty-effect Transact refusal, tracked empty and paged reads, writer failover and drain with an admitted exact read.
