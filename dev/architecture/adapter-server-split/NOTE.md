# Splitting rtdb-adapter-server

Design pass for the rsplit-adapter-server session, 2026-12-13.
Source citations name the tree at `1ad00e2e94`.
The moves are pure equivalence changes: no behaviour changes, no re-exports or aliases left behind, and every caller cut over in the commit that moves its target.

## The crate today

`rtdb-adapter-server` (`rust/crates/adapter-server`, 38,877 lines with tests) serves `rtdb.data.v1`, `rtdb.cell.v1` and `rtdb.admin.v1`.
Its consumers are `rtdb-host`, `rtdb-cli` and `rtdb-conformance`.

| Module | Lines | Concept |
| --- | --- | --- |
| `protocol::{anomaly, database, fences, interests, pages, ports, read_cursors, retention, seal_evidence, status, verb, native}` | 7,461 | Protocol vocabulary: refusals and statuses, typed page projection, the interest index, seal evidence, submit lowering, and the typed answers the verbs take from their ports. |
| `protocol::verbs` (with `data`, `directory`, `lifecycle`, `fields`) | 7,791 | The transport-free verbs: admit a decoded request, drive its port, check the answer and render the refusal. `verbs.rs` also holds the change-feed port and the watch-session bounds. |
| `cell::decode`, `data::decode` | 2,549 | Parse-don't-validate decoders for `rtdb.cell.v1` and `rtdb.data.v1` requests. |
| `cell::{heads, lifecycle, row_due}` | 10,068 | The cell routes the verbs drive: `NodeHeads`/`BoundHeads` (heads, feeds, sealed reads, owner feed, row deadlines, pool watch) and `PoolLifecycle`/`BoundLifecycle`. |
| `data::adapter` | 3,634 | `AdapterIngress`: binds a data call to a catalog attachment, a followed replica or a relayed writer. |
| `cell::service`, `data::service`, `admin` | 5,956 | The tonic services and the operator transport. |
| `errors`, `test_support` | 1,418 | Error codes; test fixtures. |

## The import graph

Edges below are resolved to their owning file module, with `protocol`'s re-exports resolved to their sources and doc links excluded.
Fifteen modules form one strongly connected component: `protocol::{native, pages, read_cursors, verbs, verbs::data, verbs::directory, verbs::lifecycle}`, `cell::{decode, heads::route, lifecycle}`, `data::{adapter, decode}` and `admin::{self, grant_roots, installation}`.

The lexical scan's reading, that `protocol` dispatches to the services and so belongs on top, does not hold.
`cell` uses `protocol` 157 times and `data` 155 times, and the services call into `protocol::verbs`, which calls the cell routes.
The real order is vocabulary, then routes, then verbs, then services, and the backward edges that close the cycle are vocabulary items living in higher modules:

| Backward edge | Items | Cut |
| --- | --- | --- |
| decoders → `verbs::directory` | `MAX_HEADS`, `feed_component`, `pool_feed_scope`, `pool_watch_position` | Down to `fields`. |
| decoders → `verbs::lifecycle` | `exact_writer_seal`, `reserved_uuid` | Down to `fields`. |
| decoders → `verbs` | `MAX_READ_WAIT` | Down to `fields`. |
| `cell::decode` → `cell::lifecycle` | `selector` | Down to `decode::cell`. |
| `pages`, `read_cursors`, routes → `cell::lifecycle` | `refusal` | Down to a `lifecycle` module of the vocabulary. |
| `native` → `verbs::data` | `submit`, `SubmitFrame` | Down to `native`. |
| `pages`, routes, `data::adapter` → `verbs` | `ChangeFeedPort`, `FeedRead`, `FeedPage`, `WitnessAdvances`, `CHANGE_FEED_BYTES`, `change_feed_memory`, `change_feed_bytes_refusal`, `changes_read_refusal` | Down to a `change_feed` module of the vocabulary. |
| routes → `verbs` | `WATCH_SESSION_BYTES`, `MAX_WATCH_COMMAND_BYTES`, `watch_resume_bytes`, `watch_memory`, `watch_bytes_refusal`, `watch_subscription_refusal` | Down to a `watch` module of the vocabulary. |
| routes → `verbs` | `owner_row_interest` | Down to `interests`. |
| `interests` ↔ `verbs::fields` | `interest`, `require`, `require_limit` / `InterestIndex` | Both in the vocabulary: no cut. |
| routes → `data::adapter` | `submit_principal`, `principal_pin_name` | Phase 2: down to a `principal` module of the vocabulary. |
| routes → `admin::grant_roots` | `POOL_SIGNER_ROOT` | Phase 2: down to `heads::route`, its only reader. |
| `cell::lifecycle` → `admin::installation` | `InstallationLifecycle` | Phase 2: the trait moves down to `lifecycle`. The impl for `PoolLifecycle` reads private fields, and the host's tests implement the trait again, so the trait goes to the implementer, not the impl to the trait. |

A tests module that uses a higher module moves up with it.

## Target crates

```
rtdb-adapter-server   verbs, data::{adapter, service}, cell::service, admin
        │
rtdb-adapter-cell     heads, lifecycle, row_due            (phase 2)
        │
rtdb-adapter-protocol vocabulary, decode::{cell, data}, fields, errors
        │
rtdb-adapter-api, rtdb-grpc, rtdb-cell, …
```

### Phase 1: rtdb-adapter-protocol

`rust/crates/adapter-protocol`: the transport-free adapter protocol, meaning what a request is once decoded, what an answer and a refusal are, and how pages and evidence are framed.
It holds no route, verb or service.
Its `lib.rs` is today's `protocol/mod.rs`, without `verbs`.
The cut takes two commits:

1. Within the crate, move each item in the table above to its vocabulary module, and move `verbs::fields` to `protocol::fields` and the decoders to `protocol::decode::{cell, data}`. After this commit, nothing outside `protocol::verbs` under `protocol` names a route, verb or service.
2. Move `protocol` without `verbs`, and `errors`, into `rtdb-adapter-protocol`, and hoist `protocol::verbs` to `rtdb_adapter_server::verbs`.

### Phase 2: rtdb-adapter-cell

`rust/crates/adapter-cell`: the cell's adapter routes, which answer requests from cell state.
These are `NodeHeads`/`BoundHeads` with their route modules, `PoolLifecycle`/`BoundLifecycle` with `hosted`, and `row_due`.
The host constructs them directly, and the verbs drive them.
After phase 1 landed, the route set's only upward edges were the three phase-2 rows above and the route tests that drive verbs.
Those tests moved up to the server's `cell_verb_tests`, and the fixtures they share moved to `heads::route::test_fixtures` and `test_support` behind the `test-fixtures` feature.

## Landed

| Commit | Change | adapter-server | adapter-protocol | adapter-cell |
| --- | --- | ---: | ---: | ---: |
| `fd12a05be7` | This note | 38,877 | — | — |
| `bf4af7e7f2` | Phase 1, commit 1 | 38,879 | — | — |
| `999b4f2191` | Phase 1, commit 2 | 28,697 | 10,500 | — |
| `ebb9eff780` | Phase 2, the cuts | 28,716 | 10,570 | — |
| `55628f4bca` | Phase 2, the crate | 18,034 | 10,570 | 10,735 |

The split is complete: what remains in `rtdb-adapter-server` is one concept, the adapter's served surface, and the rejected cuts below cover every further seam.

## Rejected cuts

- **One crate per service (data, cell, admin).** The verbs serve both the data and cell services, and the data service and `data::adapter` read through `NodeHeads`. A per-service crate would hold half of a layer on each side of the verbs.
- **The verbs in a crate apart from the tonic services.** The verbs already return `tonic::Status` and are the services' only body. Separating them names no concept that the server crate does not already name.
- **`admin` as its own crate.** It is about 1,000 lines of transport over `PoolLifecycle` and the shared status rendering, with no state or concept of its own.
- **`data::adapter` below the verbs.** It uses `verbs::data`'s answer checks (`applied`, `recorded_refusal`, `fence_noop`), so it is a consumer of the verbs, not a port beneath them.
