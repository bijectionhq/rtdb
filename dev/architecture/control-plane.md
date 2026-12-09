# Control-plane subsystem

Spec: [control-plane.allium](../../spec/control-plane.allium) · Lean namespace: `RTDB.ControlPlane` · Crates: `rtdb-cell`, `rtdb-edge`.

## Scope and invariants

`rtdb-cell` owns class-based control registers (`RegisterFamily`, with route and name-binding rows create-only for node roles), head-annex `Standing` (`Live | Parked | Suspended | Ended`), `LifecycleDesk` receipt idempotence under a single per-pool `expired_through` watermark, `MembershipAgent` conditional own-tag renewal (`Displaced` only on present foreign conflict; absent records rejoin by Absent-CAS), and three-valued `PoolMembership` (`Live | Absent | Unknown`).
`rtdb-cell` records each database's `DatabaseClass` (`Data` or `Ledger`) immutably in its create-only name-binding `NamedRecord`, from `CreateRequest.class`.
A ledger database is never forked, restored, rewound or succeeded after a declared loss: the control process and the pool node both refuse those acts `LEDGER_CLASS`, answered `Refusal.ledger_class`.
`rtdb-cell` owns `MAX_FORK_FILTER_ENTRIES = 64` for fork filters.
A fork filter is a set of (table, place selector, optional id range) entries in canonical sorted order (`rtdb_history::lineage::ForkFilter`); a parent row is inherited when an entry names its table, its selector admits the row's place and its id range holds the row's id.
Entries of one table select disjoint, non-adjacent rows; raw key ranges are not accepted.
`rtdb-edge` serves ingress and peer relay through cell routing ports.

## Suspension, row deadlines, pool feed, and shards

Suspended databases hold no idle seat; an erasure-only seat is transient, the parked head advances only by ordered erase (mandatory `expected_head` CAS), admitted floor raise, or same-domain pool move preserving `SuspensionId`, and `Resume` requires `expected_head` CAS.
Row deadlines run in store-microseconds, rewind on in-place restore with a new event id derived from the restore marker, defer without dropping while suspended, fire once after `Resume`, and fire destination-only after a pool move.
The fired index is keyed by row (table, then row key) and then firing, so `pending_row_dues` reads only the fired range of the rows its selection names and pages in that order.
`PoolFeed` maintains an opaque `FeedPosition` over LKVIEW-v1 range cursors: ranges close only on terminal `Successors`, merge successors wait until every intersecting predecessor is drained, and `keeper_floor` repair replays losslessly or surfaces explicit `Reset { reason: Gap }`.
Under SHARD-v1, `rtdb-cell` manages intra-database shard placement registers, sharded due/timer queues, and pool moves within one storage domain.
