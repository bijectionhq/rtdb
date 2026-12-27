# Where RTDB ends and Bijection begins

This is the plan for the last cut between RTDB and Bijection.
Its first step and [one Submit for every batch](#one-submit-for-every-batch) are built, and so are steps 4 and 7 and parts of steps 2, 3 and 5, as [the order of the cut](#the-order-of-the-cut) says. All of that is unverified. The rest is a proposal.

## The rule

RTDB owns general-purpose ordered, versioned, scope-isolated, transactional relational storage, and the pools that hold it.
Bijection owns task and reaction scheduling, duties, legal process, custody journals, unit-lineage graphs and installations.

Two tests decide a doubtful case.

- **Would a second application want it as it is?** If the answer needs a word such as "installation" or "legal", the concept belongs to the caller.
- **Must it be atomic with a commit, or outlive an erase?** Then RTDB keeps the mechanism, and the caller keeps its meaning.

The second test is why the cut is not a deletion.
A caller outside the log cannot arm a wake in the commit that caused it, nor keep a row that an erase passes over.
RTDB keeps those two mechanisms and stops naming what they are for.

The same rule holds for authority and keys, and their records state what is cut and what is left:
[what Trust does not interpret](trust.md#what-trust-does-not-interpret) and [the keystore port](storage.md#the-keystore-port).

## What is there today

The nine gRPC services declare 66 RPCs in `rust/proto/`, counted on 2026-12-27.
`rtdb.data.v1.Data` has 18, `rtdb.peer.family.v1.Family` 1, `rtdb.cell.v1.Cell` 13, `rtdb.operator.v1.Operator` 13, `rtdb.v1.Rtdb` 5, `rtdb.admin.v1.Admin` 7, `rtdb.admin.v1.RegionAdmin` 1, `rtdb.maintenance.v1.Maintenance` 1 and `rtdb.peer.v1.PeerPort` 7.

## The six primitives

| Primitive | Shape | What it is |
| --- | --- | --- |
| **Commit** | stream of requests, answered in order | One guarded atomic batch at one version: row edits, deadline edits, counter additions, bound debits, declared interests, erasures by unit and retention edits. The guards are conditions on rows, fences, generations and earlier answers. |
| **Read** | stream of pages at one cut | Rows, index entries and system tables under one visibility. A bound, a counter, a fence, a hold, a pin and a pending deadline are each a row of a system table. |
| **Watch** | stream after a cursor | Everything that became true after a cut: changed rows, fired deadlines and generations, with one cursor and one rule for its loss. |
| **Database** | one call with a declared state | Create, fork, restore, suspend, resume and drop one logical database, named by its id. |
| **Retain** | one call with a declared state | Hold history or rows against collection and erasure until released: a pin, a floor or a retention hold. |
| **Attest** | one call | A signed statement on one database: recoverable, erased or ended. |

`Capabilities` stays beside them as the negotiation of a connection, and says nothing about data.
No primitive names a pool, a member, a shard or a route.

## Ordered reads for scheduling and leases (cut 54a)

Use `Read` with `Rows`, ascending order and `limit = 1`.
Pin any leading index fields and order by the remaining field.

| Question at the cut | Predicate | Result |
| --- | --- | --- |
| Least live value | Exclude nulls if the ordered column is nullable | The first row supplies the value and ordinary row ties choose its id. |
| Occupancy in a key range | `key >= lower AND key < upper` | An exhausted empty page establishes absence at this cut. |
| Next stored deadline | `_expires > after AND _expires <= through` | Order by `_expires` on a table with `expires = true` and request the expiry projection to include unswept deadlines. |

Omit the upper comparison for an open-ended search.
Ordinary projections return only live rows.
The built-in expiry index and declared ordered indexes support an O(log N) seek per selected place and pinned prefix.
Place discovery, additional runs, lookahead and checking candidate rows against visibility, renewals and valid time cost additional work.
The ordinary page budget and refusal rules apply.
A row witness covers the page at its cut.
It carries neither the set of all minimum contributors nor a history of transient occupancy between two cuts.

## Where each RPC goes

"Peer" means the authenticated plane between RTDB's own processes, which no caller reaches.
"Bijection" means that the caller composes it from the primitives, and RTDB keeps nothing of it.

### `rtdb.data.v1.Data`

| Today | Endgame |
| --- | --- |
| `Submit` | Commit. A large batch is [one request](#one-submit-for-every-batch) of the stream. |
| `Place` | Commit, as an edit of a system table. |
| `Read`, `ReadIndex` | Read. A sealed database is a cut that no longer moves, and `Read` answers it as such. |
| `PlaceCensus`, `ReadPinRegister`, `RetainedFootprint`, `RestorableFloors`, `RetainedFloor`, `TableStorageTotals`, `EraseStatus` | Read, over system tables. |
| `PendingRowDues` | Read over the table of pending deadlines, then Watch. |
| `Changes` | Watch. The history of a sealed database is a range that ends. |
| `PinFeed`, `ReleaseFeedPin`, `RaiseFloor` | Retain. |
| `ReadRecoveryCertificate` | Attest. |
| `Capabilities` | `Capabilities`. |

### `rtdb.cell.v1.Cell` (13 RPCs)

| Today | Endgame |
| --- | --- |
| `ReadSuspension`, `ListForks`, `Heads`, `SealsAfter`, `RestoreChain`, `ForkFilterOpening`, `ServingScope`, `ConfirmScopes`, `WriterContinuation` | Read, over the system table of databases. |
| `DatabaseEnd` | Attest. |
| `WatchSession` | Watch for individual databases. |
| `ArmedDeadlines`, `FiredDeadlines` | Read over the table of pending deadlines, then Watch. The caller names databases or a feed-key interval, never a pool. |
### The other services

| Today | Endgame |
| --- | --- |
| `Rtdb`: `Query`, `Transact`, `TxStatus`, `Changes`, `Capabilities` | The SQL form of Read, Commit and Watch. `TxStatus` is the repeat of a Commit under its retry key. |
| `Admin`: `CreateDatabase`, `DeleteDatabase`, `ForkDatabase`, `RestoreDatabase`, `SuspendDatabase`, `ResumeDatabase` | Database and Attest. An application reaches them through the `AdminClient` of `rtdb-client`. `DeleteDatabase` with `cascade_forks` ends a database and all its forks in one idempotent call (built, unverified). |
| `Admin.ApplyAssignment` | Database under a tenant capability. Create, fork, discard, attach and terminal seal carry the tenant’s birth, copy or publication evidence. |
| `PeerPort`: `PoolWatch`, `FeedPosition`, `Route`, `RouteChanges`, `RouteSnapshot`, `PoolEnvelope` | Peer. Only the authenticated [router](#the-router) can request these directory reads. |
| `RegionAdmin.FailoverRegion` | It stays on the operator listener, as the one call about a lost region (built, unverified). Its order reads the certified cut, takes databases over and answers one signed certificate, or records that the lost cell is destroyed. The three calls of `Operator` that did parts of this are gone. |
| `Operator`: all 13 | `GrantRoots` includes the selected pool’s signer and `RotateGrantRoot` requires the current rule’s signatures. Both join the cell root read and edits. All stay on the operator listener, as RTDB's own administration of its cell. No application calls them. The calls for the store admission and for AWS accounts are gone: both are requests of `Admin` (built, unverified). |
| `rtdb.peer.family.v1.Family`: `DescendantBindingProbe` | Peer (built, unverified). The writer of a parent asks a node of its own pool whether a descendant issued a unit. The ingress refuses it to clients. `FamilyScan`, `FamilyMemberPage`, `FamilyRelayCapabilities` and `Query.family_subjects` are gone with the scan of a fork family by subject: an erase names its units, and RTDB follows them through the family. |
| `Maintenance.Apply`, `PeerPort.Mark` | Peer, as today. |

## The router

A caller names a database. RTDB finds the pool, the member and the writer.

A caller names the database in `x-rtdb-database-target-bin`, and the ingress finds the pool (built, unverified).
Only the authenticated ingress connection to a pool carries the six directory calls of `PeerPort`.
The ingress refuses those methods from clients, including clients that know a pool and name it in `x-rtdb-pool-target-bin`.
The client watch stream carries database subscriptions only.
A client whose evidence depends on a pool signer receives its keys from a trusted operator.

`rtdb_cell::edge::pool_connections::PoolRouter` is the boundary.
The cell ingress takes from it the home of a database id and the members that can answer a call, and nothing else.
`CellRouter` implements it from the membership and the route registers.

The ingress checks the pool that it found against the client certificate, like one that the caller named.
So a certificate still grants pools, and naming a database gives a caller nothing that naming its pool did not.
A database without a route is refused like a pool that is not granted, so the refusal does not say whether the database exists.

The ingress caches a route, so a call can still reach the pool that a database has left.
That pool answers `Moved` with the route generation. The caller sends the generation with its next call, and the ingress reads the route again if its own is older.

Removing `PoolTarget` still requires the router to join owner feeds below Watch and callers to address databases directly.
The six private directory calls no longer need a client-supplied pool target.

## One Submit for every batch

`Submit` admits every batch up to `rtdb_typed_model::submit::SUBMIT_BATCH`, and the embedded database admits the same.
The caller sends the batch once, repeats the same request after a lost answer, and gets one receipt.
It holds no part, manifest, lease or cleanup.
An erase retains its submitted slot on both hosts, including on a retained comparison.

`AdmitPublicationPart`, `Publish`, `PublishPages` and `Abandon` are gone from the wire, the adapter and the database facade (built, unverified).
They never served the message size.
A gRPC message may have 64 MiB, and HTTP/2 divides it on the connection.
They went around the admission limit of `Submit`, which was 4 MiB, while `Publish` joined the parts into one decision and one log record again.
So the limit moved, and no second framing was added to the stream: it would need rules for order, loss and memory that the message has already.

A batch still has to fit one log record, which is 4 MiB as stored and 64 MiB before compression.
A larger decision is refused `LimitExceeded` with `LIMIT_KIND_RECORD_SIZE`.

What is left:

- **The writer still holds the staging directory**, and nothing outside its own tests fills it: `rtdb_writer::publication`, `rtdb_tx::publication`, the staging root and payloads of `rtdb-fold-persisted`, their entry in the reclaim ledger, and the error kinds `PublicationMoved`, `PublicationAbandoned`, `StagedErased` and `StagedRestored`, which the adapter tells as a plain `Conflict`. It is stored in heads, checkpoints and log frames, so it leaves in a cut of its own that resets the databases.
- **A batch above `SUBMIT_BATCH` has to become two.** Only the staging stock and the log record limited the parts of a publication together.
- **`rtdb-client` sends a batch as it is** ([client.md](client.md)). The hosted adapter shares the session, queue and reply admission with it. These paths are unverified.

## One guarded batch and one counter operation (cut 54a, unverified)

A Submit checks its guards and applies one ordered list of mutations.
Guard failure returns a typed refusal.
An application that needs an audit row after a refusal sends a separate Submit with a new retry key.
That write has its own commit and can fail independently.

`AtomicAdd` names a table, a row key (place and id), a column, a signed delta and inclusive minimum and maximum values.
Omitted endpoints extend to the Int64 limits.
The judge updates an existing live integer in submission order and preserves the row's expiry, validity and units.
A missing or expired row, overflow or an out-of-range sum refuses the batch with `CounterBound`.
The receipt identifies each successful add by its mutation ordinal and exact delta.
The table's declared totals charge actual row changes without any client-supplied debit list.

`Mutation.require_unique` checks a tuple against the completed overlay and refuses a duplicate.
`ScopedUnique` is gone from the wire, the judge and the record of a transaction (built, unverified).
Its caller read the holders of a scope at a cut, sent them with a custody commitment for each, and named the holders that had to remain after the batch.
That was the custody protocol of one application, carried out by the storage.
A caller that has to know who held a tuple reads the index and guards the rows that it read, in the same batch.
Its field number and the refusal `scoped_evidence_moved` are reserved.

## What the names hide

Not every word that sounds like Bijection is Bijection's. These stay.

| Name | What it is |
| --- | --- |
| `rtdb_value::held::Held` | One SQL value as Verus contracts see it. It has nothing to do with a hold. |
| `CellAccount` | An AWS account in which RTDB may run pools, with the revision that guards its certificate issuance. It is no tenant and no installation. No RPC of its own reads or edits it: it is an administration request of the operator (built, unverified). The record goes once the issuer takes the accounts from the deployment, where `member_accounts` states them already. |
| `bound`, `fence` | Escrowed limits and actor fences. Each has to be judged in the commit, and none names an application concept. |
| `owner_counter` | A commit-local counter that the storage still holds. No request reaches it, and it leaves with the next reset of the stored forms. |
| `custody` in `unit-store`, `store` and `log` | Who answers for a stored key or object. It is a storage term. The custody of a unit's lineage is the other meaning, and leaves. |

## The custody modules

`rtdb-derivation` is not storage. It is what a custodian of derived copies decides, and it moves to Bijection's `crates/custody` with its proofs.

| Module | What it decides |
| --- | --- |
| `custody`, `lifecycle` | Which copies exist, where they are, and what each still owes to an erasure. |
| `publication` | The conditional register that excludes two publications of one database from each other. It stood in `rtdb_history::archive::publication`. |
| `checkpoint`, `population` | The image of one derived copy, and the projected rows that it maintains. |
| `closure` | How a copy learns which erasures it has to follow. |
| `archive` | The portable objects of a point-in-time archive. |

It is quarantined where it stands (built, unverified).
`rtdb-client-api` and `rtdb-typed-memory` alone have an edge to it, and `tools/crate-graph/ideal.py` refuses every storage crate, server and process root that links it over any path ([Custody quarantine](README.md#custody-quarantine)).

Three things keep it in this repository.

- `rtdb-typed-memory` is storage, and still uses it. It keeps the inventory of the copies of an embedded database in an attachment journal, publishes a copy under the current answer guard of its writer, and answers the closure of a copy from the memory of its engine. Before the crate can go, the inventory has to reach the journal as opaque bytes of its caller, and the closure needs a port of its own. The frame and the checksum of `frame` serve the local files as well as the portable archives, so they stay with storage.
- `rtdb-client-api::archive` is the facade over it, and moves with it.
- Bijection still pins the crate, and has to own it in the commit that moves the pin.

What stays is what an archive reads: the sealed rows, the cuts and the erasure observations of `rtdb-typed-model`, and the ordered index of `rtdb_history::archive`.

## The order of the cut

Each step is a hard cutover that lands alone, and none leaves an alias.

1. **Neutral names where no wire message changes (built, unverified).**
   `custody_observation` is `erase_observation` in `rtdb-domain`.
   The ingress reads membership through `PoolRouter`.
   `tools/crate-graph/kernel_vocabulary.py` stops new application terms in the storage crates.
   Beside it, `Submit` takes every batch, and the four staging calls are gone. The staging directory of the writer is left.
2. **The router resolves a database (built, unverified).**
   The ingress takes the database id, and `rtdb-client` names no pool.
   [`PoolTarget` stays](#the-router) for the calls that name no single database, and until the last caller has stopped finding pools.
   The seven topology calls move to the peer plane once Bijection has stopped reading them.
3. **One table of deadlines (the table is built, unverified).**
   `rtdb.row_deadlines` holds each deadline that a submission armed, and `Watch` tells each that fired. The deadlines that an interest arms stand in the deadline index alone, so the table does not show them yet.
   `ArmedDeadlines`, `FiredDeadlines` and `PendingRowDues` still read it beside `Read`. They become one read of that table, which first has to show a caller only the deadlines of rows that it may read.
4. **Interests in place of reactions (built, unverified).**
   RTDB keeps a [declared change interest](control-plane.md#declared-change-interests-r73), which arms one row deadline in the commit that changes what it selects.
   The lanes, their layouts, cursors, guards and debt are gone, and so are repartition, the synthetic row keys below `0xffff` and `0xfffd`, the reserved purposes `wakeup-lane` and `wakeup`, and the three lookup calls `LookupWakeupLane`, `LookupWakeupLayout` and `WakeupDebt`.
   The numbers and names that they left on the wire are reserved, except the numbers that a change interest took over.
   With them went the re-admission of each source of a firing. What a handler may do with the work of a revoked actor is the handler's rule.
   A scheduler keeps its lanes, cursors and retries in rows of its own, and one submission writes them with its effects.
5. **Retention holds in place of legal holds (built in `rtdb-lineage`, unverified).**
   In `rtdb-lineage` a retention hold is a set of opaque unit digests that the family's `ForkFence` keeps from erasure.
   `fork_retention` records which children keep a parent's files, and `unconfirmed_holds` what an ended database left undecided.
   The crate names no custody and no legal process, and `kernel_vocabulary.py` holds it to that.
   The conflict `HoldGated` and the due job `HoldFenceClose` still have their names, because they are on the wire or in another crate's records.
   A declared loss asks nobody (built, unverified): `ReadLossHolds`, `DecideLossHolds` and the answer about holds in `DeclareLoss` are gone, and `DatabaseEnd` tells the pins that were lost with a database as `PinsLost`.
   A restore and an erase carry no statement about holds either: `RestoreHolds`, `EraseHolds` and `HeldLosses` are gone.
   A drop names no holds either (built, unverified): its order carries a `rtdb.disposal.v1.DropStatement`, which says what the end covers and names the owner's reason by an opaque digest.
   A regional recovery carries no decision about holds either (built, unverified): the statement that a lost region is destroyed says that alone.
   What is left of the holds is the copies in `rtdb.held`.
   `rtdb.held` keeps the images that an erase must pass over, under an opaque hold id.
   In the other storage crates the identifiers and the hash domains of a held image say `retention_hold`.
   The stored message `rtdb.tx.LegalHold` keeps its name at the codec boundary.
6. **System tables in place of register reads**, and the forms of Submit joined into Commit.
7. **The pair of a payload row and a deadline leaves RTDB (built, unverified).**
   `rtdb_typed` composes no row of an application any more. Bijection declares its own tables for the pair, with its proofs.

## What crosses the boundary

The hosted adapter sends a single Submit and shares [RTDB client decisions](client.md) for admission, ordering, stream settlement and read replies.
A retained applied request keeps its mutations in submission order, including erases.
The installation controls the credentials and independently checks signed evidence when required.

The adapter uses the database session for ordinary exact reads.
It keeps its restricted pool for signer-bound operations and still needs the operator roster and placement envelope.
A caller that selects fired deadlines by purpose names its own purpose. RTDB reserves none.
An installation names its own ranked dependencies and projects a change of interpretation onto the watch.
The storage engine has no reserved name for an installation's catalog.
