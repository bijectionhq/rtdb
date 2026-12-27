# Where RTDB ends and Bijection begins

This is the plan for the last cut between RTDB and Bijection.
Its first step and [one Submit for every batch](#one-submit-for-every-batch) are built, and so are parts of steps 2, 4 and 5, as [the order of the cut](#the-order-of-the-cut) says. All of that is unverified. The rest is a proposal.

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

The six gRPC services declare 108 RPCs in `rust/proto/`, counted on 2026-12-27.
`rtdb.data.v1.Data` has 38, `rtdb.cell.v1.Cell` 35, `rtdb.operator.v1.Operator` 27, `rtdb.v1.Rtdb` 5, `rtdb.admin.v1.Admin` 2 and `rtdb.maintenance.v1.Maintenance` 1.
The internal `rtdb.peer.v1.PeerPort` has one more, which makes 109.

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

## Where each RPC goes

"Peer" means the authenticated plane between RTDB's own processes, which no caller reaches.
"Bijection" means that the caller composes it from the primitives, and RTDB keeps nothing of it.

### `rtdb.data.v1.Data`

| Today | Endgame |
| --- | --- |
| `Submit` | Commit. A large batch is [one request](#one-submit-for-every-batch) of the stream. |
| `SwapFenceLineage`, `Place` | Commit, as edits of a system table. |
| `Read`, `PlanJoinOrder`, `ReadIndex`, `SealedRead` | Read. A sealed database is a cut that no longer moves. A join order is a planner's matter and leaves the wire. |
| `ReadFences`, `ListFenceEnrollments`, `ReadGlobalGenerations`, `OwnerCounterPage`, `PlaceCensus`, `ReadPinRegister`, `RetainedFootprint`, `RestorableFloors`, `RetainedFloor`, `LogicalCensus`, `EraseStatus` | Read, over system tables. |
| `ReadFenceActor` | Read, over the row of the caller itself. |
| `PendingRowDues` | Read over the table of pending deadlines, then Watch. |
| `Changes`, `SubscribeGlobalChanges`, `SealedChanges`, `WatchIndexCoverage`, `ObserveTransitions` | Watch. |
| `FamilyScan`, `FamilyMemberPage`, `FamilyRelayCapabilities`, `DescendantBindingProbe` | Peer. The router joins the members of a family below Read. |
| `Handoff` | Peer. |
| `PinFeed`, `ReleaseFeedPin`, `RaiseFloor` | Retain. |
| `ReadRecoveryCertificate` | Attest. |
| `LookupReactionLane`, `LookupReactionLayout`, `ReactionDebt` | Bijection. A lane, its cursor and its debt are ordinary rows of the scheduler. RTDB keeps the declared interest whose matching commit arms a deadline. |
| `Capabilities` | `Capabilities`. |

### `rtdb.cell.v1.Cell`

| Today | Endgame |
| --- | --- |
| `Create`, `Drop`, `Fork`, `DiscardFork`, `Attach`, `Restore`, `SealTerminal`, `Suspend`, `Resume` | Database. |
| `ReadSuspension`, `ListForks`, `Heads`, `SealsAfter`, `RestoreChain`, `ForkFilterOpening`, `ServingScope`, `ForkAttachable`, `ConfirmScopes`, `WriterContinuation` | Read, over the system table of databases. |
| `DatabaseEnd` | Attest. |
| `WatchSession` | Watch, as its transport. |
| `ArmedDeadlines`, `FiredDeadlines`, `PendingOwnerCounterWakes` | Read over the table of pending deadlines, then Watch. The caller names databases or a feed-key interval, never a pool. |
| `PoolWatch`, `PoolHeadReplay`, `FeedPosition`, `Route`, `RouteChanges`, `RouteSnapshot`, `PoolEnvelope` | Peer. The [router](#the-router) is their only reader. |
| `GrantRoots`, `RotateGrantRoot` | Operator surface. |
| `ReadLossHolds`, `DecideLossHolds` | Retain. The caller states that its retention holds are released. Why it may say so is Bijection's. |

### The other services

| Today | Endgame |
| --- | --- |
| `Rtdb`: `Query`, `Transact`, `TxStatus`, `Changes`, `Capabilities` | The SQL form of Read, Commit and Watch. `TxStatus` is the repeat of a Commit under its retry key. |
| `Admin`: `CreateDatabase`, `DeleteDatabase` | Database and Attest. |
| `Operator`: all 27 | They stay on the operator listener, as RTDB's own administration of its cell. No application calls them. |
| `Maintenance.Apply`, `PeerPort.Mark` | Peer, as today. |

## The router

A caller names a database. RTDB finds the pool, the member and the writer.

A caller names the database in `x-rtdb-database-target-bin`, and the ingress finds the pool (built, unverified).
A caller can still find the pool itself: it reads `Route`, follows `RouteChanges` and `PoolWatch`, and names the pool in `x-rtdb-pool-target-bin`.
A move of a database is then a protocol between RTDB and that caller.
Bijection uses database routing for ordinary exact reads on cell ingress.
Its signer-bound sessions restrict the resolved pool and need fresh authority after a move outside that restriction.
Its control calls and pool feeds still address pools directly.

`rtdb_adapter_server::ingress::PoolRouter` is the boundary.
The cell ingress takes from it the home of a database id and the members that can answer a call, and nothing else.
`CellRouter` implements it from the membership and the route registers.

The ingress checks the pool that it found against the client certificate, like one that the caller named.
So a certificate still grants pools, and naming a database gives a caller nothing that naming its pool did not.
A database without a route is refused like a pool that is not granted, so the refusal does not say whether the database exists.

The ingress caches a route, so a call can still reach the pool that a database has left.
That pool answers `Moved` with the route generation. The caller sends the generation with its next call, and the ingress reads the route again if its own is older.

`PoolTarget` leaves the request once these have another way:

- the owner feeds and the family reads, which name two pools, until the router joins them below Read;
- the calls on a pool and not on a database, such as `PoolEnvelope`, until they are on the peer plane;
- the callers that find the pool themselves.

## One Submit for every batch

`Submit` admits every batch up to `rtdb_typed::submit::SUBMIT_BATCH`, and the embedded database admits the same.
The caller sends the batch once, repeats the same request after a lost answer, and gets one receipt.
It holds no part, manifest, lease or cleanup.

`AdmitPublicationPart`, `Publish`, `PublishPages` and `Abandon` are gone from the wire, the adapter and the database facade (built, unverified).
They never served the message size.
A gRPC message may have 64 MiB, and HTTP/2 divides it on the connection.
They went around the admission limit of `Submit`, which was 4 MiB, while `Publish` joined the parts into one decision and one log record again.
So the limit moved, and no second framing was added to the stream: it would need rules for order, loss and memory that the message has already.

A batch still has to fit one log record, which is 4 MiB as stored and 64 MiB before compression.
A larger decision is refused `LimitExceeded` with `LIMIT_KIND_RECORD_SIZE`.

A `Repartition` of a reaction was accepted only from a Publish.
`Submit` takes it now, beside the row edits that go with it, and the writer still refuses a second edit of the same enrollment in one arm.

What is left:

- **The writer still holds the staging directory**, and nothing outside its own tests fills it: `rtdb_writer::publication`, `rtdb_tx::publication`, the staging root and payloads of `rtdb-fold-persisted`, their entry in the reclaim ledger, and the refusals `PublicationMoved`, `PublicationAbandoned`, `StagedErased` and `StagedRestored`. It is stored in heads, checkpoints and log frames, so it leaves in a cut of its own that resets the databases.
- **A batch above `SUBMIT_BATCH` has to become two.** Only the staging stock and the log record limited the parts of a publication together.
- **An erase beside other edits** is executed last in the embedded database. The hosted `Submit` executes it where it stands.
- **`rtdb-client` sends a batch as it is** ([client.md](client.md)). It is built and unverified, and no caller uses it yet.

## What the names hide

Not every word that sounds like Bijection is Bijection's. These stay.

| Name | What it is |
| --- | --- |
| `rtdb_value::held::Held` | One SQL value as Verus contracts see it. It has nothing to do with a hold. |
| `CellAccount` and its three operator calls | An AWS account in which RTDB may run pools, with the revision that guards its certificate issuance. It is no tenant and no installation. |
| `owner_counter`, `bound`, `fence` | Commit-local counters, escrowed limits and actor fences. Each has to be judged in the commit, and none names an application concept. |
| `custody` in `unit-store`, `store` and `log` | Who answers for a stored key or object. It is a storage term. The custody of a unit's lineage is the other meaning, and leaves. |

## The order of the cut

Each step is a hard cutover that lands alone, and none leaves an alias.

1. **Neutral names where no wire message changes (built, unverified).**
   `duty` is `wakeup` in `rtdb-typed` and `rtdb-adapter-api`, and `custody_observation` is `erase_observation` in `rtdb-value`.
   The ingress reads membership through `PoolRouter`.
   `tools/crate-graph/kernel_vocabulary.py` stops new application terms in the storage crates.
   Beside it, `Submit` takes every batch, and the four staging calls are gone. The staging directory of the writer is left.
2. **The router resolves a database (built, unverified).**
   The ingress takes the database id, and `rtdb-client` names no pool.
   [`PoolTarget` stays](#the-router) for the calls that name no single database, and until the last caller has stopped finding pools.
   The seven topology calls move to the peer plane once Bijection has stopped reading them.
3. **One table of deadlines.**
   `ArmedDeadlines`, `FiredDeadlines`, `PendingRowDues` and `PendingOwnerCounterWakes` become one system table and one Watch.
4. **Interests in place of reactions.**
   RTDB keeps a declared selector that arms a deadline in the matching commit.
   Lanes, layouts, repartition and debt go to Bijection, with the three lookup calls.
   The names are cut (built, unverified): the lane, its debt and its retirement say `wakeup` in RTDB's own code, from `rtdb_row_deadlines::wakeup_debt` to `rtdb_typed::submit::wakeup_lane`, and a lane's deadline has the reserved purpose `wakeup-lane`.
   It differs from the purpose `wakeup` of the [wakeup pair](#the-order-of-the-cut), because a caller may name that one and not this one.
   `reaction` stood on 2,559 lines of the storage crates and stands on 82. Those name wire messages, wire fields, error codes and the error kinds of these codes.
   The mechanism itself has not moved yet, and neither have the wire names `ReactionEdit`, `ReactionDebt` and `LookupReaction*`.
5. **Retention holds in place of legal holds (built in `rtdb-lineage`, unverified).**
   In `rtdb-lineage` a retention hold is a set of opaque unit digests that the family's `ForkFence` keeps from erasure.
   `fork_retention` records which children keep a parent's files, and `unconfirmed_holds` what an ended database left undecided.
   The crate names no custody and no legal process, and `kernel_vocabulary.py` holds it to that.
   The conflict `HoldGated`, the due job `HoldFenceClose` and the calls `ReadLossHolds` and `DecideLossHolds` still have their names, because they are on the wire or in another crate's records.
   `sys.held` keeps the images that an erase must pass over, under an opaque hold id.
   In the other storage crates the identifiers and the hash domains of a held image say `retention_hold`.
   The stored message `rtdb.tx.LegalHold` keeps its name, which stands on four lines of `rtdb-tx`.
6. **System tables in place of register reads**, and the forms of Submit joined into Commit.
7. **The wakeup pair leaves RTDB.**
   `rtdb_typed::wakeup` composes a row, a payload row and a deadline from public types.
   Bijection's store port already declares its own table for it, and can own the rest, with its proofs.

## What Bijection has to change

For `Submit`, `store_hosted` sends every batch that `AppendMeter::inline` admits, which now measures against the batch limit, and deletes `client/publication.rs` with its modules `plan`, `cleanup`, `inquiry`, `leases` and `policy`.
It sends a `Repartition` in a `Submit` as well.
At the RTDB revision it pins, `afa759960d`, it still calls the four staging calls and uses `StagedPart` and `StagingTranscript` of `rtdb_adapter_api::evidence::publication`.
Both are gone, so this is part of moving that pin.
A Publish that is unanswered then has to be settled first, or its database reset.

For step 1:

Bijection pins an RTDB revision, so nothing breaks until it moves the pin.
Then the `duty` module of its store port takes `rtdb_typed::wakeup::{self, WakeupAddress}`.
Its `DEADLINE_ROLE` follows `wakeup::PURPOSE`, whose stored value changed from `duty` to `wakeup`: a deadline armed before is not found under the new purpose, so its databases are reset.

For step 2, a client that names its databases by id drops its route feed, its pool envelope and its pool hint.
It keeps the highest `route_generation` that a `Moved` told it and sends it with each later call.

For the names of steps 4 and 5, when it moves the pin:

- The purpose of a lane's deadline is `wakeup-lane` and was `reaction`. A caller that selects fired deadlines by purpose takes `rtdb_history::row_deadline::WAKEUP_PURPOSE`.
- The Rust names follow: `Mutation::Wakeup`, `WakeupMutation`, `WakeupInterest`, `WakeupLaneAddress`, `OwedWakeup`, `WakeupDebt` and the modules `submit::wakeup_lane` and `wakeup_debt`.
- `matches_legal_hold_table` is `matches_retention_hold_table`, and the other `legal_hold` identifiers follow it.
- The label of the due kind in the metrics is `wakeup_conversion` and was `reaction_conversion`.
- The databases are reset. The stored purpose, the stored names of the due kind and of the indexed slot, and the hash domains of a held image have changed.
