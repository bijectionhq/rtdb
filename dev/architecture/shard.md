# Shard subsystem

Spec: [shard.allium](../../spec/shard.allium) · Lean namespace: `RTDB.Shard` (the existing shard proofs sit under `RTDB.Multi` until renamed) · Crates: `rtdb-shard`, `rtdb-shard-api`, `rtdb-shard-proof`.

## Scope and invariants

`rtdb-shard` is the intra-database shard runtime (SHARD-v1 as built, SHARD-v2 laws).
It owns:

- home, which is itself a shard with its own database, and the shard writers;
- topology: split, merge and park, with the hand-back to the single aligned writer on stream 0;
- forks and restores across shards;
- the catalog flush of home and of each shard;
- placement policy and seat failover: the seat intents a remote seat records first, the seat candidates a failover chooses among by rendezvous over live pool nodes, and the failover driver that fails a silent shard over;
- sharded reads: pinned cuts (`PinnedCut`), ranked cuts (`RankedCut`), read leases and pins, and the cut certificates a read across owners may carry (home's Mark and each touched owner's seal);
- the implementation of the writer's `Plane` port, `ShardPlane`, and the `WriterShards` handle the database layer holds.

`rtdb-shard-api` serves and calls the internal `rtdb.shard.v1.ShardPort` protocol between home and remote shard writers or followers (SHARD-v2 R4).
It depends on `rtdb-shard` for the port's request and reply types, where it used to depend on `rtdb-writer`.

`rtdb-shard-proof` searches the selected stream for signed frames within the requested version bounds. `admit_for_decision` authenticates a placed frame under its Exact seal before a shard decision reads its version or time.
It matches a Mark by the digest of its fold, including when several Control frames share a version.

A database of one shard is the single writer's database: it records no placement snapshot and no shard protocol (A18), so the single-log writer stays exactly what [writer.md](writer.md) describes.

Placement decisions run when explicitly requested.
Rate-based automatic splitting remains open under SHARD-v1 §9.

### One-shard hold

Regional recovery must certify one cut across home and every owner before a database with multiple shards can leave the hold.
Each participating stream must have recoverable history at that cut, including its part of every committed cross-shard transaction.
Independent per-shard shipping positions do not establish this guarantee.

## Re-adding sharding (design principle)

N = 1 is the product.
If sharding is ever re-added, separate ordering from storage.
One ordering log mints every version, and shards are derived stores that never mint versions.

- Give each fact one authority.
- Make safety a property of the data, independent of timing.
- Re-examine the root decision when a third corrective round is needed.
- Scale only from measured need, behind interfaces with a simple N = 1 implementation.

## Why a layer above the single-log writer

The shard runtime used to be `writer/src/multi/shard*`, about half of `rtdb-writer`'s lines.
It was a second subsystem inside the writer (RTDB-REVIEW-2, N3): references ran both ways between the writer core and `shard`, it owned reads (the database layer re-exported `rtdb_shard::*`), it owned a placement policy, and it made protocol and cell crates depend on the whole write pipeline.
Slice 6 of that review moves it up.
The single-log writer now sees the shard runtime only through its `Plane` port, so the dependency points one way, `rtdb-shard -> rtdb-writer`.
The writer's spec ([writer.allium](../../spec/writer.allium)) names no shard; every shard rule lives in [shard.allium](../../spec/shard.allium).

## Grants are batched, never leased (R54)

Home's sequencer grants a shard versions only in batches, one grant per batch, with no home append per batch: the Mark is coalesced and `lease_v` is only a durable bound on home's own sequencer.
If an erase invalidates a write's decision before append, the hosted refusal is `unit_erased_since_decision` with `ERROR_KIND_CONFLICT_UNIT_ERASED_SINCE_DECISION` and pgwire SQLSTATE `40001`.
The caller re-plans under the new mask before retrying.
Per-shard leased version blocks are rejected because they break strict serializability.
With shard A holding the block 100 to 199 and shard B holding 0 to 99, a transaction T1 commits on A at version 100 and is acknowledged, then T2 starts and commits on B at version 50, so T2 is ordered before T1.
Only a clock-based commit wait could repair it, and no safety decision reads a clock.

## Home's Control stream (R87 step 0)

The non-absent placement fold authorizes Control frames in home's log, starting with the first durable `Prepare`.
The placement image carries this preparation through checkpoint and trim.
A prepared placement image uses one Mark-fold payload version and carries explicit scan coverage, including the empty coverage before its first scan.
The same payload records optional floor and first-judge evidence.
A snapshot with a retired Mark-fold payload version or with a time floor and no Mark version is refused as an invalid placement snapshot.
Replay folds Control entries in append order and keeps their version and ordinal order independent of the Home stream.
The sequencer resume bound covers both streams.
Per-owner tails, deadline hints, and Home data witnesses select the versioned stream.
The cut verifier accepts a signed Control Mark whose header version equals its fold's `w`, as well as a legacy Home Mark with the same commitment.
The pinned verifier decodes Control before the writer emits it.
Placed cut certificates require the R79 judge and trail, with each owner frame bound to its rows at the cut and at the judge.
For a merge giver, the server uses its Place fence only after Home's catalog shows the merge composed at Adopted or the giver's stream has ended.
A retained certificate built from placement alone requires a sealed frame for an unended merge giver or refuses Busy `rtdb.shard/incomplete`.
CU0-S derives a family member's selected owners from the settled placement trail at its fixed version ceiling.
The shard seam clips the keyed windows to those owners and supplies each with an R79 owner-page certificate and the same logical keyset.
MR supplies the receiving-side checks and reads each window under its own delegation admission.
The R58 field numbers and names are reserved, and a certificate carrying only that evidence refuses as certificate-invalid.
Home serializes Lease, ScopedGrant, OwnerSegment and Mark in one Control slot without taking sequencer versions.
A passive owner registrar binds the seat's segment identity, base and genesis digest to its owner epoch and recorded seat.
The owner's seat gates appends on Home's durable acknowledgement, including after an in-place roll.
The slot skips a Mark while a begun or lost global blocks its fold.
A durable Lease supplies version, time, reservation and issued bounds independently of Marks.
The first Lease or Mark of an epoch specifies the tenure's first grant.
A lost append reseals the segment under the same writer epoch and recovers its final end without a settlement record.
The appender retries only unlanded entries and recomposes unlanded Marks against the recovered prefix.

## One owner per cell (R57, pending)

A cell is never owned by two shards at one cut.
This is stated in the spec as `CellNeverOwnedByTwoShardsAtOneCut` and marked PENDING: no code enforces it yet and no proof binds it.

## Seat intents, forwarding and the control plane

The pool's private `route-seat-hint` journal belongs to the cell ([control-plane.md](control-plane.md)).
The shard runtime reaches it through its `SeatIntents` port and discovers candidate seats through `SeatCandidates`.
Under SHARD-v1, shard writers run behind a routing pipeline gated by home's global-record gate and current `(shard, epoch)`, handing back to aligned stream 0 on park.
The control plane's private journal recovers a node's candidate home databases after restart.
Every topology act that commits a remote seat appends its exact intent first under the same home seat fence.
An intent abandoned before placement never authorizes a writer.
The seated reconciler reads each home's placement under its seat epoch to decide which writers to start and stop.

**Forbidden knowledge.** The shard runtime knows no transport, SQL, session state, query planning or control-plane policy.
It reaches pool placement, seat intents and read pins through ports the cell and the database layer implement, and it never calls `rtdb-cell`, `rtdb-database`, `rtdb-session` or `rtdb-host`.
The single-log writer, `rtdb-tx` and `rtdb-history` know no shard.

**Allowed dependencies.** Foundation, the non-leaf crates of Storage and log, Index, and the Write path below it.

- `rtdb-shard -> rtdb-writer` for the single-log writer, its `Plane` port and group commit; `rtdb-shard -> rtdb-tx` for transaction admission and the cross-shard `Xact`; `rtdb-shard -> rtdb-history` and `rtdb-fold-persisted` for cuts, folds and placed roots; `rtdb-shard -> rtdb-log`, `rtdb-format` and `rtdb-value`.
- Dependents: `rtdb-shard-api` for the port protocol, `rtdb-database` for sharded reads, `rtdb-cell` for seat intents and the shard node, and `rtdb-host` for assembly.

## A receiver's database holds nothing before its Place (SHARD-v2 §2)

A receiver's database holds nothing but its empty genesis until the `Place` that names its shard is durable in home's stream and folded into the placement the receiver applied.
Home appends `Prepare`, creates the database empty and appends `Stream`, and only then the `Place`; the receiver's slots, its `Adopted` and a merge's re-admitted files are written after it, and the shard writer refuses each of them (`require_placed`) while its shard is not named.
A split that crashed or aborted before its `Place` therefore leaves an empty database, and no history is lost when it is disposed of.
A database home prepared for a shard no `Place` names is driven to its disposal receipt by home's collection from the `Prepare` record alone, as a merged shard's is; a later `Prepare` or `Stream` of another database for the shard retires the earlier one, and a split that finds the shard streamed but unplaced gives that empty stream back before starting over.

## Ownership by cell (SHARD-v2 R57 §1 to §4)

A row's owner is decided by its cell, `iid[0..4] || iid[4..8]` read as one 64-bit number: its place, then the first four bytes of its own keyed digest.
No iid byte changes, so the iid derivation, N = 1 and every row already written are what they were.
A place is `2^32` cells and `Place::Home` has none, so Home cannot be split; a slice is a maximal run of one place's cells with one owner and has no id, and the placement map is an interval map over the 64-bit cell space.
A range has one canonical encoding: `(p, 2^32)` is written `(p + 1, 0)`, and an old `Prefixes` record means `prefix || 0x00000000`.
`PlaceRange::Cells` is the additive record variant that names a boundary inside a place.

The placement map answers by cell and by place: `owner_at(cell, cut)` for a row, `owners_at(place, cut)` for the cells each owner holds, and `sole_owner_at(place, cut)` for a place that was never split.
There is no per-place owner.
A request anchored at a place is routed by the first cell of that place and coordinates only; its rows decide its participants by their own cells.
Aggregates are signed per-owner partials (SHARD-v2 R57 §3.1).
A kept contribution from erase or expiry lies in the partial of the owner of its row's cell.
A partial moves with its owner's last cell of the place by the handoff's carry, and a receiver that owned other cells absorbs it under (giver shard, `Place` version).
A read sums the partials of every owner of `owners_at(place, cut)`, waits (bounded, then refuses retryably) for a handoff folded at the cut but not yet adopted, and checks that the owners' answers tile the place's cell space.
A text statistic of a place several shards own is summed from every owner's exact sections at the cut, never from one owner's partial.
A router is per (table, place, owner): each owner holds and calibrates the generations of the sections it owns, and a read routes through every owner's at the cut.
The typed Alternative judge reads the common guards and condition at the granted predecessor before requesting an arm's observations.
The owner collects witness parts and indexed answers for that arm at the same predecessor and resumes the shared judge with the enlarged read set (SHARD-v2 §4 X2, R38, R43).
An owner reached only by an ordinary observation is a reader and takes no hold (R56).
A placed Publish opens its seals by the same rounds, through the custody and authenticated heads captured at rest.

A handoff of a range inside a place moves each row, deadline slot and index entry by the cell of its base row and no aggregate of the place (the giver keeps its partial); a held copy is decided by the owner of its source row's cell (its `source_place` and `source_id` columns name the row, so the wire is unchanged); a claim over a placed table commits as an Xact over every owner of a split place, so two guarded writes in different slices are ordered by their holds.
The placement trail is in canonical form, validated as each `Place` folds and as a snapshot decodes: no empty range, no two adjacent ranges of one owner (a fold joins them), ranges sorted and disjoint; non-adjacent ranges of one owner are legal.
There is no cap on the slices of a place. The trail's steps share structure (persistent maps), so a `Place` costs the ranges it changes. A split planner applies a minimum interval between splits of one place as a gating global, not as validation.
A derived entry (an index entry, a deadline slot, a held copy, a witness row) lies at its base row's cell through the one placer (`tx::typed::placer`), and a derived row that has an iid of its own builds it with the base row's `iid[0..8]`.
Within a place its iid carries 96 bits of identity, as a base row's does: the 32 bits of coordinate it shares with its base row and 64 bits of its own digest, so a pair of derived rows collides with probability `2^-96`, the odds of two base rows of one place colliding on their 96 bits.
A held copy's index entries (its `sys.held$units` postings, its changes and places entries) are derived entries of the copy, so they lie at the copy's source row's cell too (R75): `tx::typed::hold_places::HeldSources` locates a copy and a posting by their own source columns and any other entry by the copy its record writes beside it.
Every share of an Xact, a scoped erase's share-less participant, an adopted tail and a replay keep a copy and its entries at one owner, so no owner holds a copy without its postings or a posting without its copy across a split, a move or a merge.

The R97 anchor key pairs the minter's eight-byte big-endian prefix with the full closure digest.
`HOME_UNIT_PREFIX` (`0xFFFF_FFFF_FFFF_FFFF`) decodes to `Cell::Home` for unit anchors alone.
Every other unit prefix decodes to its numeric cell, and every numeric cell remains available to rows.
SHARD uses `UnitAnchorKey::cell()` for anchor reads, freezes, K5 grants and handoff, and records the raw pair in each durable scope and anchor row.
Home holds its prefix anchors across placement changes and failover, and each restore, fork and loss successor keeps them at Home in its installed image.
A non-home shard's anchor-page install refuses a Home anchor with `rtdb/format-unsupported` and reason `home-anchor-off-home`.
The Data API advertises `units.home-prefix` with `Capabilities.home_unit_prefix` for standalone minting and `PlaceReply.unit_prefix` for row-backed minting.
The reply uses the same catalog capture for `cell` and `unit_prefix`.
Never-placed database bytes are unchanged.
The first split gets the pair from retained puts and staged bodies, while attachment markers remain at the writing cells.
Derived erases recover the keys from the issuer's ledger.
Digest-only placed anchor records need a coordinated cutover because their cells cannot be reconstructed.
All transaction entries use the current batch descriptor admitted on open.
The first Prepare still admits the placement snapshot family, and every written placement snapshot uses its current descriptor.
The payload-free address of a held copy's event and of each of its entries names the source row's cell, so a feed or a cursor pin reads that history where the copy lies, at its giver before a handoff and at its receiver after.
A handoff moves held state as it is and derives nothing: a held copy ordered before its record wrote source-unit postings (before R75's postings existed) moves without them, and the receiver's state equals the giver's (V8).
Serving such copies by source unit is a population step of the `sys.held$units` index over the copies a database holds, owned by the index, not by any handoff, and it has not run; until it does, a read by source unit does not name them, at any owner.
An erase of a held copy (its hold lifted) names the copy by its own key alone: its index removals and version erase keep their own keys' cell, and the copy is masked at every owner by its hold unit's closure, which every participant folds.

Each owner's signed answer to a read that conjoins owners (Coverage, a witness, a pinned read) names its cell ranges at the pinned cut, and `shard/tiling.rs` checks that the union tiles the cell space the read covers with no gap and no overlap, judged against `owners_at` at that cut.
Home names its gap ranges, so table-level Coverage tiles all `2^64` cells; below the trail floor the check refuses `placement-trimmed`, and any other fault refuses `incomplete`.
A seat hint carries `Cells` ranges and covers a cell; a node that holds only some cells of a place answers `Moved` for the others, and a hint recorded before its `Place` stays a superset of the giver's cells until the `Place` folds.

## Shard row deadlines and expiry (SHARD-v2 R11, R12)

A deadline edit participates in typed placement through its row's table and key.
A deadline-only submit routes to the current owner of that place, including a reschedule or acknowledgement of a fired event.
The shard runtime uses the writer's passive `writer::row_deadlines` append port over each owner's own log.

A shard's append settles the row-deadline edits of its frames atomically with them: `SegmentHomeLog::append` sends a frame that edits deadlines in its group with its neighbours, through the same `DeadlineWriter::append` as the unsharded writer (SHARD-v2 R16): each keeper append reserves the index roots its frames decide, folded in position order over the earlier appends' roots, and settles them once it is durable, so a later frame sees an earlier frame's arms and cancellations and a failed suffix leaves the roots of the durable prefix. The frame is the shard's own transaction, a participant's `Copy` or the coordinator's `Xact` share, each holding the rows its shard owns alone. A removal ends the row's slots and fired slots in the same append, and the receipt's `cancelled_deadlines` names them: the decision reads the folded deadline table on every shard.

Each owner keeps its automatic row expiries in the R48 deadline order of its own database, as the single owner does (SHARD-v2 R69, `shard/writer/row_expiry.rs`).
Every owner's staging derives the write's automatic-expiry delta; the delta of a decision the owner makes travels in process beside its frame (`ShardFrame::expiries`, `LoggedFrame::expiries`, never on `rtdb.shard.v1`) to the owner's own append, which stages it under that append's exact keeper reservation (`DeadlineEdits::of_frame`).
A share the owner folds rather than appends, a participant's copy, a coordinator's own `Xact` share or a frame its reopen or replay folds, publishes its delta by one head CAS (`ShardPort::stage_automatic_expiries`) before the owner decides above it, and a global table drop ends that table's expiries on every owner other than home.
A delta a crash keeps from the index is derived again by the successor's replay; staging a delta again changes nothing and converges in version order.
A handoff carries the moved rows' expiries by cell in the same snapshot as their slots (`ShardWriter::carry_slots`): the receiver adds them, the giver releases them once the receiver holds them, and a handoff repeated after the release keeps what the first adopted.
An owner arms its timer at its own index's minimum, lowers it at an earlier deadline its append or a publication arms, and reads the minimum again after a handoff or at a new writer.
A page nominates at most 64 expiries through the keepers' witnessed lower bound (`ShardPort::keeper_lower`), only at rows whose cell the owner owns at its cut, and is decided as a typed sweep at the owner's grant; a page that only validates retires its exact nominations by a head CAS.
No owner walks a head's expiry index to serve: the shard page planner is deleted.
At N > 1 fork and restore stay refused (R60), so no owner reseeds: home's index holds every automatic deadline from N = 1, and a receiver's cells arrive by handoff.
The arming clock is a timer and never a decision input.

## The X9 trim floor advances within one failover (SHARD-v2 §4 X6, X8, X9, §7)

A coordinator keeps `Xact(v)` until every participant's copy is durable, so a participant whose node is gone for good holds every shard trim, home's included, and with it R1's `collected_before`, until its seat is reassigned.
The floor is fail-safe, and it is bounded: it advances within one failover time, a detection interval plus the successor's start, once a silent shard's seat is reassigned.
Home finds the silent shard (`Home::await_stalled`): the shards an open transaction has waited on throughout one detection interval, an unacknowledged hold, a coordinator whose `Xact` is not durable, or a copy not landed.
`fail_over_stalled` fails each over from its seat, through the one failover keyed by epoch (`fail_over_remote`, the seat-epoch fence, the seat intent, the reconciler that starts the successor).
The fence installs the dead coordinator's end and home reads its stream through it (X7): an `Xact` at or below the end commits, any other open transaction of the fenced epoch is voided.
The successor registers (`successor_registered`), which owes again, under its own epoch, every copy the dead seat was owed.
Home grants the successor nothing while it owes it a frame or holds it for an open transaction, so the copy (the `Xact` share, a `Refuse` or a `Void` copy) lands before the successor serves (X6).
The landing closes the transaction and `Home::xact_floor` advances.
No timeout decides an outcome; the detection interval only decides when to fail a seat over.
## Volatile escrow closure

The shared escrow judge persists Closed when a reclaim of the volatile quota fails.
Existing holders settle by restating their actual admitted usage before returning any unspent credit.
Until those restatements settle, every request for a new block is held at the closed parent.
Lending resumes after the parent has zero debt and more than one eighth of its maximum free.

## Scoped-erase kept laws (R87 §2.10-E)

| Law | Runtime binding |
| --- | --- |
| E1 and E-NR | One live coordinator run per plan and Home ticket per coordinator and plan; equivalent authorized requests share the receipt and placement deferrals stay internal. |
| A20-P, m-b, m-c and SPAN | Place and Stream share the Home FIFO with tickets; Home belongs to every arm, and SPAN checks Draining and Armed. The guard-only distinction awaits X22. |
| E2, E3, E7, K4 and K6 | The coordinator freezes after a Turn, reads anchors through every durable freeze copy, and closes only under that attempt. |
| E4, E5, E11 and K5 | Home grows the reservation before eligibility checks; allocation rechecks TC and the freeze age. A sequence admits at most three turns, including turns ending in a park or void. |
| E6, V1-H, HC1/HC2, SL′ and R79 | Home makes the versionless Control record durable before sending any hold or framed reply. |
| E8, K13 and SJ1–SJ3 | Carry preserves the freeze attempt; the current owner arms its exact clear at adoption and at seat open. |
| E9, E10, V9′ and T1 | A queued run yields its writer when parked; cancellation withdraws the ticket, fencing sweeps it, and owner registration releases unreceived ranges. |
| T2, T4 and R56 | Turn requests are memoized outside the grant chain. A deferred framed ask settles its joined plain writes without another grant. |
| X1–X10, V5′, K7–K11 and R97 | Copies and the erase ledger stay ordered by grant version; a void or refusal supplies no entry and retired units stay closed. |
| K12 | Derived erases use the Home lane and the same turn and attempt protocol. |
| PO-1, PO-2, PO-3 and N = 1 | Placed-only freeze qualifiers use their lazy admission family. The path requires scoped registration. |

The pool's legal-hold close invitation is identified by the issuer database and retains its `scope_job` queue and member encoding.
A parked issuer is woken under an erasure seat, and its serialized writer asks its runtime to judge the fences it issued.
While a fence stands, the pool rearms at the keeper-witnessed lower bound plus the hold renewal interval.
Freeze clearing and post-purge compaction carry placed owner and stream identity.

Local split, split-to-pool and merge request their Place arm from Home before borrowing any lane (R87 E.14).
The control request returns the FIFO wait to its caller, so the writer continues dispatching writes and earlier parked erases can complete.
Home grants a versionless position for the handoff.
Stream preparation, the Place, and any merge detachment drain and settle their own records under that position.

## Routed owner changes

An owner-scoped Changes open binds one table and cell window to the logical database's published route and the installed owner stream.
The live subscription holds one selected read installation per catalog admission generation and one successful backstop registration.
Each checked archive supplies its own certificate inputs and first-Place eligibility, and the subscription rechecks the installation before returning a page.
Unary SealedChanges uses the checked archive without attaching the live placed reader.
Before the first Place, owner-scoped Changes and SealedChanges use the same archive and page renderer with a single whole-keyspace Home tile.
An Exact Home frame certifies that cut and its time witness comes from the signed single-log version line.
The owner pass verifies its opening and upper cuts through the existing read evidence, so it can also open on that tile.
For cross-pool Changes and SealedChanges, the target compares the ingress-authorized pool with that logical route and returns Moved when the installed owner is elsewhere.
The target Data listener advertises and accepts the owner-relay feature once its pool watch and owner archive reader are attached.
The opener and each live interest derive their rights and label scope from capability chains admitted against the same client key under the cell roots.
An owner page uses the owner's folded catalog and checks a requested named hold against its own keeper witness before and after projection.
Home's retained Mark judges completeness, and a placement boundary is emitted on its own page.

## Cut certificate opening

The public `rtdb.data.v1.CutCertificate` identifies the opening before the client verifies a cut.
`single_log` keeps field 16 and its existing wire bytes.
`critical_placed` is field 17 and carries the R79 judge, trail, owner and reuse proofs.
Clients construct their evidence state with the `CutVerifier` the composition installs for this arm (`rtdb_shard_proof::PlacedCutVerifier`, installed by host); the adapter server checks its heads, restore chain and lifecycle replies with the same installed verifier.
An uninstalled critical opening returns the typed `rtdb.adapter/unsupported-cut-extension` anomaly before any watermark advances.

### Per-database opening

The per-database contract lives in `rtdb-writer::runtime`, which is already below the shard implementation and can be named by Cell and hosted assembly without an inverse dependency.
The writer issues the selection evidence from its authenticated replay prefix, including bootstrap from a checked birth root.
Host registers the shard factory beside its evidence interpreters during S2.
Fork coordinate selection and the registered fork's floor check use the lifecycle pipeline.
The ordered writer and owner-follower installs continue through their existing entry points until S3.
Floor evidence keeps the seal-only read available to directory and Move clients.
The seated Home constructor receives an owned `SeatedStream` with its authenticated prefix, log, retention and storage services.
The legacy ordered writer transfers append authority only after that constructor succeeds.
