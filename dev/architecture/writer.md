# Writer subsystem

Spec: [writer.allium](../../spec/writer.allium) · Lean namespace: `RTDB.Writer` · Crates: `rtdb-writer`, `rtdb-tx`, `rtdb-resolve`.

## Scope and invariants

`rtdb-writer` sequences, applies, stages, flushes, and publishes database writes under bounded memory and derivation-work capacity.
`rtdb-tx` owns transaction admission, `decide_kernel`, the resolution port, keeper-witnessed time assignment, retry receipts, and replay; `rtdb-resolve` evaluates SQL and document writes against the captured read view and returns `Resolution = Accepted { writes } | Refused(Refusal)` so a refused resolution structurally carries no writes.

## Ordered queue and group commit

The embedded typed ordering port admits a one-attempt reservation after a caller guard conflict.
Its footprint is a bounded set of guard predicates and its class is an opaque token.
The embedded port accepts explicit places and ordinary families whose predicate can be evaluated directly against the candidate's images.
The submitting caller provides the set of tokens it yields to, and comparison is token equality.
A reserved attempt defers only to an earlier turn whose footprint its writes would invalidate and whose token it yields to.
Lapse is the earlier of the caller deadline and the configured attempt lease.
Deferred work has no effects, and lapse settles the attempt as `Expired`.
The grant reports the reservation count and admitted lease duration for charging.
A dominating writer may wait up to the number of queued reservations on its footprint times the attempt lease.

Every write reaches the writer's Active Object through one ordered queue, typed submits and serving writes included; each queued write carries its origin, which names the order it is decided under (local, scoped, a grant, or a typed submit's bound epoch) and the reply it owes.
A batchable write (no erase, not validation-only) is decided in arrival order on the speculative head, so a later write's guards read an earlier write's staged effects, and the group's decided writes append as one batch.
A batchable unscoped write's reads are prefetched on its caller's task: `WriterHandle::order` reads them at the `DecisionSnapshot` the writer publishes beside its status, round by round through the pure decision, before queueing the write.
The speculative head keeps each recent decision's footprint and funded staged events across acknowledgement, within 256 decisions and 8 MiB of staged batch bytes.
The caller's snapshot can be advanced only with an unbroken suffix from the same head generation.
Witness updates and the replay fold's physical replacement at the acknowledged cut preserve that generation.
`ReadSet::bring_forward` overlays point, range and seek histories under the head's erasures, resolves receipt histories at the new cut, and supplies batch and cut times from the recorded transaction positions.
A newly nominated range or seek entity joins directly when its base point was prefetched.
If that point is absent, the writer needs the entity's earlier history, which can include tombstones even when no put in the snapshot nominated the entity.
The writer also reads affected counts because a scalar count records neither the old contribution of the changed entities nor other groups that may become largest, and a count at the cut time can change without writes to its table.
It fetches missing first-round keys, reads affected keys when a whole table changes or catalog changes invalidate their selection, and reads all keys after a generation change or an expired overlay window.
A write landing a row that carries units reads each unit's erased-unit marker among its first-round keys (`transact::state::read_keys`, `source_read_keys`), so an erase by unit staged since the snapshot touches it and the on-actor decision refuses the write `Erased{unit}` alone ([transaction.md](transaction.md)).
Each write keeps its own receipt; a typed submit's Exact seal is the original seal of the batch holding its frame, and its reply carries that frame's inclusion proof (`rtdb.data.v1.Applied.frame`, a `FrameEvidence`).
Both come from one `SealedFrame` (`rtdb-log` `sealed_frame`), the frame and its path under its batch's original seal: `WriteView::cut_evidence` reads it from the log (`frame_batch`) or the seal archive (`Archive::cut`), so a submit's reply, its retries and a read at its cut carry the same evidence.
A write whose order fails at its decision is refused before deciding and takes no position.
A burst keeps several batches in flight (Logkeeper API-v1 §5.4): `Authority::prepare` encodes and checks a batch without claiming, `Authority::send` claims and sends it through `SegmentLog::send`, and the burst holds each `Sent` in a FIFO, publishing the oldest as it lands.
The prepared group carries an `acknowledged::Cut` with its log number, writer epoch and expected final log position.
The writer binds its entries and charges to the reported acknowledgement at that position and checks the log and epoch before publication.
The burst identifies groups of staged submits at this send, one frame per staged submit, so retries that only replay a receipt or join a pending submit contribute no new submit to the [grouping sample](log.md).
The seat adapts the number of Logkeeper appends in flight beneath the configured `pipelineDepth` cap.
A `Busy` send claims nothing and goes first again once room returns.
Deadline arms and cancellations join the same contiguous groups as their neighbours.
A group that edits deadlines waits for older groups before it reserves a head, then holds later sends until settlement.
The writer folds each keeper packet's changes over its previous staged roots and settles the packet before reserving the next, so a failed suffix cannot change the roots of an acknowledged prefix.
A group whose later appends wait for a segment roll also holds later sends.
When a batch fails, the burst drains every later batch in flight: if all failed definitely it sends them again, as prepared, once per burst; otherwise later writes are withdrawn (definite) or unknown, and the writer recovers once.
A submission carries an admitted time window, never an instant: home's sequencer assigns the instant at grant and judges it against the window once (`time_window.rs`, `Grant::fit`), and the decision fills every acceptance-relative term from the granted instant (SHARD-v2 §6, R55).
Erases and validation-only writes stay alone between groups, and at N > 1 the shard writers group-commit typed submits the same way (SHARD-v2): one grant and one append per batch, and a cross-shard transaction shares its grant and its append with the writes queued ahead of it (X4, R56).

## Expired typed rows

The single-shard writer owns the next expiry and the continuation of an expiry-index pass.
The writer takes a keeper-time cutoff for the pass and uses bounded key seeks to find due candidates at each place and the first future expiry there.
It submits at most one page between groups as an ordinary typed system batch, with the assigned-time recheck in [transaction.md](transaction.md).
The cursor advances past every examined key, including entries still carried by a kept row and retired keys that await compaction.
If another write changes the head during the pass, the writer finishes the pass and inspects again so a change behind the cursor is picked up.
Otherwise the writer arms at the earliest future expiry found across the places.
The cell takes the pending deadline from the settled park, and a newly seated writer reconstructs its schedule from the index.

## Fencing, staging, and shards

RTDB has no Store-writer fence; the writer reacts to `log`'s segment `Fenced` refusal by tearing down and re-waking rather than rolling in place.
Staged rows preserve IID multiset order until flushed by byte or age threshold into L0 tries.
Assigned commit times are strictly monotonic, at least `witnessed_hi`, and never before any issued census `as_of` read fence.
Under SHARD-v1, shard writers run behind a routing pipeline gated by home's global-record gate and current `(shard, epoch)`, handing back to aligned stream 0 on park.
An anchored peer request passes the seated node's placement check before entering its writer's queue.
The writer checks the forwarded epoch at dequeue and decides under the caller's admitted visibility.
Anchored receipt status reads the seated writer's fresh cut, and a forwarded erase still settles home's erase ledger before ingress releases its receipt.
The control plane's private journal recovers a node's candidate home databases after restart.
Every topology act that commits a remote seat appends its exact intent first under the same home seat fence.
An intent abandoned before placement never authorizes a writer.
The seated reconciler reads each home's placement under its seat epoch to decide which writers to start and stop.

### Staged publication

`rtdb_writer::publication::StagedPublication` owns the passive fold of a still-open publication and its part charges.
A stage proposes a compare-and-replace of one participant and part key, bound to the predecessor manifest.
The fold takes a proposal only after its durable acknowledgement, and a duplicate part returns the existing digest.
It charges the canonical bytes and name of each live part, admitting only the increase against available staging stock.
A terminal decision requires the exact manifest and orders the home or participant parts lexicographically by participant and key.
`rtdb_tx::publication::PartKey` is the participant seam for SHARD-v2: a local publication can hold many parts at home, and an `Xact` can assign one part to each owner.
The writer's active ordering path still needs durable Stage and Abandon records, staging-stock settlement and replay, and a bounded publication record for wide results.

## A receiver's database holds nothing before its Place (SHARD-v2 §2)

A receiver's database holds nothing but its empty genesis until the `Place` that names its shard is durable in home's stream and folded into the placement the receiver applied.
Home appends `Prepare`, creates the database empty and appends `Stream`, and only then the `Place`; the receiver's slots, its `Adopted` and a merge's re-admitted files are written after it, and the shard writer refuses each of them (`require_placed`) while its shard is not named.
A split that crashed or aborted before its `Place` therefore leaves an empty database, and no history is lost when it is disposed of.
A database home prepared for a shard no `Place` names is driven to its disposal receipt by home's collection from the `Prepare` record alone, as a merged shard's is; a later `Prepare` or `Stream` of another database for the shard retires the earlier one, and a split that finds the shard streamed but unplaced gives that empty stream back before starting over.

## Shard row deadlines and expiry (SHARD-v2 R11, R12)

A deadline edit participates in typed placement through its row's table and key.
A deadline-only submit routes to the current owner of that place, including a reschedule or acknowledgement of a fired event.

A shard's append settles the row-deadline edits of its frames atomically with them: `SegmentHomeLog::append` sends a frame that edits deadlines in its group with its neighbours, through the same `DeadlineWriter::append` as the unsharded writer (SHARD-v2 R16): each keeper append reserves the index roots its frames decide, folded in position order over the earlier appends' roots, and settles them once it is durable, so a later frame sees an earlier frame's arms and cancellations and a failed suffix leaves the roots of the durable prefix. The frame is the shard's own transaction, a participant's `Copy` or the coordinator's `Xact` share, each holding the rows its shard owns alone. A removal ends the row's slots and fired slots in the same append, and the receipt's `cancelled_deadlines` names them: the decision reads the folded deadline table on every shard. Each shard sweeps expiry over the places it owns at its cut (`shard/writer/expiry.rs`), arms its own next due, and begins another inspection when the placement map changes, a receiver adopts places, or a successor takes the seat. The sweep page is an ordinary typed write decided at the shard's grant; its arming clock is a timer and never a decision input.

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
