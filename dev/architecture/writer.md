# Writer subsystem

Spec: [writer.allium](../../spec/writer.allium) · Lean namespace: `RTDB.Writer` · Crates: `rtdb-writer`, `rtdb-tx`, `rtdb-resolve`.

## Scope and invariants

`rtdb-writer` sequences, applies, stages, flushes, and publishes database writes under bounded memory and derivation-work capacity.
`rtdb-tx` owns transaction admission, `decide_kernel`, the resolution port, keeper-witnessed time assignment, retry receipts, and replay; `rtdb-resolve` evaluates SQL and document writes against the captured read view and returns `Resolution = Accepted { writes } | Refused(Refusal)` so a refused resolution structurally carries no writes.

## Ordered queue and group commit

Every write reaches the writer's Active Object through one ordered queue, typed submits and serving writes included; each queued write carries its origin, which names the order it is decided under (local, scoped, a grant, or a typed submit's bound epoch) and the reply it owes.
A batchable write (no erase, not validation-only) is decided in arrival order on the speculative head, so a later write's guards read an earlier write's staged effects, and the group's decided writes append as one batch.
A batchable unscoped write's reads are prefetched on its caller's task: `WriterHandle::order` reads them at the `DecisionSnapshot` the writer publishes beside its status, round by round through the pure decision, before queueing the write.
The speculative head keeps the `ReadFootprint` of each of its latest decisions and a generation that every other head change ends, so `first_reads` on the writer re-reads only the keys `ReadSet::touched` names (plus first-round keys the snapshot lacked) and `ReadSet::rebase`s the rest; with no usable snapshot it reads every key at the head.
While every decision above the snapshot is still staged (`SpeculativeHead::staged_since`), `ReadSet::bring_forward` brings a touched point or range forward in memory from their `StagedWrite`s, so contended writes to one entity read nothing on the actor; seeks, counts, receipts, batch and cut times, a range a staged put enters with a new entity, and any key once a decision since the snapshot was acknowledged are still read again on the writer's task.
A write landing a row that carries units reads each unit's erased-unit marker among its first-round keys (`transact::state::read_keys`, `source_read_keys`), so an erase by unit staged since the snapshot touches it and the on-actor decision refuses the write `Erased{unit}` alone ([transaction.md](transaction.md)).
Each write keeps its own receipt; a typed submit's Exact seal is the original seal of the batch holding its frame, and its reply carries that frame's inclusion proof (`rtdb.data.v1.Applied.frame`, a `FrameEvidence`).
Both come from one `SealedFrame` (`rtdb-log` `sealed_frame`), the frame and its path under its batch's original seal: `WriteView::cut_evidence` reads it from the log (`frame_batch`) or the seal archive (`Archive::cut`), so a submit's reply, its retries and a read at its cut carry the same evidence.
A write whose order fails at its decision is refused before deciding and takes no position.
A burst keeps several batches in flight (Logkeeper API-v1 §5.4): `Authority::prepare` encodes and checks a batch without claiming, `Authority::send` claims and sends it through `SegmentLog::send`, and the burst holds each `Sent` in a FIFO, publishing the oldest as it lands.
The burst identifies groups of staged submits at this send, one frame per staged submit, so retries that only replay a receipt or join a pending submit contribute no new submit to the [grouping sample](log.md).
The seat adapts the number of Logkeeper appends in flight beneath the configured `pipelineDepth` cap.
A `Busy` send claims nothing and goes first again once room returns.
A batch that reserves row deadlines goes alone with nothing in flight, and `Sent::holds` stops sends behind it, as behind a batch whose later groups the seat sends only after rolling in place.
When a batch fails, the burst drains every later batch in flight: if all failed definitely it sends them again, as prepared, once per burst; otherwise later writes are withdrawn (definite) or unknown, and the writer recovers once.
Erases and validation-only writes stay alone between groups, and at N > 1 the shard writers group-commit typed submits the same way (SHARD-v2): one grant and one append per batch, a cross-shard transaction alone.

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
