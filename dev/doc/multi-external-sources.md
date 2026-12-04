# External sources on Multi

Status: design, accepted for implementation once logkeeper-c7 acks; nothing here is built yet.

A Kafka Connect or Postgres CDC source today feeds a non-Multi database through `ReplicationDriver`'s `TermHandle::submit_external` (`replication/src/driver.rs`), with the resume token carried on each resolved transaction and read back from `ProgressMonitor`.
Non-Multi deployments are being removed, so the sources move onto Multi first.
This note fixes how a source runs as a Multi database's writer input.

## Requirements

1. Exactly-once ingest: the source position commits in the same Multi transaction as the rows it produced.
2. The cursor lives in the database itself, so it forks, restores and erases with the database.
3. No second writer: ingest runs inside the database's own writer.
4. Ingested rows are ordinary rows: they get keyed iids at ingest, and erasure applies to them like any other row.

## Shape

### The cursor is fold state

A new `FoldMetaEffect::SourceCursor { binding, position }` records the upstream position a record has consumed through.
`position` is the source's opaque resume bytes: a Postgres `ResumeToken` (LSN and `snapshot_completed`), or a Kafka map of partition to next offset.
It carries upstream positions only, never row data, so it holds nothing an erase must reach.

The effect folds into `FoldMeta` like any other meta effect.
That puts the cursor in every checkpoint root, so a wake, a restore and a fork all read it from the fold they open, and nothing outside the database holds it.

### The binding is fold state too

`FoldMetaEffect::SourceBinding { owner, config }` declares the source: `config` is today's `externalSource` `Any` (remote aliases only, never credentials), and `owner` is the database id that declared it.
A source runs only on the database whose id equals `owner`.
Credentials stay in the node's `remotes`, as now.

The binding is declared through the lifecycle API at create, or by a later control record; it is refused on a database that already has a live binding.

### One record carries rows and cursor

An ingest batch becomes one record whose effects are the batch's `Put`/`Delete` effects followed by one `Meta(SourceCursor)`.
The writer refuses a cursor that does not advance past the folded one, with `rtdb/source-cursor-regressed`, before it appends.
So a record either lands with both its rows and its cursor, or with neither.

### Ingest runs inside the writer

The writer owns one `SourceIngest` per bound database, and only while its `Role` is `Writer(epoch)`.
`SourceIngest` is an Active Object: its `select` chooses between an upstream batch being ready, the writer's acknowledgement of the previous batch, and cancellation.
It submits through the writer's own `TransactPipeline` as a distinct input kind, `Ingest { batch, cursor }`, beside client transactions.
It is not a client and holds no session, so there is no second writer to fence.

`SourceIngest` acknowledges upstream only up to a cursor whose record the keepers have acknowledged: Postgres `confirmed_flush_lsn`, or a Kafka offset commit.
In Multi the acknowledged append is durable on its own, so ingest does not wait for a checkpoint, as the non-Multi `recoverable_external_checkpoint` does.
Upstream acknowledgement only lets upstream release retention; the fold's cursor is the truth, and on start `SourceIngest` seeks upstream to it.
Kafka uses manual partition assignment seeded from the cursor, never consumer-group offsets.

### Objects and roles

- `SourceCursor`, `SourceBinding`: passive values inside `FoldMeta`.
- `IngestPort`: passive, on the writer: `submit(batch, cursor) -> Receipt` and `cursor() -> Option<SourceCursor>`.
- `SourceIngest`: Active Object, one per bound database, owned by the writer and inside its region.
- `ExternalSourceFactory`, `ExternalSource`, `ExternalSourceDriver`: move from `node/src/config.rs` down to the writer band (`rtdb-db` today), the sources' `run` takes an `IngestPort` instead of a `TermHandle`.
  The source crates (`rtdb-pg-source`, the Kafka Connect crate) implement them as leaves, and the process crate plugs them in, as `dev/doc/crate-graph-target.md` draws (`source-kafka`, `source-postgres` → writer).

## Lifecycle

| Event | What happens to ingest |
| --- | --- |
| Wake, take writer | After `ReplayThroughRecoveredEnd` and admitting serving, the writer reads the binding and cursor from its fold and starts `SourceIngest` from the cursor. |
| Park | Before `FenceOwnSegmentAndFoldRecoveredTail`, the writer cancels and joins `SourceIngest`. An in-flight batch either committed, cursor included, or did not and upstream redelivers it. |
| Roll, move | The releasing writer parks as above; the successor wakes as above. Nothing transfers between them except the fold. |
| Failover | The silent writer is fenced by its epoch, so its `SourceIngest` cannot commit, and it never acknowledged upstream past a committed cursor. The successor seeks from the fold. A Postgres slot held by the dead connection is retried as `Unavailable` until Postgres releases it. |
| Parked with upstream data | A cold head does not ingest. Parking arms `source/<db>`, a new `DueKind`, which wakes the database after the source's wake interval; idle parking also requires the last poll to have found upstream caught up. |
| Fork | The child's fold carries the parent's binding and cursor, but the binding's `owner` is the parent, so no source runs on the child. Binding the child needs a new declaration with its own slot or consumer. |
| Restore in place | The cursor rewinds with the fold. If upstream no longer retains from it (a Postgres slot confirmed past it, Kafka retention), `SourceIngest` refuses with `rtdb/source-behind-upstream` and stays stopped until an operator rebinds. |
| Erase | Ingested rows have keyed iids, assigned at ingest, as every Multi row does, so `Erase` and puncture cover them. The cursor never moves back on erase, so an erased row is not re-ingested. |
| Drop | The binding goes with the database. Releasing the upstream slot or consumer is the operator's. |

## Exactly-once argument

Every committed record carries the cursor it consumed through, and the writer refuses a non-advancing cursor, so the fold's cursor equals the upstream position of the last committed batch.
Any writer, after any wake, roll, move or failover, reads that cursor from the fold it opened and seeks upstream to it, so a batch committed before the change is never submitted again, and one not committed is redelivered.
Upstream is acknowledged only below a keeper-acknowledged cursor, so upstream never releases a batch the database could still lose.

## Refusals

- `rtdb/source-cursor-regressed`: an ingest record's cursor does not advance past the folded one.
- `rtdb/source-behind-upstream`: upstream no longer retains from the folded cursor.
- `rtdb/source-already-bound`: a binding declared on a database that already has a live one.
- `rtdb/source-not-owner`: an ingest submitted on a database whose binding names another owner.

## Tests the implementation carries

- An ingest record lands rows and cursor together; a record whose cursor does not advance is refused and lands neither.
- Park mid-batch, then wake: every upstream event appears exactly once.
- Failover with the old writer's `SourceIngest` still running: the old writer commits nothing and the successor resumes from the fold.
- A fork child holds the parent's cursor and runs no source.
- A restore below a released upstream position refuses `rtdb/source-behind-upstream`.
- An erased ingested row stays erased after the writer moves and ingest resumes.
- A parked bound database wakes on its `source/<db>` timer and ingests what arrived while it was cold.

## Open question

A restore or a fork to a cut below an erase keeps the erase (T7), but the upstream still holds the erased row.
Rebinding below that point would ingest it again, so erasure has to reach the upstream as well; until it does, a rebind must start at or above the cursor the database held when the erase committed.
