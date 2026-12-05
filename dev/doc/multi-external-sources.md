# External sources on Multi

Status: design SOURCES-v1, acknowledged by logkeeper-c7 with four amendments, which this text includes.

A Kafka Connect or Postgres CDC source used to feed a non-Multi database through `ReplicationDriver`'s `TermHandle::submit_external` (`replication/src/driver.rs`), with the resume token carried on each resolved transaction and read back from `ProgressMonitor`.
Non-Multi deployments are being removed, so both sources now run on Multi.
This note fixes how a source runs as a Multi database's writer input.

## Requirements

1. Exactly-once ingest: the source position commits in the same Multi transaction as the rows it produced.
2. The cursor lives in the database itself, so it forks, restores and erases with the database.
3. No second writer: ingest runs inside the database's own writer.
4. Ingested rows are ordinary rows: they get keyed iids at ingest, and erasure applies to them like any other row.

## Shape

### The cursor is fold state

`FoldMetaEffect::AdvanceSource { bound_at, end, reinstated }` records the upstream position a record has consumed through.
The cursor is typed per source:

- CDC: `Snapshot { lsn, batch_seq }` while the initial snapshot runs, then `Stream { lsn }`.
  Positions order by `(lsn, phase, batch_seq)`, a snapshot sorting before the stream at its LSN, so a snapshot batch's receipt key and the trim both come from `(lsn, batch_seq)`.
- Kafka: a map from partition to the next offset to consume.

Every position has a phase, snapshot or stream.
A snapshot reads upstream's state as it stood; a stream reads what upstream wrote after.
A CDC position names its phase.
A Kafka binding that reads from the earliest offset, a reset or a compacted topic consumed from its start, records upstream's high-water offsets at bind time as `snapshot_until`, and a position below them is in the snapshot phase.

### Snapshot resume

The CDC driver reads its snapshot by primary key, in order, under the one snapshot it exported, and numbers its batches in reading order, so a batch's `batch_seq` names the same rows on every read under that snapshot.
An exported snapshot lives only as long as the session that exported it.
A driver that loses its session mid-snapshot therefore does not resume at `batch_seq + 1` against a fresh snapshot: it binds again from upstream's start through `IngestPort::restart`, which takes a new `bound_at`, so no receipt of the old binding answers for a batch of the new one.
A driver that starts at a snapshot-phase cursor has lost its session by construction, so it restarts the same way, dropping and re-creating its replication slot.
A driver that keeps its session resumes at `batch_seq + 1`.

It carries upstream positions only, never row data, so it holds nothing an erase must reach.

The effect folds into `FoldMeta` like any other meta effect.
That puts the cursor in every checkpoint root, so a wake, a restore and a fork all read it from the fold they open, and nothing outside the database holds it.

### The binding is fold state too

`FoldMetaEffect::BindSource { binding, cursor }` declares the source and the cursor it starts from, `None` for upstream's start.
The `SourceBinding` holds the source's `kind`, its connection `settings` with no secret in them, its `credential`, and its `owner`, the database id that declared it.
A source runs only on the database whose id equals `owner`.
`credential` is a reference to a credential kept in the storage domain's key home, as the S1 rule has every secret stored: the fold never holds the secret itself.
The entry is the domain's rather than a lineage's, because a create names its source's credential before the database exists.
It sits in the key home's two buckets at `source-credentials/<domain>/<name>`: a random data key wrapped by the home's KMS, and the credential sealed under it, both bound to the domain and the name.
The operator stores and rotates it with `rtdb-multi source-credential`, which runs where the key home's write role is held; no lifecycle request carries a secret.
Only the owner's writer, and the pool's timer runner polling for it, dereference it, through the `SourceCredentials` the PostgreSQL and Kafka Connect factories are built with; a fork child never does.
The credential holds the whole connection: host, port, database, user and password for PostgreSQL, and bootstrap servers, client properties and schema registry for Kafka.
A binding's settings name no node remote, and settings that do are refused.

The binding is declared through the lifecycle API at create, as the create request's optional `SourceSpec`.
Rebind, rebind at an explicit cursor, and unbind are lifecycle API commands too, never client SQL; the owning writer turns each into its own `BindSource` or `UnbindSource`.
The control plane serves `bind_source` and `unbind_source` as it serves a history-window change: it resolves the database id, sends the command as an act to a node of the pool, which follows `Redirect` to the writer and wakes a parked database, and the writer runs `MultiServing::bind_source` or `unbind_source`.
The writer's key for the command is derived from the request's retry record, so two principals' retry keys never meet in its receipts, and a retried request answers from the writer's receipt as well as the control plane's record.
A create's `SourceSpec` rides its create act with the database's planned id.
The node makes the unbound head, wakes the new database's writer, has it bind the source under the planned id and parks it again, and only then binds the name, so a create exists parked and bound or not at all: a refused binding parks the head all the same, and a parked head no name binds is one its `unbound` timer ends.
A `BindSource` on a database that already runs a source replaces the binding.
`UnbindSource` stops the source; a later binding starts afresh.
Either way the cursor the replaced binding reached joins `source_replay_below`.
The fold stamps the binding with `bound_at`, the position of the record that bound it.
Every batch names the `bound_at` it was read under, so a batch read before a rebind is refused with `rtdb/source-rebound` rather than ingested against the new cursor.
A binding from upstream's start records `snapshot_until`, which its kind reads at bind time (`SourceFactory::snapshot_until`).

### One record carries rows and cursor

An ingest batch becomes one transaction whose operations are the batch's `Put`s and `Delete`s followed by one `AdvanceSource`, so its record either lands with both its rows and its cursor, or with neither.
Its receipt key is derived from `bound_at` and the batch's end, in a receipt namespace of the source's own.
`BindSource`, `UnbindSource` and `AdvanceSource` are writer-only operations: neither decodes from a client request, and a transaction carrying one carries nothing but its own operations, refused otherwise with `rtdb/source-command`.

A redelivered batch can overlap the folded cursor, and after any crash one will.
The writer trims it to the rows above the cursor, per partition for Kafka and by LSN for CDC, and advances the cursor to the batch's end.
A batch with nothing above the cursor is a no-op that appends nothing.
Refusing an overlap would wedge ingest after every crash, so nothing is refused for overlapping.

### Ingest runs inside the writer

The writer owns one `SourceIngest` per bound database, and only while its `Role` is `Writer(epoch)`.
`SourceIngest` is an Active Object: its `select` chooses between its driver's run ending and cancellation, and a driver that fails is reopened after a backoff under whichever binding then runs, from the fold's cursor.
The driver hands each batch to the writer's `WritePipeline` as its own command, `Ingest(batch)`, ordered beside client transactions.
It is not a client and holds no session, so there is no second writer to fence.

`SourceIngest` acknowledges upstream only up to a cursor whose record the keepers have acknowledged: Postgres `confirmed_flush_lsn`, or a Kafka offset commit.
In Multi the acknowledged append is durable on its own, so ingest does not wait for a checkpoint, as the non-Multi `recoverable_external_checkpoint` does.
Upstream acknowledgement only lets upstream release retention; the fold's cursor is the truth, and on start `SourceIngest` seeks upstream to it.
Kafka uses manual partition assignment seeded from the cursor, never consumer-group offsets.

### Indexers

An indexer maps one upstream change, with its schema context, to `SourceWrite`s: `Put { table, id, doc, valid_from, valid_to }` or `Delete { table, id, valid_from, valid_to }`.
It is a pure function: it holds no transaction handle, does no I/O, and maps the same change to the same rows every time, so a replayed change writes what it wrote the first time.
Valid time is explicit on every row, and is when the fact became true or known upstream: a Postgres change's commit time, the time a snapshot was taken, a row's own temporal columns, or a Kafka record's timestamp.
A Kafka record without a timestamp has no valid time, so the docs indexer refuses it.
A Kafka driver hands its batches to the port one at a time and reads its single partition from the cursor's offset, or from the low watermark when the cursor holds none; the batch's end is the offset after the last record it read, filtered or not.
The driver stamps each row with the change's upstream position, so the position, and with it the cursor, stays the driver's.

### Objects and roles

- `SourceCursor` and `SourceBinding` are passive values defined in `rtdb-format::source` and held by the fold.
  Source adapters exchange those values through the `rtdb-tx` ingest contract.
- `IngestPort`: passive, implemented by the writer's `WritePipeline`: `ingest(batch) -> Ingested`, which answers with the cursor upstream may be acknowledged through, and `restart(bound_at, snapshot_until) -> SourceStart`, which binds the running source again from upstream's start.
- `SourceIngest`: Active Object, one per bound database, started and stopped by the writer's serving with its job loop, and inside its region.
- `SourceFactory` and `SourceDriver`, in the writer band (`rtdb-tx`), replace `node/src/config.rs`'s `ExternalSourceFactory`, `ExternalSource` and `ExternalSourceDriver`: a driver's `run` takes a `SourceStart` and an `IngestPort` instead of a `TermHandle`.
  A factory validates a binding's settings before it is folded and opens a driver for a running binding, dereferencing its credential.
  The source crates (`rtdb-pg-source`, the Kafka Connect crate) implement them as leaves, and the process crate plugs them in by kind, as `dev/doc/crate-graph-target.md` draws (`source-kafka`, `source-postgres` → writer).

## Lifecycle

| Event | What happens to ingest |
| --- | --- |
| Wake, take writer | After `ReplayThroughRecoveredEnd` and admitting serving, the writer reads the binding and cursor from its fold and starts `SourceIngest` from the cursor. |
| Park | Before `FenceOwnSegmentAndFoldRecoveredTail`, the writer cancels and joins `SourceIngest`. An in-flight batch either committed, cursor included, or did not and upstream redelivers it. |
| Roll, move | The releasing writer parks as above; the successor wakes as above. Nothing transfers between them except the fold. |
| Failover | The silent writer is fenced by its epoch, so its `SourceIngest` cannot commit, and it never acknowledged upstream past a committed cursor. The successor seeks from the fold. A Postgres slot held by the dead connection is retried as `Unavailable` until Postgres releases it. |
| Parked with upstream data | A cold head does not ingest. Every open and every park arms `source/<db>` (`DueKind::Source`). When it fires on a `Cold` head, the pool's timer runner reads the binding and cursor from the newest root and asks the binding's kind for upstream's offsets or high-water mark only (`SourceFactory::upstream_past`), through the binding's wrapped credential reference, never reading a payload; if upstream is past the folded cursor it wakes the database, and ingest then runs inside the writer. Otherwise it re-arms one `SOURCE_POLL_EVERY` later. On a `Hot` head it settles. Idle parking also requires the source to have committed no batch for the idle period, so a database parks only once upstream has gone quiet. |
| Fork | The child's fold carries the parent's binding and cursor, but the binding's `owner` is the parent, so no source runs on the child. Binding the child needs a new declaration with its own slot or consumer. |
| Restore in place | The fold keeps the head's cursor, which lies above the restore's cap, so the restore marks the binding rewound and ingest stops until the source is bound again at an explicit cursor; replay from there is filtered over erases as below. If upstream no longer retains from that cursor, `SourceIngest` refuses with `rtdb/source-behind-upstream`. |
| Erase | Ingested rows have keyed iids, assigned at ingest, as every Multi row does, so `Erase` and puncture cover them. Each erase ledger entry also records the source cursor at the erase. See "Replay over an erase". |
| Drop | The binding goes with the database. Releasing the upstream slot or consumer is the operator's. |

## Replay over an erase

Ingest can replay upstream below a cursor it once held: after a restore, or when a fork child is bound to the parent's upstream.
Upstream still holds rows the database has erased since.
Skipping the range would lose the rows in it that were never erased, so ingest filters it instead:

- Each erase ledger entry records the issuer's source cursor at the time of the erase.
- The fold keeps `source_replay_below`, the furthest cursor any binding of the source read; a bind folds the cursor it replaces into it, so a rebind below it never lowers it, and a fork child inherits it.
- A row below `source_replay_below` is a replay. Ingest drops a replayed put that some erase of the lineage chain removed and whose position lies below that erase's recorded cursor, before the put becomes an operation.
  A replayed upstream delete is not filtered: it carries no value, so committing it for an erased id only re-asserts the absence.
  A key erase matches by keyed iid.
  A predicate erase matches by `ErasePredicate::matches` on the row's id, its predicate opened from the ledger while its key lives; once the key is destroyed, the resolutions recorded for it still match by iid.
  A position the erase's cursor cannot order, from a source of another kind, counts as below it.
- A row at or above `source_replay_below` is new, and ingest is unfiltered.
- A rebind at an explicit cursor below an erase's recorded cursor still replays through this filter: the explicit cursor sets where reading starts, never whether the filter applies.

So a replay below an erase's recorded cursor commits no put that erase matched, and loses no row between erases that was never erased.

### Snapshot rows

A cursor orders the stream, but a snapshot reads upstream's current state, whatever position it is read at.
A row an erase removed is still in that state unless upstream erased it too, so a snapshot past an erase's cursor would resurrect it.
Ingest therefore filters a snapshot-phase put against every erase of the lineage chain that removed its entity, by key or by predicate, whatever the erase's cursor, and whether or not a source was bound when it ran.

An erase stops filtering an entity's snapshot rows once ingest takes a stream-phase put of that entity after the erase: upstream wrote the entity again, so the snapshot holds the new write.
That is the one piece of state the rule needs.
When a stream-phase put is ingested for an entity some erase removed, its `AdvanceSource` names the entity and those erases, and the fold keeps them as `source_reinstated`, a map from `(table, iid)` to the erases a stream put superseded.
A snapshot-phase put is dropped when some erase removed its entity and that erase is not in the entity's reinstated set.
The set is exact for the erases the writer has read when it ingests the stream put.
A stream put that meets the cached lineage erasures before they include a new erase records no reinstatement against that erase, so a later snapshot drops the entity: the filter fails closed.
A predicate erase also matches an entity that did not exist when it ran, so a snapshot drops a new upstream entity its predicate matches until a stream put reinstates it; that too fails closed.

Stream-phase rows are filtered only below each erase's recorded cursor, as above.

### An RTDB erase does not erase upstream

An erase removes the rows from RTDB and keeps them from coming back through ingest.
It deletes nothing upstream: the source database or topic still holds the row, and a consumer reading it directly still sees it.
A customer who must erase a subject erases it at the source as well.

## Exactly-once argument

Every committed record carries the cursor it consumed through, and the writer trims each batch to the rows above the folded cursor, so no upstream row commits twice and the fold's cursor equals the upstream position of the last committed batch.
Any writer, after any wake, roll, move or failover, reads that cursor from the fold it opened and seeks upstream to it, so a batch committed before the change is never submitted again, and one not committed is redelivered.
Upstream is acknowledged only below a keeper-acknowledged cursor, so upstream never releases a batch the database could still lose.

## Refusals

- `rtdb/source-cursor-kind`: an ingest cursor of a different kind from the folded one, such as an LSN against a partition map.
- `rtdb/source-credential`: a binding whose credential reference names no key-home entry, or whose entry is not its kind's credential.
- `rtdb/source-behind-upstream`: upstream no longer retains from the folded cursor.
- `rtdb/source-not-owner`: an ingest submitted on a database whose binding names another owner.
- `rtdb/source-not-running`: a batch on a database that runs no source, because none is bound, the binding is another owner's, or a restore rewound it.
- `rtdb/source-rebound`: a batch read under a binding that a later bind replaced.
- `rtdb/source-command`: a source operation in a transaction that carries anything else, or one under a key that is not its own.
- `rtdb/source-kind`: a binding whose kind the node registers no factory for.

## Tests the implementation carries

- An ingest record lands rows and cursor together.
- A redelivered batch overlapping the cursor commits only its rows above it, per partition; a batch wholly below it appends nothing.
- Park mid-batch, then wake: every upstream event appears exactly once.
- Failover with the old writer's `SourceIngest` still running: the old writer commits nothing and the successor resumes from the fold.
- A fork child holds the parent's cursor and runs no source.
- A batch read under a replaced binding is refused, and so is one on a database that runs no source.
- The cursor survives a park, so the successor resumes where the writer stopped.
- A restore below a released upstream position refuses `rtdb/source-behind-upstream`.
- An erased ingested row stays erased after the writer moves and ingest resumes.
- A replay below a key erase's cursor drops the erased row and keeps every other row in the range.
- A replay below a predicate erase's cursor drops the rows the predicate matches and keeps every other row in the range.
- A rebind at an explicit cursor below an erase's recorded cursor drops the erased rows all the same.
- A fresh snapshot after an erase reads the erased row as absent.
- A stream insert of an erased id after the erase reads as present.
- A fresh snapshot after such a stream insert reads the row as present.
- A Kafka binding reset to earliest after an erase reads the erased row as absent until past its bind-time high-water mark.
- The binding in the fold holds a key-home reference and no secret, and a fork child's open never dereferences it.
- The `source/<db>` poll reads only offsets or high-water marks.
- A `source/<db>` poll of a parked database re-arms while upstream is caught up, wakes it once upstream is past the cursor, and arms nothing for a database that runs no source.
- A parked bound database wakes on its `source/<db>` timer and ingests what arrived while it was cold.

## Dependencies

The predicate-erase lane (w5-perase) supplies the predicate form and its evaluator (`ErasePredicate::matches`), which the replay filter uses.
