# Log subsystem

Spec: [log.allium](../../spec/log.allium) · Lean namespace: `RTDB.Log` · Crates: `rtdb-log`.

## Scope and invariants

`rtdb-log` owns ordered database segment operations, witnessed keeper time (`KeeperTime`), sealed frame headers, evidence verification, head feeds, declared loss (`lost_end`), restorable floor publication, and terminal records over the `LogContract` premise.
RTDB's sole write fence is `SeatWriter` over pass C's per-database `WriterEpoch` and `handoff`: at most one writer epoch appends at any order point.
Keeper equivocation withdraws the writer, fences its seat, and durably quarantines the database until resolved through a verified held seal chain or explicit drop.
The seat pipelines appends (Logkeeper API-v1 §5.4): `Seat::send` claims and sends without waiting, refusing `Busy` while a roll or withdrawal holds the capability or the pipeline is full, and each `Pending` shares the capability until its outcome returns, so a roll or withdrawal waits for every append in flight.
A node samples one append round per acknowledged nonempty Logkeeper send on a seat in its own pool, from just before `Writer::send` to when the caller observes the successful `Pending`, including ordered delivery.
The passive `AppendCapacity` shares a fixed one-minute ring of one-second completion buckets across those seats and ignores zero-duration rounds, refusals and unobserved outcomes.
The configured `pipelineDepth` (Logkeeper's default when unset) divided by the mean round time in the current bucket and 59 preceding buckets, rounded down, estimates how many Logkeeper batches a single writer could acknowledge per second at that depth.
The estimate reflects the observed batch mix and keeper conditions, and can change under a different load or degree of pipeline occupancy.
The node has no estimate once the window contains no acknowledgements.
`SegmentLog::send` splits a batch at the log's limits and sends its groups behind one another; a later group the seat cannot take now is sent by the pending batch after every earlier group returned, through the rolling `Seat::append`, and the batch `holds` the pipeline until then.
A batch's failure is `AppendFailure::Definite` only when nothing of it was sent (an equivocation never is); unknown on any group, or a failure after a group committed, is unknown for the whole batch.
A ledger database's segment keepers must lie in a failure domain no data database's segment uses; Logkeeper's keeper placement does not yet take the class, so this is owed (`LedgerReplicasApartFromData`).
Under SHARD-v1, every genesis frame (`Created`, `Forked`, `DeclaredLoss`) is sealed at aligned offset 0 so `version == position` at birth, and `logkeeper_contract` types remain confined to the Logkeeper adapter.
