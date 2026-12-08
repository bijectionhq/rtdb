# Log subsystem

Spec: [log.allium](../../spec/log.allium) · Lean namespace: `RTDB.Log` · Crates: `rtdb-log`.

## Scope and invariants

`rtdb-log` owns ordered database segment operations, witnessed keeper time (`KeeperTime`), sealed frame headers, evidence verification, head feeds, declared loss (`lost_end`), restorable floor publication, and terminal records over the `LogContract` premise.
RTDB's sole write fence is `SeatWriter` over pass C's per-database `WriterEpoch` and `handoff`: at most one writer epoch appends at any order point.
Keeper equivocation withdraws the writer, fences its seat, and durably quarantines the database until resolved through a verified held seal chain or explicit drop.
A ledger database's segment keepers must lie in a failure domain no data database's segment uses; Logkeeper's keeper placement does not yet take the class, so this is owed (`LedgerReplicasApartFromData`).
Under SHARD-v1, every genesis frame (`Created`, `Forked`, `DeclaredLoss`) is sealed at aligned offset 0 so `version == position` at birth, and `logkeeper_contract` types remain confined to the Logkeeper adapter.
