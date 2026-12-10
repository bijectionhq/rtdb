# Compaction subsystem

Spec: [compaction.allium](../../spec/compaction.allium) · Lean namespace: `RTDB.Reclaim.Compaction` · Crates: `rtdb-maintenance`.

## Scope and invariants

`rtdb-maintenance` selects jobs via `available_jobs` in priority order: erasure rewrites first, then cap rewrites of indexed tables, standard L0/L1/Ln compactions, horizon rewrites, and remaining cap rewrites.
A single-stream database's explicit floor raise offers a complete-table horizon rewrite even if ordinary compaction would leave one or more live files untouched.
The pruning publication consumes every live file while the table has no unflushed writes and uses the existing answer-preserving horizon merge.
The catalog persists the resulting per-table horizon in its root and stops offering that rewrite once the horizon covers the raise.
Collection still has to settle the superseded copies and the log.
Ordinary compaction never picks an input admitted before the table's latest erase; erasure rewrites apply recorded erase masks and witness the latest erase.
Horizon rewrites drop only versions fully superseded at or before the safe horizon (never past live pins or history floor) and retain erase markers until all older inputs are rewritten.
Row removal settles deadlines before history collection, which reclaims superseded versions and preserves the settled head's deadline roots.

## Layout and representation independence

Stage 1 merges input pages by ascending IID and descending system time with bitemporal resolution under bounded memory and sealed disk spill; Stage 2 normalises page sizes (~1024 rows) and writes data before metadata.
Historical outputs (`r<date>`) store run-end encoded `_iid` and computed `_recency` bounds with optional recency cells (6 h / 24 h ladder); current outputs (`rc`) store plain 16-byte `_iid` without `_recency`.
Every output preserves query answers at all admitted bases (`CompactionPreservesAnswers`).
