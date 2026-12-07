# Writer subsystem

Spec: [writer.allium](../../spec/writer.allium) · Lean namespace: `RTDB.Writer` · Crates: `rtdb-writer`, `rtdb-tx`, `rtdb-resolve`.

## Scope and invariants

`rtdb-writer` sequences, applies, stages, flushes, and publishes database writes under bounded memory and derivation-work capacity.
`rtdb-tx` owns transaction admission, `decide_kernel`, the resolution port, keeper-witnessed time assignment, retry receipts, and replay; `rtdb-resolve` evaluates SQL and document writes against the captured read view and returns `Resolution = Accepted { writes } | Refused(Refusal)` so a refused resolution structurally carries no writes.

## Fencing, staging, and shards

RTDB has no Store-writer fence; the writer reacts to `log`'s segment `Fenced` refusal by tearing down and re-waking rather than rolling in place.
Staged rows preserve IID multiset order until flushed by byte or age threshold into L0 tries.
Assigned commit times are strictly monotonic, at least `witnessed_hi`, and never before any issued census `as_of` read fence.
Under SHARD-v1, shard writers run behind a routing pipeline gated by home's global-record gate and current `(shard, epoch)`, handing back to aligned stream 0 on park.
