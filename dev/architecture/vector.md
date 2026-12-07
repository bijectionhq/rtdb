# Vector subsystem

Spec: [vector.allium](../../spec/vector.allium) · Lean namespace: `RTDB.Vector` · Crates: `rtdb-vector`.

## Scope and invariants

`rtdb-vector` implements opt-in IVF approximate nearest-neighbour search over float32 vector columns, training deterministic per-partition spherical k-means clusters per live current trie with authenticated 64-byte-aligned Arrow IPC streams and directory digests.
Exact distances use `COSINE_DISTANCE_F32` with binary64 accumulation in component order and total tie-breaking by complete typed entity sort key.
`RankedIvfQuery` selects the declared generation at the captured cut, resolves candidates at that cut, applies filters before the requested-limit window, returns at most `limit` rows in ascending cosine distance order, and reports `executed_generation`, `candidate_count`, and approximation status.
Missing, corrupt, or over-budget generations fall back to exact scan; visibility is always decided by cut resolution.
