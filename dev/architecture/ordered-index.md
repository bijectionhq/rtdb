# Ordered-index subsystem

Spec: [ordered-index.allium](../../spec/ordered-index.allium) · Lean namespace: `RTDB.OrderedIndex` · Crates: `rtdb-ordered-index`.

## Scope and invariants

The SQL ordered reader seeks the signed bitemporal sections of an active declaration at the admitted capture.
Each key uses `rtdb-format::ordered_index_key::KeyCodec`, and the section reader nets writes, retractions and transaction-local overlays under the captured erasure mask.
The pinned file's section key identifies the table incarnation and projection.
The shared read validates the section format and stored digest, applies the file's fork cap, and reconstructs a missing or damaged section from that file's retained history.
Readers emit `ClaimShape::Narrow` IID sets or `ClaimShape::Ordered` `(Iid, OrderBound)` streams for `BoundMerge` and `SortLimit`, with rank-cutoff stopping over `OrderBound` and `(order key, iid)` in `rtdb-query-operators::sort` and `rtdb-value::order`.

## Boundaries

`rtdb-ordered-index` holds no object store, file system or async runtime, and depends on neither `rtdb-store` nor `tokio`; both edges are forbidden edges in [README.md](README.md#forbidden-edges).
The read uses the shared `rtdb-fold-persisted::index` port over the captured partition and its residency buffer pool.
The legacy Format 16 builder remains registered pending removal of the derived jobs.
Cancellation arrives as the `tokio-util` token the host's build and read ports already carry; the crate never awaits a runtime primitive.
