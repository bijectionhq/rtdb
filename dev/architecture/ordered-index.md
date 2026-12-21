# Ordered-index subsystem

Spec: [ordered-index.allium](../../spec/ordered-index.allium) · Lean namespace: `RTDB.OrderedIndex` · Crates: `rtdb-sql-indexes`.

## Scope and invariants

The ordered stream keeps the earliest bound in the requested direction across all visible versions of each IID.

The SQL ordered reader seeks the signed bitemporal sections of an active declaration at the admitted capture.
Each key uses `rtdb-format::ordered_index_key::KeyCodec`, and the section reader nets writes, retractions and transaction-local overlays under the captured erasure mask.
The pinned file's section key identifies the table incarnation and projection.
The shared read validates the section format and stored digest, applies the file's fork cap, and reconstructs a missing or damaged section from that file's retained history.
Readers emit `ClaimShape::Narrow` IID sets or `ClaimShape::Ordered` `(Iid, OrderBound)` streams for `BoundMerge` and `SortLimit`, with rank-cutoff stopping over `OrderBound` and `(order key, iid)` in `rtdb-query-operators::sort` and `rtdb-value::order`.

## Boundaries

`rtdb-sql-indexes` holds no object store, file system or async runtime, and depends on neither `rtdb-store` nor `tokio`; both edges are forbidden edges in [README.md](README.md#forbidden-edges).
The read uses the shared `rtdb-fold-persisted::index` port over the captured partition and its residency buffer pool.
Cancellation arrives as the `tokio-util` token of the captured read.

## Ascending integer point reads

`RTDB.Recovery.OrderedIndex.signed_count_exact` specializes `Read.Sections.Posting.output_candidates` to the valid spans produced by `edits`.
The two complementary sets of writing events can put the assertion and retraction in different files.
At a single valid and system point the surviving count for each integer value and IID is zero or one.
`signed_indexed_mem` relates that count to returned rows after predicate, permission and full cursor comparison.
`indexed_eq_scan` compares ordering before residual selection with sorting the survivors of literal operation replay.
The enumeration may repeat IIDs.
`captured_empty` derives it from the supplied event log so an absent IID needs no independent completeness premise.
A supplied subdomain alone cannot establish absence outside it.

The Rust path is `index::sql::write_entries` through `IndexRead::entries_bitemporal`, `ordered_answer`, `OrderedCandidates::finish` and `Direction::compare_row`.
An ascending equal-value tie uses ascending IID order.
`indexed_resume` uses that full position and `resumed_after_writes` keeps the original IID domain, system point, valid point and admission.
Moving to the head can repeat a delivered IID and introduce a newly inserted tie.
Later erasure, revoked authority or loss of the pin requires a separate admission decision.
A row predicate returning false models filtering within an admitted read, never a request refusal.

This source argument starts at ordered captured events with well-formed intervals.
Physical file coverage, clock and expiry selection, mask and permission provenance, byte encoding, cursor authentication and Rust correspondence remain separate obligations.
History windows with multiple versions per IID still require earliest-bound nomination followed by exact resolution.
