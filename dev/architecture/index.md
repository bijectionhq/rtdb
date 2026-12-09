# Index subsystem

Spec: [index.allium](../../spec/index.allium) · Lean namespace: `RTDB.Index` · Crates: `rtdb-fold-core` (`index`), `rtdb-format` (`index_key`).

## Scope and invariants

One index model serves ordered, text, spatial and vector indexes, for the typed store and SQL alike (wave 46 I1; round 27 converged 1, 3 and tie-break E1).
Each index is a place-partitioned derived ordered structure whose entries are a deterministic function of one row version.
The four kinds differ only in key, payload, group bound and residual check.

- A `Projection` carries an index's full identity: its `Kind` (columns, analyzer, dimensions), its filter fields, its partition fields and its summed columns.
  `Projection::identity` digests it; a vector read's recall is a default outside the identity.
- `Projection::derive` maps one `RowImage` (place, id, `VersionId`, fields) to its entries.
  An entry's key is the ordered place, the partition values, the kind's key and the ordered id (`rtdb_format::index_key`); its payload carries the filter fields' ordered values and the kind's residual input.
  - Ordered: the indexed values.
  - Text: one document entry carrying the token count, and one term entry per distinct token carrying its frequency.
  - Spatial: the leaf cell of the point, with the exact point as residual input.
  - Vector: the router generation and cell path (`VectorRouting`), with a data-independent one-bit code as payload; exact distances are re-scored from the row.
  A `VersionId` is the version's iid, system time and ordinal, so an erase names the entries it hides exactly as it names the rows.
- `Projection::delta` signs a commit's entries: it retracts the entries of the version a write supersedes or deletes and asserts those of the version it puts.
  Each `SignedEntry` names its version and the commit position that wrote it, so entries are version-exact at every retained cut.
- `Section` holds sorted signed entries: the head section the writer builds at apply, or one segment's section.
  `Section::encode` and `Section::decode` are the stored form of a segment's section; damaged bytes refuse `rtdb.index/corrupt-section`.
  `Section::merge` nets an assertion and its retraction only when both lie at or below the oldest readable cut.
- `IndexRead` reads every section at one cut under the `EraseMask`.
  `scan` returns the keys whose counted signs net to one assertion.
  `summary` adds signed contributions, so row counts, integer sums, a text index's document count and total length, and a term's document frequency are exact additive summaries at any cut, with no correction at read time and no counter row.
- `Generations` holds an index's activated generations and at most one staged one (round 27 E4, I5).
  `activate` refuses while the staged generation's backfill does not cover every retained segment, so a committed schema never names an uncovered index, and `active_at` gives a read exactly one generation.
- `IndexSurface` names the purge surfaces of an index (I8): segment sections, head sections, and for vectors the router generations.

Derived entries are never logged.
The writer derives them at apply from the row it writes and the before-image it already holds; followers, recovery and shard moves re-derive the head section from the log tail, so they stay a pure function of logged state.

## Status

The model is landed in `rtdb-fold-core::index`.
The head section at apply, segment sections, compaction netting, staged defines, erasure rewrites and the cutover of the typed ordered indexes and the SQL side-index plug-ins onto this model follow the stages in the lane plan (`status/ix-model.md`).
Until each lands, the typed store keeps its logged `table$ix$name` tables and the SQL side indexes keep their per-owner records; neither is a second model once its stage lands.
