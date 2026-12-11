# Search subsystem

Spec: [search.allium](../../spec/search.allium) · Lean namespace: `RTDB.Search` · Crates: `rtdb-text`, `rtdb-search`.

## Scope and invariants

`rtdb-text` owns analyzers, MATCH queries, BM25 scoring and its window bound, and the typed corpus epoch and rank-stability box.
`rtdb-search` owns SQL search claims and the row-local match and term functions.
A SQL claim takes the active declaration and signed document and term sections from the admitted capture.
An exact conjunction or phrase nominates versions through term intersection, and the SQL residual checks the full grammar on resolved rows.
Other bound search expressions nominate candidates from the signed document section for exact SQL evaluation.
Statement admission binds `SEARCH_SCORE(column, probe[, analyzer])` to an active search declaration for its stored column and analyzer.
The probe is a literal or bound text parameter.
SQL expression evaluation and ordered claims both use that statement's BM25 scorer.
Document sections also nominate rows whose score is zero or null so that the ordinary SQL sort retains them.
SQL and typed ranking establish corpus statistics before residual predicates and use only versions admitted by the read scope.
A current committed SQL read uses the sum of its admitted label epochs under one 64-partition budget across the selected owners, as typed reads do.
Historical and valid-time selections, inspected reads, overlays, unavailable epochs and patterns on placed tables use exact signed corpus statistics from the same pinned owners.
Apply and replay publish text epochs from signed changes under the locality and label of each source version, for staged and active SQL projections.
SQL publishes a partition's future valid-time boundaries in its authenticated deadline timeline.
New SQL checkpoints preserve the numeric contribution of each exact source version under its own label and locality.
When an admitted boundary is due, reconciliation replaces the live numeric images of just the due labels and folds the signed difference with the remaining labels' ordinary changes.
The single owner records SQL numeric seeds and signed source changes in the ordered write section.
Replay consumes the recorded transitions at their named projections and places even if a newer mask hides the before-images.
Whole-place adoption routes those edits by the SQL table's canonical placement.
When the statement clock reaches an admitted boundary, exact statistics serve that read until the next table write rebuilds the affected partition.
A source-backed SQL erase subtracts its exact contributions from the retained samples and the live image at the ordered cut.
Home and `_id`-placed tables resolve the affected statistics from the declared locality.
Other placements resolve them by the exact row identity in the numeric source directory.
Replay with complete numeric checkpoints skips history reads used only to locate aggregate-only checkpoints.
Aggregate-only checkpoints still fall back to the masked signed corpus.
An unsharded lineage-mask entry carries its exact source corrections beside the reflected ancestor positions and census.
Replay applies those corrections to the current row cut and its retained samples independently of later payload masks.
A placed lineage-mask record identifies the issuer of each subject via its reflected prefix list.
Both preparation and replay match an inherited exact mark only within the issuer's common prefix, and compare divergent tied whole-subject marks at the applying version.
Only checkpoints without complete source histories are retired by a mask carrying corrections.
The cursor's text statistics footprint records whether all corpus statistics were exact and whether the partition limit caused the fallback.
A published corpus combines independent document and length axes with frequent-term epochs and exact rare-term posting counts.
Changing the corpus can therefore change scores and ordering even when a query's filter returns the same documents.
Dropping the matching search declaration removes the binding for `SEARCH_SCORE`.
Shared section repair replaces missing or damaged file sections inside the capture.
The read reports memory admission failure as a typed anomaly.
Historical and current SQL queries share the signed projection regardless of the declaration's `history` option.
