# Search subsystem

Spec: [search.allium](../../spec/search.allium) · Lean namespace: `RTDB.Search` · Crates: `rtdb-text`, `rtdb-lang`, `rtdb-sql-indexes`.

## Scope and invariants

`rtdb-text` owns analyzers, MATCH queries, BM25 scoring and length encoding, and the typed corpus epoch and rank-stability box.
`rtdb-sql-indexes` owns SQL search claims.
`rtdb-lang` defines the row-local search functions using the shared analyzer, query grammar and stored-length encoding from `rtdb-text`.
A SQL claim takes the active declaration and signed document and term sections from the admitted capture.
An exact conjunction or phrase nominates versions through term intersection, and the SQL residual checks the full grammar on resolved rows.
`Query::posting_requirements` uses the largest count in any one phrase, with a floor of one.
For `"fox fox dog" "fox dog"`, two occurrences of fox suffice because the phrases can overlap.
The same counts admit `dog fox fox` for residual evaluation.
Other bound search expressions nominate candidates from the signed document section for exact SQL evaluation.
A phrase such as `"fox dog"` nominates both token orders, so a correction to `dog fox` must still shadow the old match.
The reader intersects on the full source version before deduplicating IIDs.
The primary scan resolves the complete history of those IIDs and evaluates the scalar at the same pin.
A missing reader leaves normal access selection available.
A claim with a stale declaration refuses, and a damaged run discards the file's entire partial result before repair.
Cancellation observed on return from capture also refuses an empty read.
Computing the floors takes at most 64 passes over 64 analyzed operands.
For P visited term postings and V distinct versions of the first term, the intersection costs O(P log(V + 1)) comparisons and O(V) counters, plus the distinct IID set and pinned sections.
The document fallback can visit the whole admitted corpus.
`RTDB.Read.Sections.Posting.phrase_domain` relates the signed point projection to `VisibleWindow.show_` on analyzed token sequences.
It depends on the admitted history, ordering, source mask and analyzer agreement.
It does not establish physical inventory completeness, full window traversal or BM25 arithmetic.

Statement admission binds `SEARCH_SCORE(column, probe[, analyzer])` to an active search declaration for its stored column and analyzer.
The probe is a literal or bound text parameter.
SQL expression evaluation and ordered claims both use that statement's BM25 scorer.
`Projection::derive` records raw counts, and `IndexRead::entries_bitemporal` nets the masked signs by source and key across surviving valid slices.
For a pattern-free scorer, `SearchReader::read` applies `stored_length` and adds the identical term contributions in query order.
The passive per-version accumulator retains the last query offset, frequency and stored length alongside the sum.
Term-major traversal makes a repeated offset distinguishable without a set per version.
A second copy of the same posting adds nothing, while the two fox tokens in one posting still supply frequency two.
Mismatched counts for that offset or mismatched stored lengths across offsets refuse the read.
Document lookup leaves the score available for every surviving piece.
Using raw length 41 instead of encoded length 40 can underestimate the scalar even with rounding padding.
Pattern scoring falls back to document candidates because expansions can share a concrete token.
`OrderedCandidates` retains the most competitive key per IID before any cutoff.
For V scored versions and I candidate IIDs the two maps need O(V + I) entries, charged before insertion.
A missing or stale projection cannot certify an empty suffix.
The ordered partition head retains its window bound while it has undelivered batches, then exposes the buffered next entry.
`resolve_window` accumulates a private window until exhaustion, so a late failure drops the whole partial read.
`OrderedPartitionHead::remaining` reads the bound from that pending window or directly from the buffered nomination.
A queued nine can beat a delivered eight even when the next window starts at seven.
The 64-IID limit bounds distinct nominations per window, with potentially many resolved batches and repeated visible pieces.
The reader needs all those batch reservations through resolution and can refuse before returning any row.
Both heap and sorted run call `batches::cutoff_precedes` on occurrence offset plus fetch, counting only resolved residual matches.
For a parallel batch, `TopKHeap::push_batch` cuts each worker at that same width under the full SQL key followed by original input position.
A worker can reject against the previous full heap when its worst row already beats the candidate.
Equal inline keys alone suffice for that rejection only on a single exact key because every prior batch precedes this one.
Within the batch, heap slots may arrive in any order, so even exact ties compare original positions.
`RTDB.Query.worker_page_with_cutoff` combines this threshold with `worker_page` and `local_prefix_merge`.
A union of worker prefixes suffices for the page only with occurrence coverage, including repeated IIDs and equal projected values.
Two postings for one nomination cannot buy two slots before resolution.
An absent worker range cannot stand for an empty range.
Soft fallback replays the original batch and errors abort the sort.
These are scoped in-process workers and imply no distributed placement or remote completeness protocol.
A strictly earlier primary key wins even with a non-IID secondary order.
For example, at cutoff score eight an unread seven cannot enter, but an unread eight with a smaller ascending secondary key can.
Only the sole same-direction IID tail can use the bound IID to settle equality.
A projection, rename or extension may introduce a binary alias named `_iid`.
`BatchProject` and `BatchExpressions` forward only the primary bound because the name and width cannot establish source identity.
A parallel `BatchFilter` with queued output withholds even the primary bound.
An input frontier of seven can coexist with a queued nine that still beats the delivered eight.
Missing or nonfinite numeric evidence leaves the exact scan running.
A stopped SQL prefix supplies no evidence that the next page is empty.
Retry from the last received position requires the same admitted cut, order and scoring inputs.
A fresh SQL OFFSET query can see new statistics.
`RTDB.Query.signed_text_prefix` bounds each pending IID by its maximum on signed pieces and applies `strict_occurrence_prefix` to the sorted residual occurrences.
The vector specialization uses the opposite inequality.
The text model keeps an IID pending until every selected occurrence has reached the sort, and covers strict primary wins.
Pending batches require a conservative window bound until the last batch leaves the head.
The IID tie decision has its separate `RankCutoff.rowBefore` model.
`Posting.text_score_inputs` derives the numeric inputs at a point for the same encoding and scorer.
`RTDB.Query.phrase_page` preserves the admitted corpus, residual sequence and charged page across nomination, including duplicate slots and refusal.
These results leave tokenizer correspondence, floating-point implementation and complete physical capture external.
Document sections also nominate rows whose score is zero or null so that the ordinary SQL sort retains them.
SQL and typed ranking establish corpus statistics before residual predicates and use only versions admitted by the read scope.
A typed predicate with a `Filter::live_at(t)` conjunct also judges the lifetime of the whole corpus at `t` when `t` is after the cut (`Predicate::live_instant`), so an expired document that no sweep has removed yet changes no score.
The read's `DerivedFootprint` keeps that instant, and the judge ignores the withdrawal or expiry of an entry that had expired by then.
A current committed SQL read with full row access can use the sum of its label epochs under one 64-partition budget across the selected owners, as typed reads do.
Label-restricted scoring uses exact signed corpus statistics from the same retained capture, so hidden writes cannot switch the source of the scorer's inputs.
Historical and valid-time selections, inspected reads, overlays and unavailable epochs also use the exact corpus.
Restricted scoring refuses with `Unsupported(row-visibility)` when exact coverage or its corpus admission budget is unavailable.
Apply and replay publish text epochs from signed changes under the locality and label of each source version, for staged and active SQL projections.
SQL publishes a partition's future valid-time boundaries in its authenticated deadline timeline.
New SQL checkpoints preserve the numeric contribution of each exact source version under its own label and locality.
When an admitted boundary is due, reconciliation replaces the live numeric images of just the due labels and folds the signed difference with the remaining labels' ordinary changes.
The single owner records SQL numeric seeds and signed source changes in the ordered write section.
Replay consumes the recorded transitions at their named projections and places even if a newer mask hides the before-images.
Whole-place adoption routes those edits by the SQL table's canonical placement.
When the statement clock reaches an admitted boundary, exact statistics serve that read until the next table write rebuilds the affected partition.
A source-backed SQL erase subtracts its exact contributions from the retained samples and the live image at the ordered cut.
Home and tables declaring logical placement over `_id` resolve the affected statistics from that declaration.
Other placements resolve them by the exact row identity in the numeric source directory.
Replay with complete numeric checkpoints skips history reads used only to locate aggregate-only checkpoints.
Aggregate-only checkpoints still fall back to the masked signed corpus.
An unsharded lineage-mask entry carries its exact source corrections beside the reflected ancestor positions and census.
Replay applies those corrections to the current row cut and its retained samples independently of later payload masks.
Both preparation and replay match an inherited exact mark only within the issuer's common prefix, and compare divergent tied whole-subject marks at the applying version.
Only checkpoints without complete source histories are retired by a mask carrying corrections.
The inverse document frequency takes its logarithm from the pinned `libm` crate, since platforms differ in the last bit and cursors and guards compare scores exactly.
The cursor's text statistics footprint records whether all corpus statistics were exact and whether the partition limit caused the fallback.
A published corpus combines independent document and length axes with frequent-term epochs and exact rare-term posting counts.
Changing the corpus can therefore change scores and ordering even when a query's filter returns the same documents.
Dropping the matching search declaration removes the binding for `SEARCH_SCORE`.
Shared section repair replaces missing or damaged file sections inside the capture.
The read reports memory admission failure as a typed anomaly.
Historical and current SQL queries share the signed projection regardless of the declaration's `history` option.
