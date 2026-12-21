# Vector subsystem

Spec: [vector.allium](../../spec/vector.allium) · Lean namespace: `RTDB.Vector` · Crates: `rtdb-sql-indexes`.

SQL vector DDL requires one stored vector column and refuses `PARTITION BY`.

## Scope and invariants

`rtdb-sql-indexes` claims ascending `ORDER BY cosine_distance(column, probe)` with a literal or parameter probe.
It reads the active declaration and signed sections from the captured home SQL partition, including its retained and transaction-local versions.
The signed SQL projection preserves the original float64 components for the exact SQL scalar and uses scaled float32 components for the shared router.
Only the flat section carries nulls and operands that require scalar evaluation, in a range excluded from training and calibration.
The scan resolves visibility and evaluates the SQL expressions before the final order, offset and fetch.

An unfiltered current point read with a literal offset plus fetch of at most 128 can use an active router with calibration measured at its activation cut.
Choose the latest active router in scope at the captured version before consulting calibration.
An uncalibrated replacement falls back to flat SQL scoring.
Calibration supplies a minimum probe budget.
SQL returns no approximation marker, so `CalibratedProbe::collect` requires the entire offset plus fetch strictly below the next unopened bound after the small-population floor.
Only distinct IIDs from the net positive, unmasked point selection contribute.
`ScanCursor::open` supplies the intersection of partition ownership and the worker slice after normalization.
A late point restriction, scan predicate or join pushdown selects the flat path even if the original claim carried a limit.
For a worker owning IIDs 2 through 4, a closer IID 1 cannot pay for skipping the cell containing IID 2.
`OrderedCandidates::insert` reports a new IID only after admission succeeds.
Repeated nominations can improve the key without increasing the count.
`firstStrict` walks visited postings in insertion order from the previously nominated IIDs.
`first_strict_source` derives uniqueness and provenance before applying the slice and counting witnesses.
For distances 0.4 then 0.1 at bound 0.4 the later improvement cannot pay for stopping, while the reverse order supplies one witness.
An invalid next cosine bound yields zero strict witnesses.
Keeping the entire visited nomination stream preserves the 64-IID resolution windows and the input ordinal of tied occurrences.
The small-population floor still measures the visited population.
`RTDB.Query.scoped_probe_page` uses both directions of leaf membership and counts distinct in-scope witnesses against residual occurrences before projecting the page.
`current_probe_frontier` uses the sorted current suffix, so a schedule beginning at seven with a later bound of one cannot justify a cutoff at five.
A missing leaf breaks the permutation premise even if every returned score is exact.
For a two-row window a single nearer row can certify half recall while an unopened equal-distance row wins second place by ID.
A tied bound therefore keeps the cell open.
The bounded heap keeps at most 128 distances per probe, but all cells and all candidate IIDs can be needed.
`RTDB.Query.sql_vector_prefix` derives prefix equality for any secondary order given the conservative bound and strict witness count.
The bound allows for rounding into the float32 router domain.
`Node::route` sends equality left.
At a split with direction (2, 0) and boundary −2, both (−1, 0) and (−1, 1.4e−8) can normalize to a first component of −1 in binary64.
The latter is closer to (0, 1) than the axis distance less 1e−8.
`split_distance` enlarges squared transverse components before taking the square root and leaves the inherited bound alone for a nonnormal squared norm.
The numeric error allowance remains trusted.
Changing cell order leaves measured trial ranks tied to the old order.
Those ranks set a minimum probe count only.
SQL independently requires `FirstPageRecall::certifies` against the current adjusted frontier and typed reads require the current charged window or exact exclusion, unless traversal exhausts.
Other reads use the flat signed section, including recall one, historical ranges, filters, probes outside the declared vector width, and populations with null or residual versions.
Signed section repair uses the pinned retained history.
An admission or repair failure is reported by the signed read.

## Typed ranking evidence

`vector_page` excludes future activations and other table generations, projections and places.
Exact mode and recall one rank the flat population.
`score_vector_candidates` joins each admitted posting to a hydrated version and valid slice before `VectorRanking::add` evaluates the predicate and `CosineProbe::distance`.
An absent column, wrong width or zero divisor yields no typed score.
SQL instead retains exceptional operands for scalar null or refusal semantics.
A closed ceiling precedes the ascending window, with ties by ID, place, valid start, version and ordinal.
`RTDB.Query.signed_vector_page` relates the signed fold and staged replacement to that window given the row scorer and origin coordinates.
Floating-point arithmetic, the router bound and correspondence of decoded sections to complete histories remain trusted.
An approximate typed probe can leave a suffix unopened after certifying the requested fraction.
`vector_ann_answer` and `finish_calibrated_bounded` both consult `VectorRanking::certifies_page` on the retained heap.
A closer score before the cursor or evicted by the byte limit cannot justify stopping.
With fewer than the required hits, probing continues even if a filtered or rebuilt source supplied many postings.
The decision uses constant additional space and inspects at most the page limit per eligible cell.
`RTDB.Query.retained_vector_prefix` derives the requested prefix from the charged window, ordered pending cells, their local bounds and coverage of unseen occurrences.
The model orders qualifying occurrences before applying charges.
`ProbeLeaves.covers` derives leaf membership and inherited bounds by splitting qualifying occurrences at each comparison.
`routed_vector_prefix` uses that traversal, a permutation into visited and pending cells, and successful joins for visited occurrences.
`recall_hits` computes the ceiling from the significand and binary scale for calibration and serving.
At limit ten binary64 0.1 requires two hits while its predecessor requires one.
`recall_hits_iff` relates the integer quotient to the requested fraction.
A missing point group refuses through `require_point_groups`, while a complete empty history or a different version or valid slice contributes no hit.
Actual heap retention, bit decoding, projection completeness, section repair and physical join correspondence remain obligations.
A late footprint or cursor charge can shorten the delivered page or refuse it.
Exact rescoring of its returned rows cannot promote that suffix to complete coverage.
Only exhaustion or strict exclusion beyond the closed ceiling supports exact service on that route (`routed_vector_exact`).
For multiple places, zero-bound splits separate the places before their own tests.
Staged and flat contributions are already visited.
The runtime selects the learned route only without an incoming cursor.
A continuation goes through flat planning and still has to pass generation and position validation.
An uncertified continuation refuses.
