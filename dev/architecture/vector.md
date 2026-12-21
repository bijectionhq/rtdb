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
For a two-row window a single nearer row can certify half recall while an unopened equal-distance row wins second place by ID.
A tied bound therefore keeps the cell open.
The bounded heap keeps at most 128 distances per probe, but all cells and all candidate IIDs can be needed.
`RTDB.Query.sql_vector_prefix` derives prefix equality for any secondary order given the conservative bound and strict witness count.
The bound allows for rounding into the float32 router domain.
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
Actual heap retention, the rounded recall count and physical cell completeness remain correspondence obligations.
A late footprint or cursor charge can shorten the delivered page or refuse it.
Exact rescoring of its returned rows cannot promote that suffix to complete coverage.
Only exhaustion or strict exclusion beyond the closed ceiling supports exact service on that route.
An uncertified continuation refuses.
