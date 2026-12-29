# Spatial subsystem

Spec: [spatial.allium](../../spec/spatial.allium) · Lean namespace: `RTDB.Spatial` · Crates: `rtdb-geometry`, `rtdb-sql-indexes`, `rtdb-index`, `rtdb-read`, `rtdb-query`.

SQL spatial declarations require one stored geometry column and accept up to sixteen distinct stored partition columns.
Reserved system columns are refused in both roles.

## Scope and invariants

Datum’s `bijection-geometry` owns the geometry kernel, coordinate spaces, exact and prepared predicates, WGS84 measures and bounded spatial covering keys.
`rtdb-geometry` translates its failures into RTDB anomalies and preserves refusals from RTDB’s reference accounting.
Datum reads the tagged WKB written by `rtdb-storage-encoding` (tag 0 geometry, tag 1 observed point, tag 2 observed point with accuracy in metres).
The same kernel owns the spatial operation grammar, typed operand evaluation, raster declarations and the portable JSON bindings.
Native value and WKB inputs share admission through borrowed views.
Cube-face cell covers supply both index keys and geometry generator covers.
`rtdb-sql-indexes` claims a `spatial_match(column, region, operation[, radius])` conjunct whose operands are literals or bound parameters as a narrow access.
The same path handles positive conjuncts using `ST_Intersects`, `ST_Contains`, `ST_Within`, `ST_Covers`, `ST_CoveredBy`, `ST_Touches`, `ST_Crosses`, `ST_Overlaps`, `ST_Equals` and `ST_DWithin`.
A stored right operand reverses containment or coverage for the cover while SQL evaluates the original call.
Every narrowing SQL spatial claim with a usable cover seeks its half-open posting ranges and the residual prefix at each owned place.
The section fetch for the home place spans the envelope of those ranges, while the posting iterator skips the gaps.
The catalog's `partition_columns` populate `Projection.filters` in declaration order.
Both covering and residual postings carry their SQL atoms before the expiry trailer.
The key holds the place, the covering marker and cell or the residual marker, then the IID, version and valid slice.
The projection identity hashes filters and key partitions separately, so a change of layout changes the identity.
`append_cover_ranges` adds shape descendants and all coarser singleton keys directly to the point ranges before one sort and merge.
`RTDB.Query.spatial_merge_seek` derives separation and closed membership for the nonempty sorted input, including a singleton adjacent to the previous end.
Without its ancestor singleton, a small query inside a coarse indexed shape can miss the only posting.
An empty interval list still seeks residuals.
The SQL reader takes signed postings from the active declaration at the admitted capture.
For each declared field the claim can carry one necessary equality or positive `IN` conjunct with literal or parameter operands.
A short SQL `IN` list becomes an `OR` of equalities, so every branch must constrain the same field.
The reader binds parameters once per partition and checks any subset of declared fields before IID admission.
Null equality cannot pass.
Different comparison families, unordered values and floating bounds such as signed zero leave the decision to SQL.
`Candidates::insert_if` tests the posting only for an in-scope IID that has yet to qualify.
`RTDB.Query.spatial_insert_iff` characterizes the successful set by existence of an in-scope hit, so a miss followed by a hit differs from two misses.
A hit followed by a repeat pays once and still resolves every occurrence of the IID.
A null location contributes no posting, and a non-null location without a derivable cover contributes a residual posting subject to the same filters.
The reader visits the whole place only when the operation has no usable cover or preparation fails.
The SQL evaluator rechecks every predicate, including the exact `spatial_match`, on the resolved rows at the same cut.
The transaction resolver and the reads of a read-write transaction plan with `SideIndexes::for_decisions`, which holds no spatial reader, so each spatial condition there tests every row.
That a cover holds every cell of its area rests on rounding bounds that are not proved, and an `ERASE` that trusted the postings would leave an area that they miss.
`nominate` applies the same inclusive IID confinement as resolution to both cover and residual postings.
A miss followed by a seam hit must still nominate the IID, while two hits need only one lookup.
`RTDB.Query.scoped_posting_projection` preserves repeated resolved rows under reordered nominations and non-injective projection given in-scope coverage.
Success requires every planned read slot, including when the residual rejects every row.
The scan still visits the posting ranges, with at most one candidate set entry per in-scope IID.
Signed sections use the shared file repair and erasure path.

### SQL distance ordering and geometry values

`ST_Distance` and two-argument `spatial_distance` measure either operand order on WGS84.
A literal limit and an ascending first distance key with nulls last permit an ordered claim for a literal or bound target.
A fixed probe may wrap a raw WKB literal or parameter in `ST_GeomFromWKB`.
The claim records this distinction and the reader returns to the primary scan when it cannot admit the probe.
A filter clears the posting count cutoff.
A positive `ST_DWithin` or `within_distance` on the same column and probe caps the stream at the closed radius and eliminates the primary null suffix.
Other bounded regions on the column take precedence over unbounded distance ordering.
A point lookup takes precedence at planning and after parameter binding.
The reader holds the captured sections and seeks fresh class and cell intervals in expanding rings, starting at 100 metres and growing fourfold.
The first ring includes residual postings and every ring tests inline filters before admitting a distinct IID.
The preceding closed radius bounds the next nominations, with IID ordering within a ring.
Exhausting the cover budget or reaching the global distance bound drains all remaining keys, including empties.
For uncapped reads the executor filters indexed windows to present occurrences and merges a lazy null-only primary scan, so historical occurrences of one IID stay disjoint.
The final SQL sort evaluates exact distances, ties, offset and fetch.

`ST_Area` measures square metres, while `ST_Length` and `ST_Perimeter` measure linear support and polygon boundaries in metres.
All three share the null-on-empty distance rule.
`ST_Disjoint` tests the complement of intersection and has no narrowing cover.
`ST_Centroid` computes the centre of the highest-dimensional support.
`ST_Envelope` uses circular longitude bounds and great elliptic latitude extrema, and is `ST_Extent` of one member.
Both take their bounds from `extent::State` and their areas from `BoxRegion::cover` in the geometry crate.
Its area edges cover the box even where arcs bend toward a pole.
A band has no artificial meridian edge, and the whole Earth uses two hemispheres in a geometry collection.
`ST_GeomFromWKB` admits ISO WKB as WGS84 XY and `ST_AsWKB` returns canonical bytes, dropping observation metadata.

`SpatialImage::Tagged` posts a dedicated empty key, unlike null, which has no SQL posting.
The exact topology owner `relation::empty_pair` accepts two empty geometries for equality.
For an empty region `Predicate::cover` asks the prepared topology evaluator whether the empty singleton can match.
Equality seeks that singleton and all residuals.
The other narrowing topology operations seek only residuals.
At a line endpoint the same closed cover nominates both `covered_by` and `within`, but only the former accepts the endpoint.
Disjoint uses the whole place.
For WGS84 longitude then latitude, the geometry kernel supplies closed cell contact, seam and pole equivalence, bounded distance slack and ancestor coverage.
A shared reach requires one traversal even when eight accuracy prefixes name distinct postings.
The uncertainty predicate retains separate traversals when accuracy changes the reach.
`RTDB.Query.spatial_nomination` combines class-local interval membership, the singleton and residual fallback with signed visibility and `SearchVisibility.Covers`.
The external geometric implication and byte encoding remain outside that proof.

## Typed spatial seeks

A typed spatial declaration indexes one `Point` or `Geometry` column; each posting key holds the place, a leaf cell and the row id, and its payload starts with the ordered values of any declared `filter_fields` (matching text and vector indexes).
A point's posting is keyed by its leaf and its payload carries the point after any filter values.

A `Geometry` column stores one WGS84 XY geometry of any kind as canonical WKB (`Value::Geometry`, `ColumnType::Geometry`).
`model::canonical_geometry` admits a value only if it decodes under the large admission tier and re-encodes to the same bytes, so rings, holes and coordinates are checked by the shared admission kernel and nothing is repaired.
A point geometry posts as a point and an empty geometry posts nothing.
Any other shape posts one entry per cell of `shape_cover`, the bounded cover of the cells meeting it (at most 32), keyed by the cell's first leaf; every payload carries the shape mark and the whole cover (`Posted::Shape`).
A cover past the work bound posts the six faces.
Update, delete and erase need nothing more: the projection derives every posting from the version, and the signed section retracts all of them with it.
`bijection-geometry` decides both the cover and the exact predicate, so a typed read and a SQL `spatial_match` give one answer for one region.

| Area | Holds | Hit score | Order |
| --- | --- | --- | --- |
| `Within` | Any contact with a closed longitude and latitude box | 0 | Leaf cell |
| `CoveredByBox` | Every stored position lies in the closed box | 0 | Leaf cell |
| `Intersects` | The requested relation to a WGS84 XY geometry, or a closed geodesic distance for intersection | 0 | Leaf cell |
| `Near` | Positions within a geodesic radius of a point on the WGS84 ellipsoid | Metres | Distance |
| `NearGeometry` | Nearest part of a WGS84 XY geometry, with an optional closed radius | Metres | Distance |
| `Knn` | Every position | Metres | Distance |

A WKB region uses the same operand order as SQL `spatial_match`, with the stored point or shape first and the query geometry second.
`SpatialRelation` defaults to `Intersects` and also admits `Within`, `CoveredBy`, `Contains`, `Covers`, `Touches`, `Crosses`, `Overlaps` and `Equals`.
All nine predicates imply contact for nonempty operands, so they share the `CoverPredicate::Touches` cover and the same posting format.
`PreparedGeometry` decides the exact relation after nomination, including for the `SpatialRowScorer` used by maintained reads.
For example, a stored point on a polygon boundary satisfies `Touches` and `CoveredBy` and fails `Within`.
Only `Intersects` accepts `distance_m`, even when it is zero.
An empty query geometry returns no hits for every relation, including `Equals`, because empty stored geometries post nothing.

`rtdb_index::spatial::point_leaves` covers the area with the shared cube-face cells, within the same query-cell budget as SQL covers, and returns sorted leaf ranges.
A box relates each cell through its padded longitude and latitude box, split at the seam; a cell holding a pole spans every longitude.
Every other area uses the prepared geometry's own cell relation, widened by the distance and its rounding slack.
A cover that exceeds the spatial work bound seeks every leaf; the exact residual still decides each candidate.
`SpatialProbe` seeks those leaf ranges at each admitted place, checks covered filter fields from each posting payload before reading the row or charging a candidate, and the section fetch spans the envelope of the cover.

A region's hits rank by leaf cell, which is the order of the index.
A page therefore starts at its continuation's cell, tests a geometry only for entries that can still enter the page, and stops at the first entry past its lookahead.
`read::region_entries` merges the postings of every admitted place of one leaf range into that order: cell, row ID, then place.
Each seek has a fixed place, and an ancestor seek covers one physical leaf, so lifting that leaf to the range floor preserves ID order.
The least head of all runs bounds every remaining nomination, including secondary postings and staged keys that produce no rows.
Later ranges begin at larger leaves.
Before fetching points, `RankedWindow::beyond_page` uses that head just as it uses the first selected text posting.
A strict loss ends the batch, whose pending points must still be resolved before stopping.
The window can tighten during hydration, so the read compares again before spending work on each admitted identity.
Equal prefixes retain all versions and every surviving piece across historical gaps.
An untimed region tries the page size plus one nomination first, capped at 128, then refills in batches of 128 on holes.
Temporal reads keep whole batches to coalesce point histories.
With P visited postings and R simultaneous ranges the merge takes O(P log(R + 1)) comparisons plus range setup and seeks.
The heap holds at most R heads, in addition to the page, sought ranges, signed sections and at most 128 current point histories of unbounded length.
A short page can visit the entire cover, and a later continuation starts fresh.
The cursor carries the cell.
A spatial page holds up to 4,096 hits; text, vector and fused pages hold 128.

Over a geometry column each leaf range also seeks the first leaf of every larger cell that reaches into it from before it (`LeafRange::ancestor_firsts`), and the section fetch starts at the first leaf of the envelope's face.
Such a cell stands at the range's first leaf.
A shape stands in a region's order at the first leaf where its cover meets the read's leaves before any continuation clips them (`LeafRange::first_meeting`); its other postings are dropped (`SpatialProbe::meets_here`), so it is read once per read and once across pages, without state.
A distance read merges overlapping physical seeks within a ring.
Before fetching a row it discards postings outside the logical ring, secondary postings and shapes reached in earlier rings.
This also excludes unrelated points at ancestor keys from the candidate budget.
The admitted row version still decides the exact score, even if it lies beyond the current ring.
`SpatialProbe::row_score` tests the fetched shape against the region or measures the distance to its nearest part.
Both box predicates use the same closed boundaries, including both names of the antimeridian and a pole at any longitude.
`box_intersects` tests for any contact and `box_covers` tests the whole shape, including any arc that bows past its endpoints' latitudes.
The kernel uses the edge plane's vertex to settle the parallel sides without densifying them.

A distance read starts at the larger of 1 km and its continuation distance, capped by any supplied radius.
Each ring grows fourfold up to the radius and seeks only leaves no earlier ring sought.
Omitting `NearGeometry.radius_m` selects unbounded kNN, with infinity used only as the internal radius.
An explicit radius must be finite and nonnegative, and an empty origin yields no hits.
The read stops when the current ring holds the lookahead or reaches the radius or maximum WGS84 point distance.

After charging a visible stored point, the read can skip preparing it and measuring its distance.
The origin's prepared topology already bounds every edge, including its poleward bulge and rounding margin, and extends the interval to any pole enclosed by a shell.
A point origin has a single latitude.
The latitude gap is zero inside this interval and otherwise the angular distance to the closer endpoint in radians.
Every path crosses the intervening parallels, even across the antimeridian or through a pole.
The read skips only when `MIN_CURVATURE_RADIUS_METRES * gap * (1 - 1e-12)` exceeds the smaller of the radius and lookahead by more than one millimetre.
Ties still receive an exact score and identity comparison.
Non-point stored shapes keep their full residual and the shortcut leaves sought ranges unchanged.

A posting must match a visible live row version before accounting or scoring.
A region spends its 65,536 candidate allowance before filtering and resumes after the last admitted identity even when no hit survives.
Seek by cell and escaped ID within each place, retaining later slices for a hit cursor and skipping all slices for a work cut.
Recorded replay walks the same leaf order and spends one unit per cell, ID and place across all surviving versions and valid slices.
The replay keeps each slice's originating position and ordinal because an older version can survive on both sides of a later put.
A hit can therefore resume at an earlier valid start of a newer version.
A distance page deduplicates versions across rings and refuses beyond 65,536 candidates rather than returning an uncertified prefix.
Replay groups the selected slices of each committed version and scores every piece in the first ring that reaches it.
In both modes a staged edit masks the entire committed timeline, and a live, visible replacement competes with its own valid interval.
Each admitted row has its own geometry allowance.
The footprint covers the sought ranges that can still change the page, including empty ranges (`SpatialProbe::settle`).
With a lookahead these are a distance read's leaves within the lookahead's distance, or a region's leaves through the lookahead's cell, because no row ranked past a standing lookahead can enter the page or end its continuation.
A change of the lookahead itself lies in the kept leaves and rechecks the read.
A region page cut at its candidate bound keeps the leaves through the cut, and a short page keeps every sought range.
The cover is made of cells, so a row a little past the lookahead can still recheck.
Vector pages have no such bound: a flat posting carries a one-bit code and no distance, and the reported examined count includes every ranked candidate.
Over a geometry column a region first drops, by the payload alone, every posting not where it meets its row (`SpatialProbe::meets_here`): another cell of a shape, or a point a cell seek passes.

### Spatial distance in reciprocal-rank fusion

`Shape::Fuse` accepts `FuseRank::Spatial` with `Near`, `NearGeometry` or `Knn`.
Both query admission and maintained seed validation refuse `Within` and `Intersects` because leaf order measures traversal and their scores are all zero.
Each spatial component opens an ordinary `Shape::Spatial` read at the shared cut with its own selection, visibility, erasure mask and staged edits.
`SpatialProbe` and `RankedWindow` keep the nearest 128 hits in distance order and a lookahead for truncation.
A closed radius limits just the spatial window, so a row outside it can still contribute through text or vector.
A vector ceiling still applies to every candidate of its table.
A positive spatial weight contributes `weight / (60 + rank)` using the one-based position in that window.
The component reports its footprint and truncation with no vector service report.
Every page rebuilds the same windows from their start, and the fused cursor binds the probe and ranking along with the other components.
A shared observation replays the spatial leg through the same signed section reader at the ordering clock.
Split observations record each component separately, so a spatial leg on a valid-time table has no standalone answer token.

`FusedLegSpecKind::Spatial` seeds a committed distance window and its lookahead through indexed pages.
The shared fetch projection includes the geometry and filter columns, and legs of one table share the retained image.
`SpatialRowScorer` evaluates changed rows and the ascending top-k operator updates membership and rank.
When a window changes, the fused operator recomputes scores over the certified windows.
An index version change or insufficient lookahead requires a refill of the entire fusion.

### Spatial joins

A spatial join (`Shape::SpatialJoin`, `crates/read/src/query/spatial_join.rs`) pairs a left spatial page with a right spatial index at one cut.
The evaluator reads up to 32 left facts with all columns and uses each geometry as a right probe's region.
The join relation is independent of the left area's relation and defaults to `Intersects`.
For `Within`, the right geometry must be within the left geometry.
Supplying a distance with any relation other than `Intersects` is refused before probing.
Each side uses its own cover, deduplication, exact predicate, labels, staged overlay and footprint.
`Answer::Joined` carries the projected left facts, one right page per visited fact, the right table definition and an optional `JoinCursor`.
Keep the left footprint and every attempted right footprint under the read's custody cover, even when no pair is returned.
Joins refuse indexed place sets on either side and seal no selection witness or recorded answer.
A speculative read refuses a join continuation.

A correlated nearest read (`Shape::NearestJoin`, same module) composes a ranked left page with a right spatial index.
The left ranking is text, exact vector or spatial, at most 32 facts, read with every column; the caller's left projection applies to the returned facts.
For each left fact, in rank order, the point or geometry in its `origin` column is the centre of one ordinary `Near` or `NearGeometry` read of at most `per` (1 to 64) right facts within the closed radius, nearest first, ties in the index's order.
The window's one-fact lookahead sets the right page's cursor exactly when another fact lies within the radius, so it is has-more evidence and never resumed.
The origin is a `Point` or `Geometry` column; non-spatial columns are refused before any fact is read.
A null origin or an empty geometry (such as `POINT EMPTY`) yields an empty right page without a cursor.
Every right read completes, so `Answer::Joined.resume` holds only the left ranked cursor, bound to the whole request by its generation.
An approximate or fused left ranking is refused, since one right read per fact would drop its served evidence.

A right probe can stop at its candidate bound with zero matches.
Only the absence of a right cursor completes that fact.
For example, if two matches consume two of three pair slots, the next probe may return one pair and a cursor.
That probe resumes first with all three slots and the same exclusive position.
A pending probe always names an existing left fact.
After the final fact the join advances by the left page cursor, including across empty left pages.

The cursor digest binds both selections, indexes, projections and overlays, the area, join relation, distance and limit, the timed cut, database incarnation, reader scope, erasure mask and nested positions.
A within-page position also binds the left fact's place, id, valid interval, origin and score.
An adapter exposing a continuation to an untrusted caller must authenticate the complete cursor.

## Typed spatial filters

`Filter::Spatial` names a point or geometry column and a `SpatialArea`.
The public filter and ranked query share the area messages in `data/types.proto`.
Both use the same WGS84 scorer for closed boxes, point and geometry radii, intersections and unbounded nearest queries.
A filter asks whether the scorer returns a hit, so `Knn` admits every scoreable location without changing row order.
Null stays unknown through negation.
An empty geometry has no hit.

For Count, Aggregate and Rows, the reader looks through conjunctions for a spatial leaf whose column has a declared spatial index.
A disjunction or negation alone gives no such guarantee.
The probe seeks the complete area, including reaching ancestor cells and the outermost radius.
Each posting must meet the cover and pass the other covered conjuncts before it nominates a row version.
The reader records every sought range, including misses, and resolves each key once at the captured cut.
It keeps the visible valid pieces of nominated versions, suppresses edited keys and merges admitted staged images.
Prepared scorers check the full predicate before counting, grouping or applying the requested row order and keyset.
Without a usable index the reader checks the selected rows directly.
A projection that includes expired rows uses the primary reader because spatial postings only expose live versions.

Change interests retain the geofence column even if the caller projects it away.
Selection evaluates each visible image before projection, so entry, update and exit use the same predicate as a read.
A keys-only deletion with no readable predecessor remains a possible match.

## Remaining adapter requirements

A typed read's adapter supplies a `SpatialArea` and may filter on any subset of declared `filter_fields` (equality, membership or covered predicates).
The adapter preserves absent and zero radii separately and refuses unknown relation values.
A spatial join names both sides' tables, indexes and selections.
Postings a region drops before reading their rows spend no candidate; the section budget bounds them.
