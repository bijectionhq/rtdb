# Spatial subsystem

Spec: [spatial.allium](../../spec/spatial.allium) · Lean namespace: `RTDB.Spatial` · Crates: `rtdb-geometry`, `rtdb-sql-indexes`, `rtdb-index`, `rtdb-typed`.

SQL spatial declarations require one stored geometry column and accept up to sixteen distinct stored partition columns.
Reserved system columns are refused in both roles.

## Scope and invariants

`rtdb-geometry` owns the pure geometry kernel, coordinate spaces, tagged-WKB codec (tag 0 geometry, tag 1 observed point, tag 2 observed point with accuracy in metres), exact and prepared predicates, WGS84 measures, and bounded spatial covering keys.
The same kernel owns the spatial operation grammar, typed operand evaluation, raster declarations and the portable JSON bindings.
Native value and WKB inputs share admission through borrowed views.
Cube-face cell covers supply both index keys and geometry generator covers.
`rtdb-sql-indexes` claims a `spatial_match(column, region, operation[, radius])` conjunct whose operands are literals or bound parameters as a narrow access.
An unpartitioned spatial claim with a usable cover seeks its encoded key intervals and the residual prefix at each owned place.
Partitioned declarations scan each owned place and apply the cover after the encoded partition values.
SQL predicate equality does not constrain the partition prefix used by this reader.
The SQL reader takes signed posting keys from the active declaration at the admitted capture.
Each posting is identified by its version, partition values and cover key.
A null location contributes no posting, and a non-null location without a derivable cover contributes a candidate for exact evaluation.
The shared predicate prepares the region and admits candidate keys within its cover, or takes every indexed geometry when the operation has no usable cover.
The SQL evaluator applies the exact `spatial_match` residual to the resolved rows at the same cut.
Signed sections use the shared file repair and erasure path.

## Typed point seeks

A typed spatial declaration indexes one `Point` column; each posting key holds the place, the declared partition tuple, the point's leaf cell and the row id, and its payload carries the point.
`rtdb-geometry` decides both the cover and the exact predicate, so a typed read and a SQL `spatial_match` give one answer for one region.

| Area | Holds | Hit score | Order |
| --- | --- | --- | --- |
| `Within` | A closed longitude and latitude box, with both names of the antimeridian, and a pole it reaches at every longitude | 0 | Leaf cell |
| `Intersects` | A geometry with great elliptic edges, and every position within its optional geodesic distance | 0 | Leaf cell |
| `Near` | Positions within a geodesic radius on the WGS84 ellipsoid | Metres | Distance |
| `Knn` | Every position | Metres | Distance |

`rtdb_index::spatial::point_leaves` covers the area with the shared cube-face cells, within the same query-cell budget as SQL covers, and returns sorted leaf ranges.
A box relates each cell through its padded longitude and latitude box, split at the seam; a cell holding a pole spans every longitude.
Every other area uses the prepared geometry's own cell relation, widened by the distance and its rounding slack.
A cover that exceeds the spatial work bound seeks every leaf; the exact residual still decides each candidate.
`SpatialProbe` seeks those leaf ranges after each fixed partition tuple, and the section fetch spans the envelope of the cover.

A region's hits rank by leaf cell, which is the order of the index.
A page therefore starts at its continuation's cell, tests a geometry only for entries that can still enter the page, and leaves each range at the first entry past its lookahead.
The cursor carries the cell.

A distance read seeks rings: the first from the larger of 1 km and its continuation distance, each next four times wider and bounded by the radius, each seeking only leaves no earlier ring sought.
It stops when the page holds its lookahead hit within the current ring, since every point outside ranks after it, or when the ring reaches the radius.

The exact predicate runs on each payload before point reads; staged edits, row visibility, residual predicates, valid time and erasure apply at the same cut, and the derived footprint is the union of the ranges sought.
An unrestricted read inspects at most 65,536 candidates and spends one geometry work allowance; past either it is refused as a limit.
A label-restricted read counts only the rows it may see and bounds each entry's geometry work alone, so a refusal discloses no hidden row.

## Remaining adapter requirements

A typed read's adapter supplies a `SpatialArea` (`Within`, `Near`, `Knn` or `Intersects` with XY WKB and an optional distance) and fixes every declared partition field by equality or membership.
A typed spatial index holds points only; lines, polygons and multipolygons are typed query regions, and stored shapes stay on the SQL cover encoding.
A partitioned SQL spatial declaration still scans each owned place and filters covers after the partition values, because SQL predicate equality does not constrain its partition prefix.
