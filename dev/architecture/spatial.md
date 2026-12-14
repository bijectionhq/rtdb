# Spatial subsystem

Spec: [spatial.allium](../../spec/spatial.allium) · Lean namespace: `RTDB.Spatial` · Crates: `rtdb-geometry`, `rtdb-sql-indexes`.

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
