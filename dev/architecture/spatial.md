# Spatial subsystem

Spec: [spatial.allium](../../spec/spatial.allium) · Lean namespace: `RTDB.Spatial` · Crates: `rtdb-geometry`, `rtdb-spatial`.

## Scope and invariants

`rtdb-geometry` owns the pure geometry kernel, coordinate spaces, tagged-WKB codec (tag 0 geometry, tag 1 observed point, tag 2 observed point with accuracy in metres), exact and prepared predicates, WGS84 measures, and bounded spatial covering keys.
The same kernel owns the spatial operation grammar, typed operand evaluation, raster declarations and the portable JSON bindings.
Native value and WKB inputs share admission through borrowed views.
Cube-face cell covers supply both index keys and geometry generator covers.
`rtdb-spatial` claims a `spatial_match(column, region, operation[, radius])` conjunct whose operands are literals or bound parameters as a narrow access.
A build writes one format 5 object per owner on the shared packed `CowTree`, keyed `posting key ‖ iid ‖ system_from ‖ valid_from ‖ valid_to`, one row per covering key the kernel's `Location::keys` assigns.
A null location has no posting, and a put whose location the kernel refuses is counted in the receipt instead.
The reader prepares the region, takes the predicate's cover (`Predicate::cover`), scans each inclusive key range, and checks live rows against the same cover; the host then evaluates `spatial_match` exactly on the resolved rows at the captured cut.
It declines to exact scan for refused or null operands, a predicate with no cover, a refused stored or live location, an uncovered owner, or more than 100k candidates.
A missing or corrupt object also posts a repair.
