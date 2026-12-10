# Vector subsystem

Spec: [vector.allium](../../spec/vector.allium) · Lean namespace: `RTDB.Vector` · Crates: `rtdb-vector`.

## Scope and invariants

`rtdb-vector` implements opt-in IVF search over vector columns as a side-index plug-in: `ORDER BY cosine_distance(column, probe)` ascending, with a literal or parameter probe, is claimed as an ordered access.
A build writes one format 3 object per owner on the shared packed `CowTree`: a directory row per cluster holding its unit centroid and angular radius, a member row per put holding its stored components, and a null row per put whose vector is null.
Clusters come from deterministic spherical k-means (one cluster up to 256 rows, about the square root of the rows above, at most 1024), so the object is a pure function of the owner.
A put whose vector `cosine_distance` would refuse is counted in the receipt instead of stored.
The reader computes every distance with the row kernel's own arithmetic, so each bound is the row's exact order key, and opens clusters lazily in order of the lower bound `1 - cos(max(0, angle(probe, centroid) - radius))`, so a limited sort stops before the far clusters.
It covers live segments by computing their rows directly, and places null distances first or last as the claim's direction says.
Missing, corrupt, or over-budget generations fall back to exact scan, as does a partition whose probe or any row the kernel refuses.
A missing or corrupt object is also posted for repair.
Visibility is always decided by cut resolution.

The shared signed SQL projection preserves the original float64 components for the SQL scalar and uses scaled float32 components for the committed router.
Only the flat section carries nulls and operands that require scalar evaluation, in a range excluded from training and calibration.
