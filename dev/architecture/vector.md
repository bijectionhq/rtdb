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
It opens the calibrated cells in the shared router's bound order, scores entries with the SQL cosine kernel, and may stop only after the shared first-page recall check certifies enough neighbours against the next unopened cell.
The bound allows for rounding into the float32 router domain.
Other reads use the flat signed section, including recall one, historical ranges, filters, probes outside the declared vector width, and populations with null or residual versions.
Signed section repair uses the pinned retained history.
An admission or repair failure is reported by the signed read.
