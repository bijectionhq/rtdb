# RTDB block zone maps

Use `rtdb_zone_maps` to decide which immutable data blocks to read from a
snapshot file or SSTable. Build each summary while writing the block. Keep the
catalog in memory so `prune_blocks` can plan the scan before any block I/O.
The library has no storage dependency.

## Plan a scan

```rust
use rtdb_zone_maps::{BlockZoneMap, Column, ZonePredicate, ZoneValue, prune_blocks};

fn example() -> anyhow::Result<()> {
    let times = [Some(10), Some(20), None];
    let labels = [[1, 0, 0, 0], [3, 0, 0, 0], [1, 0, 0, 0]];
    let catalog = [BlockZoneMap::from_columns(
        42, &labels, [("time", Column::Int64(&times))],
    )?];
    let query = ZonePredicate::Gte("time".into(), ZoneValue::Int64(15));

    let denied = prune_blocks(&catalog, &query, [0; 4]);
    assert_eq!(denied.skipped_by_clearance, 1);
    let mixed = prune_blocks(&catalog, &query, [1, 0, 0, 0]);
    assert_eq!(mixed.scan_blocks, [42]);
    assert!(mixed.fast_cleared_blocks.is_empty());
    let cleared = prune_blocks(&catalog, &query, [3, 0, 0, 0]);
    assert_eq!(cleared.fast_cleared_blocks, [42]);
    Ok(())
}
```

In the mixed scan the only qualifying time belongs to a denied row. The
summary cannot establish that correlation. Apply the predicate to every
candidate block and check each row's clearance unless the block ID appears in
`fast_cleared_blocks`. Both output lists preserve catalog order.

## What the bounds establish

1. A bit in `required_common_labels` occurs on every row. If any such bit is
   absent from the caller's clearance, increment `skipped_by_clearance` and
   skip the block before looking up a column.
2. Skip a block by range only when the predicate cannot be true. Comparisons
   exclude nulls. `Between` includes both endpoints. Bytes use unsigned
   lexicographic order and `false < true`. Missing statistics and mismatched
   types give no range evidence. One impossible term rules out an `And`, while
   every term must be impossible to rule out an `Or`. Empty `And` matches all
   rows and empty `Or` matches none.
3. Every row's requirements are contained in `union_labels`. When the caller
   covers the union, the block enters both output lists. Otherwise it enters
   only `scan_blocks`. Each skipped block contributes to exactly one counter.

## Catalog contract

Use unique block IDs, complete row masks and the same trusted label vocabulary
for rows and caller.
`from_columns` requires one mask per row, including rows with only nulls. It
rejects empty blocks, counts above `u32::MAX`, duplicate column names and
length mismatches. Omit a column to leave its statistics unknown.

Both masks are mandatory in serialized summaries. The storage owner must bind
the catalog to the exact block contents and vocabulary, and rebuild summaries
when either changes. Keep the statistics and plan within the trusted reader.
They can reveal information about rows the caller cannot read.

The [row oracle](tests/zone_maps.rs) covers 100 blocks of 50 rows. Its ordered
time range and selective clearance each target four blocks, with three left
when both filters apply. Actual pruning depends on clustering, predicate
selectivity and shared requirements. The fixture makes no latency claim.
