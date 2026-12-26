#![forbid(unsafe_code)]

use anyhow::Result;
use rtdb_zone_maps::{
    prune_blocks, BlockZoneMap, ColStats, Column, PrunePlan,
    ZonePredicate::{self, And, Between, Eq, Gt, Gte, IsNotNull, Lt, Lte, Or},
    ZoneValue::{Bool, Bytes, Int64},
};

const ALL: [u64; 4] = [u64::MAX; 4];
const PUBLIC: [u64; 4] = [0; 4];

struct Row {
    time: i64,
    key: Option<&'static [u8]>,
    active: Option<bool>,
    labels: [u64; 4],
}

fn rows(block: usize) -> Vec<Row> {
    (0..50)
        .map(|offset| {
            // Each group of four blocks uses a different bit in all four words.
            // Half the rows in odd blocks also need the last bit of the last word.
            let mut labels = PUBLIC;
            labels[block % 4] = 1 << (block / 4);
            if block % 2 == 1 && offset % 2 == 1 {
                labels[3] |= 1 << 63;
            }
            let key: &[u8] = if block < 50 { b"a\0" } else { b"\x80" };
            Row {
                time: (block * 50 + offset) as i64,
                key: (offset % 11 != 0).then_some(key),
                active: (block % 5 != 0 && offset % 7 != 0)
                    .then_some(block % 3 == 0 || (block % 3 == 2 && offset % 2 == 0)),
                labels,
            }
        })
        .collect()
}

fn summarize(block: usize, rows: &[Row]) -> Result<BlockZoneMap> {
    let labels: Vec<_> = rows.iter().map(|row| row.labels).collect();
    let times: Vec<_> = rows.iter().map(|row| Some(row.time)).collect();
    let keys: Vec<_> = rows.iter().map(|row| row.key).collect();
    let active: Vec<_> = rows.iter().map(|row| row.active).collect();
    BlockZoneMap::from_columns(
        block as u64,
        &labels,
        [
            ("time", Column::Int64(&times)),
            ("key", Column::Bytes(&keys)),
            ("active", Column::Bool(&active)),
        ],
    )
}

#[test]
fn every_cleared_row_match_survives_and_fast_clearance_is_exact() -> Result<()> {
    let data: Vec<_> = (0..100).map(rows).collect();
    let catalog = data
        .iter()
        .enumerate()
        .map(|(id, rows)| summarize(id, rows))
        .collect::<Result<Vec<_>>>()?;

    // Evaluate the query independently on the original rows, without using any bounds.
    let time_range = Between("time".into(), Int64(2025), Int64(2175));
    let cases: Vec<(ZonePredicate, fn(&Row) -> bool)> = vec![
        (time_range.clone(), |r| (2025..=2175).contains(&r.time)),
        (Eq("time".into(), Int64(2499)), |r| r.time == 2499),
        (Gt("time".into(), Int64(4949)), |r| r.time > 4949),
        (Gte("time".into(), Int64(4949)), |r| r.time >= 4949),
        (Lt("time".into(), Int64(50)), |r| r.time < 50),
        (Lte("time".into(), Int64(50)), |r| r.time <= 50),
        (IsNotNull("active".into()), |r| r.active.is_some()),
        (Eq("active".into(), Bool(false)), |r| {
            r.active == Some(false)
        }),
        (Gt("key".into(), Bytes(vec![0x7f])), |r| {
            r.key.is_some_and(|key| key > [0x7f].as_slice())
        }),
        (
            And(vec![
                Gte("time".into(), Int64(1999)),
                Or(vec![
                    Eq("key".into(), Bytes(b"a\0".to_vec())),
                    Eq("active".into(), Bool(true)),
                ]),
            ]),
            |r| r.time >= 1999 && (r.key == Some(b"a\0".as_slice()) || r.active == Some(true)),
        ),
    ];
    let selective = [1 << 10; 4];
    let partial = [u64::MAX, u64::MAX, u64::MAX, 0];
    for (pred, matches) in cases {
        for clearance in [PUBLIC, selective, partial, ALL] {
            let plan = prune_blocks(&catalog, &pred, clearance);
            assert_eq!(
                plan.scan_blocks.len() + plan.skipped_by_clearance + plan.skipped_by_range,
                catalog.len()
            );
            let mut fast = Vec::new();
            for (block, rows) in catalog.iter().zip(&data) {
                let cleared = |row: &Row| {
                    row.labels
                        .iter()
                        .zip(clearance)
                        .all(|(&required, allowed)| required & allowed == required)
                };
                let scanned = plan.scan_blocks.contains(&block.block_id);
                assert!(
                    scanned || !rows.iter().any(|row| cleared(row) && matches(row)),
                    "lost block {} for {pred:?} with {clearance:?}",
                    block.block_id
                );
                if scanned && rows.iter().all(cleared) {
                    fast.push(block.block_id);
                }
            }
            assert_eq!(
                plan.fast_cleared_blocks, fast,
                "{pred:?} with {clearance:?}"
            );
        }
    }

    let by_time = prune_blocks(&catalog, &time_range, ALL);
    assert_eq!(by_time.scan_blocks, [40, 41, 42, 43]);
    assert_eq!(by_time.skipped_by_range, 96);
    let by_label = prune_blocks(&catalog, &IsNotNull("time".into()), selective);
    assert_eq!(by_label.scan_blocks, [40, 41, 42, 43]);
    assert_eq!(by_label.fast_cleared_blocks, [40, 42]);
    assert_eq!(by_label.skipped_by_clearance, 96);
    assert_eq!(
        prune_blocks(&catalog, &time_range, partial),
        PrunePlan {
            scan_blocks: vec![40, 41, 42],
            fast_cleared_blocks: vec![40, 42],
            skipped_by_clearance: 25,
            skipped_by_range: 72,
        }
    );
    Ok(())
}

#[test]
fn endpoints_are_inclusive_except_for_strict_comparisons() -> Result<()> {
    let block = BlockZoneMap::from_columns(
        19,
        &[PUBLIC; 4],
        [
            ("n", Column::Int64(&[Some(8), None, Some(-2), Some(3)])),
            (
                "b",
                Column::Bytes(&[Some(b"a\xff"), Some(b"a"), None, Some(b"a\0")]),
            ),
            ("f", Column::Bool(&[None, None, Some(false), Some(false)])),
        ],
    )?;
    assert_eq!(
        block.columns.get("b"),
        Some(&ColStats::Bytes {
            min: b"a".to_vec(),
            max: b"a\xff".to_vec(),
            null_count: 1,
            row_count: 4,
        })
    );
    let catalog = [block];
    for pred in [
        Gt("n".into(), Int64(8)),
        Lt("n".into(), Int64(-2)),
        Eq("n".into(), Int64(i64::MAX)),
        Between("n".into(), Int64(6), Int64(1)),
        Gt("b".into(), Bytes(b"a\xff".to_vec())),
        Lt("b".into(), Bytes(b"a".to_vec())),
        Eq("f".into(), Bool(true)),
        Gt("f".into(), Bool(false)),
        And(vec![IsNotNull("n".into()), Lt("n".into(), Int64(i64::MIN))]),
        Or(vec![]),
    ] {
        assert_eq!(
            prune_blocks(&catalog, &pred, PUBLIC).skipped_by_range,
            1,
            "{pred:?}"
        );
    }
    for pred in [
        Gte("n".into(), Int64(8)),
        Lte("n".into(), Int64(-2)),
        Between("n".into(), Int64(i64::MIN), Int64(-2)),
        Between("n".into(), Int64(8), Int64(i64::MAX)),
        Eq("b".into(), Bytes(b"a\xff".to_vec())),
        Between("b".into(), Bytes(vec![]), Bytes(b"a".to_vec())),
        Lte("f".into(), Bool(false)),
        And(vec![]),
        // A missing summary or a type mismatch supplies no evidence for skipping.
        Or(vec![
            Eq("f".into(), Bool(true)),
            IsNotNull("unknown".into()),
        ]),
        Eq("n".into(), Bytes(vec![])),
    ] {
        assert_eq!(
            prune_blocks(&catalog, &pred, PUBLIC).scan_blocks,
            [19],
            "{pred:?}"
        );
    }
    Ok(())
}

#[test]
fn all_null_columns_never_match_and_still_contribute_labels() -> Result<()> {
    let block = BlockZoneMap::from_columns(
        7,
        &[[1, 2, 4, 8], [1, 0, 0, 0]],
        [
            ("n", Column::Int64(&[None; 2])),
            ("b", Column::Bytes(&[None; 2])),
            ("f", Column::Bool(&[None; 2])),
        ],
    )?;
    assert_eq!(block.required_common_labels, [1, 0, 0, 0]);
    assert_eq!(block.union_labels, [1, 2, 4, 8]);
    let catalog = [block];
    let pred = Or(vec![
        Eq("n".into(), Int64(0)),
        Eq("b".into(), Bytes(vec![])),
        Eq("f".into(), Bool(false)),
        IsNotNull("n".into()),
        IsNotNull("b".into()),
        IsNotNull("f".into()),
    ]);
    assert_eq!(prune_blocks(&catalog, &pred, ALL).skipped_by_range, 1);
    assert_eq!(
        prune_blocks(&catalog, &pred, PUBLIC).skipped_by_clearance,
        1
    );
    Ok(())
}

#[test]
fn disjoint_denials_need_row_checks_and_plan_ids_stay_in_order() -> Result<()> {
    let a = [0, 2, 0, 0];
    let b = [0, 0, 4, 0];
    let catalog = [
        BlockZoneMap::from_columns(999, &[PUBLIC], [])?,
        BlockZoneMap::from_columns(10, &[a, b], [])?,
        BlockZoneMap::from_columns(1, &[a], [])?,
    ];
    let pred = And(vec![]);
    let public = prune_blocks(&catalog, &pred, PUBLIC);
    assert_eq!(public.scan_blocks, [999, 10]);
    assert_eq!(public.fast_cleared_blocks, [999]);
    let one = prune_blocks(&catalog, &pred, a);
    assert_eq!(one.scan_blocks, [999, 10, 1]);
    assert_eq!(one.fast_cleared_blocks, [999, 1]);
    assert_eq!(prune_blocks(&[], &pred, ALL), PrunePlan::default());
    Ok(())
}

#[test]
fn reject_incomplete_inputs_and_require_both_masks_in_the_catalog() -> Result<()> {
    let column = ("n", Column::Int64(&[Some(1)]));
    assert!(BlockZoneMap::from_columns(0, &[], []).is_err());
    assert!(BlockZoneMap::from_columns(0, &[PUBLIC; 2], [column]).is_err());
    assert!(BlockZoneMap::from_columns(0, &[PUBLIC], [column, column]).is_err());

    let block = summarize(1, &rows(1))?;
    let encoded = serde_json::to_vec(&block)?;
    assert_eq!(serde_json::from_slice::<BlockZoneMap>(&encoded)?, block);
    for field in ["required_common_labels", "union_labels"] {
        let mut object = serde_json::to_value(&block)?;
        assert!(object
            .as_object_mut()
            .and_then(|map| map.remove(field))
            .is_some());
        assert!(serde_json::from_value::<BlockZoneMap>(object).is_err());
    }
    Ok(())
}
