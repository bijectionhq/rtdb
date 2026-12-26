//! Linear merges of sorted Arrow batches.
//! Column positions are zero-based and key pairs are (left, right) in sort order.
//! Keys must be non-null Int64, Utf8 or Binary, with non-null Int64 times.
//! Output retains all left fields followed by all right fields, including duplicate names.

use std::{cmp::Ordering, sync::Arc};

use arrow_array::{
    Array, BinaryArray, Int64Array, RecordBatch, StringArray, builder::UInt32Builder,
};
use arrow_schema::{DataType, Schema};
use rtdb_columnar::{arrow_error, kernel::gather_columns};
use rtdb_value::error::{Anomaly, Result};

use crate::{errors, invalid};

#[path = "temporal_join_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod temporal_join_step;
use temporal_join_step as step;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    LeftOuter,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AsofDirection {
    Backward,
    Forward,
    Nearest,
}

fn input(message: impl rtdb_value::error::Wording) -> Anomaly {
    invalid(errors::TEMPORAL_JOIN_INPUT, message)
}

fn column(batch: &RecordBatch, index: usize) -> Result<&dyn Array> {
    batch
        .columns()
        .get(index)
        .map(AsRef::as_ref)
        .ok_or_else(|| input(format!("Missing column {index}")))
}

fn typed<T: Array + 'static>(array: &dyn Array) -> Result<&T> {
    array.as_any().downcast_ref().ok_or_else(|| {
        input(format!(
            "Expected {}, got {}",
            std::any::type_name::<T>(),
            array.data_type()
        ))
    })
}

enum Key<'a> {
    Number(&'a Int64Array),
    Text(&'a StringArray),
    Bytes(&'a BinaryArray),
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Value<'a> {
    Number(i64),
    Bytes(&'a [u8]),
}

impl<'a> Key<'a> {
    fn new(array: &'a dyn Array) -> Result<Self> {
        if !step::non_null(array.null_count()) {
            return Err(input("Null partition key"));
        }
        match array.data_type() {
            DataType::Int64 => Ok(Self::Number(typed(array)?)),
            DataType::Utf8 => Ok(Self::Text(typed(array)?)),
            DataType::Binary => Ok(Self::Bytes(typed(array)?)),
            other => Err(input(format!("Unsupported partition key {other}"))),
        }
    }

    fn value(&self, row: usize) -> Value<'_> {
        match self {
            Self::Number(a) => Value::Number(a.value(row)),
            Self::Text(a) => Value::Bytes(a.value(row).as_bytes()),
            Self::Bytes(a) => Value::Bytes(a.value(row)),
        }
    }
}

struct Sorted<'a> {
    keys: Vec<Key<'a>>,
    times: &'a [i64],
}

impl<'a> Sorted<'a> {
    fn new(
        batch: &'a RecordBatch,
        keys: impl Iterator<Item = usize>,
        time: usize,
        ends: Option<&Int64Array>,
    ) -> Result<Self> {
        if !step::indexable(batch.num_rows()) {
            return Err(invalid(
                errors::JOIN_SIZE,
                "Temporal input exceeds UInt32 index range",
            ));
        }
        let times: &Int64Array = typed(column(batch, time)?)?;
        if !step::non_null(times.null_count()) {
            return Err(input("Null temporal instant or start"));
        }
        let keys = keys
            .map(|i| Key::new(column(batch, i)?))
            .collect::<Result<_>>()?;
        let sorted = Self {
            keys,
            times: times.values().as_ref(),
        };
        sorted.validate(ends)?;
        Ok(sorted)
    }

    fn validate(&self, ends: Option<&Int64Array>) -> Result<()> {
        for (i, &t) in self.times.iter().enumerate() {
            if ends.is_some_and(|end| step::past_end(interval_end(end, i), t)) {
                return Err(input(format!("Nonpositive interval at row {i}")));
            }
            if let Some(previous) = step::predecessor(i) {
                self.validate_pair(previous, i, t, ends)?;
            }
        }
        Ok(())
    }

    #[allow(clippy::indexing_slicing, reason = "The previous row precedes the enumerated row.")]
    fn validate_pair(&self, previous: usize, i: usize, t: i64, ends: Option<&Int64Array>) -> Result<()> {
        match self.compare(previous, self, i) {
            Ordering::Less => return Ok(()),
            Ordering::Greater => return Err(input(format!("Descending partition at row {i}"))),
            Ordering::Equal => {}
        }
        if !step::in_order(self.times[previous], t) {
            return Err(input(format!("Descending time at row {i}")));
        }
        if ends.is_some_and(|end| step::overlaps(interval_end(end, previous), t)) {
            return Err(input(format!("Overlapping intervals at row {i}")));
        }
        Ok(())
    }

    fn compare(&self, i: usize, other: &Self, j: usize) -> Ordering {
        self.keys
            .iter()
            .zip(&other.keys)
            .map(|(a, b)| a.value(i).cmp(&b.value(j)))
            .find(|o| !o.is_eq())
            .unwrap_or(Ordering::Equal)
    }
}

fn interval_end(ends: &Int64Array, row: usize) -> Option<i64> {
    ends.is_valid(row).then(|| ends.value(row))
}

enum Predicate<'a> {
    Asof(AsofDirection, Option<u64>),
    Contains(&'a Int64Array),
}

/// Backward chooses the last eligible row, forward the first.
/// Nearest breaks ties backward, including exact duplicates.
/// Tolerance is inclusive and measured in the input time unit.
pub fn asof_join(
    left: &RecordBatch,
    right: &RecordBatch,
    keys: &[(usize, usize)],
    left_time: usize,
    right_time: usize,
    direction: AsofDirection,
    tolerance: Option<i64>,
    kind: JoinKind,
) -> Result<RecordBatch> {
    let tolerance = tolerance
        .map(|value| step::tolerance_limit(value).ok_or_else(|| input("Negative ASOF tolerance")))
        .transpose()?;
    merge(
        left,
        right,
        keys,
        left_time,
        right_time,
        Predicate::Asof(direction, tolerance),
        kind,
    )
}

/// Matches disjoint [valid_from, valid_to) intervals, treating a null end as infinity.
pub fn interval_containment_join(
    left: &RecordBatch,
    right: &RecordBatch,
    keys: &[(usize, usize)],
    instant: usize,
    valid_from: usize,
    valid_to: usize,
    kind: JoinKind,
) -> Result<RecordBatch> {
    let ends = typed(column(right, valid_to)?)?;
    merge(
        left,
        right,
        keys,
        instant,
        valid_from,
        Predicate::Contains(ends),
        kind,
    )
}

fn asof_candidate(
    times: &[i64], instant: i64, cursor: usize, same: impl Fn(usize) -> bool,
    direction: AsofDirection, tolerance: Option<u64>,
) -> Option<usize> {
    let before = step::predecessor(cursor).filter(|&k| same(k));
    let after = (cursor < times.len() && same(cursor)).then_some(cursor);
    #[allow(clippy::indexing_slicing, reason = "Candidates lie inside the current partition.")]
    let distance = |k: usize| instant.abs_diff(times[k]);
    let candidate = match direction {
        AsofDirection::Backward => before,
        AsofDirection::Forward => after,
        AsofDirection::Nearest => match (before, after) {
            (Some(a), Some(b)) => Some(step::nearest((a, distance(a)), (b, distance(b)))),
            _ => before.or(after),
        },
    };
    limit_candidate(candidate, tolerance, distance)
}

fn limit_candidate(candidate: Option<usize>, tolerance: Option<u64>, distance: impl Fn(usize) -> u64) -> Option<usize> {
    candidate.filter(|&k| tolerance.is_none_or(|limit| step::within(distance(k), limit)))
}

fn containment_candidate(
    times: &[i64], j: &mut usize, t: i64, same: impl Fn(usize) -> bool, end: &Int64Array,
) -> Option<usize> {
    while *j < times.len() && same(*j) && step::past_end(interval_end(end, *j), t) {
        *j += 1;
    }
    times.get(*j).filter(|&&start| same(*j) && start <= t).map(|_| *j)
}

fn match_row(
    rhs: &Sorted<'_>, j: &mut usize, t: i64, same: impl Fn(usize) -> bool, predicate: &Predicate<'_>,
) -> Option<usize> {
    match predicate {
        Predicate::Contains(end) => containment_candidate(rhs.times, j, t, same, end),
        Predicate::Asof(direction, tolerance) => {
            // Forward stops before equals. Backward and nearest consume the entire tie.
            let forward = *direction == AsofDirection::Forward;
            while let Some(&time) = rhs.times.get(*j) {
                if !same(*j) || !step::consume(time, t, forward) { break; }
                *j += 1;
            }
            asof_candidate(rhs.times, t, *j, same, *direction, *tolerance)
        }
    }
}

fn check_partition_columns(left: &RecordBatch, right: &RecordBatch, keys: &[(usize, usize)]) -> Result<()> {
    for &(l, r) in keys {
        if column(left, l)?.data_type() != column(right, r)?.data_type() {
            return Err(input(format!("Incompatible partition columns {l} and {r}")));
        }
    }
    Ok(())
}

fn merge(
    left: &RecordBatch,
    right: &RecordBatch,
    keys: &[(usize, usize)],
    left_time: usize,
    right_time: usize,
    predicate: Predicate<'_>,
    kind: JoinKind,
) -> Result<RecordBatch> {
    check_partition_columns(left, right, keys)?;
    let lhs = Sorted::new(left, keys.iter().map(|p| p.0), left_time, None)?;
    let ends = match predicate {
        Predicate::Contains(end) => Some(end),
        Predicate::Asof(..) => None,
    };
    let rhs = Sorted::new(right, keys.iter().map(|p| p.1), right_time, ends)?;
    let mut li = UInt32Builder::with_capacity(left.num_rows());
    let mut ri = UInt32Builder::with_capacity(left.num_rows());
    let mut j = 0;
    for (i, &t) in lhs.times.iter().enumerate() {
        let same = |k| lhs.compare(i, &rhs, k).is_eq();
        while j < rhs.times.len() && lhs.compare(i, &rhs, j).is_gt() {
            j += 1;
        }
        let matched = match_row(&rhs, &mut j, t, same, &predicate);
        if step::emit(matched.is_some(), kind == JoinKind::LeftOuter) {
            li.append_value(i as u32);
            ri.append_option(matched.map(|k| k as u32));
        }
    }
    gather_join(left, right, li, ri, kind)
}

fn gather_join(
    left: &RecordBatch, right: &RecordBatch, mut li: UInt32Builder, mut ri: UInt32Builder, kind: JoinKind,
) -> Result<RecordBatch> {
    let mut columns = gather_columns(left, &li.finish())?;
    columns.extend(gather_columns(right, &ri.finish())?);
    let mut fields = left.schema().fields().to_vec();
    fields.extend(right.schema().fields().iter().map(|f| match kind {
        JoinKind::Inner => Arc::clone(f),
        JoinKind::LeftOuter => Arc::new(f.as_ref().clone().with_nullable(true)),
    }));
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(arrow_error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use AsofDirection::*;
    use JoinKind::*;
    use arrow_array::ArrayRef;

    type Row = (&'static str, i64, i64, Option<i64>);
    const KEYS: &[(usize, usize)] = &[(0, 0), (1, 1)];

    fn batch(rows: &[Row]) -> RecordBatch {
        let cols: [(&str, ArrayRef); 5] = [
            (
                "meter",
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.0))),
            ),
            (
                "channel",
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.1))),
            ),
            (
                "time",
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
            ),
            (
                "end",
                Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.3))),
            ),
            (
                "id",
                Arc::new(Int64Array::from_iter_values(0..rows.len() as i64)),
            ),
        ];
        RecordBatch::try_from_iter(cols).unwrap()
    }

    fn ids(output: RecordBatch) -> Vec<(i64, Option<i64>)> {
        let left = typed::<Int64Array>(output.column(4).as_ref()).unwrap();
        let right = typed::<Int64Array>(output.column(9).as_ref()).unwrap();
        left.iter()
            .zip(right.iter())
            .map(|(i, j)| (i.unwrap(), j))
            .collect()
    }

    #[test]
    fn readings_follow_tariff_changes_gaps_and_open_ends() {
        let readings = batch(&[
            ("a", 1, 0, None),
            ("a", 1, 2, None),
            ("a", 1, 5, None),
            ("a", 1, 6, None),
            ("a", 1, 8, None),
            ("a", 2, 8, None),
            ("b", 1, 0, None),
            ("b", 1, i64::MAX, None),
        ]);
        let tariffs = batch(&[
            ("a", 1, 0, Some(2)),
            ("a", 1, 2, Some(5)),
            ("a", 1, 8, None),
            ("b", 1, 1, None),
        ]);
        let join =
            |kind| interval_containment_join(&readings, &tariffs, KEYS, 2, 2, 3, kind).unwrap();
        let outer = join(LeftOuter);
        assert!(outer.schema().field(9).is_nullable());
        assert_eq!(
            ids(outer),
            [
                (0, Some(0)),
                (1, Some(1)),
                (2, None),
                (3, None),
                (4, Some(2)),
                (5, None),
                (6, None),
                (7, Some(3))
            ]
        );
        assert_eq!(
            ids(join(Inner)),
            [(0, Some(0)), (1, Some(1)), (4, Some(2)), (7, Some(3))]
        );
    }

    #[test]
    fn direction_resolves_duplicates_ties_and_tolerance() {
        let l = batch(&[
            ("a", 0, 2, None),
            ("a", 0, 4, None),
            ("a", 0, 5, None),
            ("b", 0, 7, None),
        ]);
        let r = batch(&[("a", 0, 2, None), ("a", 0, 2, None), ("a", 0, 6, None)]);
        let join = |d, t, k| ids(asof_join(&l, &r, KEYS, 2, 2, d, t, k).unwrap());
        assert_eq!(
            join(Backward, None, LeftOuter),
            [(0, Some(1)), (1, Some(1)), (2, Some(1)), (3, None)]
        );
        assert_eq!(
            join(Forward, None, Inner),
            [(0, Some(0)), (1, Some(2)), (2, Some(2))]
        );
        assert_eq!(
            join(Nearest, Some(2), Inner),
            [(0, Some(1)), (1, Some(1)), (2, Some(2))]
        );
        assert_eq!(join(Nearest, Some(1), Inner), [(0, Some(1)), (2, Some(2))]);
    }

    #[test]
    fn global_extremes_and_empty_inputs() {
        let l = batch(&[("x", 0, i64::MIN, None)]);
        let r = batch(&[("y", 1, i64::MAX, None)]);
        let empty = batch(&[]);
        for d in [Backward, Forward, Nearest] {
            let join = |a: &RecordBatch, b: &RecordBatch, t| {
                ids(asof_join(a, b, &[], 2, 2, d, t, LeftOuter).unwrap())
            };
            assert_eq!(join(&l, &r, Some(i64::MAX)), [(0, None)]);
            assert_eq!(join(&l, &empty, None), [(0, None)]);
            assert!(join(&empty, &r, None).is_empty());
        }
        assert_eq!(
            ids(asof_join(&l, &r, &[], 2, 2, Nearest, None, Inner).unwrap()),
            [(0, Some(0))]
        );
        assert_eq!(
            ids(interval_containment_join(&l, &empty, KEYS, 2, 2, 3, LeftOuter).unwrap()),
            [(0, None)]
        );
        assert!(
            ids(interval_containment_join(&empty, &r, KEYS, 2, 2, 3, Inner).unwrap()).is_empty()
        );
    }

    #[test]
    fn binary_keys_compare_by_bytes_at_different_positions() {
        let keys: ArrayRef = Arc::new(BinaryArray::from(vec![&b"\x00"[..], &b"\xff"[..]]));
        let times: ArrayRef = Arc::new(Int64Array::from(vec![5, 1]));
        let l = RecordBatch::try_from_iter([("key", keys.clone()), ("t", times)]).unwrap();
        let starts: ArrayRef = Arc::new(Int64Array::from(vec![4, 2]));
        let r = RecordBatch::try_from_iter([("s", starts), ("key", keys)]).unwrap();
        let out = asof_join(&l, &r, &[(0, 1)], 1, 0, Backward, None, LeftOuter).unwrap();
        let matched = typed::<Int64Array>(out.column(2).as_ref()).unwrap();
        assert_eq!(matched.iter().collect::<Vec<_>>(), [Some(4), None]);
        assert!(out.column(3).is_null(1));
    }

    #[test]
    fn rejects_invalid_rows_even_without_probes() {
        let empty = batch(&[]);
        let reject = |result: Result<RecordBatch>| {
            assert_eq!(result.unwrap_err().code, errors::TEMPORAL_JOIN_INPUT)
        };
        for (start, end, next) in [
            (1, Some(1), 3),
            (2, Some(1), 3),
            (1, Some(4), 3),
            (1, None, 3),
            (3, Some(4), 1),
        ] {
            let timeline = batch(&[("a", 1, start, end), ("a", 1, next, None)]);
            reject(interval_containment_join(
                &empty, &timeline, KEYS, 2, 2, 3, Inner,
            ));
        }
        for bad in [
            batch(&[("a", 0, 2, None), ("a", 0, 1, None)]),
            batch(&[("b", 0, 1, None), ("a", 0, 1, None)]),
        ] {
            reject(asof_join(&bad, &empty, KEYS, 2, 2, Nearest, None, Inner));
            reject(asof_join(&empty, &bad, KEYS, 2, 2, Nearest, None, Inner));
        }
        reject(asof_join(
            &empty,
            &empty,
            &[(0, 1)],
            2,
            2,
            Forward,
            None,
            Inner,
        ));
        reject(asof_join(
            &empty,
            &empty,
            KEYS,
            2,
            2,
            Backward,
            Some(-1),
            Inner,
        ));
        reject(asof_join(
            &batch(&[("a", 0, 1, None)]),
            &empty,
            KEYS,
            3,
            2,
            Forward,
            None,
            Inner,
        ));
    }

    fn oracle(
        left: &[Row],
        right: &[Row],
        kind: JoinKind,
        direction: Option<AsofDirection>,
        tolerance: Option<i64>,
    ) -> Vec<(i64, Option<i64>)> {
        let mut out = Vec::new();
        for (i, &(meter, channel, t, _)) in left.iter().enumerate() {
            let best = right
                .iter()
                .enumerate()
                .filter(|&(_, &(m, c, s, end))| {
                    if (m, c) != (meter, channel) {
                        return false;
                    }
                    let Some(d) = direction else {
                        return s <= t && end.is_none_or(|e| t < e);
                    };
                    let eligible = match d {
                        Backward => s <= t,
                        Forward => s >= t,
                        Nearest => true,
                    };
                    eligible
                        && tolerance.is_none_or(|limit| {
                            (i128::from(t) - i128::from(s)).abs() <= i128::from(limit)
                        })
                })
                .min_by_key(|&(j, row)| {
                    let future = row.2 > t;
                    let tie = if future || direction == Some(Forward) {
                        j
                    } else {
                        right.len() - j
                    };
                    ((i128::from(t) - i128::from(row.2)).abs(), future, tie)
                })
                .map(|(j, _)| j as i64);
            if best.is_some() || kind == LeftOuter {
                out.push((i as i64, best));
            }
        }
        out
    }

    #[test]
    fn randomized_merges_agree_with_exhaustive_search() {
        let mut seed = 47u64;
        let mut draw = |n: i64| {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            (seed >> 32) as i64 % n
        };
        for _ in 0..48 {
            let mut left = Vec::new();
            let mut points = Vec::new();
            let mut intervals = Vec::new();
            for meter in ["a", "b", "c"] {
                for channel in 0..3 {
                    for _ in 0..draw(9) {
                        left.push((meter, channel, draw(32) - 10, None));
                    }
                    for _ in 0..draw(8) {
                        points.push((meter, channel, draw(20) - 7, None));
                    }
                    let mut end = -9;
                    let count = draw(6);
                    for i in 0..count {
                        let start = end + draw(4);
                        end = start + 1 + draw(5);
                        intervals.push((
                            meter,
                            channel,
                            start,
                            (i + 1 < count || draw(2) == 0).then_some(end),
                        ));
                    }
                }
            }
            left.sort();
            points.sort();
            let l = batch(&left);
            let r = batch(&points);
            let timeline = batch(&intervals);
            for kind in [Inner, LeftOuter] {
                for d in [Backward, Forward, Nearest] {
                    for limit in [None, Some(draw(6))] {
                        assert_eq!(
                            ids(asof_join(&l, &r, KEYS, 2, 2, d, limit, kind).unwrap()),
                            oracle(&left, &points, kind, Some(d), limit)
                        );
                    }
                }
                assert_eq!(
                    ids(interval_containment_join(&l, &timeline, KEYS, 2, 2, 3, kind).unwrap()),
                    oracle(&left, &intervals, kind, None, None)
                );
            }
        }
    }
}
