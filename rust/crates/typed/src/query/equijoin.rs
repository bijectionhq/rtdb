//! Passive equality join over two ordered vectors from admitted reads.
//! The caller retains both reads (including misses), binds their cut and
//! order to the continuation and projects only the selected row ordinals.
//! Larger inputs are windows of a resumable caller. Nothing here admits a row.
use super::{AggregateFold, Group, LiveRows, Measure};
use crate::{
    errors::INVALID_PREDICATE,
    model::Value,
    planning::{JoinMatches, JoinStrategy, Run},
};
use rtdb_value::error::{Anomaly, Result};
use std::collections::BTreeMap;

/// Admitted slots per side and pairs per page in one invocation.
pub const SIDE_LIMIT: usize = 1024;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mode {
    Inner,
    Left,
    Semi,
    Anti,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Pair {
    pub left: usize,
    pub right: Option<usize>,
}

/// The next pair: a left ordinal and the number of its pairs already
/// emitted. It depends only on the inputs and the logical order, never on
/// the strategy.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Resume {
    pub left: usize,
    pub emitted: usize,
}

/// What the operator did for this page. Operator telemetry only: it never
/// enters a cursor or seal and describes admitted inputs only.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Receipt {
    pub strategy: JoinStrategy,
    pub workspace_bytes: usize,
    /// Pairs visited for this page, including any replayed prefix.
    pub enumerated: usize,
    /// Pairs a strategy recomputed without emitting them to reach the resume.
    pub replayed: usize,
}

#[derive(Debug)]
pub struct Page {
    pub pairs: Vec<Pair>,
    pub resume: Option<Resume>,
    pub receipt: Receipt,
}

/// Only the physical probes lose duplicates. Null and absent fields have
/// no equality range. A nonempty range must be observed even on a miss.
pub fn probes<'a>(left: &[Option<&'a str>]) -> Result<Vec<&'a str>> {
    if left.len() > SIDE_LIMIT {
        return Err(Anomaly::from_code(INVALID_PREDICATE, "Too many equality keys"));
    }
    let mut keys: Vec<_> = left.iter().flatten().copied().collect();
    keys.sort_unstable();
    keys.dedup();
    Ok(keys)
}

/// Pairs one left slot emits once its right run is known. Semi and anti
/// need only whether the run is empty.
pub fn emissions(mode: Mode, matches: usize) -> usize {
    match mode {
        Mode::Inner => matches,
        Mode::Left => matches.max(1),
        Mode::Semi => usize::from(matches > 0),
        Mode::Anti => usize::from(matches == 0),
    }
}

/// The right ordinal of a left slot's `nth` pair, if the mode emits it.
fn partner(mode: Mode, run: &Run<'_>, nth: usize) -> Option<usize> {
    match mode {
        Mode::Inner | Mode::Left => run.get(nth),
        Mode::Semi | Mode::Anti => None,
    }
}

/// Every pair of the join in left-major, right-ascending order, whatever the
/// physical strategy. Unmatched left rows of left and anti joins, and each
/// matched left row of a semi join, carry no right partner.
fn pairs<'m>(mode: Mode, index: &'m JoinMatches<'m, &'m str>, left: usize) -> impl Iterator<Item = Pair> + 'm {
    (0..left).flat_map(move |ordinal| {
        let run = index.run(ordinal);
        (0..emissions(mode, run.len())).map(move |nth| Pair { left: ordinal, right: partner(mode, &run, nth) })
    })
}

pub fn page(
    mode: Mode, left: &[Option<&str>], right: &[Option<&str>],
    from: Resume, limit: usize, scratch_bytes: usize,
) -> Result<Page> {
    if left.len() > SIDE_LIMIT || right.len() > SIDE_LIMIT || !(1..=SIDE_LIMIT).contains(&limit) {
        return Err(Anomaly::from_code(INVALID_PREDICATE, "Invalid equality join window"));
    }
    let stale = || Anomaly::from_code(INVALID_PREDICATE, "Stale equality join position");
    if from != Resume::default() && from.left >= left.len() {
        return Err(stale());
    }
    let index = JoinMatches::new(left, right, scratch_bytes);
    let strategy = index.strategy();
    let mut receipt = Receipt { strategy, workspace_bytes: index.workspace_bytes(), enumerated: 0, replayed: 0 };
    let mut pairs = Vec::with_capacity(limit.min(left.len().saturating_mul(right.len().max(1))));
    for ordinal in from.left..left.len() {
        let run = index.run(ordinal);
        let count = emissions(mode, run.len());
        let skip = if ordinal == from.left { from.emitted } else { 0 };
        // A position always names a pair still to emit.
        if skip > 0 && skip >= count {
            return Err(stale());
        }
        if strategy == JoinStrategy::Nested {
            receipt.replayed += skip;
            receipt.enumerated += skip;
        }
        for nth in skip..count {
            if pairs.len() == limit {
                return Ok(Page { pairs, resume: Some(Resume { left: ordinal, emitted: nth }), receipt });
            }
            pairs.push(Pair { left: ordinal, right: partner(mode, &run, nth) });
            receipt.enumerated += 1;
        }
    }
    Ok(Page { pairs, resume: None, receipt })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Side {
    Left,
    Right,
}

/// A field of one side's disclosed row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Column {
    pub side: Side,
    pub name: String,
}

/// A measure over joined pairs. `Count` counts pairs, including a left or
/// anti row without a partner. Sums take integer fields only.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum JoinedMeasure {
    Count,
    Sum(Column),
    Min(Column),
    Max(Column),
}

impl JoinedMeasure {
    fn column(&self) -> Option<&Column> {
        match self {
            Self::Count => None,
            Self::Sum(column) | Self::Min(column) | Self::Max(column) => Some(column),
        }
    }
}

/// The grouped terminal of a join: dimensions and measures over its pairs.
#[derive(Clone, Copy, Debug)]
pub struct JoinedGroup<'a> {
    pub by: &'a [Column],
    pub measures: &'a [JoinedMeasure],
}

/// Fold every pair of one complete join into its groups, in key order.
/// Each side's `rows` are the disclosed images of its admitted window, in
/// the same order as its `keys`. A missing field is null. A right column
/// in a semi or anti join refuses: neither emits a partner. The empty key
/// yields exactly one group, even over no pairs. Integer sums keep the
/// group rule: exact intermediate arithmetic, null when unrepresentable.
/// The receipt counts every folded pair; a fold never replays.
pub fn fold(
    mode: Mode, left: (&[Option<&str>], &[BTreeMap<String, Value>]),
    right: (&[Option<&str>], &[BTreeMap<String, Value>]), group: JoinedGroup<'_>, scratch_bytes: usize,
) -> Result<(Vec<Group>, Receipt)> {
    let ((left_keys, left_rows), (right_keys, right_rows)) = (left, right);
    if left_keys.len() > SIDE_LIMIT || right_keys.len() > SIDE_LIMIT
        || left_keys.len() != left_rows.len() || right_keys.len() != right_rows.len()
    {
        return Err(Anomaly::from_code(INVALID_PREDICATE, "Invalid equality join window"));
    }
    let columns: Vec<&Column> = group.by.iter().chain(group.measures.iter().filter_map(JoinedMeasure::column)).collect();
    if matches!(mode, Mode::Semi | Mode::Anti) && columns.iter().any(|column| column.side == Side::Right) {
        return Err(Anomaly::from_code(INVALID_PREDICATE, "Semi and anti joins group and measure left fields only"));
    }
    // Positional names keep both sides' equal field names apart.
    let keys: Vec<String> = (0..group.by.len()).map(|at| format!("k{at}")).collect();
    let measures: Vec<Measure> = group.measures.iter().enumerate().map(|(at, measure)| match measure {
        JoinedMeasure::Count => Measure::Count,
        JoinedMeasure::Sum(_) => Measure::Sum(format!("m{at}")),
        JoinedMeasure::Min(_) => Measure::Min(format!("m{at}")),
        JoinedMeasure::Max(_) => Measure::Max(format!("m{at}")),
    }).collect();
    let mut aggregate = AggregateFold::new(&keys, &measures);
    let index = JoinMatches::new(left_keys, right_keys, scratch_bytes);
    let value = |column: &Column, pair: Pair| -> Value {
        let row = match column.side {
            Side::Left => Some(&left_rows[pair.left]),
            Side::Right => pair.right.map(|ordinal| &right_rows[ordinal]),
        };
        row.and_then(|row| row.get(&column.name)).cloned().unwrap_or(Value::Null)
    };
    let mut enumerated = 0;
    for pair in pairs(mode, &index, left_keys.len()) {
        enumerated += 1;
        let mut fields = BTreeMap::new();
        for (name, column) in keys.iter().zip(group.by) {
            fields.insert(name.clone(), value(column, pair));
        }
        for ((at, measure), folded) in group.measures.iter().enumerate().zip(&measures) {
            let Some(column) = measure.column() else { continue };
            let observed = value(column, pair);
            if matches!(folded, Measure::Sum(_)) && !matches!(observed, Value::Null | Value::Int64(_)) {
                return Err(Anomaly::from_code(INVALID_PREDICATE, "A joined sum takes an integer field"));
            }
            fields.insert(format!("m{at}"), observed);
        }
        aggregate.push_repeated(&fields, LiveRows::ONE);
    }
    let receipt = Receipt { strategy: index.strategy(), workspace_bytes: index.workspace_bytes(), enumerated, replayed: 0 };
    Ok((aggregate.finish(), receipt))
}

#[cfg(test)]
mod tests {
    use super::{Column, JoinedGroup, JoinedMeasure, Mode, Pair, Resume, SIDE_LIMIT, Side, fold, page, probes};
    use crate::{model::Value, planning::{JOIN_SCRATCH_BYTES, JoinStrategy}};
    use std::collections::BTreeMap;

    fn all(mode: Mode, left: &[Option<&str>], right: &[Option<&str>], size: usize, bytes: &[usize]) -> Vec<Pair> {
        let mut out = Vec::new();
        let mut from = Resume::default();
        for step in 0.. {
            let next = page(mode, left, right, from, size, bytes[step % bytes.len()]).unwrap();
            out.extend(next.pairs);
            match next.resume {
                Some(resume) => from = resume,
                None => return out,
            }
        }
        unreachable!()
    }

    #[test]
    fn duplicate_product_preserves_left_and_right_order() {
        let left = [Some("a"), None, Some("a"), Some("b")];
        let right = [Some("a"), None, Some("a")];
        assert_eq!(probes(&left).unwrap(), ["a", "b"]);
        for (mode, expected) in [
            (Mode::Inner, vec![(0, Some(0)), (0, Some(2)), (2, Some(0)), (2, Some(2))]),
            (Mode::Left, vec![(0, Some(0)), (0, Some(2)), (1, None), (2, Some(0)), (2, Some(2)), (3, None)]),
            (Mode::Semi, vec![(0, None), (2, None)]),
            (Mode::Anti, vec![(1, None), (3, None)]),
        ] {
            let expected: Vec<_> = expected.into_iter().map(|(left, right)| Pair { left, right }).collect();
            assert_eq!(all(mode, &left, &right, 1, &[0, JOIN_SCRATCH_BYTES]), expected);
            assert_eq!(all(mode, &left, &right, 64, &[JOIN_SCRATCH_BYTES]), expected);
        }
    }

    #[test]
    fn one_key_past_the_old_ceiling_pages_without_refusal() {
        // 65 and 1024 visible partners of one key under a one-row left window.
        for width in [65, SIDE_LIMIT] {
            let right = vec![Some("hot"); width];
            let left = [Some("hot")];
            let pairs = all(Mode::Inner, &left, &right, 7, &[0, JOIN_SCRATCH_BYTES]);
            assert_eq!(pairs.len(), width);
            assert!(pairs.iter().enumerate().all(|(nth, pair)| pair.right == Some(nth)));
            assert_eq!(all(Mode::Anti, &left, &right, 1, &[0]), []);
            assert_eq!(all(Mode::Semi, &left, &right, 1, &[0]), [Pair { left: 0, right: None }]);
        }
    }

    #[test]
    fn changing_strategy_inside_a_dense_product() {
        let keys = [Some("a"); 64];
        let first = page(Mode::Inner, &keys, &keys, Resume::default(), 63, 0).unwrap();
        assert_eq!(first.resume, Some(Resume { left: 0, emitted: 63 }));
        let next = page(Mode::Inner, &keys, &keys, first.resume.unwrap(), 2, JOIN_SCRATCH_BYTES).unwrap();
        assert_eq!(next.pairs, [Pair { left: 0, right: Some(63) }, Pair { left: 1, right: Some(0) }]);
        assert_eq!(next.resume, Some(Resume { left: 1, emitted: 1 }));
        assert_eq!(first.receipt.strategy, JoinStrategy::Merge);
        assert_eq!((next.receipt.enumerated, next.receipt.replayed, next.receipt.workspace_bytes), (2, 0, 0));
        // Only a direct scan re-enumerates the emitted prefix of its run.
        let (left, right) = ([Some("b"), Some("a")], [Some("b"), Some("a"), Some("b")]);
        let first = page(Mode::Inner, &left, &right, Resume::default(), 1, 0).unwrap();
        let rest = page(Mode::Inner, &left, &right, first.resume.unwrap(), 2, 0).unwrap();
        assert_eq!(rest.receipt.strategy, JoinStrategy::Nested);
        assert_eq!(rest.pairs, [Pair { left: 0, right: Some(2) }, Pair { left: 1, right: Some(1) }]);
        assert_eq!((rest.receipt.enumerated, rest.receipt.replayed), (3, 1));
        let wide = vec![Some("a"); SIDE_LIMIT];
        let split = all(Mode::Inner, &wide[..64], &wide, SIDE_LIMIT, &[0, JOIN_SCRATCH_BYTES]);
        assert_eq!(split.len(), 64 * SIDE_LIMIT);
        assert_eq!(split[SIDE_LIMIT], Pair { left: 1, right: Some(0) });
    }

    #[test]
    fn positions_name_a_pair_still_to_emit() {
        let left = [Some("x")];
        assert!(page(Mode::Anti, &left, &left, Resume::default(), 1, 0).unwrap().pairs.is_empty());
        assert_eq!(page(Mode::Anti, &left, &[], Resume::default(), 1, 0).unwrap().pairs.len(), 1);
        assert!(page(Mode::Inner, &left, &[], Resume { left: 0, emitted: 1 }, 1, 0).is_err());
        assert!(page(Mode::Inner, &left, &left, Resume { left: 1, emitted: 0 }, 1, 0).is_err());
        assert!(page(Mode::Semi, &left, &left, Resume { left: 0, emitted: 1 }, 1, 0).is_err());
        assert!(page(Mode::Left, &left, &vec![None; SIDE_LIMIT + 1], Resume::default(), 1, 0).is_err());
        assert!(page(Mode::Left, &left, &left, Resume::default(), SIDE_LIMIT + 1, 0).is_err());
    }

    fn rows(values: &[(&str, Value)]) -> Vec<BTreeMap<String, Value>> {
        values.iter().map(|(name, value)| BTreeMap::from([(name.to_string(), value.clone())])).collect()
    }

    #[test]
    fn grouped_join_counts_pairs_and_skips_absent_partners() {
        let left_keys = [Some("c1"), Some("c2"), Some("c3"), None];
        let left = vec![
            BTreeMap::from([("region".to_string(), Value::Utf8("east".into()))]),
            BTreeMap::from([("region".to_string(), Value::Utf8("east".into()))]),
            BTreeMap::from([("region".to_string(), Value::Utf8("west".into()))]),
            BTreeMap::from([("region".to_string(), Value::Utf8("west".into()))]),
        ];
        let right_keys = [Some("c1"), Some("c1"), Some("c3"), Some("gone")];
        let right = rows(&[("spend", Value::Int64(4)), ("spend", Value::Int64(6)), ("spend", Value::Null), ("spend", Value::Int64(100))]);
        let by = [Column { side: Side::Left, name: "region".into() }];
        let measures = [JoinedMeasure::Count, JoinedMeasure::Sum(Column { side: Side::Right, name: "spend".into() })];
        let group = JoinedGroup { by: &by, measures: &measures };
        let east = Value::Utf8("east".into());
        let west = Value::Utf8("west".into());
        let (inner, receipt) = fold(Mode::Inner, (&left_keys, &left), (&right_keys, &right), group, 0).unwrap();
        assert_eq!((receipt.enumerated, receipt.replayed), (3, 0));
        assert_eq!(inner.iter().map(|group| (group.key.clone(), group.measures.clone())).collect::<Vec<_>>(), [
            (vec![east.clone()], vec![Value::Int64(2), Value::Int64(10)]),
            (vec![west.clone()], vec![Value::Int64(1), Value::Null]),
        ]);
        let (outer, _) = fold(Mode::Left, (&left_keys, &left), (&right_keys, &right), group, 65536).unwrap();
        assert_eq!(outer.iter().map(|group| group.measures.clone()).collect::<Vec<_>>(), [
            vec![Value::Int64(3), Value::Int64(10)],
            vec![Value::Int64(2), Value::Null],
        ]);
        assert!(fold(Mode::Semi, (&left_keys, &left), (&right_keys, &right), group, 0).is_err());
        let (anti, _) = fold(Mode::Anti, (&left_keys, &left), (&right_keys, &right),
            JoinedGroup { by: &by, measures: &[JoinedMeasure::Count] }, 0).unwrap();
        assert_eq!(anti.iter().map(|group| (group.key.clone(), group.measures.clone())).collect::<Vec<_>>(), [
            (vec![east], vec![Value::Int64(1)]),
            (vec![west], vec![Value::Int64(1)]),
        ]);
    }

    #[test]
    fn grouped_join_refuses_float_sums_and_keeps_the_empty_group() {
        let keys = [Some("k")];
        let left = rows(&[("n", Value::Null)]);
        let right = rows(&[("x", Value::Float64(crate::model::F64(1.5)))]);
        let sum = [JoinedMeasure::Sum(Column { side: Side::Right, name: "x".into() })];
        assert!(fold(Mode::Inner, (&keys, &left), (&keys, &right), JoinedGroup { by: &[], measures: &sum }, 0).is_err());
        let none: [Option<&str>; 0] = [];
        let (empty, receipt) = fold(Mode::Inner, (&keys, &left), (&none, &[]), JoinedGroup { by: &[], measures: &[JoinedMeasure::Count] }, 0).unwrap();
        assert_eq!(receipt.enumerated, 0);
        assert_eq!(empty.len(), 1);
        assert_eq!(empty[0].measures, [Value::Int64(0)]);
    }
}
