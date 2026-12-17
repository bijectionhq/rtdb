//! Passive equality join over two ordered vectors from admitted reads.
//! The caller retains both reads (including misses), binds their cut and
//! order to the continuation and projects only the selected row ordinals.
use super::{AggregateFold, Group, Measure};
use crate::{errors::INVALID_PREDICATE, model::Value, planning::{JoinMatches, JoinStrategy}};
use rtdb_value::error::{Anomaly, Result};
use std::collections::BTreeMap;

pub const SIDE_LIMIT: usize = 64;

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

#[derive(Debug)]
pub struct Page {
    pub pairs: Vec<Pair>,
    /// Number of emitted pairs in this left window, independent of plan.
    pub resume: Option<usize>,
    pub receipt: Receipt,
}

/// What this request did, for diagnostics only. Every field is a function of
/// the two admitted vectors, the offset and the workspace. No estimate, no
/// row outside either input and no part of the logical position.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Receipt {
    pub strategy: JoinStrategy,
    /// Index workspace actually allocated. Excludes the pair output.
    pub workspace_bytes: usize,
    /// Pairs visited, including a replayed prefix and the pair that stopped the page.
    pub enumerated: usize,
    /// Pairs recomputed before the offset and not emitted again.
    pub replayed: usize,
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

/// Every pair of the join in left-major, right-ascending order, whatever the
/// physical strategy. Unmatched left rows of left and anti joins, and each
/// matched left row of a semi join, carry no right partner.
fn pairs<'m>(mode: Mode, index: &'m JoinMatches<'m, &'m str>, left: usize) -> impl Iterator<Item = Pair> + 'm {
    (0..left).flat_map(move |ordinal| {
        let mut matches = index.matches(ordinal).peekable();
        let found = matches.peek().is_some();
        let emit_left_only = match mode {
            Mode::Inner => false,
            Mode::Left | Mode::Anti => !found,
            Mode::Semi => found,
        };
        let emit_matches = matches!(mode, Mode::Inner | Mode::Left);
        matches.take(if emit_matches { SIDE_LIMIT } else { 0 }).map(Some)
            .chain(emit_left_only.then_some(None))
            .map(move |right| Pair { left: ordinal, right })
    })
}

pub fn page(
    mode: Mode, left: &[Option<&str>], right: &[Option<&str>],
    skip: usize, limit: usize, scratch_bytes: usize,
) -> Result<Page> {
    if left.len() > SIDE_LIMIT || right.len() > SIDE_LIMIT || !(1..=SIDE_LIMIT).contains(&limit) {
        return Err(Anomaly::from_code(INVALID_PREDICATE, "Invalid equality join window"));
    }
    let index = JoinMatches::new(left, right, scratch_bytes);
    let mut pairs = Vec::with_capacity(limit);
    let mut seen = 0;
    let receipt = |seen: usize| Receipt {
        strategy: index.strategy(), workspace_bytes: index.workspace_bytes(), enumerated: seen, replayed: seen.min(skip),
    };
    for pair in self::pairs(mode, &index, left.len()) {
        if pairs.len() == limit {
            return Ok(Page { pairs, resume: Some(seen), receipt: receipt(seen + 1) });
        }
        if seen >= skip {
            pairs.push(pair);
        }
        seen += 1;
    }
    if skip != 0 && pairs.is_empty() {
        return Err(Anomaly::from_code(INVALID_PREDICATE, "Stale equality join offset"));
    }
    Ok(Page { pairs, resume: None, receipt: receipt(seen) })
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
    let mut aggregate = AggregateFold::covered(&keys, &measures);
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
        aggregate.push_repeated(&fields, 1);
    }
    let receipt = Receipt { strategy: index.strategy(), workspace_bytes: index.workspace_bytes(), enumerated, replayed: 0 };
    Ok((aggregate.finish(), receipt))
}

#[cfg(test)]
mod tests {
    use super::{Column, JoinedGroup, JoinedMeasure, Mode, Pair, Side, fold, page, probes};
    use crate::{model::Value, planning::JoinStrategy};
    use std::collections::BTreeMap;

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
            let first = page(mode, &left, &right, 0, 1, 0).unwrap();
            let rest = page(mode, &left, &right, first.resume.unwrap(), 64, 65536).unwrap();
            assert_eq!(rest.resume, None);
            assert_eq!(first.pairs.into_iter().chain(rest.pairs).collect::<Vec<_>>(),
                expected.into_iter().map(|(left, right)| Pair { left, right }).collect::<Vec<_>>());
        }
    }

    #[test]
    fn changing_strategy_inside_a_dense_product() {
        let keys = [Some("a"); 64];
        let first = page(Mode::Inner, &keys, &keys, 0, 63, 0).unwrap();
        let next = page(Mode::Inner, &keys, &keys, first.resume.unwrap(), 2, 65536).unwrap();
        assert_eq!(next.pairs, [Pair { left: 0, right: Some(63) }, Pair { left: 1, right: Some(0) }]);
        assert_eq!(next.resume, Some(65));
        assert_eq!(first.receipt.strategy, JoinStrategy::Nested);
        assert_eq!((first.receipt.enumerated, first.receipt.replayed, first.receipt.workspace_bytes), (64, 0, 0));
        assert_eq!(next.receipt.strategy, JoinStrategy::IndexRight);
        assert_eq!((next.receipt.enumerated, next.receipt.replayed), (66, 63));
        assert!(next.receipt.workspace_bytes > 0);
    }

    #[test]
    fn removed_last_match_changes_scoped_absence() {
        let left = [Some("x")];
        assert!(page(Mode::Anti, &left, &left, 0, 1, 0).unwrap().pairs.is_empty());
        assert_eq!(page(Mode::Anti, &left, &[], 0, 1, 0).unwrap().pairs.len(), 1);
        assert!(page(Mode::Inner, &left, &[], 1, 1, 0).is_err());
        assert!(page(Mode::Left, &left, &[None; 65], 0, 1, 0).is_err());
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
