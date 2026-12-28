#[path = "aggregate_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod aggregate_step;

use rtdb_value::error::public;
use crate::{
    model::Value,
    query::{
        group_limits, tuple_expr::{in_key_order, takes_over, GroupKey, NoOrder}, AggregateFragment, Group,
        GroupFragment, Measure, MeasureFragment, Shape,
    },
    workspace,
};
use std::collections::BTreeMap;

use rtdb_value::error::{Anomaly, Result};

use rtdb_budget::admission::Admission;

use crate::query::tuple_expr::group_key;

/// The finished value of a paged count or grouped aggregate.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MergedAggregate {
    Count(u64),
    Groups(Vec<Group>),
}

/// Combines the fragments of one paged section aggregate.
///
/// Follow the continuation of each `Answer::SectionAggregate` at the same pinned cut and push
/// each fragment once, in page order.
/// Call [`Self::finish`] after the final fragment.
///
/// Keys are put together and extrema compared as [`crate::query::AggregateFold`] does, so merged pages answer what one fold
/// over all their rows would (Lean `RTDB.Read.WholeAggregate.a_finished_aggregate`).
///
/// Merged groups are charged to the caller's budget, and so are a page's pending updates until it commits. A page the
/// budget refuses leaves the budget and the accumulated result as they were.
pub struct AggregateMerger<'a>(State<'a>);

enum State<'a> {
    Count(u64),
    Groups {
        key_width: usize,
        measures: &'a [Measure],
        groups: Groups,
    },
}

impl<'a> AggregateMerger<'a> {
    /// Create a merger for the original count or grouped query shape.
    pub fn new(shape: &'a Shape) -> Result<Self> {
        Ok(Self(match shape {
            Shape::Count | Shape::CompleteCount => State::Count(0),
            Shape::Aggregate { group_by, measures } | Shape::CompleteGroups { group_by, measures } => State::Groups {
                key_width: group_by.len(),
                measures,
                groups: BTreeMap::new(),
            },
            _ => {
                let kind = public::INVALID_PREDICATE;
                return Err(Anomaly::from_code(kind.code(), "A paged aggregate requires a count or grouped shape"));
            }
        }))
    }

    /// Merge one page, leaving the accumulated result intact if the fragment is invalid.
    pub fn push(&mut self, fragment: AggregateFragment, budget: &mut impl Admission) -> Result<()> {
        self.push_bounded(fragment, usize::MAX, budget).map(|_| ())
    }

    /// Return false without committing this page if its new distinct keys
    /// would exceed the caller's bound across all pages.
    pub fn push_bounded(&mut self, fragment: AggregateFragment, limit: usize, budget: &mut impl Admission) -> Result<bool> {
        let before = budget.charged();
        let merged = self.merge(fragment, limit, budget);
        if aggregate_step::release_page(merged.as_ref().ok().copied()) {
            budget.release(aggregate_step::pending_bytes(before, budget.charged()));
        }
        merged
    }

    fn merge(&mut self, fragment: AggregateFragment, limit: usize, budget: &mut impl Admission) -> Result<bool> {
        match (&mut self.0, fragment) {
            (State::Count(total), AggregateFragment::Count(count)) => {
                *total = group_limits::merge_count(*total, count).ok_or_else(overflow)?;
            }
            (State::Groups { key_width, measures, groups }, AggregateFragment::Groups(page)) => {
                return merge_groups(*key_width, measures, groups, page, limit, budget);
            }
            _ => return Err(invalid_fragment()),
        }
        Ok(true)
    }

    /// Return the count or the groups in key order.
    /// Integer sums are narrowed to Int64 only after merging all pages.
    pub fn finish(self) -> MergedAggregate {
        match self.0 {
            State::Count(count) => MergedAggregate::Count(count),
            State::Groups { groups, .. } => MergedAggregate::Groups(in_key_order(groups.into_iter()
                .map(|(key, measures)| GroupFragment { key: key.into_parts().0, measures }.into_group())
                .collect(), |group| &group.key)),
        }
    }
}

type Groups = BTreeMap<GroupKey, Vec<MeasureFragment>>;

fn check_fragment(keys: usize, width: usize, measures: &[Measure], terms: &[MeasureFragment]) -> Result<()> {
    if !group_limits::matches_width(keys, terms.len(), (width, measures.len())) {
        return Err(invalid_fragment());
    }
    for (measure, term) in measures.iter().zip(terms) {
        if !crate::query::page_admission::mergeable(measure, term) { return Err(invalid_fragment()); }
    }
    Ok(())
}

fn merge_groups(
    key_width: usize, measures: &[Measure], groups: &mut Groups, page: Vec<GroupFragment>,
    limit: usize, budget: &mut impl Admission,
) -> Result<bool> {
    let mut updates = BTreeMap::new();
    let mut distinct = groups.len();
    let before = budget.charged();
    if !aggregate_step::within_limit(distinct, limit) { return Ok(false); }
    for GroupFragment { key, measures: terms } in page {
        check_fragment(key.len(), key_width, measures, &terms)?;
        let key = group_key(key).ok_or_else(workspace::exhausted)?;
        // A merged slot is one of its two inputs, so both cover it.
        budget.charge(group_bytes(&key, &terms) as u64)?;
        let Some(slots) = staged_slots(&mut updates, groups, key, measures.len(), &mut distinct, limit, budget)? else {
            return Ok(false);
        };
        for ((slot, term), measure) in slots.iter_mut().zip(terms).zip(measures.iter()) {
            *slot = combine(measure, slot, term)?;
        }
    }
    let pending = aggregate_step::pending_bytes(before, budget.charged());
    commit_groups(groups, updates, pending, budget);
    Ok(true)
}

fn staged_slots<'a>(
    updates: &'a mut Groups, groups: &Groups, key: GroupKey, width: usize,
    distinct: &mut usize, limit: usize, budget: &mut impl Admission,
) -> Result<Option<&'a mut Vec<MeasureFragment>>> {
    let slots = match updates.entry(key) {
        std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
        std::collections::btree_map::Entry::Vacant(entry) => {
            let prior = match groups.get(entry.key()) {
                Some(slots) => {
                    budget.charge(group_bytes(entry.key(), slots) as u64)?;
                    slots.clone()
                }
                None => {
                    let Some(next) = group_limits::next_distinct(*distinct, limit) else { return Ok(None) };
                    *distinct = next;
                    vec![MeasureFragment::Value(Value::Null); width]
                }
            };
            entry.insert(prior)
        }
    };
    Ok(Some(slots))
}

// Keep the committed groups' bytes and return the page's.
fn commit_groups(groups: &mut Groups, updates: Groups, pending: u64, budget: &mut impl Admission) {
    let (mut added, mut replaced) = (0u64, 0u64);
    for (key, slots) in updates {
        added = aggregate_step::account(added, group_bytes(&key, &slots));
        if let Some(prior) = groups.get(&key) {
            replaced = aggregate_step::account(replaced, group_bytes(&key, prior));
        }
        groups.insert(key, slots);
    }
    budget.release(group_limits::released(pending, replaced, added));
}

/// One merged group's bytes, with the finished [`Group`] it becomes.
fn group_bytes(key: &GroupKey, measures: &[MeasureFragment]) -> usize {
    let values = key.held().iter().map(Value::held_bytes).chain([key.bytes().len()]).chain(measures.iter().map(|measure| {
        let heap = match measure {
            MeasureFragment::IntegerSum(_) => 0,
            MeasureFragment::Value(value) => value.heap_bytes(),
        };
        aggregate_step::measure_storage(size_of::<MeasureFragment>(), size_of::<Value>(), heap)
    }));
    values.fold(workspace::entry_bytes::<GroupKey, Vec<MeasureFragment>>() + size_of::<Group>(), aggregate_step::group_storage)
}

fn invalid_fragment() -> Anomaly {
    Anomaly::from_code(crate::errors::ORDERED_SUMMARY, "A section fragment does not match the requested aggregate")
}

fn overflow() -> Anomaly {
    Anomaly::from_code(crate::errors::ORDERED_SUMMARY, "A section aggregate accumulator overflowed")
}

// Floating sums never use section fragments. A rounded subtotal cannot merge exactly.
fn integer_subtotal(term: &MeasureFragment) -> Result<Option<i128>> {
    match term {
        MeasureFragment::IntegerSum(value) => Ok(Some(*value)),
        MeasureFragment::Value(Value::Null) => Ok(None),
        MeasureFragment::Value(_) => Err(invalid_fragment()),
    }
}

fn combine_count(left: &Value, right: i64) -> Result<i64> {
    use crate::query::group_limits::CountRefusal;
    let held = aggregate_step::count_base(match left {
        Value::Null => None,
        Value::Int64(count) => Some(*count),
        _ => return Err(invalid_fragment()),
    });
    group_limits::merge_group_count(held, right).map_err(|why| match why {
        CountRefusal::NegativeFragment => invalid_fragment(),
        CountRefusal::Overflow => overflow(),
    })
}

fn extreme(left: &Value, right: Value, minimum: bool) -> Result<Value> {
    let right_shows = match aggregate_step::null_extreme(matches!(left, Value::Null), matches!(&right, Value::Null)) {
        Some(take_right) => take_right,
        None => takes_over(&right, Some(left), minimum).map_err(NoOrder::into_anomaly)?,
    };
    Ok(if right_shows { right } else { left.clone() })
}

fn combine(measure: &Measure, left: &MeasureFragment, right: MeasureFragment) -> Result<MeasureFragment> {
    use crate::query::MeasureFragment::{IntegerSum, Value as Scalar};

    Ok(match (measure, left, right) {
        (Measure::Count, Scalar(left), Scalar(Value::Int64(right))) => {
            Scalar(Value::Int64(combine_count(left, right)?))
        }
        (Measure::Sum(_), left, right) => {
            let sum = group_limits::merge_sum(integer_subtotal(left)?, integer_subtotal(&right)?)
                .map_err(|_| overflow())?;
            match sum { None => Scalar(Value::Null), Some(total) => IntegerSum(total) }
        }
        (Measure::Min(_) | Measure::Max(_), Scalar(left), Scalar(right)) => {
            Scalar(extreme(left, right, matches!(measure, Measure::Min(_)))?)
        }
        _ => return Err(invalid_fragment()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workspace::Workspace;

    #[test]
    fn rejected_fragment_preserves_the_count_and_the_callers_charge() {
        let mut budget = Workspace::new(8);
        budget.charge(6).unwrap();
        let shape = Shape::CompleteCount;
        let mut merger = AggregateMerger::new(&shape).unwrap();
        merger.push(AggregateFragment::Count(7), &mut budget).unwrap();
        assert!(merger.push(AggregateFragment::Groups(Vec::new()), &mut budget).is_err());
        merger.push(AggregateFragment::Count(5), &mut budget).unwrap();
        assert_eq!(merger.finish(), MergedAggregate::Count(12));
        assert_eq!(budget.charged(), 6);
    }

    #[test]
    fn admission_and_a_first_merge_agree_on_each_measure_domain() {
        use crate::query::MeasureFragment::{IntegerSum, Value as Scalar};
        for measure in [Measure::Count, Measure::Sum("n".into()), Measure::Min("n".into()), Measure::Max("n".into())] {
            let measures = vec![measure];
            let shape = Shape::Aggregate { group_by: vec![], measures: measures.clone() };
            for term in [
                IntegerSum(3), Scalar(Value::Int64(-1)), Scalar(Value::Int64(0)), Scalar(Value::Null),
                Scalar(Value::Float64(crate::model::F64(2.0))), Scalar(Value::List(vec![])),
            ] {
                let page = vec![GroupFragment { key: vec![], measures: vec![term] }];
                let admits = crate::query::page_admission::fragments(0, &measures, &page, |_| true);
                let mut merger = AggregateMerger::new(&shape).unwrap();
                assert_eq!(admits, merger.push(AggregateFragment::Groups(page), &mut Workspace::default()).is_ok());
            }
        }
    }

    #[test]
    fn a_refused_subtotal_releases_the_page_and_keeps_the_wide_sum() {
        use crate::query::MeasureFragment::{IntegerSum, Value as Scalar};
        let shape = Shape::Aggregate { group_by: vec![], measures: vec![Measure::Sum("n".into())] };
        let page = |sum| AggregateFragment::Groups(vec![GroupFragment { key: vec![], measures: vec![sum] }]);
        let mut merger = AggregateMerger::new(&shape).unwrap();
        let state = &mut Workspace::default();
        merger.push(page(IntegerSum(i128::MAX)), state).unwrap();
        let held = state.charged();
        for invalid in [IntegerSum(1), Scalar(Value::Float64(crate::model::F64(1.0)))] {
            assert!(merger.push(page(invalid), state).is_err());
            assert_eq!(state.charged(), held);
        }
        merger.push(page(IntegerSum(-i128::MAX)), state).unwrap();
        assert_eq!(merger.finish(), MergedAggregate::Groups(vec![
            Group { key: vec![], measures: vec![Value::Int64(0)] },
        ]));
    }

    #[test]
    fn merges_overlapping_groups_before_narrowing_integer_sums() {
        use crate::query::MeasureFragment::{IntegerSum, Value as Scalar};
        let shape = Shape::Aggregate {
            group_by: vec!["key".into()],
            measures: vec![Measure::Count, Measure::Sum("n".into()), Measure::Min("n".into()), Measure::Max("n".into())],
        };
        let group = |key, count, sum, min, max| GroupFragment {
            key: vec![Value::Int64(key)],
            measures: vec![Scalar(Value::Int64(count)), sum, Scalar(min), Scalar(max)],
        };
        let mut merger = AggregateMerger::new(&shape).unwrap();
        let state = &mut Workspace::default();
        merger.push(AggregateFragment::Groups(vec![
            group(2, 1, Scalar(Value::Null), Value::Null, Value::Null),
            group(1, 2, IntegerSum(i128::from(i64::MAX) + 10), Value::Int64(10), Value::Int64(i64::MAX)),
        ]), state).unwrap();
        merger.push(AggregateFragment::Groups(vec![
            group(1, 1, IntegerSum(-11), Value::Int64(-11), Value::Int64(-11)),
        ]), state).unwrap();
        assert_eq!(merger.finish(), MergedAggregate::Groups(vec![
            Group { key: vec![Value::Int64(1)], measures: vec![
                Value::Int64(3), Value::Int64(i64::MAX - 1), Value::Int64(-11), Value::Int64(i64::MAX),
            ] },
            Group { key: vec![Value::Int64(2)], measures: vec![Value::Int64(1), Value::Null, Value::Null, Value::Null] },
        ]));
    }

    #[test]
    fn pages_put_keys_together_as_one_fold_does() {
        use crate::query::MeasureFragment::Value as Scalar;
        let shape = Shape::Aggregate {
            group_by: vec!["key".into()], measures: vec![Measure::Min("n".into()), Measure::Max("n".into())],
        };
        let decimal = |scale, unscaled| Value::Decimal { scale, unscaled };
        let page = |key: Value, least: Value, greatest: Value| AggregateFragment::Groups(vec![GroupFragment {
            key: vec![key], measures: vec![Scalar(least), Scalar(greatest)],
        }]);
        let mut merger = AggregateMerger::new(&shape).unwrap();
        let state = &mut Workspace::default();
        merger.push(page(decimal(1, 125), decimal(1, 20), decimal(1, 20)), state).unwrap();
        merger.push(page(decimal(2, 1250), decimal(2, 200), decimal(2, 200)), state).unwrap();
        merger.push(page(decimal(2, 1250), decimal(2, 150), decimal(2, 300)), state).unwrap();
        // 12.5 is 12.50, and 1.50 is below 2.0. A derived order would compare the scales first.
        let merged = merger.finish();
        let MergedAggregate::Groups(groups) = &merged else { panic!("Expected groups") };
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].measures, [decimal(2, 150), decimal(2, 300)]);
    }

    /// The two profiles: a typed group keeps the two zeros apart, and a SQL group holds both. In each, every NaN is one.
    #[test]
    fn a_typed_group_keeps_the_two_zeros_apart_and_a_sql_group_joins_them() {
        use crate::model::F64;
        use rtdb_storage_encoding::order::{OrderKey, TotalF64};

        let float = |value| Value::Float64(F64(value));
        let nan = f64::from_bits(f64::NAN.to_bits() | 1);
        let floats = [(0, -0.0), (1, 0.0), (2, f64::NAN), (2, nan), (3, 1.0), (4, -1.0), (5, f64::INFINITY)];
        for (at, left) in floats {
            for (other, right) in floats {
                let keys = [left, right].map(|value| group_key(vec![float(value)]).unwrap());
                assert_eq!(keys[0] == keys[1], at == other, "{left} {right}");
                let sql = OrderKey::Float(TotalF64::new(left)).same_sql_group(&OrderKey::Float(TotalF64::new(right)));
                assert_eq!(sql, at == other || (left == 0.0 && right == 0.0), "{left} {right}");
            }
        }

        let shape = Shape::Aggregate { group_by: vec!["key".into()], measures: vec![Measure::Count] };
        let page = |key| AggregateFragment::Groups(vec![GroupFragment {
            key: vec![float(key)], measures: vec![MeasureFragment::Value(Value::Int64(2))],
        }]);
        let mut merger = AggregateMerger::new(&shape).unwrap();
        let state = &mut Workspace::default();
        for key in [nan, 0.0, -0.0, f64::NAN] { merger.push(page(key), state).unwrap(); }
        let MergedAggregate::Groups(groups) = merger.finish() else { panic!("Expected groups") };
        let group = |key, count| Group { key: vec![float(key)], measures: vec![Value::Int64(count)] };
        assert_eq!(groups, [group(-0.0, 2), group(0.0, 2), group(f64::NAN, 4)]);
    }

    #[test]
    fn a_distinct_bound_counts_overlaps_once_and_refuses_the_whole_page() {
        let shape = Shape::Aggregate { group_by: vec!["key".into()], measures: vec![Measure::Count] };
        let page = |keys: Vec<Value>| AggregateFragment::Groups(keys.into_iter().map(|key| GroupFragment {
            key: vec![key], measures: vec![MeasureFragment::Value(Value::Int64(1))],
        }).collect());
        let mut merger = AggregateMerger::new(&shape).unwrap();
        let state = &mut Workspace::default();
        assert!(merger.push_bounded(page(vec![Value::Null]), 1, state).unwrap());
        let held = state.charged();
        assert!(!merger.push_bounded(page(vec![Value::Null, Value::Int64(1)]), 1, state).unwrap());
        assert_eq!(state.charged(), held);
        assert!(merger.push_bounded(page(vec![Value::Null, Value::Null]), 1, state).unwrap());
        assert_eq!(state.charged(), held);
        assert_eq!(merger.finish(), MergedAggregate::Groups(vec![
            Group { key: vec![Value::Null], measures: vec![Value::Int64(3)] },
        ]));
    }

    #[test]
    fn a_malformed_group_page_preserves_the_previous_result() {
        let shape = Shape::Aggregate { group_by: vec![], measures: vec![Measure::Count] };
        let group = |count| GroupFragment {
            key: vec![],
            measures: vec![MeasureFragment::Value(Value::Int64(count))],
        };
        let mut merger = AggregateMerger::new(&shape).unwrap();
        let state = &mut Workspace::default();
        merger.push(AggregateFragment::Groups(vec![group(1)]), state).unwrap();
        let held = state.charged();
        assert!(merger.push(AggregateFragment::Groups(vec![group(2), group(-1)]), state).is_err());
        assert_eq!(state.charged(), held);
        assert_eq!(merger.finish(), MergedAggregate::Groups(vec![
            Group { key: vec![], measures: vec![Value::Int64(1)] },
        ]));
    }

    #[test]
    fn a_page_past_the_byte_budget_refuses_whole_and_1025_small_groups_do_not() {
        let shape = Shape::Aggregate { group_by: vec!["key".into()], measures: vec![Measure::Count] };
        let page = |keys: Vec<String>| AggregateFragment::Groups(keys.into_iter().map(|key| GroupFragment {
            key: vec![Value::Utf8(key)], measures: vec![MeasureFragment::Value(Value::Int64(1))],
        }).collect());
        let small = |from: usize, to: usize| page((from..to).map(|at| format!("{at:04}")).collect());
        let mut state = Workspace::default();
        let mut merger = AggregateMerger::new(&shape).unwrap();
        assert!(merger.push_bounded(small(0, 1024), 8191, &mut state).unwrap());
        let held = state.charged();
        assert!(merger.push_bounded(small(1024, 1025), 8191, &mut state).unwrap());
        assert_eq!(state.charged() - held, held / 1024);

        let mut state = Workspace::new(1 << 20);
        let mut merger = AggregateMerger::new(&shape).unwrap();
        assert!(merger.push_bounded(small(0, 1), 8191, &mut state).unwrap());
        let held = state.charged();
        let huge = (0..4).map(|at| format!("{at}{}", "k".repeat(512 << 10))).collect();
        assert!(merger.push_bounded(page(huge), 8191, &mut state).is_err());
        assert_eq!(state.charged(), held);
        assert_eq!(merger.finish(), MergedAggregate::Groups(vec![
            Group { key: vec![Value::Utf8("0000".into())], measures: vec![Value::Int64(1)] },
        ]));
    }
}
