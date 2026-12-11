use std::collections::BTreeMap;

use rtdb_value::error::{Anomaly, IncorrectKind, Kind, Result};

use super::{AggregateFragment, F64, Group, GroupFragment, Measure, MeasureFragment, Shape, Value};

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
pub struct AggregateMerger<'a>(State<'a>);

enum State<'a> {
    Count(u64),
    Groups {
        key_width: usize,
        measures: &'a [Measure],
        groups: BTreeMap<Vec<Value>, Vec<MeasureFragment>>,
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
                let kind = Kind::Incorrect(IncorrectKind::InvalidPredicate);
                return Err(Anomaly::from_code(kind.code(), "A paged aggregate requires a count or grouped shape"));
            }
        }))
    }

    /// Merge one page, leaving the accumulated result intact if the fragment is invalid.
    pub fn push(&mut self, fragment: AggregateFragment) -> Result<()> {
        match (&mut self.0, fragment) {
            (State::Count(total), AggregateFragment::Count(count)) => {
                *total = total.checked_add(count).ok_or_else(overflow)?;
            }
            (State::Groups { key_width, measures, groups }, AggregateFragment::Groups(page)) => {
                let mut updates = BTreeMap::new();
                for GroupFragment { key, measures: terms } in page {
                    if key.len() != *key_width || terms.len() != measures.len() {
                        return Err(invalid_fragment());
                    }
                    let slots = updates.entry(key.clone()).or_insert_with(|| {
                        groups.get(&key).cloned().unwrap_or_else(|| {
                            vec![MeasureFragment::Value(Value::Null); measures.len()]
                        })
                    });
                    for ((slot, term), measure) in slots.iter_mut().zip(terms).zip(measures.iter()) {
                        *slot = combine(measure, slot, term)?;
                    }
                }
                groups.extend(updates);
            }
            _ => return Err(invalid_fragment()),
        }
        Ok(())
    }

    /// Return the count or the groups in key order.
    /// Integer sums are narrowed to Int64 only after merging all pages.
    pub fn finish(self) -> MergedAggregate {
        match self.0 {
            State::Count(count) => MergedAggregate::Count(count),
            State::Groups { groups, .. } => MergedAggregate::Groups(groups.into_iter()
                .map(|(key, measures)| GroupFragment { key, measures }.into_group())
                .collect()),
        }
    }
}

fn invalid_fragment() -> Anomaly {
    Anomaly::from_code(crate::errors::ORDERED_SUMMARY, "A section fragment does not match the requested aggregate")
}

fn overflow() -> Anomaly {
    Anomaly::from_code(crate::errors::ORDERED_SUMMARY, "A section aggregate accumulator overflowed")
}

fn combine(measure: &Measure, left: &MeasureFragment, right: MeasureFragment) -> Result<MeasureFragment> {
    use MeasureFragment::{IntegerSum, Value as Scalar};

    Ok(match (measure, left, right) {
        (Measure::Count, Scalar(Value::Null), Scalar(Value::Int64(right))) if right >= 0 => Scalar(Value::Int64(right)),
        (Measure::Count, Scalar(Value::Int64(left)), Scalar(Value::Int64(right))) if right >= 0 => {
            Scalar(Value::Int64(left.checked_add(right).ok_or_else(overflow)?))
        }
        (Measure::Sum(_), IntegerSum(left), IntegerSum(right)) => {
            IntegerSum(left.checked_add(right).ok_or_else(overflow)?)
        }
        (Measure::Sum(_), Scalar(Value::Float64(left)), Scalar(Value::Float64(right))) => {
            Scalar(Value::Float64(F64(left.0 + right.0)))
        }
        (Measure::Sum(_), Scalar(Value::Null), term @ (IntegerSum(_) | Scalar(Value::Float64(_) | Value::Null))) => term,
        (Measure::Sum(_), term @ (IntegerSum(_) | Scalar(Value::Float64(_))), Scalar(Value::Null)) => term.clone(),
        (Measure::Min(_) | Measure::Max(_), Scalar(Value::Null), Scalar(value)) => Scalar(value),
        (Measure::Min(_) | Measure::Max(_), Scalar(value), Scalar(Value::Null)) => Scalar(value.clone()),
        (Measure::Min(_), Scalar(left), Scalar(right)) => Scalar(std::cmp::min(left, &right).clone()),
        (Measure::Max(_), Scalar(left), Scalar(right)) => Scalar(std::cmp::max(left, &right).clone()),
        _ => return Err(invalid_fragment()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merges_overlapping_groups_before_narrowing_integer_sums() {
        use MeasureFragment::{IntegerSum, Value as Scalar};
        let shape = Shape::Aggregate {
            group_by: vec!["key".into()],
            measures: vec![Measure::Count, Measure::Sum("n".into()), Measure::Min("n".into()), Measure::Max("n".into())],
        };
        let group = |key, count, sum, min, max| GroupFragment {
            key: vec![Value::Int64(key)],
            measures: vec![Scalar(Value::Int64(count)), sum, Scalar(min), Scalar(max)],
        };
        let mut merger = AggregateMerger::new(&shape).unwrap();
        merger.push(AggregateFragment::Groups(vec![
            group(2, 1, Scalar(Value::Null), Value::Null, Value::Null),
            group(1, 2, IntegerSum(i128::from(i64::MAX) + 10), Value::Int64(10), Value::Int64(i64::MAX)),
        ])).unwrap();
        merger.push(AggregateFragment::Groups(vec![
            group(1, 1, IntegerSum(-11), Value::Int64(-11), Value::Int64(-11)),
        ])).unwrap();
        assert_eq!(merger.finish(), MergedAggregate::Groups(vec![
            Group { key: vec![Value::Int64(1)], measures: vec![
                Value::Int64(3), Value::Int64(i64::MAX - 1), Value::Int64(-11), Value::Int64(i64::MAX),
            ] },
            Group { key: vec![Value::Int64(2)], measures: vec![Value::Int64(1), Value::Null, Value::Null, Value::Null] },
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
        merger.push(AggregateFragment::Groups(vec![group(1)])).unwrap();
        assert!(merger.push(AggregateFragment::Groups(vec![group(2), group(-1)])).is_err());
        assert_eq!(merger.finish(), MergedAggregate::Groups(vec![
            Group { key: vec![], measures: vec![Value::Int64(1)] },
        ]));
    }
}
