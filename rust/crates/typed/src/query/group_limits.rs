//! Group widths, fragment arithmetic and the cost of committing a page.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The two extrema share one admissible domain.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: whole_answer
pub(super) enum Operation { Count, Sum, Extreme }

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: whole_answer
pub(super) enum Term { Wide, Null, Nonnegative, Negative, Float, Ordered, Unordered }

/// One output term of a group: a key column or a measure, by position.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum GroupTerm {
    Key(usize),
    Measure(usize),
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct GroupOrder {
    pub term: GroupTerm,
    pub descending: bool,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CountRefusal {
    NegativeFragment,
    Overflow,
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct SumOverflow;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Negative <==> value < 0,
    out is Nonnegative <==> 0 <= value,
))]
pub(super) fn integer_term(value: i64) -> Term {
    if value < 0 { Term::Negative } else { Term::Nonnegative }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepted(op, term, fragment),
))]
pub(super) fn accepts(op: Operation, term: Term, fragment: bool) -> bool {
    match op {
        Operation::Count => match term {
            Term::Nonnegative => true,
            Term::Wide | Term::Null | Term::Negative | Term::Float | Term::Ordered | Term::Unordered => false,
        },
        Operation::Sum => match term {
            Term::Null => true,
            Term::Wide => fragment,
            Term::Nonnegative | Term::Negative | Term::Float => !fragment,
            Term::Ordered | Term::Unordered => false,
        },
        Operation::Extreme => match term {
            Term::Wide | Term::Unordered => false,
            Term::Null | Term::Nonnegative | Term::Negative | Term::Float | Term::Ordered => true,
        },
    }
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: whole_answer = RTDB.Read.WholeAggregate.Admission.accepts
pub(super) open spec fn accepted(op: Operation, term: Term, fragment: bool) -> bool {
    match op {
        Operation::Count => term is Nonnegative,
        Operation::Sum => term is Null || (if fragment { term is Wide }
            else { term is Nonnegative || term is Negative || term is Float }),
        Operation::Extreme => !(term is Wide) && !(term is Unordered),
    }
}

pub open spec fn exact(fragment: Option<i128>) -> Option<int> {
    match fragment {
        None => None,
        Some(n) => Some(n as int),
    }
}

// lean-link: whole_answer = RTDB.Query.Aggregates.combine
pub open spec fn merge_sum_spec(left: Option<int>, right: Option<int>) -> Option<int> {
    match left {
        None => right,
        Some(a) => match right {
            None => Some(a),
            Some(b) => Some(a + b),
        },
    }
}

pub open spec fn addresses(order: GroupOrder, keys: usize, measures: usize) -> bool {
    match order.term {
        GroupTerm::Key(at) => at < keys,
        GroupTerm::Measure(at) => at < measures,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(total) => total == held + incoming,
        None => held + incoming > u64::MAX,
    },
))]
pub(super) fn merge_count(held: u64, incoming: u64) -> Option<u64> {
    held.checked_add(incoming)
}

/// A fresh group starts at zero. Reject a malformed fragment even if the total would fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Ok(total) => incoming >= 0 && total == held + incoming,
        Err(CountRefusal::NegativeFragment) => incoming < 0,
        Err(CountRefusal::Overflow) => incoming >= 0 && held + incoming > i64::MAX,
    },
))]
pub(super) fn merge_group_count(held: i64, incoming: i64) -> Result<i64, CountRefusal> {
    if incoming < 0 { return Err(CountRefusal::NegativeFragment); }
    match held.checked_add(incoming) {
        Some(total) => Ok(total),
        None => Err(CountRefusal::Overflow),
    }
}

/// Both empty and zero survive page boundaries. Narrowing to a scalar happens only at finish.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Ok(total) => exact(total) == merge_sum_spec(exact(left), exact(right)),
        Err(_) => match merge_sum_spec(exact(left), exact(right)) {
            None => false,
            Some(n) => n < i128::MIN || n > i128::MAX,
        },
    },
))]
pub(super) fn merge_sum(left: Option<i128>, right: Option<i128>) -> Result<Option<i128>, SumOverflow> {
    match (left, right) {
        (None, _) => Ok(right),
        (Some(_), None) => Ok(left),
        (Some(a), Some(b)) => match a.checked_add(b) {
            Some(total) => Ok(Some(total)),
            None => Err(SumOverflow),
        },
    }
}

/// Every term must address its own vector, even in an empty result.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => forall|i: int| 0 <= i < order@.len() ==> addresses(#[trigger] order@[i], keys, measures),
        Some(at) => {
            &&& at < order@.len() && !addresses(order@[at as int], keys, measures)
            &&& forall|i: int| 0 <= i < at ==> addresses(#[trigger] order@[i], keys, measures)
        },
    },
))]
pub(super) fn first_invalid(order: &[GroupOrder], keys: usize, measures: usize) -> Option<usize> {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= order@.len(),
            forall|i: int| 0 <= i < at ==> addresses(#[trigger] order@[i], keys, measures),
        decreases order@.len() - at,
    ))]
    while at < order.len() {
        let outside = match order[at].term {
            GroupTerm::Key(column) => column >= keys,
            GroupTerm::Measure(column) => column >= measures,
        };
        if outside { return Some(at); }
        at += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (keys == width.0 && measures == width.1),
))]
pub(super) fn matches_width(keys: usize, measures: usize, width: (usize, usize)) -> bool {
    keys == width.0 && measures == width.1
}

/// Called only for keys absent from both the page updates and the committed groups.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(next) => next == distinct + 1 && next <= limit,
        None => distinct >= limit,
    },
))]
pub(super) fn next_distinct(distinct: usize, limit: usize) -> Option<usize> {
    if distinct < limit { Some(distinct + 1) } else { None }
}

/// Return both the scratch space and the old slots, retaining the new slots once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ({
        let held = if pending as int + replaced as int <= u64::MAX {
            pending as int + replaced as int
        } else { u64::MAX as int };
        out as int == if held >= added { held - added } else { 0int }
    }),
))]
pub(super) fn released(pending: u64, replaced: u64, added: u64) -> u64 {
    pending.saturating_add(replaced).saturating_sub(added)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn count_limits_are_inclusive_and_empty_sums_differ_from_zero() {
        assert_eq!(merge_count(u64::MAX - 1, 1), Some(u64::MAX));
        assert_eq!(merge_count(u64::MAX, 1), None);
        assert_eq!(merge_group_count(1, -1), Err(CountRefusal::NegativeFragment));
        assert_eq!(merge_group_count(i64::MAX, 0), Ok(i64::MAX));
        assert_eq!(merge_group_count(i64::MAX, 1), Err(CountRefusal::Overflow));
        assert_eq!(merge_sum(None, None), Ok(None));
        assert_eq!(merge_sum(Some(1), Some(-1)), Ok(Some(0)));
        assert_eq!(merge_sum(None, Some(i128::MIN)), Ok(Some(i128::MIN)));
        assert_eq!(merge_sum(Some(i128::MAX), None), Ok(Some(i128::MAX)));
        assert_eq!(merge_sum(Some(i128::MAX), Some(1)), Err(SumOverflow));
        assert_eq!(merge_sum(Some(i128::MIN), Some(-1)), Err(SumOverflow));
    }

    #[test]
    fn the_first_bad_term_is_relative_to_its_own_vector() {
        let order = [GroupTerm::Key(0), GroupTerm::Measure(2), GroupTerm::Key(1)]
            .map(|term| GroupOrder { term, descending: true });
        assert_eq!(first_invalid(&order, 0, 3), Some(0));
        assert_eq!(first_invalid(&order, 2, 2), Some(1));
        assert_eq!(first_invalid(&order, 1, 3), Some(2));
        assert_eq!(first_invalid(&order, 2, 3), None);
        assert!(matches_width(2, 3, (2, 3)));
        assert!(!matches_width(2, 3, (3, 2)));
    }

    #[test]
    fn committing_at_the_limit_keeps_just_the_new_slots() {
        assert_eq!(next_distinct(2, 3), Some(3));
        assert_eq!(next_distinct(3, 3), None);
        assert_eq!(next_distinct(usize::MAX, usize::MAX), None);
        assert_eq!(released(8, 3, 4), 7);
        assert_eq!(released(u64::MAX, 1, 4), u64::MAX - 4);
        assert_eq!(released(8, 3, 12), 0);
    }
}
