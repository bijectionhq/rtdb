//! How many first rows a bounded sort wants of the operators beneath it.
//!
//! An index that knows the number stops once it has found so many rows for certain. A number that is too small loses rows,
//! and so does one that is handed beneath an operator that drops rows: the index would stop at rows that no page shows.
//! [`rows_wanted`] gives the number and [`beneath`] says where it still holds. Verus area `bound_reach` checks the code.
//! `side_index` reads the plan.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An operator between the sort and the index.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Step {
    /// A projection, an extension or a rename. Each row of the input gives one row in its place.
    Computes,
    Filter,
    /// `narrowed` says that the scan has a test of its own or reads chosen keys only.
    Scan { narrowed: bool },
}

#[cfg(verus_keep_ghost)]
verus! {

/// Each row that goes into the operator comes out of it.
pub open spec fn keeps_rows(step: Step) -> bool {
    match step {
        Step::Computes => true,
        Step::Filter => false,
        Step::Scan { narrowed } => !narrowed,
    }
}

}

/// The first rows that hold the page of `fetch` rows after `offset`, or `None` where their number is too large.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some == (offset + fetch <= usize::MAX),
        out matches Some(rows) ==> rows == offset + fetch,
))]
pub fn rows_wanted(offset: usize, fetch: usize) -> Option<usize> {
    if fetch > usize::MAX - offset { None } else { Some(offset + fetch) }
}

/// How many first rows are wanted of the input of `step`, when `wanted` are of its output. `None` is every row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if keeps_rows(step) { wanted } else { None::<usize> }),
))]
pub fn beneath(step: Step, wanted: Option<usize>) -> Option<usize> {
    match step {
        Step::Computes => wanted,
        Step::Filter => None,
        Step::Scan { narrowed } => if narrowed { None } else { wanted },
    }
}

/// How a node changes the ordering request for each of its inputs.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum OrderStep<K> {
    Sort(K, Option<usize>),
    /// A finite fetch whose prefix length is unknown until execution.
    BoundedWithoutCount(K),
    Filter,
    Project(K),
    Stop,
}

/// A row bound always travels with the keys of the sort that supplied it.
/// A nearer sort replaces both, even if it is unbounded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match step {
        OrderStep::Sort(keys, count) => Some((keys, count)),
        OrderStep::BoundedWithoutCount(keys) => Some((keys, None::<usize>)),
        OrderStep::Filter => match outer {
            Some((keys, _)) => Some((keys, None::<usize>)),
            None => None,
        },
        OrderStep::Project(translated) => match outer {
            Some((_, count)) => Some((translated, count)),
            None => None,
        },
        OrderStep::Stop => None,
    },
))]
pub(crate) fn child_order<K>(outer: Option<(K, Option<usize>)>, step: OrderStep<K>) -> Option<(K, Option<usize>)> {
    match (step, outer) {
        (OrderStep::Sort(keys, count), _) => Some((keys, count)),
        (OrderStep::BoundedWithoutCount(keys), _) => Some((keys, None)),
        (OrderStep::Filter, Some((keys, count))) => Some((keys, beneath(Step::Filter, count))),
        (OrderStep::Project(keys), Some((_, count))) => Some((keys, beneath(Step::Computes, count))),
        (OrderStep::Stop, _) | (OrderStep::Filter, None) | (OrderStep::Project(_), None) => None,
    }
}

/// A signed or unsigned SQL integer bounds a page only if it fits without truncation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (0 <= count && count <= usize::MAX),
        out matches Some(rows) ==> rows == count,
))]
fn row_count(count: i128) -> Option<usize> {
    if count < 0 || count > usize::MAX as i128 { None } else { Some(count as usize) }
}

/// An omitted offset starts at zero.
/// An unresolved offset cannot bound a scan.
/// Check both operands before adding so a negative one cannot cancel an oversized one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (fetch is Some && 0 <= fetch->0
            && (offset is None || ((offset->0) is Some && 0 <= (offset->0)->0))
            && (if offset is None { 0int } else { (offset->0)->0 as int }) + fetch->0 <= usize::MAX),
        out is Some ==> out->0 == (if offset is None { 0int } else { (offset->0)->0 as int }) + fetch->0,
))]
pub fn literal_rows(offset: Option<Option<i128>>, fetch: Option<i128>) -> Option<usize> {
    let start = match offset {
        None => 0,
        Some(None) => return None,
        Some(Some(rows)) => rows,
    };
    let count = match fetch {
        None => return None,
        Some(count) => count,
    };
    match (row_count(start), row_count(count)) {
        (Some(skip), Some(take)) => rows_wanted(skip, take),
        _ => None,
    }
}

/// A point restriction can discard index candidates even without a predicate.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if predicates == 0 && !points { wanted } else { None::<usize> }),
))]
pub fn scan_rows(predicates: usize, points: bool, wanted: Option<usize>) -> Option<usize> {
    beneath(Step::Scan { narrowed: predicates != 0 || points }, wanted)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_nearer_sort_can_restore_a_bound_below_a_filter() {
        let sorted = child_order(None, OrderStep::Sort(7, Some(11)));
        let projected = child_order(sorted, OrderStep::Project(9));
        assert_eq!(projected, Some((9, Some(11))));
        let filtered = child_order(projected, OrderStep::Filter);
        assert_eq!(filtered, Some((9, None)));
        assert_eq!(child_order(filtered, OrderStep::Project(8)), Some((8, None)));
        assert_eq!(child_order(filtered, OrderStep::Sort(4, Some(0))), Some((4, Some(0))));
        assert_eq!(child_order(sorted, OrderStep::Sort(4, None)), Some((4, None)));
        assert_eq!(child_order(sorted, OrderStep::Stop), None);
        assert_eq!(child_order(None, OrderStep::Project(8)), None);
    }

    #[test]
    fn a_page_wants_the_rows_before_it_too() {
        assert_eq!((rows_wanted(2, 3), rows_wanted(usize::MAX, 1), rows_wanted(usize::MAX, 0)), (Some(5), None, Some(usize::MAX)));
    }

    #[test]
    fn signed_page_operands_must_fit_individually() {
        let max = usize::MAX as i128;
        assert_eq!(literal_rows(Some(Some(-1)), Some(max + 1)), None);
        assert_eq!(literal_rows(Some(Some(max + 1)), Some(-1)), None);
        assert_eq!(literal_rows(Some(Some(0)), Some(max)), Some(usize::MAX));
        assert_eq!(literal_rows(Some(Some(max)), Some(0)), Some(usize::MAX));
        assert_eq!(literal_rows(None, Some(i128::MAX)), None);
        assert_eq!(literal_rows(Some(Some(i128::MIN)), Some(0)), None);
    }

    #[test]
    fn only_a_resolved_page_and_an_unrestricted_scan_bound_the_index() {
        assert_eq!(literal_rows(None, Some(4)), Some(4));
        assert_eq!(literal_rows(Some(None), Some(4)), None);
        assert_eq!(literal_rows(Some(Some(5)), None), None);
        assert_eq!(literal_rows(Some(Some(usize::MAX as i128)), Some(1)), None);
        let wanted = literal_rows(Some(Some(5)), Some(4));
        assert_eq!(scan_rows(0, false, wanted), Some(9));
        assert_eq!(scan_rows(0, true, wanted), None);
        assert_eq!(scan_rows(1, false, wanted), None);
    }

    #[test]
    fn an_operator_that_drops_rows_wants_every_row() {
        assert_eq!(beneath(Step::Computes, Some(5)), Some(5));
        assert_eq!(beneath(Step::Scan { narrowed: false }, Some(5)), Some(5));
        assert_eq!((beneath(Step::Filter, Some(5)), beneath(Step::Scan { narrowed: true }, Some(5))), (None, None));
    }
}

/// A filter removes the row cutoff but preserves the fact that a bounded sort requested the order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match *step {
        OrderStep::Sort(_, Some(rows)) => rows > 0,
        OrderStep::Filter | OrderStep::Project(_) => outer,
        OrderStep::BoundedWithoutCount(_) => true,
        OrderStep::Stop | OrderStep::Sort(_, None) => false,
    },
))]
pub(crate) fn bounded_sort_step<K>(step: &OrderStep<K>, outer: bool) -> bool {
    match step {
        OrderStep::Sort(_, Some(rows)) => *rows > 0,
        OrderStep::Filter | OrderStep::Project(_) => outer,
        OrderStep::BoundedWithoutCount(_) => true,
        OrderStep::Stop | OrderStep::Sort(_, None) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match source { Some(value) => value, None => original },
))]
pub(crate) fn substitution_step<T>(source: Option<T>, original: T) -> T {
    match source {
        Some(expression) => expression,
        None => original,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn filters_keep_bounded_order_but_nearer_sorts_replace_it() {
    assert!(bounded_sort_step(&OrderStep::<()>::Filter, true));
    let parameterized = OrderStep::BoundedWithoutCount(7);
    assert!(bounded_sort_step(&parameterized, false));
    assert_eq!(child_order(Some((1, Some(4))), parameterized), Some((7, None)));
    assert!(!bounded_sort_step(&OrderStep::Sort((), Some(0)), true));
    assert!(bounded_sort_step(&OrderStep::Sort((), Some(1)), false));
    assert!(!bounded_sort_step(&OrderStep::Sort((), None), true));
    assert_eq!(substitution_step(Some(1), 2), 1);
    assert_eq!(substitution_step(None, 2), 2);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match translated { Some(keys) => OrderStep::Project(keys), None => OrderStep::Stop },
))]
pub(crate) fn projected_order_step<K>(translated: Option<K>) -> OrderStep<K> {
    match translated {
        Some(keys) => OrderStep::Project(keys),
        None => OrderStep::Stop,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match fetch { Some(n) => if n > 0 { Some(n) } else { None }, None => None },
))]
pub(crate) fn positive_fetch_step(fetch: Option<i128>) -> Option<i128> {
    match fetch {
        Some(n) if n > 0 => Some(n),
        _ => None,
    }
}

/// A parameter or a positive fetch with an unresolved offset still requests bounded ordering.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if (parameter || positive) && count is None {
        OrderStep::BoundedWithoutCount(keys)
    } else {
        OrderStep::Sort(keys, count)
    },
))]
pub(crate) fn sort_limit_step<K>(keys: K, parameter: bool, positive: bool, count: Option<usize>) -> OrderStep<K> {
    if (parameter || positive) && count.is_none() {
        OrderStep::BoundedWithoutCount(keys)
    } else {
        OrderStep::Sort(keys, count)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if volatile { None } else { Some(predicate) },
))]
pub(crate) fn filter_step<T>(predicate: T, volatile: bool) -> Option<T> {
    if volatile { None } else { Some(predicate) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (definition_reused && body_reused),
))]
pub(crate) fn reuse_let_step(definition_reused: bool, body_reused: bool) -> bool {
    definition_reused && body_reused
}

/// A name match alone cannot redirect a reference to a shadowing definition.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !unchanged && !identical ==> call_requires(equal, ()),
    ensures
        unchanged ==> !out,
        !unchanged && identical ==> out,
        !unchanged && !identical ==> call_ensures(equal, (), out),
))]
pub(crate) fn rebind_step<F: FnOnce() -> bool>(unchanged: bool, identical: bool, equal: F) -> bool {
    !unchanged && (identical || equal())
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn unknown_bounds_preserve_sort_intent_and_volatile_filters_stay_local() {
    assert_eq!(positive_fetch_step(Some(0)), None);
    assert_eq!(positive_fetch_step(Some(-1)), None);
    assert_eq!(positive_fetch_step(Some(3)), Some(3));
    assert!(matches!(sort_limit_step(1, true, false, None), OrderStep::BoundedWithoutCount(1)));
    assert!(matches!(sort_limit_step(2, false, true, None), OrderStep::BoundedWithoutCount(2)));
    assert!(matches!(sort_limit_step(3, false, true, Some(4)), OrderStep::Sort(3, Some(4))));
    assert!(matches!(sort_limit_step(4, false, false, None), OrderStep::Sort(4, None)));
    assert_eq!(filter_step(5, true), None);
    assert_eq!(filter_step(5, false), Some(5));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn unchanged_bindings_skip_equality_and_shadowing_requires_a_matching_definition() {
    assert!(!rebind_step(true, false, || panic!()));
    assert!(rebind_step(false, true, || panic!()));
    assert!(rebind_step(false, false, || true));
    assert!(!rebind_step(false, false, || false));
    assert!(reuse_let_step(true, true));
    assert!(!reuse_let_step(true, false));
    assert!(!reuse_let_step(false, true));
}
