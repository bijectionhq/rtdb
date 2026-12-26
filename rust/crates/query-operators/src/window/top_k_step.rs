//! Top-k numeric key admission, stable positions, heap growth and memory charges.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn can_push(held: usize, limit: usize) -> bool { held < limit }
pub open spec fn rank(index: usize) -> int { index + 1 }
pub open spec fn funded(total: usize, budget: usize) -> bool { total <= budget }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (expected_float == is_float),
))]
pub(crate) fn numeric_kind(expected_float: bool, is_float: bool) -> bool {
    expected_float == is_float
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rows > 0),
))]
pub(crate) fn nonempty(rows: usize) -> bool {
    rows > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (can_push(held, limit)),
))]
pub(crate) fn has_room(held: usize, limit: usize) -> bool {
    held < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (held == capacity),
))]
pub(crate) fn needs_growth(held: usize, capacity: usize) -> bool {
    held == capacity
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires seen + row <= usize::MAX,
    ensures out == seen + row,
))]
pub(crate) fn input_position(seen: usize, row: usize) -> usize {
    seen + row
}

/// A missing key invalidates the whole page.
/// Later partition callbacks can neither reopen it nor add a row from it.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        (*old(progress) matches Some(end) ==> seen + row < end),
        (*old(progress)) is Some ==> call_requires(read, ()),
    ensures
        out is Some <==> (*final(progress)) is Some,
        out is None ==> ((*old(progress)) is None || call_ensures(read, (), Option::<K>::None)),
        out matches Some((key, position)) ==> {
            &&& *final(progress) == *old(progress)
            &&& (*old(progress) matches Some(end) ==> position < end)
            &&& call_ensures(read, (), Some(key))
            &&& position == seen + row
        },
))]
pub(super) fn candidate_order<K, F: FnOnce() -> Option<K>>(
    progress: &mut Option<usize>, seen: usize, row: usize, read: F,
) -> Option<(K, usize)> {
    if progress.is_none() { return None; }
    match read() {
        Some(key) => Some((key, input_position(seen, row))),
        None => {
            *progress = None;
            None
        }
    }
}

/// An incompatible layout or a memory refusal reopens the ordinary window.
/// Every other refusal keeps its identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match outcome {
        Ok(selected) => out == Ok::<Option<T>, E>(selected),
        Err((memory, error)) => if memory { out == Ok::<Option<T>, E>(None) } else { out == Err::<Option<T>, E>(error) },
    },
))]
pub(super) fn selection<T, E>(outcome: Result<Option<T>, (bool, E)>) -> Result<Option<T>, E> {
    match outcome {
        Ok(selected) => Ok(selected),
        Err((true, _)) => Ok(None),
        Err((false, error)) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < i64::MAX,
    ensures out == rank(index),
))]
pub(crate) fn ordinal(index: usize) -> i64 {
    index as i64 + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> current + additional <= usize::MAX,
        out matches Some(total) ==> total == current + additional,
))]
pub(crate) fn reserved(current: usize, additional: usize) -> Option<usize> {
    current.checked_add(additional)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (funded(total, budget)),
))]
pub(crate) fn fits(total: usize, budget: usize) -> bool {
    total <= budget
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 2 * size <= usize::MAX,
    ensures out == 2 * size,
))]
pub(crate) fn double_charge(size: usize) -> usize {
    2 * size
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Inventory {
    Cover(usize),
    OverBudget,
    Overflow,
}

/// A charge that cannot be represented is a size error even when it also exceeds the sort budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Overflow <==> held + extra > usize::MAX,
        out is OverBudget <==> budget < held + extra <= usize::MAX,
        out is Cover <==> held + extra <= budget,
        out matches Inventory::Cover(total) ==> total == held + extra,
))]
pub(crate) fn inventory(held: usize, extra: usize, budget: usize) -> Inventory {
    match reserved(held, extra) {
        None => Inventory::Overflow,
        Some(total) => if fits(total, budget) { Inventory::Cover(total) } else { Inventory::OverBudget },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn one_missing_key_prevents_all_further_selection_on_the_page() {
        let mut progress = Some(13);
        assert_eq!(candidate_order(&mut progress, 10, 0, || Some(42)), Some((42, 10)));
        assert_eq!(progress, Some(13));
        assert_eq!(candidate_order(&mut progress, 10, 1, || None::<u8>), None);
        let mut read = false;
        assert_eq!(candidate_order(&mut progress, 10, 2, || { read = true; Some(23) }), None);
        assert!(!read);
        assert_eq!(progress, None);
    }

    #[test]
    fn a_completed_window_keeps_its_identity_and_only_memory_errors_reopen() {
        assert_eq!(selection::<_, u8>(Ok(Some(15))), Ok(Some(15)));
        assert_eq!(selection::<usize, u8>(Ok(None)), Ok(None));
        assert_eq!(selection::<usize, _>(Err((true, 22))), Ok(None));
        assert_eq!(selection::<usize, _>(Err((false, 31))), Err(31));
    }

    #[test]
    fn inventory_distinguishes_a_full_budget_from_an_unrepresentable_charge() {
        assert_eq!(inventory(256, 1, 257), Inventory::Cover(257));
        assert_eq!(inventory(256, 1, 256), Inventory::OverBudget);
        assert_eq!(inventory(usize::MAX, 0, usize::MAX), Inventory::Cover(usize::MAX));
        assert_eq!(inventory(usize::MAX, 1, 256), Inventory::Overflow);
    }
}
