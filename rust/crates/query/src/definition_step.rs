//! An exclusive page charge and the first partition that names a definition.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn missed<F: Fn(usize) -> Option<u32>>(lookup: F, end: usize) -> bool {
    forall|i: usize| i < end ==> #[trigger] call_ensures(lookup, (i,), None::<u32>)
}

pub open spec fn first<F: Fn(usize) -> Option<u32>>(lookup: F, count: usize, index: usize, value: u32) -> bool {
    index < count && missed(lookup, index) && call_ensures(lookup, (index,), Some(value))
}
}

/// Keep the original reservation on success. A shared charge cannot be amended.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match owned { Some(charge) => Ok(charge), None => Err(()) },
))]
pub(crate) fn exclusive<T>(owned: Option<T>) -> Result<T, ()> {
    match owned {
        Some(charge) => Ok(charge),
        None => Err(()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> index < count,
))]
pub(crate) fn in_bounds(index: usize, count: usize) -> bool {
    index < count
}

#[allow(clippy::indexing_slicing, reason = "The partition index is checked against this slice.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> index < partitions@.len(),
        out matches Some(part) ==> *part == partitions@[index as int],
))]
pub(crate) fn partition<T>(partitions: &[T], index: usize) -> Option<&T> {
    if in_bounds(index, partitions.len()) { Some(&partitions[index]) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < count,
    ensures out == index + 1, out <= count,
))]
pub(crate) fn successor(index: usize, count: usize) -> usize {
    if index < count { index + 1 } else { count }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match value { Some(n) => Some((index, n)), None => None },
))]
pub(crate) fn located(index: usize, value: Option<u32>) -> Option<(usize, u32)> {
    match value {
        Some(n) => Some((index, n)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: usize| i < count ==> #[trigger] call_requires(lookup, (i,)),
    ensures out is None ==> missed(lookup, count),
        out matches Some((index, n)) ==> first(lookup, count, index, n),
))]
pub(crate) fn first_match<F: Fn(usize) -> Option<u32>>(count: usize, lookup: F) -> Option<(usize, u32)> {
    let mut index = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= count,
            missed(lookup, index),
            forall|i: usize| i < count ==> #[trigger] call_requires(lookup, (i,)),
        decreases count - index,
    ))]
    while index < count {
        let value = lookup(index);
        let hit = located(index, value);
        if hit.is_some() { return hit; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(call_ensures(lookup, (index,), None::<u32>));
            assert forall|i: usize| i < index + 1 implies #[trigger] call_ensures(lookup, (i,), None::<u32>) by {
                if i < index { assert(call_ensures(lookup, (i,), None::<u32>)); }
            }
        }
        index = successor(index, count);
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match hit { Some((_, n)) => Some(n), None => None },
))]
pub(crate) fn ordinal(hit: Option<(usize, u32)>) -> Option<u32> {
    match hit {
        Some((_, n)) => Some(n),
        None => None,
    }
}

/// Search in partition order and discard the witness index only after the search.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: usize| i < count ==> #[trigger] call_requires(lookup, (i,)),
    ensures out is None ==> missed(lookup, count),
        out matches Some(n) ==> (exists|i: usize| #[trigger] first(lookup, count, i, n)),
))]
pub(crate) fn first_ordinal<F: Fn(usize) -> Option<u32>>(count: usize, lookup: F) -> Option<u32> {
    let hit = first_match(count, lookup);
    #[cfg(verus_keep_ghost)]
    proof! {
        let out = match hit { Some((_, n)) => Some(n), None => None };
        if let Some((i, n)) = hit {
            assert(out == Some(n));
            assert(out matches Some(v) && first(lookup, count, i, v));
        }
    }
    ordinal(hit)
}
