//! Which array calls read only the shape of an array, and which of its elements each one needs.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The shorter of two lengths.
pub open spec fn shorter(one: int, other: int) -> int { if one <= other { one } else { other } }

/// An index names a place in some array.
pub open spec fn is_place(index: int) -> bool { 0 <= index <= usize::MAX }

}

/// The length as SQL tells it, or none where its integer does not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> len <= i32::MAX,
        out matches Some(told) ==> told as int == len as int,
))]
pub(super) fn signed_length(len: usize) -> Option<i32> {
    if len <= i32::MAX as usize { Some(len as i32) } else { None }
}

/// Whether a call gives an array whose elements can wait: the bins of a range, or a trim.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (bins || trims)))]
pub(super) fn defers_call(bins: bool, trims: bool) -> bool {
    bins || trims
}

/// Whether an array call is answered from the shape of its operand. A trim always is, any other call where the operand can wait.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (trims || deferred)))]
pub(super) fn reads_shape(trims: bool, deferred: bool) -> bool {
    trims || deferred
}

/// The place that an index names, or none for one that no array has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> is_place(index as int),
        out matches Some(at) ==> at as int == index as int,
))]
pub(super) fn place_of(index: i128) -> Option<usize> {
    if index >= 0 && index <= usize::MAX as i128 { Some(index as usize) } else { None }
}

/// How many elements a reader takes of an array of `len`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == shorter(limit as int, len as int)))]
pub(super) fn taken_length(limit: usize, len: usize) -> usize {
    if limit <= len { limit } else { len }
}

/// Whether a trim is longer than its source, which nulls then fill up. A negative count gives such a one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> len > source))]
pub(super) fn is_padded(len: usize, source: usize) -> bool {
    len > source
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> index < len))]
pub(super) fn has_place(index: usize, len: usize) -> bool {
    index < len
}

/// Whether a reader takes the whole list, which then needs no copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> taken == held))]
pub(super) fn takes_all(taken: usize, held: usize) -> bool {
    taken == held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (materialize && len > i32::MAX),
))]
pub(crate) fn checks_trim_source(materialize: bool, len: usize) -> bool {
    materialize && len > i32::MAX as usize
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_length_and_an_index_outside_their_ranges_are_none() {
        assert_eq!(signed_length(i32::MAX as usize), Some(i32::MAX));
        assert_eq!(signed_length(i32::MAX as usize + 1), None);
        assert_eq!((place_of(-1), place_of(0), place_of(i128::MAX)), (None, Some(0), None));
        assert_eq!(place_of(usize::MAX as i128), Some(usize::MAX));
    }

    #[test]
    fn only_materializing_an_oversized_source_checks_trim_overflow() {
        let limit = i32::MAX as usize;
        assert!(!checks_trim_source(true, limit));
        assert!(!checks_trim_source(false, limit + 1));
        assert!(checks_trim_source(true, limit + 1));
    }

    #[test]
    fn a_reader_takes_no_more_than_the_array_has() {
        assert_eq!((taken_length(3, 2), taken_length(1, 2)), (2, 1));
        assert!(is_padded(3, 2) && !is_padded(2, 2));
    }
}
