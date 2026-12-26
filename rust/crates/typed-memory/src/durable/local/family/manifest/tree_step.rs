//! Where two record keys part, on which side of a branch a key lies, and what an interval takes of a subtree.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::bits::axiom_u8_leading_zeros};

/// Where a new leaf goes at the place where the descent for its key ends.
pub enum Placed {
    /// The record there has the same key.
    Replaces,
    /// What is there is the low side of a new branch at this bit.
    Above(u8),
    /// What is there is the high side of a new branch at this bit.
    Below(u8),
}

/// What a closed interval of keys takes of a subtree.
pub enum Overlap {
    Apart,
    Whole,
    Partial,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The octet `at` is the first in which two keys differ.
pub open spec fn parts_at(left: Seq<u8>, right: Seq<u8>, at: int) -> bool {
    0 <= at < 25 && left[at] != right[at] && forall|i: int| 0 <= i < at ==> #[trigger] left[i] == right[i]
}

/// The bit `bit` of an octet, the highest first, is set.
pub open spec fn is_set(octet: u8, bit: u8) -> bool {
    octet & (128u8 >> ((bit % 8) as u8)) != 0
}

pub open spec fn descent(split: Option<u8>, bit: u8) -> bool {
    match split { None => true, Some(at) => bit <= at }
}

pub open spec fn overlaps(after: bool, before: bool, from: bool, to: bool) -> Overlap {
    if after || before { Overlap::Apart } else if from && to { Overlap::Whole } else { Overlap::Partial }
}

pub open spec fn total(low: usize, high: usize) -> usize {
    if low + high <= usize::MAX { (low + high) as usize } else { usize::MAX }
}

}

/// The first octet in which two keys differ.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => forall|i: int| 0 <= i < 25 ==> #[trigger] left@[i] == right@[i],
        Some(at) => parts_at(left@, right@, at as int),
    },
))]
pub(super) fn first_octet(left: &[u8; 25], right: &[u8; 25]) -> Option<usize> {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 25, left@.len() == 25, right@.len() == 25,
            forall|i: int| 0 <= i < at ==> #[trigger] left@[i] == right@[i],
        decreases 25 - at,
    ))]
    while at < 25 {
        if left[at] != right[at] { return Some(at); }
        at += 1;
    }
    None
}

/// The number of a bit of a key, the highest bit of the first octet first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires octet < 25, zeros < 8,
    ensures
        out as int == 8 * octet + zeros,
        out as int / 8 == octet as int,
        out as int % 8 == zeros as int,
))]
pub(super) fn bit_number(octet: usize, zeros: u32) -> u8 {
    8 * octet as u8 + zeros as u8
}

/// The first bit in which two keys differ.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => forall|i: int| 0 <= i < 25 ==> #[trigger] left@[i] == right@[i],
        Some(bit) => parts_at(left@, right@, bit as int / 8),
    },
))]
pub(super) fn difference(left: &[u8; 25], right: &[u8; 25]) -> Option<u8> {
    match first_octet(left, right) {
        None => None,
        Some(at) => {
            let (one, other) = (left[at], right[at]);
            let parted = one ^ other;
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(parted != 0) by (bit_vector) requires parted == one ^ other, one != other;
                axiom_u8_leading_zeros(parted);
            }
            Some(bit_number(at, parted.leading_zeros()))
        }
    }
}

/// The octet of a key that holds a bit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == bit as int / 8, bit < 200 ==> out < 25,
))]
pub(super) fn octet_of(bit: u8) -> usize {
    (bit / 8) as usize
}

/// Whether an octet has a bit of its key set.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> is_set(octet, bit),
))]
pub(super) fn has_bit(octet: u8, bit: u8) -> bool {
    octet & (128u8 >> (bit % 8)) != 0
}

/// Whether a key lies on the high side of a branch at `bit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bit < 200,
    ensures out <==> is_set(key@[bit as int / 8], bit),
))]
pub(super) fn upper(key: &[u8; 25], bit: u8) -> bool {
    has_bit(key[octet_of(bit)], bit)
}

/// Whether a key that parts from the lowest key of a branch at `split` belongs under the branch at `bit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> descent(split, bit),
))]
pub(super) fn descends(split: Option<u8>, bit: u8) -> bool {
    match split {
        None => true,
        Some(at) => at >= bit,
    }
}

/// The place of a new leaf beside what the descent for its key ended at.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires split matches Some(bit) ==> bit < 200,
    ensures match split {
        None => out is Replaces,
        Some(bit) => out == if is_set(key@[bit as int / 8], bit) { Placed::Above(bit) } else { Placed::Below(bit) },
    },
))]
pub(super) fn placed(split: Option<u8>, key: &[u8; 25]) -> Placed {
    match split {
        None => Placed::Replaces,
        Some(bit) => if upper(key, bit) { Placed::Above(bit) } else { Placed::Below(bit) },
    }
}

/// Whether a subtree has no key of an interval: it starts after the end, or ends before the start.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (overlaps(after, before, true, true) is Apart),
))]
pub(super) fn is_apart(after: bool, before: bool) -> bool {
    after || before
}

/// What an interval takes of a subtree that starts at or after its start (`from`) and ends at or before its end (`to`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == overlaps(after, before, from, to),
))]
pub(super) fn overlap(after: bool, before: bool, from: bool, to: bool) -> Overlap {
    if is_apart(after, before) {
        Overlap::Apart
    } else if from && to {
        Overlap::Whole
    } else {
        Overlap::Partial
    }
}

/// The records of both sides of a branch. Memory holds each record, so the ceiling is never met.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == total(low, high),
))]
pub(super) fn counted(low: usize, high: usize) -> usize {
    if high > usize::MAX - low { usize::MAX } else { low + high }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn keys_part_at_their_first_differing_bit() {
        let zero = [0; 25];
        assert_eq!(difference(&zero, &zero), None);
        for bit in 0..200u8 {
            let mut key = zero;
            key[usize::from(bit / 8)] = 128 >> (bit % 8);
            key[24] |= 1;
            assert_eq!(difference(&zero, &key), Some(bit));
            assert!(upper(&key, bit) && !upper(&zero, bit));
            assert!(matches!(placed(Some(bit), &key), Placed::Above(at) if at == bit));
            assert!(matches!(placed(Some(bit), &zero), Placed::Below(at) if at == bit));
        }
    }
}
