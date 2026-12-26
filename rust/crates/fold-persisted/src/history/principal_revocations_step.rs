//! Which rows an edit and a stored checkpoint of terminal revocations may hold, and in which order.
//!
//! `verification/verus/w25_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The two principals agree in every byte before `end`.
pub open spec fn same_front(one: Seq<u8>, other: Seq<u8>, end: int) -> bool {
    forall|i: int| 0 <= i < end ==> #[trigger] one[i] == other[i]
}

/// `one` stands before `other`: the first byte in which they differ is the smaller one.
pub open spec fn before(one: Seq<u8>, other: Seq<u8>) -> bool {
    exists|at: int| 0 <= at < 32 && #[trigger] same_front(one, other, at) && one[at] < other[at]
}

}

/// Whether one principal stands before another in the canonical order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> before(one@, other@)))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(super) fn stands_before(one: &[u8; 32], other: &[u8; 32]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 32,
            same_front(one@, other@, at as int),
        decreases 32 - at,
    ))]
    while at < 32 {
        if one[at] != other[at] {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|k: int| 0 <= k < 32 && #[trigger] same_front(one@, other@, k) && one@[k] < other@[k]
                    implies one@[at as int] < other@[at as int] by {
                    if k < at { assert(one@[k] == other@[k]); }
                    if k > at { assert(one@[at as int] == other@[at as int]); }
                }
            }
            return one[at] < other[at];
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|k: int| 0 <= k < 32 && #[trigger] same_front(one@, other@, k) implies one@[k] >= other@[k] by {
            assert(one@[k] == other@[k]);
        }
    }
    false
}

/// Whether a stored row may come after `last`. The first row may be of any principal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (last matches Some(held) ==> before(held@, next@)),
))]
pub(super) fn may_follow(last: Option<&[u8; 32]>, next: &[u8; 32]) -> bool {
    match last {
        Some(held) => stands_before(held, next),
        None => true,
    }
}

/// Whether two neighbours of an edit are of one cell and climb, so that no principal comes twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one_cell && before(left@, right@)))]
pub(super) fn neighbours_climb(one_cell: bool, left: &[u8; 32], right: &[u8; 32]) -> bool {
    one_cell && stands_before(left, right)
}

/// Every ordered row must be found in the complete observation, with the same contents.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (observed == Some(true))))]
// lean-link: revocation_delta = RTDB.Read.RevocationDelta.preserved
pub(super) fn preserves(observed: Option<bool>) -> bool {
    matches!(observed, Some(true))
}

/// Once preservation is established, emit only rows without an earlier receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if prior is None { Some(observed) } else { None },
))]
pub(super) fn addition<T>(prior: Option<T>, observed: T) -> Option<T> {
    match prior {
        None => Some(observed),
        Some(_) => None,
    }
}

/// Whether there is a row to state. An edit without one is none, and a checkpoint without one is not written.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rows > 0))]
pub(super) fn states_rows(rows: usize) -> bool {
    rows > 0
}

/// Whether bytes of this length are a principal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bytes == 32))]
fn is_principal(bytes: usize) -> bool {
    bytes == 32
}

/// Whether bytes of this length are the id of a revocation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bytes == 16))]
fn is_revocation(bytes: usize) -> bool {
    bytes == 16
}

/// Whether a stored row names a principal and a revocation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> principal == 32 && revocation == 16))]
pub(super) fn names_row(principal: usize, revocation: usize) -> bool {
    is_principal(principal) && is_revocation(revocation)
}

/// A field that every stored entry has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Err <==> wire is None,
    out matches Ok(value) ==> wire == Some(value),
))]
pub(super) fn required<T>(wire: Option<T>) -> Result<T, ()> {
    match wire {
        Some(value) => Ok(value),
        None => Err(()),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn principals_stand_in_the_order_of_their_bytes() {
        let at = |place: usize, byte: u8| { let mut digest = [7; 32]; digest[place] = byte; digest };
        let digests = [[0; 32], at(0, 1), at(31, 6), [7; 32], at(31, 8), at(3, 9), [255; 32]];
        for one in &digests {
            for other in &digests { assert_eq!(stands_before(one, other), one < other); }
        }
        assert!(may_follow(None, &[0; 32]) && !may_follow(Some(&[1; 32]), &[1; 32]));
    }
}
