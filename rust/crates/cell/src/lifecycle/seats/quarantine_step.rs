//! Evidence identity and the two ways to establish the exact held bound.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "The loop maintains equal lengths and checks its index.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the selected head allows before checking its continuation certificate.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: quarantine_bound
pub(super) enum Installation {
    Moved,
    Ended,
    Recover,
    CheckExisting,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: quarantine_bound = RTDB.System.SuccessorCut.installation
pub(super) open spec fn installation_spec(observed: u64, expected: u64, ended: bool, on_segment: bool) -> Installation {
    if observed != expected { Installation::Moved }
    else if ended { Installation::Ended }
    else if on_segment { Installation::Recover }
    else { Installation::CheckExisting }
}

pub open spec fn same_seal(left: Seq<u8>, right: Seq<u8>) -> bool {
    left.len() == right.len()
        && forall|i: int| 0 <= i < left.len() ==> #[trigger] left[i] == right[i]
}

// lean-link: quarantine_bound
pub open spec fn accepted(position: u64, confirmed: bool) -> Option<u64> {
    if confirmed { Some(position) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == installation_spec(observed, expected, ended, on_segment),
        out is Recover <==> observed == expected && !ended && on_segment,
        out is CheckExisting <==> observed == expected && !ended && !on_segment,
))]
pub(super) fn installation(observed: u64, expected: u64, ended: bool, on_segment: bool) -> Installation {
    if observed != expected { return Installation::Moved; }
    if ended { return Installation::Ended; }
    if on_segment { Installation::Recover } else { Installation::CheckExisting }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (recorded == requested),
))]
pub(super) fn names_database(recorded: u128, requested: u128) -> bool {
    recorded == requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left == right),
))]
pub(super) fn same_length(left: usize, right: usize) -> bool {
    left == right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same_seal(left@, right@),
))]
pub(super) fn equal_bytes(left: &[u8], right: &[u8]) -> bool {
    if !same_length(left.len(), right.len()) {
        return false;
    }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= left.len(),
            left.len() == right.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] left@[j] == right@[j],
        decreases left.len() - i,
    ))]
    while i < left.len() {
        if left[i] != right[i] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(left@[i as int] != right@[i as int]); }
            return false;
        }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match recorded {
        Some(bytes) => same_seal(bytes@, seal@),
        None => false,
    },
))]
pub(super) fn recorded_seal(recorded: Option<&[u8]>, seal: &[u8]) -> bool {
    match recorded {
        Some(bytes) => equal_bytes(bytes, seal),
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_log { Some(segment) } else { None },
))]
pub(super) fn matching_segment<T>(segment: T, same_log: bool) -> Option<T> {
    if same_log { Some(segment) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if reaches { Some((segment, held)) } else { None },
))]
pub(super) fn bounded_batch<S, B>(segment: S, held: B, reaches: bool) -> Option<(S, B)> {
    if reaches { Some((segment, held)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepted(held, continues),
))]
// lean-link: quarantine_bound = RTDB.System.SuccessorCut.certifiedBound
pub(super) fn certified_bound(held: u64, continues: bool) -> Option<u64> {
    if continues { Some(held) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == accepted(last, same_batch),
))]
// lean-link: quarantine_bound = RTDB.System.SuccessorCut.recoveredBound
pub(super) fn recovered_bound(last: u64, same_batch: bool) -> Option<u64> {
    if same_batch { Some(last) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_record_must_name_all_the_bytes() {
    assert!(!recorded_seal(None, &[]));
    assert!(!recorded_seal(Some(&[1]), &[1, 0]));
    assert!(!recorded_seal(Some(&[1, 2]), &[1, 3]));
    assert!(recorded_seal(Some(&[1, 2]), &[1, 2]));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_bound_requires_a_continuing_head_or_the_same_recovered_batch() {
    for held in [0, u64::MAX] {
        assert_eq!(certified_bound(held, true), Some(held));
        assert_eq!(certified_bound(held, false), None);
        assert_eq!(recovered_bound(held, false), None);
        assert_eq!(recovered_bound(held, true), Some(held));
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_moved_revision_takes_precedence_even_on_an_ended_head() {
    for on_segment in [false, true] {
        assert!(matches!(installation(0, u64::MAX, true, on_segment), Installation::Moved));
        assert!(matches!(installation(5, 4, false, on_segment), Installation::Moved));
        assert!(matches!(installation(4, 4, true, on_segment), Installation::Ended));
    }
    assert!(matches!(installation(4, 4, false, true), Installation::Recover));
    assert!(matches!(installation(4, 4, false, false), Installation::CheckExisting));
}
