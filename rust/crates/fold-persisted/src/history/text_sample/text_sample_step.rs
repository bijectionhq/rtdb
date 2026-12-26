//! Which frames state a sample, in which order it settles its corrections, and which history it may publish.
//!
//! `verification/verus/w22_c02_steps` mounts this file and `rust/crates/fold-persisted` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The order by decision and then by owner, in which a record lists its corrections.
pub open spec fn before(one: (u64, u32), other: (u64, u32)) -> bool {
    one.0 < other.0 || (one.0 == other.0 && one.1 < other.1)
}

}

/// The position just below a sample, at which a place born split starts empty. None where no position precedes the sample.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> position > 1,
        out matches Some(below) ==> below + 1 == position,
))]
pub(super) fn birth_position(position: u64) -> Option<u64> {
    if position > 1 { Some(position - 1) } else { None }
}

/// Whether a fold gave the history that the record published.
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> folded@ == published@))]
pub(super) fn same_history(folded: &[u8; 32], published: &[u8; 32]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 32, folded@.len() == 32, published@.len() == 32,
            forall|i: int| 0 <= i < at ==> #[trigger] folded@[i] == published@[i],
        decreases 32 - at,
    ))]
    while at < 32 {
        if folded[at] != published[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(folded@[at as int] != published@[at as int]); }
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(folded@ =~= published@); }
    true
}

/// Whether one correction comes before another. No pair comes before itself, so an ordered record names each once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> before(one, other)))]
pub(super) fn precedes(one: (u64, u32), other: (u64, u32)) -> bool {
    one.0 < other.0 || (one.0 == other.0 && one.1 < other.1)
}

/// Whether the field of the corrections is encoded. No bytes say that there is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length > 0))]
pub(super) fn has_corrections(length: usize) -> bool {
    length > 0
}

/// The most that a decoder may take of a field: its own bytes, whatever length they claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == length as int))]
pub(super) fn field_limit(length: usize) -> u64 {
    length as u64
}

/// The identity of the database, none for any other width.
#[allow(clippy::indexing_slicing, reason = "There are sixteen bytes.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> bytes@.len() == 16,
        out matches Some(database) ==> database@ == bytes@,
))]
pub(super) fn database_id(bytes: &[u8]) -> Option<[u8; 16]> {
    if bytes.len() != 16 { return None; }
    let b = bytes;
    let database = [
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15],
    ];
    #[cfg(verus_keep_ghost)]
    proof! { if database@ =~= bytes@ { assert(database@ == bytes@); } }
    Some(database)
}

/// The digest of the published history, none for any other width.
#[allow(clippy::indexing_slicing, reason = "There are thirty-two bytes.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> bytes@.len() == 32,
        out matches Some(digest) ==> digest@ == bytes@,
))]
pub(super) fn history_digest(bytes: &[u8]) -> Option<[u8; 32]> {
    if bytes.len() != 32 { return None; }
    let b = bytes;
    let digest = [
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15],
        b[16], b[17], b[18], b[19], b[20], b[21], b[22], b[23],
        b[24], b[25], b[26], b[27], b[28], b[29], b[30], b[31],
    ];
    #[cfg(verus_keep_ghost)]
    proof! { if digest@ =~= bytes@ { assert(digest@ == bytes@); } }
    Some(digest)
}

/// The position, clock and floor of a sample. A frame that leaves one out states no sample.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (version is Some && clock is Some && floor is Some),
        out matches Some(told) ==> version == Some(told.0) && clock == Some(told.1) && floor == Some(told.2),
))]
pub(super) fn stated_cut(version: Option<u64>, clock: Option<i64>, floor: Option<u64>) -> Option<(u64, i64, u64)> {
    match (version, clock, floor) {
        (Some(version), Some(clock), Some(floor)) => Some((version, clock, floor)),
        _ => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_place_is_born_only_above_a_real_position() {
        assert_eq!([0, 1, 2, u64::MAX].map(birth_position), [None, None, Some(1), Some(u64::MAX - 1)]);
    }

    #[test]
    fn corrections_are_ordered_by_decision_and_then_by_owner() {
        assert!(precedes((1, 9), (2, 0)) && precedes((2, 0), (2, 1)));
        assert!(!precedes((2, 1), (2, 1)) && !precedes((2, 0), (1, 9)));
    }

    #[test]
    fn a_fixed_field_takes_its_own_width_alone() {
        assert_eq!(database_id(&[7; 16]), Some([7; 16]));
        assert_eq!((database_id(&[7; 15]), database_id(&[7; 17])), (None, None));
        assert_eq!(history_digest(&[7; 32]), Some([7; 32]));
        assert_eq!((history_digest(&[7; 31]), history_digest(&[7; 33])), (None, None));
    }
}
