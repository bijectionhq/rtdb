//! The two rows of a wakeup by their ids, and what an enrollment and a completion ask.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which of the two rows of a wakeup a row is.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Kind {
    /// It has the deadline and nothing else.
    Wake,
    /// It has the protected bytes and their units.
    Payload,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn kind_number(kind: Kind) -> u8 {
    match kind {
        Kind::Wake => 0,
        Kind::Payload => 1,
    }
}

/// The id of a row: its kind, and then the identity of its wakeup.
pub(crate) open spec fn row_of(kind: Kind, id: Seq<u8>) -> Seq<u8> { seq![kind_number(kind)] + id }

pub(crate) open spec fn wakes(row: Seq<u8>) -> bool { row.len() == 17 && row[0] == kind_number(Kind::Wake) }

}

/// Whether something is there, and no more of it than allowed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 0 < length <= most))]
pub(crate) fn sized(length: usize, most: usize) -> bool {
    0 < length && length <= most
}

/// Whether a wakeup has an address: a place that fits a key, and an identity of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (0 < place <= most && !nil)))]
pub(crate) fn is_address(place: usize, most: usize, nil: bool) -> bool {
    sized(place, most) && !nil
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kind_number(kind)))]
pub(crate) fn number_of(kind: Kind) -> u8 {
    match kind {
        Kind::Wake => 0,
        Kind::Payload => 1,
    }
}

/// The id of the row `kind` of the wakeup `id`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == row_of(kind, id@)))]
pub(crate) fn row_id(kind: Kind, id: &[u8; 16]) -> Vec<u8> {
    let mut row = Vec::with_capacity(17);
    row.push(number_of(kind));
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(row@ =~= row_of(kind, id@.take(0))); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 16,
            id@.len() == 16,
            row@ == row_of(kind, id@.take(at as int)),
        decreases 16 - at,
    ))]
    while at < 16 {
        row.push(id[at]);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(id@.take(at + 1) =~= id@.take(at as int).push(id@[at as int]));
            assert(row@ =~= row_of(kind, id@.take(at + 1)));
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(id@.take(at as int) =~= id@); }
    row
}

/// Whether a row id is one of a wake, and so has the identity of its wakeup behind its first byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> wakes(row@)))]
pub(crate) fn is_wake(row: &[u8]) -> bool {
    row.len() == 17 && row[0] == 0
}

/// Whether a wakeup may be enrolled: with units that are allowed in number and in size, and at a time that a deadline may have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (0 < units <= most && all_sized && timed)))]
pub(crate) fn enrolls(units: usize, most: usize, all_sized: bool, timed: bool) -> bool {
    sized(units, most) && all_sized && timed
}

/// Whether a wake has no payload, by whether the column that it shows is null.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> null != Some(false)))]
pub(crate) fn has_no_payload(null: Option<bool>) -> bool {
    match null {
        Some(null) => null,
        None => true,
    }
}

/// Whether a completion may be guarded by a row: it is the wake of this very wakeup, as an enrollment wrote it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (own_wake && null != Some(false))))]
pub(crate) fn completes(own_wake: bool, null: Option<bool>) -> bool {
    own_wake && has_no_payload(null)
}
