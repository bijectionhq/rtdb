//! Which text names a database by its id, what a capability opens in this pool, and when a followed replica is opened again.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The places of the hyphens in the text of a UUID.
pub(super) open spec fn hyphened(at: int) -> bool { at == 8 || at == 13 || at == 18 || at == 23 }

pub(super) open spec fn digit(byte: u8) -> bool { (48 <= byte && byte <= 57) || (97 <= byte && byte <= 102) }

/// The byte that the one spelling of an id has at a place.
pub(super) open spec fn spelled(at: int, byte: u8) -> bool {
    if hyphened(at) { byte == 45 } else { digit(byte) }
}

/// The one spelling of an id that RTDB writes: 32 digits in lower case, in groups of 8, 4, 4, 4 and 12.
pub(super) open spec fn id_text(name: Seq<u8>) -> bool {
    name.len() == 36 && forall|i: int| 0 <= i < 36 ==> spelled(i, #[trigger] name[i])
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> hyphened(at as int)))]
pub(super) fn hyphen_at(at: usize) -> bool {
    at == 8 || at == 13 || at == 18 || at == 23
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> digit(byte)))]
pub(super) fn is_digit(byte: u8) -> bool {
    (48 <= byte && byte <= 57) || (97 <= byte && byte <= 102)
}

/// Whether `byte` may stand at place `at` of an id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> spelled(at as int, byte)))]
pub(super) fn is_spelled(at: usize, byte: u8) -> bool {
    if hyphen_at(at) { byte == 45 } else { is_digit(byte) }
}

/// Whether `name` is an id in the one spelling that RTDB writes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> id_text(name@)))]
pub(super) fn is_id_text(name: &[u8]) -> bool {
    if name.len() != 36 {
        return false;
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 36, name@.len() == 36,
            forall|i: int| 0 <= i < at ==> spelled(i, #[trigger] name@[i]),
        decreases 36 - at,
    ))]
    while at < 36 {
        if !is_spelled(at, name[at]) {
            return false;
        }
        at += 1;
    }
    true
}

/// Whether a parsed id addresses a database. The nil id names none, and every other spelling is a name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!nil && canonical)))]
pub(super) fn addresses(nil: bool, canonical: bool) -> bool {
    !nil && canonical
}

/// Whether a capability opens a database here: it is one of this pool, and its coverage reaches the database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_pool && reached)))]
pub(super) fn opens(same_pool: bool, reached: bool) -> bool {
    same_pool && reached
}

/// Whether a caller is not held back by its capability: it has none, or the one it has covers what was asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> covered == Some(false)))]
pub(super) fn not_held_back(covered: Option<bool>) -> bool {
    match covered {
        None => true,
        Some(covered) => covered,
    }
}

/// Whether a route leads out of this pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !same_pool))]
pub(super) fn leads_away(same_pool: bool) -> bool {
    !same_pool
}

/// Whether the replica is opened again at the current head: it gave no head because it ended, and one that ended publishes
/// nothing newer. Any other failure is the caller's.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!answered && ended)))]
pub(super) fn opens_again(answered: bool, ended: bool) -> bool {
    !answered && ended
}
