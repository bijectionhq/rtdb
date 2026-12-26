//! The first version from which every commit of a line signed the addresses of its rows.
//!
//! A reader that lists changes by their signed addresses sees nothing of a commit that signed none. A line holds such
//! commits before its writer began to sign, and below the cut that a fork inherits. So a history keeps the first version
//! that this cannot happen from, and a reader asks before it answers from the addresses alone.
//!
//! A record that reflects another database's erase changes rows and is no commit: it signs nothing, at any version. So
//! [`coverage`] also takes the last such record, and tells the reader to look for it.
//!
//! The Verus area `feed_delivery` mounts this file. Its law `a_covered_window_misses_no_commit` says what a reader has
//! from [`covers`], and the laws beside it carry the premise through each step of a line.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: series_walk
pub open spec fn latest(left: u64, right: u64) -> u64 { if left < right { right } else { left } }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == latest(left, right)))]
fn later(left: u64, right: u64) -> u64 { if left < right { right } else { left } }

/// Where a line begins to sign that holds commits through `head` and inherited others through `birth`: after both.
/// None past the last version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> latest(head, birth) == u64::MAX,
        out is Some ==> out->Some_0 == latest(head, birth) + 1,
))]
pub(super) fn begun(head: u64, birth: u64) -> Option<u64> {
    let last = later(head, birth);
    if last == u64::MAX { None } else { Some(last + 1) }
}

/// The first eligible version once a floor has removed older addresses or series edits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == latest(from, floor)))]
// lean-link: series_walk = RTDB.Read.SeriesInstant.editFloor
pub(super) fn trimmed(from: u64, floor: u64) -> u64 { later(from, floor) }

/// Whether every commit at or after `first` signed its addresses. A line that never signed covers nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (from is Some && from->Some_0 <= first)))]
pub(super) fn covers(from: Option<u64>, first: u64) -> bool {
    match from {
        Some(from) => from <= first,
        None => false,
    }
}

/// What the addresses from a version on say about the rows that changed there.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Coverage {
    /// Some commit signed none, so the addresses may not be read alone.
    Missing,
    /// Every commit signed, and a record beside them that reflects an inherited erase changed rows without an address.
    /// The reader has to look for those erases.
    BesideErases,
    /// The addresses name every changed row.
    Whole,
}

/// The coverage from `first` on. `unsigned` is the last version whose record changed rows and signed none by its kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (if !(from is Some && from->Some_0 <= first) { Coverage::Missing }
            else if unsigned is Some && first <= unsigned->Some_0 { Coverage::BesideErases }
            else { Coverage::Whole }),
))]
pub(super) fn coverage(from: Option<u64>, unsigned: Option<u64>, first: u64) -> Coverage {
    if !covers(from, first) { return Coverage::Missing; }
    match unsigned {
        Some(last) if first <= last => Coverage::BesideErases,
        _ => Coverage::Whole,
    }
}

/// Whether a stored start can be true of a line with this head, inherited cut and floor. No step puts it further than one
/// version after the latest of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0 < from && from - 1 <= latest(latest(head, birth), floor)),
))]
pub(super) fn possible(from: u64, head: u64, birth: u64, floor: u64) -> bool {
    from > 0 && from - 1 <= later(later(head, birth), floor)
}

/// Whether a stored line says rightly from where it signs: one that `admitted` the schema of the addresses names a start that a
/// step of the line could have set, and any other one names none and holds nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> (from is Some <==> admitted),
    out && from is None ==> empty,
    out && from is Some ==> 0 < from->Some_0 && from->Some_0 - 1 <= latest(latest(head, birth), floor),
    from is None && !admitted && empty ==> out,
    admitted && from is Some && 0 < from->Some_0 && from->Some_0 - 1 <= latest(latest(head, birth), floor) ==> out,
))]
pub(super) fn started(from: Option<u64>, admitted: bool, empty: bool, head: u64, birth: u64, floor: u64) -> bool {
    match from {
        Some(from) => admitted && possible(from, head, birth, floor),
        None => !admitted && empty,
    }
}
