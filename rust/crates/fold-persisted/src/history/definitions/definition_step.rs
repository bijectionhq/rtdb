//! Which entries of the definition histories a reader, a drop and an eviction take.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Since when an index is declared as it is, where its run reaches an entry.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Since {
    /// Since the basis that an evicted entry left to this one.
    Carried,
    /// Since this entry.
    Entry,
}

/// Whether a history answers for a basis. `same` is none where the history is empty, and else says whether both name one database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> same == Some(true),
))]
pub(super) fn answers(same: Option<bool>) -> bool {
    match same {
        Some(same) => same,
        None => false,
    }
}

/// Whether a change at `position` stands over the newest one seen before it. Of two at one position the later seen stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (newest matches Some(held) ==> held <= position),
))]
pub(super) fn is_newest(newest: Option<u64>, position: u64) -> bool {
    match newest {
        Some(held) => held <= position,
        None => true,
    }
}

/// The first version that shows, which is the first of all where the table has no history.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        first matches Some(version) ==> out == version,
        first is None ==> out == 0,
))]
pub(super) fn shown_since(first: Option<u64>) -> u64 {
    match first {
        Some(version) => version,
        None => 0,
    }
}

/// Whether an entry goes on with the run of an index. `same` is none where the entry lacks the index, and else says whether it declares the same one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !dropped && same == Some(true),
))]
pub(super) fn extends_run(dropped: bool, same: Option<bool>) -> bool {
    if dropped {
        return false;
    }
    match same {
        Some(same) => same,
        None => false,
    }
}

/// Where a run that reaches the entry at `offset` begins. Only the oldest entry can carry the basis of an evicted one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Carried <==> offset == 0 && carried,
        out is Entry <==> !(offset == 0 && carried),
))]
pub(super) fn since(offset: usize, carried: bool) -> Since {
    if offset == 0 && carried { Since::Carried } else { Since::Entry }
}

/// Whether a table is dropped, by its newest entry if it has one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> newest == Some(true),
))]
pub(super) fn is_dropped(newest: Option<bool>) -> bool {
    match newest {
        Some(dropped) => dropped,
        None => false,
    }
}

/// Whether an entry is a drop or follows one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> dropped || generation != 0,
))]
pub(super) fn knows_drop(dropped: bool, generation: u64) -> bool {
    dropped || generation > 0
}

/// Whether an entry defines its table again in the commit that dropped it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !dropped && generation != 0 && generation == position,
))]
pub(super) fn is_redefined(dropped: bool, generation: u64, position: u64) -> bool {
    !dropped && generation > 0 && generation == position
}

/// Whether a commit that dropped the table can be gone: the oldest kept entry already has the generation of a drop.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (oldest matches Some(generation) && generation != 0),
))]
pub(super) fn lost_drop(oldest: Option<u64>) -> bool {
    match oldest {
        Some(generation) => generation > 0,
        None => false,
    }
}

/// Whether a table stands at a basis: it has a definition there, and that is no drop.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> dropped == Some(false),
))]
pub(super) fn stands(dropped: Option<bool>) -> bool {
    match dropped {
        Some(dropped) => !dropped,
        None => false,
    }
}

/// How many of the `evicted` oldest of `held` entries have a successor to leave what they carry to.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= evicted,
        held > 0 ==> out < held,
        held == 0 ==> out == 0,
        evicted < held ==> out == evicted,
))]
pub(super) fn carries(evicted: usize, held: usize) -> usize {
    if evicted < held {
        evicted
    } else if held > 0 {
        held - 1
    } else {
        0
    }
}
