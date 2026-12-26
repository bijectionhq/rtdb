//! Retained generation, sample provenance and erasure history selection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn live(dropped: bool) -> bool { !dropped }

pub open spec fn generation_at(branch: Option<(u64, bool)>) -> Option<u64> {
    match branch {
        Some((generation, dropped)) => if live(dropped) { Some(generation) } else { None },
        None => None,
    }
}

pub open spec fn seen(previous: bool, hit: bool) -> bool { previous || hit }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!hold && !system && !bound),
))]
pub(crate) fn primary_table(hold: bool, system: bool, bound: bool) -> bool {
    !hold && !system && !bound
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (live(dropped)),
))]
pub(crate) fn active_branch(dropped: bool) -> bool {
    !dropped
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == generation_at(branch),
))]
pub(crate) fn active_generation(branch: Option<(u64, bool)>) -> Option<u64> {
    match branch {
        Some((generation, dropped)) => if active_branch(dropped) { Some(generation) } else { None },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (seen(previous, hit)),
))]
pub(crate) fn attached(previous: bool, hit: bool) -> bool {
    previous || hit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!defined && index_dropped),
))]
pub(crate) fn dropped_with_index(defined: bool, index_dropped: bool) -> bool {
    !defined && index_dropped
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match ancestor { Some(id) => id, None => head },
))]
pub(crate) fn sample_writer(ancestor: Option<[u8; 16]>, head: [u8; 16]) -> [u8; 16] {
    match ancestor { Some(id) => id, None => head }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!erase),
))]
pub(crate) fn above_erase(erase: bool) -> bool {
    !erase
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (put || delete),
))]
pub(crate) fn carries_units(put: bool, delete: bool) -> bool {
    put || delete
}
