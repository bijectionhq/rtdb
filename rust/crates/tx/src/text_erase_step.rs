//! Which text statistics an erase corrects at the place that it addresses.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn held(epochs: bool, partials: Option<bool>) -> bool {
    epochs || partials == Some(true)
}

pub open spec fn every_live(live: Seq<bool>) -> bool {
    forall|i: int| 0 <= i < live.len() ==> #[trigger] live[i]
}
}

/// The version of a transaction. One that has no number stands before every version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures tx_id >= 0 ==> out == tx_id, tx_id < 0 ==> out == 0,
))]
pub(crate) fn mark_version(tx_id: i64) -> u64 {
    if tx_id >= 0 { tx_id as u64 } else { 0 }
}

/// Whether the partials of a place have to be read: a checkpoint alone keeps its correction.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !held(epochs, None),
))]
pub(crate) fn asks_partials(epochs: bool) -> bool {
    !epochs
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held(epochs, partials),
))]
pub(crate) fn still_held(epochs: bool, partials: Option<bool>) -> bool {
    match partials {
        Some(partials) => epochs || partials,
        None => epochs,
    }
}

/// Whether a partial is corrected at all: it may hold no source that the erase takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> retired >= 1,
))]
pub(crate) fn corrects(retired: usize) -> bool {
    retired != 0
}

/// Whether each checkpoint up to and with this one still has the history of its sources.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|seen: Seq<bool>| #[trigger] every_live(seen) == before ==> out == every_live(seen.push(live)),
))]
pub(crate) fn still_live(before: bool, live: bool) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|seen: Seq<bool>| #[trigger] every_live(seen.push(live)) == (every_live(seen) && live) by {
            let next = seen.push(live);
            assert(next[seen.len() as int] == live);
            assert(forall|i: int| 0 <= i < seen.len() ==> #[trigger] next[i] == seen[i]);
            if every_live(next) {
                assert forall|i: int| 0 <= i < seen.len() implies #[trigger] seen[i] by { assert(next[i]); }
            }
        }
    }
    before && live
}
