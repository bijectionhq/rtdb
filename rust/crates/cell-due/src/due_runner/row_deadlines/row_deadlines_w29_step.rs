//! Which wakes a conversion takes up, and when what was read of a head no longer holds.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a timer is a keyed wake that a conversion may take up. A target other than home belongs to an extension.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> reaction && home,
))]
pub(super) fn is_keyed_wake(reaction: bool, home: bool) -> bool {
    reaction && home
}

/// Whether the event of a firing is over. `same` says whether the slot that the firing names still holds the event, if there is a slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> same != Some(true),
        same is None ==> out,
))]
pub(super) fn event_over(same: Option<bool>) -> bool {
    match same {
        Some(same) => !same,
        None => true,
    }
}

/// Whether the head that was read still stands. A head never takes an earlier version again.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> read == standing,
))]
pub(super) fn head_stands(read: u64, standing: u64) -> bool {
    read == standing
}

/// Whether a listing says nothing of the head that was read after it: the head went to another pool, or it ended meanwhile.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !same_pool || listed_ended != ended,
))]
pub(super) fn listing_void(same_pool: bool, listed_ended: bool, ended: bool) -> bool {
    !same_pool || listed_ended != ended
}
