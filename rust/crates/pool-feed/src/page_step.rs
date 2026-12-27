//! How much one page reads, whether there is a range or a seal to go on with, and where a backward scan reads next.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn budget(limit: usize) -> usize { if limit == 0 { 1 } else { limit } }

pub open spec fn ranged(short: bool, remaining: usize) -> usize { if short { 1 } else { remaining } }
}

/// How many advances a page may examine. A page of none could not advance its reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == budget(limit),
    1 <= out,
    limit <= out,
))]
pub(crate) fn page_budget(limit: usize) -> usize {
    if limit == 0 { 1 } else { limit }
}

/// How many of the `remaining` advances one read of a range asks for. A `short` read asks for one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires remaining > 0,
    ensures out == ranged(short, remaining), 1 <= out <= remaining,
))]
pub(crate) fn range_limit(short: bool, remaining: usize) -> usize {
    if short { 1 } else { remaining }
}

/// Whether a position has a live range whose owner can tell of an advance.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> live > 0))]
pub(crate) fn waits_on_range(live: usize) -> bool {
    live > 0
}

/// Whether the keepers gave a seal after the held one, so that the gap before the target closes further.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> seals > 0))]
pub(crate) fn gives_seals(seals: usize) -> bool {
    seals > 0
}

/// The last position of the window below one that starts at `from`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from > 0,
    ensures out + 1 == from,
))]
pub(crate) fn window_below(from: u64) -> u64 {
    from - 1
}

/// How many times the first pause a follower waits after `shift` doublings.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires shift <= 16,
    ensures out == 1u32 << shift, 1 <= out <= 65_536,
))]
pub(crate) fn pause_factor(shift: u32) -> u32 {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(1u32 <= (1u32 << shift) && (1u32 << shift) <= 65_536u32) by (bit_vector) requires shift <= 16u32;
    }
    1u32 << shift
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!live && !pending),
))]
pub(super) fn queue_successor(live: bool, pending: bool) -> bool {
    !live && !pending
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (advanced || changes != 0),
))]
pub(super) fn settle_before_gap(advanced: bool, changes: usize) -> bool {
    advanced || changes != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.is_some() <==> entries <= examined <= remaining,
        out.is_some() ==> out.unwrap() + examined == remaining,
))]
pub(super) fn charge_page(remaining: usize, entries: usize, examined: usize) -> Option<usize> {
    if examined < entries || examined > remaining {
        None
    } else {
        Some(remaining - examined)
    }
}

pub(super) enum Stationary {
    Sample,
    Examined,
    Expired,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Examined) <==> examined > 0,
        (out is Expired) <==> (examined == 0 && replay),
        (out is Sample) <==> (examined == 0 && !replay),
))]
pub(super) fn stationary(examined: usize, replay: bool) -> Stationary {
    if examined != 0 { Stationary::Examined } else if replay { Stationary::Expired } else { Stationary::Sample }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out == Some(false)) <==> last < through,
        (out == Some(true)) <==> (last == through && same_chain),
        (out == None) <==> (last > through || (last == through && !same_chain)),
))]
pub(super) fn hot_point(last: u64, through: u64, same_chain: bool) -> Option<bool> {
    if last < through { Some(false) } else if last == through && same_chain { Some(true) } else { None }
}

/// Exhaustion always requires another poll, even if the last read returned no selected change.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (remaining == 0),
))]
pub(super) fn has_budget(remaining: usize) -> bool {
    remaining > 0
}
