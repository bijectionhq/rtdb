//! Which frame a pool gives up, which queue a page enters and what a hit earns it.
//!
//! `verification/verus/w30_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The most second chances that hits earn a page.
pub(super) const MAX_FREQ: u8 = 3;

/// What becomes of the oldest page of Small.
pub(super) enum SmallTurn {
    /// A guard holds it.
    Keep,
    /// It was hit, and Main has room for it.
    Promote,
    /// It was hit, and has to beat a page of a full Main.
    Challenge,
    /// It was touched once.
    Evict,
}

/// What becomes of the oldest page of Main.
pub(super) enum MainTurn {
    /// A guard holds it.
    Keep,
    /// It spends a credit, and these are left.
    Spend(u8),
    /// It has no credit left.
    Evict,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn small_share(capacity: usize) -> usize {
    if capacity < 10 { 1 } else { (capacity / 10) as usize }
}

pub open spec fn credit(freq: u8) -> u8 {
    if freq < 3 { (freq + 1) as u8 } else { 3 }
}

pub open spec fn slot_after(at: usize, len: usize) -> usize {
    if at + 1 < len { (at + 1) as usize } else { 0 }
}
}

/// Whether a pool of `capacity` frames holds a page at all and fits in the address space.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> 0 < capacity && capacity <= most,
))]
pub(super) fn admits_capacity(capacity: usize, most: usize) -> bool {
    capacity > 0 && capacity <= most
}

/// The frames that Small aims for: a tenth of the pool, and at least one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 < capacity,
    ensures out == small_share(capacity), 1 <= out <= capacity,
))]
pub(super) fn small_target(capacity: usize) -> usize {
    if capacity < 10 { 1 } else { capacity / 10 }
}

/// The frames that Main may take: what Small does not aim for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 < capacity,
    ensures out + small_share(capacity) == capacity,
))]
pub(super) fn main_limit(capacity: usize) -> usize {
    capacity - small_target(capacity)
}

/// The guards of a frame whose directory owns one of its `references`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        references > 0 ==> out + 1 == references,
        references == 0 ==> out == 0,
))]
pub(super) fn guards(references: usize) -> usize {
    if references > 0 { references - 1 } else { 0 }
}

/// The credits of a page after one more hit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == credit(freq),
))]
pub(super) fn credited(freq: u8) -> u8 {
    if freq < MAX_FREQ { freq + 1 } else { MAX_FREQ }
}

/// The slot of the ghost ring that follows `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == slot_after(at, len),
))]
pub(super) fn next_slot(at: usize, len: usize) -> usize {
    if len > 0 && at < len - 1 { at + 1 } else { 0 }
}

/// A count with one more event, which stays at its largest value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        total < u64::MAX ==> out == total + 1,
        total == u64::MAX ==> out == total,
))]
pub(super) fn counted(total: u64) -> u64 {
    if total < u64::MAX { total + 1 } else { total }
}

/// Whether anything was looked up, so that a ratio of hits exists.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> hits == 0 && misses == 0,
))]
pub(super) fn was_asked(hits: u64, misses: u64) -> bool {
    hits > 0 || misses > 0
}

/// Whether a page takes a frame that nothing used yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> resident < capacity,
))]
pub(super) fn has_fresh_frame(resident: usize, capacity: usize) -> bool {
    resident < capacity
}

/// Whether a page skips Small: it came back while the ghost ring knew it, and Main has room.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> returning && held < limit,
))]
pub(super) fn enters_main(returning: bool, held: usize, limit: usize) -> bool {
    returning && held < limit
}

/// Whether a returning page has to beat a page of Main before Small gives one up.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> returning && held == limit,
))]
pub(super) fn challenges_main(returning: bool, held: usize, limit: usize) -> bool {
    returning && held == limit
}

/// Decides over the oldest page of Small, where Main holds `held` of its `limit` pages.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Keep <==> guards > 0,
        out is Promote <==> guards == 0 && freq > 0 && held < limit,
        out is Challenge <==> guards == 0 && freq > 0 && held >= limit,
        out is Evict <==> guards == 0 && freq == 0,
))]
pub(super) fn small_turn(guards: usize, freq: u8, held: usize, limit: usize) -> SmallTurn {
    if guards > 0 {
        SmallTurn::Keep
    } else if freq == 0 {
        SmallTurn::Evict
    } else if held < limit {
        SmallTurn::Promote
    } else {
        SmallTurn::Challenge
    }
}

/// Decides over the oldest page of Main.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Keep <==> guards > 0,
        out is Evict <==> guards == 0 && freq == 0,
        out matches MainTurn::Spend(left) ==> left + 1 == freq,
))]
pub(super) fn main_turn(guards: usize, freq: u8) -> MainTurn {
    if guards > 0 {
        MainTurn::Keep
    } else if freq == 0 {
        MainTurn::Evict
    } else {
        MainTurn::Spend(freq - 1)
    }
}

/// Whether a page was asked for more often than the one it would replace. A tie leaves Main as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> candidate > resident,
))]
pub(super) fn outranks(candidate: u8, resident: u8) -> bool {
    candidate > resident
}
