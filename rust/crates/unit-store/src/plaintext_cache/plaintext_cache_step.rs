//! What the plaintext cache reserves, what it makes room for, and when it gives an entry back.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_multiples_basic, lemma_mod_pos_bound}, prelude::*};

/// What a reader gets of an entry that it found.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Held {
    /// The lease ended, so the entry goes.
    Ended,
    /// The entry stays, and is not what this reader may have.
    Withheld,
    Serves,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes that a lock must cover. A mapping of none is refused, so there is always one.
pub open spec fn mapped(length: usize) -> int { if length == 0 { 1 } else { length as int } }

pub open spec fn held_as(live: bool, admitted: bool) -> Held {
    if !live { Held::Ended } else if admitted { Held::Serves } else { Held::Withheld }
}

/// What a spill region of `limit` bytes has left beside the `retained` ones.
pub open spec fn left(limit: u64, retained: u64) -> int { if retained <= limit { limit - retained } else { 0 } }

/// One page more than the whole pages below `least` is itself a number of whole pages.
pub proof fn next_page_is_whole(least: int, page: int)
    requires 0 <= least, 0 < page,
    ensures
        (least - least % page) % page == 0,
        (least - least % page + page) % page == 0,
        0 <= least % page < page,
        least % page <= least,
{
    lemma_mod_pos_bound(least, page);
    lemma_fundamental_div_mod(least, page);
    let below = least / page;
    lemma_mod_multiples_basic(below, page);
    lemma_mod_multiples_basic(below + 1, page);
    assert(below * page == least - least % page) by (nonlinear_arith)
        requires least == page * (least / page) + least % page, below == least / page;
    assert(below >= 0 && below * page >= 0) by (nonlinear_arith)
        requires least == page * below + least % page, 0 <= least, 0 < page, 0 <= least % page < page;
    assert((below + 1) * page == below * page + page) by (nonlinear_arith);
}

}

/// The whole pages that hold `length` bytes, and `None` where their size passes `usize`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires page > 0,
    ensures
        out matches Some(extent) ==> mapped(length) <= extent < mapped(length) + page && extent as int % page as int == 0,
        out is None ==> mapped(length) + page > usize::MAX,
))]
pub(super) fn locked_extent(length: usize, page: usize) -> Option<usize> {
    let least = if length == 0 { 1 } else { length };
    let over = least % page;
    #[cfg(verus_keep_ghost)]
    proof! { next_page_is_whole(least as int, page as int); }
    if over == 0 {
        Some(least)
    } else if least <= usize::MAX - (page - over) {
        Some(least + (page - over))
    } else {
        None
    }
}

/// Whether an allocation can hold a huge page, which is 2 MiB.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length >= 2097152))]
pub(super) fn holds_hugepage(length: usize) -> bool {
    length >= 2 * 1024 * 1024
}

/// The bytes of the whole pages at the start of `length` bytes.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires page > 0,
    ensures out <= length < out + page, out as int % page as int == 0,
))]
pub(super) fn whole_pages(length: usize, page: usize) -> usize {
    #[cfg(verus_keep_ghost)]
    proof! { next_page_is_whole(length as int, page as int); }
    length - length % page
}

/// The age of what was touched last. No age is given twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires clock < u128::MAX,
    ensures out == clock + 1,
))]
pub(super) fn next_age(clock: u128) -> u128 {
    clock + 1
}

/// The resident bytes once `freed` of them are gone.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires freed <= resident,
    ensures out + freed == resident,
))]
pub(super) fn released(resident: usize, freed: usize) -> usize {
    resident - freed
}

/// The resident bytes with `added` more, which fit beside them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires resident + added <= usize::MAX,
    ensures out == resident + added,
))]
pub(super) fn charged(resident: usize, added: usize) -> usize {
    resident + added
}

/// What the other entries may hold beside one of `length` bytes, and `None` where it passes the whole cache.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(room) ==> room + length == capacity,
        out is None <==> length > capacity,
))]
pub(super) fn room_beside(capacity: usize, length: usize) -> Option<usize> {
    if length <= capacity { Some(capacity - length) } else { None }
}

/// Whether the resident entries leave too little room.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> resident <= room))]
pub(super) fn crowded(resident: usize, room: usize) -> bool {
    resident > room
}

/// Whether a spill region can ever hold a file of `length` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length <= limit))]
pub(super) fn spills(length: u64, limit: u64) -> bool {
    length <= limit
}

/// Whether a spilled file must go before one of `length` bytes fits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length > left(limit, retained)))]
pub(super) fn spill_crowded(length: u64, limit: u64, retained: u64) -> bool {
    if retained <= limit { length > limit - retained } else { length > 0 }
}

/// What a reader gets. `live` says that the lease runs, `admitted` that the entry is what the reader may have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == held_as(live, admitted)))]
pub(super) fn held(live: bool, admitted: bool) -> Held {
    if !live {
        Held::Ended
    } else if admitted {
        Held::Serves
    } else {
        Held::Withheld
    }
}

/// Whether an entry goes when a lease ends. `live` is that of the entry's own lease, `None` where there is no entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> live == Some(false)))]
pub(super) fn retires(live: Option<bool>) -> bool {
    match live {
        Some(live) => !live,
        None => false,
    }
}

/// Whether nothing was erased, and the spilled entry not replaced, while its file was read. `same` is `None` where it is gone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (unrevoked && same == Some(true))))]
pub(super) fn still_spilled(unrevoked: bool, same: Option<bool>) -> bool {
    match same {
        Some(same) => unrevoked && same,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (linux && enabled && length >= 2097152),
))]
pub(crate) fn map_swap(linux: bool, enabled: bool, length: usize) -> bool {
    linux && enabled && holds_hugepage(length)
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> (length >= 2097152 && (page matches Some(p) && 0 < p <= length)),
        out matches Some(n) ==> (page matches Some(p) && 0 < p <= length && 0 < n && n <= length < n + p && n as int % p as int == 0),
))]
pub(crate) fn advice_length(length: usize, page: Option<usize>) -> Option<usize> {
    let size = match page { Some(size) => size, None => return None };
    if size == 0 || size > length || !holds_hugepage(length) { return None; }
    let bytes = whole_pages(length, size);
    Some(bytes)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match attempt { Ok(value) => Some(value), Err(_) => None },
))]
pub(crate) fn available<T, E>(attempt: Result<T, E>) -> Option<T> {
    match attempt {
        Ok(value) => Some(value),
        Err(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!resident && !spilled),
))]
pub(crate) fn vacant(resident: bool, spilled: bool) -> bool {
    !resident && !spilled
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if admitted { Some(bytes) } else { None },
))]
pub(crate) fn serve_spill<T>(admitted: bool, bytes: T) -> Option<T> {
    if admitted { Some(bytes) } else { None }
}
