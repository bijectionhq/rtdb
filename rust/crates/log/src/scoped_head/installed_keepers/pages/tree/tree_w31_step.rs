//! What the two trees of installed keepers admit: their slots, their edges, the size of their nodes and their pages.
//!
//! `verification/verus/w31_c01_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The most children, segments or pools that one node holds.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const CAPACITY: usize = 32;
/// The fewest that a node other than a root holds.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MIN: usize = 16;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MAX_DEPTH: u8 = 16;
/// Four full nodes for each level.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const MAX_STAGED: usize = 2_176;

/// What the origin of an installation states.
pub(super) enum Stated {
    /// Only a roster is prepared or withdrawn.
    Reserved { expected: u64 },
    /// Only a roster is closed.
    Closed,
    Versioned { expected: u64 },
    Public,
    Private { expected: u64, linked: bool, whole_turn: bool, next: Option<Link> },
}

/// The predecessor that a private chain protects next.
pub(super) struct Link { pub(super) itself: bool, pub(super) expected: u64 }

/// The revision of a page beside the one that its slot names.
pub(super) enum PageAge { Newer, Current, Older }

/// What becomes of a root after an edit.
pub(super) enum RootForm { Empty, OnlyChild, Splits, Stands }

/// What a change of one installation does to the count of its pool.
pub(super) enum PoolChange { Unchanged, Added, Removed, Moved }

/// Where a batch stands after one more entry.
pub(super) enum Batch { Complete, Full { remaining: usize }, Open }

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn link_descends(link: Link, expected: u64) -> bool { !link.itself && 0 < link.expected < expected }

/// Every version is past the first head, and a link goes to an earlier one.
pub(super) open spec fn lawful_origin(stated: Stated, roster: bool) -> bool {
    match stated {
        Stated::Reserved { expected } => expected > 0 && roster,
        Stated::Closed => roster,
        Stated::Versioned { expected } => expected > 0,
        Stated::Public => true,
        Stated::Private { expected, linked, whole_turn, next } => {
            &&& expected > 0 && whole_turn
            &&& next matches Some(link) ==> linked && link_descends(link, expected)
        },
    }
}

/// The free list has a slot exactly while there are vacancies.
pub(super) open spec fn listed(free: bool, vacancies: u64) -> bool { free == (vacancies > 0) }

pub(super) open spec fn filled(len: int, root: bool) -> bool { root || len >= MIN }

pub(super) open spec fn describes(len: int) -> bool { 1 <= len <= CAPACITY }

pub(super) open spec fn half(len: int) -> int { len / 2 }

pub(super) open spec fn held_count(held: Option<usize>) -> int {
    match held {
        Some(count) => count as int,
        None => 0,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> lawful_origin(stated, roster)))]
pub(super) fn origin_admitted(stated: Stated, roster: bool) -> bool {
    match stated {
        Stated::Reserved { expected } => expected > 0 && roster,
        Stated::Closed => roster,
        Stated::Versioned { expected } => expected > 0,
        Stated::Public => true,
        Stated::Private { expected, linked, whole_turn, next } => {
            let descends = match next {
                Some(link) => linked && !link.itself && 0 < link.expected && link.expected < expected,
                None => true,
            };
            descends && expected > 0 && whole_turn
        }
    }
}

/// Where a node is divided.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == half(len as int)))]
pub(super) fn middle(len: usize) -> usize {
    len / 2
}

/// A slot below the high-water mark that some edit up to this one wrote.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> number < next && 0 < revision <= current))]
pub(super) fn slot_written(number: u64, next: u64, revision: u64, current: u64) -> bool {
    number < next && 0 < revision && revision <= current
}

/// Whether `count` different identifiers fit from `first` to `last`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> first <= last && count as int <= last as int - first as int + 1,
))]
pub(super) fn spans(first: u128, last: u128, count: usize) -> bool {
    first <= last && (count == 0 || (count - 1) as u128 <= last - first)
}

/// Only a leaf is one page, and no edge covers more pages than there are slots.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> count > 0 && depth <= MAX_DEPTH && 0 < pages <= next && (depth == 0 <==> pages == 1),
))]
pub(super) fn edge_sized(count: usize, depth: u8, pages: u64, next: u64) -> bool {
    count > 0 && depth <= MAX_DEPTH && 0 < pages && pages <= next && (depth == 0) == (pages == 1)
}

/// An edge leads to a node that has something in it and not too much.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> describes(len as int)))]
pub(super) fn describable(len: usize) -> bool {
    0 < len && len <= CAPACITY
}

/// The children of a branch have one depth, their own slots and rising keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> depth == first_depth && fresh_slot && above_prior))]
pub(super) fn child_follows(depth: u8, first_depth: u8, fresh_slot: bool, above_prior: bool) -> bool {
    depth == first_depth && fresh_slot && above_prior
}

/// Both trees count the same installations, and the redo data has a bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> segments == pools && pending <= MAX_STAGED))]
pub(super) fn directory_sized(segments: Option<usize>, pools: Option<usize>, pending: usize) -> bool {
    let same = match (segments, pools) {
        (Some(segments), Some(pools)) => segments == pools,
        (None, None) => true,
        _ => false,
    };
    same && pending <= MAX_STAGED
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> listed(free, vacancies)))]
pub(super) fn free_matches(free: bool, vacancies: u64) -> bool {
    free == (vacancies > 0)
}

/// Every slot is a page of a tree or a vacancy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> accounted == next && listed(free, vacancies)))]
pub(super) fn slots_balance(accounted: u64, next: u64, free: bool, vacancies: u64) -> bool {
    accounted == next && free_matches(free, vacancies)
}

/// Staged pages are all of the edit that the directory publishes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> slot == current && page == current))]
pub(super) fn staged_here(slot: u64, page: u64, current: u64) -> bool {
    slot == current && page == current
}

/// Only a root may be less than half full.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> filled(len as int, root)))]
pub(super) fn node_filled(len: usize, root: bool) -> bool {
    root || len >= MIN
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> len > CAPACITY))]
pub(super) fn overflows(len: usize) -> bool {
    len > CAPACITY
}

/// A newer page belongs to a later directory, so the reader starts again. An older one was never replaced as told.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Newer <==> page > slot,
    out is Current <==> page == slot,
    out is Older <==> page < slot,
))]
pub(super) fn page_age(page: u64, slot: u64) -> PageAge {
    if page > slot {
        PageAge::Newer
    } else if page == slot {
        PageAge::Current
    } else {
        PageAge::Older
    }
}

/// The vacancies that are left when the first free slot is taken, if the list behind it agrees.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(left) ==> left == vacancies - 1 && listed(another, left),
    out is None <==> vacancies == 0 || !listed(another, (vacancies - 1) as u64),
))]
pub(super) fn reuse(vacancies: u64, another: bool) -> Option<u64> {
    if vacancies > 0 && free_matches(another, vacancies - 1) { Some(vacancies - 1) } else { None }
}

/// An empty root goes, and a branch with one child gives its place to that child.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Empty <==> len == 0,
    out is OnlyChild <==> len == 1 && branch,
    out is Splits <==> len > CAPACITY,
    out is Stands <==> describes(len as int) && !(len == 1 && branch),
))]
pub(super) fn root_form(len: usize, branch: bool) -> RootForm {
    if len == 0 {
        RootForm::Empty
    } else if len == 1 && branch {
        RootForm::OnlyChild
    } else if overflows(len) {
        RootForm::Splits
    } else {
        RootForm::Stands
    }
}

/// An installation never moves to another pool, and a change that made none is no change.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unchanged <==> before && after && same,
    out is Added <==> !before && after,
    out is Removed <==> before && !after,
    out is Moved <==> before == after && !(before && same),
))]
pub(super) fn pool_change(before: bool, after: bool, same: bool) -> PoolChange {
    if before && after && same {
        PoolChange::Unchanged
    } else if !before && after {
        PoolChange::Added
    } else if before && !after {
        PoolChange::Removed
    } else {
        PoolChange::Moved
    }
}

/// The count of a pool after one installation came or went. One that has none cannot lose one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(count) ==> count as int == held_count(held) + (if added { 1int } else { -1int }),
    out is None <==> (if added { held_count(held) == usize::MAX } else { held_count(held) == 0 }),
))]
pub(super) fn pool_count(held: Option<usize>, added: bool) -> Option<usize> {
    let count = match held {
        Some(count) => count,
        None => 0,
    };
    if added {
        if count < usize::MAX { Some(count + 1) } else { None }
    } else if count > 0 {
        Some(count - 1)
    } else {
        None
    }
}

/// A pass ends at the last identifier, or once it told as many entries as its first read counted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Complete <==> last || taken >= remaining,
    out is Full <==> !last && taken < remaining && taken == limit,
    out matches Batch::Full { remaining: left } ==> left == remaining - taken && left > 0,
))]
pub(super) fn batch_after(taken: usize, remaining: usize, limit: usize, last: bool) -> Batch {
    if last || taken >= remaining {
        Batch::Complete
    } else if taken == limit {
        Batch::Full { remaining: remaining - taken }
    } else {
        Batch::Open
    }
}
