//! Where a page of a database's restores begins, how the seals of a page of its history follow each other, and which positions
//! of the page are asked whether a restore undid them. The Verus area `history_page` proves these steps.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a page of restores begins, which is read from the newest restore back.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Begin {
    At(u64),
    /// The database was never restored.
    NothingRestored,
    /// No restore stands at position zero.
    NoMarker,
    /// The caller names a marker that can still be read, and it is later than the last restore.
    Unknown,
}

/// `from` is the marker that the caller goes on from, `last` the marker of the last restore, and below `floor` the history may
/// be gone. A marker below the floor is taken, so that the caller hears of the floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Begin::At(marker) ==> (from is None ==> last == Some(marker)) && (from is Some ==> from == Some(marker)),
        out matches Begin::At(marker) ==> from is None || marker < floor || (last matches Some(newest) && marker <= newest),
        out is NothingRestored <==> from is None && last is None,
        out is NoMarker <==> from == Some(0u64),
        out is Unknown ==> (from matches Some(asked) && asked >= floor && (last matches Some(newest) ==> newest < asked)),
))]
pub(super) fn begin(from: Option<u64>, floor: u64, last: Option<u64>) -> Begin {
    match (from, last) {
        (None, None) => Begin::NothingRestored,
        (None, Some(newest)) => Begin::At(newest),
        (Some(0), _) => Begin::NoMarker,
        (Some(asked), Some(newest)) => if asked < floor || asked <= newest { Begin::At(asked) } else { Begin::Unknown },
        (Some(asked), None) => if asked < floor { Begin::At(asked) } else { Begin::Unknown },
    }
}

/// The end of a batch that follows the history up to `at`. `linked` says that its seal takes up the seal before it, or the
/// genesis that the caller named.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> linked && previous_last == at && last > at,
        out matches Some(end) ==> end == last,
))]
pub(super) fn follows(at: u64, linked: bool, previous_last: u64, last: u64) -> Option<u64> {
    if linked && previous_last == at && last > at { Some(last) } else { None }
}

/// The positions of a page that are asked whether a restore undid them.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Ends {
    pub(super) first: Option<u64>,
    /// `None` where it is the first one, or where the page ends before the first frame.
    pub(super) last: Option<u64>,
}

/// The ends of a page that goes on behind `at` and stops at `through`. After a seal the caller holds, that seal's own position is
/// asked. In a segment that the caller knows by its genesis alone it is the first frame, which also has to open that segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.first matches Some(first) ==> 0 < first <= through && first == if by_genesis { at + 1 } else { at as int },
        0 < at < through ==> out.first is Some,
        through > 0 ==> out.last == Some(through) || out.first == Some(through),
        out.last matches Some(last) ==> last == through && through > 0 && out.first != Some(through),
))]
pub(super) fn ends(by_genesis: bool, at: u64, through: u64) -> Ends {
    let first = if at == 0 || at >= through { None } else if by_genesis { Some(at + 1) } else { Some(at) };
    let last = match first {
        Some(first) => if first == through { None } else { Some(through) },
        None => if through == 0 { None } else { Some(through) },
    };
    Ends { first, last }
}

/// Number of seals to request from either store before the page or its range is exhausted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> at < through && used < limit,
    out matches Some(count) ==> count > 0 && used + count == limit,
))]
pub(super) fn remaining(at: u64, through: u64, used: usize, limit: usize) -> Option<usize> {
    if at >= through || used >= limit { None } else { Some(limit - used) }
}

/// The first seal opens the named genesis only if both its identity and initial chain agree.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_segment && starts_chain,
))]
pub(super) fn opens(same_segment: bool, starts_chain: bool) -> bool {
    same_segment && starts_chain
}

/// A held seal and a new segment both need a sound genesis for this database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_database && well_formed,
))]
pub(super) fn usable_genesis(same_database: bool, well_formed: bool) -> bool {
    same_database && well_formed
}

/// A genesis must open at the first requested frame, under the named segment and chain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> base == first && same_segment && starts_chain,
))]
pub(super) fn opens_at(base: u64, first: u64, same_segment: bool, starts_chain: bool) -> bool {
    base == first && opens(same_segment, starts_chain)
}

/// A new segment may take over only within the same database and feed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_database && well_formed && same_feed,
))]
pub(super) fn same_history(same_database: bool, well_formed: bool, same_feed: bool) -> bool {
    same_database && well_formed && same_feed
}
