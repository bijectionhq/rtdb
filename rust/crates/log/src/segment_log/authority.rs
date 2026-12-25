//! What a verified reply still allows on the seat that sent its group.
//!
//! `verification/verus/append_landing` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Authority status of a verified append group relative to its sending seat at observation time.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ObservedAuthority {
    /// The sending stand is still the seat's active stand, unfenced, not unknown, and capability not withdrawn.
    CurrentActive,
    /// The seat rolled in place onto an authentic successor of the sending stand while keeping its tenure unfenced.
    RolledPredecessor,
    /// The sending stand was fenced, marked unknown, withdrawn, or displaced; the reply explains its originating
    /// committed history only and grants zero current serving, append, or head-lease authority.
    HistoricalOnly,
}

/// The seat and the stand that sent a group, as the reply finds them.
#[derive(Clone, Copy)]
pub(super) struct Sending {
    pub withdrawn: bool,
    /// The seat's stand now is neither fenced nor unknown.
    pub seated: bool,
    /// The sending stand is neither fenced nor unknown.
    pub sent: bool,
    pub same_database: bool,
    pub same_opening: bool,
    /// The seat rolled off the sending segment, whose recorded end covers the group.
    pub rolled_past: bool,
}

/// The seat as a caller finds it that is about to use it.
#[derive(Clone, Copy)]
pub(super) struct Standing {
    pub withdrawn: bool,
    pub fenced: bool,
    pub unknown: bool,
    pub same_database: bool,
    pub accepts_epoch: bool,
}

pub(super) enum Seated {
    Current,
    /// An append of unknown outcome or a lapsed epoch. It shows no other writer.
    Open,
    /// The seat is gone for good.
    Gone,
}

/// Whether the seat may be used now.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Current <==> !standing.withdrawn && !standing.fenced && standing.same_database
            && !standing.unknown && standing.accepts_epoch,
        out is Gone <==> standing.withdrawn || standing.fenced || !standing.same_database,
))]
pub(super) fn seated(standing: Standing) -> Seated {
    if standing.withdrawn || standing.fenced || !standing.same_database {
        Seated::Gone
    } else if standing.unknown || !standing.accepts_epoch {
        Seated::Open
    } else {
        Seated::Current
    }
}

pub(super) enum Reply {
    /// It answers the whole group that was sent.
    Whole,
    /// It answers another group.
    Foreign,
    /// It answers the group from its first position to another end.
    OtherEnd,
}

/// What a verified reply over `[at, end]` answers of the group `[first, last]`. `same_origin` says that it names the segment,
/// the database and the header that the group was sent on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Whole <==> same_origin && at == first && end == last,
        out is Foreign <==> !same_origin || at != first,
))]
pub(super) fn answered(same_origin: bool, at: u64, end: u64, first: u64, last: u64) -> Reply {
    if !same_origin || at != first {
        Reply::Foreign
    } else if end != last {
        Reply::OtherEnd
    } else {
        Reply::Whole
    }
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn tenure(sending: Sending) -> bool {
    !sending.withdrawn && sending.seated && sending.sent && sending.same_database
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ObservedAuthority {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is CurrentActive <==> tenure(sending) && sending.same_opening,
            out is RolledPredecessor <==> tenure(sending) && !sending.same_opening && sending.rolled_past,
    ))]
    pub(super) fn judged(sending: Sending) -> Self {
        if sending.withdrawn || !sending.seated || !sending.sent || !sending.same_database {
            Self::HistoricalOnly
        } else if sending.same_opening {
            Self::CurrentActive
        } else if sending.rolled_past {
            Self::RolledPredecessor
        } else {
            Self::HistoricalOnly
        }
    }

    /// The authority of two groups together: the weaker one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is CurrentActive <==> self is CurrentActive && next is CurrentActive,
            out is HistoricalOnly <==> self is HistoricalOnly || next is HistoricalOnly,
    ))]
    pub(super) fn with(self, next: Self) -> Self {
        match (self, next) {
            (Self::HistoricalOnly, _) | (_, Self::HistoricalOnly) => Self::HistoricalOnly,
            (Self::CurrentActive, Self::CurrentActive) => Self::CurrentActive,
            _ => Self::RolledPredecessor,
        }
    }
}

/// Whether a settled packet still speaks for the seat that is about to use it. `at_reply` is its authority when the reply
/// came, and `now` the one that it has under the seat's present stand. `same_seat` says that this very seat sent it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_seat && !(at_reply is HistoricalOnly) && !(now is HistoricalOnly)),
))]
pub(super) fn speaks(at_reply: ObservedAuthority, same_seat: bool, now: ObservedAuthority) -> bool {
    same_seat && !matches!(at_reply, ObservedAuthority::HistoricalOnly) && !matches!(now, ObservedAuthority::HistoricalOnly)
}

/// Whether records may be sent once more at the same position after the seat rolled. `expired` says that every keeper
/// refused them for the lease, so nothing of them is stored. A record that names its segment can't go to another one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (expired && !bound)))]
pub(crate) fn resends(expired: bool, bound: bool) -> bool { expired && !bound }

/// Whether the seat still holds the head that was just read. `named` says that this head names its segment and tenure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (named && !fenced && !withdrawn)))]
pub(crate) fn holds_head(named: bool, fenced: bool, withdrawn: bool) -> bool { named && !fenced && !withdrawn }

/// What the keepers said of the segment that a seat writes.
#[derive(Clone, Copy)]
pub(crate) enum Asked {
    Open,
    Fenced,
    Silent,
}

pub(crate) enum Unfenced {
    Yes,
    /// The seat is over for good, and it is marked so.
    Over,
    /// A fence reached the seat while the keepers were asked.
    No,
    /// Nobody can tell now.
    Unknown,
}

/// `fence_seen` is read after the keepers answered.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Yes <==> asked is Open && !fence_seen,
        out is Over <==> asked is Fenced,
        out is Unknown <==> asked is Silent,
))]
pub(crate) fn unfenced(asked: Asked, fence_seen: bool) -> Unfenced {
    match asked {
        Asked::Open => if fence_seen { Unfenced::No } else { Unfenced::Yes },
        Asked::Fenced => Unfenced::Over,
        Asked::Silent => Unfenced::Unknown,
    }
}

/// The epoch that the head names. A seat that owns the head answers with its own epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if owns_head { mine } else { recorded })))]
pub(super) fn named_epoch(mine: u64, recorded: u64, owns_head: bool) -> u64 {
    if owns_head { mine } else { recorded }
}

/// The segments between two packets of one seat.
pub(super) enum Route<T> {
    /// Both were sent on the same opening of one segment.
    Here,
    /// The seat rolled between them. These are the segments that it passed.
    Past(T),
    /// The segment was opened again between them, or the seat doesn't know the way from the first to the second.
    Broken,
}

/// `path` is what the seat knows of the way from the segment of the first packet to that of the second.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Here <==> same_segment && same_opening,
        forall|passed: T| out == Route::Past(passed) <==> !same_segment && path == Some(passed),
))]
pub(super) fn route<T>(same_segment: bool, same_opening: bool, path: Option<T>) -> Route<T> {
    if same_segment {
        if same_opening { Route::Here } else { Route::Broken }
    } else {
        match path {
            Some(passed) => Route::Past(passed),
            None => Route::Broken,
        }
    }
}

/// Whether a packet goes on from the one before it. On one segment its votes have to cover the ones before too. The end of
/// a segment that the seat left is certified by the roll.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (adjacent && (same_segment ==> covered))))]
pub(super) fn goes_on(adjacent: bool, same_segment: bool, covered: bool) -> bool { adjacent && (!same_segment || covered) }
