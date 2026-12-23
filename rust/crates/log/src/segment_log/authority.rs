//! What a verified reply still allows on the seat that sent its group.
//!
//! `verification/verus/append_landing` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Authority status of a verified append group relative to its sending seat at observation time.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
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
