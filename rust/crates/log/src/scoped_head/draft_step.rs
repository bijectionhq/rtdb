//! What a record that is written once may become, and how long a prepared seal is kept.
//!
//! `verification/verus/seal_draft` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A write of a record that never changes, where its key was looked up.
pub(super) enum Once {
    /// Nothing is there.
    First,
    /// The same bytes are there already.
    Again,
    /// Other bytes are there, which stay.
    Conflict,
}

/// `same` compares what is there with what is written.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is First <==> same is None,
        out is Again <==> same == Some(true),
))]
pub(super) fn once(same: Option<bool>) -> Once {
    match same {
        None => Once::First,
        Some(true) => Once::Again,
        Some(false) => Once::Conflict,
    }
}

/// The first head version that prepared seals are still kept for, after everything before `keep_from` was let go. None if
/// nothing changes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> keep_from <= kept_from,
        out matches Some(next) ==> next == keep_from,
))]
pub(super) fn retires(kept_from: u64, keep_from: u64) -> Option<u64> {
    if keep_from <= kept_from { None } else { Some(keep_from) }
}

/// Whether a seal over the head at `predecessor` may still be prepared. Below that, the head has been sealed again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (predecessor >= kept_from)))]
pub(super) fn may_prepare(kept_from: u64, predecessor: u64) -> bool { predecessor >= kept_from }

/// Where the control of a head is read from.
pub(super) enum Control {
    /// In the annex itself, which only the standing of a head without a record is.
    Inline,
    Record,
    /// The head names a control of another kind, or none.
    Refused,
}

/// `named` says whether the control that the head names is of the wanted kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Record <==> named == Some(true),
        out is Inline <==> named is None && standing,
))]
pub(super) fn control(named: Option<bool>, standing: bool) -> Control {
    match named {
        Some(true) => Control::Record,
        Some(false) => Control::Refused,
        None => if standing { Control::Inline } else { Control::Refused },
    }
}

/// What the store answered to a conditional put.
#[derive(Clone, Copy)]
pub(super) enum Put {
    Landed,
    /// Its condition didn't hold.
    Lost,
    /// It may have landed.
    Ambiguous,
    /// Any other error.
    Failed,
}

pub(super) enum After {
    Written,
    Again,
    /// The error of the put is told.
    Failed,
}

/// A marker create that lost also proves presence. Its occupant still
/// needs to be read and judged before the slot can be activated.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Written <==> put is Landed || put is Lost,
        out is Again <==> put is Ambiguous,
))]
pub(super) fn provisioned(put: Put) -> After {
    match put {
        Put::Landed | Put::Lost => After::Written,
        Put::Ambiguous => After::Again,
        Put::Failed => After::Failed,
    }
}

/// What follows the put of a changed record over the one that was read. One that lost against another write is worked out
/// again over that one, so nothing of it is told as written. `reads_doubt` says that the next read also ends a doubt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Written <==> put is Landed,
        out is Again <==> put is Lost || (put is Ambiguous && reads_doubt),
))]
pub(super) fn swapped(put: Put, reads_doubt: bool) -> After {
    match put {
        Put::Landed => After::Written,
        Put::Lost => After::Again,
        Put::Ambiguous => if reads_doubt { After::Again } else { After::Failed },
        Put::Failed => After::Failed,
    }
}

pub(super) enum BirthCut {
    Proven,
    /// Only a hot head can be parked at its birth.
    NotHot,
    Corrupted,
}

/// Whether a parked cut is the birth of the segment that the head stands on. `same_segment` says that the proof is of this
/// very segment, and `stamped` that its sealed first batch carries the cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Proven <==> hot && same_segment && stamped,
        out is NotHot <==> !hot,
))]
pub(super) fn birth_cut(hot: bool, same_segment: bool, stamped: bool) -> BirthCut {
    if !hot {
        BirthCut::NotHot
    } else if same_segment && stamped {
        BirthCut::Proven
    } else {
        BirthCut::Corrupted
    }
}

/// Only the head whose members were recorded may present the receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(id) ==> record == Some((true, id)),
    out is Some <==> (record matches Some((same, _)) && same),
))]
pub(super) fn recorded_segment(record: Option<(bool, u128)>) -> Option<u128> {
    match record {
        Some((true, id)) => Some(id),
        Some((false, _)) | None => None,
    }
}

/// A targeted handover must leave all unrelated entries in the register.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (only is None || only == Some(segment)),
))]
pub(super) fn hand_over(only: Option<u128>, segment: u128) -> bool {
    match only {
        Some(wanted) => wanted == segment,
        None => true,
    }
}
