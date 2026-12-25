//! Which record says how far back a database can be restored.
//!
//! The head says it once a trim raised its floor. Before that the database reaches back to its birth, and one that was born
//! of another starts at the cut that its birth record names. "No floor" is said only of a database that began its own
//! history. `verification/verus/restore_floor` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Who tells the floor.
#[derive(Clone, Copy)]
pub enum FloorSource {
    /// The head, whose floor was raised.
    Head,
    /// The birth record of the successor of a lost database.
    Loss,
    /// The birth root of a fork that never woke.
    Unwoken,
    /// The birth record of a fork.
    Birth,
    /// Nobody. The history began here and nothing left it.
    Beginning,
}

/// `raised` is the head's own floor, and `born` says that the history began on another database's root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Head <==> raised > 0,
        out is Beginning <==> raised == 0 && !succeeds_loss && !born,
        out is Loss <==> raised == 0 && succeeds_loss,
        out is Unwoken ==> unwoken,
))]
pub fn source(raised: u64, succeeds_loss: bool, born: bool, unwoken: bool) -> FloorSource {
    if raised > 0 {
        FloorSource::Head
    } else if succeeds_loss {
        FloorSource::Loss
    } else if !born {
        FloorSource::Beginning
    } else if unwoken {
        FloorSource::Unwoken
    } else {
        FloorSource::Birth
    }
}

/// The floor that a birth record gives, whose cut is `cut`: the version at which this database took over. `own` says that the
/// record names this database as the child, and `inherited` is the version that the opened root was born at. A record that
/// disagrees with either gives no floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if own && inherited == Some(cut) { Some(cut) } else { None }),
))]
pub fn birth_floor(own: bool, inherited: Option<u64>, cut: u64) -> Option<u64> {
    match inherited {
        Some(at) => if own && at == cut { Some(cut) } else { None },
        None => None,
    }
}

/// The signed birth of a lost database's successor, against the database that is restored.
#[derive(Clone, Copy)]
pub struct LossBirth {
    /// It names this database as the child.
    pub own: bool,
    /// It names the lost database that the opened root follows.
    pub succeeds: bool,
    /// The version of the cut that survived. `None` where all history was lost.
    pub cut: Option<u64>,
}

/// What the opened history itself says about where it began.
#[derive(Clone, Copy)]
pub enum LossRoot {
    /// The birth says that nothing survived, so nothing was read.
    Unread,
    /// The birth takes in an image that this database holds.
    Imported {
        /// The held image is the one that the birth signed, with its version and time.
        signed: bool,
        /// The birth record stands where an import begins.
        placed: bool,
        /// An image that names no lost owner is this database's own, at the start of its log.
        owned: bool,
    },
    /// The version that the opened root was born at.
    Inherited(Option<u64>),
}

/// The floor of a lost database's successor: the cut that survived, or the beginning where nothing did. Both the signed
/// birth and the opened history say it. A floor above the cut would refuse history that survived, and one below it would
/// promise history that was lost, so one that they do not both say is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (if !birth.own || !birth.succeeds { None } else {
            match (birth.cut, root) {
                (None, LossRoot::Unread) => Some(0u64),
                (Some(cut), LossRoot::Imported { signed, placed, owned }) =>
                    if signed && placed && owned { Some(cut) } else { None },
                (Some(cut), LossRoot::Inherited(Some(at))) => if at == cut { Some(cut) } else { None },
                _ => None,
            }
        }),
))]
pub fn loss_floor(birth: LossBirth, root: LossRoot) -> Option<u64> {
    if !birth.own || !birth.succeeds { return None; }
    match (birth.cut, root) {
        (None, LossRoot::Unread) => Some(0),
        (Some(cut), LossRoot::Imported { signed, placed, owned }) => if signed && placed && owned { Some(cut) } else { None },
        (Some(cut), LossRoot::Inherited(Some(at))) => if at == cut { Some(cut) } else { None },
        _ => None,
    }
}

/// Whether the registered birth root is the one that a fork which never woke stands on. A successor of a lost database has
/// its own floor, by [`loss_floor`].
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_image && !after_loss)))]
pub fn stands_on_birth(same_image: bool, after_loss: bool) -> bool { same_image && !after_loss }

/// Whether the newest version takes the time that the stored head recorded for it. A head records it only as it is parked. A
/// fork that never woke stands on its birth root, whose version is older than the one that its head records.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (parked && recorded && !unwoken)))]
pub fn reads_recorded(parked: bool, recorded: bool, unwoken: bool) -> bool { parked && recorded && !unwoken }
