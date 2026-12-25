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

/// Whether the newest version takes the time that the stored head recorded for it. A head records it only as it is parked. A
/// fork that never woke stands on its birth root, whose version is older than the one that its head records.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (parked && recorded && !unwoken)))]
pub fn reads_recorded(parked: bool, recorded: bool, unwoken: bool) -> bool { parked && recorded && !unwoken }
