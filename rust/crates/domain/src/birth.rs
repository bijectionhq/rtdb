//! Passive birth identity and lifecycle windows shared by callers and the cell.
//! Only a database decides expiry, from its receipt watermark or preparation clock.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Retry horizon from the issue stamp of a lifecycle key.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const LIFECYCLE_RETRY_MILLIS: u64 = 24 * 60 * 60 * 1_000;

/// Time from preparation to expiry of a fork whose attachment has not begun.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FORK_RESERVATION_MILLIS: i64 = 5 * 60 * 1_000;

/// Last representable timer deadline when the keeper observed preparation at `began`.
/// The timer is fixed before creating a child. A retry never extends it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if began + 300_000 > i64::MAX { i64::MAX as int } else { began + 300_000 },
    out >= began,
))]
pub fn reservation_end(began: i64) -> i64 {
    if began > i64::MAX - FORK_RESERVATION_MILLIS { i64::MAX } else { began + FORK_RESERVATION_MILLIS }
}

/// Only an omitted key selects the database's own bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == if provided@.len() == 0 { database@ } else { provided@ },
    out@.len() > 0,
    out@.len() <= 64 <==> provided@.len() <= 64,
))]
pub fn feed_key<'a>(provided: &'a [u8], database: &'a [u8; 16]) -> &'a [u8] {
    if provided.is_empty() { database.as_slice() } else { provided }
}

/// Only the presence of a selection survives disposal. Its ranges and digest
/// can contain row identities that must remain erasable.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub enum EndedBirth {
    Sealed { inherits_all: bool, filtered: bool },
    /// A native control frame opens a local child above the parent's root,
    /// even if the request selected an older cut. There is no remote signature.
    Control { inherits_all: bool, filtered: bool, first_frame: u64 },
    BeforeSeal,
}

/// A hosted deadline is a positive keeper timestamp. A local control
/// frame can have a logical timestamp of zero or earlier. A hosted child has a log of its own, which begins at one, and
/// `position` is the end of that log. A local child goes on with the positions of its parent.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct EndedFork {
    pub head_version: u64,
    pub unreadable_by: i64,
    pub position: u64,
    pub parent_cut: u64,
    pub birth: EndedBirth,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (ended.head_version > 0 && match ended.birth {
        EndedBirth::BeforeSeal => ended.position == 0 && ended.unreadable_by > 0,
        EndedBirth::Sealed { inherits_all, filtered } =>
            ended.position > 0 && filtered != inherits_all && ended.unreadable_by > 0,
        EndedBirth::Control { inherits_all, filtered, first_frame } =>
            ended.parent_cut < first_frame && first_frame <= ended.position && filtered != inherits_all,
    }),
))]
pub fn ended_as_ordered(ended: &EndedFork) -> bool {
    if ended.head_version == 0 { return false; }
    match &ended.birth {
        EndedBirth::BeforeSeal => ended.position == 0 && ended.unreadable_by > 0,
        EndedBirth::Sealed { inherits_all, filtered } =>
            ended.position > 0 && *filtered != *inherits_all && ended.unreadable_by > 0,
        EndedBirth::Control { inherits_all, filtered, first_frame } =>
            ended.parent_cut < *first_frame && *first_frame <= ended.position && *filtered != *inherits_all,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn every_frame_of_a_child_needs_birth_evidence() {
    let ended = |position, unreadable_by, birth| ended_as_ordered(&EndedFork {
        head_version: 1, unreadable_by, position, parent_cut: 7, birth,
    });
    let sealed = || EndedBirth::Sealed { inherits_all: true, filtered: false };
    let control = |first_frame| EndedBirth::Control { inherits_all: false, filtered: true, first_frame };
    assert!(ended(1, 1, sealed()) && ended(0, 1, EndedBirth::BeforeSeal));
    assert!(!ended(0, 1, sealed()) && !ended(1, 1, EndedBirth::BeforeSeal) && !ended(7, 1, EndedBirth::BeforeSeal));
    assert!(!ended(8, 1, EndedBirth::Sealed { inherits_all: true, filtered: true }));
    assert!(!ended(8, 0, sealed()));
    assert!(ended(11, 0, control(11)) && !ended(11, 0, control(7)) && !ended(11, 0, control(12)));
}
