//! Fence ledger pagination, drainage bounds and damaged-head evidence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Presence {
    Live,
    Absent,
    Unknown,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Mark {
    Unreadable,
    Marked,
    Unmarked,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum StampAction<T> {
    Read(T),
    Unstamped,
    Lost,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(crate) open spec fn covers(read: u64, through: u64) -> bool {
        through <= read
    }

    pub(crate) open spec fn minimum(drained: Option<u64>) -> u64 {
        match drained { Some(lsn) => lsn, None => 0 }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == minimum(drained),
))]
pub(crate) fn drain_floor(drained: Option<u64>) -> u64 {
    match drained { Some(lsn) => lsn, None => 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covers(read, through),
))]
pub(crate) fn page_covers(read: u64, through: u64) -> bool {
    read >= through
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!continued && !stamped),
))]
pub(crate) fn empty_ledger(continued: bool, stamped: bool) -> bool {
    !continued && !stamped
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match stamp {
        Some(value) => StampAction::Read(value),
        None => if continued { StampAction::Lost } else { StampAction::Unstamped },
    }),
))]
pub(crate) fn stamp_action<T>(continued: bool, stamp: Option<T>) -> StampAction<T> {
    match stamp {
        Some(value) => StampAction::Read(value),
        None if continued => StampAction::Lost,
        None => StampAction::Unstamped,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (floor && issuer && sealed_below),
))]
pub(crate) fn same_branch(floor: bool, issuer: bool, sealed_below: bool) -> bool {
    floor && issuer && sealed_below
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match after { None => true, Some(previous) => previous < id }),
))]
pub(crate) fn after_cursor(id: u128, after: Option<u128>) -> bool {
    match after { None => true, Some(previous) => id > previous }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (advances && fresh),
))]
pub(crate) fn accept_seal(advances: bool, fresh: bool) -> bool {
    advances && fresh
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (last == Some(next)),
))]
pub(crate) fn cursor_valid(next: u128, last: Option<u128>) -> bool {
    match last { None => false, Some(id) => next == id }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match contains { None => Mark::Unreadable, Some(true) => Mark::Marked, Some(false) => Mark::Unmarked }),
))]
pub(crate) fn annex_mark(contains: Option<bool>) -> Mark {
    match contains {
        None => Mark::Unreadable,
        Some(true) => Mark::Marked,
        Some(false) => Mark::Unmarked,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match live { None => Presence::Unknown, Some(true) => Presence::Live, Some(false) => Presence::Absent }),
))]
pub(crate) fn writer_presence(live: Option<bool>) -> Presence {
    match live {
        Some(true) => Presence::Live,
        Some(false) => Presence::Absent,
        None => Presence::Unknown,
    }
}
