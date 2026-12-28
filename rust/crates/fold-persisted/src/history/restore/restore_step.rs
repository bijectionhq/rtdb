//! Which staging release a restore marker binds, what undid a position, and what a feed is told of it.
//!
//! `verification/verus/w17_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a restore marker says of the staging root that it leaves.
#[derive(Clone, Copy)]
pub(super) struct StagingEdit {
    /// The bytes that the new root still charges.
    pub(super) charged: u64,
    /// The edit has a decision time, so a transaction made it.
    pub(super) decided: bool,
    /// The new root names a ledger of releases.
    pub(super) released: bool,
    /// That ledger is the one from before.
    pub(super) same_ledger: bool,
}

#[derive(Clone, Copy)]
pub(super) enum StagingRelease {
    /// Nothing was charged, so nothing is released.
    Keep,
    Apply,
    Refuse,
}

/// Which restore a feed is told of before any page.
#[derive(Clone, Copy)]
pub(super) enum FeedReport {
    /// The one that undid its cursor.
    Undone,
    /// The one that went back to its cursor.
    AtCap,
    Nothing,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The edit gives back all that is staged, under a new ledger, and no transaction made it.
pub(super) open spec fn gives_back(edit: StagingEdit) -> bool {
    edit.charged == 0 && !edit.decided && edit.released && !edit.same_ledger
}

}

/// Whether an edit gives back all that is staged, under a new ledger.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> gives_back(edit)))]
pub(super) fn releases_all(edit: StagingEdit) -> bool {
    edit.charged == 0 && !edit.decided && edit.released && !edit.same_ledger
}

/// What a restore does to a staging root that charges `charged` bytes. A marker releases exactly where bytes are charged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Keep <==> charged == 0 && edit is None,
        out is Apply <==> charged > 0 && edit is Some && gives_back(edit->0),
))]
pub(super) fn staging_release(charged: u64, edit: Option<StagingEdit>) -> StagingRelease {
    match edit {
        None => if charged == 0 { StagingRelease::Keep } else { StagingRelease::Refuse },
        Some(edit) => if charged > 0 && releases_all(edit) { StagingRelease::Apply } else { StagingRelease::Refuse },
    }
}

/// The position that a database was born at, above which no inherited restore undid anything of it. One that no parent bore
/// has no such position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match forked_at { Some(at) => at, None => u64::MAX }),
))]
pub(super) fn birth_cut(forked_at: Option<u64>) -> u64 {
    match forked_at { Some(at) => at, None => u64::MAX }
}

/// The incarnation that later versions belong to: the marker of the newest restore, or 0 from birth on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        marker is None ==> out == 0,
        marker is Some ==> out == marker->0,
))]
pub(super) fn incarnation(marker: Option<u64>) -> u64 {
    match marker { Some(marker) => marker, None => 0 }
}

/// The cap that a reader of an undone position goes back to: the one of a restore of this database before an `inherited` one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> here is None && inherited is None,
        here is Some ==> out == here,
        here is None ==> out == inherited,
))]
pub(super) fn undone_cap(here: Option<u64>, inherited: Option<u64>) -> Option<u64> {
    match here { Some(cap) => Some(cap), None => inherited }
}

/// Which restore a feed is told of: the one that `undone` its cursor, before one that went back to it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Undone <==> undone,
        out is AtCap <==> !undone && at_cap,
))]
pub(super) fn feed_report(undone: bool, at_cap: bool) -> FeedReport {
    if undone { FeedReport::Undone } else if at_cap { FeedReport::AtCap } else { FeedReport::Nothing }
}

/// A cursor in an undone interval must rebuild from exactly the restore that undid it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> undone is None,
    out matches Err(mark) ==> undone == Some(mark),
))]
pub(super) fn resume<T>(undone: Option<T>) -> Result<(), T> {
    match undone {
        Some(mark) => Err(mark),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::resume;

    #[test]
    fn only_an_undone_cursor_returns_its_restore() {
        assert_eq!(resume::<u64>(None), Ok(()));
        assert_eq!(resume(Some((3, 10))), Err((3, 10)));
    }
}
