//! When the reviews of one member's share of an erase act.
//!
//! The member's work starts at one of its own instants, is driven whatever holds it a day before the margin, and raises an
//! incident from the margin on. Whatever is still owed is reviewed at the next of these times at the latest.
//!
//! Verus area `member_due`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::deadline;

/// How long before the deadline of an erase its owed work raises incidents, in microseconds.
pub(super) const MARGIN: u64 = 604_800_000_000;

/// How long before [`MARGIN`] a review drives a quiet member whatever holds it, although a wake already made it take the
/// erase in, in microseconds. Without it the first visit that tries again would also be the first that raises the incident.
pub(super) const DRIVE_LEAD: u64 = 86_400_000_000;

/// How far apart the instants lie at which a member starts the work it owes to erases, in microseconds. All erases that it
/// owes at one of them share one wake, so a member is woken at most twice a day for erases that go as they should.
pub(super) const WAKE_PERIOD: u64 = 43_200_000_000;

/// How long after an erase a member starts its share at the earliest, in microseconds. The issuer's pass rewrites the files
/// first. With [`WAKE_PERIOD`] the share starts within 13 hours, before the purge target of 24 hours.
pub(super) const REWRITE_LEAD: u64 = 3_600_000_000;

/// Each time is no later than the next.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Due {
    /// The member's work starts: it is woken where its newest root does not show the erase yet.
    pub(super) start: i64,
    /// It is driven whatever holds it.
    pub(super) pressing: i64,
    /// What is still owed raises incidents.
    pub(super) paging: i64,
}

/// How far a review drives a member that still owes an erase.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Drive {
    /// The member's work has not started.
    Waits,
    /// It started: what the member's newest root does not show yet is worth a wake ([`Collector::awaits_writer`](super::Collector::awaits_writer)).
    Unresolved,
    /// The incident is a day away: whatever holds the erase is tried again.
    Pressing,
}

/// Work requested before the paging margin. A run without a position retries every hold.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FrameDrive {
    Wait,
    Run(Option<u64>),
}

/// A lapsed image turn needs a writer even before the ordinary start.
/// A pressing hold on either surface broadens the request to all holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Wait <==> (frames is Waits && images is Waits && !lapsed),
    out == FrameDrive::Run(None) <==> (frames is Pressing || images is Pressing),
    out == FrameDrive::Run(Some(position)) <==> (
        !(frames is Pressing) && !(images is Pressing) && (lapsed || frames is Unresolved || images is Unresolved)),
))]
pub fn frame_drive_step(frames: Drive, images: Drive, lapsed: bool, position: u64) -> FrameDrive {
    match (frames, images) {
        (Drive::Pressing, _) | (_, Drive::Pressing) => FrameDrive::Run(None),
        (Drive::Waits, Drive::Waits) if !lapsed => FrameDrive::Wait,
        _ => FrameDrive::Run(Some(position)),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn either_pressing_surface_overrides_a_targeted_wake() {
    use Drive::*;
    assert_eq!(frame_drive_step(Waits, Waits, false, 9), FrameDrive::Wait);
    assert_eq!(frame_drive_step(Waits, Waits, true, 9), FrameDrive::Run(Some(9)));
    assert_eq!(frame_drive_step(Unresolved, Waits, false, 9), FrameDrive::Run(Some(9)));
    assert_eq!(frame_drive_step(Waits, Unresolved, false, 9), FrameDrive::Run(Some(9)));
    assert_eq!(frame_drive_step(Unresolved, Pressing, false, 9), FrameDrive::Run(None));
    assert_eq!(frame_drive_step(Pressing, Waits, true, 9), FrameDrive::Run(None));
}

/// What a review at one instant does about an erase that is still owed.
pub(super) struct Review {
    pub(super) drive: Drive,
    /// It raises an incident.
    pub(super) late: bool,
    pub(super) next: i64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn earlier(at: int, lead: int) -> int { if at - lead < i64::MIN { i64::MIN as int } else { at - lead } }

impl Due {
    pub(super) open spec fn ordered(self) -> bool { self.start <= self.pressing <= self.paging }
}

}

/// The instant `lead` before `at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == earlier(at as int, lead as int)))]
pub(super) fn before(at: i64, lead: u64) -> i64 {
    let instant = at as i128 - lead as i128;
    if instant < i64::MIN as i128 { i64::MIN } else { instant as i64 }
}

/// The times of an erase due at `erase_by`, for a member whose own instant is `wake`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.ordered(),
        out.paging == earlier(erase_by as int, MARGIN as int),
        out.pressing == earlier(out.paging as int, DRIVE_LEAD as int),
        out.start <= wake,
        out.start == wake || out.start == out.pressing,
))]
pub(super) fn due(erase_by: i64, wake: i64) -> Due {
    let paging = before(erase_by, MARGIN);
    let pressing = before(paging, DRIVE_LEAD);
    let start = if wake < pressing { wake } else { pressing };
    Due { start, pressing, paging }
}

/// The first instant of a member at which the pass of an erase from `erased` had its lead. `seed` places the instants of the
/// member within the period.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == i64::MAX || out >= erased + REWRITE_LEAD,
        erased >= 0 ==> out < erased + REWRITE_LEAD + WAKE_PERIOD,
))]
pub(super) fn wake(erased: i64, seed: u64) -> i64 {
    let after = (if erased > 0 { erased as u64 } else { 0 }) + REWRITE_LEAD;
    let instant = after + deadline::until_instant(after, seed % WAKE_PERIOD, WAKE_PERIOD);
    if instant < i64::MAX as u64 { instant as i64 } else { i64::MAX }
}

/// What a review does at a time that is `upper` at most. `regular` is the next regular review, `None` past the range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.late == (due.paging <= upper),
        out.drive is Pressing <==> due.pressing <= upper,
        out.drive is Waits <==> upper < due.start && upper < due.pressing,
        due.ordered() ==> out.next <= due.paging && (out.drive is Waits ==> out.next <= due.start)
            && (!(out.drive is Pressing) ==> out.next <= due.pressing),
        regular matches Some(regular) ==> out.next <= regular,
))]
pub(super) fn review(due: Due, upper: i64, regular: Option<i64>) -> Review {
    let started = deadline::pages(Some(due.start), Some(upper));
    let presses = deadline::pages(Some(due.pressing), Some(upper));
    let drive = if presses { Drive::Pressing } else if started { Drive::Unresolved } else { Drive::Waits };
    let stop = deadline::next_stop(started, due.start, deadline::next_stop(presses, due.pressing, due.paging));
    Review { drive, late: deadline::pages(Some(due.paging), Some(upper)), next: deadline::next_review(regular, stop) }
}
