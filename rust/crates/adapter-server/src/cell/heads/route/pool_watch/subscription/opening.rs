//! What a subscription owes for the history between its starting cut and the feed position it opened at.
//!
//! A subscription without a sampled feed position starts at the feed's tail, so the feed never reports a commit at or
//! below that tail. The subscription asks for the database's committed end in a round sent after the sample: every commit
//! is then at or below that end, or becomes a feed entry after the sample. This decides what the round adds.
//!
//! `verification/verus/watch_opening` mounts this file; the link area `watch_opening` proves `unreported` equal to
//! Lean `RTDB.Read.WatchOpening.unreported`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The last position that a subscription reported, or its starting cut before the first report. It moves only in
/// [`Reported::report`], so a subscription names no position twice and none out of order.
pub(super) struct Reported(u64);

#[cfg(verus_keep_ghost)]
verus! {

impl Reported {
    pub closed spec fn at(self) -> u64 { self.0 }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Reported {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.at() == cut))]
    pub(super) fn starting_at(cut: u64) -> Self { Self(cut) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at()))]
    pub(super) fn position(&self) -> u64 { self.0 }

    /// The report that `position` calls for: the opening round's committed end, or a feed entry. None when the subscriber
    /// already holds it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == (if old(self).at() < position { Some(position) } else { None }),
            final(self).at() == (if old(self).at() < position { position } else { old(self).at() }),
    ))]
    pub(super) fn report(&mut self, position: u64) -> Option<u64> {
        let owed = unreported(self.0, position);
        if let Some(position) = owed { self.0 = position; }
        owed
    }
}

/// What a subscriber that holds everything through `held` is still owed of `committed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if held < committed { Some(committed) } else { None },
))]
// lean-link: watch_opening = RTDB.Read.WatchOpening.unreported
pub(crate) fn unreported(held: u64, committed: u64) -> Option<u64> {
    if held < committed { Some(committed) } else { None }
}

#[test]
fn a_subscription_reports_each_advance_once_and_in_order() {
    let mut reported = Reported::starting_at(3);
    assert_eq!(reported.report(9), Some(9));
    assert_eq!(reported.report(7), None);
    assert_eq!(reported.report(9), None);
    assert_eq!(reported.report(10), Some(10));
    assert_eq!(reported.position(), 10);
}

#[test]
fn a_starting_cut_below_the_committed_end_owes_that_end() {
    assert_eq!(unreported(3, 9), Some(9));
    assert_eq!(unreported(9, 9), None);
    assert_eq!(unreported(10, 9), None);
}
