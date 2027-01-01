//! When an idle change feed goes back to its page.
//!
//! The feed looks once at each version that its head reaches, and it goes back at every fact that a look at rows cannot
//! tell it. Verus area `feed_wait`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the feed has delivered, and what it still asks for.
#[derive(Clone, Copy)]
pub(super) struct FeedWait {
    observed: u64,
    witnessed: Option<u64>,
    through: Option<u64>,
    looked: u64,
}

/// The head that the feed finds.
#[derive(Clone, Copy)]
pub(super) struct Found {
    pub(super) applied: u64,
    pub(super) placed: bool,
    pub(super) floor: Option<u64>,
    pub(super) restored: bool,
}

/// The versions above `after`, through `through`.
#[derive(Clone, Copy)]
pub(super) struct Window {
    pub(super) after: u64,
    pub(super) through: u64,
}

/// The feed must cover both the folded ordering position and the cut of the captured head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    ordering <= out && cut <= out,
    out == ordering || out == cut,
))]
pub(super) fn feed_frontier(ordering: u64, cut: u64) -> u64 {
    if ordering < cut { cut } else { ordering }
}

#[cfg(verus_keep_ghost)]
verus! {

impl Window {
    pub(super) open spec fn holds(self, version: u64) -> bool { self.after < version && version <= self.through }
}

impl FeedWait {
    /// Every version from the start of the wait through this one lies in a window that the feed has taken.
    pub closed spec fn looked_through(self) -> u64 { self.looked }

    /// The earlier of the feed's two cursors.
    pub(super) open spec fn start(observed: u64, witnessed: Option<u64>) -> u64 {
        match witnessed {
            Some(at) => if at < observed { at } else { observed },
            None => observed,
        }
    }

    pub closed spec fn asks(self) -> (u64, Option<u64>, Option<u64>) {
        (self.observed, self.witnessed, self.through)
    }

    /// The witnesses of the feed have to be judged again: their history went back, or is not on one log.
    pub(super) open spec fn judges(self, found: Found) -> bool {
        self.asks().1 matches Some(after) && (found.applied < after || found.placed)
    }

    /// The feed has something to report whatever the new versions wrote.
    pub(super) open spec fn crosses(self, found: Found) -> bool {
        &&& self.asks().0 < found.applied
        &&& found.restored
            || (self.asks().2 matches Some(end) && end <= found.applied)
            || (found.floor matches Some(floor) && self.asks().0 < floor)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FeedWait {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.looked_through() == Self::start(observed, witnessed),
        out.asks() == (observed, witnessed, through),
    ))]
    pub(super) fn begin(observed: u64, witnessed: Option<u64>, through: Option<u64>) -> Self {
        let looked = match witnessed {
            Some(at) if at < observed => at,
            _ => observed,
        };
        Self { observed, witnessed, through, looked }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.judges(found)))]
    pub(super) fn must_judge(self, found: Found) -> bool {
        match self.witnessed {
            Some(after) => found.applied < after || found.placed,
            None => false,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.crosses(found)))]
    pub(super) fn has_crossed(self, found: Found) -> bool {
        if found.applied <= self.observed { return false; }
        let ends = match self.through {
            Some(end) => end <= found.applied,
            None => false,
        };
        let floored = match found.floor {
            Some(floor) => self.observed < floor,
            None => false,
        };
        found.restored || ends || floored
    }

    /// A boundary wakes the page without consuming its window.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is None <==> old(self).crosses(found),
        out is None ==> *final(self) == *old(self),
        out matches Some(w) ==> (w.after == old(self).looked_through() && w.through == found.applied),
        out is Some ==> final(self).looked_through() == if old(self).looked_through() < found.applied {
            found.applied
        } else { old(self).looked_through() },
        final(self).asks() == old(self).asks(),
    ))]
    pub(super) fn next_window(&mut self, found: Found) -> Option<Window> {
        if self.has_crossed(found) { None } else { Some(self.look(found.applied)) }
    }

    /// Takes the versions that the feed has yet to look at.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.after == old(self).looked_through(),
        out.through == applied,
        final(self).looked_through() == if old(self).looked_through() < applied { applied } else { old(self).looked_through() },
        final(self).asks() == old(self).asks(),
    ))]
    pub(super) fn look(&mut self, applied: u64) -> Window {
        let after = self.looked;
        if after < applied { self.looked = applied; }
        Window { after, through: applied }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const QUIET: Found = Found { applied: 9, placed: false, floor: None, restored: false };

    #[test]
    fn crossing_a_boundary_leaves_the_cursor_untouched() {
        let mut wait = FeedWait::begin(5, Some(3), Some(7));
        let found = Found { applied: 7, placed: false, restored: false, floor: None };
        assert!(wait.next_window(found).is_none());
        assert_eq!(wait.next_window(Found { applied: 6, ..found }).map(|w| (w.after, w.through)), Some((3, 6)));
    }

    #[test]
    fn a_feed_window_reaches_both_positions_without_advancing_beyond_them() {
        assert_eq!(feed_frontier(0, u64::MAX), u64::MAX);
        assert_eq!(feed_frontier(u64::MAX, 0), u64::MAX);
        assert_eq!(feed_frontier(7, 7), 7);
    }

    #[test]
    fn a_wait_starts_at_the_earlier_cursor_and_takes_each_version_once() {
        for (witnessed, start) in [(None, 5), (Some(3), 3), (Some(7), 5)] {
            let mut wait = FeedWait::begin(5, witnessed, None);
            let first = wait.look(9);
            assert_eq!((first.after, first.through), (start, 9));
            let regressed = wait.look(8);
            assert!(regressed.after >= regressed.through);
            assert_eq!(wait.look(12).after, 9);
        }
    }

    #[test]
    fn a_wait_ends_at_a_fact_that_no_row_shows() {
        let wait = FeedWait::begin(5, Some(7), Some(12));
        assert!(!wait.has_crossed(QUIET) && !wait.must_judge(QUIET));
        assert!(wait.has_crossed(Found { restored: true, ..QUIET }));
        assert!(wait.has_crossed(Found { floor: Some(6), ..QUIET }));
        assert!(!wait.has_crossed(Found { floor: Some(5), ..QUIET }));
        assert!(wait.has_crossed(Found { applied: 12, ..QUIET }));
        assert!(!wait.has_crossed(Found { applied: 5, restored: true, ..QUIET }));
        assert!(wait.must_judge(Found { applied: 6, ..QUIET }));
        assert!(wait.must_judge(Found { placed: true, ..QUIET }));
    }
}
