#![allow(unexpected_cfgs)]

//! A follower reads each database's head itself, at a fixed period, and compares it with what the range owners delivered.
//!
//! An owner's silence is not evidence: only a head read shows whether an advance is missing. [`HeadReads`] keeps the one
//! point a read saw undelivered. Verus area `feed_freshness` proves that a point seen by one read is delivered by the next
//! or the follower is told that history is missing, whatever the owners say.
//!
//! [`HeadSweeps`] keeps how far one read of every followed head has shown the follower complete. An owner's word that a
//! range is complete is passed on only up to there.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How far one database has come: its head's version and the last position committed under it.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct FeedPoint {
    pub version: u64,
    pub committed: u64,
}

/// The last point a head read saw that the follower had not been given.
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub struct HeadReads {
    seen: Option<FeedPoint>,
}

/// The reads of every followed head, taken together. Times are Unix microseconds.
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub struct HeadSweeps {
    /// The start of the last sweep that found nothing missing.
    proved: Option<i64>,
    /// The start of the sweep under way, until it finds something missing.
    running: Option<i64>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl HeadReads {
    pub closed spec fn seen(self) -> Option<FeedPoint> { self.seen }
}

impl HeadSweeps {
    pub closed spec fn proved(self) -> Option<i64> { self.proved }

    pub closed spec fn running(self) -> Option<i64> { self.running }
}

/// What a page may claim: the earlier of the owner's word and the sweeps', and nothing while either is missing.
pub open spec fn claimed(proved: Option<i64>, owner: Option<i64>) -> Option<i64> {
    match (proved, owner) {
        (Some(p), Some(o)) => Some(if p <= o { p } else { o }),
        _ => None,
    }
}

pub open spec fn reaches(held: FeedPoint, other: FeedPoint) -> bool {
    other.version <= held.version && other.committed <= held.committed
}

}

/// Whether a follower that holds `held` was given everything up to `other`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reaches(held, other)))]
fn covers(held: FeedPoint, other: FeedPoint) -> bool {
    other.version <= held.version && other.committed <= held.committed
}

#[cfg(not(verus_keep_ghost))]
impl Default for HeadReads {
    fn default() -> Self { Self::new() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl HeadReads {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.seen() is None))]
    pub fn new() -> Self { Self { seen: None } }

    /// Whether the point the previous read saw is still undelivered. The follower must then be told that its history is
    /// incomplete: it had one whole period, and the log could not supply the advance.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.seen() is Some && !reaches(held, self.seen()->0)),
    ))]
    pub fn overdue(&self, held: FeedPoint) -> bool {
        match self.seen {
            Some(seen) => !covers(held, seen),
            None => false,
        }
    }

    /// Records one head read. True when the head is ahead of what the follower holds, which the caller must deliver.
    #[cfg_attr(verus_keep_ghost, verus_spec(ahead =>
        ensures
            ahead == !reaches(held, read),
            final(self).seen() == (if ahead { Some(read) } else { None::<FeedPoint> }),
    ))]
    pub fn read(&mut self, held: FeedPoint, read: FeedPoint) -> bool {
        if covers(held, read) {
            self.seen = None;
            return false;
        }
        self.seen = Some(read);
        true
    }
}

#[cfg(not(verus_keep_ghost))]
impl Default for HeadSweeps {
    fn default() -> Self { Self::new() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl HeadSweeps {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.proved() is None, out.running() is None))]
    pub fn new() -> Self { Self { proved: None, running: None } }

    /// Starts a sweep. Every keeper stamps what it accepts after now with a time past `at_us`, so the caller takes the
    /// error of both clocks off its own time.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures final(self).running() == Some(at_us), final(self).proved() == old(self).proved(),
    ))]
    pub fn begin(&mut self, at_us: i64) { self.running = Some(at_us); }

    /// A followed head could not be read, or is ahead of what the follower was given. This sweep shows nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures final(self).running() is None, final(self).proved() == old(self).proved(),
    ))]
    pub fn missed(&mut self) { self.running = None; }

    /// Ends the sweep. A clock that went back takes nothing away.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).running() is None,
            final(self).proved() == (match (old(self).running(), old(self).proved()) {
                (Some(at), Some(before)) => Some(if before < at { at } else { before }),
                (Some(at), None) => Some(at),
                (None, before) => before,
            }),
    ))]
    pub fn finish(&mut self) {
        let Some(at) = self.running else { return };
        self.running = None;
        let later = match self.proved {
            Some(before) => before < at,
            None => true,
        };
        if later { self.proved = Some(at); }
    }

    /// Through when a page may say its range is complete, given the range owner's word.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == claimed(self.proved(), owner)))]
    pub fn claim(&self, owner: Option<i64>) -> Option<i64> {
        match (self.proved, owner) {
            (Some(proved), Some(owner)) => Some(if proved <= owner { proved } else { owner }),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_owner_s_word_is_passed_on_only_as_far_as_a_sweep_showed() {
        let mut sweeps = HeadSweeps::new();
        assert_eq!(sweeps.claim(Some(100)), None);
        sweeps.begin(40);
        assert_eq!(sweeps.claim(Some(100)), None, "the sweep is still under way");
        sweeps.finish();
        assert_eq!(sweeps.claim(Some(100)), Some(40));
        assert_eq!(sweeps.claim(Some(30)), Some(30));
        assert_eq!(sweeps.claim(None), None);

        sweeps.begin(70);
        sweeps.missed();
        sweeps.finish();
        assert_eq!(sweeps.claim(Some(100)), Some(40), "a sweep that found an advance missing shows nothing");
    }

    fn at(version: u64, committed: u64) -> FeedPoint { FeedPoint { version, committed } }

    #[test]
    fn an_advance_one_read_saw_is_delivered_by_the_next_or_the_follower_is_told() {
        let mut reads = HeadReads::new();
        assert!(!reads.read(at(3, 7), at(3, 7)));
        assert!(!reads.overdue(at(3, 7)));

        assert!(reads.read(at(3, 7), at(3, 9)));
        assert!(reads.overdue(at(3, 7)), "nothing was delivered");
        assert!(reads.overdue(at(3, 8)), "part of the advance was delivered");
        assert!(!reads.overdue(at(3, 9)));
        assert!(!reads.overdue(at(4, 12)), "a later head covers it");
    }

    #[test]
    fn a_new_head_at_the_same_position_is_an_advance() {
        let mut reads = HeadReads::new();
        assert!(reads.read(at(3, 7), at(4, 7)));
        assert!(reads.overdue(at(3, 9)));
        assert!(!reads.read(at(4, 9), at(4, 9)));
        assert!(!reads.overdue(at(4, 9)));
    }
}
