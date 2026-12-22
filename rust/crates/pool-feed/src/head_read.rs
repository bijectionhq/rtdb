#![allow(unexpected_cfgs)]

//! A follower reads each database's head itself, at a fixed period, and compares it with what the range owners delivered.
//!
//! An owner's silence is not evidence: only a head read shows whether an advance is missing. [`HeadReads`] keeps the one
//! point a read saw undelivered. Verus area `feed_freshness` proves that a point seen by one read is delivered by the next
//! or the follower is told that history is missing, whatever the owners say.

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

#[cfg(verus_keep_ghost)]
verus! {

impl HeadReads {
    pub closed spec fn seen(self) -> Option<FeedPoint> { self.seen }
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

#[cfg(test)]
mod tests {
    use super::*;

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
