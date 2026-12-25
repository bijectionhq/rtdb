#![allow(unexpected_cfgs)]

//! A follower reads each database's head itself, at a fixed period, and compares it with what the range owners delivered.
//!
//! An owner's silence is not evidence: only a head read shows whether an advance is missing. [`HeadReads`] keeps the one
//! point a read saw undelivered. Verus area `feed_freshness` proves that a point seen by one read is delivered by the next
//! or the follower is told that history is missing, whatever the owners say.
//!
//! [`HeadSweeps`] keeps how far one read of every followed head has shown the follower complete. An owner's word that a
//! range is complete is an [`OwnerWord`], which nothing outside this crate can read. A page's claim is a [`Claim`], and only
//! [`HeadSweeps::claim`] makes one.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How far one database has come: its head's version and the last position committed under it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct FeedPoint {
    pub version: u64,
    pub committed: u64,
}

/// The last point a head read saw that the follower had not been given.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct HeadReads {
    seen: Option<FeedPoint>,
    /// The previous read gave no head.
    unread: bool,
}

/// What a keeper range owner said about the completeness of its range, in Unix microseconds. The owner can lie or be
/// behind, so only [`HeadSweeps::claim`] uses it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct OwnerWord(Option<i64>);

/// That the follower was given every change of some databases acknowledged by a time. The databases are those the follower
/// was resumed with and those named by its first pages. It says nothing of any other database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Claim {
    through_us: i64,
    pages: u64,
}

/// One read of every followed head.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
struct Sweep {
    at_us: i64,
    pages: u64,
    /// The heads not yet read and delivered.
    left: usize,
}

/// The reads of every followed head, taken together. Times are Unix microseconds.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct HeadSweeps {
    /// What the last sweep that found nothing missing showed.
    proved: Option<Claim>,
    /// The sweep under way, until it finds something missing.
    running: Option<Sweep>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl HeadReads {
    pub closed spec fn seen(self) -> Option<FeedPoint> { self.seen }

    pub closed spec fn missed(self) -> bool { self.unread }
}

impl OwnerWord {
    pub closed spec fn said(self) -> Option<i64> { self.0 }
}

impl Claim {
    pub closed spec fn at(self) -> i64 { self.through_us }

    pub closed spec fn named(self) -> u64 { self.pages }
}

impl HeadSweeps {
    /// The time and the pages of the last sweep that found nothing missing.
    pub closed spec fn proved(self) -> Option<(i64, u64)> {
        match self.proved {
            Some(claim) => Some((claim.through_us, claim.pages)),
            None => None,
        }
    }

    /// The time, the pages and the heads left of the sweep under way.
    pub closed spec fn running(self) -> Option<(i64, u64, usize)> {
        match self.running {
            Some(sweep) => Some((sweep.at_us, sweep.pages, sweep.left)),
            None => None,
        }
    }
}

/// What a page may claim: the earlier of the owner's word and the sweeps', for the databases of the sweep, and nothing
/// while either is missing.
pub open spec fn claimed(proved: Option<(i64, u64)>, owner: Option<i64>) -> Option<(i64, u64)> {
    match (proved, owner) {
        (Some(p), Some(o)) => Some((if p.0 <= o { p.0 } else { o }, p.1)),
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

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl Default for HeadReads {
    fn default() -> Self { Self::new() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl HeadReads {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.seen() is None, !out.missed()))]
    pub fn new() -> Self { Self { seen: None, unread: false } }

    /// Records a read that gave no head. True when the previous one gave none either: nobody but the range owners has
    /// answered for a whole period, so a follower that no claim of completeness reaches must be told.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == old(self).missed(), final(self).missed(), final(self).seen() == old(self).seen(),
    ))]
    pub fn unread(&mut self) -> bool {
        let before = self.unread;
        self.unread = true;
        before
    }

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
            !final(self).missed(),
    ))]
    pub fn read(&mut self, held: FeedPoint, read: FeedPoint) -> bool {
        self.unread = false;
        if covers(held, read) {
            self.seen = None;
            return false;
        }
        self.seen = Some(read);
        true
    }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl Default for HeadSweeps {
    fn default() -> Self { Self::new() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl OwnerWord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.said() == through_us))]
    pub(crate) fn new(through_us: Option<i64>) -> Self { Self(through_us) }

    /// Whether the owner said anything.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.said() is Some)))]
    pub(crate) fn is_given(&self) -> bool { self.0.is_some() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Claim {
    /// Every change acknowledged by this time was delivered. A later page can carry a change with an earlier own time,
    /// if it was acknowledged later.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at()))]
    pub fn through_us(&self) -> i64 { self.through_us }

    /// The claim speaks for the databases that the follower was resumed with or that this many first pages named.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.named()))]
    pub fn pages(&self) -> u64 { self.pages }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl HeadSweeps {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.proved() is None, out.running() is None))]
    pub fn new() -> Self { Self { proved: None, running: None } }

    /// Starts a sweep over `followed` heads: every database that the follower was resumed with or that its first `pages`
    /// pages named, except those that ended. The reads start after `at_us` on every clock that may read the claim.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures final(self).running() == Some((at_us, pages, followed)), final(self).proved() == old(self).proved(),
    ))]
    pub fn begin(&mut self, at_us: i64, pages: u64, followed: usize) {
        self.running = Some(Sweep { at_us, pages, left: followed });
    }

    /// Counts one followed head whose read is settled. `held` is what the follower holds now. The sweep shows nothing if
    /// the head is still ahead of that.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).proved() == old(self).proved(),
            final(self).running() == (match old(self).running() {
                Some((at, pages, left)) => if left > 0 && (reads.seen() is Some ==> reaches(held, reads.seen()->0)) {
                    Some((at, pages, (left - 1) as usize))
                } else {
                    None
                },
                None => None,
            }),
    ))]
    pub fn settled(&mut self, reads: &HeadReads, held: FeedPoint) {
        let Some(sweep) = self.running else { return };
        self.running = if sweep.left == 0 || reads.overdue(held) {
            None
        } else {
            Some(Sweep { at_us: sweep.at_us, pages: sweep.pages, left: sweep.left - 1 })
        };
    }

    /// A followed head could not be read. This sweep shows nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures final(self).running() is None, final(self).proved() == old(self).proved(),
    ))]
    pub fn missed(&mut self) { self.running = None; }

    /// Ends the sweep. It shows something only if every head it began with was settled. A clock that went back takes
    /// nothing away.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            final(self).running() is None,
            final(self).proved() == (match old(self).running() {
                Some((at, pages, left)) => if left == 0 && (old(self).proved() is Some ==> old(self).proved()->Some_0.0 < at) {
                    Some((at, pages))
                } else {
                    old(self).proved()
                },
                None => old(self).proved(),
            }),
    ))]
    pub fn finish(&mut self) {
        let Some(sweep) = self.running else { return };
        self.running = None;
        let later = match self.proved {
            Some(before) => before.through_us < sweep.at_us,
            None => true,
        };
        if sweep.left == 0 && later {
            self.proved = Some(Claim { through_us: sweep.at_us, pages: sweep.pages });
        }
    }

    /// What a page may say of a range, given the range owner's word.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some == claimed(self.proved(), owner.said()) is Some,
        out is Some ==> claimed(self.proved(), owner.said()) == Some((out->0.at(), out->0.named())),
    ))]
    pub fn claim(&self, owner: &OwnerWord) -> Option<Claim> {
        match (self.proved, owner.0) {
            (Some(proved), Some(owner)) => Some(Claim {
                through_us: if proved.through_us <= owner { proved.through_us } else { owner },
                pages: proved.pages,
            }),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_owner_s_word_is_passed_on_only_as_far_as_a_sweep_showed() {
        let claim = |sweeps: &HeadSweeps, owner| {
            sweeps.claim(&OwnerWord::new(owner)).map(|claim| (claim.through_us(), claim.pages()))
        };
        let mut sweeps = HeadSweeps::new();
        assert_eq!(claim(&sweeps, Some(100)), None);
        sweeps.begin(40, 2, 1);
        assert_eq!(claim(&sweeps, Some(100)), None, "the sweep is still under way");
        sweeps.settled(&HeadReads::new(), at(1, 1));
        sweeps.finish();
        assert_eq!(claim(&sweeps, Some(100)), Some((40, 2)));
        assert_eq!(claim(&sweeps, Some(30)), Some((30, 2)));
        assert_eq!(claim(&sweeps, None), None);

        sweeps.begin(70, 3, 1);
        sweeps.missed();
        sweeps.finish();
        assert_eq!(claim(&sweeps, Some(100)), Some((40, 2)), "a sweep that could not read a head shows nothing");

        let mut behind = HeadReads::new();
        assert!(behind.read(at(1, 1), at(1, 2)));
        sweeps.begin(80, 3, 1);
        sweeps.settled(&behind, at(1, 1));
        sweeps.finish();
        assert_eq!(claim(&sweeps, Some(100)), Some((40, 2)), "a sweep that found an advance missing shows nothing");

        sweeps.begin(90, 3, 2);
        sweeps.settled(&HeadReads::new(), at(1, 1));
        sweeps.finish();
        assert_eq!(claim(&sweeps, Some(100)), Some((40, 2)), "one head of two was read");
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
    fn a_head_unread_twice_in_a_row_is_told() {
        let mut reads = HeadReads::new();
        assert!(!reads.unread());
        assert!(!reads.read(at(3, 7), at(3, 7)));
        assert!(!reads.unread(), "a read came between");
        assert!(reads.unread());
        assert!(!reads.overdue(at(3, 7)), "an unread head shows no advance");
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
