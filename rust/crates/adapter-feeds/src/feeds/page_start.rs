//! Where one page of a feed starts, and how far it may read.
//!
//! The scan of an index starts at [`PageStart::first`], and `rtdb_changes::changes::within` judges what it finds. Verus area
//! `feed_delivery` shows that both name the same versions.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_changes::changes::delivery::{is_within, point_untouched_since};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The inclusive index scan encounters no write of the point.
pub(crate) open spec fn scan_misses(writes: Set<u64>, first: u64, through: u64) -> bool {
    forall|at: u64| #[trigger] writes.contains(at) ==> at < first || through < at
}
}

/// The cursor of a page: the end of the commit at `after`, or an event `inside` it.
#[derive(Clone, Copy)]
pub(crate) struct PageStart {
    pub(crate) after: u64,
    pub(crate) inside: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PageStart {
    /// Where a cursor stands: at the end of its commit, or inside it at a receipt.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.after == after, out.inside == (receipt is Some)))]
    pub(super) fn of(after: u64, receipt: Option<[u8; 32]>) -> Self { Self { after, inside: receipt.is_some() } }

    /// The first version that the page can hold an event of.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.after == u64::MAX || self.inside { self.after as int } else { self.after + 1 },
        self.inside || self.after < u64::MAX ==> forall|at: u64, through: u64|
            #[trigger] is_within(at, self.after, through, self.inside) == (out <= at && at <= through),
        forall|writes: Set<u64>, through: u64| #[trigger] scan_misses(writes, out, through) ==>
            point_untouched_since(writes, self.after, through)
            && (self.inside && self.after <= through ==> !writes.contains(self.after)),
    ))]
    pub(super) fn first(self) -> u64 {
        if self.inside || self.after == u64::MAX { self.after } else { self.after + 1 }
    }

    /// The reader has seen nothing of the feed yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.after == 0 && !self.inside)))]
    pub(super) fn is_empty(self) -> bool { self.after == 0 && !self.inside }

    /// Whether the cursor lies inside the commit that a restore went back to, at `cap`. The page then ends with that commit,
    /// and the next one meets the restore.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.inside && cap == Some(self.after))))]
    pub(super) fn finishes(self, cap: Option<u64>) -> bool {
        match cap {
            Some(cap) => self.inside && cap == self.after,
            None => false,
        }
    }

    /// Where the page ends at the latest, so that it holds versions of one table: not past `end`, and before the commit
    /// `drop`, unless the page starts there.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <= end,
        out == if self.after < drop && (self.inside || self.after + 1 < drop) && drop <= end {
            drop - 1
        } else { end as int },
        forall|at: u64| #[trigger] is_within(at, self.after, out, self.inside) ==> is_within(at, self.after, end, self.inside),
        self.inside || self.after < u64::MAX ==> (
            (forall|at: u64| #[trigger] is_within(at, self.after, out, self.inside) ==> at < drop)
            || (forall|at: u64| #[trigger] is_within(at, self.after, out, self.inside) ==> drop <= at)),
    ))]
    pub(super) fn holds_until(self, drop: u64, end: u64) -> u64 {
        let first = self.first();
        if first < drop && drop <= end { drop - 1 } else { end }
    }

    /// A page reaches requested versions held by the head within `most` versions of the cursor.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.after <= out,
        forall|at: u64| self.after < at ==> (#[trigger] is_within(at, self.after, out, self.inside) == (
            at <= seen && at <= self.after + most && (asked matches Some(end) ==> at <= end))),
    ))]
    pub(super) fn reach(self, asked: Option<u64>, seen: u64, most: u64) -> u64 {
        let mut end = if u64::MAX - self.after < most { u64::MAX } else { self.after + most };
        if seen < end { end = seen; }
        let asked = match asked {
            Some(asked) => asked,
            None => end,
        };
        if asked < end { end = asked; }
        if end < self.after { self.after } else { end }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_page_starts_after_its_cursor_and_reads_to_the_nearest_end() {
        let commit = PageStart { after: 7, inside: false };
        let event = PageStart { after: 7, inside: true };
        assert_eq!((commit.first(), event.first()), (8, 7));
        assert_eq!(PageStart { after: u64::MAX, inside: false }.first(), u64::MAX);
        assert!(PageStart { after: 0, inside: false }.is_empty() && !PageStart { after: 0, inside: true }.is_empty());
        assert!(event.finishes(Some(7)) && !event.finishes(Some(8)) && !commit.finishes(Some(7)));
        assert_eq!((commit.holds_until(8, 20), event.holds_until(8, 20)), (20, 7), "a page that starts at a drop reads the table after it");
        assert_eq!((commit.holds_until(10, 20), commit.holds_until(21, 20), commit.holds_until(5, 20)), (9, 20, 20));
        assert_eq!(commit.reach(None, 20, 5), 12);
        assert_eq!(commit.reach(None, 20, u64::MAX), 20);
        assert_eq!(commit.reach(Some(9), 20, 5), 9);
    }
}
