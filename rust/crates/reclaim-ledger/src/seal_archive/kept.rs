//! What the archive still answers for a segment whose log records are about to go.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Lsn;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SegmentRange {
    pub first: Lsn,
    pub last: Lsn,
    pub segment: u128,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Entry {
    pub(super) range: SegmentRange,
    pub(super) birth: bool,
    /// The pack's length. The archive's stock is a sum of these, so no reader lists or opens a pack to measure it.
    pub(super) bytes: u64,
}

/// The archive's index accounts for every record of a range: a pack holds it, or collection let its pack go after the
/// floor and every retry that it answers had passed.
///
/// A root answers a recovery and holds rows. It holds no frame, so a receipt, a retry, a certificate and an export read
/// this evidence once the segment is gone. A puncture and a segment drop therefore take this value beside their trim basis.
///
/// Only [`super::Archive::kept`] gives one out.
///
/// ```compile_fail,E0451
/// use rtdb_reclaim_ledger::seal_archive::{KeptRecords, SegmentRange};
/// fn kept(range: SegmentRange) -> KeptRecords { KeptRecords { range } }
/// ```
#[must_use]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct KeptRecords { range: SegmentRange }

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn spans(pack: Entry, segment: u128, at: u64) -> bool {
    pack.range.segment == segment && pack.range.first.0 <= at && at <= pack.range.last.0
}

pub(super) open spec fn accounted(packs: Seq<Entry>, retired: u64, segment: u128, at: u64) -> bool {
    at <= retired || exists|i: int| 0 <= i < packs.len() && #[trigger] spans(packs[i], segment, at)
}

/// One of the first `count` packs holds `at`.
pub(super) open spec fn held(packs: Seq<Entry>, count: int, at: u64) -> bool {
    exists|i: int| 0 <= i < count && (#[trigger] packs[i]).range.first.0 <= at && at <= packs[i].range.last.0
}

impl KeptRecords {
    pub closed spec fn named(self) -> SegmentRange { self.range }
}
}

/// The first position of `range` that no pack of its segment holds and collection did not retire. `packs` ascend, as the
/// manifest decoder checks. In another order this could name a position too early, and never one too late.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None ==> forall|at: u64| range.first.0 <= at <= range.last.0 ==>
        #[trigger] accounted(packs@, retired.0, range.segment, at),
    out matches Some(next) ==> range.first.0 <= next.0 <= range.last.0
        && forall|at: u64| range.first.0 <= at < next.0 ==> #[trigger] accounted(packs@, retired.0, range.segment, at),
))]
pub(super) fn first_missing(packs: &[Entry], retired: Lsn, range: SegmentRange) -> Option<Lsn> {
    if range.first.0 > range.last.0 || range.last.0 <= retired.0 { return None; }
    let mut next = if range.first.0 <= retired.0 { retired.0 + 1 } else { range.first.0 };
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= packs@.len(),
            range.first.0 <= next <= range.last.0,
            forall|at: u64| range.first.0 <= at < next ==> #[trigger] accounted(packs@, retired.0, range.segment, at),
        decreases packs@.len() - i,
    ))]
    while i < packs.len() {
        let pack = packs[i].range;
        if pack.segment == range.segment && pack.first.0 <= next && next <= pack.last.0 {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|at: u64| range.first.0 <= at <= pack.last.0 implies
                    #[trigger] accounted(packs@, retired.0, range.segment, at) by {
                    if at >= next { assert(spans(packs@[i as int], range.segment, at)); }
                }
            }
            if pack.last.0 >= range.last.0 { return None; }
            next = pack.last.0 + 1;
        }
        i += 1;
    }
    Some(Lsn(next))
}

/// How many of the first `limit` packs follow each other without a gap, from what collection already let go. Collection
/// records one position for everything that it let go, so it may pass only records that a pack held.
///
/// Positions of a log leave none out, across its segments too. The first pack of a log that let none go starts the log:
/// it holds the birth, or position one. A gap is a pack that is still under way, or a lost one, and collection stops there.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires limit <= packs@.len(),
    ensures
        out <= limit,
        out > 0 && retired.0 == 0 ==> packs@[0].birth || packs@[0].range.first.0 <= 1,
        out > 0 ==> forall|at: u64| (if retired.0 == 0 { packs@[0].range.first.0 <= at } else { retired.0 < at })
            && at <= packs@[out - 1].range.last.0 ==> #[trigger] held(packs@, out as int, at),
))]
pub(super) fn whole_prefix(packs: &[Entry], retired: Lsn, limit: usize) -> usize {
    let mut passed = retired.0;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= limit, limit <= packs@.len(),
            i == 0 ==> passed == retired.0,
            i > 0 ==> passed == packs@[i - 1].range.last.0,
            i > 0 && retired.0 == 0 ==> packs@[0].birth || packs@[0].range.first.0 <= 1,
            i > 0 ==> forall|at: u64| (if retired.0 == 0 { packs@[0].range.first.0 <= at } else { retired.0 < at })
                && at <= passed ==> #[trigger] held(packs@, i as int, at),
        decreases limit - i,
    ))]
    while i < limit {
        let pack = packs[i];
        let first = pack.range.first.0;
        let follows = if i == 0 && retired.0 == 0 { pack.birth || first <= 1 } else { first > 0 && first - 1 == passed };
        if !follows { return i; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: u64| (if retired.0 == 0 { packs@[0].range.first.0 <= at } else { retired.0 < at })
                && at <= pack.range.last.0 implies #[trigger] held(packs@, i as int + 1, at) by {
                if i > 0 && at <= passed {
                    assert(held(packs@, i as int, at));
                    let j = choose|j: int| 0 <= j < i && (#[trigger] packs@[j]).range.first.0 <= at && at <= packs@[j].range.last.0;
                    assert(packs@[j].range.first.0 <= at);
                } else {
                    assert(packs@[i as int].range.first.0 <= at);
                }
            }
        }
        passed = pack.range.last.0;
        i += 1;
    }
    limit
}

/// Whether the index accounts for every record from the start of the log through `through`, in whichever segment. A key
/// sweep that cannot name a segment's range asks this in place of [`KeptRecords`].
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out && through.0 > retired.0 ==> packs@.len() > 0
        && (retired.0 == 0 ==> packs@[0].birth || packs@[0].range.first.0 <= 1)
        && forall|at: u64| (if retired.0 == 0 { packs@[0].range.first.0 <= at } else { retired.0 < at })
            && at <= through.0 ==> #[trigger] held(packs@, packs@.len() as int, at),
))]
pub(super) fn whole_through(packs: &[Entry], retired: Lsn, through: Lsn) -> bool {
    if through.0 <= retired.0 { return true; }
    let count = whole_prefix(packs, retired, packs.len());
    let out = count > 0 && through.0 <= packs[count - 1].range.last.0;
    #[cfg(verus_keep_ghost)]
    proof! {
        if out {
            assert forall|at: u64| (if retired.0 == 0 { packs@[0].range.first.0 <= at } else { retired.0 < at })
                && at <= through.0 implies #[trigger] held(packs@, packs@.len() as int, at) by {
                assert(held(packs@, count as int, at));
                let j = choose|j: int| 0 <= j < count && (#[trigger] packs@[j]).range.first.0 <= at && at <= packs@[j].range.last.0;
                assert(packs@[j].range.first.0 <= at);
            }
        }
    }
    out
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl KeptRecords {
    /// `None` when the index does not account for some record of `range`. An empty range has none to lose.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(kept) ==> kept.named() == range && forall|at: u64| range.first.0 <= at <= range.last.0 ==>
            #[trigger] accounted(packs@, retired.0, range.segment, at),
    ))]
    pub(super) fn of(packs: &[Entry], retired: Lsn, range: SegmentRange) -> Option<Self> {
        if first_missing(packs, retired, range).is_some() { return None; }
        Some(Self { range })
    }

    /// Whether this accounts for every record of `range`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.named().segment == range.segment && self.named().first.0 <= range.first.0
            && range.last.0 <= self.named().last.0),
    ))]
    pub fn covers(&self, range: SegmentRange) -> bool {
        self.range.segment == range.segment && self.range.first.0 <= range.first.0 && range.last.0 <= self.range.last.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pack(first: u64, last: u64, segment: u128) -> Entry {
        Entry { range: span(first, last, segment), birth: false, bytes: 1 }
    }

    fn span(first: u64, last: u64, segment: u128) -> SegmentRange {
        SegmentRange { first: Lsn(first), last: Lsn(last), segment }
    }

    #[test]
    fn a_segment_is_kept_only_when_its_packs_leave_no_gap() {
        let packs = [pack(1, 1, 7), pack(2, 5, 7), pack(8, 9, 7), pack(10, 12, 8)];
        assert!(KeptRecords::of(&packs, Lsn(0), span(1, 5, 7)).is_some());
        assert_eq!(first_missing(&packs, Lsn(0), span(1, 9, 7)), Some(Lsn(6)), "a later pack does not hide a gap");
        assert_eq!(first_missing(&packs, Lsn(7), span(1, 9, 7)), None, "collection let the older packs go");
        assert_eq!(first_missing(&packs, Lsn(0), span(10, 12, 7)), Some(Lsn(10)), "another segment's pack holds other records");
        assert_eq!(first_missing(&packs, Lsn(0), span(8, 11, 7)), Some(Lsn(10)));
        assert!(KeptRecords::of(&packs, Lsn(0), span(13, 12, 9)).is_some(), "an empty segment has nothing to lose");
    }

    #[test]
    fn collection_passes_no_gap_between_packs() {
        let whole = |packs: &[Entry], retired| whole_prefix(packs, Lsn(retired), packs.len());
        let packs = [pack(1, 4, 7), pack(5, 9, 7), pack(12, 13, 8)];
        assert_eq!(whole(&packs, 0), 2);
        assert_eq!(whole(&packs[1..], 4), 1);
        assert_eq!(whole(&packs[1..], 3), 0, "the pack below it is missing");
        assert_eq!(whole(&packs[2..], 11), 1);
        assert_eq!(whole_prefix(&packs, Lsn(0), 1), 1);
        // A child's log starts past its birth cut. Only a first pack that holds the birth shows that nothing precedes it.
        assert_eq!(whole(&packs[1..], 0), 0);
        assert_eq!(whole(&[Entry { birth: true, ..pack(5, 9, 7) }], 0), 1);
    }

    #[test]
    fn a_history_is_accounted_for_only_up_to_its_first_gap() {
        let packs = [pack(1, 4, 7), pack(5, 9, 8), pack(12, 13, 9)];
        assert!(whole_through(&packs, Lsn(0), Lsn(9)), "the packs of two segments follow each other");
        assert!(!whole_through(&packs, Lsn(0), Lsn(10)) && !whole_through(&packs, Lsn(0), Lsn(13)));
        assert!(whole_through(&packs[1..], Lsn(4), Lsn(9)) && !whole_through(&packs[1..], Lsn(3), Lsn(9)));
        assert!(whole_through(&[], Lsn(9), Lsn(9)) && !whole_through(&[], Lsn(9), Lsn(10)));
    }

    #[test]
    fn kept_records_answer_only_for_their_own_range() {
        let kept = KeptRecords::of(&[pack(3, 9, 7)], Lsn(0), span(4, 8, 7)).unwrap();
        assert!(kept.covers(span(4, 8, 7)) && kept.covers(span(5, 6, 7)));
        assert!(!kept.covers(span(4, 9, 7)) && !kept.covers(span(3, 8, 7)) && !kept.covers(span(4, 8, 6)));
    }
}
