//! What the archive still answers for a segment whose log records are about to go.

#![allow(unexpected_cfgs)]

use logkeeper_contract::Lsn;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct SegmentRange {
    pub first: Lsn,
    pub last: Lsn,
    pub segment: u128,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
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
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub struct KeptRecords { range: SegmentRange }

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn spans(pack: Entry, segment: u128, at: u64) -> bool {
    pack.range.segment == segment && pack.range.first.0 <= at && at <= pack.range.last.0
}

pub(super) open spec fn accounted(packs: Seq<Entry>, retired: u64, segment: u128, at: u64) -> bool {
    at <= retired || exists|i: int| 0 <= i < packs.len() && #[trigger] spans(packs[i], segment, at)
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
    fn kept_records_answer_only_for_their_own_range() {
        let kept = KeptRecords::of(&[pack(3, 9, 7)], Lsn(0), span(4, 8, 7)).unwrap();
        assert!(kept.covers(span(4, 8, 7)) && kept.covers(span(5, 6, 7)));
        assert!(!kept.covers(span(4, 9, 7)) && !kept.covers(span(3, 8, 7)) && !kept.covers(span(4, 8, 6)));
    }
}
