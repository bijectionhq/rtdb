//! What became of every row that a rebuild of a whole state read.
//!
//! A rebuild writes a state into files of a new catalog: the birth of a filtered fork or of a regional replacement, and the
//! boundary root of a lost database. A replacement and a loss successor keep no second copy of what the walk missed, so
//! every source of a table is counted: each file its catalog or its archive names, and the live index. A row counts as kept
//! or under the one reason that left it out, and [`RebuildAccount::settle`] compares what was read of a source with the rows
//! it records. A page that was not read, or a file that was not opened, ends the account there.
//! [`RebuildAccount::closes`] then asks that every source was settled and that the new file holds as many rows as were kept.
//!
//! These counts stay in the process that rebuilds. They are not those of a rewrite ([`crate::account`]), which retires its
//! inputs, may split a row and carries its counts in the record. As there, the counts say nothing about which row was
//! written, or whether a reason fits its row.
//!
//! `verification/verus/compaction_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The rows of one source, by what became of them.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RebuildTally {
    pub read: u64,
    pub kept: u64,
    pub capped: u64,
    pub masked: u64,
    pub above: u64,
    pub unselected: u64,
    pub live: u64,
}

/// Why a rebuild leaves out a row of a source. Each has its count in [`RebuildTally`].
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RebuildReason {
    /// The cap of a fork or a restore hides the row.
    Capped,
    /// The erasure mask of the lineage erases it.
    Masked,
    /// It was written after the cut.
    Above,
    /// The fork's filter does not select it.
    Unselected,
    /// The live index holds the version too, and it is kept from there.
    Live,
}

/// What the rebuild is of. It decides which reasons may leave out a row.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RebuildScope {
    /// A filter selects the rows of a fork. Any other rebuild takes them all.
    pub filtered: bool,
    /// The table is `rtdb$receipts`. An erase redacts a receipt in place and never drops it.
    pub receipts: bool,
}

/// The sources of one table settled so far, of those it has, and the rows kept of them. Only [`Self::settle`] adds one.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[must_use = "rows without a closed account may be missing some"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RebuildAccount {
    sources: usize,
    settled: usize,
    kept: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The rows left out for `why`.
pub open spec fn left_for(tally: RebuildTally, why: RebuildReason) -> u64 {
    match why {
        RebuildReason::Capped => tally.capped,
        RebuildReason::Masked => tally.masked,
        RebuildReason::Above => tally.above,
        RebuildReason::Unselected => tally.unselected,
        RebuildReason::Live => tally.live,
    }
}

/// The rows left out for any reason.
pub open spec fn left_out(tally: RebuildTally) -> int {
    tally.capped + tally.masked + tally.above + tally.unselected + tally.live
}

pub open spec fn excused(tally: RebuildTally, scope: RebuildScope) -> bool {
    &&& tally.unselected > 0 ==> scope.filtered
    &&& tally.masked > 0 ==> !scope.receipts
}

/// A source that records `held` rows is accounted for.
pub open spec fn accounted(tally: RebuildTally, scope: RebuildScope, held: u64) -> bool {
    &&& tally.read == held
    &&& tally.read == tally.kept + left_out(tally)
    &&& excused(tally, scope)
}

/// The count after one more row. A full count stays full, and the source is then refused.
pub open spec fn counted_up(count: u64) -> u64 { if count < u64::MAX { (count + 1) as u64 } else { count } }

impl RebuildAccount {
    pub closed spec fn sources_of(self) -> usize { self.sources }
    pub closed spec fn settled_of(self) -> usize { self.settled }
    pub closed spec fn kept_of(self) -> u64 { self.kept }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == counted_up(count)))]
fn count_up(count: u64) -> u64 { if count < u64::MAX { count + 1 } else { count } }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for RebuildTally {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.read == 0, out.kept == 0, out.capped == 0, out.masked == 0,
        out.above == 0, out.unselected == 0, out.live == 0,
    ))]
    fn default() -> Self {
        Self {
            read: 0,
            kept: 0,
            capped: 0,
            masked: 0,
            above: 0,
            unselected: 0,
            live: 0,
        }
    }
}

impl RebuildTally {
    /// One more row was read and goes into the new file.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.read == counted_up(self.read), out.kept == counted_up(self.kept),
        forall|why: RebuildReason| #[trigger] left_for(out, why) == left_for(self, why),
    ))]
    pub fn keeping(self) -> RebuildTally {
        let mut out = self;
        out.read = count_up(out.read);
        out.kept = count_up(out.kept);
        out
    }

    /// One more row was read and is left out for `why`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.read == counted_up(self.read), out.kept == self.kept,
        forall|other: RebuildReason| #[trigger] left_for(out, other)
            == if other == *why { counted_up(left_for(self, other)) } else { left_for(self, other) },
    ))]
    pub fn leaving(self, why: &RebuildReason) -> RebuildTally {
        let mut out = self;
        out.read = count_up(out.read);
        match *why {
            RebuildReason::Capped => out.capped = count_up(out.capped),
            RebuildReason::Masked => out.masked = count_up(out.masked),
            RebuildReason::Above => out.above = count_up(out.above),
            RebuildReason::Unselected => out.unselected = count_up(out.unselected),
            RebuildReason::Live => out.live = count_up(out.live),
        }
        out
    }
}

/// Whether a source that records `held` rows is accounted for by `tally`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == accounted(*tally, *scope, held)))]
fn accounts_for(tally: &RebuildTally, scope: &RebuildScope, held: u64) -> bool {
    let fates = tally.kept as u128 + tally.capped as u128 + tally.masked as u128
        + tally.above as u128 + tally.unselected as u128 + tally.live as u128;
    tally.read == held && tally.read as u128 == fates
        && (tally.unselected == 0 || scope.filtered)
        && (tally.masked == 0 || !scope.receipts)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RebuildAccount {
    /// The account of a table with `sources` sources, none of them settled.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.sources_of() == sources, out.settled_of() == 0, out.kept_of() == 0,
    ))]
    pub fn over(sources: usize) -> Self { RebuildAccount { sources, settled: 0, kept: 0 } }

    /// Settles one more source, which records `held` rows.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            Some(next) => accounted(*tally, *scope, held) && next.sources_of() == self.sources_of()
                && next.settled_of() == self.settled_of() + 1 && next.kept_of() == self.kept_of() + tally.kept,
            None => !accounted(*tally, *scope, held) || self.settled_of() == usize::MAX
                || self.kept_of() + tally.kept > u64::MAX,
        },
    ))]
    pub fn settle(self, tally: &RebuildTally, scope: &RebuildScope, held: u64) -> Option<Self> {
        if !accounts_for(tally, scope, held) { return None; }
        match (self.settled.checked_add(1), self.kept.checked_add(tally.kept)) {
            (Some(settled), Some(kept)) => Some(RebuildAccount { sources: self.sources, settled, kept }),
            _ => None,
        }
    }

    /// Whether every source was settled and the new file's `rows` rows are all that was kept of them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.settled_of() == self.sources_of() && self.kept_of() == rows),
    ))]
    pub fn closes(self, rows: u64) -> bool { self.settled == self.sources && self.kept == rows }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WHOLE: RebuildScope = RebuildScope { filtered: false, receipts: false };

    fn counted(kept: u64, left: &[RebuildReason]) -> RebuildTally {
        let tally = (0..kept).fold(RebuildTally::default(), |tally, _| tally.keeping());
        left.iter().fold(tally, RebuildTally::leaving)
    }

    #[test]
    fn an_empty_source_settles_without_contributing_a_row() {
        let empty = RebuildTally::default();
        let account = RebuildAccount::over(2).settle(&empty, &WHOLE, 0).unwrap();
        assert!(!RebuildAccount::over(2).settle(&empty, &WHOLE, 0).unwrap().closes(0));
        assert!(account.settle(&empty.keeping(), &WHOLE, 1).unwrap().closes(1));
    }

    #[test]
    fn a_source_settles_only_with_every_row_it_records() {
        let tally = counted(2, &[RebuildReason::Above, RebuildReason::Capped]);
        let settle = |tally: &RebuildTally, held| RebuildAccount::over(1).settle(tally, &WHOLE, held);
        assert!(settle(&tally, 4).unwrap().closes(2));
        assert_eq!(settle(&tally, 5), None, "a page was not read");
        assert_eq!(settle(&tally, 3), None, "a row the file does not record");
        assert_eq!(settle(&RebuildTally::default(), 1), None, "a file was not opened");
        assert_eq!(settle(&RebuildTally { kept: 1, ..tally }, 4), None, "a row was lost for no reason");
        assert!(!settle(&tally, 4).unwrap().closes(1), "a row was kept and not written");
    }

    #[test]
    fn every_source_is_settled() {
        let one = || RebuildAccount::over(2).settle(&counted(1, &[]), &WHOLE, 1).unwrap();
        assert!(!one().closes(1));
        assert!(one().settle(&counted(2, &[]), &WHOLE, 2).unwrap().closes(3));
        assert!(RebuildAccount::over(0).closes(0));
    }

    #[test]
    fn only_a_filter_leaves_rows_unselected_and_no_mask_drops_a_receipt() {
        let settles = |why, scope: RebuildScope| RebuildAccount::over(1).settle(&counted(1, &[why]), &scope, 2).is_some();
        assert!(!settles(RebuildReason::Unselected, WHOLE));
        assert!(settles(RebuildReason::Unselected, RebuildScope { filtered: true, ..WHOLE }));
        assert!(settles(RebuildReason::Masked, WHOLE));
        assert!(!settles(RebuildReason::Masked, RebuildScope { receipts: true, ..WHOLE }));
    }
}
