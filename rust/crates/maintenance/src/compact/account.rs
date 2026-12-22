//! What became of every row a rewrite read.
//!
//! A rewrite retires its inputs, so a row that is in none of its outputs is gone. It may leave a row out for a recorded
//! reason only, and the job names those reasons before it reads a row ([`Grants`]). The merge counts each row it reads and
//! each it leaves out, by reason ([`Tally`]). [`Accounted::settle`] takes one input's count,
//! [`Accounted::written`] asks that every input was counted and the outputs hold as many rows as were kept, and
//! [`Written::recorded`] that the stored files record them. The publication takes the inputs it retires from [`KeptRows`],
//! which only that chain makes. A row lost for no reason, a page not read and an input not counted each end the chain, and
//! the inputs then stay live. A flush is a rewrite of the log's tail that no reason excuses ([`Written::of_flush`]).
//!
//! The count a file records is of the whole file, so a job reads the whole of each input: its partition is that of its
//! inputs, never a part of it. A job over a part would be refused, falsely.
//!
//! `RTDB.Repr.Account` says what the counts give. `verification/verus/compaction_step` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::coord::DatabaseId;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The rows of one input, by what became of them.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, Default, PartialEq, Eq))]
pub struct Tally {
    /// The rows the input's pages hold.
    pub read: u64,
    /// The rows added where one row of a level-0 file became several, each current over a part of its valid time.
    pub split: u64,
    /// The rows written to an output.
    pub kept: u64,
    /// A fork ancestor's cap hides the row.
    pub capped: u64,
    /// The row belongs to a cell another file is read for.
    pub unowned: u64,
    /// Rows of the same level-0 file and time cover it whole, or its valid time is empty.
    pub overwritten: u64,
    /// Its retry horizon has passed.
    pub expired: u64,
    /// The erasure mask of the lineage erases it.
    pub masked: u64,
    /// An erase the rewrite read, and keeps, covers it.
    pub marked: u64,
    /// Versions before the horizon superseded it whole.
    pub superseded: u64,
}

/// The reasons for which a rewrite may leave out a row of one input.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, Default, PartialEq, Eq))]
pub struct Grants {
    pub cap: bool,
    pub cells: bool,
    pub level_zero: bool,
    pub retry_floor: bool,
    pub mask: bool,
    pub marker: bool,
    pub horizon: bool,
}

/// The sources whose every row is accounted for, and the rows kept of them, all of one database. A source is an input
/// file of a rewrite, or the versions a flush takes. Only [`Accounted::settle`] adds one.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct Accounted<S> {
    database: DatabaseId,
    sources: Vec<S>,
    kept: u64,
}

/// The outputs hold every row that was kept of every source. Only [`Accounted::written`] makes one.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct Written<S> {
    database: DatabaseId,
    sources: Vec<S>,
    rows: u64,
}

/// The stored files record every row that was kept of `sources`. The publication that retires the sources, or ends the
/// log's claim on them, takes them from here. Only [`Written::recorded`] makes one.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct KeptRows<S> {
    sources: Vec<S>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Every row read, and every row a split added, was kept or left out for one reason.
pub open spec fn balanced(
    read: int, split: int, kept: int, capped: int, unowned: int, overwritten: int, expired: int, masked: int, marked: int,
    superseded: int,
) -> bool {
    read + split == kept + capped + unowned + overwritten + expired + masked + marked + superseded
}

pub open spec fn granted(tally: Tally, grants: Grants) -> bool {
    &&& tally.capped > 0 ==> grants.cap
    &&& tally.unowned > 0 ==> grants.cells
    &&& (tally.overwritten > 0 || tally.split > 0) ==> grants.level_zero
    &&& tally.expired > 0 ==> grants.retry_floor
    &&& tally.masked > 0 ==> grants.mask
    &&& tally.marked > 0 ==> grants.marker
    &&& tally.superseded > 0 ==> grants.horizon
}

pub open spec fn settled(tally: Tally, grants: Grants, held: Option<u64>) -> bool {
    &&& granted(tally, grants)
    &&& held is Some ==> held->0 == tally.read
    &&& balanced(tally.read as int, tally.split as int, tally.kept as int, tally.capped as int, tally.unowned as int,
        tally.overwritten as int, tally.expired as int, tally.masked as int, tally.marked as int, tally.superseded as int)
}

impl<S> Accounted<S> {
    pub closed spec fn owner(self) -> DatabaseId { self.database }
    pub closed spec fn sources_of(self) -> Seq<S> { self.sources@ }
    pub closed spec fn kept_of(self) -> int { self.kept as int }
}

impl<S> Written<S> {
    pub closed spec fn owner(self) -> DatabaseId { self.database }
    pub closed spec fn sources_of(self) -> Seq<S> { self.sources@ }
    pub closed spec fn rows_of(self) -> int { self.rows as int }
}

impl<S> KeptRows<S> {
    pub closed spec fn sources_of(self) -> Seq<S> { self.sources@ }
}

}

impl Grants {
    /// What a rewrite of `rtdb$receipts` may do. A receipt is the evidence that its key was decided. An erase redacts it in
    /// place and never drops it, so neither the mask nor a marker excuses a missing one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        !out.mask, !out.marker, out.cap == self.cap, out.cells == self.cells, out.level_zero == self.level_zero,
        out.retry_floor == self.retry_floor, out.horizon == self.horizon,
    ))]
    pub fn of_receipts(self) -> Grants {
        Grants {
            cap: self.cap, cells: self.cells, level_zero: self.level_zero, retry_floor: self.retry_floor, mask: false,
            marker: false, horizon: self.horizon,
        }
    }
}

impl<S> Accounted<S> {
    /// The account of no source of `database`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.owner() == database, out.sources_of() == Seq::<S>::empty(), out.kept_of() == 0,
    ))]
    pub fn none(database: DatabaseId) -> Self { Accounted { database, sources: Vec::new(), kept: 0 } }

    /// The rows kept so far.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.kept_of()))]
    pub fn kept(&self) -> u64 { self.kept }

    /// Adds `source`, which records `held` rows where it records a count.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            Some(next) => settled(tally, grants, held) && next.owner() == self.owner()
                && next.sources_of() == self.sources_of().push(source) && next.kept_of() == self.kept_of() + tally.kept,
            None => !settled(tally, grants, held) || self.kept_of() + tally.kept > u64::MAX,
        },
    ))]
    pub fn settle(self, source: S, tally: Tally, grants: Grants, held: Option<u64>) -> Option<Self> {
        let whole = match held { Some(rows) => rows == tally.read, None => true };
        let allowed = (tally.capped == 0 || grants.cap)
            && (tally.unowned == 0 || grants.cells)
            && ((tally.overwritten == 0 && tally.split == 0) || grants.level_zero)
            && (tally.expired == 0 || grants.retry_floor)
            && (tally.masked == 0 || grants.mask)
            && (tally.marked == 0 || grants.marker)
            && (tally.superseded == 0 || grants.horizon);
        let met = tally.read as u128 + tally.split as u128;
        let left = tally.capped as u128 + tally.unowned as u128 + tally.overwritten as u128 + tally.expired as u128
            + tally.masked as u128 + tally.marked as u128 + tally.superseded as u128;
        if !whole || !allowed || met != tally.kept as u128 + left { return None; }
        match self.kept.checked_add(tally.kept) {
            Some(kept) => {
                let mut sources = self.sources;
                sources.push(source);
                Some(Accounted { database: self.database, sources, kept })
            }
            None => None,
        }
    }

    /// Whether every one of the job's `sources` sources is accounted for and the `rows` rows of the outputs are all that
    /// was kept of them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == (self.sources_of().len() == sources && self.kept_of() == rows),
        out matches Some(next) ==> next.owner() == self.owner() && next.sources_of() == self.sources_of()
            && next.rows_of() == rows,
    ))]
    pub fn written(self, sources: usize, rows: u64) -> Option<Written<S>> {
        if self.sources.len() != sources || self.kept != rows { return None; }
        Some(Written { database: self.database, sources: self.sources, rows })
    }
}

impl<S> Written<S> {
    /// The account of a flush: `rows` rows of `source` were written, of the `frozen` it holds. A flush is granted no
    /// reason, so it leaves out no row.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == (rows == frozen),
        out matches Some(next) ==> next.owner() == database && next.sources_of() == Seq::<S>::empty().push(source)
            && next.rows_of() == frozen,
    ))]
    pub fn of_flush(database: DatabaseId, source: S, frozen: u64, rows: u64) -> Option<Self> {
        let tally = Tally {
            read: rows, split: 0, kept: rows, capped: 0, unowned: 0, overwritten: 0, expired: 0, masked: 0, marked: 0,
            superseded: 0,
        };
        let nothing = Grants {
            cap: false, cells: false, level_zero: false, retry_floor: false, mask: false, marker: false, horizon: false,
        };
        match Accounted::none(database).settle(source, tally, nothing, Some(frozen)) {
            Some(accounted) => accounted.written(1, rows),
            None => None,
        }
    }

    /// Whether the stored files record these rows, `recorded` in all, and their objects were claimed for this database.
    /// `claimed` is the database that the store's upload claims name, if it makes claims.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == (recorded == Some(self.rows_of() as u64) && (claimed is None || claimed == Some(self.owner()))),
        out matches Some(kept) ==> kept.sources_of() == self.sources_of(),
    ))]
    pub fn recorded(self, recorded: Option<u64>, claimed: Option<DatabaseId>) -> Option<KeptRows<S>> {
        let whole = match recorded { Some(rows) => rows == self.rows, None => false };
        let own = match claimed { Some(database) => database.same(self.database), None => true };
        if !whole || !own { return None; }
        Some(KeptRows { sources: self.sources })
    }
}

impl<S> KeptRows<S> {
    /// The sources that the publication may retire.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.sources_of()))]
    pub fn into_sources(self) -> Vec<S> { self.sources }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OWN: DatabaseId = DatabaseId([1; 16]);

    fn none() -> Accounted<u8> { Accounted::none(OWN) }

    #[test]
    fn a_row_left_out_needs_its_own_grant() {
        type Case = (fn(&mut Tally), fn(&mut Grants));
        let cases: [Case; 7] = [
            (|tally| tally.capped = 1, |grants| grants.cap = true),
            (|tally| tally.unowned = 1, |grants| grants.cells = true),
            (|tally| tally.overwritten = 1, |grants| grants.level_zero = true),
            (|tally| tally.expired = 1, |grants| grants.retry_floor = true),
            (|tally| tally.masked = 1, |grants| grants.mask = true),
            (|tally| tally.marked = 1, |grants| grants.marker = true),
            (|tally| tally.superseded = 1, |grants| grants.horizon = true),
        ];
        for (index, (leave_out, _)) in cases.iter().enumerate() {
            let mut tally = Tally { read: 3, kept: 2, ..Tally::default() };
            leave_out(&mut tally);
            for (other, (_, grant)) in cases.iter().enumerate() {
                let mut grants = Grants::default();
                grant(&mut grants);
                assert_eq!(none().settle(1, tally, grants, Some(3)).is_some(), index == other, "{tally:?} under {grants:?}");
            }
        }
    }

    #[test]
    fn an_erase_excuses_no_missing_receipt() {
        let every = Grants { cap: true, cells: true, level_zero: true, retry_floor: true, mask: true, marker: true, horizon: true };
        for tally in [Tally { masked: 1, ..Tally::default() }, Tally { marked: 1, ..Tally::default() }] {
            let tally = Tally { read: 3, kept: 2, ..tally };
            assert!(none().settle(1, tally, every, Some(3)).is_some());
            assert_eq!(none().settle(1, tally, every.of_receipts(), Some(3)), None);
        }
        let expired = Tally { read: 3, kept: 2, expired: 1, ..Tally::default() };
        assert!(none().settle(1, expired, every.of_receipts(), Some(3)).is_some());
    }

    #[test]
    fn a_lost_row_a_page_not_read_and_an_input_not_counted_are_refused() {
        let whole = Tally { read: 3, kept: 3, ..Tally::default() };
        let every = Grants { cap: true, cells: true, level_zero: true, retry_floor: true, mask: true, marker: true, horizon: true };
        assert_eq!(none().settle(1, Tally { kept: 2, ..whole }, every, Some(3)), None, "a row lost for no reason");
        assert_eq!(none().settle(1, whole, every, Some(4)), None, "a page not read");
        let one = none().settle(1, whole, Grants::default(), Some(3)).unwrap();
        assert_eq!(one.written(2, 3), None, "an input not counted");
        let one = || none().settle(1, whole, Grants::default(), Some(3)).unwrap();
        assert_eq!(one().written(1, 2), None, "a row kept and not written");
        let written = || one().written(1, 3).unwrap();
        assert_eq!(written().recorded(Some(2), Some(OWN)), None, "a row written and not recorded");
        assert_eq!(written().recorded(None, Some(OWN)), None, "a file without a count");
        assert_eq!(written().recorded(Some(3), Some(DatabaseId([2; 16]))), None, "another database's objects");
        assert_eq!(written().recorded(Some(3), Some(OWN)).unwrap().into_sources(), [1]);
    }

    #[test]
    fn a_flush_leaves_out_no_row() {
        assert_eq!(Written::of_flush(OWN, (2u64, 5u64), 4, 3), None);
        let kept = Written::of_flush(OWN, (2u64, 5u64), 4, 4).unwrap().recorded(Some(4), None).unwrap();
        assert_eq!(kept.into_sources(), [(2, 5)]);
    }
}
