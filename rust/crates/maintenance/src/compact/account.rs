//! What became of every row a rewrite read.
//!
//! A rewrite retires its inputs, so a row that is in none of its outputs is gone. It may leave a row out for a recorded
//! reason only, and the job names those reasons before it reads a row ([`Grants`]). The merge counts each row it reads and
//! each it leaves out, by reason ([`Tally`]). [`Accounted::settle`] takes one input's count, and the publication asks
//! [`Accounted::covers`]: every input was counted, and the files hold as many rows as were kept. A row lost for no reason,
//! a page not read and an input not counted each fail one of them, and the inputs then stay live.
//!
//! The count a file records is of the whole file, so a job reads the whole of each input: its partition is that of its
//! inputs, never a part of it. A job over a part would be refused, falsely.
//!
//! `RTDB.Repr.Account` says what the counts give. `verification/verus/compaction_step` mounts this file.

#![allow(unexpected_cfgs)]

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

/// The inputs whose every row is accounted for, and the rows kept of them. Only [`Accounted::settle`] adds one.
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct Accounted {
    inputs: u64,
    kept: u64,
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

impl Accounted {
    pub closed spec fn inputs_of(self) -> int { self.inputs as int }
    pub closed spec fn kept_of(self) -> int { self.kept as int }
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

impl Accounted {
    /// The account of no input.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.inputs_of() == 0, out.kept_of() == 0))]
    pub fn none() -> Accounted { Accounted { inputs: 0, kept: 0 } }

    /// Adds one input, whose file records `held` rows where it records a count.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            Some(next) => settled(tally, grants, held) && next.inputs_of() == self.inputs_of() + 1
                && next.kept_of() == self.kept_of() + tally.kept,
            None => !settled(tally, grants, held) || self.inputs_of() + 1 > u64::MAX || self.kept_of() + tally.kept > u64::MAX,
        },
    ))]
    pub fn settle(self, tally: Tally, grants: Grants, held: Option<u64>) -> Option<Accounted> {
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
        match (self.inputs.checked_add(1), self.kept.checked_add(tally.kept)) {
            (Some(inputs), Some(kept)) => Some(Accounted { inputs, kept }),
            _ => None,
        }
    }

    /// Whether every one of `inputs` inputs is accounted for and `written` rows are all that was kept of them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.inputs_of() == inputs && self.kept_of() == written)))]
    pub fn covers(&self, inputs: u64, written: u64) -> bool {
        self.inputs == inputs && self.kept == written
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
                assert_eq!(Accounted::none().settle(tally, grants, Some(3)).is_some(), index == other, "{tally:?} under {grants:?}");
            }
        }
    }

    #[test]
    fn an_erase_excuses_no_missing_receipt() {
        let every = Grants { cap: true, cells: true, level_zero: true, retry_floor: true, mask: true, marker: true, horizon: true };
        for tally in [Tally { masked: 1, ..Tally::default() }, Tally { marked: 1, ..Tally::default() }] {
            let tally = Tally { read: 3, kept: 2, ..tally };
            assert!(Accounted::none().settle(tally, every, Some(3)).is_some());
            assert_eq!(Accounted::none().settle(tally, every.of_receipts(), Some(3)), None);
        }
        let expired = Tally { read: 3, kept: 2, expired: 1, ..Tally::default() };
        assert!(Accounted::none().settle(expired, every.of_receipts(), Some(3)).is_some());
    }

    #[test]
    fn a_lost_row_a_page_not_read_and_an_input_not_counted_are_refused() {
        let whole = Tally { read: 3, kept: 3, ..Tally::default() };
        let every = Grants { cap: true, cells: true, level_zero: true, retry_floor: true, mask: true, marker: true, horizon: true };
        assert_eq!(Accounted::none().settle(Tally { kept: 2, ..whole }, every, Some(3)), None, "a row lost for no reason");
        assert_eq!(Accounted::none().settle(whole, every, Some(4)), None, "a page not read");
        let one = Accounted::none().settle(whole, Grants::default(), Some(3)).unwrap();
        assert!(one.covers(1, 3));
        assert!(!one.covers(2, 3), "an input not counted");
        assert!(!one.covers(1, 2), "a row kept and not written");
    }
}
