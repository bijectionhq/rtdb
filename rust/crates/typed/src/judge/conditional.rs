//! Whether the adds of a condition hold together, and which image each of them edits.
//!
//! The judge records what it read of each cell. A condition holds where every one of its adds stays within its bounds, writes
//! no row that has expired and is accepted. One add that fails ends the writes and not the reading, so a cell without evidence
//! is still reported.

#![allow(unexpected_cfgs)]

use super::bounded_add::checked;
#[cfg(verus_keep_ghost)]
use super::bounded_add::counter_sum_is_bounded;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one add of a condition meets at the opening of its cell.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: sql_resolution_candidate
pub(super) struct CellAdd {
    pub previous: i64,
    pub delta: i64,
    pub min: i64,
    pub max: i64,
    /// The row stands at the commit.
    pub live: bool,
    /// The add states no end, or one after the commit.
    pub unexpired: bool,
    /// The table of a procedure takes the previous value, or there is none.
    pub accepted: bool,
}

/// The image that an add edits.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: sql_resolution_candidate
pub(super) enum Base {
    /// The one that an earlier add of the condition wrote.
    Written,
    Opening,
    Created,
}

/// The adds of one condition that were judged so far.
pub(super) struct Adds {
    cells: Vec<CellAdd>,
    hold: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: sql_resolution_candidate = RTDB.Core.Resolve.BoundedAdd.writesCell
pub(super) open spec fn allows_step(before: bool, cell: CellAdd) -> bool {
    &&& before
    &&& counter_sum_is_bounded(cell.previous, cell.delta, cell.min, cell.max)
    &&& cell.live || cell.unexpired
    &&& cell.accepted
}

pub(super) open spec fn holds(cell: CellAdd) -> bool { allows_step(true, cell) }

// lean-link: sql_resolution_candidate = RTDB.Core.Resolve.BoundedAdd.editBase
pub(super) open spec fn base_spec(live: bool, written: Option<bool>) -> Option<Base> {
    if !live && written == Some(false) { None }
    else if written is Some { Some(Base::Written) }
    else if live { Some(Base::Opening) }
    else { Some(Base::Created) }
}

pub(super) open spec fn all_hold(cells: Seq<CellAdd>) -> bool {
    forall|i: int| 0 <= i < cells.len() ==> holds(#[trigger] cells[i])
}

impl Adds {
    pub closed spec fn view(self) -> Seq<CellAdd> { self.cells@ }

    pub closed spec fn wf(self) -> bool { self.hold == all_hold(self.cells@) }
}

}

/// The cell contributes its checked sum only while the whole prefix is still writable.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some == allows_step(before, cell),
    out matches Some(next) ==> next as int == cell.previous as int + cell.delta as int,
))]
pub(super) fn conditional_value(before: bool, cell: CellAdd) -> Option<i64> {
    match checked(cell.previous, cell.delta, cell.min, cell.max) {
        Some(next) if before && cell.accepted && (cell.live || cell.unexpired) => Some(next),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Adds {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.wf(), out@.len() == 0))]
    pub(super) fn new() -> Self { Self { cells: Vec::new(), hold: true } }

    /// The value that the add leaves, where it and every add before it hold.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).wf(),
        ensures
            final(self).wf(),
            final(self)@ == old(self)@.push(cell),
            out is Some == allows_step(all_hold(old(self)@), cell),
            out is Some == all_hold(final(self)@),
            out matches Some(next) ==> next as int == cell.previous as int + cell.delta as int,
    ))]
    pub(super) fn judge(&mut self, cell: CellAdd) -> Option<i64> {
        let before = self.hold;
        let next = conditional_value(before, cell);
        self.cells.push(cell);
        self.hold = next.is_some();
        #[cfg(verus_keep_ghost)]
        proof! {
            let cells = self.cells@;
            assert(cells.last() == cell);
            assert(cells.drop_last() =~= old(self).cells@);
            if next is Some {
                assert forall|i: int| 0 <= i < cells.len() implies holds(#[trigger] cells[i]) by {
                    if i < cells.len() - 1 { assert(cells[i] == old(self).cells@[i]); }
                }
            } else if before {
                assert(!holds(cells[cells.len() - 1]));
            } else {
                let failed = choose|i: int| 0 <= i < old(self).cells@.len() && !holds(#[trigger] old(self).cells@[i]);
                assert(cells[failed] == old(self).cells@[failed]);
            }
        }
        next
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.wf(), ensures out == all_hold(self@)))]
    pub(super) fn hold(&self) -> bool { self.hold }

    /// What each add met, in order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self@))]
    pub(super) fn cells(&self) -> &[CellAdd] { self.cells.as_slice() }
}

/// The image that an add edits. `written` says of the image that an earlier add wrote whether it has the units with which this
/// add creates the row. Adds that create one row with different units are refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == base_spec(live, written), match out {
    None => !live && written == Some(false),
    Some(Base::Written) => written is Some && (live || written->0),
    Some(Base::Opening) => written is None && live,
    Some(Base::Created) => written is None && !live,
}))]
pub(super) fn base(live: bool, written: Option<bool>) -> Option<Base> {
    match written {
        Some(alike) => if live || alike { Some(Base::Written) } else { None },
        None => if live { Some(Base::Opening) } else { Some(Base::Created) },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Unrun.
    #[test]
    fn one_failed_add_ends_the_writes_and_a_live_row_needs_no_new_end() {
        let cell = |delta, live, unexpired, accepted| CellAdd { previous: 5, delta, min: 0, max: 9, live, unexpired, accepted };
        for refused in [
            cell(5, true, true, true), cell(1, false, false, true), cell(1, true, true, false),
        ] {
            let mut adds = Adds::new();
            assert_eq!((adds.judge(cell(4, true, false, true)), adds.hold()), (Some(9), true));
            assert_eq!((adds.judge(refused), adds.judge(cell(1, true, true, true))), (None, None));
            assert!(!adds.hold());
            assert_eq!(adds.cells(), &[cell(4, true, false, true), refused, cell(1, true, true, true)]);
        }
        assert!(Adds::new().hold());
        assert_eq!(conditional_value(false, cell(1, true, true, true)), None);
        assert_eq!(conditional_value(true, cell(4, false, true, true)), Some(9));
    }

    /// Unrun.
    #[test]
    fn adds_that_create_one_row_agree_on_its_units() {
        assert_eq!((base(false, Some(false)), base(false, Some(true)), base(true, Some(false))), (None, Some(Base::Written), Some(Base::Written)));
        assert_eq!((base(true, None), base(false, None)), (Some(Base::Opening), Some(Base::Created)));
    }
}
