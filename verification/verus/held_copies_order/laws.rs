// What the fold of a record of held copies relies on.
use crate::{history::held_copies_step::*, order::*};
use vstd::prelude::*;

verus! {

/// Both a partial and a final removal must fit the register's part counter.
pub(crate) fn a_removal_that_follows_is_folded(open: Option<HeldCopies>, is_of_unit: bool, part: u64, more: bool) -> (out: Option<HeldCopies>)
    ensures
        out == if is_of_unit { stepped(open, HeldCopiesStep::Removed { part, more }) } else { None },
        part < u64::MAX && is_of_unit && open == Some(HeldCopies::Removing { parts: part }) ==> out is Some,
{
    if may_remove(open, is_of_unit, part) {
        step(open, HeldCopiesStep::Removed { part, more })
    } else {
        None
    }
}

/// Every admitted continuation folds the exact count of the copies that survived the hold reads.
pub(crate) fn a_continuation_counts_each_copy(held: u64, copies: u64, part: u64) -> (out: Option<HeldCopies>)
    ensures out == if part != 0 && held + copies <= u64::MAX {
        Some(HeldCopies::Writing { copies: (held + copies) as u64 })
    } else { None },
{
    let open = Some(HeldCopies::Writing { copies: held });
    if may_write(open, true, part, copies) {
        step(open, HeldCopiesStep::Written { copies })
    } else {
        None
    }
}

/// The copies of a preparation that is taken away get no more, whatever unit and part a record names.
pub(crate) fn no_copy_follows_a_removal(open: Option<HeldCopies>, is_of_unit: bool, part: u64, copies: u64) -> (written: bool)
    requires open is Some, open->0 is Removing,
    ensures !written,
{
    may_write(open, is_of_unit, part, copies)
}

}
