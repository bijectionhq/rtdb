// What the fold of a record of held copies relies on.
use crate::{history::held_copies_step::*, order::*};
use vstd::prelude::*;

verus! {

/// The fold takes each removal that the writer appends. Its part is below the last number that a removal can have.
pub(crate) fn a_removal_that_follows_is_folded(open: Option<HeldCopies>, is_of_unit: bool, part: u64, more: bool) -> (out: Option<HeldCopies>)
    requires part < u64::MAX,
    ensures is_of_unit && open == Some(HeldCopies::Removing { parts: part }) ==> out is Some,
{
    if may_remove(open, is_of_unit, part) {
        step(open, HeldCopiesStep::Removed { part, more })
    } else {
        None
    }
}

/// The copies of a preparation that is taken away get no more, whatever unit and part a record names.
pub(crate) fn no_copy_follows_a_removal(open: Option<HeldCopies>, is_of_unit: bool, part: u64) -> (written: bool)
    requires open is Some, open->0 is Removing,
    ensures !written,
{
    may_write(open, is_of_unit, part)
}

}
