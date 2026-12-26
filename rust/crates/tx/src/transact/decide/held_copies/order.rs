//! Which record of held copies may come next after the preparation that stands open.
//!
//! `verification/verus/held_copies_order` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_fold_persisted::history::held_copies_step::HeldCopies;
#[cfg(verus_keep_ghost)]
use rtdb_fold_persisted::history::held_copies_step::{HeldCopiesStep, stepped};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A zero count checks the order before reading the holds.
/// The count that survives those reads must fit in the preparation's running total.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> stepped(open, HeldCopiesStep::Written { copies }) is Some && (open is None <==> part == 0),
        out && open is Some ==> is_of_unit,
        stepped(open, HeldCopiesStep::Written { copies }) is Some && (open is None <==> part == 0)
            && (open is Some ==> is_of_unit) ==> out,
))]
pub fn may_write(open: Option<HeldCopies>, is_of_unit: bool, part: u64, copies: u64) -> bool {
    match open {
        None => part == 0,
        Some(HeldCopies::Writing { copies: held }) => is_of_unit && part != 0 && copies <= u64::MAX - held,
        Some(_) => false,
    }
}

/// Whether the part `part` of the removal of a unit's copies may be written.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> open is Some && is_of_unit,
        out ==> part < u64::MAX && stepped(open, HeldCopiesStep::Removed { part, more: true }) is Some
            && stepped(open, HeldCopiesStep::Removed { part, more: false }) is Some,
        is_of_unit && stepped(open, HeldCopiesStep::Removed { part, more: true }) is Some ==> out,
))]
pub fn may_remove(open: Option<HeldCopies>, is_of_unit: bool, part: u64) -> bool {
    match open {
        Some(open) => is_of_unit && open.is_open() && open.next_removal() == part && part < u64::MAX,
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_record_follows_only_the_open_preparation_of_its_unit() {
        let (writing, removing) = (Some(HeldCopies::Writing { copies: 2 }), Some(HeldCopies::Removing { parts: 1 }));
        assert!(may_write(None, false, 0, u64::MAX) && may_write(writing, true, 1, 0));
        assert!(!may_write(None, false, 1, 0) && !may_write(writing, true, 0, 0) && !may_write(writing, false, 1, 0));
        assert!(!may_write(removing, true, 1, 0), "a removal that began is not taken back");
        assert!(may_write(writing, true, 1, u64::MAX - 2));
        assert!(!may_write(writing, true, 1, u64::MAX - 1));
        assert!(may_remove(Some(HeldCopies::Removing { parts: u64::MAX - 1 }), true, u64::MAX - 1));
        assert!(!may_remove(Some(HeldCopies::Removing { parts: u64::MAX }), true, u64::MAX));
        assert!(may_remove(writing, true, 0) && may_remove(removing, true, 1));
        assert!(!may_remove(removing, true, 0) && !may_remove(writing, false, 0) && !may_remove(None, true, 0));
        assert!(!may_remove(Some(HeldCopies::Finished { copies: 2 }), true, 0));
    }
}
