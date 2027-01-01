//! Which text epochs an erase clears, and which step of a written place is taken before its counts settle.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::text_place_step::PlaceStep;

/// What is done at once with the changes of a place.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Immediate {
    /// A later write counts the rows that an erase left.
    Drop,
    /// This owner's partial counts take the changes.
    Fold,
    /// The erase of the same decision takes the changes of a shared place (R51).
    Correct,
    /// The held counts of the place are settled with the changes.
    Settle,
}

/// The epochs that an erase clears in a table.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ErasedEpochs { Kept, Home, Places }

/// Only a shared place gives its changes to the erase before they settle. The rows of a place with one owner replace their
/// whole image first.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Drop) <==> (next is Leave),
        (out is Fold) <==> (next is Partial),
        (out is Correct) <==> (next is Join && shared),
        (out is Settle) <==> (next is Advance || next is Reconcile || next is Count || (next is Join && !shared)),
))]
pub(super) fn immediate(next: PlaceStep, shared: bool) -> Immediate {
    match next {
        PlaceStep::Leave => Immediate::Drop,
        PlaceStep::Partial => Immediate::Fold,
        PlaceStep::Join => if shared { Immediate::Correct } else { Immediate::Settle },
        PlaceStep::Advance | PlaceStep::Reconcile | PlaceStep::Count => Immediate::Settle,
    }
}

/// Published corrections keep the epochs, unless a checkpoint of the table has no backing. A home table has one place, which a
/// correction of it keeps, and a placed table without a search index has no epochs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (corrected && !unbacked) ==> out is Kept,
        (out is Home) <==> ((!corrected || unbacked) && home && !home_covered),
        (out is Places) <==> ((!corrected || unbacked) && !home && searched),
))]
pub(super) fn erased_epochs(corrected: bool, unbacked: bool, home: bool, home_covered: bool, searched: bool) -> ErasedEpochs {
    if corrected && !unbacked { return ErasedEpochs::Kept; }
    if home {
        return if home_covered { ErasedEpochs::Kept } else { ErasedEpochs::Home };
    }
    if searched { ErasedEpochs::Places } else { ErasedEpochs::Kept }
}

/// What one signed entry adds to a count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if added { 1i128 } else { -1i128 }),
))]
pub(super) fn signed_unit(added: bool) -> i128 {
    if added { 1 } else { -1 }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_shared_place_joins_its_erase_before_it_settles() {
        assert_eq!(immediate(PlaceStep::Join, true), Immediate::Correct);
        assert_eq!(immediate(PlaceStep::Join, false), Immediate::Settle);
        assert_eq!(immediate(PlaceStep::Leave, true), Immediate::Drop);
        assert_eq!(immediate(PlaceStep::Partial, true), Immediate::Fold);
    }

    #[test]
    fn a_correction_keeps_the_epochs_only_while_every_checkpoint_is_backed() {
        assert_eq!(erased_epochs(true, false, true, false, true), ErasedEpochs::Kept);
        assert_eq!(erased_epochs(true, true, true, false, true), ErasedEpochs::Home);
        assert_eq!(erased_epochs(true, true, true, true, true), ErasedEpochs::Kept);
        assert_eq!(erased_epochs(false, false, false, false, true), ErasedEpochs::Places);
        assert_eq!(erased_epochs(false, false, false, false, false), ErasedEpochs::Kept);
    }
}
