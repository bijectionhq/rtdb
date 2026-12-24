// What the callers of `closing_step` rely on.
use crate::{closing_step::*, history::held_copies_step::*};
use vstd::prelude::*;

verus! {

/// The fold that every follower makes of the record takes the step that the decision wrote, and nothing stays open after it.
pub(crate) fn a_record_that_closes_is_one_that_the_fold_takes(open: Option<HeldCopies>, ahead: Ahead, kept: u64) -> (out: Option<HeldCopies>)
    ensures
        closes(open, ahead, kept) ==> out == Some(HeldCopies::Finished { copies: kept }),
        !closes(open, ahead, kept) ==> out is None,
{
    match closing(open, ahead, kept) {
        Closing::Finishes => step(open, HeldCopiesStep::Finished { copies: kept }),
        _ => None,
    }
}

pub open spec fn closes(open: Option<HeldCopies>, ahead: Ahead, kept: u64) -> bool {
    open == Some(HeldCopies::Writing { copies: kept }) && ahead == Ahead::Written { is_open: true }
}

/// An erase that is appended leaves no copy that is neither final nor on its way out.
pub(crate) fn no_copy_stays_open_behind_an_erase(open: Option<HeldCopies>, ahead: Ahead, kept: u64) -> (appends: bool)
    ensures
        appends && open is Some ==> closes(open, ahead, kept),
        appends && open is None ==> kept == 0,
{
    match closing(open, ahead, kept) {
        Closing::Bare | Closing::Finishes => true,
        Closing::Asked | Closing::Refused => false,
    }
}

}
