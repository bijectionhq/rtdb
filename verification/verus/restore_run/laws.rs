//! What the answer to a restore order says of the database.

use crate::restore_run::*;
use vstd::prelude::*;

verus! {

/// A repeat that is answered from the record hears of the restore that the same order made, so of the same cut.
proof fn a_repeat_hears_of_its_own_restore<R, S, E>(order: Order, receipt: R)
    requires true_of::<R, S, E>(order, Ok(Answer::Recorded(receipt))),
    ensures own(receipt),
{
}

/// What undoes commits was admitted, had no receipt before, and goes to a cut that the head holds. Where it would undo
/// nothing, it ends no suspension.
proof fn only_an_admitted_order_undoes<R, S, E>(order: Order, sealed: S, receipt: Option<R>)
    requires true_of::<R, S, E>(order, Ok(Answer::Restored(sealed, receipt))),
    ensures
        unrecorded(),
        exists|frontier: u64, ends: bool| #[trigger] admitted(frontier, ends)
            && order.target <= frontier && (order.target == frontier ==> order.custody && !ends),
{
}

/// A reply that changes nothing still needs an admitted frontier.
proof fn an_unchanged_order_was_admitted<R, S, E>(order: Order)
    requires true_of::<R, S, E>(order, Ok(Answer::Unchanged)),
    ensures unrecorded(), goes(order, false),
{
}

}
