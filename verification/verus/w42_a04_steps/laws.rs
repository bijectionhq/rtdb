//! Consequences of combining the control, custody and posting decisions.

use crate::{
    ArchiveError, archive::Refusal, ended_w42_step, address_history_w42_step::{pruning, Prune},
};
use vstd::prelude::*;

verus! {

/// No other incarnation or audience can corroborate disposal of the hidden child.
proof fn hidden_drop_identifies_the_reservation(
    dropped: bool, same_parent: bool, same_birth: bool, access: Option<(bool, bool)>,
)
    requires
        ended_w42_step::child(dropped, same_parent),
        ended_w42_step::hidden(same_birth, access),
    ensures
        dropped,
        same_parent,
        same_birth,
        access == Some((true, true)),
{
}

/// The last posting of one place cannot remove a sibling place.
proof fn siblings_survive_pruning(places: usize)
    requires places > 1,
    ensures
        pruning(true, places) == Prune::Place,
        pruning(false, places) == Prune::Nothing,
        pruning(true, 1) == Prune::Table,
{
}

}
