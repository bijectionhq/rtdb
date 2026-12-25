//! What a transaction's edits of one index leave.

use crate::index_step::{Edit, replaces};
use vstd::prelude::*;

verus! {

/// Whether the index is installed after the transaction, and whether a stage of it was prepared.
struct Left {
    installed: bool,
    prepared: bool,
}

/// One edit as its statement says it.
spec fn told(before: Left, edit: Edit) -> Left {
    match edit {
        Edit::Install => Left { installed: true, ..before },
        Edit::Drop => Left { installed: false, ..before },
        Edit::Prepare => Left { prepared: true, ..before },
    }
}

/// INDEX-EDIT-1: a transaction that keeps only the last of two edits leaves what the two would leave one after the other.
fn the_last_edit_is_both(before: Ghost<Left>, held: Edit, next: Edit) -> (out: Option<Edit>)
    ensures
        out is Some ==> told(before@, out->0) == told(told(before@, held), next),
        (held is Drop && next is Prepare && before@.installed) ==> out is None,
{
    if replaces(Some(held), next) { Some(next) } else { None }
}

}
