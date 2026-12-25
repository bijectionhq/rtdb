//! What a transaction's edits of one index leave.

use crate::index_change::{Change, change};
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

/// INDEX-EDIT-2: a catalog that takes each definition of a record as a change from the one before it holds the index of the
/// last definition. The first one is that of the records before.
fn the_catalog_has_the_last_definition(definitions: &Vec<Option<u64>>) -> (out: Option<u64>)
    requires
        definitions@.len() > 0,
    ensures
        out == definitions@.last(),
{
    let mut catalog = definitions[0];
    let mut at: usize = 1;
    while at < definitions.len()
        invariant
            1 <= at <= definitions@.len(),
            catalog == definitions@[at - 1],
        decreases definitions@.len() - at,
    {
        let was = definitions[at - 1];
        let next = definitions[at];
        let same = match next {
            Some(next) => Some(match was { Some(was) => was == next, None => false }),
            None => None,
        };
        catalog = match change(was.is_some(), same) {
            Change::Keep => catalog,
            Change::Install => next,
            Change::Drop => None,
        };
        at += 1;
    }
    catalog
}

}
