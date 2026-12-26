//! What a read set answers from what it holds, and what a decision over it depends on.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Versions held from `held` on answer a question about `from` on.
pub(super) open spec fn answers(held: Option<i64>, from: i64) -> bool {
    match held {
        Some(held) => held <= from,
        None => false,
    }
}
}

/// What the rows of a table say. A table is of one role only, the first of these that fits it.
#[derive(Clone, Copy)]
pub(super) enum Role {
    Receipt,
    /// A count of the rows of another table.
    Fold,
    Definition,
    BatchTime,
    Row,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Receipt <==> receipt,
        out is Fold <==> !receipt && fold,
        out is Definition <==> !receipt && !fold && definition,
        out is BatchTime <==> !receipt && !fold && !definition && batch,
        out is Row <==> !receipt && !fold && !definition && !batch,
))]
pub(super) fn role_of(receipt: bool, fold: bool, definition: bool, batch: bool) -> Role {
    if receipt {
        Role::Receipt
    } else if fold {
        Role::Fold
    } else if definition {
        Role::Definition
    } else if batch {
        Role::BatchTime
    } else {
        Role::Row
    }
}

/// Whether an erase can name the rows of a table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> role is Row))]
pub(super) fn names_rows(role: Role) -> bool {
    matches!(role, Role::Row)
}

/// Whether the rows of a table stand for those of another, on which a decision then depends.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> role is Fold))]
pub(super) fn counts_rows(role: Role) -> bool {
    matches!(role, Role::Fold)
}

/// Whether a history of `versions` versions names a row that the decision depends on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> role is Row && versions > 0))]
pub(super) fn names_a_row(role: Role, versions: usize) -> bool {
    names_rows(role) && versions > 0
}

/// Whether a count depends on its table as a whole, since it cannot list the rows that it saw.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !census && !new_places))]
pub(super) fn spans_table(census: bool, new_places: bool) -> bool {
    census || new_places
}

/// Whether the versions held from `held` on answer a question about `from` on.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> answers(held, from),
))]
pub(super) fn reaches_back(held: Option<i64>, from: i64) -> bool {
    match held { Some(held) => held <= from, None => false }
}

/// Whether versions read from `read` on take the place of those held.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !answers(held, read),
))]
pub(super) fn replaces(held: Option<i64>, read: i64) -> bool {
    match held { Some(held) => read < held, None => true }
}

/// The history that belongs to the entity found at `found`, if one of `held` histories does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some ==> out == found && out->Some_0 < held,
        out is None <==> found is None || found->Some_0 >= held,
))]
pub(super) fn history_at(found: Option<usize>, held: usize) -> Option<usize> {
    match found {
        Some(at) => if at < held { Some(at) } else { None },
        None => None,
    }
}
