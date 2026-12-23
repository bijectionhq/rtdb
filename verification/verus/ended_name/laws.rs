//! A free name goes to the next create, so it is free only where nobody carries its database on.

use super::ended_name::{BoundHead, NameHeld, NameNext, name_next, still_names};
use super::told_end::{EndKind, EndRead, read_end};
use vstd::prelude::*;

verus! {

/// NAME-1: an End frees the name only when it is told as a drop.
fn only_a_drop_frees_the_name(kind: EndKind, successor: Option<u128>)
    requires kind != (EndKind::Terminal { named: false }),
{
    let next = name_next(BoundHead::Ended { end: read_end(kind), successor });
    assert(!(next is Free));
}

/// NAME-2: a dropped database holds its name back from nobody.
fn a_drop_frees_the_name(successor: Option<u128>) {
    let next = name_next(BoundHead::Ended { end: read_end(EndKind::Terminal { named: false }), successor });
    assert(next is Free);
}

/// NAME-3: the name of a lost database goes to the successor that its End names, and to no other.
fn a_loss_passes_the_name_on(successor: u128) {
    let next = name_next(BoundHead::Ended { end: read_end(EndKind::Lost { succeeded: true }), successor: Some(successor) });
    assert(next == NameNext::PassOn(successor));
}

/// NAME-4: a birth or an attach reports success only for a database that lives.
fn an_ended_database_never_serves(end: EndRead, successor: Option<u128>) {
    let next = name_next(BoundHead::Ended { end, successor });
    assert(!(next is Serves));
}

/// NAME-5: a pool that binds the database holds its disposal back, and a pool that it left does not.
fn a_pool_that_binds_it_holds_the_disposal_back() {
    let bound = still_names(NameHeld::Bound { ours: true });
    let left = still_names(NameHeld::Moved);
    assert(bound && !left);
}

}
