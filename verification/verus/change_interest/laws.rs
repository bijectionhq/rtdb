//! A declared interest is one per address, and it keeps the selector that its principal gave it.

use crate::interest_step::{Declares, Held, declares, selects};
use vstd::prelude::*;

verus! {

/// CHANGE-INTEREST-1: a declaration that is sent again changes nothing, and it is never refused for want of room.
fn a_repeated_declaration_needs_no_room(owner: usize, database: usize, most_of_owner: usize, most_of_database: usize) {
    let out = declares(Some(Held { owned: true, same: true }), owner, database, most_of_owner, most_of_database);
    assert(out is Again);
}

/// CHANGE-INTEREST-2: no declaration takes the address of an interest that stands there.
fn a_standing_interest_is_never_replaced(held: Held, owner: usize, database: usize, most_of_owner: usize, most_of_database: usize) {
    let out = declares(Some(held), owner, database, most_of_owner, most_of_database);
    assert(!(out is New));
}

/// CHANGE-INTEREST-3: only the word of a selector keeps a change from an interest.
fn a_selector_alone_keeps_a_change_out(admitted: bool) {
    let every = selects(None);
    let named = selects(Some(admitted));
    assert(every && named == admitted);
}

}
