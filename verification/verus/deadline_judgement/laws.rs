// A page of databases passes none without a word, and judges a fork by its rows.
use crate::judge_step::{AtDatabase, at_database, opens_left, reads_rows};
use vstd::prelude::*;

verus! {

/// A database whose due does not stand and which the page does not name is where the page ends.
fn a_silent_database_ends_the_page(beyond: bool) {
    let at = at_database(false, false, beyond);
    assert(!(at is Told));
    assert(beyond ==> at is FromFirst);
    assert(!beyond ==> at is NextDue);
}

/// A page with no opens left still judges a fork that the node follows, and no other.
fn an_open_is_paid_for(followed: bool, left: usize) {
    let after = opens_left(followed, left);
    assert(after is Some ==> followed || after->0 < left);
    assert(followed ==> after is Some);
}

/// The rows of a member that inherits erases are read before one of its deadlines is listed.
fn an_inherited_erase_is_looked_for() {
    let reads = reads_rows(true, false);
    assert(reads);
}

}
