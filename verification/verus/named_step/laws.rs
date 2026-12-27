//! A consumer that gives up the stated loss goes on from a place where nothing is missing.

use crate::named_step::Line;
use vstd::prelude::*;

verus! {

/// NAMED-LINE-1: a consumer that passes the stated loss and asks again from the next version loses nothing more, and it gave
/// up no version that the line could name.
fn a_stated_loss_is_given_up_once(line: Line, first: u64, through: u64)
    requires through < u64::MAX,
{
    if let Some((last, _why)) = line.lost(first, through) {
        assert(forall|version: int| first <= version <= last ==> !#[trigger] line.names(version));
        let again = line.lost(last + 1, through);
        if again.is_some() {
            assert(!line.names(last + 1));
        }
        assert(again is None);
    }
}

}
