//! What a published root says of the erases and the state below it.

use crate::root_basis::*;
use vstd::prelude::*;

verus! {

/// The mark of another database never speaks for a root, however far it reached.
fn the_mark_of_another_database_says_nothing(told: u64, frontier: u64)
{
    let answers = answers_for(false, told, frontier);
    assert(!answers);
}

/// Where a mark answers for a root, it answers for every erase at or below the frontier.
fn no_erase_below_the_frontier_is_left_out(same_database: bool, told: u64, frontier: u64, erase: u64)
{
    let answers = answers_for(same_database, told, frontier);
    assert(answers && erase <= frontier ==> erase <= told);
}

/// A root that was prepared over another catalog is not published, whatever else stayed.
fn a_root_of_an_older_catalog_is_not_published(now: u64, prepared: u64, same_predecessor: bool)
{
    let stands = still_stands(now, prepared, same_predecessor, false);
    assert(!stands);
}

}
