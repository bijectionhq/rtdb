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

/// A park cuts its root only where no row, no batch time and no pending cut is left out of the files.
fn a_park_leaves_nothing_unflushed(head: ParkedHead)
{
    let check = park_check(head);
    assert(check is Stands ==> !head.rows_wait && !head.times_wait && !head.cutting);
}

/// A park goes on only where the head names no rolled segment, the log is given up through the end of every segment below it.
fn a_park_leaves_no_rolled_segment(left: RolledLeft)
{
    let keeps = keeps_rolled(left);
    assert(!keeps ==> !left.tail && (left.below matches Some(end) ==> end <= left.given_up));
}

/// A root that was prepared over another catalog is not published, whatever else stayed.
fn a_root_of_an_older_catalog_is_not_published(now: u64, prepared: u64, same_predecessor: bool)
{
    let stands = still_stands(now, prepared, same_predecessor, false);
    assert(!stands);
}

}
