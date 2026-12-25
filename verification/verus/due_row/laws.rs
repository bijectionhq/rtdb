// What the deadlines of rows rely on when their timers fire, move and are cleared.
use crate::row_step::{
    Clearing, Pass, clearing, ends_with_the_move, entry_goes, is_converted, is_early, is_given_back, moves_the_head_first, pass_ends, timer_goes,
};
use vstd::prelude::*;

verus! {

/// Whatever else is known of them, the timer and the fired entry of a deadline that the head names stay.
fn what_the_head_names_stays(readable: bool, reaction: bool, armed: bool) {
    let timer = timer_goes(readable, reaction, true);
    let pending = entry_goes(true, armed);
    let fired_before_its_head = entry_goes(armed, true);
    assert(!timer && !pending && !fired_before_its_head);
}

/// No clock of a node lets a deadline fire. What the keepers have witnessed is at or past it.
fn a_deadline_fires_only_after_its_time(witnessed: i64, actual: i64, at: i64)
    requires witnessed <= actual,
{
    let early = is_early(witnessed, at);
    assert(!early ==> at <= actual);
}

/// Until the route names the pool of the head, a timer in the pool before it stays, since an arm can still come there.
fn no_timer_ends_before_the_route_follows() {
    let without = ends_with_the_move(None);
    let elsewhere = ends_with_the_move(Some(false));
    assert(!without && !elsewhere);
}

/// A wake of the layout that won, or of a later one, is not converted again.
fn a_wake_is_converted_only_forward(current: u64, held: u64) {
    let back = is_converted(Some(current), held);
    let again = is_converted(Some(current), current);
    assert(back ==> held < current);
    assert(!again);
}

/// The timer of a reaction that no head names yet ends only after the head moved, so the conversion that armed it notices.
fn an_unnamed_reaction_moves_the_head() {
    let moves = moves_the_head_first(false, true);
    assert(moves);
}

/// A database that stays in its pool loses no copy only because it is listed: without a selected move the head has to move first.
fn a_live_database_is_cleared_behind_a_moved_head() {
    let how = clearing(false, false, false);
    assert(how is UnnamedAfterMove);
}

/// A stager whose move ended meanwhile gives back what it wrote, although every write succeeded.
fn a_late_stager_leaves_nothing() {
    let back = is_given_back(true, false);
    assert(back);
}

/// A full page is never taken for the last one.
fn a_full_page_is_not_the_end(limit: usize) {
    let end = pass_ends(false, limit, limit);
    assert(end is Again);
}

}
