// What the deadlines of rows rely on when their timers fire, move and are cleared.
use crate::row_step::{
    Clearing, clearing, ends_with_the_move, entry_goes, is_early, is_given_back, timer_goes,
};
use vstd::prelude::*;

verus! {

/// Whatever else is known of them, the timer and the fired entry of a deadline that the head names stay.
fn what_the_head_names_stays(readable: bool, armed: bool) {
    let timer = timer_goes(readable, true);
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

}
