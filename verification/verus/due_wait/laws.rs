// What holds for the time of a due item although no clock is trusted.
use crate::wait_step::{brought_back, meant_wait, nap, owed_from, stands_ahead, wait_taken_along};
use vstd::prelude::*;

verus! {

/// Whatever clock wrote the time: once a clock that is right reads the item, it waits no longer than it was meant to, or until
/// the time that it was armed for.
fn no_item_waits_longer_than_it_was_meant_to(at: i64, waits: i64, deadline: i64, now: i64, apart: i64)
    requires 0 <= now, 0 <= waits, 0 <= apart,
{
    if stands_ahead(at, Some(waits), now, apart) {
        let back = brought_back(at, now, waits, deadline);
        assert(back <= now + waits || back <= deadline);
    } else {
        assert(at <= now + waits + apart);
    }
}

/// Two clocks that lie no further apart than they may accuse nobody.
fn two_right_clocks_never_bring_an_item_back(writer: i64, at: i64, reader: i64, apart: i64)
    requires 0 <= writer, 0 <= at, 0 <= apart, writer <= reader + apart,
{
    let waits = meant_wait(writer, at);
    let ahead = stands_ahead(at, Some(waits), reader, apart);
    assert(!ahead);
}

/// If the reader's clock is the wrong one, the item still waits its whole wait by that clock, so a claim on it runs out for
/// nobody sooner than it was to.
fn a_reader_with_a_slow_clock_waits_the_whole_wait(at: i64, waits: i64, deadline: i64, now: i64, apart: i64)
    requires 0 <= now, 0 <= waits, 0 <= apart,
{
    if stands_ahead(at, Some(waits), now, apart) {
        let back = brought_back(at, now, waits, deadline);
        assert(back >= now + waits);
    }
}

/// An item that was brought back is not brought back again, so nobody moves it for ever.
fn an_item_is_brought_back_once(at: i64, waits: i64, deadline: i64, now: i64, later: i64, apart: i64)
    requires 0 <= now <= later, 0 <= waits, 0 <= apart,
{
    if stands_ahead(at, Some(waits), now, apart) {
        let back = brought_back(at, now, waits, deadline);
        let waits = meant_wait(now, back);
        let again = stands_ahead(back, Some(waits), later, apart);
        assert(!again);
    }
}

/// An item that was only armed is judged by no clock, however far ahead it stands.
fn an_armed_time_is_judged_by_no_clock(at: i64, now: i64, apart: i64) {
    let ahead = stands_ahead(at, None, now, apart);
    assert(!ahead);
}

/// A sleep ends no later than the next look at the clock, and never before there is something to do or to look at.
fn a_sleep_notices_a_jump_of_the_clock(at: i64, now: i64)
    requires now < at,
{
    let slept = nap(at, now, 30_000);
    assert(0 < slept <= 30_000);
    let woke = nap(at, at, 30_000);
    assert(woke == 0);
}

/// A clock that is ahead and then one that is behind bring an item back. An act that judges the time it is owed from still judges
/// the time that it was armed for.
fn two_wrong_clocks_do_not_change_when_a_due_is_owed(deadline: i64, first: i64, second: i64) {
    let once = owed_from(deadline, first, false);
    let twice = owed_from(once, second, false);
    assert(twice == deadline);
}

/// A pass that is armed by a clock which runs ahead waits, once a right clock reads it, no longer than it was meant to. That
/// also holds after its database moved.
fn a_pass_that_a_wrong_clock_armed_waits_no_longer_than_meant(wrong: i64, delay: i64, right: i64, apart: i64)
    requires
        0 <= right <= 1_000_000_000_000_000, 0 <= wrong <= 1_000_000_000_000_000, 0 <= delay <= 1_000_000_000,
        0 <= apart <= 1_000_000_000,
{
    let at = wrong + delay;
    let carried = wait_taken_along(Some(meant_wait(wrong, at)), true);
    assert(carried == Some(delay));
    if stands_ahead(at, carried, right, apart) {
        let back = brought_back(at, right, delay, at);
        assert(back == right + delay);
    } else {
        assert(at <= right + delay + apart);
    }
}

}
