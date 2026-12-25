//! How long a due item waits, and what shows that a wrong clock set its time.
//!
//! A node that moves an item writes a time by its own wall clock. If that clock was far ahead, the item would stand far in the
//! future for every other node. So the item also keeps how long it was to wait. A reader that finds it further ahead than
//! that whole wait knows that one of the two clocks is wrong, and need not know which: it lets the item wait that long once more,
//! from now. If its own clock is the one that is behind, the item fires early by the other clocks, and never before its wait
//! has passed.
//!
//! `apart` is how far two clocks of a cell may lie apart. `verification/verus/due_wait` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How long an item that is written at `now` for the time `at` is to wait, in milliseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 0,
        at <= now ==> out == 0,
        0 <= now < at ==> out == at - now,
))]
pub(crate) fn meant_wait(now: i64, at: i64) -> i64 {
    let gap = at as i128 - now as i128;
    if gap <= 0 { 0 } else if gap > i64::MAX as i128 { i64::MAX } else { gap as i64 }
}

/// Whether an item that stands at `at` was set by a wrong clock. `waits` is its whole wait, and `None` for one that stands at a
/// deadline: what armed it says no wait, and a far deadline looks like a wrong one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (waits.is_some() && at > now + waits.unwrap() + apart),
))]
pub(crate) fn stands_ahead(at: i64, waits: Option<i64>, now: i64, apart: i64) -> bool {
    match waits {
        Some(waits) => at as i128 > now as i128 + waits as i128 + apart as i128,
        None => false,
    }
}

/// The new time of an item that stands ahead: its whole wait from `now`, but not before `deadline`, the time that it was armed
/// for, where a wrong clock fired it early.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        0 <= waits ==> {
            &&& out <= at
            &&& out <= now + waits || out <= deadline
            &&& now + waits <= at ==> out >= now + waits
            &&& deadline < at ==> out >= deadline
            &&& deadline >= at && now + waits <= at ==> out == now + waits
        },
))]
pub(crate) fn brought_back(at: i64, now: i64, waits: i64, deadline: i64) -> i64 {
    let wait_ends = now as i128 + waits as i128;
    if deadline < at && deadline as i128 > wait_ends {
        deadline
    } else if wait_ends >= at as i128 {
        at
    } else {
        wait_ends as i64
    }
}

/// The wait that an item takes along to another pool, where it stands at the time that it was armed for. Only that of a
/// `recurring` item belongs to such a time. Any other item stands there for a deadline, and its last wait says nothing of that.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if recurring { waits } else { None })))]
pub(crate) fn wait_taken_along(waits: Option<i64>, recurring: bool) -> Option<i64> {
    if recurring { waits } else { None }
}

/// The time that an item is owed from, once it is brought back to `at`. An act may judge that time, as the expiry of a fork is
/// judged, so a reader with a wrong clock must not change it. Only a `recurring` item stands for a time that a node named by
/// its clock when it last succeeded, and that one goes back with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !recurring ==> out == deadline,
        recurring ==> out <= at && out <= deadline && (out == at || out == deadline),
))]
pub(crate) fn owed_from(deadline: i64, at: i64, recurring: bool) -> i64 {
    if recurring && at < deadline { at } else { deadline }
}

/// How long to sleep before the wall clock is read again, for something that is due at `at`. A clock can jump and a host can
/// stand still, and a sleep notices neither, so none is longer than `longest`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        at <= now ==> out == 0,
        at > now && longest > 0 ==> 0 < out <= longest,
        at > now ==> out <= at - now,
))]
pub(crate) fn nap(at: i64, now: i64, longest: i64) -> i64 {
    let left = at as i128 - now as i128;
    if left <= 0 { 0 } else if left > longest as i128 { longest } else { left as i64 }
}

#[test]
fn an_item_further_ahead_than_its_wait_is_brought_back() {
    let waits = Some(meant_wait(1_000, 61_000));
    assert_eq!(waits, Some(60_000));
    assert!(!stands_ahead(61_000, waits, 1_000, 2_000) && !stands_ahead(61_000, waits, 0, 2_000));
    assert!(stands_ahead(9_061_000, waits, 1_000, 2_000) && !stands_ahead(i64::MAX, None, 0, 0));
    assert_eq!(brought_back(9_061_000, 1_000, 60_000, 500), 61_000);
    assert_eq!(brought_back(9_061_000, 1_000, 60_000, 700_000), 700_000, "it was not due yet");
    assert_eq!(brought_back(9_061_000, 1_000, 60_000, 9_061_000), 61_000, "its own time is as wrong as the one it stands at");
    assert_eq!([wait_taken_along(waits, true), wait_taken_along(waits, false)], [waits, None]);
    assert_eq!([owed_from(9, 5, false), owed_from(9, 5, true), owed_from(5, 9, true)], [9, 5, 5]);
    assert_eq!([nap(10, 10, 5), nap(9, 10, 5), nap(12, 10, 5), nap(99, 10, 5)], [0, 0, 2, 5]);
}
