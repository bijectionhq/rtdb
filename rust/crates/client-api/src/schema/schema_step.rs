//! What a run that applies a schema asks of the database next, how long it holds a preparation, and when it stops waiting.
//!
//! `verification/verus/w39_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What stands of a table decides what is asked of the database next.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub(super) enum Next {
    Nothing,
    Define,
    Prepare,
    Wait,
}

/// What a run does between two rounds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub(super) enum Rest {
    /// Something changed, so the next round can begin now.
    Skip,
    Pause,
    GiveUp,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The nearest time that has a form.
pub(super) open spec fn clamped(micros: int) -> i64 {
    if micros > i64::MAX { i64::MAX } else if micros < i64::MIN { i64::MIN } else { micros as i64 }
}

pub(super) open spec fn due(standing: bool, labels: bool, contested: bool, own: Option<(i64, bool)>, renew: i64) -> Next {
    if standing {
        if !labels { Next::Nothing } else if contested { Next::Wait } else { Next::Define }
    } else {
        match own {
            None => Next::Define,
            Some((left, whole)) => if whole { Next::Define } else if left < renew { Next::Prepare } else { Next::Wait },
        }
    }
}

/// Whether the own preparations are held for `renew` or longer.
pub(super) open spec fn held(own: Option<(i64, bool)>, renew: i64) -> bool {
    match own { Some((left, _)) => left >= renew, None => false }
}

/// How many calls in a row have gone without an answer.
pub(super) open spec fn lost_after(lost: u32, unanswered: bool) -> u32 {
    if !unanswered { 0 } else if lost == u32::MAX { lost } else { (lost + 1) as u32 }
}

pub(super) open spec fn between(moved: bool, unanswered: bool, lost: u32, most: u32) -> Rest {
    if moved && !unanswered { Rest::Skip } else if lost >= most { Rest::GiveUp } else { Rest::Pause }
}

pub(super) open spec fn doubled(pause: u64, longest: u64) -> int {
    if pause * 2 <= longest { pause * 2 } else { longest as int }
}

}

/// `own` is how long the own preparations are held for and whether they are whole, where there are any. The definition is asked
/// for once they are whole, and without any: the database knows best which index it lacks.
///
/// Only the database knows the label column, so a table that stands is defined once more for its label. That would end what
/// others prepare on it, so it waits for them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == due(standing, labels, contested, own, renew)))]
pub(super) fn next(standing: bool, labels: bool, contested: bool, own: Option<(i64, bool)>, renew: i64) -> Next {
    if standing {
        if !labels { return Next::Nothing; }
        return if contested { Next::Wait } else { Next::Define };
    }
    match own {
        None => Next::Define,
        Some((left, whole)) => if whole { Next::Define } else if left < renew { Next::Prepare } else { Next::Wait },
    }
}

/// Whether a definition that was refused for a build can wait for it, because the preparations are held for long enough.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held(own, renew)))]
pub(super) fn keeps(own: Option<(i64, bool)>, renew: i64) -> bool {
    match own {
        Some((left, _)) => left >= renew,
        None => false,
    }
}

/// The time that lies `micros` after `now`, or the last one that has a form.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == clamped(now + micros)))]
pub(super) fn ends_at(now: i64, micros: i64) -> i64 {
    let end = now as i128 + micros as i128;
    if end > i64::MAX as i128 { i64::MAX } else if end < i64::MIN as i128 { i64::MIN } else { end as i64 }
}

/// How long it is from `now` to `end`. Less than nothing for an end that has passed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == clamped(end - now)))]
pub(super) fn left_until(end: i64, now: i64) -> i64 {
    let left = end as i128 - now as i128;
    if left > i64::MAX as i128 { i64::MAX } else if left < i64::MIN as i128 { i64::MIN } else { left as i64 }
}

/// Counts the calls without an answer. One answer begins the count again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lost_after(lost, unanswered)))]
pub(super) fn missed(lost: u32, unanswered: bool) -> u32 {
    if !unanswered {
        return 0;
    }
    if lost < u32::MAX { lost + 1 } else { lost }
}

/// What follows a round. `moved` says that the database changed in it, and `unanswered` that some call had no answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == between(moved, unanswered, lost, most)))]
pub(super) fn rest(moved: bool, unanswered: bool, lost: u32, most: u32) -> Rest {
    if moved && !unanswered {
        return Rest::Skip;
    }
    if lost < most { Rest::Pause } else { Rest::GiveUp }
}

/// The pause after one of `pause`. It never grows past `longest`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == doubled(pause, longest), out <= longest))]
pub(super) fn longer(pause: u64, longest: u64) -> u64 {
    if pause > longest / 2 { longest } else { pause * 2 }
}

/// Whether each of `tables` definitions names a table of its own. `names` counts the names that differ.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> tables <= names))]
pub(super) fn is_each_once(names: usize, tables: usize) -> bool {
    names >= tables
}
