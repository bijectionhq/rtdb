//! What a run that applies a schema asks of the database next, how long it holds a preparation, and when it stops waiting.
//!
//! `verification/verus/w39_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a run does between two rounds.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

/// The time that lies `micros` after `now`, or the last one that has a form.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == clamped(now + micros)))]
pub(super) fn ends_at(now: i64, micros: i64) -> i64 {
    let end = now as i128 + micros as i128;
    if end > i64::MAX as i128 { i64::MAX } else if end < i64::MIN as i128 { i64::MIN } else { end as i64 }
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unchanged && staged == 0),
))]
pub(super) fn standing(unchanged: bool, staged: usize) -> bool {
    unchanged && staged == 0
}
