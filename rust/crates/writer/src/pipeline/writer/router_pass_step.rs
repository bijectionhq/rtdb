//! How far one maintenance pass over the learned routers goes, and what it answers.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the time of a pass ended before its work. Work that a cancellation leaves is told by nobody.
pub(crate) open spec fn left(unfinished: bool, cancelled: bool, late: bool) -> bool { unfinished || (late && !cancelled) }

pub(crate) open spec fn soon(worked: bool, unfinished: bool) -> bool { worked || unfinished }

/// The place that turn `turn` starts with.
pub(crate) open spec fn first_place(turn: int, places: int) -> int { turn % places }

}

/// The place that a pass starts with. None where there is no place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> places == 0,
    out matches Some(place) ==> place < places && place as int == first_place(turn as int, places as int),
))]
pub(crate) fn start(turn: u64, places: usize) -> Option<usize> {
    if places == 0 { None } else { Some((turn % (places as u64)) as usize) }
}

/// Whether a pass that trained `trained` places may train one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> trained < most))]
pub(crate) fn may_train(trained: usize, most: usize) -> bool {
    trained < most
}

/// Whether a pass flushes at once, so that a place that waits for a flush is trained in this very pass.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (awaits && flushes < most)))]
pub(crate) fn flushes_now(awaits: bool, flushes: usize, most: usize) -> bool {
    awaits && flushes < most
}

/// Whether a pass ends with a flush, which lets the next one go on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (awaits && !cancelled)))]
pub(crate) fn flushes_last(awaits: bool, cancelled: bool) -> bool {
    awaits && !cancelled
}

/// Whether a pass that ran for `run` nanoseconds has used up `time`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> run >= time))]
pub(crate) fn is_late(run: u128, time: u128) -> bool {
    run >= time
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> left(unfinished, cancelled, late)))]
pub(crate) fn leaves_work(unfinished: bool, cancelled: bool, late: bool) -> bool {
    unfinished || (late && !cancelled)
}

/// Whether a pass starts no further place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (cancelled || late)))]
pub(crate) fn stops(cancelled: bool, late: bool) -> bool {
    cancelled || late
}

/// Whether the models of one record go together first. One alone has nothing to share a record with.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> models > 1))]
pub(crate) fn takes_together(models: usize) -> bool {
    models > 1
}

/// Whether the writer still has the seat of a pass, by the epoch that it writes in, if it writes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> writes == Some(epoch)))]
pub(crate) fn keeps_seat(writes: Option<u64>, epoch: u64) -> bool {
    match writes {
        Some(current) => current == epoch,
        None => false,
    }
}

/// Whether a pass answers its first failure, which it does only where it did nothing else.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (failed && !worked)))]
pub(crate) fn fails(failed: bool, worked: bool) -> bool {
    failed && !worked
}

/// Whether another pass follows soon.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> soon(worked, unfinished)))]
pub(crate) fn follows_soon(worked: bool, unfinished: bool) -> bool {
    worked || unfinished
}
