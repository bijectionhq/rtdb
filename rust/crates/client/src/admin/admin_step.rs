//! Which login and which order key an account can give.
//!
//! `verification/verus/w39_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The positive millisecond of a time in microseconds after 1970. A time below 1 millisecond after 1970 has none.
pub(super) open spec fn millis_of(micros: int) -> Option<int> {
    if micros < 1000 { None } else { Some(micros / 1000) }
}

/// Whether a millisecond is one after 1970, as RTDB asks of the time of a key.
pub(super) open spec fn after_1970(millis: int) -> bool { millis > 0 }

}

/// Whether an account can have the name. A colon would end the name inside a basic login.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !empty && !has_colon))]
pub(super) fn account_fits(empty: bool, has_colon: bool) -> bool {
    !empty && !has_colon
}

/// Whether a key has a length that RTDB takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> shortest <= length <= longest))]
pub(super) fn key_fits(length: usize, shortest: usize, longest: usize) -> bool {
    shortest <= length && length <= longest
}

/// The positive millisecond with which a key made at `micros` begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(millis) => millis_of(micros as int) == Some(millis as int) && millis > 0,
        None => millis_of(micros as int) is None,
    },
))]
pub(super) fn key_millis(micros: i64) -> Option<u64> {
    if micros < 1000 {
        None
    } else {
        Some(micros as u64 / 1000)
    }
}

/// Whether a key begins with a time that RTDB takes. A key too short to begin with one has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (issued is Some && after_1970(issued->Some_0 as int)),
))]
pub(super) fn key_dated(issued: Option<i64>) -> bool {
    match issued {
        Some(millis) => millis > 0,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (position == 0 && !timed && !sealed || position > 0 && sealed),
))]
pub(super) fn terminal_cut(position: u64, timed: bool, sealed: bool) -> bool {
    if position == 0 { !timed && !sealed } else { sealed }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (epoch > 0 && epoch >= first_epoch && head >= floor && head >= birth),
))]
pub(super) fn lineage_bounds(epoch: u64, first_epoch: u64, head: u64, floor: u64, birth: u64) -> bool {
    epoch > 0 && epoch >= first_epoch && head >= floor && head >= birth
}
