//! Which login and which order key an account can give.
//!
//! `verification/verus/w39_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The millisecond of a time in microseconds, rounded towards 1970. A time that rounds to one before 1970 has none.
pub(super) open spec fn millis_of(micros: int) -> Option<int> {
    if micros <= -1000 { None } else if micros < 0 { Some(0) } else { Some(micros / 1000) }
}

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

/// The millisecond with which a key made at `micros` begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(millis) => millis_of(micros as int) == Some(millis as int),
        None => millis_of(micros as int) is None,
    },
))]
pub(super) fn key_millis(micros: i64) -> Option<u64> {
    if micros <= -1000 {
        None
    } else if micros < 0 {
        Some(0)
    } else {
        Some(micros as u64 / 1000)
    }
}
