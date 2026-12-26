//! Wall-clock labels, certificate expiry, turn waits and the public wording of runtime failures.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn elapsed_side(micros: i64) -> int {
    if micros < 0 { -1 - micros } else { micros as int }
}

pub open spec fn wall_parts(micros: i64) -> (int, int) {
    (micros as int / 1_000_000, (micros as int % 1_000_000) * 1_000)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match earlier { Some(at) => at, None => minimum },
))]
pub(super) fn expiry<T>(earlier: Option<T>, minimum: T) -> T {
    match earlier {
        Some(at) => at,
        None => minimum,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == elapsed_side(micros),
))]
pub(super) fn epoch_distance(micros: i64) -> u64 {
    if micros < 0 { (-(micros + 1)) as u64 } else { micros as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if before { -1 - (distance as int / 1_000_000) } else { distance as int / 1_000_000 },
))]
pub(super) fn wall_second(before: bool, distance: u64) -> i64 {
    let seconds = (distance / 1_000_000) as i64;
    if before { -seconds - 1 } else { seconds }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out < 1_000_000,
        out == if before { 999_999 - (distance as int % 1_000_000) } else { distance as int % 1_000_000 },
))]
pub(super) fn fraction_micros(before: bool, distance: u64) -> u32 {
    let remainder = (distance % 1_000_000) as u32;
    if before { 999_999 - remainder } else { remainder }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires micros < 1_000_000,
    ensures out == micros * 1_000, out < 1_000_000_000,
))]
pub(super) fn fraction_nanos(micros: u32) -> u32 {
    micros * 1_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out.0 as int, out.1 as int) == wall_parts(micros), out.1 < 1_000_000_000,
))]
pub(super) fn query_parts(micros: i64) -> (i64, u32) {
    let distance = epoch_distance(micros);
    let seconds = wall_second(micros < 0, distance);
    let fraction = fraction_micros(micros < 0, distance);
    (seconds, fraction_nanos(fraction))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == if panicked { "The task panicked"@ } else { "The task was cancelled"@ },
))]
pub(super) fn stop_message(panicked: bool) -> &'static str {
    if panicked { "The task panicked" } else { "The task was cancelled" }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    literal matches Some(text) ==> out == text,
    literal is None ==> out@ == "the text is withheld because it can quote data"@,
))]
pub(super) fn panic_text(literal: Option<&'static str>) -> &'static str {
    match literal {
        Some(text) => text,
        None => "the text is withheld because it can quote data",
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "Could not draw random bytes from the entropy source"@,
))]
pub(super) fn entropy_message() -> &'static str {
    "Could not draw random bytes from the entropy source"
}

/// A wait interrupted by a turn starts a new timer only under the each-turn policy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> waiting > 0 && (!first_only || !acquired),
))]
// lean-link: act_watch = RTDB.System.ActWatch.timed
pub(super) fn timed_wait(first_only: bool, acquired: bool, waiting: u32) -> bool {
    waiting != 0 && !(first_only && acquired)
}
