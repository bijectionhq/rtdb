//! How large one OTLP request is, how long a publication may take, and how its points name their unit.
//!
//! `verification/verus/w27_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The most points of one request.
pub open spec fn points() -> int { 256 }

pub open spec fn nanos_of_second() -> int { 1_000_000_000 }

}

/// The points of one request. It is never zero, which `chunks` would refuse with a panic.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == points(), out > 0))]
pub(super) fn batch_points() -> usize {
    256
}

/// The seconds after which a publication ends, whatever is still to send.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 10))]
pub(super) fn deadline_seconds() -> u64 {
    10
}

/// The nanoseconds of a second. OTLP takes the times of a timer in seconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == nanos_of_second()))]
pub(super) fn second_nanos() -> u32 {
    1_000_000_000
}

/// The OTLP name of a unit: bytes, seconds, or none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == match in_bytes { Some(true) => "By"@, Some(false) => "s"@, None => ""@ },
))]
pub(super) fn unit_label(in_bytes: Option<bool>) -> &'static str {
    match in_bytes {
        Some(true) => "By",
        Some(false) => "s",
        None => "",
    }
}
