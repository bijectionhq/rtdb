//! Which components rank their rows, and what the reports of a fused page are charged.
//!
//! `verification/verus/w34_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The sum of `held` and `more`, where there is one.
pub(super) open spec fn sum_of(held: u64, more: Option<u64>) -> Option<u64> {
    match more {
        Some(bytes) => if held + bytes <= u64::MAX { Some((held + bytes) as u64) } else { None },
        None => None,
    }
}

/// A size that cannot be told is charged as the largest one, which no bounded page admits.
pub(super) open spec fn charge_of(total: Option<u64>) -> u64 {
    match total {
        Some(bytes) => bytes,
        None => u64::MAX,
    }
}

/// The bits of a binary64 above zero, infinity among them.
pub(super) open spec fn above_zero(bits: u64) -> bool {
    0 < bits <= 0x7ff0_0000_0000_0000
}
}

/// A component only contributes a footprint for the same scope.
/// The footprint vector already holds the inline part of each report.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (scope.0 && scope.1 && scope.2),
        out matches Some(bytes) ==> bytes == (if charge_of(total) > inline { charge_of(total) - inline } else { 0 }),
))]
pub(super) fn footprint_step(scope: (bool, bool, bool), total: Option<u64>, inline: u64) -> Option<u64> {
    if !scope.0 || !scope.1 || !scope.2 { return None; }
    let bytes = charged(total);
    Some(if bytes > inline { bytes - inline } else { 0 })
}

/// Whether a component of this weight gives its rows a rank. Neither a zero nor a NaN does.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == above_zero(bits)))]
pub(super) fn ranks_rows(bits: u64) -> bool {
    bits != 0 && bits <= 0x7ff0_0000_0000_0000
}

/// The bytes held so far with those of one more report, unless their number is unknown or too large.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sum_of(held, more)))]
pub(super) fn summed(held: u64, more: Option<u64>) -> Option<u64> {
    match more {
        Some(bytes) => if bytes <= u64::MAX - held { Some(held + bytes) } else { None },
        None => None,
    }
}

/// What a page is charged for its reports.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == charge_of(total)))]
pub(super) fn charged(total: Option<u64>) -> u64 {
    match total {
        Some(bytes) => bytes,
        None => u64::MAX,
    }
}
