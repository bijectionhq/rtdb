//! Growth of the shared staging stock. A lower limit restricts future
//! growth without preventing an exact replacement or a release.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Refusal {
    Overdrawn,
    Exhausted,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn available(used: u64, limit: u64) -> int {
    if used < limit { limit - used } else { 0int }
}

pub(super) open spec fn admitted(used: u64, held: u64, replacement: u64, limit: u64) -> bool {
    &&& held <= used
    &&& replacement - held <= available(used, limit)
}

} // verus!

/// Used both before allocating pages and at ordered installation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (next - used <= available(used, limit)),
))]
pub(crate) fn permits(used: u64, next: u64, limit: u64) -> bool {
    next <= used || next <= limit
}

/// Replace one exact contribution. An admitted increase always fits
/// the machine balance, because both the prior balance and limit fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> admitted(used, held, replacement, limit),
        out matches Ok(next) ==> next == used - held + replacement,
        out matches Err(Refusal::Overdrawn) <==> used < held,
        out matches Err(Refusal::Exhausted) <==>
            held <= used && replacement - held > available(used, limit),
))]
pub(super) fn revise(used: u64, held: u64, replacement: u64, limit: u64) -> Result<u64, Refusal> {
    let Some(remaining) = used.checked_sub(held) else { return Err(Refusal::Overdrawn); };
    let Some(next) = remaining.checked_add(replacement) else { return Err(Refusal::Exhausted); };
    if !permits(used, next, limit) { return Err(Refusal::Exhausted); }
    Ok(next)
}
