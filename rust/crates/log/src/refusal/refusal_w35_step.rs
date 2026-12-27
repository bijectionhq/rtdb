//! What a failed read of evidence is told by, and which operation a denial names.
//!
//! `verification/verus/w35_c06_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the refusal of a failed read rests on.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Ground<D> {
    /// The storage denied the read.
    Denied(D),
    /// The evidence is sound, and another node can judge it.
    Elsewhere,
    /// The category of the error alone.
    Category,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A denial comes before all else, so it is never told as an outage, an absence or damage.
pub(super) open spec fn grounded<D>(denial: Option<D>, elsewhere: bool) -> Ground<D> {
    match denial {
        Some(denial) => Ground::Denied(denial),
        None => if elsewhere { Ground::Elsewhere } else { Ground::Category },
    }
}

}

/// What the refusal of a failed read rests on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == grounded(denial, elsewhere)))]
pub(super) fn ground<D>(denial: Option<D>, elsewhere: bool) -> Ground<D> {
    match denial {
        Some(denial) => Ground::Denied(denial),
        None => if elsewhere { Ground::Elsewhere } else { Ground::Category },
    }
}

/// The operation that a denial names: the one it states, or the one that the port was making.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    stated matches Some(operation) ==> out == operation,
    stated is None ==> out == making,
))]
pub(super) fn denied_operation<T>(stated: Option<T>, making: T) -> T {
    match stated {
        Some(operation) => operation,
        None => making,
    }
}
