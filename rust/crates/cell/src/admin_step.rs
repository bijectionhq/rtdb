//! Which operator requests change what the control process decides.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What RTDB knows about the effect of a request.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Effect {
    Observes,
    Decides,
    /// Only the installed extension can say.
    Unknown,
}

/// Whether an operator needs the right to write. A request whose effect is not known needs it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> effect is Observes,
))]
pub(crate) fn mutates(effect: Effect) -> bool {
    match effect {
        Effect::Observes => false,
        Effect::Decides | Effect::Unknown => true,
    }
}
