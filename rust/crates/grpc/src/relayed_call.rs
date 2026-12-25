//! A session that a pool member relays carries one call. Verus area `relayed_call`.
//!
//! The relaying node is judged when the session opens and not again. A node that has lost its place in the pool since then can
//! finish the call it was let in for, and begins no other one there.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the opening of one relayed session still allows.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Opening {
    Unused,
    Used,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Opening {
    /// Whether the call that arrives now is the one the session was opened for. Whatever becomes of that call, it was the one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (*old(self)) is Unused, (*final(self)) is Used))]
    pub(crate) fn takes(&mut self) -> bool {
        let first = matches!(self, Self::Unused);
        *self = Self::Used;
        first
    }
}
