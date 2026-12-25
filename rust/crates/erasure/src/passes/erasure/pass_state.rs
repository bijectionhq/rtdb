//! How far one pass came with each erase of an issuer.
//!
//! A pass that fails says which erases it left owed. An erase leaves that list only where the pass finished it.
//!
//! Verus area `pass_state`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One slot per committed position. Loading a deadline does not finish the pass.
/// Several blockers at the same position still require only one page.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PassState<T, W> {
    Unread,
    Loaded(T),
    /// The deadline, and the code of what this erase itself waits for.
    Blocked(T, W),
    Complete,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T, W> PassState<T, W> {
    /// The pass came to its end with this erase. A blocker that it met stays.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures *final(self) == (if *old(self) is Loaded { PassState::<T, W>::Complete } else { *old(self) }),
    ))]
    pub(super) fn finish(&mut self) {
        if let Self::Loaded(_) = self { *self = Self::Complete; }
    }

    /// The position still owed, its deadline and its own reason, each where one was read.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match self {
            PassState::Unread => out == Some((position, None::<T>, None::<W>)),
            PassState::Loaded(deadline) => out == Some((position, Some(deadline), None::<W>)),
            PassState::Blocked(deadline, reason) => out == Some((position, Some(deadline), Some(reason))),
            PassState::Complete => out is None,
        },
    ))]
    pub(super) fn outstanding(self, position: u64) -> Option<(u64, Option<T>, Option<W>)> {
        match self {
            Self::Unread => Some((position, None, None)),
            Self::Loaded(deadline) => Some((position, Some(deadline), None)),
            Self::Blocked(deadline, reason) => Some((position, Some(deadline), Some(reason))),
            Self::Complete => None,
        }
    }
}
