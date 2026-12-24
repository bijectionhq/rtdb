//! Whether an act left the writer that this node holds.
//!
//! Whoever seats a writer uses its entry until the writer is served or parked. So a writer that nothing serves and that
//! nobody uses but the judge is given back by nobody else. The Verus area `given_back` proves the rule.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// `users` counts the handles on the entry, and `judges` those of them that belong to whoever asks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held && !served && users == judges)))]
pub(crate) fn is_left(held: bool, served: bool, users: usize, judges: usize) -> bool { held && !served && users == judges }
