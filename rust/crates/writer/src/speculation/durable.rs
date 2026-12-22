#![allow(unexpected_cfgs)]

//! The durable state of a writer's pipeline only moves forward. A successor's pipeline starts at the prefix its serving
//! token captured (`Serving::captures`), and every publication it installs afterwards, a reload included, keeps the new
//! durable state only when [`forward`] admits the move; otherwise the publication refuses and the writer withdraws. So
//! every read a serving successor answers lies at or above its serving head (Verus `laws::durable_after_succession`).

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a pipeline whose durable state lies at position `durable` may take a durable state at position `next`: only
/// one at or above it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (durable <= next)))]
pub(crate) fn forward(durable: u64, next: u64) -> bool {
    durable <= next
}
