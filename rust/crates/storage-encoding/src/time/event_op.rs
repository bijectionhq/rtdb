//! What one event does to its row. `verification/verus/stored_op` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum EventOp {
    Put,
    Delete,
    Erase,
    /// The payload-free image of one original owned assertion.
    Redacted,
}
