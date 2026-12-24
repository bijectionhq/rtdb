//! What one event does to its row. `verification/verus/stored_op` mounts this file.

#![allow(unexpected_cfgs)]

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize))]
pub enum EventOp {
    Put,
    Delete,
    Erase,
    /// The payload-free image of one original owned assertion.
    Redacted,
}
