//! What the header of an event tells of its operation. `verification/verus/stored_op` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::time::EventOp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::operation::Operation;

/// The operation without what it carries. Whoever reads headers alone hides, keeps and erases rows by it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Put == operation is Put,
    out is Delete == operation is Delete,
    out is Erase == operation is Erase,
    out is Redacted == operation is Redacted,
))]
pub(super) fn told<Body, Units>(operation: &Operation<Body, Units>) -> EventOp {
    match operation {
        Operation::Put(_) => EventOp::Put,
        Operation::Delete(_) => EventOp::Delete,
        Operation::Erase => EventOp::Erase,
        Operation::Redacted => EventOp::Redacted,
    }
}
