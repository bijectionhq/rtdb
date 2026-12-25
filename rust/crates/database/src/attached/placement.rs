//! Which tenure of a database an attachment is of. Verus area `read_selection`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::coord::DatabaseId;

/// A database's placement on this node: the tenure its writer holds, named by the database and its writer epoch.
/// The epoch is the version of the seal that began the tenure, so every other head CAS places afresh: a wake, a
/// failover, a handoff, a move, a restore, an End or a declared loss, and equally this node winning back a database it
/// released. Only the same writer's roll keeps the epoch, so an attachment reopened over a roll keeps its placement.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct AttachmentGeneration {
    pub database: DatabaseId,
    pub writer_epoch: u64,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AttachmentGeneration {
    /// Whether `self`, a current attachment's placement, continues `earlier`: both lie in one tenure of one database.
    /// A session or a delivery under a placement the current one does not continue refuses.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self == *earlier)))]
    pub fn continues(&self, earlier: &AttachmentGeneration) -> bool {
        self.writer_epoch == earlier.writer_epoch && self.database.same(earlier.database)
    }
}
