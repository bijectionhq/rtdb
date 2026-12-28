//! What the log said of one database, for the answers that rest on it.
//!
//! Each word is true at the moment it was formed, which lies after the request that asked for it. It is no lease, and it is not
//! `Clone`: no request may use the word that another one took.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The log of `database` ended at `head`. A log only grows, so its end never lies below `head` again.
pub(crate) struct LogEnd {
    database: DatabaseId,
    head: u64,
}

/// This process had the log of `database`: no other writer had committed anything there.
pub(crate) struct LedNow {
    database: DatabaseId,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl LogEnd {
        pub(crate) closed spec fn owner(self) -> DatabaseId { self.database }
        pub(crate) closed spec fn at(self) -> u64 { self.head }
    }

    impl LedNow {
        pub(crate) closed spec fn owner_of(self) -> DatabaseId { self.database }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LogEnd {
    /// The caller asked the log for its tip, and it answered `head`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.owner() == database, out.at() == head.0))]
    pub(crate) fn answered(database: DatabaseId, head: Lsn) -> Self { Self { database, head: head.0 } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.owner()))]
    pub(crate) fn database(&self) -> DatabaseId { self.database }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at()))]
    pub(crate) fn head(&self) -> u64 { self.head }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LedNow {
    /// The lease of the hold stood, or the log named the hold in a round of its own.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.owner_of() == database))]
    pub(crate) fn shown(database: DatabaseId) -> Self { Self { database } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.owner_of() == database)))]
    pub(crate) fn is_of(&self, database: DatabaseId) -> bool { self.database.same(database) }
}
