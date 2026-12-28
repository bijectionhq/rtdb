#![allow(unexpected_cfgs)]

//! What a seat lends as evidence that it owns the head of its database.

use rtdb_storage_encoding::coord::DatabaseId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The head lease or one read of the register showed that this database's head is the lender's own segment. Only this
/// crate forms it ([`crate::segment_log::SeatedLog::leased_head`], `owned_head` and `holds_segment`).
///
/// It is true at the moment it was taken. A successor can fence the segment afterwards, so it is used for the request it
/// was taken for and is not `Clone`.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct HeadOwnedNow {
    database: DatabaseId,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl HeadOwnedNow {
        pub closed spec fn owner_of(self) -> DatabaseId { self.database }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl HeadOwnedNow {
    /// What a judgement of `database`'s head showed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == owns,
            out matches Some(head) ==> head.owner_of() == database,
    ))]
    pub(crate) fn judged(database: DatabaseId, owns: bool) -> Option<Self> {
        if owns { Some(Self { database }) } else { None }
    }

    /// Whether this is the head of `database`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.owner_of() == database)))]
    pub fn is_of(&self, database: DatabaseId) -> bool { self.database.same(database) }
}
