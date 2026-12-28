//! The permission to destroy the whole key series of one disposed database.
//!
//! A wrong value destroys every key that a database ever had, so it is neither `Clone` nor `Copy`, and
//! `rtdb_keys::database_keys::DatabaseKeys::destroy_series` takes it by value.
//! `verification/verus/reclaim_kernel_step` mounts this file.
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::DatabaseId;

use crate::kernel_step::{Disposal, DisposalFacts, disposal_step};
#[cfg(verus_keep_ghost)]
use {crate::kernel_step::disposal_of, vstd::prelude::*};

/// Authority to destroy one disposed database's entire generation series.
///
/// ```compile_fail,E0451
/// let condemned = rtdb_reclaim::CondemnedSeries { database: rtdb_storage_encoding::coord::DatabaseId([1; 16]) };
/// ```
///
/// ```compile_fail,E0382
/// fn twice(condemned: rtdb_reclaim::CondemnedSeries) -> (rtdb_reclaim::CondemnedSeries, rtdb_reclaim::CondemnedSeries) {
///     (condemned, condemned)
/// }
/// ```
#[must_use]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct CondemnedSeries { database: DatabaseId }

#[cfg(verus_keep_ghost)]
verus! {
    impl CondemnedSeries {
        pub closed spec fn of_database(&self) -> DatabaseId { self.database }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CondemnedSeries {
    /// The one constructor. It condemns the series exactly where the kernel's step finds the database gone, and otherwise
    /// answers that step. That `facts` were observed of `database` is for [`crate::disposal_verdict`], its only caller.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == (disposal_of(facts) is Gone),
        out matches Ok(condemned) ==> condemned.of_database() == database,
        out matches Err(step) ==> step == disposal_of(facts),
    ))]
    pub(crate) fn decide<H, S>(database: DatabaseId, facts: DisposalFacts<H, S>) -> Result<Self, Disposal<H, S>> {
        let step = disposal_step(facts);
        if !matches!(step, Disposal::Gone) { return Err(step); }
        Ok(Self { database })
    }
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::external)]
impl CondemnedSeries {
    pub fn space(&self) -> rtdb_storage_encoding::coord::SpaceId {
        rtdb_storage_encoding::coord::SpaceId::catalog(self.database)
    }
}
