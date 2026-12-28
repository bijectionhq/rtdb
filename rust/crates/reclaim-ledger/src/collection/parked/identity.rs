//! A stored root and a park admission must name the same writer and the same cut.

#![allow(unexpected_cfgs)]

use rtdb_log::DurableRoot;
use rtdb_storage_encoding::coord::Lsn;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use crate::collection::{CoveredRoot, ParkAdmission, RegisteredRoot};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::{edit::ParkAdmission, register::{CoveredRoot, RegisteredRoot}};
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use crate::{collection::Coverage, root_history::coverage};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::{coverage, register::Coverage};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Only the storage operation can issue this evidence, after claiming and writing the object.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ParkedObject {
    database: u128,
    epoch: u64,
    through: Lsn,
    root: [u8; 32],
}

pub(crate) enum ParkRefusal {
    Checkpoint,
    Admission,
    Storage,
}

#[cfg(verus_keep_ghost)]
verus! {
impl ParkedObject {
    /// The writer, the cut and the image that the object was written for.
    pub(crate) closed spec fn held(self) -> (u128, u64, u64, [u8; 32]) {
        (self.database, self.epoch, self.through.0, self.root)
    }

    pub(crate) open spec fn names(self, database: u128, epoch: u64, installed: DurableRoot) -> bool {
        self.held() == (database, epoch, installed.cursor().through().0, installed.digest())
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ParkedObject {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.held() == (database, epoch, through.0, root),
    ))]
    pub(super) fn written(database: u128, epoch: u64, through: Lsn, root: [u8; 32]) -> Self {
        Self { database, epoch, through, root }
    }

    /// The object is written before the park, so the root that the park installed has to name the same cut and image.
    /// A later register edit still has to recheck the epoch and the newest covered cut.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> (coverage::bound(database, root, *installed)
            && admission.at() == (database, epoch, root.0) && self.names(database, epoch, *installed)),
        out matches Ok(record) ==> record.well_formed()
            && record == (CoveredRoot { root, evidence: Coverage::Seal { object: installed.digest() } }),
        out matches Err(ParkRefusal::Checkpoint) <==> !coverage::bound(database, root, *installed),
        out matches Err(ParkRefusal::Admission) <==> (coverage::bound(database, root, *installed)
            && admission.at() != (database, epoch, root.0)),
        out matches Err(ParkRefusal::Storage) <==> (coverage::bound(database, root, *installed)
            && admission.at() == (database, epoch, root.0) && !self.names(database, epoch, *installed)),
    ))]
    pub(crate) fn registration(
        self, database: u128, epoch: u64, root: RegisteredRoot, installed: &DurableRoot, admission: ParkAdmission,
    ) -> Result<CoveredRoot, ParkRefusal> {
        let Some(record) = CoveredRoot::from_installed(database, root, installed) else {
            return Err(ParkRefusal::Checkpoint);
        };
        if !admission.names(database, epoch, root.0) { return Err(ParkRefusal::Admission); }
        if self.database != database || self.epoch != epoch
            || self.through.0 != installed.cursor().through().0 || self.root != installed.digest()
        {
            return Err(ParkRefusal::Storage);
        }
        Ok(record)
    }
}
