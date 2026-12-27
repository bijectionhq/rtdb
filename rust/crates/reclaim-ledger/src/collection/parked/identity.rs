//! A stored root and a park admission must name the same writer and the same cut.

#![allow(unexpected_cfgs)]

use {logkeeper_contract::{Checkpoint, Digest32, LogRef, Lsn}, logkeeper_primitives::digest_eq};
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
    log_ref: LogRef,
    through: Lsn,
    chain: Digest32,
    root: Digest32,
}

pub(crate) enum ParkRefusal {
    Checkpoint,
    Admission,
    Storage,
}

#[cfg(verus_keep_ghost)]
verus! {
impl ParkedObject {
    /// The writer and the log, cut and root that the object was written for. The log's owner group counts.
    pub(crate) closed spec fn held(self) -> (u128, u64, (Seq<char>, Seq<char>, Seq<char>, u128), u64, Digest32, Digest32) {
        (self.database, self.epoch, self.log_ref.location(), self.through.0, self.chain, self.root)
    }

    pub(crate) open spec fn names(self, database: u128, epoch: u64, checkpoint: Checkpoint) -> bool {
        self.held() == (
            database, epoch, checkpoint.log_ref.location(), checkpoint.through.0, checkpoint.chain, checkpoint.opaque_root_digest,
        )
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ParkedObject {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.names(database, epoch, *checkpoint),
    ))]
    pub(super) fn written(database: u128, epoch: u64, checkpoint: &Checkpoint) -> Self {
        Self {
            database, epoch, log_ref: checkpoint.log_ref.clone(), through: checkpoint.through, chain: checkpoint.chain,
            root: checkpoint.opaque_root_digest,
        }
    }

    /// The caller authenticates the checkpoint and reads the catalog from its object.
    /// A later register edit still has to recheck the epoch and the newest covered cut.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> (coverage::bound(database, root, *checkpoint)
            && admission.at() == (database, epoch, root.0) && self.names(database, epoch, *checkpoint)),
        out matches Ok(record) ==> record.well_formed()
            && record == (CoveredRoot { root, evidence: Coverage::Seal { object: checkpoint.opaque_root_digest } }),
        out matches Err(ParkRefusal::Checkpoint) <==> !coverage::bound(database, root, *checkpoint),
        out matches Err(ParkRefusal::Admission) <==> (coverage::bound(database, root, *checkpoint)
            && admission.at() != (database, epoch, root.0)),
        out matches Err(ParkRefusal::Storage) <==> (coverage::bound(database, root, *checkpoint)
            && admission.at() == (database, epoch, root.0) && !self.names(database, epoch, *checkpoint)),
    ))]
    pub(crate) fn registration(
        self, database: u128, epoch: u64, root: RegisteredRoot, checkpoint: &Checkpoint, admission: ParkAdmission,
    ) -> Result<CoveredRoot, ParkRefusal> {
        let Some(record) = CoveredRoot::from_checkpoint(database, root, checkpoint) else {
            return Err(ParkRefusal::Checkpoint);
        };
        if !admission.names(database, epoch, root.0) { return Err(ParkRefusal::Admission); }
        if self.database != database || self.epoch != epoch || self.log_ref != checkpoint.log_ref
            || self.through.0 != checkpoint.through.0 || !digest_eq(&self.chain, &checkpoint.chain)
            || !digest_eq(&self.root, &checkpoint.opaque_root_digest)
        {
            return Err(ParkRefusal::Storage);
        }
        Ok(record)
    }
}
