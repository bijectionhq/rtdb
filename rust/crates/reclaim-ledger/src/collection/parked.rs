//! Evidence that a parked root's object is stored. The register names a
//! parked root only from it, so an entry never precedes its object.

use bytes::Bytes;
use logkeeper_contract::{Checkpoint, RootReference};
use rtdb_unit_store::{passthrough::Passthrough, publication::claims::Claimant};
use rtdb_value::error::Result;
use uuid::Uuid;

use super::CollectionRecords;

/// The root object under `checkpoint` was claimed for one writer epoch of one database, and then written. The claim keeps
/// a collection off the object until that epoch ends. [`CollectionRecords::park_checkpoint`] takes this before that, under
/// the same epoch, and its register edit is refused once a later epoch has written the register.
#[derive(Debug)]
pub struct ParkedObject {
    database: Uuid,
    epoch: u64,
    checkpoint: RootReference,
}

impl ParkedObject {
    pub(super) fn stands_for(&self, database: Uuid, epoch: u64, checkpoint: &Checkpoint) -> bool {
        self.database == database && self.epoch == epoch && self.checkpoint == checkpoint.reference()
    }
}

impl CollectionRecords<'_> {
    /// Claims `object` for `epoch` and writes it. The caller encoded `bytes` on `checkpoint`. A repeat with the same bytes
    /// is a completed retry.
    pub async fn store_parked(
        &self, database: Uuid, epoch: u64, checkpoint: &Checkpoint, object: &Passthrough, bytes: Bytes,
    ) -> Result<ParkedObject> {
        self.claim(database, Claimant::WriterEpoch {
            epoch: rtdb_value::coord::WriterEpoch(epoch), projected: rtdb_value::coord::Version(0), expires: 0,
        }, None, object.key().clone()).await?;
        object.write(self.store, bytes).await?;
        Ok(ParkedObject { database, epoch, checkpoint: checkpoint.reference() })
    }
}
