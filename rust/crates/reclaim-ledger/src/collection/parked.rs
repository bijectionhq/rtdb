//! Evidence that a parked root's object is stored. The register names a
//! parked root only from it, so an entry never precedes its object.

use bytes::Bytes;
use rtdb_unit_store::{passthrough::Passthrough, publication::claims::Claimant};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_value::error::Result;
use uuid::Uuid;

use super::CollectionRecords;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod identity;
pub use identity::ParkedObject;
pub(super) use identity::ParkRefusal;

impl CollectionRecords<'_> {
    /// Claims `object` for `epoch` and writes it. The park then installs the image `root` at `through`. A repeat with
    /// the same bytes is a completed retry.
    pub async fn store_parked(
        &self, database: Uuid, epoch: u64, through: Lsn, root: [u8; 32], object: &Passthrough, bytes: Bytes,
    ) -> Result<ParkedObject> {
        self.claim(database, Claimant::WriterEpoch {
            epoch: rtdb_storage_encoding::coord::WriterEpoch(epoch), projected: rtdb_storage_encoding::coord::Version(0), expires: 0,
        }, None, object.key().clone()).await?;
        object.write(self.store, bytes).await?;
        Ok(ParkedObject::written(database.as_u128(), epoch, through, root))
    }
}
