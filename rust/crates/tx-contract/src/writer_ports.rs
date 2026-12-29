//! Narrow read ports supplied by the control plane when a writer opens.

use std::sync::Arc;

use rtdb_domain::principal_revocation::PrincipalRevocations;
use rtdb_register_schema::register::{Cell, Db};
use rtdb_value::error::Result;

use crate::reservation::Limits;

/// Narrow port for reading a database's monotone keeper-witnessed restore time fence
/// (`ControlFamily::RestoreTimeFence`, owned by `rtdb-cell`). A writer reads it once, when it opens.
#[async_trait::async_trait]
pub trait RestoreTimeFenceReader: Send + Sync {
    async fn read(&self, cell: &Cell, db: Db) -> Result<Option<i64>>;
}

/// Reads the absolute stock policy assigned by the cell's control authority to one database.
#[async_trait::async_trait]
pub trait ReservationLimitsReader: Send + Sync {
    async fn read(&self, cell: &Cell, db: Db) -> Result<Option<Limits>>;
}

/// The authenticated, complete Cell Control view used by the ordering task.
#[async_trait::async_trait]
pub trait PrincipalRevocationReader: Send + Sync {
    async fn read_principal_revocations(
        &self, cell: &Cell,
    ) -> Result<Arc<PrincipalRevocations>>;
}

/// The parts of a seated writer that a reader uses. The fold supplies the mask type and the
/// transaction engine supplies the redemption port for held answers.
pub trait ReadWriter: Send + Sync {
    type Masks: Send + Sync;
    type Holds: ?Sized + Send + Sync;

    fn committed_masks(&self) -> impl Future<Output = Result<Arc<Self::Masks>>> + Send;

    fn speculative_admission(
        &self, generation: rtdb_storage_encoding::coord::SpeculativeGeneration, epoch: Option<u64>, pool: Option<&str>,
    ) -> impl Future<Output = Result<(u64, Arc<Self::Masks>, rtdb_domain::region_answer::RegionServed)>> + Send;

    fn bind_answer_holds(&self, holds: Arc<Self::Holds>);
}
