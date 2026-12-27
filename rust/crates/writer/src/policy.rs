//! Domain-level policy ports supplied at database open and read by the ordered pipeline.

use std::sync::Arc;

use rtdb_store::register::{Cell, Db};
use rtdb_typed_model::reservation::ChargingLimits;
use rtdb_value::error::Result;

/// Narrow port for reading a database's monotone keeper-witnessed census read fence
/// (`ControlFamily::CensusFence`, owned by `rtdb-cell`). A writer reads it once, when it opens.
#[async_trait::async_trait]
pub trait CensusFenceReader: Send + Sync {
    async fn read(&self, cell: &Cell, db: Db) -> Result<Option<i64>>;
}

/// Reads the absolute stock policy assigned by the cell's control authority to one database.
#[async_trait::async_trait]
pub trait ReservationLimitsReader: Send + Sync {
    async fn read(&self, cell: &Cell, db: Db) -> Result<Option<ChargingLimits>>;
}

#[derive(Clone)]
pub enum ReservationPolicy {
    Fixed(Option<ChargingLimits>),
    Controlled(Arc<dyn ReservationLimitsReader>),
}
