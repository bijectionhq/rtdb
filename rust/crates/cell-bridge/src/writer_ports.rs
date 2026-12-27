//! The registers of a cell, as the read ports that its writers open with.

use std::sync::Arc;

use rtdb_cell_registers::records::ControlRecords;
use rtdb_domain::principal_revocation::PrincipalRevocations;
use rtdb_store::register::{Cell, Db};
use rtdb_typed_model::reservation::{ChargingLimits, StockLimit};
use rtdb_value::error::Result;
use rtdb_writer::{CensusFenceReader, PrincipalRevocationReader, ReservationLimitsReader};

/// The control records behind the ports of a writer: the census fence, the revoked principals and the reservation limits.
pub struct WriterPorts(ControlRecords);

impl WriterPorts {
    pub fn new(records: ControlRecords) -> Self { Self(records) }
}

#[async_trait::async_trait]
impl CensusFenceReader for WriterPorts {
    async fn read(&self, cell: &Cell, db: Db) -> Result<Option<i64>> {
        self.0.read_census_fence(cell, db).await
    }
}

#[async_trait::async_trait]
impl PrincipalRevocationReader for WriterPorts {
    async fn read_principal_revocations(&self, cell: &Cell) -> Result<Arc<PrincipalRevocations>> {
        self.0.terminal_principal_revocations(cell).await
    }
}

#[async_trait::async_trait]
impl ReservationLimitsReader for WriterPorts {
    async fn read(&self, cell: &Cell, db: Db) -> Result<Option<ChargingLimits>> {
        Ok(self.0.effective_reservation_limits(cell, db).await?.map(|limits| {
            step::charging(limits.attempt_lease_micros, limits.stock.count, limits.stock.lease_micros)
        }))
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;
