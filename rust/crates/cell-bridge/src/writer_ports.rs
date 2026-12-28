//! The registers of a cell, as the read ports that its writers open with.

use std::sync::Arc;

use rtdb_cell_registers::records::ControlRecords;
use rtdb_domain::principal_revocation::PrincipalRevocations;
use rtdb_register_schema::register::{Cell, Db};
use rtdb_tx_contract::reservation::Limits;
use rtdb_tx_contract::writer_ports::{PrincipalRevocationReader, ReservationLimitsReader, RestoreTimeFenceReader};
use rtdb_value::error::Result;

/// The control records behind the ports of a writer: the restore time fence, the revoked principals and the reservation limits.
pub struct WriterPorts(ControlRecords);

impl WriterPorts {
    pub fn new(records: ControlRecords) -> Self { Self(records) }
}

#[async_trait::async_trait]
impl RestoreTimeFenceReader for WriterPorts {
    async fn read(&self, cell: &Cell, db: Db) -> Result<Option<i64>> {
        self.0.read_restore_time_fence(cell, db).await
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
    async fn read(&self, cell: &Cell, db: Db) -> Result<Option<Limits>> {
        Ok(self.0.named(cell, db).await?.and_then(|birth| birth.value.ordering.dedicated())
            .map(|lease| Limits { attempt_lease_micros: lease.attempt_lease_micros }))
    }
}
