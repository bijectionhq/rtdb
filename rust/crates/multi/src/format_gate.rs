//! The control plane's side of `rtdb_db::FormatGate` (IDEAL L8): the formats the members of this node's pool advertise
//! in `member/<pool>/` as `reads_up_to`, nodes and workers alike. S3 listings and reads are strongly consistent, so a
//! member that has just advertised is never missed.

use std::sync::Arc;

use rtdb_directory::{Pool, Registers, now_ms, records_format_gate};

use crate::cell::seam::Fut;

pub struct PoolFormatGate {
    registers: Registers,
    pool: Pool,
}

impl PoolFormatGate {
    pub fn new(registers: Registers, pool: Pool) -> Arc<Self> { Arc::new(Self { registers, pool }) }
}

impl rtdb_db::FormatGate for PoolFormatGate {
    fn pool_reads(&self) -> Fut<'_, Option<u32>> {
        Box::pin(async move {
            let members = self.registers.members(&self.pool).await?;
            Ok(records_format_gate(members.iter().map(|(_, record)| record), now_ms()))
        })
    }
}
