//! The control plane's side of `rtdb_db::FormatGate`: the formats the members of this node's pool advertise, read
//! consistently so that a member that has just advertised is never missed.

use std::sync::Arc;

use rtdb_directory::{Pool, Read, Table};
use rtdb_identity::NodeIdentity;
use rtdb_types::Result;

use crate::application::port::Fut;
use crate::candidates::now_ms;

pub struct PoolFormatGate {
    table: Arc<dyn Table>,
    pool: Pool,
}

impl PoolFormatGate {
    pub fn new(identity: &NodeIdentity, table: Arc<dyn Table>) -> Result<Arc<Self>> {
        Ok(Arc::new(Self { table, pool: crate::candidates::own_pool(&identity.scope())? }))
    }
}

impl rtdb_db::FormatGate for PoolFormatGate {
    fn pool_reads(&self) -> Fut<'_, Option<u32>> {
        Box::pin(async move {
            let members = self.table.query_members(&self.pool, Read::Consistent).await?;
            Ok(rtdb_directory::format_gate(members.iter().map(|(_, versioned)| &versioned.value), now_ms()))
        })
    }
}
