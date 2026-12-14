//! Names of pools that can hold databases.

use rtdb_identity::{CONTROL_POOL, INGRESS_POOL, KEEPERS_POOL};
use rtdb_value::error::{Anomaly, Result};

/// Refuses `pool` as a data pool when it is reserved: the control pool ([`CONTROL_POOL`]) or the keepers'
/// ([`KEEPERS_POOL`]). No database lives in either.
pub fn data_pool(pool: &str) -> Result<rtdb_store::register::Pool> {
    if matches!(pool, CONTROL_POOL | INGRESS_POOL | KEEPERS_POOL) {
        return Err(Anomaly::from_code(crate::errors::RESERVED_POOL, format!("{pool} is a reserved pool name, not a data pool")));
    }
    Ok(rtdb_store::register::Pool::new(pool))
}
