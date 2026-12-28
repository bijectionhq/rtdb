//! Names of pools that can hold databases.

use rtdb_identity_records::{CONTROL_POOL, INGRESS_POOL, KEEPERS_POOL};
use rtdb_value::error::{Anomaly, Result};

/// Control, ingress and keeper pools cannot host databases.
pub fn data_pool(pool: &str) -> Result<rtdb_store::register::Pool> {
    if !crate::records::bounds_step::data_pool_allowed(pool == CONTROL_POOL, pool == INGRESS_POOL, pool == KEEPERS_POOL) {
        return Err(Anomaly::from_code(crate::errors::RESERVED_POOL, format!("{pool} is a reserved pool name, not a data pool")));
    }
    Ok(rtdb_store::register::Pool::new(pool))
}

/// The data pool that holds `head`.
pub fn holder(head: &rtdb_log::physical::Versioned<rtdb_log::physical::Head>) -> Result<rtdb_store::register::Pool> {
    Ok(rtdb_store::register::Pool::new(rtdb_log::log_address::pool_id(&head.owner)?.name.as_str()))
}

#[test]
fn data_pools_exclude_exactly_the_reserved_names() {
    for reserved in [CONTROL_POOL, INGRESS_POOL, KEEPERS_POOL] {
        assert!(data_pool(reserved).is_err());
        assert!(data_pool(&format!("{reserved}-east")).is_ok());
    }
}
