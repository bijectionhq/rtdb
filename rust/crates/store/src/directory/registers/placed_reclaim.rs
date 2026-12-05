use rtdb_value::error::Result;

use super::{Db, component};

/// A database keeps its reclaim register when it moves between pools.
pub fn placed_reclaim_key(domain: &str, db: Db) -> Result<String> {
    component("domain", domain)?;
    Ok(format!("placed-reclaim/{domain}/{db}"))
}
