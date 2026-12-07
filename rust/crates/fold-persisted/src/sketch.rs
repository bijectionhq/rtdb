use {rtdb_budget::kernel::DatabaseId, rtdb_value::coord::Version};
use rtdb_store::key::ObjectKey;
use rtdb_value::{error::Result, id::TableRef, timestamp::Timestamp};

/// Resolves the sketch page still exposed by a catalog at an erase's position.
pub trait SketchCatalog: Send + Sync {
    fn reached_sketch(&self, table: &TableRef, issuer: DatabaseId, position: Version, t_e: Timestamp)
        -> Result<Option<ObjectKey>>;
}
