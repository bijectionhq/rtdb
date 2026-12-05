use {rtdb_types::kernel::DatabaseId, rtdb_value::position::Pos};
use rtdb_types::store::ObjectKey;
use rtdb_value::{error::Result, id::TableRef, timestamp::Timestamp};

/// Resolves the sketch page still exposed by a catalog at an erase's position.
pub trait SketchCatalog: Send + Sync {
    fn reached_sketch(&self, table: &TableRef, issuer: DatabaseId, position: Pos, t_e: Timestamp)
        -> Result<Option<ObjectKey>>;
}
