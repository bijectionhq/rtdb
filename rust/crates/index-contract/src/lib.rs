//! Passive contracts shared by index components.

use rtdb_types::kernel::{DatabaseId, Pos};
use rtdb_types::store::ObjectKey;
use rtdb_types::{Result, TableRef, Timestamp};

/// Resolves the sketch page still exposed by a catalog at an erase's position.
pub trait SketchCatalog: Send + Sync {
    fn reached_sketch(&self, table: &TableRef, issuer: DatabaseId, position: Pos, t_e: Timestamp)
        -> Result<Option<ObjectKey>>;
}
