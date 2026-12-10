use {rtdb_value::coord::SpaceId, rtdb_value::coord::Version};
use rtdb_blob::key::ObjectKey;
use rtdb_value::{error::Result, id::TableRef, timestamp::Timestamp};

/// Resolves the sketch page still exposed by a catalog at an erase's position.
pub trait SketchCatalog: Send + Sync {
    fn reached_sketch(&self, table: &TableRef, issuer: SpaceId, position: Version, t_e: Timestamp)
        -> Result<Option<ObjectKey>>;
}
