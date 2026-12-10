#![forbid(unsafe_code)]

use rtdb_value::{hash::Digest, coord::Version};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DatabaseId(pub Digest);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Cut {
    pub database_id: DatabaseId,
    pub through: Version,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObjectName {
    pub database_id: DatabaseId,
    pub seq: u64,
}

/// The erasure authority supplies this grant type when a key service is opened for retirement.
///
/// One grant condemns a disposed database's entire generation series (Pass L X13-g''),
/// constructed by pass D only from a `Gone` disposal verdict.
pub trait RetirementGrant {
    fn condemned_series(&self) -> DatabaseId;
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Name {
    Obj(ObjectName),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjectRef {
    pub name: ObjectName,
    pub digest: Digest,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForkEdge {
    pub predecessor: Cut,
    pub evidence: Digest,
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Edge {
    pub name: Name,
    pub digest: Digest,
}

/// The log identity a submission binds: one per database, so a submission bound to another database's writer never resolves here.
pub fn log_database_id(database: [u8; 16]) -> DatabaseId {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    digest.update(b"rtdb.adapter.v1.log\0");
    digest.update(database);
    DatabaseId(digest.finalize().into())
}

/// The domain `DatabaseId` used for a database's catalog pages, roots, and database key series.
pub fn catalog_database_id(database: [u8; 16]) -> DatabaseId {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    digest.update(b"rtdb.db.catalog-database-id.v1");
    digest.update(database);
    DatabaseId(digest.finalize().into())
}
