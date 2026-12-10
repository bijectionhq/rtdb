#![forbid(unsafe_code)]

use rtdb_value::{coord::SpaceId, hash::Digest, object::ObjectName};

/// The erasure authority supplies this grant type when a key service is opened for retirement.
///
/// One grant condemns a disposed database's entire generation series (Pass L X13-g''),
/// constructed by pass D only from a `Gone` disposal verdict.
pub trait RetirementGrant {
    fn condemned_series(&self) -> SpaceId;
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Name {
    Obj(ObjectName),
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Edge {
    pub name: Name,
    pub digest: Digest,
}
