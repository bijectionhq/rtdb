//! The object ids of the schemas that every database has.
//!
//! They lie below every id that a database's allocator gives (`rtdb_catalog::TableCatalog`), so no schema of a user takes
//! one. A client joins `pg_class.relnamespace` with `pg_namespace.oid`, so two schemas must not have one id.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The first id that a database's allocator gives.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const FIRST_ALLOCATED_OID: u32 = 16_384;

/// A schema that every database has.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum BuiltInSchema {
    PgCatalog,
    Public,
    InformationSchema,
    Xt,
    Rtdb,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The one schema with the id `oid`: since it is a function of the id, two schemas never share one.
pub open spec fn built_in_with(oid: u32) -> Option<BuiltInSchema> {
    if oid == 11 { Some(BuiltInSchema::PgCatalog) }
    else if oid == 2_200 { Some(BuiltInSchema::Public) }
    else if oid == 13_000 { Some(BuiltInSchema::InformationSchema) }
    else if oid == 13_001 { Some(BuiltInSchema::Xt) }
    else if oid == 13_002 { Some(BuiltInSchema::Rtdb) }
    else { None }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BuiltInSchema {
    /// The schema's id. `pg_catalog` and `public` have the ids that they have in Postgres.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            built_in_with(out) == Some(self),
            0 < out < FIRST_ALLOCATED_OID,
    ))]
    pub fn oid(self) -> u32 {
        match self {
            Self::PgCatalog => 11,
            Self::Public => 2_200,
            Self::InformationSchema => 13_000,
            Self::Xt => 13_001,
            Self::Rtdb => 13_002,
        }
    }
}
