use {rtdb_value::{error::Result, id::TableRef}, crate::table_keys::TableSlug};

/// The first id of a table or a schema: every built-in schema has a lower one.
pub const FIRST_TABLE_OID: u32 = rtdb_value::built_in_schema::FIRST_ALLOCATED_OID;

pub fn sort_relation_names<T>(names: &mut [(String, T)]) {
    names.sort_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableEntry {
    pub oid: u32,
    pub table: TableRef,
    pub slug: TableSlug,
}

impl TableEntry {
    /// A table registered under `oid`, whose objects live under that oid for good: a renewed oid keeps the slug, so no
    /// later oid, nor any name, reaches an object key.
    pub fn new(oid: u32, table: TableRef) -> Result<Self> {
        Ok(Self { oid, slug: TableSlug::for_oid(oid), table })
    }
}

/// One table of a `SketchesDropped`: its catalog oid, and the latest admission time, in microseconds, of an inherited
/// erase naming it that the drop covers.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DroppedSketches {
    pub oid: u32,
    pub through: i64,
}

/// Merges stored sketches by the maximum of each big-endian register.
pub fn combine_hll_registers(left: &[u8], right: &[u8]) -> Result<Vec<u8>> {
    crate::hll::registers::union_of(left, right).map_err(|why| crate::errors::CORRUPT_HLL.says(why.reason()))
}
