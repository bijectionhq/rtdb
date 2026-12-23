use {rtdb_value::{error::{Anomaly, Result}, id::TableRef}, crate::table_keys::TableSlug};

pub const FIRST_TABLE_OID: u32 = 16_384;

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

/// Merges sketches by the maximum of each big-endian register.
pub fn combine_hll_registers(left: &[u8], right: &[u8]) -> Result<Vec<u8>> {
    if left.len() != right.len() || left.len() % 4 != 0 { return Err(unmatched("HLL buffers must have the same register count")); }
    let mut combined = Vec::with_capacity(left.len());
    for (left, right) in left.chunks_exact(4).zip(right.chunks_exact(4)) {
        let left = i32::from_be_bytes(left.try_into().map_err(unmatched)?);
        let right = i32::from_be_bytes(right.try_into().map_err(unmatched)?);
        combined.extend_from_slice(&crate::hll::register_step::raise(left, right).to_be_bytes());
    }
    Ok(combined)
}

/// Both sides are stored registers.
fn unmatched(error: impl std::fmt::Display) -> Anomaly { crate::errors::CORRUPT_HLL.because(error) }
