//! The canonical row prefix and the tags for null and Boolean cells.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Canonical row byte format version.
pub const CANONICAL_ROW_VERSION: u8 = 1;

const VALUE_TAG_NULL: u8 = 0;
const VALUE_TAG_BOOL: u8 = 1;

/// Canonical deterministic encoder for a row's logical contents.
/// A stored row and an answer row give the same bytes.
/// - `Binary` and `Id` both use tag `6`.
/// - `Point { lon, lat }` encodes identically to `Struct` with sorted fields `"lat"` (F64) and `"lon"` (F64).
/// - Null declared columns and null struct fields are omitted.
/// - `ValidTime::ALWAYS` / `Interval::ALL` encode as `(valid_from = i64::MIN, valid_to = None)`.
/// - `_units` are deduplicated and sorted lexicographically.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct CanonicalRowEncoder {
    pub(super) bytes: Vec<u8>,
}

#[cfg(verus_keep_ghost)]
verus! {
impl CanonicalRowEncoder {
    pub closed spec fn image(&self) -> Seq<u8> { self.bytes@ }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for CanonicalRowEncoder {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.image() == seq![1u8]))]
    fn default() -> Self { Self::new() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CanonicalRowEncoder {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.image() == seq![1u8]))]
    pub fn new() -> Self {
        let mut bytes = Vec::new();
        bytes.push(CANONICAL_ROW_VERSION);
        Self { bytes }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).image() == old(self).image().push(0u8),
    ))]
    pub fn write_null(&mut self) {
        self.bytes.push(VALUE_TAG_NULL);
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).image() == old(self).image().push(1u8).push(if value { 1u8 } else { 0u8 }),
    ))]
    pub fn write_bool(&mut self, value: bool) {
        self.bytes.push(VALUE_TAG_BOOL);
        self.bytes.push(if value { 1 } else { 0 });
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.image()))]
    pub fn finish(self) -> Vec<u8> {
        self.bytes
    }
}
