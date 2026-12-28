//! The keys of an ordered index that a place and its leading values name.

use rtdb_schema::model::{IndexValue, Value};
use rtdb_storage_encoding::index_key::{KeyRange, ordered_component, ordered_field, successor};

/// The entries at `place` whose leading indexed values are `prefix`.
pub fn ordered_prefix(place: &[u8], prefix: &[Value]) -> Option<KeyRange> {
    let lo = ordered_tuple_key(place, prefix)?;
    let hi = successor(&lo);
    Some((lo, hi))
}

/// The ordered place and indexed values, before the row identity or valid-time suffix.
pub fn ordered_tuple_key<'a>(place: &[u8], values: impl IntoIterator<Item = &'a Value>) -> Option<Vec<u8>> {
    let mut key = ordered_component(place);
    for value in values {
        if !ordered_field(&value.field(), &mut key) { return None; }
    }
    Some(key)
}
