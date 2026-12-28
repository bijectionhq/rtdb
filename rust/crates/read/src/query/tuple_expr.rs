//! Equality, grouping and presentation order of admitted table values.

use rtdb_schema::model::Value;
use rtdb_storage_encoding::ordered_merge::keyset::componentwise;

mod alike;
pub mod group_key;
pub mod number_form;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod shown;
mod unkeyed_order;
pub mod value_order;
pub mod written_order;

use alike::alike;
pub use group_key::{GroupKey, distinct_bytes, group_key, whole_key};
pub use number_form::number_form;
pub use value_order::compare_values;
pub(crate) use written_order::is_written_before;
pub use written_order::{NoOrder, compare_written, in_order, takes_over};

use std::cmp::Ordering;

/// Compare two composite key tuples componentwise under [`compare_values`]. An answer lists its groups in this order.
pub fn compare_key(left: &[Value], right: &[Value]) -> Ordering {
    componentwise(left, right, compare_values)
}

/// What was held by the bytes of its key, in the order in which an answer lists it: ascending by [`compare_key`]. What one
/// key told stays in its order.
pub fn in_key_order<T>(mut held: Vec<T>, key: impl Fn(&T) -> &[Value]) -> Vec<T> {
    held.sort_by(|left, right| compare_key(key(left), key(right)));
    held
}
