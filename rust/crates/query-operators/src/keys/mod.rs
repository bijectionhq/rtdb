use std::sync::Arc;

use {rtdb_budget::allocation::AllocationScope, rtdb_value::{error::Result, value::Value}};

use rtdb_columnar::BatchWork;

mod batch;
mod equality;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod member_hash;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod number_word;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod purpose;
mod selection;

pub(crate) use batch::partition_hashes;

pub use equality::KeyHash;
pub use purpose::KeyPurpose;
pub use selection::compact_group_key_columns;

pub use batch::{
    BatchKeyIndex, BloomKey, Key, KeyColumns, TypedKeys,
    direct_bloom_hashes, direct_key_equal, validate_distinct_types,
};
#[cfg(test)]
pub(crate) use batch::hash_failure;

/// How two key cells compare. All three take the equality of values from `rtdb_value::order::OrderKey`,
/// and decide absent cells by the verified `rtdb_value::truth::absent_equality`.
pub use rtdb_value::truth::NullEquality;

pub trait KeyWork: BatchWork {
    fn timezone(&self) -> &str;

    /// Compares two decoded cells that no direct reader decides.
    fn compare_key_values(&self, left: &Value, right: &Value, equality: NullEquality, scope: &AllocationScope) -> Result<Option<bool>> {
        if equality == NullEquality::Grouped {
            return rtdb_lang::same_group_in_timezone(left, right, self.timezone()).map(Some);
        }
        rtdb_lang::sql_eq_in_timezone(left, right, self.timezone(), scope)
    }
}

impl<T: KeyWork + Send> KeyWork for Arc<T> {
    fn timezone(&self) -> &str { (**self).timezone() }

    fn compare_key_values(&self, left: &Value, right: &Value, equality: NullEquality, scope: &AllocationScope) -> Result<Option<bool>> {
        (**self).compare_key_values(left, right, equality, scope)
    }
}

pub fn hash_values<'a>(values: impl IntoIterator<Item=&'a Value>) -> Result<u32> {
    values.into_iter().try_fold(0u32,|hash,value| Ok(combine_cell_hash(hash,rtdb_columnar::hash_value(value,0)?)))
}
/// Folds one cell's `hash_value` into a row hash, as `hash_values` does for each of a row's cells in turn.
pub fn combine_cell_hash(hash: u32,cell: i32) -> u32 {
    let cell = (cell as u32).wrapping_mul(0xcc9e_2d51).rotate_left(15).wrapping_mul(0x1b87_3593);
    (hash ^ cell).rotate_left(13).wrapping_mul(5).wrapping_add(0xe654_6b64)
}
