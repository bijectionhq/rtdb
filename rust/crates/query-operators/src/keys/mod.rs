use std::sync::Arc;

use {
    rtdb_budget::allocation::AllocationScope,
    rtdb_value::error::Result,
    rtdb_storage_encoding::value::Value,
};

use rtdb_columnar::BatchWork;

mod batch;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod equality;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod member_hash;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod number_word;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod purpose;
mod selection;

pub(crate) use batch::partition_hashes;

pub use equality::{KeyHash, equality_step::combine_cell_hash};
pub use purpose::KeyPurpose;
pub use selection::compact_group_key_columns;

pub use batch::{
    BatchKeyIndex, BloomKey, Key, KeyColumns, TypedKeys,
    direct_bloom_hashes, direct_key_equal, validate_distinct_types,
};
#[cfg(test)]
pub(crate) use batch::hash_failure;

/// How two key cells compare. Both take the equality of values from `rtdb_storage_encoding::order::OrderKey`,
/// and decide absent cells by the verified `rtdb_scalar::truth::absent_equality`.
pub use rtdb_scalar::truth::NullEquality;

pub trait KeyWork: BatchWork {
    fn timezone(&self) -> &str;

    /// Compares two decoded cells that no direct reader decides.
    fn compare_key_values(&self, left: &Value, right: &Value, equality: NullEquality, scope: &AllocationScope) -> Result<Option<bool>> {
        if purpose::groups_absent(equality) {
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
    values.into_iter().try_fold(0u32, |hash, value| Ok(combine_cell_hash(hash, rtdb_columnar::hash_value(value, 0)?)))
}
