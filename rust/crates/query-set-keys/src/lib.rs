mod equality;
mod join_storage;
mod scalar_key;

pub use equality::{combine_equality_hash, equality_cell_hash, equality_hash, has_uri, local_micros_equality_hash, rows_equal, uri_hashes_match};
pub use join_storage::{Candidates, HashIndex, combine_cell_hash, hash_values, partition_count};
pub use scalar_key::{ScalarColumn, ScalarKey, plain_key_metadata};

mod batch;

pub use batch::{
    BatchKeyIndex, BloomKey, JoinHash, Key, KeyColumns, TypedKeys, borrowed_key_value,
    direct_bloom_hashes, direct_key_equal, validate_distinct_types,
};

pub trait KeyWork: rtdb_query_columnar::BatchWork {
    fn timezone(&self) -> &str;
}

impl<T: KeyWork + Send> KeyWork for std::sync::Arc<T> {
    fn timezone(&self) -> &str { (**self).timezone() }
}
