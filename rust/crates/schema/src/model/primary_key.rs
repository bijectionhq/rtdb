//! The typed primary key and its bounded storage representation.

use super::model_step::{self, MAX_KEY_BYTES};
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use {rtdb_storage_encoding::row_key::{one_row, row_key_spec}, vstd::prelude::*};

/// Ordered primary key. The first field determines the partition and the remaining
/// fields form a self-delimiting suffix within it.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct PrimaryKey {
    pub prefix: Vec<u8>,
    pub suffix: Vec<u8>,
}

/// Encode borrowed components without copying them into a temporary primary key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == row_key_spec(prefix@, suffix@),
))]
pub fn encode_row_key(prefix: &[u8], suffix: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::new();
    rtdb_storage_encoding::row_key::row_key_into(prefix, suffix, &mut bytes);
    bytes
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
impl PrimaryKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out@ == row_key_spec(self.prefix@, self.suffix@),
    ))]
    pub fn encoded(&self) -> Vec<u8> {
        encode_row_key(&self.prefix, &self.suffix)
    }

    /// Each prefix byte can escape to two bytes, followed by the two-byte terminator and the raw suffix.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(key) ==> {
                &&& bytes@ == row_key_spec(key.prefix@, key.suffix@)
                &&& bytes@.len() <= 3 * MAX_KEY_BYTES + 2
                &&& 0 < key.prefix@.len() <= MAX_KEY_BYTES
                &&& 0 < key.suffix@.len() <= MAX_KEY_BYTES
            },
            out is None && bytes@.len() <= 3 * MAX_KEY_BYTES + 2 ==>
                forall|p: Seq<u8>, s: Seq<u8>| 0 < p.len() <= MAX_KEY_BYTES && 0 < s.len() <= MAX_KEY_BYTES
                    ==> bytes@ != #[trigger] row_key_spec(p, s),
    ))]
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() > MAX_KEY_BYTES * 3 + 2 { return None; }
        let (prefix, suffix) = rtdb_storage_encoding::row_key::split_key(bytes)?;
        if !model_step::row_key_sizes_valid(suffix.len(), prefix.len()) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|p: Seq<u8>, s: Seq<u8>| 0 < p.len() <= MAX_KEY_BYTES && 0 < s.len() <= MAX_KEY_BYTES
                    implies bytes@ != #[trigger] row_key_spec(p, s) by {
                    if bytes@ == row_key_spec(p, s) { one_row(prefix@, suffix@, p, s); }
                }
            }
            return None;
        }
        let mut tail = Vec::with_capacity(suffix.len());
        tail.extend_from_slice(suffix);
        #[cfg(verus_keep_ghost)]
        proof! { assert(tail@ =~= suffix@); }
        Some(Self { prefix, suffix: tail })
    }
}
