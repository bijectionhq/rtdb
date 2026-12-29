//! What stands before the sealed bytes of a portable record.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

/// The tag is the version of the form.
#[derive(CanonicalCodec)]
#[codec(tag = 1)]
pub struct SealedHeader {
    /// The key that sealed the record.
    pub key_id: u32,
}

#[cfg(verus_keep_ghost)]
vstd::prelude::verus! {
    #[allow(dead_code)]
    spec fn _import_pair_specs(p: rtdb_value::codec::Pair<u32, u32>, rest: vstd::prelude::Seq<u8>) -> (bool, vstd::prelude::Seq<u8>) {
        (p.__fits(), p.__ahead(rest))
    }
}
