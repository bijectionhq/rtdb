//! The name of an index section.
//!
//! `verification/verus/answer_footprint` mounts this file. The order of the names is in `key_order`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::id::TableRef;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which head section and which segment sections hold an index's entries: the table, the projection's identity
/// (`Projection::identity`) and the generation of the table the entries were
/// derived under, so a table dropped and defined anew starts with no entry.
#[allow(clippy::derived_hash_with_manual_eq, reason = "Equality and the hash both read the names alone.")]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Debug, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct SectionKey {
    pub table: TableRef,
    pub identity: [u8; 32],
    pub generation: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
impl SectionKey {
    /// All that the key names.
    pub open spec fn names(self) -> (Seq<char>, Seq<char>, Seq<u8>, u64) {
        (self.table.schema@, self.table.table@, self.identity@, self.generation)
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SectionKey {
    /// Whether both name one section.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.names() == other.names())))]
    pub fn same(&self, other: &Self) -> bool {
        let identity = self.identity == other.identity;
        #[cfg(verus_keep_ghost)]
        proof! { if identity { assert(self.identity@ =~= other.identity@); } }
        identity && self.generation == other.generation
            && self.table.schema.as_str() == other.table.schema.as_str()
            && self.table.table.as_str() == other.table.table.as_str()
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Clone for SectionKey {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == *self))]
    fn clone(&self) -> Self {
        Self {
            table: TableRef { schema: self.table.schema.clone(), table: self.table.table.clone() },
            identity: self.identity, generation: self.generation,
        }
    }
}
