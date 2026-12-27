//! The name of a table, and what follows from the name alone.
//!
//! `verification/verus/row_identity` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

/// The names of a table. Tables are ordered by schema, and within a schema by name (`crate::lawful_keys`).
#[allow(clippy::derived_hash_with_manual_eq, reason = "Equality and the hash both read the two names alone.")]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct TableRef {
    pub schema: String,
    pub table: String,
}

/// The table of the retry receipts. It has no index table.
pub const RECEIPTS_SCHEMA: &str = "rtdb";
pub const RECEIPTS_NAME: &str = "receipts";

pub const RETIRED_OWNED_SCHEMA_PREFIX: &str = "rtdb_owned_";

#[cfg(verus_keep_ghost)]
verus! {

/// `text` starts with the bytes of `head`.
pub open spec fn leads(head: Seq<u8>, text: Seq<u8>) -> bool { head.len() <= text.len() && text.take(head.len() as int) == head }

pub open spec fn is_receipts(table: TableRef) -> bool { table.schema@ == RECEIPTS_SCHEMA@ && table.table@ == RECEIPTS_NAME@ }

}

/// Only retry receipts survive an in-place restore beyond its cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == is_receipts(*table)))]
pub fn survives_restore(table: &TableRef) -> bool {
    table.schema.as_str() == RECEIPTS_SCHEMA && table.table.as_str() == RECEIPTS_NAME
}

#[allow(clippy::indexing_slicing, reason = "The loop reads below both lengths.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == leads(head@, text@)))]
fn is_led_by(text: &[u8], head: &[u8]) -> bool {
    if text.len() < head.len() { return false; }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= head@.len(), head@.len() <= text@.len(),
            forall|i: int| 0 <= i < at ==> text@[i] == #[trigger] head@[i],
        decreases head@.len() - at,
    ))]
    while at < head.len() {
        if text[at] != head[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(text@.take(head@.len() as int)[at as int] != head@[at as int]); }
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(text@.take(head@.len() as int) =~= head@); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TableRef {
    /// The schemas that belong to the database.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (schema@ == "rtdb"@ || schema@ == "store"@ || schema@ == "xt"@ || schema@ == "information_schema"@ || schema@ == "pg_catalog"@),
    ))]
    pub fn engine_schema(schema: &str) -> bool {
        schema == "rtdb" || schema == "store" || schema == "xt" || schema == "information_schema" || schema == "pg_catalog"
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == leads(encode_utf8(RETIRED_OWNED_SCHEMA_PREFIX@), encode_utf8(schema@)),
    ))]
    pub fn retired_owned_schema(schema: &str) -> bool { is_led_by(schema.as_bytes(), RETIRED_OWNED_SCHEMA_PREFIX.as_bytes()) }
}
