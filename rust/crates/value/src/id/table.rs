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

/// The table of the copies under a retention hold.
pub const RETENTION_HOLD_SCHEMA: &str = "rtdb";
pub const RETENTION_HOLD_NAME: &str = "held";

pub const RETIRED_OWNED_SCHEMA_PREFIX: &str = "rtdb_owned_";

#[cfg(verus_keep_ghost)]
verus! {

/// `text` starts with the bytes of `head`.
pub open spec fn leads(head: Seq<u8>, text: Seq<u8>) -> bool { head.len() <= text.len() && text.take(head.len() as int) == head }

/// `name` is `base`, or an index table of it: `base`, a dollar sign and the name of the index.
pub open spec fn based_on(name: Seq<u8>, base: Seq<u8>) -> bool {
    name == base || exists|index: Seq<u8>| name == #[trigger] (base + seq![36u8] + index)
}

pub open spec fn is_receipts(table: TableRef) -> bool { table.schema@ == RECEIPTS_SCHEMA@ && table.table@ == RECEIPTS_NAME@ }

pub open spec fn holds_copies(table: TableRef) -> bool {
    table.schema@ == RETENTION_HOLD_SCHEMA@ && based_on(encode_utf8(table.table@), encode_utf8(RETENTION_HOLD_NAME@))
}

}

/// Whether an in-place restore leaves the rows of `table` as they are, those written after its cut too. This is the one
/// list of such tables, for reads, merges, rebuilt roots, the census and the embedded host:
/// - the receipts: a row is the evidence that its key was used;
/// - the copies under a retention hold, with their index tables: the erase that made a copy stays applied across the
///   restore, so the copy is the only image left of its source. A released copy was erased, and its erase stays too.
///   Copies whose erase never closed are no such image. The next writer removes them, after a restore too.
///
/// The cut of a fork still limits them, since the child starts with what its parent held there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (is_receipts(*table) || holds_copies(*table))))]
pub fn survives_restore(table: &TableRef) -> bool {
    (table.schema.as_str() == RECEIPTS_SCHEMA && table.table.as_str() == RECEIPTS_NAME) || table.stores_retention_holds()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (schema@ == RETENTION_HOLD_SCHEMA@ && table@ == RETENTION_HOLD_NAME@)))]
pub fn matches_retention_hold_table(schema: &str, table: &str) -> bool { schema == RETENTION_HOLD_SCHEMA && table == RETENTION_HOLD_NAME }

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

/// Whether `name` is `base` or one of its index tables.
#[allow(clippy::indexing_slicing, reason = "The name is longer than its base there.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == based_on(name@, base@)))]
fn is_based_on(name: &[u8], base: &[u8]) -> bool {
    let out = is_led_by(name, base) && (name.len() == base.len() || name[base.len()] == b'$');
    #[cfg(verus_keep_ghost)]
    proof! {
        let n = base@.len() as int;
        if out {
            if name@.len() == n {
                assert(name@ =~= name@.take(n));
            } else {
                assert(name@ =~= base@ + seq![36u8] + name@.skip(n + 1));
            }
        }
        if name@ == base@ { assert(name@.take(n) =~= base@); }
        assert forall|index: Seq<u8>| name@ == #[trigger] (base@ + seq![36u8] + index) implies out by {
            assert(name@.take(n) =~= base@);
            assert(name@[n] == 36u8);
        }
    }
    out
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TableRef {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.schema@ == RETENTION_HOLD_SCHEMA@ && self.table@ == RETENTION_HOLD_NAME@),
    ))]
    pub fn is_retention_hold(&self) -> bool { matches_retention_hold_table(self.schema.as_str(), self.table.as_str()) }

    /// Whether this is the table of the held copies or one of its index tables.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == holds_copies(*self)))]
    pub fn stores_retention_holds(&self) -> bool {
        self.schema.as_str() == RETENTION_HOLD_SCHEMA && is_based_on(self.table.as_str().as_bytes(), RETENTION_HOLD_NAME.as_bytes())
    }

    /// The schemas that belong to the database. `rtdb` also has the typed tables that it keeps for its callers' rows, such as
    /// the held copies.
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
