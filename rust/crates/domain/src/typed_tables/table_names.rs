//! The names that a typed table may have.
//!
//! Any schema with a declared name holds typed tables, whatever its caller calls it. Two kinds of schema do not: those that
//! the engine keeps to itself, and `public`, where SQL keeps the tables that have no typed definition. The engine's own
//! typed tables are in `rtdb`, and no other name there passes.
//!
//! `verification/verus/table_names` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use super::declared_name::declared;
use super::declared_name::is_declared;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

/// The longest schema, table, column or index name, in bytes.
pub const MAX_NAME_BYTES: usize = 63;

/// The schema of the tables that the database writes for itself.
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub const OWN: &str = "rtdb";

/// The suffix of the index table that holds the `units` entries of a typed table.
pub const UNITS_SUFFIX: &str = "units";

#[cfg(verus_keep_ghost)]
verus! {

/// The schemas without typed tables: SQL keeps its untyped tables in the first, and the others belong to the engine.
pub open spec fn untyped_schema(schema: Seq<char>) -> bool {
    schema == "public"@ || schema == "store"@ || schema == "xt"@ || schema == "information_schema"@ || schema == "pg_catalog"@
}

/// The typed tables of [`OWN`]: the ledgers of the bounds.
pub open spec fn own_table(name: Seq<char>) -> bool {
    name == "bounds"@ || name == "bound_blocks"@
        || name == "bound_times"@ || name == "bound_ends"@ || name == "bound_seeds"@
}

pub open spec fn application_schema(schema: Seq<char>) -> bool {
    schema != OWN@ && !untyped_schema(schema) && declared(encode_utf8(schema), MAX_NAME_BYTES)
}

pub open spec fn admits_table(schema: Seq<char>, name: Seq<char>) -> bool {
    (application_schema(schema) || (schema == OWN@ && own_table(name))) && declared(encode_utf8(name), MAX_NAME_BYTES)
}

}

/// Whether the typed tables of an application may be in `schema`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == application_schema(schema@)))]
pub fn is_application_schema(schema: &str) -> bool {
    schema != OWN
        && !(schema == "public" || schema == "store" || schema == "xt" || schema == "information_schema" || schema == "pg_catalog")
        && is_declared(schema.as_bytes(), MAX_NAME_BYTES)
}

/// Whether `name` is a typed table of [`OWN`].
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == own_table(name@)))]
pub fn is_own_table(name: &str) -> bool {
    name == "bounds" || name == "bound_blocks"
        || name == "bound_times" || name == "bound_ends" || name == "bound_seeds"
}

/// The stem before the first `$` names a registry or one of the engine's typed tables.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (encode_utf8(stem@).len() > 0 && encode_utf8(stem@)[0] == 95) || own_table(stem@),
))]
#[allow(clippy::indexing_slicing, reason = "The first byte is read only for a nonempty stem.")]
pub(super) fn is_typed_storage(stem: &str) -> bool {
    let bytes = stem.as_bytes();
    (!bytes.is_empty() && bytes[0] == b'_') || is_own_table(stem)
}

/// A bare table called `units` has no suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (suffix matches Some(text) && text@ == "units"@),
))]
pub(super) fn is_units_suffix(suffix: Option<&str>) -> bool {
    match suffix {
        Some(text) => text == UNITS_SUFFIX,
        None => false,
    }
}

/// Whether `schema.name` names a typed table. No other table passes for one, so none is read or written as one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admits_table(schema@, name@)))]
pub fn typed_table(schema: &str, name: &str) -> bool {
    (is_application_schema(schema) || (schema == OWN && is_own_table(name))) && is_declared(name.as_bytes(), MAX_NAME_BYTES)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_typed_table_has_a_declared_name_in_a_schema_of_its_application() {
        for schema in ["app", "sys", "crm", "tenant_7"] { assert!(typed_table(schema, "notes"), "{schema}"); }
        for (schema, name) in [
            ("public", "notes"), ("", "notes"), ("App", "notes"), ("_app", "notes"), ("a-b", "notes"), ("store", "notes"), ("xt", "notes"),
            ("information_schema", "notes"), ("pg_catalog", "notes"), ("app", ""), ("app", "_notes"), ("sys", "no.tes"),
        ] {
            assert!(!typed_table(schema, name), "{schema}.{name}");
        }
        assert!(!typed_table(&"a".repeat(MAX_NAME_BYTES + 1), "notes"));
    }

    #[test]
    fn only_the_engine_s_own_typed_tables_are_in_its_schema() {
        for name in ["bounds", "bound_blocks", "bound_times", "bound_ends", "bound_seeds"] {
            assert!(typed_table(OWN, name), "{name}");
        }
        for name in ["receipts", "batches", "_tables", "held", "held$units", "notes"] { assert!(!typed_table(OWN, name), "{name}"); }
    }
}
