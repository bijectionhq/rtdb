//! The names that a typed table may have.
//!
//! `verification/verus/table_names` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use super::declared_name::declared;
use super::declared_name::is_declared;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};

/// The longest table, column or index name, in bytes.
pub const MAX_NAME_BYTES: usize = 63;

/// The schema of the tables of guests.
pub const GUESTS: &str = "app";
/// The schema of the records of the kernel.
pub const KERNEL: &str = "sys";

/// Whether `schema.name` names a typed table. No other table passes for one, so none is read or written as one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((schema@ == GUESTS@ || schema@ == KERNEL@) && declared(encode_utf8(name@), MAX_NAME_BYTES)),
))]
pub fn typed_table(schema: &str, name: &str) -> bool {
    (schema == GUESTS || schema == KERNEL) && is_declared(name.as_bytes(), MAX_NAME_BYTES)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_typed_table_has_one_of_two_schemas_and_a_declared_name() {
        for schema in crate::model::SCHEMAS { assert!(typed_table(schema, "notes")); }
        for (schema, name) in [("public", "notes"), ("", "notes"), ("App", "notes"), ("app", ""), ("app", "_notes"), ("sys", "no.tes")] {
            assert!(!typed_table(schema, name), "{schema}.{name}");
        }
    }
}
