#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;
#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
pub mod scalar_order;
#[path = "../../../rust/crates/scalar/src/decimal_order.rs"]
pub mod decimal_order;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/storage-encoding/src/index_key/ordered.rs"]
mod ordered;
#[path = "../../../rust/crates/storage-encoding/src/index_key/field.rs"]
mod field;
#[path = "../../../rust/crates/storage-encoding/src/index_key/component.rs"]
mod component;
#[path = "../../../rust/crates/storage-encoding/src/index_key/value.rs"]
mod value;
#[path = "../../../rust/crates/storage-encoding/src/index_key/fields.rs"]
mod fields;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/scalar/src/ordered_hex/fixed.rs"]
pub mod fixed;
pub mod ordered_hex {
    pub use crate::fixed;
}
pub mod index_key {
    pub use crate::{field::Scalar, fields::WideField, value::OrderedField};
}
#[path = "../../../rust/crates/format-keys/src/ordered_index_key/family.rs"]
mod family;
#[path = "../../../rust/crates/format-keys/src/ordered_index_key_step.rs"]
pub mod step;
#[path = "../../../rust/crates/format-keys/src/ordered_atom_step.rs"]
mod ordered_atom_step;
#[path = "../../../rust/crates/query-scan/src/scan_parts_step.rs"]
mod scan_parts_step;
#[path = "../../../rust/crates/host-config/src/resources_step.rs"]
mod resources_step;
#[path = "../../../rust/crates/resolve/src/lower/dml_step.rs"]
mod dml_step;
#[path = "../../../rust/crates/host/src/runtime_step.rs"]
mod runtime_step;
#[path = "../../../rust/crates/lang/src/pg_catalog_step.rs"]
mod pg_catalog_step;

mod laws;

#[path = "../../../rust/crates/storage-encoding/src/signed_word.rs"]
mod signed_word;

fn main() {}
