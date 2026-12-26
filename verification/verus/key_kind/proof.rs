#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/query-operators/src/flat_keys/binding.rs"]
pub mod binding;

#[path = "../../../rust/crates/value/src/logical/time_unit.rs"]
pub mod time_unit;

#[path = "../../../rust/crates/value/src/logical/scalar_type.rs"]
pub mod scalar_type;

pub mod logical {
    pub use crate::{scalar_type::{IntervalUnit, ScalarType}, time_unit::TimeUnit};
}

#[path = "../../../rust/crates/value/src/extension/extension_type.rs"]
pub mod extension_type;

pub mod extension { pub use crate::extension_type::ExtensionType; }

#[path = "../../../rust/crates/value/src/decimal_storage.rs"]
pub mod decimal_storage;

#[path = "../../../rust/crates/value/src/column_type.rs"]
pub mod column_type;

#[path = "../../../rust/crates/value/src/scalar_table.rs"]
pub mod scalar_table;

#[path = "../../../rust/crates/query-operators/src/key_kind.rs"]
pub mod key_kind;

mod laws;

#[path = "../../../rust/crates/query-operators/src/sort/kind.rs"]
mod sort_kind;

fn main() {}
