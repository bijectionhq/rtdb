#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
pub mod time_unit;

#[path = "../../../rust/crates/storage-encoding/src/logical/scalar_type.rs"]
pub mod scalar_type;

pub mod logical {
    pub use crate::{scalar_type::{IntervalUnit, ScalarType}, time_unit::TimeUnit};
}

#[path = "../../../rust/crates/storage-encoding/src/extension/extension_type.rs"]
pub mod extension_type;

pub mod extension { pub use crate::extension_type::ExtensionType; }

#[path = "../../../rust/crates/storage-encoding/src/decimal_storage.rs"]
pub mod decimal_storage;

#[path = "../../../rust/crates/ipc/src/decimal/patch.rs"]
mod decimal_patch;

#[path = "../../../rust/crates/format-keys/src/ordered_index_key/family.rs"]
mod family;
#[path = "../../../rust/crates/format-keys/src/ordered_index_key/declared.rs"]
mod declared;

#[path = "../../../rust/crates/storage-encoding/src/column_type.rs"]
pub mod column_type;

#[path = "../../../rust/crates/storage-encoding/src/logical/scalar_table.rs"]
mod scalar_table;

mod laws;

fn main() {}
