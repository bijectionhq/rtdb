#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord { pub use crate::{cut::Cut, database::{DatabaseId, Version}}; }
#[path = "../../../rust/crates/storage-encoding/src/index_key/ordered.rs"]
pub mod ordered;
#[path = "../../../rust/crates/storage-encoding/src/index_key/component.rs"]
pub mod component;
pub mod index_key {
    pub use crate::component::{component_is_its_form, component_of, component_read_back, split_ordered_component};
    pub use crate::ordered::{ordered_bytes, ordered_spec};
}

#[path = "../../../rust/crates/storage-encoding/src/row_key/key.rs"]
pub mod row_key;

#[path = "../../../rust/crates/read/src/query/binding.rs"]
mod binding;

fn main() {}
