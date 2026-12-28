#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
pub mod time_unit;
#[path = "../../../rust/crates/storage-encoding/src/logical/scalar_type.rs"]
pub mod scalar_type;
pub mod logical {
    pub use crate::{scalar_type::ScalarType, time_unit::TimeUnit};
}

#[path = "../../../rust/crates/plan/src/binary_op.rs"]
pub mod binary_op;
#[path = "../../../rust/crates/plan/src/tests_beneath.rs"]
pub mod tests_beneath;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

mod laws;

fn main() {}
