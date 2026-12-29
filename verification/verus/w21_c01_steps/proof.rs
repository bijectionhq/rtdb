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

#[path = "../../../rust/crates/format/src/columns_step.rs"]
mod columns_step;
#[path = "../../../rust/crates/tx/src/index_settlement_step.rs"]
mod index_settlement_step;
#[path = "../../../rust/crates/log/src/adapter_step.rs"]
mod adapter_step;
#[path = "../../../rust/crates/writer/src/pipeline/park_step.rs"]
mod park_step;
#[path = "../../../rust/crates/writer/src/record_protection_step.rs"]
mod record_protection_step;

mod laws;

fn main() {}
