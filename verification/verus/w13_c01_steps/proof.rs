#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/flight-sql/src/execute_step.rs"]
mod execute_step;
#[path = "../../../rust/crates/resolve/src/resolver/mutation_encoding_step.rs"]
mod mutation_encoding_step;
#[path = "../../../rust/crates/unit-store/src/birth_records_step.rs"]
mod birth_records_step;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
pub mod time_unit;
#[path = "../../../rust/crates/storage-encoding/src/logical/scalar_type.rs"]
pub mod scalar_type;
pub mod logical {
    pub use crate::{scalar_type::ScalarType, time_unit::TimeUnit};
}

#[path = "../../../rust/crates/plan/src/binary_op.rs"]
mod binary_op;
#[path = "../../../rust/crates/plan/src/join_evidence.rs"]
mod join_evidence;
#[path = "../../../rust/crates/plan/src/optimize_step.rs"]
mod optimize_step;
#[path = "../../../rust/crates/reclaim-ledger/src/seal_archive_step.rs"]
mod seal_archive_step;

mod laws;

fn main() {}
