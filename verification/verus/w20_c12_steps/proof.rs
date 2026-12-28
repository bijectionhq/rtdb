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

#[path = "../../../rust/crates/fold-persisted/src/typed_columns/visibility.rs"]
mod typed_columns_step;
#[path = "../../../rust/crates/fold-persisted/src/history/definitions/line.rs"]
mod line;

#[path = "../../../rust/crates/tx/src/transact/candidate/tally_step.rs"]
mod tally_step;
#[path = "../../../rust/crates/schema-vocab/src/system_column_step.rs"]
mod system_column_step;
#[path = "../../../rust/crates/typed-engine/src/operators/maintained/ranked_answer/layout_step.rs"]
mod layout_step;
#[path = "../../../rust/crates/geometry/src/standardize_step.rs"]
mod standardize_step;
#[path = "../../../rust/crates/maintenance/src/jobs/renewal_step.rs"]
mod renewal_step;

mod laws;

fn main() {}
