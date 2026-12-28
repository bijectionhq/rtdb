#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/fold-persisted/src/live/state/table_step.rs"]
mod table_step;
#[path = "../../../rust/crates/fold-persisted/src/history/history_step.rs"]
mod history_step;
#[path = "../../../rust/crates/ipc/src/write_step.rs"]
mod write_step;
#[path = "../../../rust/crates/format/src/timeseries/series_step.rs"]
mod series_step;
#[path = "../../../rust/crates/columnar/src/funded_step.rs"]
mod funded_step;
#[path = "../../../rust/crates/blob/src/spaces_step.rs"]
mod spaces_step;
#[path = "../../../rust/crates/storage-encoding/src/list_value_step.rs"]
mod list_value_step;

mod laws;

fn main() {}
