#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/persisted/section_read/section_step.rs"]
mod section_step;
#[path = "../../../rust/crates/fold-persisted/src/live/transaction/transaction_step.rs"]
mod transaction_step;
#[path = "../../../rust/crates/fold-persisted/src/history/snapshots_step.rs"]
mod snapshots_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog_image/pages/tables_step.rs"]
mod tables_step;
#[path = "../../../rust/crates/index/src/projection_step.rs"]
mod projection_step;
#[path = "../../../rust/crates/index/src/router_step.rs"]
mod router_step;
#[path = "../../../rust/crates/storage-encoding/src/numeric_list_step.rs"]
mod numeric_list_step;
#[path = "../../../rust/crates/columnar/src/cell_step.rs"]
mod cell_step;
#[path = "../../../rust/crates/format/src/parquet/read_step.rs"]
mod read_step;

mod laws;

fn main() {}
