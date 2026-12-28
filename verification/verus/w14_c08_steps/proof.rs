#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/geometry/src/geodesy/geodesy_step.rs"]
mod geodesy_step;
#[path = "../../../rust/crates/unit-store/src/decoded_cache/decoded_cache_step.rs"]
mod decoded_cache_step;
#[path = "../../../rust/crates/tx/src/transact/outcome/outcome_step.rs"]
mod outcome_step;
#[path = "../../../rust/crates/maintenance/src/merge/layout/layout_step.rs"]
mod layout_step;
#[path = "../../../rust/crates/sql-indexes/src/spatial/spatial_step.rs"]
mod spatial_step;

mod laws;

fn main() {}
