#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query/src/external/external_step.rs"]
mod external_step;
#[path = "../../../rust/crates/query/src/context/snapshot/snapshot_w39_step.rs"]
mod snapshot_w39_step;
#[path = "../../../rust/crates/adapter-api/src/typed/series/series_step.rs"]
mod series_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/timeseries_store_w39_step.rs"]
mod timeseries_store_w39_step;
#[path = "../../../rust/crates/adapter-api/src/typed/read_admission/read_admission_w40_step.rs"]
mod read_admission_w40_step;

mod laws;

fn main() {}
