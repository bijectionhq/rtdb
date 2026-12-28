#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/fold-persisted/src/catalog/successors/patch_w47_step.rs"]
mod patch_w47_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/values/values_w47_step.rs"]
mod values_w47_step;

mod laws;

fn main() {}
