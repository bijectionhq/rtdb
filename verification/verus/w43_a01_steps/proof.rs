#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/persisted/timeseries_store/revisions_w43_step.rs"]
mod revisions_w43_step;
#[path = "../../../rust/crates/typed-memory/src/memory/purge_w43_step.rs"]
mod purge_w43_step;
#[path = "../../../rust/crates/fold-persisted/src/catalog/pages/section_sizes_w43_step.rs"]
mod section_sizes_w43_step;

mod laws;

fn main() {}
