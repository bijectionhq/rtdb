#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/fold-persisted/src/catalog/pages/series/series_w43_step.rs"]
mod series_w43_step;
#[path = "../../../rust/crates/typed-memory/src/memory/snapshot/snapshot_w43_step.rs"]
mod snapshot_w43_step;

mod laws;

fn main() {}
