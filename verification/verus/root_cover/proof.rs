#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/live/coverage.rs"]
mod coverage;

#[path = "../../../rust/crates/fold-persisted/src/durable_roots/publication/stored.rs"]
mod stored;

mod laws;

fn main() {}
