#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/live/coverage.rs"]
mod coverage;

#[path = "../../../rust/crates/fold-persisted/src/durable_roots/publication/stored.rs"]
mod stored;

#[path = "../primary_walk/page_statement.rs"]
mod page_statement;

mod laws;

fn main() {}
