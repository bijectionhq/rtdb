#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/live/install.rs"]
mod install;

#[path = "../../../rust/crates/fold-persisted/src/live/relation.rs"]
mod relation;

mod laws;

fn main() {}
