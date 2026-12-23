#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/census/overwrite.rs"]
mod overwrite;

#[path = "../../../rust/crates/fold-persisted/src/census/restated.rs"]
mod restated;

mod laws;

fn main() {}
