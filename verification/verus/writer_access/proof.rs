#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-services/src/protocol/verb/table.rs"]
mod table;
mod protocol { pub use crate::table::Verb; }
#[path = "../../../rust/crates/adapter-services/src/data/writer_step.rs"]
mod writer_step;
mod laws;

fn main() {}
