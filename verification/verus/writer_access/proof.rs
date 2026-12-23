#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-server/src/protocol/verb/table.rs"]
mod table;
mod protocol { pub use crate::table::Verb; }
#[path = "../../../rust/crates/adapter-server/src/data/service/writer_step.rs"]
mod writer_step;
mod laws;

fn main() {}
