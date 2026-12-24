#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/cut_selection.rs"]
pub mod cut_selection;

#[path = "../../../rust/crates/fold-core/src/ancestry.rs"]
mod ancestry;

mod laws;

fn main() {}
