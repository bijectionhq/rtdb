#![feature(proc_macro_hygiene)]

extern crate self as rtdb_blob;

#[path = "../../../rust/crates/blob/src/object/gathering.rs"]
mod gathering;
pub use gathering::{Observed, ReadSince};

#[path = "../../../rust/crates/reclaim/src/ring_end.rs"]
mod ring_end;

mod laws;

fn main() {}
