#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;

pub mod coord {
    pub use crate::line::Version;
}

#[path = "../../../rust/crates/fold-persisted/src/head/tail_sketches.rs"]
mod tail_sketches;

mod laws;

fn main() {}
