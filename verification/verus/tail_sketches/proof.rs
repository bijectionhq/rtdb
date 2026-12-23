#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/coord/line.rs"]
mod line;

pub mod coord {
    pub use crate::line::Version;
}

#[path = "../../../rust/crates/fold-persisted/src/head/tail_sketches.rs"]
mod tail_sketches;

mod laws;

fn main() {}
