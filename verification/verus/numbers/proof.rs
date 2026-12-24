#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/counter.rs"]
pub mod counter;
#[path = "../../../rust/crates/value/src/coord/line.rs"]
pub mod line;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/value/src/stretch.rs"]
pub mod stretch;

mod laws;

fn main() {}
