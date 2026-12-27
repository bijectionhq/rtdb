#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/value/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/value/src/coord/cut.rs"]
mod cut;
pub mod coord { pub use crate::{cut::DatabaseId, line::Version}; }
pub mod hash { pub type Digest = [u8; 32]; }

#[path = "../../../rust/crates/typed-model/src/erase/binding/unit.rs"]
pub mod unit;
#[path = "../../../rust/crates/typed-model/src/erase/binding/probe.rs"]
pub mod probe;

mod laws;

fn main() {}
