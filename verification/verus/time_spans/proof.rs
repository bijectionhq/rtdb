#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed_model;

extern crate self as rtdb_value;

#[path = "../../../rust/crates/typed-model/src/filter/instants.rs"]
pub mod instants;
pub mod filter { pub use crate::instants; }
#[path = "../../../rust/crates/value/src/valid_time.rs"]
pub mod valid_time;
pub mod model { pub use crate::valid_time::{self, ValidTime}; }

#[path = "../../../rust/crates/typed-model/src/instant/displaced.rs"]
mod displaced;
#[path = "../../../rust/crates/typed-engine/src/temporal_join/spans.rs"]
mod spans;

mod laws;

fn main() {}
