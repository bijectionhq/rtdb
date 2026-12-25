#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/filter/instants.rs"]
pub mod instants;
pub mod filter { pub use crate::instants; }
#[path = "../../../rust/crates/typed/src/model/valid_time.rs"]
pub mod valid_time;
pub mod model { pub use crate::valid_time::{self, ValidTime}; }

#[path = "../../../rust/crates/typed/src/instant/displaced.rs"]
mod displaced;
#[path = "../../../rust/crates/typed/src/temporal_join/spans.rs"]
mod spans;

mod laws;

fn main() {}
