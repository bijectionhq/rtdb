#![feature(proc_macro_hygiene)]

extern crate self as rtdb_index;
extern crate self as rtdb_typed;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/typed/src/submit/branch.rs"]
mod branch;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;

pub mod messages;
pub use messages::{changes, filter, id, logical, model, total};
pub mod submit {
    pub use crate::branch::Branch;
    pub use crate::messages::submit::*;
}
pub mod family { pub use crate::messages::proto; }

#[path = "../../../rust/crates/tx/src/family/words.rs"]
mod words;

mod laws;

fn main() {}
