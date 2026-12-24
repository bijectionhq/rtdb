#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/ending.rs"]
pub mod ending;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
pub mod error {
    pub use crate::kind::*;
}

#[path = "../../../rust/crates/value/src/error/reading.rs"]
mod reading;

mod laws;

fn main() {}
