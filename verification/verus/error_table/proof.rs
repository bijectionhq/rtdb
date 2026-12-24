#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
#[path = "../../../rust/crates/value/src/error/cure.rs"]
pub mod cure;
pub mod error {
    pub use crate::cure::{Remedy, Repeat};
    pub use crate::kind::*;
    pub use crate::outcome::OutcomeEffect;
}

#[path = "../../../rust/crates/wire/src/error_codec/table.rs"]
mod table;

mod laws;

fn main() {}
