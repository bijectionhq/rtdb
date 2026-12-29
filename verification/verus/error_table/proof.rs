#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
#[path = "../../../rust/crates/value/src/error/cure.rs"]
pub mod cure;
#[path = "../../../rust/crates/value/src/error/public.rs"]
pub mod public;
pub mod error {
    pub use crate::public;
    pub use crate::cure::{Remedy, Repeat};
    pub use crate::kind::*;
    pub use crate::outcome::OutcomeEffect;
}

#[path = "../../../rust/crates/wire/src/error_codec/table.rs"]
mod table;
#[path = "../../../rust/crates/adapter-api/src/status/refusal_step.rs"]
mod refusal_step;

mod laws;

fn main() {}
