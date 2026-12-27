#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
#[path = "../../../rust/crates/value/src/error/public.rs"]
pub mod public;
pub mod error {
    pub use crate::public;
    pub use crate::kind::*;
}

#[path = "../../../rust/crates/writer/src/pipeline/writer/recovery/lasting.rs"]
mod lasting;

mod laws;

fn main() {}
