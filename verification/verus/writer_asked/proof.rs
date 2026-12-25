#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/error/key.rs"]
pub mod key;
pub mod error {
    pub use crate::key::Key;
}

#[path = "../../../rust/crates/writer/src/pipeline/writer/asked.rs"]
mod asked;

mod laws;

fn main() {}
