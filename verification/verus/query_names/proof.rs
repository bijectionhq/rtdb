#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/filter/kind.rs"]
pub mod kind;
pub mod filter { pub use crate::kind; }

#[path = "../../../rust/crates/typed-model/src/query/names.rs"]
pub mod names;

fn main() {}
