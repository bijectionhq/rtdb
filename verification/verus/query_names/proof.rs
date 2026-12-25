#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/filter/kind.rs"]
pub mod kind;
pub mod filter { pub use crate::kind; }

#[path = "../../../rust/crates/typed/src/query/names.rs"]
pub mod names;

fn main() {}
