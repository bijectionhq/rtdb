#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/read/src/filter/kind.rs"]
pub mod kind;
pub mod filter { pub use crate::kind; }

#[path = "../../../rust/crates/read/src/query/names.rs"]
pub mod names;

fn main() {}
