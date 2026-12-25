#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/query/join_mode.rs"]
pub mod join_mode;
pub mod query { pub use crate::join_mode; }
#[path = "../../../rust/crates/typed/src/maintained/counts.rs"]
pub mod counts;
#[path = "../../../rust/crates/typed/src/maintained/join_change.rs"]
pub mod join_change;

mod laws;

fn main() {}
