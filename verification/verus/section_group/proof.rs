#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/index/section_status.rs"]
pub mod section_status;
pub mod index { pub use crate::section_status; }
#[path = "../../../rust/crates/fold-persisted/src/live/section_mark.rs"]
mod section_mark;

mod laws;

fn main() {}
