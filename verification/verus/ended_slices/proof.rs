#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/index/src/derive/coverage.rs"]
pub mod coverage;

#[path = "../../../rust/crates/index/src/derive/ended.rs"]
pub mod ended;

mod laws;

fn main() {}
