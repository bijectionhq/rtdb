#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/plan/src/tests_beneath.rs"]
pub mod tests_beneath;

#[path = "../../../rust/crates/value/src/truth.rs"]
pub mod truth;

mod laws;

fn main() {}
