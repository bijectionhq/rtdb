#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/plan/src/equal_columns.rs"]
pub mod equal_columns;

#[path = "../../../rust/crates/plan/src/implied_constants.rs"]
pub mod implied_constants;

mod laws;

fn main() {}
