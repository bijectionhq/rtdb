#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/wire/src/fields_rule.rs"]
pub mod fields_rule;

#[path = "../../../rust/crates/wire/src/admission_rule.rs"]
pub mod admission_rule;

#[path = "../../../rust/crates/wire/src/pool_rule.rs"]
pub mod pool_rule;

mod laws;

fn main() {}
