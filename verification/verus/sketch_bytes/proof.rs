#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/format/src/field.rs"]
mod field;

#[path = "../../../rust/crates/format/src/hll/register_step.rs"]
mod register_step;

#[path = "../../../rust/crates/format/src/hll/registers.rs"]
mod registers;

mod laws;

fn main() {}
