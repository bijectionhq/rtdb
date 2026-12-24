#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;

#[path = "../../../rust/crates/wire/src/told/field.rs"]
mod field;
#[path = "../../../rust/crates/wire/src/told/cut.rs"]
mod cut;
#[path = "../../../rust/crates/wire/src/told/holds.rs"]
mod holds;
#[path = "../../../rust/crates/wire/src/told/unit.rs"]
mod unit;

mod laws;

fn main() {}
