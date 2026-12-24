#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;

#[path = "../../../rust/crates/value/src/needed/rule.rs"]
pub mod needed;
#[path = "../../../rust/crates/wire/src/told/cut.rs"]
mod cut;
#[path = "../../../rust/crates/wire/src/told/holds.rs"]
mod holds;
#[path = "../../../rust/crates/wire/src/told/reach.rs"]
mod reach;
#[path = "../../../rust/crates/wire/src/told/unit.rs"]
mod unit;
#[path = "../../../rust/crates/typed/src/fence/issued.rs"]
mod issued;

mod laws;

fn main() {}
