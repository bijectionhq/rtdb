#![feature(proc_macro_hygiene)]

extern crate self as rtdb_columnar;
extern crate self as rtdb_value;
#[path = "../../../rust/crates/columnar/src/column_type.rs"]
pub mod column_type;
#[path = "../../../rust/crates/value/src/sequence.rs"]
pub mod sequence;

#[path = "../../../rust/crates/format/src/batch/legs.rs"]
pub mod legs;
#[path = "../../../rust/crates/format/src/batch/page_rules.rs"]
pub mod page_rules;

mod laws;

fn main() {}
