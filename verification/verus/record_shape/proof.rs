#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx/src/transact/record_shape.rs"]
mod record_shape;
#[path = "../../../rust/crates/tx-derive/src/erased_units/posting.rs"]
mod posting;

mod laws;

fn main() {}
