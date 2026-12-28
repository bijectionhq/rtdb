#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
mod truth;
#[path = "../../../rust/crates/scalar/src/extremum.rs"]
mod extremum;
#[path = "../../../rust/crates/storage-encoding/src/order/zeros.rs"]
mod zeros;

mod laws;

fn main() {}
