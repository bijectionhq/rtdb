#![feature(proc_macro_hygiene)]

// Mounted sources name the crate that owns the integer codec.
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/fold-persisted/src/durable_roots/object_frame.rs"]
mod object_frame;
#[path = "../../../rust/crates/fold-persisted/src/durable_roots/root_layout.rs"]
mod root_layout;
mod laws;

fn main() {}
