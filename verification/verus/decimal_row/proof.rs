#![feature(proc_macro_hygiene)]

// The mounted sources name the crate that owns limbs and powers of ten.
extern crate self as rtdb_scalar;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/limbs.rs"]
pub mod limbs;

#[path = "../../../rust/crates/scalar/src/tens.rs"]
pub mod tens;

#[path = "../../../rust/crates/scalar/src/decimal_shape.rs"]
pub mod decimal_shape;

#[path = "../../../rust/crates/scalar/src/wide.rs"]
pub mod wide;

#[path = "../../../rust/crates/scalar/src/decimal_row.rs"]
pub mod decimal_row;

#[path = "../../../rust/crates/lang/src/decimal_bytes.rs"]
pub mod decimal_bytes;

#[path = "../../../rust/crates/lang/src/decimal_digits.rs"]
pub mod decimal_digits;

mod laws;

fn main() {}
