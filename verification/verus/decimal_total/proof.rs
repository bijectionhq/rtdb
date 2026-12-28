#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/limbs.rs"]
pub mod limbs;
#[path = "../../../rust/crates/scalar/src/tens.rs"]
pub mod tens;
#[path = "../../../rust/crates/storage-encoding/src/exact_sum/decimal_words.rs"]
pub mod decimal_words;

#[path = "../../../rust/crates/storage-encoding/src/exact_sum/state.rs"]
pub mod state;

#[path = "../../../rust/crates/storage-encoding/src/exact_sum/coefficients.rs"]
pub mod coefficients;

mod laws;

fn main() {}
