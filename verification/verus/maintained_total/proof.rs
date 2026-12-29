#![feature(proc_macro_hygiene)]

// The mounted sources name the crate that owns limbs and powers of ten.
extern crate self as rtdb_value;
extern crate self as rtdb_read;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/limbs.rs"]
pub mod limbs;

#[path = "../../../rust/crates/scalar/src/tens.rs"]
pub mod tens;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;

#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
pub mod scalar_order;

#[path = "../../../rust/crates/scalar/src/sum_total.rs"]
pub mod sum_total;

#[path = "../../../rust/crates/read/src/query/group_total/counts.rs"]
pub mod counts;

#[path = "../../../rust/crates/storage-encoding/src/exact_sum.rs"]
pub mod exact_sum;

fn main() {}
