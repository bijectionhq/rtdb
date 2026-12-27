#![feature(proc_macro_hygiene)]

// The mounted sources name the crate that owns limbs and powers of ten.
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/limbs.rs"]
pub mod limbs;

#[path = "../../../rust/crates/scalar/src/tens.rs"]
pub mod tens;

#[path = "../../../rust/crates/typed/src/maintained/counts.rs"]
pub mod counts;

#[path = "../../../rust/crates/typed/src/maintained/signed384.rs"]
mod signed384;

#[path = "../../../rust/crates/typed/src/maintained/publication.rs"]
pub mod publication;

fn main() {}
