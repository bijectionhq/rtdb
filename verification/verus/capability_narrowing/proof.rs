#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as rtdb_storage_encoding;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;

#[path = "../../../rust/crates/scalar/src/key_bounds.rs"]
pub mod key_bounds;
#[path = "../../../rust/crates/storage-encoding/src/key_range.rs"]
pub mod key_range;

#[path = "../../../rust/crates/trust/src/rights/set.rs"]
mod set;
mod rights { pub use crate::set::{Right, RightSet}; }
#[path = "../../../rust/crates/trust/src/access_step.rs"]
mod access_step;
#[path = "../../../rust/crates/trust/src/acl/coverage.rs"]
mod coverage;

mod laws;

fn main() {}
