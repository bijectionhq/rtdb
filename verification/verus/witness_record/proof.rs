#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/dr-recovery/src/family_head/recovery/witness/record_step.rs"]
mod record_step;
#[path = "../../../rust/crates/scalar/src/ordered_hex/fixed.rs"]
pub mod fixed;
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
pub mod ordered_hex { pub use crate::fixed; }
#[path = "../../../rust/crates/domain/src/witness_key/key.rs"]
mod key;

mod laws;

fn main() {}
