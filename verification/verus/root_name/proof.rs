#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/decimal20.rs"]
pub mod decimal20;
#[path = "../../../rust/crates/scalar/src/ordered_hex/fixed.rs"]
pub mod fixed;
pub mod ordered_hex { pub use crate::fixed; }

#[path = "../../../rust/crates/unit-store/src/passthrough/root_name.rs"]
mod root_name;

mod laws;

fn main() {}
