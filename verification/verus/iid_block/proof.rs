#![feature(proc_macro_hygiene)]

// Mounted sources name the crate that owns the byte order.
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

pub mod id {
    pub struct Iid(pub [u8; 16]);
}

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/scalar/src/big_endian_128.rs"]
pub mod big_endian_128;

#[path = "../../../rust/crates/format/src/iid_native.rs"]
mod iid_native;

#[path = "../../../rust/crates/format/src/iid_block.rs"]
pub mod iid_block;

mod laws;

#[path = "../../../rust/crates/storage-encoding/src/algebra/cut.rs"]
pub mod algebra_cut;
pub mod algebra { pub use crate::algebra_cut as cut; }

fn main() {}
