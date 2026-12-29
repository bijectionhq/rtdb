#![feature(proc_macro_hygiene)]

// Mounted sources name the crates that own the byte order and the comparison of ids.
extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_format;

pub mod id {
    #[derive(Clone, Copy)]
    pub struct Iid(pub [u8; 16]);
}

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/big_endian_128.rs"]
pub mod big_endian_128;

#[path = "../../../rust/crates/format/src/iid_native.rs"]
pub mod iid_native;
#[path = "../../../rust/crates/query-scan/src/page_range.rs"]
mod page_range;

fn main() {}
