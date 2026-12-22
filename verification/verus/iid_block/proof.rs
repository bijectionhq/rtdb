#![feature(proc_macro_hygiene)]

// Mounted sources name the crate that owns the byte order.
extern crate self as rtdb_value;

pub mod id {
    pub struct Iid(pub [u8; 16]);
}

#[path = "../../../rust/crates/value/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/value/src/lex_native.rs"]
pub mod lex_native;

#[path = "../../../rust/crates/format/src/iid_block.rs"]
pub mod iid_block;

mod laws;

fn main() {}
