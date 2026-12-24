#![feature(proc_macro_hygiene)]

// Mounted sources name the crate that owns the byte order.
extern crate self as rtdb_value;

pub mod id {
    pub struct Iid(pub [u8; 16]);
}

#[path = "../../../rust/crates/value/src/lex.rs"]
pub mod lex;

#[path = "../../../rust/crates/format/src/iid_native.rs"]
mod iid_native;

#[path = "../../../rust/crates/format/src/field.rs"]
mod field;

#[path = "../../../rust/crates/format/src/entity_history/tiling.rs"]
mod tiling;

#[path = "../../../rust/crates/format/src/entity_history/directory.rs"]
mod directory;

mod laws;

fn main() {}
