#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;

#[path = "../../../rust/crates/value/src/framing.rs"]
mod framing;

#[path = "../reply_inputs/hashing.rs"]
mod hashing;

mod leaf;

// The declarations of the parts `layout.rs` reads, with the names and types of production. Only a leaf's carrier differs.
mod hash { pub type Digest = [u8; 32]; }
mod submit {
    pub use crate::evidence::Evidence;

    pub struct Head(());
    pub struct Refusal(());
    pub struct AddResult { pub mutation_ordinal: u32, pub effective_delta: i64 }
}

#[path = "../../../rust/crates/typed-model/src/submit/evidence.rs"]
mod evidence;

#[path = "../../../rust/crates/typed-model/src/submit/decision/layout.rs"]
mod layout;

fn main() {}
