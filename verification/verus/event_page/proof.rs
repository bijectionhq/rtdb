#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/sequence.rs"]
pub mod sequence;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;

#[path = "../../../rust/crates/storage-encoding/src/time/position_bytes.rs"]
pub mod position_bytes;

#[path = "../../../rust/crates/format/src/batch/legs.rs"]
pub mod legs;

#[path = "../../../rust/crates/format/src/frame_step.rs"]
pub mod frame_step;

#[path = "../../../rust/crates/unit-store/src/digest_step.rs"]
pub mod digest_step;

mod laws;

fn main() {}
