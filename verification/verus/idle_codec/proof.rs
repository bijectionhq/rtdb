#![feature(proc_macro_hygiene)]

// A derived codec names its traits through the crate that owns them.
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/value/src/framing.rs"]
pub mod framing;
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/codec.rs"]
pub mod codec;

#[path = "../../../rust/crates/frame-evidence/src/frame_header/idle/stored.rs"]
pub mod stored;
mod laws;

fn main() {}
