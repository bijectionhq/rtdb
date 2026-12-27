#![feature(proc_macro_hygiene)]

// The mounted sources name the crates that own the bits of a word, of a bitmap and the frame of a message.
extern crate self as rtdb_columnar;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/word_bits.rs"]
pub mod word_bits;

#[path = "../../../rust/crates/scalar/src/packed_bits.rs"]
pub mod packed_bits;

#[path = "../../../rust/crates/columnar/src/builders/bit_run.rs"]
pub mod bit_run;

pub mod builders {
    pub use crate::bit_run;
}

#[path = "../../../rust/crates/columnar/src/ipc/message_frame.rs"]
mod message_frame;

#[path = "../../../rust/crates/format/src/ipc/allocation.rs"]
mod allocation;

#[path = "../../../rust/crates/format/src/ipc/validity.rs"]
mod validity;

mod laws;

fn main() {}
