#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/format/src/float_xor/window_step.rs"]
mod window_step;

#[path = "../../../rust/crates/format/src/float_xor/bit_stream.rs"]
mod bit_stream;

#[path = "../../../rust/crates/format/src/float_xor/value_stream.rs"]
mod value_stream;

mod laws;

fn main() {}
