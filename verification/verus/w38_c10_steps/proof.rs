#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/scalar/src/murmur3/murmur3_step.rs"]
mod murmur3_step;
#[path = "../../../rust/crates/scalar/src/utf8/utf8_step.rs"]
mod utf8_step;

mod laws;

fn main() {}
