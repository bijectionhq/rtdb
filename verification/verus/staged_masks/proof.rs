#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/instant/displaced.rs"]
pub mod displaced;
#[path = "../../../rust/crates/typed/src/instant/masks.rs"]
pub mod masks;

mod laws;

fn main() {}
