#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/series/src/instant/displaced.rs"]
pub mod displaced;
#[path = "../../../rust/crates/series/src/instant/masks.rs"]
pub mod masks;

mod laws;

fn main() {}
