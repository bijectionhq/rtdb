#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/maintained/counts.rs"]
pub mod counts;
#[path = "../../../rust/crates/typed/src/maintained/failed_pairs.rs"]
pub mod failed_pairs;

mod laws;

fn main() {}
