#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/query/join_mode.rs"]
pub mod join_mode;
#[path = "../../../rust/crates/typed/src/query/pair_page.rs"]
pub mod pair_page;

mod laws;

fn main() {}
