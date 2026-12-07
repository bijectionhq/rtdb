#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/store/page.rs"]
mod page;
#[path = "../../../rust/crates/store/src/read/range.rs"]
mod range;
mod read_reply;

mod laws;

fn main() {}
