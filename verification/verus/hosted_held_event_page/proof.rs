#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/index/src/store/page.rs"]
mod page;
#[path = "../../../rust/crates/index/src/store/range.rs"]
mod range;
#[path = "../../../rust/crates/flight-sql/src/v1/store/read_reply.rs"]
mod read_reply;

mod laws;

fn main() {}
