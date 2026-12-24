#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/log/src/unread/accounting.rs"]
mod accounting;
#[path = "../../../rust/crates/log/src/unread/asked.rs"]
mod asked;

mod laws;

fn main() {}
