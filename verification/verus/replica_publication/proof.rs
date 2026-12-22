#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/database/src/replica/publication.rs"]
mod publication;

#[path = "../../../rust/crates/database/src/replica/answer.rs"]
mod answer;

mod laws;

fn main() {}
