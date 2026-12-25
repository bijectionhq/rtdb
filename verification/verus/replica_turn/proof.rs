#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/database/src/replica/publication.rs"]
mod publication;
mod laws;
#[path = "../../../rust/crates/database/src/replica/follow_step.rs"]
mod follow_step;

fn main() {}
