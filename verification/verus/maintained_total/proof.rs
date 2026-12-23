#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/maintained/counts.rs"]
pub mod counts;

#[path = "../../../rust/crates/typed/src/maintained/signed384.rs"]
mod signed384;

#[path = "../../../rust/crates/typed/src/maintained/publication.rs"]
pub mod publication;

fn main() {}
