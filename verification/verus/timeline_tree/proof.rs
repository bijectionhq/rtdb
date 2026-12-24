#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/bound/timeline/span.rs"]
mod span;
#[path = "../../../rust/crates/typed/src/bound/timeline/scan.rs"]
mod scan;
#[path = "../../../rust/crates/typed/src/bound/timeline/place.rs"]
mod place;
#[path = "../../../rust/crates/typed/src/bound/timeline/tree.rs"]
mod tree;

mod laws;

fn main() {}
