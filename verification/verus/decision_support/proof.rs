#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/scope/support.rs"]
mod support;
#[path = "../../../rust/crates/value/src/scope/tag_step.rs"]
mod tag_step;
#[path = "../../../rust/crates/value/src/scope/reach.rs"]
mod reach;
#[path = "../../../rust/crates/typed/src/filter/places.rs"]
mod places;
mod laws;

fn main() {}
