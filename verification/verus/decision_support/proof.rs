#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/domain/src/scope/support.rs"]
mod support;
#[path = "../../../rust/crates/domain/src/scope/tag_step.rs"]
mod tag_step;
#[path = "../../../rust/crates/domain/src/scope/reach.rs"]
mod reach;
#[path = "../../../rust/crates/typed-model/src/filter/places.rs"]
mod places;
mod laws;

fn main() {}
