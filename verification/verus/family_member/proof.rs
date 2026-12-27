#![feature(proc_macro_hygiene)]

mod laws;
#[path = "../../../rust/crates/typed-memory/src/memory/family_step.rs"]
mod family_step;
#[path = "../../../rust/crates/adapter-services/src/data/service/member_probe/member_step.rs"]
mod member_step;

fn main() {}
