#![feature(proc_macro_hygiene)]

mod laws;
#[path = "../../../rust/crates/typed/src/erase/member_reply.rs"]
mod member_reply;
#[path = "../../../rust/crates/typed-memory/src/memory/family_step.rs"]
mod family_step;
#[path = "../../../rust/crates/adapter-server/src/data/service/family_subjects/member_step.rs"]
mod member_step;

fn main() {}
