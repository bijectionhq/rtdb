#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/lifecycle/awaited_births_step.rs"]
mod awaited_births_step;
#[path = "../../../rust/crates/deploy/src/providers/head_look_step.rs"]
mod head_look_step;
#[path = "../../../rust/crates/query/src/sections/page_note_step.rs"]
mod page_note_step;

mod laws;

fn main() {}
