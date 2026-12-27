#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/client/src/answers/answers_w40_step.rs"]
mod answers_w40_step;
#[path = "../../../rust/crates/client/src/database/evidenced/evidenced_w40_step.rs"]
mod evidenced_w40_step;
#[path = "../../../rust/crates/typed-memory/src/memory/snapshot/cut/cut_w40_step.rs"]
mod cut_w40_step;

mod laws;

fn main() {}
