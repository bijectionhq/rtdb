#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/durable/transitions/transitions_w34_step.rs"]
mod transitions_w34_step;
#[path = "../../../rust/crates/cell/src/lifecycle/seats/terminal_w34_step.rs"]
mod terminal_w34_step;
#[path = "../../../rust/crates/format/src/batch/selected_w34_step.rs"]
mod selected_w34_step;

mod laws;

fn main() {}
