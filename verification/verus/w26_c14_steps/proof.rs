#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/lifecycle/awaited_births_step.rs"]
mod awaited_births_step;
#[path = "../../../rust/crates/deploy/src/providers/head_look_step.rs"]
mod head_look_step;
#[path = "../../../rust/crates/typed/src/page_note_step.rs"]
mod page_note_step;
#[path = "../../../rust/crates/geometry/src/trajectory/simplify_step.rs"]
mod simplify_step;
#[path = "../../../rust/crates/geometry/src/float.rs"]
mod float;
#[path = "../../../rust/crates/geometry/src/trajectory_step.rs"]
mod trajectory_step;

mod laws;

fn main() {}
