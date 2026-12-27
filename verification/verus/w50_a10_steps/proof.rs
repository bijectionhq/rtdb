#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/cell/src/lifecycle/acts/wake/wake_w50_step.rs"]
mod wake_w50_step;

#[path = "../../../rust/crates/cell/src/lifecycle/desk/desk_w50_step.rs"]
mod desk_w50_step;

#[path = "../../../rust/crates/cell/src/lifecycle/node_heads/node_heads_w50_step.rs"]
mod node_heads_w50_step;

#[path = "../../../rust/crates/cell/src/lifecycle/seats/terminal/terminal_w50_step.rs"]
mod terminal_w50_step;

#[path = "../../../rust/crates/cell/src/lifecycle/seats/wake/wake_w50_step.rs"]
mod roll_w50_step;

#[path = "../../../rust/crates/value/src/error/class/class_w50_step.rs"]
mod class_w50_step;

mod laws;

fn main() {}
