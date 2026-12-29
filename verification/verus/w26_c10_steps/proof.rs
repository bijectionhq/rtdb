#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/effects/src/act_step.rs"]
mod act_step;
#[path = "../../../rust/crates/format/src/ipc/event_projection_step.rs"]
mod event_projection_step;
#[path = "../../../rust/crates/tx-derive/src/erased_units/marker_step.rs"]
mod marker_step;

mod laws;

fn main() {}
