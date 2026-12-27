#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/control/control_w34_step.rs"]
mod control_w34_step;
#[path = "../../../rust/crates/cell/src/head_access/head_access_w34_step.rs"]
mod head_access_w34_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/images_w34_step.rs"]
mod images_w34_step;
#[path = "../../../rust/crates/erasure/src/passes/erasure/plan/plan_w34_step.rs"]
mod plan_w34_step;

mod laws;

fn main() {}
