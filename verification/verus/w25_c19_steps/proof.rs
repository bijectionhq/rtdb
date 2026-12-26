#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/control/act_sends_step.rs"]
mod act_sends_step;
#[path = "../../../rust/crates/cell/src/head_access/footprint_step.rs"]
mod footprint_step;
#[path = "../../../rust/crates/log/src/ended_node_step.rs"]
mod ended_node_step;
#[path = "../../../rust/crates/log/src/scoped_head/replaced_step.rs"]
mod replaced_step;
#[path = "../../../rust/crates/writer/src/pipeline/fork/import_step.rs"]
mod import_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/stages_step.rs"]
mod stages_step;

mod laws;

fn main() {}
