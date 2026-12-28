#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/client/src/pipeline/pipeline_w38_step.rs"]
mod pipeline_w38_step;
#[path = "../../../rust/crates/domain/src/closure_scope/closure_scope_step.rs"]
mod archive_w38_step;
#[path = "../../../rust/crates/trust/src/session/floor.rs"]
mod floor;

mod laws;

fn main() {}
