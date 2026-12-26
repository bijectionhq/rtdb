#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query-operators/src/runtime_schema/schema_step.rs"]
mod schema_step;
#[path = "../../../rust/crates/cell-records/src/records/ended/ended_step.rs"]
mod ended_step;
#[path = "../../../rust/crates/identity/src/certificate/certificate_step.rs"]
mod certificate_step;
#[path = "../../../rust/crates/tx/src/record_effect/effect_step.rs"]
mod effect_step;
#[path = "../../../rust/crates/deploy/src/providers/recovery/loss_step.rs"]
mod loss_step;

mod laws;

fn main() {}
