#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/identity/src/ingress_step.rs"]
mod ingress_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/revocations_step.rs"]
mod revocations_step;
#[path = "../../../rust/crates/columnar/src/spans_step.rs"]
mod spans_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/histories_step.rs"]
mod histories_step;
#[path = "../../../rust/crates/reclaim/src/physical_step.rs"]
mod physical_step;

#[path = "../../../rust/crates/adapter-server/src/cell/heads/route/owner_counters_step.rs"]
mod owner_counters_step;
mod laws;

fn main() {}
