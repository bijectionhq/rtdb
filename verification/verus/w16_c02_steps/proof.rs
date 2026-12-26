#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/read_set_step.rs"]
mod read_set_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/prefetch_step.rs"]
mod prefetch_step;
#[path = "../../../rust/crates/adapter-server/src/cell/lifecycle/lifecycle_step.rs"]
mod lifecycle_step;
#[path = "../../../rust/crates/cell-records/src/records/members/members_step.rs"]
mod members_step;
#[path = "../../../rust/crates/value/src/zone/zone_step.rs"]
mod zone_step;
#[path = "../../../rust/crates/writer/src/pipeline/writer/firing_sources/firing_sources_step.rs"]
mod firing_sources_step;
#[path = "../../../rust/crates/text/src/query/syntax/syntax_step.rs"]
mod syntax_step;

mod laws;

fn main() {}
