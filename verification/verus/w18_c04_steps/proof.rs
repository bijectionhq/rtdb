#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-engine/src/operators/maintained/text_top_k/text_step.rs"]
mod text_step;
#[path = "../../../rust/crates/domain/src/principal_revocation/revocation_step.rs"]
mod revocation_step;
#[path = "../../../rust/crates/file-rewrite/src/page_values/page_step.rs"]
mod page_step;
#[path = "../../../rust/crates/value/src/error/facts/facts_step.rs"]
mod facts_step;
#[path = "../../../rust/crates/cell/src/agent/agent_step.rs"]
mod agent_step;
#[path = "../../../rust/crates/geometry/src/overlay/overlay_step.rs"]
mod overlay_step;

mod laws;

fn main() {}
