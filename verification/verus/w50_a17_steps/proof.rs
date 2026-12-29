#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/cell/src/peer/peer_w50_step.rs"]
mod peer_w50_step;
#[path = "../../../rust/crates/cell-membership/src/membership/agent/agent_w50_step.rs"]
mod agent_w50_step;
#[path = "../../../rust/crates/index-section/src/section/section_w50_step.rs"]
mod section_w50_step;

mod laws;

fn main() {}
