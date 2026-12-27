#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-feeds/src/place_census/hosted.rs"]
mod hosted;
#[path = "../../../rust/crates/adapter-feeds/src/place_census_step.rs"]
mod place_census_step;

#[path = "../../../rust/crates/cell/src/peer/control_entries_step.rs"]
mod control_entries_step;
#[path = "../../../rust/crates/frame-evidence/src/certificate_step.rs"]
mod certificate_step;
#[path = "../../../rust/crates/index-witness/src/spans_step.rs"]
mod spans_step;
#[path = "../../../rust/crates/tx/src/transact/receipts/vacant_step.rs"]
mod vacant_step;
#[path = "../../../rust/crates/typed-engine/src/judge/stage_rights_step.rs"]
mod stage_rights_step;

mod laws;

fn main() {}
