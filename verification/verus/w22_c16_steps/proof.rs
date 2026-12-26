#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/client_write/gate.rs"]
mod gate;
#[path = "../../../rust/crates/typed/src/client_write_step.rs"]
mod client_write_step;
#[path = "../../../rust/crates/adapter-server/src/data/service/family_subjects/descendant_step.rs"]
mod descendant_step;
#[path = "../../../rust/crates/adapter-server/src/data/service/family_subjects/member_step.rs"]
mod member_step;
#[path = "../../../rust/crates/maintenance/src/merge/planner_step.rs"]
mod planner_step;
#[path = "../../../rust/crates/session/src/connection/control/set_step.rs"]
mod set_step;
#[path = "../../../rust/crates/cell-records/src/records/domain_media_step.rs"]
mod domain_media_step;
#[path = "../../../rust/crates/fold-persisted/src/history/cold_archive_step.rs"]
mod cold_archive_step;

mod laws;

fn main() {}
