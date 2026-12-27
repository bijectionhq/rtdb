#![feature(proc_macro_hygiene)]

extern crate self as rtdb_typed_model;

#[path = "../../../rust/crates/typed-model/src/client_write/gate.rs"]
mod gate;
#[path = "../../../rust/crates/typed-engine/src/client_write_step.rs"]
mod client_write_step;
#[path = "../../../rust/crates/adapter-services/src/data/service/member_probe/descendant_step.rs"]
mod descendant_step;
#[path = "../../../rust/crates/adapter-services/src/data/service/member_probe/member_step.rs"]
mod member_step;
#[path = "../../../rust/crates/maintenance/src/merge/planner_step.rs"]
mod planner_step;
#[path = "../../../rust/crates/session/src/connection/control/set_step.rs"]
mod set_step;
#[path = "../../../rust/crates/cell-registers/src/records/domain_media_step.rs"]
mod domain_media_step;
#[path = "../../../rust/crates/fold-persisted/src/history/cold_archive_step.rs"]
mod cold_archive_step;

mod laws;

pub(crate) mod client_write {
    pub(crate) use crate::gate;
}

fn main() {}
