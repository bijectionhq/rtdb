#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx/src/typed/cells/cells_step.rs"]
mod cells_step;
#[path = "../../../rust/crates/fold-persisted/src/history/definitions/definition_step.rs"]
mod definition_step;
#[path = "../../../rust/crates/keys/src/family_head/recovery/cose/cose_step.rs"]
mod cose_step;
#[path = "../../../rust/crates/writer/src/pipeline/restore/restore_step.rs"]
mod restore_step;
#[path = "../../../rust/crates/auth/src/password/password_step.rs"]
mod password_step;
#[path = "../../../rust/crates/index/src/spatial/spatial_step.rs"]
mod spatial_step;

mod laws;

fn main() {}
