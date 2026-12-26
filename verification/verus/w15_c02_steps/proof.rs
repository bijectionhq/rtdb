#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/writer/src/pipeline/restore/evidence_step.rs"]
mod evidence_step;
#[path = "../../../rust/crates/domain/src/tenant/tenant_step.rs"]
mod tenant_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/scan/scan_step.rs"]
mod scan_step;
#[path = "../../../rust/crates/cell/src/lifecycle/desk/desk_step.rs"]
mod desk_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/visible/believed/believed_step.rs"]
mod believed_step;
#[path = "../../../rust/crates/deploy/src/providers/providers_step.rs"]
mod providers_step;

mod laws;

fn main() {}
