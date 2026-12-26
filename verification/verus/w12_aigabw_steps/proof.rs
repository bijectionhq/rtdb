#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-api/src/evidence/recovery_certificate_step.rs"]
pub mod recovery_certificate_step;

#[path = "../../../rust/crates/auth/src/oidc/oidc_step.rs"]
pub mod oidc_step;

#[path = "../../../rust/crates/identity/src/subject_step.rs"]
pub mod subject_step;

#[path = "../../../rust/crates/geometry/src/topology/relation_step.rs"]
pub mod relation_step;

#[path = "../../../rust/crates/geometry/src/planar_step.rs"]
pub mod planar_step;

#[path = "../../../rust/crates/blob/src/memory_step.rs"]
pub mod memory_step;

#[path = "../../../rust/crates/cell-due/src/fired_dues_step.rs"]
pub mod fired_dues_step;

#[path = "../../../rust/crates/keys/src/family_head/recovery/recovery_step.rs"]
pub mod recovery_step;

#[path = "../../../rust/crates/writer/src/publication/directory_step.rs"]
pub mod directory_step;

mod laws;

fn main() {}
