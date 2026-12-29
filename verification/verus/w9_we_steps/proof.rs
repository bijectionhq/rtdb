#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;

#[path = "../../../rust/crates/storage-encoding/src/algebra/members.rs"]
pub mod members;
pub mod algebra { pub use crate::members; }

#[path = "../../../rust/crates/erasure/src/audits.rs"]
mod audits;

#[path = "../../../rust/crates/guidance/src/guidance_step.rs"]
pub mod guidance_step;

#[path = "../../../rust/crates/guidance/src/replay/replay_step.rs"]
pub mod replay_step;

#[path = "../../../rust/crates/effects/src/deterministic_step.rs"]
pub mod deterministic_step;

#[path = "../../../rust/crates/erasure/src/passes/erasure/plan/plan_step.rs"]
pub mod plan_step;

#[path = "../../../rust/crates/erasure/src/passes/erasure/erasure_step.rs"]
pub mod erasure_step;

#[path = "../../../rust/crates/fold-persisted/src/catalog/successors/step.rs"]
pub mod successors_step;

#[path = "../../../rust/crates/writer/src/pipeline/cut_evidence/evidence_step.rs"]
pub mod evidence_step;

#[path = "../../../rust/crates/writer/src/pipeline/writer/decisions/decision_step.rs"]
pub mod decision_step;

#[path = "../../../rust/crates/writer/src/pipeline/writer/submission/submission_step.rs"]
pub mod submission_step;

mod laws;

fn main() {}
