#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx/src/model/model_step.rs"]
pub mod model_step;

#[path = "../../../rust/crates/tx-contract/src/premises/premises_step.rs"]
pub mod premises_step;

#[path = "../../../rust/crates/tx-contract/src/reservation/reservation_step.rs"]
pub mod reservation_step;

#[path = "../../../rust/crates/adapter-services/src/cell/service/service_step.rs"]
pub mod service_step;

#[path = "../../../rust/crates/adapter-services/src/protocol/seal_evidence/seal_evidence_step.rs"]
pub mod seal_evidence_step;

mod laws;

fn main() {}
