#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/agent/residency/attachment_step.rs"]
mod attachment_step;

#[path = "../../../rust/crates/cell/src/disposal/cleanup_step.rs"]
mod cleanup_step;

#[path = "../../../rust/crates/cell/src/head_evidence/cut_check_step.rs"]
mod cut_check_step;

#[path = "../../../rust/crates/cell/src/lifecycle/acts/report_step.rs"]
mod report_step;

#[path = "../../../rust/crates/cell/src/lifecycle/node_heads/seal_check_step.rs"]
mod seal_check_step;

#[path = "../../../rust/crates/cell/src/lifecycle/region_recovery/partner/birth_read_step.rs"]
mod birth_read_step;

#[path = "../../../rust/crates/cell/src/lifecycle/seats/fork/retention_step.rs"]
mod retention_step;

#[path = "../../../rust/crates/cell/src/stage.rs"]
mod stage;

#[path = "../../../rust/crates/cell/src/decide/succession.rs"]
mod succession;

#[path = "../../../rust/crates/cell/src/dues/due_runner/claim_step.rs"]
mod claim_step;

#[path = "../../../rust/crates/cell/src/maintenance/executor/collection_step.rs"]
mod collection_step;

use claim_step::FireOutcome;
use succession::Stage;

#[path = "../../../rust/crates/cell/src/disposable/disposable_step.rs"]
mod disposable_step;

mod laws;

fn main() {}
