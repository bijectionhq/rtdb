#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/uri/uri_step.rs"]
mod uri_step;
#[path = "../../../rust/crates/telemetry/src/logging/template/template_step.rs"]
mod template_step;
#[path = "../../../rust/crates/recovery-proof/src/cell/cell_step.rs"]
mod cell_step;
#[path = "../../../rust/crates/unit-store/src/unit/unit_step.rs"]
mod unit_step;
#[path = "../../../rust/crates/cell/src/logkeeper_logs/logkeeper_logs_step.rs"]
mod logkeeper_logs_step;
#[path = "../../../rust/crates/adapter-server/src/data/service/family_subjects/family_subjects_step.rs"]
mod family_subjects_step;

mod laws;

fn main() {}
