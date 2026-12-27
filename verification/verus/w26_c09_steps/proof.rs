#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-model/src/submit/decision_step.rs"]
mod decision_step;
#[path = "../../../rust/crates/ipc/src/errors_step.rs"]
mod errors_step;
#[path = "../../../rust/crates/database/src/replica/last_seen/plaintext_hold_step.rs"]
mod plaintext_hold_step;
#[path = "../../../rust/crates/text/src/score/counts.rs"]
mod counts;
#[path = "../../../rust/crates/log/src/segment_log/sealed_step.rs"]
mod sealed_step;
#[path = "../../../rust/crates/text-epochs/src/epochs/sources_step.rs"]
mod sources_step;

mod laws;

fn main() {}
