#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/submit/decision_step.rs"]
mod decision_step;
#[path = "../../../rust/crates/format/src/errors_step.rs"]
mod errors_step;
#[path = "../../../rust/crates/effects/src/plaintext_hold_step.rs"]
mod plaintext_hold_step;
#[path = "../../../rust/crates/text/src/score/counts.rs"]
mod counts;
#[path = "../../../rust/crates/log/src/segment_log/sealed_step.rs"]
mod sealed_step;
#[path = "../../../rust/crates/text-epochs/src/epochs/sources_step.rs"]
mod sources_step;

mod laws;

fn main() {}
