#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/crypto/src/local/local_step.rs"]
mod local_step;
#[path = "../../../rust/crates/typed-memory/src/memory/transitions/transitions_step.rs"]
mod transitions_step;
#[path = "../../../rust/crates/cell-records/src/records/routes/phase_step.rs"]
mod phase_step;
#[path = "../../../rust/crates/cell-records/src/records/routes/transition_w33_step.rs"]
mod transition_w33_step;
#[path = "../../../rust/crates/cell/src/control/fence_recovery/fence_recovery_w33_step.rs"]
mod fence_recovery_w33_step;
#[path = "../../../rust/crates/log/src/keeper/tier_w33_step.rs"]
mod tier_w33_step;
#[path = "../../../rust/crates/log/src/refusal/word.rs"]
mod word;
#[path = "../../../rust/crates/log/src/refusal/refusal_w33_step.rs"]
mod refusal_w33_step;

mod laws;

fn main() {}
