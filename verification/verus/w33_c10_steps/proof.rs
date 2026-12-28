#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/crypto/src/local/local_step.rs"]
mod local_step;
#[path = "../../../rust/crates/cell-registers/src/records/routes/phase_step.rs"]
mod phase_step;
#[path = "../../../rust/crates/cell-registers/src/records/routes/transition_w33_step.rs"]
mod transition_w33_step;

mod laws;

fn main() {}
