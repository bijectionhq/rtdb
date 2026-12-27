#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/client/src/footprint/reach_step.rs"]
mod reach_step;
#[path = "../../../rust/crates/client/src/submission_step.rs"]
mod submission_step;
#[path = "../../../rust/crates/fold-core/src/erasure/mask/mask_w38_step.rs"]
mod mask_w38_step;
#[path = "../../../rust/crates/history/src/fork_scope/fork_scope_step.rs"]
mod fork_scope_step;
#[path = "../../../rust/crates/tx/src/restore_proof/authentic_step.rs"]
mod authentic_step;
#[path = "../../../rust/crates/typed/src/changes/hash_range/keyed_step.rs"]
mod keyed_step;
#[path = "../../../rust/crates/typed/src/submit/columnar/placed.rs"]
mod placed;

mod laws;

fn main() {}
