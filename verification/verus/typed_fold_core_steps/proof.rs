#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-core/src/erasure/mask/mask_step.rs"]
pub mod mask_step;

#[path = "../../../rust/crates/typed-model/src/filter/filter_step.rs"]
pub mod filter_step;

#[path = "../../../rust/crates/typed-engine/src/judge/decision_step.rs"]
pub mod decision_step;

#[path = "../../../rust/crates/typed-model/src/bound/bound_step.rs"]
mod bound_step;

mod laws;

fn main() {}
