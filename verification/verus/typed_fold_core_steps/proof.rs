#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-core/src/erasure/mask/mask_step.rs"]
pub mod mask_step;

#[path = "../../../rust/crates/typed/src/filter/filter_step.rs"]
pub mod filter_step;

#[path = "../../../rust/crates/typed/src/maintained/relational/relational_step.rs"]
pub mod relational_step;

#[path = "../../../rust/crates/typed/src/judge/decision_step.rs"]
pub mod decision_step;

mod laws;

fn main() {}
