#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/fold-core/src/erasure/mask/mask_w50_step.rs"]
mod mask_w50_step;
#[path = "../../../rust/crates/pgwire/src/codec/copy_input/copy_input_w50_step.rs"]
mod copy_input_w50_step;
#[path = "../../../rust/crates/unit-store/src/lineage/fork_retention/fork_retention_w50_step.rs"]
mod fork_retention_w50_step;
#[path = "../../../rust/crates/unit-store/src/lineage/lineage_w50_step.rs"]
mod lineage_w50_step;
#[path = "../../../rust/crates/unit-store/src/retirement/retirement_w50_step.rs"]
mod retirement_w50_step;

mod laws;

fn main() {}
