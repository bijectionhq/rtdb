#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed-memory/src/memory/family/register/register_w31_step.rs"]
mod register_w31_step;
#[path = "../../../rust/crates/reclaim-ledger/src/collection/keeper_release/keeper_release_w31_step.rs"]
mod keeper_release_w31_step;
#[path = "../../../rust/crates/typed-engine/src/maintained/ranked_state/ranked_state_w31_step.rs"]
mod ranked_state_w31_step;

mod laws;

fn main() {}
