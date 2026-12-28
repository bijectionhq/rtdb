#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/auth/src/auth_step.rs"]
pub mod auth_step;

#[path = "../../../rust/crates/auth/src/token/token_step.rs"]
pub mod token_step;

#[path = "../../../rust/crates/auth/src/policy_cache/cache_step.rs"]
pub mod cache_step;

#[path = "../../../rust/crates/trust/src/principal/principal_step.rs"]
pub mod principal_step;

#[path = "../../../rust/crates/dr-recovery/src/family_head/recovery/witness_step.rs"]
pub mod witness_step;

#[path = "../../../rust/crates/keys/src/keyrings/keyrings_step.rs"]
pub mod keyrings_step;

#[path = "../../../rust/crates/adapter-feeds/src/feeds/adapter_read_step.rs"]
pub mod adapter_read_step;

mod laws;

fn main() {}
